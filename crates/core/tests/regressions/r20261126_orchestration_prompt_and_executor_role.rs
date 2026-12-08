//! Defect: orchestration mode suffered three compounding runtime regressions in production:
//! (1) `system_prompt::orchestration_guidance_with` used `SystemPromptPart.name = "orchestration-mode"`,
//!     colliding with `multi_agent::MODE_PART` so `query/orchestration.rs` stripped `ORCHESTRATION_GUIDANCE`
//!     from 100% of main-model requests and left post-compaction `<system-reminder>` snapshots without any
//!     reminder that `write`/`edit`/`multi_edit`/`apply_patch` are gated on the main model;
//! (2) `session_spawn.rs` checked `def.prompt` before `opts.orchestration_guard.is_some()`, so built-in
//!     `general-purpose` shadowed `EXECUTOR_SYSTEM_ROLE`, causing workers to apply concurrent sub-agent
//!     worktree rules and refuse `resume` stages that expanded Stage 1 file lists;
//! (3) long multi-minute foreign executor stages let eligible main-model 5-minute prompt caches expire
//!     because `PromptCacheKeepAlive` only armed after `TurnCompleted`, never during stage waits.
//! Root cause: part-name collision in `system_prompt.rs`, inverted role precedence in `session_spawn.rs`,
//! and missing stage-scoped cache keep-alive in `session_orchestrator.rs`.
//! Fixed by: 2026-11-26 orchestration prompt retention, serial executor role precedence, and stage keep-alive.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{
    InferenceTarget, InferenceTargetState, Input, Session, TurnOptions,
};
use klaus_agent_core::observability::cost_tracker::ModelPricing;
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimeString;
use klaus_agent_core::schemas::content::ContentBlock;
use klaus_agent_core::schemas::message::{Message, Usage};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::permission::ExternalPermissionMode;
use klaus_agent_core::types::provider::{
    ModelCapabilities, ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo, SystemPromptPart,
};
use serde_json::json;

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

fn warm_usage() -> Usage {
    Usage {
        input_tokens: 1_000,
        output_tokens: 32,
        cache_read_input_tokens: 24_000,
        cache_creation_input_tokens: 2_000,
        total_tokens: None,
    }
}

fn text_reply(text: &str) -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::TextDelta { text: text.into() },
        ModelStreamEvent::MessageStop {
            stop_reason: ModelStopReason::EndTurn,
            usage: warm_usage(),
        },
    ]
}

fn tool_call_reply_with_sig(
    id: &str,
    name: &str,
    args: serde_json::Value,
    thought_signature: Option<&str>,
) -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::ToolUseStart {
            id: id.into(),
            name: name.into(),
            thought_signature: thought_signature.map(Into::into),
            tool_kind: None,
            input_format: None,
        },
        ModelStreamEvent::ToolUseInputDelta {
            id: id.into(),
            partial_json: args.to_string().into(),
        },
        ModelStreamEvent::ToolUseStop { id: id.into() },
        ModelStreamEvent::MessageStop {
            stop_reason: ModelStopReason::ToolUse,
            usage: warm_usage(),
        },
    ]
}

fn tool_call_reply(id: &str, name: &str, args: serde_json::Value) -> Vec<ModelStreamEvent> {
    tool_call_reply_with_sig(id, name, args, None)
}

enum ScriptStep {
    Immediate(Vec<ModelStreamEvent>),
    Delayed(Duration, Vec<ModelStreamEvent>),
    WithHook(Box<dyn FnOnce() + Send>, Vec<ModelStreamEvent>),
}

struct ScriptedProvider {
    info: ProviderInfo,
    steps: Mutex<VecDeque<ScriptStep>>,
    requests: Mutex<Vec<ModelRequest>>,
    prewarm_endpoints: bool,
}

impl ScriptedProvider {
    fn new(name: &str, model: &str, steps: Vec<ScriptStep>, prewarm_endpoints: bool) -> Arc<Self> {
        Arc::new(Self {
            info: ProviderInfo {
                name: name.into(),
                default_model: model.into(),
                base_url: None,
                env_key: None,
            },
            steps: Mutex::new(steps.into()),
            requests: Mutex::new(Vec::new()),
            prewarm_endpoints,
        })
    }

    fn captured_requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl ModelProvider for ScriptedProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn has_prewarm_endpoints(&self) -> bool {
        self.prewarm_endpoints
    }

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: true,
            context_window: 200_000,
            max_output_tokens: 8_192,
            native_pdf: true,
            vision: true,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn model_metadata(&self, _model: &RuntimeString) -> ModelCapabilities {
        ModelCapabilities::default()
    }

    fn estimate_tokens(&self, _request: &ModelRequest) -> Option<u64> {
        Some(1_000)
    }

    fn stream(&self, request: ModelRequest, signal: AbortSignal) -> ModelStream {
        self.requests.lock().unwrap().push(request);
        let next = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| ScriptStep::Immediate(text_reply("fallback reply")));
        match next {
            ScriptStep::Immediate(events) => Box::pin(futures::stream::iter(events)),
            ScriptStep::WithHook(hook, events) => {
                hook();
                Box::pin(futures::stream::iter(events))
            }
            ScriptStep::Delayed(delay, events) => Box::pin(async_stream::stream! {
                tokio::select! {
                    biased;
                    _ = signal.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {}
                }
                for event in events {
                    yield event;
                }
            }),
        }
    }
}

fn pricing_entry() -> ModelPricing {
    ModelPricing {
        input_per_m_tok: 1.0,
        output_per_m_tok: 2.0,
        cache_read_per_m_tok: 0.1,
        cache_write_per_m_tok: 1.25,
    }
}

fn extract_agent_id_from_tool_results(request: &ModelRequest) -> Option<String> {
    for message in request.messages.iter().rev() {
        if let Message::ToolResult(tr) = message {
            for out in &tr.content {
                if let klaus_agent_core::schemas::content::OutputBlock::Text(tb) = out {
                    let s = tb.text.try_to_utf8().ok()?;
                    if let Some(rest) = s.split("agentId: ").nth(1) {
                        let id: String = rest
                            .chars()
                            .take_while(|c| *c != ',' && *c != ')')
                            .collect();
                        if !id.is_empty() {
                            return Some(id);
                        }
                    }
                }
            }
        }
    }
    None
}

fn flatten_message_texts(request: &ModelRequest) -> String {
    let mut out = String::new();
    for message in &request.messages {
        match message {
            Message::User(user) => {
                for block in &user.content {
                    if let ContentBlock::Text(tb) = block {
                        if let Ok(s) = tb.text.try_to_utf8() {
                            out.push_str(&s);
                            out.push('\n');
                        }
                    }
                }
            }
            Message::ToolResult(tr) => {
                for block in &tr.content {
                    if let klaus_agent_core::schemas::content::OutputBlock::Text(tb) = block {
                        if let Ok(s) = tb.text.try_to_utf8() {
                            out.push_str(&s);
                            out.push('\n');
                        }
                    }
                }
            }
            _ => {}
        }
    }
    out
}

fn flatten_request_texts(req: &ModelRequest) -> String {
    format!(
        "{}\n{}",
        req.system
            .iter()
            .map(|p| p.text.try_to_utf8().unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n"),
        flatten_message_texts(req)
    )
}

async fn build_orchestrated_session(
    main: Arc<ScriptedProvider>,
    executor: Arc<ScriptedProvider>,
    extra_config: serde_json::Value,
) -> (RuntimeProcessContext, tempfile::TempDir, Arc<Session>) {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(root.join("sessions").to_string_lossy().into_owned()),
        archive_dir: None,
    }));
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process.clone());
    options.provider = main;
    options.tools = None;
    options.include_default_agents = Some(true);
    options.system_prompt_provider = Some(Arc::new(|| {
        Box::pin(async {
            vec![SystemPromptPart {
                name: "base".into(),
                text: "Base instructions for workspace engineering.".into(),
                cacheable: Some(true),
                cache_scope: Some(klaus_agent_core::types::provider::CacheScope::Global),
            }]
        })
    }));
    for (key, value) in json!({
        "model": "gemini-4-carbon-high",
        "approvalPolicy": "never",
        "sandboxMode": "danger-full-access",
        "prewarm": false,
        "fork": false,
        "autoMemory": false,
        "agentMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "speculativeCompaction": false,
        "earlyMicrocompact": false,
        "idleMicrocompact": false,
        "compactionSelfCheck": false,
        "loopDetection": false,
        "compactBufferTokens": 0,
        "maxOutputTokens": 4096
    })
    .as_object()
    .unwrap()
    {
        options.config.as_mut().unwrap()[key] = value.clone();
    }
    for (key, value) in extra_config.as_object().unwrap() {
        options.config.as_mut().unwrap()[key] = value.clone();
    }
    options.pricing = Some(std::collections::HashMap::from([
        ("gemini-4-carbon-high".into(), pricing_entry()),
        ("claude-sonnet-4-6".into(), pricing_entry()),
    ]));
    let session = Agent::new(options)
        .open_session(
            store,
            StartSessionOptions {
                cwd: Some(root.to_string_lossy().into_owned().into()),
                user_config_dir: Some(root.to_string_lossy().into_owned().into()),
                permission_mode: Some(ExternalPermissionMode::BypassPermissions),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    session
        .install_orchestration(
            true,
            Some(InferenceTargetState::Ready(InferenceTarget {
                source: "codex".into(),
                model_id: "gpt-6.2-sol".into(),
                model: "gpt-6.2-sol".into(),
                provider: executor,
                review_requirements: None,
                pricing: vec![("gpt-6.2-sol".into(), pricing_entry())],
            })),
            true,
        )
        .unwrap();
    (process, temp_dir, session)
}

#[tokio::test]
async fn orchestration_main_retains_guidance_across_compaction_and_executor_receives_serial_role() {
    // Main model script:
    // 1. Dispatch Stage 1 via orchestrate_execution
    // 2. Inspect Stage 1 result and dynamically resume the returned agentId for Stage 2
    //    (we pre-seed a custom provider wrapper or inspect Stage 1's deterministic first turn).
    // Even simpler: drive Stage 1 in Turn 1, extract agentId from history, and drive Stage 2 with
    // `resume: agentId` after manual compaction in Turn 2! That tests BOTH `resume` AND
    // post-compaction guidance retention in one clean flow!
    let main = ScriptedProvider::new(
        "gemini",
        "gemini-4-carbon-high",
        vec![
            ScriptStep::Immediate(tool_call_reply_with_sig(
                "call-stage-1",
                "orchestrate_execution",
                json!({
                    "description": "Stage 1 discovery and initial edit",
                    "plan": "Inspect target module and apply initial change."
                }),
                Some("sig-stage-1"),
            )),
            ScriptStep::Immediate(text_reply(
                "Stage 1 completed; ready for follow-up stage after compaction.",
            )),
            // Step 3 is the manual `session.compact(None)` summary call on the main model:
            ScriptStep::Immediate(text_reply(
                "<summary>Stage 1 completed cleanly; Stage 2 remains.</summary>",
            )),
        ],
        false,
    );
    let executor = ScriptedProvider::new(
        "openai",
        "gpt-6.2-sol",
        vec![
            ScriptStep::Immediate(text_reply("Stage 1 worker report: updated initial file.")),
            ScriptStep::Immediate(text_reply(
                "Stage 2 resumed worker report: extended scope cleanly.",
            )),
        ],
        false,
    );

    let (_process, _temp_dir, session) = build_orchestrated_session(
        main.clone(),
        executor.clone(),
        json!({
            "modelSource": { "source": "antigravity" }
        }),
    )
    .await;

    // Turn 1: Main model dispatches Stage 1 to executor.
    let turn1 = session
        .run(
            Input::Text("Implement the two-stage workspace change.".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn1.error.is_none(), "turn1 failed: {:?}", turn1.error);

    let main_reqs_turn1 = main.captured_requests();
    assert_eq!(
        main_reqs_turn1.len(),
        2,
        "expected 2 main requests in turn 1"
    );

    // 1. Main model request delivers `orchestration-guidance` in the volatile
    //    reminder tail (keeping `request.system` free of mode-specific parts so
    //    switching modes never invalidates the system-prompt prefix cache).
    for (idx, req) in main_reqs_turn1.iter().enumerate() {
        assert!(
            !req.system
                .iter()
                .any(|part| part.name == "orchestration-guidance"),
            "main request #{idx} must keep `orchestration-guidance` out of cached request.system: {:?}",
            req.system.iter().map(|p| &p.name).collect::<Vec<_>>()
        );
        let req_texts = flatten_request_texts(req);
        assert!(
            req_texts.contains("never call them directly; dispatch workspace file mutations"),
            "main request #{idx} lost orchestration guidance from reminder tail:\n{req_texts}"
        );
    }

    // Extract the spawned worker's agentId from main request #2's ToolResult so Turn 2 can pass `resume`.
    let stage1_agent_id =
        extract_agent_id_from_tool_results(&main_reqs_turn1[1]).unwrap_or_else(|| {
            panic!(
                "main step 2 must contain Stage 1 agentId in tool result; messages={:?}",
                main_reqs_turn1[1].messages
            )
        });

    // 2. Executor Stage 1 request MUST receive `EXECUTOR_SYSTEM_ROLE` rather than built-in
    //    `general-purpose`'s prompt, and MUST NOT inherit main-only `orchestration-guidance`.
    let exec_reqs_after_stage1 = executor.captured_requests();
    assert_eq!(exec_reqs_after_stage1.len(), 1);
    let exec_stage1_sys: Vec<String> = exec_reqs_after_stage1[0]
        .system
        .iter()
        .map(|p| {
            format!(
                "{}: {}",
                p.name.try_to_utf8().unwrap(),
                p.text.try_to_utf8().unwrap()
            )
        })
        .collect();
    let joined_exec_sys = exec_stage1_sys.join("\n");
    assert!(
        joined_exec_sys.contains("dedicated serial workspace executor"),
        "executor system prompt missing EXECUTOR_SYSTEM_ROLE:\n{joined_exec_sys}"
    );
    assert!(
        !joined_exec_sys.contains("You are a general-purpose sub-agent"),
        "built-in general-purpose prompt must not shadow EXECUTOR_SYSTEM_ROLE:\n{joined_exec_sys}"
    );
    assert!(
        exec_reqs_after_stage1[0]
            .system
            .iter()
            .all(|p| p.name != "orchestration-guidance"),
        "executor child must not inherit main-only orchestration-guidance"
    );

    // Compact the main conversation to simulate the post-compaction boundary where 95.7% of
    // PLANNER_EDIT_GATE collisions previously occurred.
    let compact_outcome = session.compact(None).await.expect("compact must succeed");
    assert!(
        compact_outcome.compacted,
        "expected compaction to run: {:?}",
        compact_outcome.reason
    );

    // Queue Turn 2 scripts on main: resume the Stage 1 worker with expanded Stage 2 files, then finish.
    {
        let mut steps = main.steps.lock().unwrap();
        steps.push_back(ScriptStep::Immediate(tool_call_reply_with_sig(
            "call-stage-2",
            "orchestrate_execution",
            json!({
                "description": "Stage 2 expanded files via resume",
                "plan": "Extend changes to adjacent module files and verify.",
                "resume": stage1_agent_id
            }),
            Some("sig-stage-2"),
        )));
        steps.push_back(ScriptStep::Immediate(text_reply(
            "Both stages completed cleanly.",
        )));
    }

    let turn2 = session
        .run(
            Input::Text("Continue with Stage 2.".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn2.error.is_none(), "turn2 failed: {:?}", turn2.error);

    let all_main_reqs = main.captured_requests();
    assert!(
        all_main_reqs.len() >= 5,
        "expected Turn 1 (2) + compact (1) + Turn 2 (2) main requests, got {}",
        all_main_reqs.len()
    );
    let post_compact_req = &all_main_reqs[3];
    assert!(
        !post_compact_req
            .system
            .iter()
            .any(|part| part.name == "orchestration-guidance"),
        "post-compaction main request must keep `orchestration-guidance` out of cached request.system"
    );
    let post_compact_messages = flatten_message_texts(post_compact_req);
    assert!(
        post_compact_messages.contains("never call them directly; dispatch workspace file mutations")
            && post_compact_messages.contains("Workspace edit orchestration is active")
            && post_compact_messages.contains("including after context compaction"),
        "post-compaction runtime reminder must explicitly restate both orchestration guidance and edit gate:\n{post_compact_messages}"
    );

    // Verify Stage 2 (`resume`) hit the same executor with `EXECUTOR_RESUME_ROLE_HEADER` and kept
    // `EXECUTOR_SYSTEM_ROLE`.
    let all_exec_reqs = executor.captured_requests();
    assert_eq!(
        all_exec_reqs.len(),
        2,
        "expected Stage 1 + resumed Stage 2 on executor"
    );
    let resumed_messages = flatten_message_texts(&all_exec_reqs[1]);
    assert!(
        resumed_messages.contains(
            "continuing as the execution model for the next stage prepared by the main planning model"
        ) && resumed_messages.contains("legitimately updates or extends earlier stage file lists")
            && !resumed_messages.contains("subagent-message-origin")
            && !resumed_messages.contains("\"userInitiated\":false"),
        "resumed stage must carry explicit stage-continuation scope authorization:\n{resumed_messages}"
    );

    // Verify direct main-model `write` remains mechanically blocked by `PLANNER_EDIT_GATE` too.
    {
        let mut steps = main.steps.lock().unwrap();
        steps.push_back(ScriptStep::Immediate(tool_call_reply_with_sig(
            "call-illegal-write",
            "write",
            json!({
                "path": "/tmp/should-not-write-from-planner.txt",
                "content": "blocked"
            }),
            Some("sig-write"),
        )));
        steps.push_back(ScriptStep::Immediate(text_reply(
            "Acknowledged planner edit gate.",
        )));
    }
    let turn3 = session
        .run(
            Input::Text("Try direct write.".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn3.error.is_none());
    let final_req = main.captured_requests().pop().unwrap();
    let saw_gate_refusal = final_req.messages.iter().any(|m| match m {
        Message::ToolResult(tr) => {
            tr.is_error
                && tr.content.iter().any(|o| match o {
                    klaus_agent_core::schemas::content::OutputBlock::Text(t) => t
                        .text
                        .try_to_utf8()
                        .unwrap_or_default()
                        .contains("Orchestration mode is active: dispatch workspace edits through orchestrate_execution"),
                    _ => false,
                })
        }
        _ => false,
    });
    assert!(
        saw_gate_refusal,
        "planner edit gate must still block direct write"
    );
}

#[tokio::test(start_paused = true)]
async fn stage_cache_keepalive_refreshes_eligible_main_model_cache_during_long_foreign_stage() {
    let main = ScriptedProvider::new(
        "anthropic",
        "claude-sonnet-4-6",
        vec![
            // Step 1: Main model warms >= 16,384 cache tokens and dispatches a 250s stage (> 240s TTL refresh).
            ScriptStep::Immediate(tool_call_reply(
                "call-long-stage",
                "orchestrate_execution",
                json!({
                    "description": "Run full acceptance suite",
                    "plan": "Execute full build and test suite."
                }),
            )),
            // Step 2: Background stage keep-alive ping fires at t = 240s (`max_output_tokens == 1`).
            ScriptStep::Immediate(text_reply("k")),
            // Step 3: Main model post-stage synthesis at t = 250s.
            ScriptStep::Immediate(text_reply("Acceptance suite passed.")),
        ],
        true,
    );
    let executor = ScriptedProvider::new(
        "openai",
        "gpt-6.2-sol",
        vec![ScriptStep::Delayed(
            Duration::from_secs(250),
            text_reply("250s suite completed."),
        )],
        false,
    );

    let (_process, _temp_dir, session) = build_orchestrated_session(
        main.clone(),
        executor.clone(),
        json!({
            "model": "claude-sonnet-4-6",
            "prewarm": true
        }),
    )
    .await;

    let turn = session
        .run(
            Input::Text("Run full acceptance verification.".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn.error.is_none(), "turn failed: {:?}", turn.error);

    let main_reqs = main.captured_requests();
    assert_eq!(
        main_reqs.len(),
        3,
        "expected initial step + 240s stage keep-alive ping + post-stage step, got {}",
        main_reqs.len()
    );
    assert_eq!(
        main_reqs[1].max_output_tokens, 1,
        "second main request during 250s foreign stage must be the 1-token cache keep-alive ping"
    );
    assert_eq!(
        main_reqs[1].messages.len(),
        main_reqs[0].messages.len(),
        "stage keep-alive ping must replay the exact prefix from step 1 without mutating history"
    );
    assert!(
        main_reqs[2].messages.len() > main_reqs[0].messages.len(),
        "third main request must be the post-stage continuation carrying the stage tool result"
    );
}

#[tokio::test]
async fn mid_turn_execution_mode_switches_take_effect_only_on_next_user_message() {
    use klaus_agent_core::engine::message_queue::{QueuePriority, SteerDelivery};
    use klaus_agent_core::engine::session::{EnqueueOptions, InferencePublication};

    let main = ScriptedProvider::new("anthropic", "gemini-4-carbon-high", Vec::new(), false);
    let executor = ScriptedProvider::new("openai", "gpt-6.2-sol", Vec::new(), false);
    let (_process, _temp_dir, session) =
        build_orchestrated_session(main.clone(), executor.clone(), json!({})).await;

    let reconfigure_mode = {
        let session = session.clone();
        let main = main.clone();
        let executor = executor.clone();
        move |ultra_mode: bool, orchestration_mode: bool| {
            let cfg = klaus_agent_core::engine::session::resolve_config(json!({
                "model": "gemini-4-carbon-high",
                "ultraMode": ultra_mode,
                "approvalPolicy": "never",
                "sandboxMode": "danger-full-access",
                "prewarm": false,
                "fork": false,
                "autoMemory": false,
                "agentMemory": false,
                "autoDream": false,
                "memoryRecall": false,
                "speculativeCompaction": false,
                "earlyMicrocompact": false,
                "idleMicrocompact": false,
                "compactionSelfCheck": false,
                "loopDetection": false,
                "compactBufferTokens": 0,
                "maxOutputTokens": 4096
            }))
            .expect("resolve_config must succeed");
            let orch_target = orchestration_mode.then(|| {
                InferenceTargetState::Ready(InferenceTarget {
                    source: "codex".into(),
                    model_id: "gpt-6.2-sol".into(),
                    model: "gpt-6.2-sol".into(),
                    provider: executor.clone(),
                    review_requirements: None,
                    pricing: vec![("gpt-6.2-sol".into(), pricing_entry())],
                })
            });
            session
                .reconfigure_inference_with_targets(
                    main.clone(),
                    cfg,
                    None,
                    Some(vec![("gemini-4-carbon-high".into(), pricing_entry())]),
                    InferencePublication {
                        expected_revision: session.model_revision(),
                        change_id: None,
                        targets: None,
                        advisor_target: None,
                        orchestrator_target: orch_target,
                        orchestration_mode,
                        orchestrator_fallback_to_main: true,
                        feature_targets: Default::default(),
                        source: None,
                        rates: None,
                        publication_key: None,
                        review_requirements: None,
                    },
                )
                .expect("reconfigure execution mode must succeed");
        }
    };

    let flatten_request_texts = |req: &ModelRequest| -> String {
        format!(
            "{}\n{}",
            req.system
                .iter()
                .map(|p| p.text.try_to_utf8().unwrap_or_default())
                .collect::<Vec<_>>()
                .join("\n"),
            flatten_message_texts(req)
        )
    };

    // Start in Default mode (both ultra_mode and orchestration_mode off).
    reconfigure_mode(false, false);

    // Turn 1: Step 0 reconfigures mid-turn to Parallel (`ultra_mode = true`) while calling `think`.
    // Step 1 (tool-result continuation) MUST remain in Default mode.
    {
        let reconfigure = reconfigure_mode.clone();
        let mut steps = main.steps.lock().unwrap();
        steps.push_back(ScriptStep::WithHook(
            Box::new(move || {
                reconfigure(true, false);
            }),
            tool_call_reply("call-1", "think", json!({ "thought": "checking step 0" })),
        ));
        steps.push_back(ScriptStep::Immediate(text_reply("Turn 1 finished.")));
    }
    let turn1 = session
        .run(
            Input::Text("Run first turn in default mode.".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn1.error.is_none(), "turn1 failed: {:?}", turn1.error);

    let reqs_after_t1 = main.captured_requests();
    assert_eq!(reqs_after_t1.len(), 2);
    for (idx, req) in reqs_after_t1.iter().enumerate() {
        assert!(
            req.tools.iter().any(|t| t.name == "orchestrate_execution"),
            "Turn 1 step {idx} must keep orchestrate_execution in the stable root tool table"
        );
        let all_texts = flatten_request_texts(req);
        assert!(
            !all_texts.contains("Workspace edit orchestration is active"),
            "Turn 1 step {idx} must not activate Orchestration guidance in Default mode"
        );
        assert!(
            !all_texts.contains("Proactive multi-agent delegation is active"),
            "Turn 1 step {idx} must not activate Parallel mode mid-turn before a user message"
        );
    }

    // Empty-input `Continue` turn (not a user message) must ALSO keep the latched Default mode.
    main.steps
        .lock()
        .unwrap()
        .push_back(ScriptStep::Immediate(text_reply("Continued.")));
    let cont_turn = session
        .run(Input::Parts(Vec::new()), TurnOptions::default())
        .await;
    assert!(
        cont_turn.error.is_none(),
        "continue turn failed: {:?}",
        cont_turn.error
    );
    let cont_req = main.captured_requests().pop().unwrap();
    let cont_texts = flatten_request_texts(&cont_req);
    assert!(
        !cont_texts.contains("Proactive multi-agent delegation is active"),
        "Empty Continue turn must not latch pending Parallel mode without a user message"
    );

    // Turn 2: Next real user message latches Parallel (`ultra_mode = true`) on Step 0.
    // During Step 0, user switches to Orchestrate (`orchestration_mode = true`) AND sends a
    // mid-turn human user steer (`SteerDelivery::User`), so Step 1 activates Orchestrate!
    {
        let reconfigure = reconfigure_mode.clone();
        let session_for_steer = session.clone();
        let mut steps = main.steps.lock().unwrap();
        steps.push_back(ScriptStep::WithHook(
            Box::new(move || {
                reconfigure(false, true);
                session_for_steer
                    .enqueue(
                        Input::Text("User steer switching to orchestration.".into()),
                        EnqueueOptions {
                            priority: Some(QueuePriority::Now),
                            delivery: Some(SteerDelivery::User),
                            ..Default::default()
                        },
                    )
                    .expect("user steer must enqueue");
            }),
            tool_call_reply("call-2", "think", json!({ "thought": "parallel step 0" })),
        ));
        steps.push_back(ScriptStep::Immediate(text_reply(
            "Turn 2 finished in Orchestrate mode.",
        )));
    }
    let turn2 = session
        .run(
            Input::Text("User message activating Parallel mode.".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn2.error.is_none(), "turn2 failed: {:?}", turn2.error);

    let all_reqs = main.captured_requests();
    assert_eq!(all_reqs.len(), 5);
    let t2_step0 = &all_reqs[3];
    let t2_step0_texts = flatten_request_texts(t2_step0);
    assert!(
        t2_step0_texts.contains("Proactive multi-agent delegation is active"),
        "Turn 2 step 0 (next user message) must activate Parallel mode:\n{t2_step0_texts}"
    );
    assert!(
        !t2_step0_texts.contains("Workspace edit orchestration is active"),
        "Turn 2 step 0 must not activate orchestration guidance before Orchestrate is latched:\n{t2_step0_texts}"
    );

    let t2_step1 = &all_reqs[4];
    assert_eq!(
        t2_step0.tools, t2_step1.tools,
        "Root tool schemas must stay byte-identical across Parallel -> Orchestrate switch"
    );
    assert_eq!(
        t2_step0.system, t2_step1.system,
        "Cached system prompt parts must stay byte-identical across Parallel -> Orchestrate switch"
    );
    let t2_step1_texts = flatten_request_texts(t2_step1);
    assert!(
        t2_step1_texts.contains("Workspace edit orchestration is active")
            && t2_step1_texts.contains("never call them directly; dispatch workspace file mutations"),
        "Turn 2 step 1 after human user steer must deliver orchestration guidance in reminder tail:\n{t2_step1_texts}"
    );
}

#[tokio::test]
async fn cross_mode_switches_preserve_prefix_bytes_and_enforce_runtime_gates() {
    use klaus_agent_core::engine::session::{
        resolve_config, InferencePublication, InferenceTarget, InferenceTargetState,
    };
    use klaus_agent_core::planning::CollaborationMode;

    for (provider_name, model_id, source_name) in [
        ("anthropic", "claude-opus-4-6", "subscription"),
        ("gemini", "gemini-2.5-pro", "gemini"),
        ("gemini", "gemini-2.5-pro", "antigravity"),
        ("openai", "gpt-5.4", "codex"),
        ("openai", "kimi-k2.5", "kimi"),
    ] {
        let main = ScriptedProvider::new(provider_name, model_id, Vec::new(), false);
        let executor = ScriptedProvider::new(
            "openai",
            "gpt-6.2-sol",
            vec![ScriptStep::Immediate(text_reply(
                "Executor stage completed.",
            ))],
            false,
        );
        let (_process, temp_dir, session) = build_orchestrated_session(
            main.clone(),
            executor.clone(),
            json!({
                "modelSource": {
                    "source": source_name,
                    "modelId": model_id,
                    "selection": format!("{source_name}:{model_id}")
                },
                "requestUserInputDefault": false
            }),
        )
        .await;

        let reconfigure_mode = |ultra_mode: bool, orchestration_mode: bool| {
            let cfg = resolve_config(json!({
                "model": model_id,
                "modelSource": {
                    "source": source_name,
                    "modelId": model_id,
                    "selection": format!("{source_name}:{model_id}")
                },
                "requestUserInputDefault": false,
                "ultraMode": ultra_mode,
                "prewarm": false,
                "autoMemory": false,
                "agentMemory": false,
                "autoDream": false,
                "memoryRecall": false,
                "speculativeCompaction": false,
                "earlyMicrocompact": false,
                "idleMicrocompact": false,
                "compactionSelfCheck": false,
                "loopDetection": false,
                "compactBufferTokens": 0,
                "maxOutputTokens": 4096
            }))
            .expect("resolve_config must succeed");
            let orch_target = Some(InferenceTargetState::Ready(InferenceTarget {
                source: "codex".into(),
                model_id: "gpt-6.2-sol".into(),
                model: "gpt-6.2-sol".into(),
                provider: executor.clone(),
                review_requirements: None,
                pricing: vec![("gpt-6.2-sol".into(), pricing_entry())],
            }));
            session
                .reconfigure_inference_with_targets(
                    main.clone(),
                    cfg,
                    None,
                    Some(vec![(model_id.to_string(), pricing_entry())]),
                    InferencePublication {
                        expected_revision: session.model_revision(),
                        change_id: None,
                        targets: None,
                        advisor_target: None,
                        orchestrator_target: orch_target,
                        orchestration_mode,
                        orchestrator_fallback_to_main: true,
                        feature_targets: Default::default(),
                        source: Some((source_name.to_string(), model_id.to_string())),
                        rates: None,
                        publication_key: None,
                        review_requirements: None,
                    },
                )
                .expect("reconfigure execution mode must succeed");
        };

        // Turn 1: Start in Default mode. Verify `orchestrate_execution` stays direct while
        // `request_user_input` stays deferred across modes and both refuse in Default mode.
        reconfigure_mode(false, false);
        {
            let mut steps = main.steps.lock().unwrap();
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t1-load-rui",
                "tool_search",
                json!({ "query": "select:request_user_input" }),
            )));
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t1-orch",
                "orchestrate_execution",
                json!({ "description": "try inactive orchestrate", "plan": "noop" }),
            )));
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t1-rui",
                "request_user_input",
                json!({
                    "questions": [{
                        "id": "q1",
                        "header": "Mode",
                        "question": "Which option?",
                        "options": [
                            { "label": "A", "description": "Option A" },
                            { "label": "B", "description": "Option B" }
                        ]
                    }]
                }),
            )));
            steps.push_back(ScriptStep::Immediate(text_reply("Turn 1 default done.")));
        }
        let res1 = session
            .run(
                Input::Text("Turn 1 default request.".into()),
                TurnOptions::default(),
            )
            .await;
        assert!(
            res1.error.is_none(),
            "{source_name} turn1 failed: {:?}",
            res1.error
        );
        let reqs_t1 = main.captured_requests();
        assert_eq!(
            reqs_t1.len(),
            4,
            "{source_name} expected 4 requests in turn 1"
        );
        assert!(
            !reqs_t1[0].tools.iter().any(|t| {
                t.name
                    .try_to_utf8()
                    .is_ok_and(|name| name.eq_ignore_ascii_case("request_user_input"))
            }),
            "{source_name} request_user_input must remain deferred before tool_search"
        );
        let t1_final_msgs = flatten_message_texts(&reqs_t1[3]);
        assert!(
            t1_final_msgs.contains("orchestrate_execution is only active when Orchestration mode is enabled"),
            "{source_name} Turn 1 must refuse orchestrate_execution in Default mode:\n{t1_final_msgs}"
        );
        assert!(
            t1_final_msgs.contains("request_user_input is unavailable in Default mode"),
            "{source_name} Turn 1 must refuse request_user_input in Default mode:\n{t1_final_msgs}"
        );

        let baseline_tools = reqs_t1[3].tools.clone();
        let baseline_system = reqs_t1[0].system.clone();
        for tool_name in [
            "orchestrate_execution",
            "tool_search",
            "update_plan",
            "write",
            "edit",
            "multi_edit",
        ] {
            assert!(
                baseline_tools.iter().any(|t| {
                    t.name
                        .try_to_utf8()
                        .is_ok_and(|name| name.eq_ignore_ascii_case(tool_name))
                }),
                "{source_name} baseline root tools must include `{tool_name}`"
            );
        }

        // Turn 2: Switch Default -> Orchestrate. Verify `tools`, `system`, and all Turn 1
        // messages remain 100% byte-identical, direct `write` is gated, and `orchestrate_execution` works.
        reconfigure_mode(false, true);
        let blocked_path = temp_dir.path().join(format!("blocked-{source_name}.txt"));
        {
            let mut steps = main.steps.lock().unwrap();
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t2-write",
                "write",
                json!({ "path": blocked_path.to_string_lossy(), "content": "nope" }),
            )));
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t2-orch",
                "orchestrate_execution",
                json!({ "description": "run stage", "plan": "Update target file." }),
            )));
            steps.push_back(ScriptStep::Immediate(text_reply(
                "Turn 2 orchestrate done.",
            )));
        }
        let res2 = session
            .run(
                Input::Text("Turn 2 orchestrate request.".into()),
                TurnOptions::default(),
            )
            .await;
        assert!(
            res2.error.is_none(),
            "{source_name} turn2 failed: {:?}",
            res2.error
        );
        let reqs_t2 = main.captured_requests();
        let t2_first = &reqs_t2[4];
        let t2_last = &reqs_t2[6];
        assert_eq!(
            t2_first.tools, baseline_tools,
            "{source_name} Default -> Orchestrate tools drifted"
        );
        assert_eq!(
            t2_first.system, baseline_system,
            "{source_name} Default -> Orchestrate system drifted"
        );
        assert_eq!(
            &t2_first.messages[..reqs_t1[3].messages.len()],
            reqs_t1[3].messages.as_slice(),
            "{source_name} Default -> Orchestrate mutated Turn 1 message prefix"
        );
        let t2_msgs = flatten_message_texts(t2_last);
        assert!(
            t2_msgs.contains("Workspace edit orchestration is active")
                && t2_msgs.contains("Executor stage completed."),
            "{source_name} Turn 2 must enforce planner edit gate and run orchestrate_execution:\n{t2_msgs}"
        );

        // Turn 3: Switch Orchestrate -> Parallel (`ultra_mode = true`).
        reconfigure_mode(true, false);
        main.steps
            .lock()
            .unwrap()
            .push_back(ScriptStep::Immediate(text_reply("Turn 3 parallel done.")));
        let res3 = session
            .run(
                Input::Text("Turn 3 parallel request.".into()),
                TurnOptions::default(),
            )
            .await;
        assert!(
            res3.error.is_none(),
            "{source_name} turn3 failed: {:?}",
            res3.error
        );
        let reqs_t3 = main.captured_requests();
        let t3_req = &reqs_t3[7];
        assert_eq!(
            t3_req.tools, baseline_tools,
            "{source_name} Orchestrate -> Parallel tools drifted"
        );
        assert_eq!(
            t3_req.system, baseline_system,
            "{source_name} Orchestrate -> Parallel system drifted"
        );
        assert_eq!(
            &t3_req.messages[..t2_last.messages.len()],
            t2_last.messages.as_slice(),
            "{source_name} Orchestrate -> Parallel mutated prior message prefix"
        );
        let t3_tail = flatten_message_texts(&ModelRequest {
            messages: t3_req.messages[t2_last.messages.len()..].to_vec(),
            ..t3_req.clone()
        });
        assert!(
            t3_tail.contains("Proactive multi-agent delegation is active"),
            "{source_name} Turn 3 tail must activate Parallel delegation:\n{t3_tail}"
        );

        // Turn 4: Switch Parallel -> Plan (`CollaborationMode::Plan`).
        // Verify `tools`, `system`, and all Turn 1..3 messages remain byte-identical,
        // and `update_plan`, `write`, and `orchestrate_execution` all refuse in Plan mode.
        reconfigure_mode(false, false);
        session
            .planning_runtime()
            .set_mode(CollaborationMode::Plan, None)
            .expect("set Plan mode");
        {
            let mut steps = main.steps.lock().unwrap();
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t4-up",
                "update_plan",
                json!({ "plan": [{ "step": "Check", "status": "in_progress" }] }),
            )));
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t4-write",
                "write",
                json!({ "path": blocked_path.to_string_lossy(), "content": "plan-blocked" }),
            )));
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t4-orch",
                "orchestrate_execution",
                json!({ "description": "plan-orch", "plan": "nope" }),
            )));
            steps.push_back(ScriptStep::Immediate(text_reply("Turn 4 plan done.")));
        }
        let res4 = session
            .run(
                Input::Text("Turn 4 plan request.".into()),
                TurnOptions::default(),
            )
            .await;
        assert!(
            res4.error.is_none(),
            "{source_name} turn4 failed: {:?}",
            res4.error
        );
        let reqs_t4 = main.captured_requests();
        let t4_first = &reqs_t4[8];
        let t4_last = &reqs_t4[11];
        assert_eq!(
            t4_first.tools, baseline_tools,
            "{source_name} Parallel -> Plan tools drifted"
        );
        assert_eq!(
            t4_first.system, baseline_system,
            "{source_name} Parallel -> Plan system drifted"
        );
        assert_eq!(
            &t4_first.messages[..t3_req.messages.len()],
            t3_req.messages.as_slice(),
            "{source_name} Parallel -> Plan mutated prior message prefix"
        );
        let t4_tail = flatten_message_texts(&ModelRequest {
            messages: t4_last.messages[t3_req.messages.len()..].to_vec(),
            ..t4_last.clone()
        });
        assert!(
            t4_tail.contains("# Collaboration Mode: Plan")
                && t4_tail.contains("not allowed in Plan mode")
                && t4_tail.contains("Plan mode is read-only; no mutating actions are permitted."),
            "{source_name} Turn 4 must activate Plan mode and refuse execution/write tools:\n{t4_tail}"
        );
        assert!(
            !blocked_path.exists(),
            "{source_name} Plan mode must not write files"
        );

        // Turn 5: Switch Plan -> Default (`CollaborationMode::Default`).
        // Verify prefix remains byte-identical and `update_plan` works again.
        session
            .planning_runtime()
            .set_mode(CollaborationMode::Default, None)
            .expect("set Default mode");
        {
            let mut steps = main.steps.lock().unwrap();
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t5-up",
                "update_plan",
                json!({ "plan": [{ "step": "Execute", "status": "completed" }] }),
            )));
            steps.push_back(ScriptStep::Immediate(text_reply(
                "Turn 5 back to default done.",
            )));
        }
        let res5 = session
            .run(
                Input::Text("Turn 5 default request.".into()),
                TurnOptions::default(),
            )
            .await;
        assert!(
            res5.error.is_none(),
            "{source_name} turn5 failed: {:?}",
            res5.error
        );
        let reqs_t5 = main.captured_requests();
        let t5_first = &reqs_t5[12];
        let t5_last = &reqs_t5[13];
        assert_eq!(
            t5_first.tools, baseline_tools,
            "{source_name} Plan -> Default tools drifted"
        );
        assert_eq!(
            t5_first.system, baseline_system,
            "{source_name} Plan -> Default system drifted"
        );
        assert_eq!(
            &t5_first.messages[..t4_last.messages.len()],
            t4_last.messages.as_slice(),
            "{source_name} Plan -> Default mutated prior message prefix"
        );
        let t5_tail = flatten_message_texts(&ModelRequest {
            messages: t5_last.messages[t4_last.messages.len()..].to_vec(),
            ..t5_last.clone()
        });
        assert!(
            t5_tail.contains("# Collaboration Mode: Default") && t5_tail.contains("Plan updated"),
            "{source_name} Turn 5 must restore Default mode and allow update_plan:\n{t5_tail}"
        );

        // Turn 6: Activate Goal mode (`create_goal`) and complete it (`update_goal`),
        // proving Default <-> Goal transitions also leave `tools`, `system`, and all
        // prior messages 100% byte-identical.
        {
            let mut steps = main.steps.lock().unwrap();
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t6-goal-create",
                "create_goal",
                json!({ "objective": "Deliver zero-cache-miss mode switching" }),
            )));
            steps.push_back(ScriptStep::Immediate(tool_call_reply(
                "t6-goal-done",
                "update_goal",
                json!({ "status": "complete" }),
            )));
            steps.push_back(ScriptStep::Immediate(text_reply("Turn 6 goal completed.")));
        }
        let res6 = session
            .run(
                Input::Text("Turn 6 goal request.".into()),
                TurnOptions::default(),
            )
            .await;
        assert!(
            res6.error.is_none(),
            "{source_name} turn6 failed: {:?}",
            res6.error
        );
        let reqs_t6 = main.captured_requests();
        let t6_first = &reqs_t6[13];
        let t6_mid = &reqs_t6[14];
        let t6_last = &reqs_t6[15];
        for (step_label, req) in [("step0", t6_first), ("step1", t6_mid), ("step2", t6_last)] {
            assert_eq!(
                req.tools, baseline_tools,
                "{source_name} Default <-> Goal ({step_label}) tools drifted"
            );
            assert_eq!(
                req.system, baseline_system,
                "{source_name} Default <-> Goal ({step_label}) system drifted"
            );
        }
        assert_eq!(
            &t6_first.messages[..t5_last.messages.len()],
            t5_last.messages.as_slice(),
            "{source_name} Default -> Goal mutated prior message prefix"
        );
    }
}
