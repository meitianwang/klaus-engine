//! Defect: Goal mode allowed premature `update_goal({"status": "complete"})` transitions
//! and lost the verbatim objective + completion audit contract after mid-turn compaction.
//! Root cause: Turn-1 submissions reused continuation retrospectives, mid-turn compaction
//! dropped meta goal prompts while omitting >700-byte objectives from retained instructions,
//! and `update_goal(complete)` lacked mechanical checks for parallel work batches, open
//! progress checklists, and post-edit verification audits.
//! Work item: 20261206 cache-safe goal completion contract and verification gate.

use super::goal_stream_fixture::{idle, session_slot, text_events, usage, Fixture, WAIT};
use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};
use futures::StreamExt;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::deps::{CompactionResult, Compactor};
use klaus_agent_core::engine::session::Turn;
use klaus_agent_core::goal::types::ThreadGoalStatus;
use klaus_agent_core::runtime_process::{
    remove_process_environment_var, set_process_environment_var, RuntimeProcessContext,
};
use klaus_agent_core::runtime_values::{runtime_json, RuntimeJson, RuntimeString};
use klaus_agent_core::schemas::config::ResolvedConfig;
use klaus_agent_core::schemas::content::{ContentBlock, OutputBlock};
use klaus_agent_core::schemas::message::{CompactBoundaryMessage, Message};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::tools::builtins::{
    read::create_read_tool, task_tools::create_task_write_tool, write::create_write_tool,
};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::events::EngineEvent;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

async fn drain_turn(mut turn: Turn) {
    tokio::time::timeout(WAIT, async {
        let mut completed = 0;
        while let Some(event) = turn.events.next().await {
            match event {
                EngineEvent::TurnCompleted { .. } => completed += 1,
                EngineEvent::TurnFailed { error, .. } => {
                    panic!("unexpected turn failure: {error:?}")
                }
                _ => {}
            }
        }
        assert_eq!(completed, 1, "expected exactly one TurnCompleted event");
    })
    .await
    .expect("scripted turn must settle within timeout");
}

fn tool_batch_events(
    calls: &[(&str, &str, Value)],
    token_usage: klaus_agent_core::schemas::message::Usage,
) -> Vec<ModelStreamEvent> {
    let mut events = vec![ModelStreamEvent::MessageStart {
        model: "goal-stream-lifetime".into(),
    }];
    for (id, name, args) in calls {
        let parsed: RuntimeJson =
            runtime_json::parse(&RuntimeString::from(args.to_string())).unwrap();
        let call_id: RuntimeString = (*id).into();
        events.push(ModelStreamEvent::ToolUseStart {
            id: call_id.clone(),
            name: (*name).into(),
            thought_signature: None,
            tool_kind: None,
            input_format: None,
        });
        events.push(ModelStreamEvent::ToolUseInputDelta {
            id: call_id.clone(),
            partial_json: runtime_json::stringify(&parsed),
        });
        events.push(ModelStreamEvent::ToolUseStop { id: call_id });
    }
    events.push(ModelStreamEvent::MessageStop {
        stop_reason: ModelStopReason::ToolUse,
        usage: token_usage,
    });
    events
}

fn all_user_texts(request: &ModelRequest) -> String {
    let mut combined = String::new();
    for message in &request.messages {
        if let Message::User(user) = message {
            for block in &user.content {
                if let ContentBlock::Text(text) = block {
                    if let Ok(utf8) = text.text.try_to_utf8() {
                        combined.push_str(&utf8);
                        combined.push('\n');
                    }
                }
            }
        }
    }
    combined
}

fn find_tool_result(request: &ModelRequest, tool_use_id: &str) -> (bool, String) {
    for message in &request.messages {
        if let Message::ToolResult(result) = message {
            if result.tool_use_id == tool_use_id {
                let text = result
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        OutputBlock::Text(t) => t.text.try_to_utf8().ok(),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                return (result.is_error, text);
            }
        }
    }
    panic!("missing tool_result for {tool_use_id}");
}

#[tokio::test]
async fn initial_submission_uses_kickoff_contract_and_continuation_uses_followup_contract() {
    let slot = session_slot();
    let fixture = Fixture::new(&slot, |_, _, call| {
        assert!(
            call < 2,
            "expected initial submission turn plus one automatic continuation"
        );
        Box::pin(futures::stream::iter(text_events(
            "Completed incremental milestone; leaving goal active.",
            usage(10, 5),
        )))
    })
    .await;

    let objective: RuntimeString =
        "Deliver multi-module feature A, feature B, and passing integration checks.".into();
    fixture
        .session
        .set_thread_goal(Some(objective.clone()), None, Some(Some(50_000)))
        .await
        .unwrap();
    let goal_id = fixture
        .session
        .thread_goal()
        .await
        .unwrap()
        .unwrap()
        .goal_id;
    fixture
        .session
        .record_submitted_goal_objective("kickoff-vs-continuation".into(), objective.clone(), None)
        .await
        .unwrap();
    fixture.session.mark_goal_submission_pending(&goal_id);

    // Turn 1: initial human goal submission.
    drain_turn(idle(&fixture.session).await).await;
    // Turn 2: automatic goal continuation.
    drain_turn(idle(&fixture.session).await).await;

    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);

    // Cache-safety invariant: system prompt and tool declarations stay byte-identical.
    assert_eq!(requests[0].system, requests[1].system);
    assert_eq!(requests[0].tools, requests[1].tools);

    let turn_1_text = all_user_texts(&requests[0]);
    assert!(turn_1_text.contains("Begin pursuing the active thread goal."));
    assert!(turn_1_text.contains("Execution priority:"));
    assert!(turn_1_text.contains("Scope decomposition:"));
    assert!(turn_1_text.contains("Completion audit:"));
    assert!(
        !turn_1_text.contains("No-progress check:"),
        "initial submission turn must not ask to classify a prior goal turn"
    );

    let turn_2_text = all_user_texts(&requests[1]);
    assert!(turn_2_text.contains("Continue working toward the active thread goal."));
    assert!(turn_2_text.contains("No-progress check:"));
    assert!(turn_2_text.contains("Completion audit:"));

    fixture.finish().await;
}

#[tokio::test]
async fn checklist_and_parallel_batch_gates_prevent_unfinished_goal_completion() {
    let slot = session_slot();
    let root_slot = Arc::new(Mutex::new(PathBuf::new()));
    let root_for_handler = root_slot.clone();

    let fixture = Fixture::with_tools(
        &slot,
        vec![
            create_read_tool(),
            create_write_tool(),
            create_task_write_tool(),
        ],
        move |_, _, call| {
            let file_path = root_for_handler
                .lock()
                .unwrap()
                .join("module_a.txt")
                .to_string_lossy()
                .into_owned();
            let events = match call {
                0 => tool_batch_events(
                    &[
                        (
                            "call-write-0",
                            "write",
                            json!({"path": file_path, "content": "module A partial\n"}),
                        ),
                        (
                            "call-complete-parallel",
                            "call_mcp_tool",
                            json!({"name": "update_goal", "arguments": {"status": "complete"}}),
                        ),
                    ],
                    usage(20, 10),
                ),
                1 => tool_batch_events(
                    &[(
                        "call-plan-open",
                        "update_plan",
                        json!({
                            "plan": [
                                {"step": "Implement module A", "status": "completed"},
                                {"step": "Implement module B", "status": "pending"}
                            ]
                        }),
                    )],
                    usage(20, 10),
                ),
                2 => tool_batch_events(
                    &[(
                        "call-complete-open-plan",
                        "call_mcp_tool",
                        json!({"name": "update_goal", "arguments": {"status": "complete"}}),
                    )],
                    usage(20, 10),
                ),
                3 => tool_batch_events(
                    &[
                        (
                            "call-plan-close",
                            "update_plan",
                            json!({
                                "plan": [
                                    {"step": "Implement module A", "status": "completed"},
                                    {"step": "Implement module B", "status": "completed"}
                                ]
                            }),
                        ),
                        (
                            "call-task-open",
                            "TaskWrite",
                            json!({
                                "tasks": [
                                    {"id": "t1", "subject": "Verify module B integration", "status": "in_progress"}
                                ]
                            }),
                        ),
                    ],
                    usage(20, 10),
                ),
                4 => tool_batch_events(
                    &[(
                        "call-complete-open-task",
                        "call_mcp_tool",
                        json!({"name": "update_goal", "arguments": {"status": "complete"}}),
                    )],
                    usage(20, 10),
                ),
                5 => text_events("Keeping goal active while verification remains open.", usage(10, 5)),
                other => panic!("unexpected provider call {other}"),
            };
            Box::pin(futures::stream::iter(events))
        },
    )
    .await;
    *root_slot.lock().unwrap() = fixture.config_root().to_path_buf();

    fixture
        .session
        .set_thread_goal(
            Some("Deliver module A and module B with full integration verification.".into()),
            None,
            None,
        )
        .await
        .unwrap();

    drain_turn(idle(&fixture.session).await).await;

    let saved = fixture.session.thread_goal().await.unwrap().unwrap();
    assert_eq!(
        saved.status,
        ThreadGoalStatus::Active,
        "unfinished batches and checklists must never transition the goal to Complete"
    );

    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 6);

    let (parallel_err, parallel_msg) = find_tool_result(&requests[1], "call-complete-parallel");
    assert!(parallel_err, "{parallel_msg}");
    assert!(parallel_msg.contains("same tool batch"), "{parallel_msg}");

    let (plan_err, plan_msg) = find_tool_result(&requests[3], "call-complete-open-plan");
    assert!(plan_err, "{plan_msg}");
    assert!(
        plan_msg.contains("[pending] Implement module B"),
        "{plan_msg}"
    );

    let (task_err, task_msg) = find_tool_result(&requests[5], "call-complete-open-task");
    assert!(task_err, "{task_msg}");
    assert!(
        task_msg.contains("[in_progress] Verify module B integration"),
        "{task_msg}"
    );

    fixture.finish().await;
}

#[tokio::test]
async fn post_work_completion_audit_requires_verification_and_rearms_after_edits() {
    let slot = session_slot();
    let root_slot = Arc::new(Mutex::new(PathBuf::new()));
    let root_for_handler = root_slot.clone();

    let fixture = Fixture::with_tools(
        &slot,
        vec![create_read_tool(), create_write_tool()],
        move |_, _, call| {
            let file_path = root_for_handler
                .lock()
                .unwrap()
                .join("deliverable.txt")
                .to_string_lossy()
                .into_owned();
            let events = match call {
                0 => tool_batch_events(
                    &[(
                        "call-write-draft",
                        "write",
                        json!({"path": file_path, "content": "Section 1 only\n"}),
                    )],
                    usage(15, 8),
                ),
                1 => tool_batch_events(
                    &[(
                        "call-complete-1",
                        "call_mcp_tool",
                        json!({"name": "update_goal", "arguments": {"status": "complete"}}),
                    )],
                    usage(15, 8),
                ),
                2 => tool_batch_events(
                    &[(
                        "call-write-fix",
                        "write",
                        json!({"path": file_path, "content": "Section 1\nSection 2\n"}),
                    )],
                    usage(15, 8),
                ),
                3 => tool_batch_events(
                    &[(
                        "call-complete-after-edit",
                        "call_mcp_tool",
                        json!({"name": "update_goal", "arguments": {"status": "complete"}}),
                    )],
                    usage(15, 8),
                ),
                4 => tool_batch_events(
                    &[("call-read-verify", "read", json!({"path": file_path}))],
                    usage(15, 8),
                ),
                5 => tool_batch_events(
                    &[(
                        "call-complete-verified",
                        "call_mcp_tool",
                        json!({"name": "update_goal", "arguments": {"status": "complete"}}),
                    )],
                    usage(15, 8),
                ),
                6 => text_events(
                    "Verified both Section 1 and Section 2 on disk.",
                    usage(10, 5),
                ),
                other => panic!("unexpected provider call {other}"),
            };
            Box::pin(futures::stream::iter(events))
        },
    )
    .await;
    *root_slot.lock().unwrap() = fixture.config_root().to_path_buf();

    let objective =
        "Write deliverable.txt containing both Section 1 and Section 2 and verify on disk.";
    fixture
        .session
        .set_thread_goal(Some(objective.into()), None, Some(Some(10_000)))
        .await
        .unwrap();

    drain_turn(idle(&fixture.session).await).await;

    let saved = fixture.session.thread_goal().await.unwrap().unwrap();
    assert_eq!(saved.status, ThreadGoalStatus::Complete);

    let requests = fixture.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 7);

    // First premature completion attempt triggers the audit hold with the verbatim objective.
    let (audit_1_err, audit_1_msg) = find_tool_result(&requests[2], "call-complete-1");
    assert!(audit_1_err, "{audit_1_msg}");
    assert!(
        audit_1_msg.contains("Completion audit required before closing this goal."),
        "{audit_1_msg}"
    );
    assert!(audit_1_msg.contains(objective), "{audit_1_msg}");

    // Editing a file during the audit re-arms the completion audit hold.
    let (audit_2_err, audit_2_msg) = find_tool_result(&requests[4], "call-complete-after-edit");
    assert!(audit_2_err, "{audit_2_msg}");
    assert!(
        audit_2_msg.contains("Completion audit required before closing this goal."),
        "{audit_2_msg}"
    );

    // Read-only verification satisfies the audit without re-arming it, allowing completion.
    let (final_err, final_msg) = find_tool_result(&requests[6], "call-complete-verified");
    assert!(!final_err, "{final_msg}");
    assert!(
        final_msg.contains("\"status\": \"complete\""),
        "{final_msg}"
    );

    fixture.finish().await;
}

struct OnceMidTurnCompactor {
    fired: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Compactor for OnceMidTurnCompactor {
    async fn maybe_compact(
        &self,
        messages: &[Message],
        _estimated_tokens: u64,
        config: &ResolvedConfig,
        custom_instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.reactive_compact(messages, config, custom_instructions)
            .await
    }

    async fn reactive_compact(
        &self,
        messages: &[Message],
        _config: &ResolvedConfig,
        _custom_instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        if messages.len() >= 3 && !self.fired.swap(true, Ordering::SeqCst) {
            let mut compacted = vec![Message::CompactBoundary(CompactBoundaryMessage {
                uuid: "mid-turn-compact-boundary".into(),
                summary: "Compacted earlier tool output.".into(),
                native_compaction: None,
            })];
            // Preserve the latest assistant + tool_result pair while dropping the
            // initial meta goal prompt, matching full_compact's meta-user filtering.
            if messages.len() >= 2 {
                compacted.extend_from_slice(&messages[messages.len() - 2..]);
            }
            return CompactionResult {
                messages: compacted,
                freed_tokens: 90_000,
                compacted: true,
                reason: None,
                diagnostics: Vec::new(),
            };
        }
        CompactionResult {
            messages: messages.to_vec(),
            freed_tokens: 0,
            compacted: false,
            reason: None,
            diagnostics: Vec::new(),
        }
    }
}

struct CompactProvider {
    info: ProviderInfo,
    requests: Arc<Mutex<Vec<ModelRequest>>>,
    calls: AtomicUsize,
    file_path: PathBuf,
}

impl ModelProvider for CompactProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }
    fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 200_000,
            max_output_tokens: 8192,
            native_pdf: false,
            vision: false,
            image_limits: None,
            max_media_blocks: None,
        }
    }
    fn stream(&self, request: ModelRequest, _signal: AbortSignal) -> ModelStream {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let path = self.file_path.to_string_lossy().into_owned();
        let events = match call {
            0 => tool_batch_events(
                &[("compact-read-0", "read", json!({"path": path}))],
                usage(190_000, 120),
            ),
            1 => tool_batch_events(
                &[("compact-read-1", "read", json!({"path": path}))],
                usage(8_000, 200),
            ),
            2 => text_events(
                "Continuing toward long objective after compaction.",
                usage(100, 30),
            ),
            other => panic!("unexpected provider call {other}"),
        };
        Box::pin(futures::stream::iter(events))
    }
}

#[tokio::test]
async fn mid_turn_compaction_reinjects_cache_stable_long_goal_contract_once() {
    let home = std::env::temp_dir().join(format!("klaus-goal-compact-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&home).unwrap();
    let sample_file = home.join("spec.txt");
    std::fs::write(&sample_file, "Requirement baseline\n").unwrap();
    let previous = std::env::var_os("KLAUS_CONFIG_DIR");
    set_process_environment_var("KLAUS_CONFIG_DIR", &home);

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let mut options = agent_options(process.clone());
    options.provider = Arc::new(CompactProvider {
        info: ProviderInfo {
            name: "goal-compact-test".into(),
            default_model: "goal-compact-test".into(),
            base_url: None,
            env_key: None,
        },
        requests: requests.clone(),
        calls: AtomicUsize::new(0),
        file_path: sample_file,
    });
    options.tools = Some(vec![create_read_tool()]);
    options.include_default_agents = Some(false);
    options.compactor = Some(Arc::new(OnceMidTurnCompactor {
        fired: Arc::new(AtomicBool::new(false)),
    }));
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(home.join("sessions").to_string_lossy().into_owned()),
        archive_dir: None,
    }));
    let session = Agent::new(options)
        .open_session(
            store,
            StartSessionOptions {
                cwd: Some(home.to_string_lossy().into_owned().into()),
                user_config_dir: Some(home.to_string_lossy().into_owned().into()),
                config: Some(json!({
                    "model": "goal-compact-test",
                    "prewarm": false,
                    "goal": true,
                    "autoMemory": false,
                    "autoDream": false,
                    "memoryRecall": false,
                    "agentMemory": false,
                    "memory": {"enabled": false},
                    "idleMicrocompact": false,
                    "earlyMicrocompact": false,
                    "speculativeCompaction": false,
                    "loopDetection": false,
                    "maxRetries": 0
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Build an objective > 700 JSON bytes so `user_goal_instruction` omits the raw objective.
    let tail_marker = "MANDATORY-REQUIREMENT-SEVEN-END-TO-END-ACCEPTANCE";
    let long_objective = format!(
        "Build the complete seven-stage pipeline without shortcuts: {} — {tail_marker}",
        "stage-specification-and-verification-criteria ".repeat(18)
    );
    assert!(serde_json::to_vec(&long_objective).unwrap().len() > 700);

    session
        .record_user_goal_instruction(Some(&long_objective.clone().into()), None)
        .await
        .unwrap();
    session
        .set_thread_goal(
            Some(long_objective.clone().into()),
            None,
            Some(Some(500_000)),
        )
        .await
        .unwrap();
    let goal_id = session.thread_goal().await.unwrap().unwrap().goal_id;
    session.mark_goal_submission_pending(&goal_id);

    drain_turn(idle(&session).await).await;

    let captured = requests.lock().unwrap().clone();
    assert_eq!(captured.len(), 3);

    // Request 1 (immediately after mid-turn compaction) and Request 2 (one step later with
    // additional token spend) must both carry the verbatim long objective + completion audit
    // and keep the retained goal block byte-identical for prompt cache stability.
    for idx in [1usize, 2usize] {
        let user_texts = all_user_texts(&captured[idx]);
        assert!(
            user_texts.contains(tail_marker),
            "post-compaction request {idx} lost the >700-byte objective tail: {user_texts}"
        );
        assert!(
            user_texts.contains("Completion audit:"),
            "post-compaction request {idx} lost the completion audit contract"
        );
        assert_eq!(
            user_texts
                .matches("Active thread goal preserved across context rewrite.")
                .count(),
            1,
            "retained active goal contract must appear exactly once in request {idx}"
        );
    }

    let retained_in_req_1 = captured[1]
        .messages
        .iter()
        .find(|m| {
            matches!(m, Message::User(u) if u.content.iter().any(|b| matches!(b, ContentBlock::Text(t) if t.text.try_to_utf8().is_ok_and(|s| s.contains("Active thread goal preserved across context rewrite.")))))
        })
        .expect("retained active goal message in request 1");
    let retained_in_req_2 = captured[2]
        .messages
        .iter()
        .find(|m| {
            matches!(m, Message::User(u) if u.content.iter().any(|b| matches!(b, ContentBlock::Text(t) if t.text.try_to_utf8().is_ok_and(|s| s.contains("Active thread goal preserved across context rewrite.")))))
        })
        .expect("retained active goal message in request 2");
    assert_eq!(
        retained_in_req_1, retained_in_req_2,
        "retained active goal fragment must remain byte-identical across subsequent steps"
    );

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
    match previous {
        Some(prev) => set_process_environment_var("KLAUS_CONFIG_DIR", prev),
        None => remove_process_environment_var("KLAUS_CONFIG_DIR"),
    }
    let _ = std::fs::remove_dir_all(&home);
}
