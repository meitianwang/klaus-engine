//! Defect: Under the default `workspace-write` + `on-request` permission policy,
//! every file write/edit tool call made by the orchestration execution worker
//! inside the project directory was denied with
//! `No approval handler available; denied by default.`, whereas an ordinary
//! `task` sub-agent could write to the same project directory without prompting.
//!
//! Root cause: `OrchestratedExecutorGuardTool` (and `OrchestrationPlannerGateTool`)
//! in `tools/builtins/orchestrate.rs` omitted forwarding `Tool::permission_path_kind`,
//! causing wrapped file tools to report `None` instead of `Some(PermissionPathKind::Edit)`
//! so `StaticPermissionEngine::evaluate` skipped both the `WorkspaceWrite`
//! in-workspace allow branch and the sensitive-path edit check.
//! Fixed by: 2026-12-04 orchestration wrapper `permission_path_kind` forwarding fix.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{
    InferenceTarget, InferenceTargetState, Input, Session, TurnOptions,
};
use klaus_agent_core::observability::cost_tracker::ModelPricing;
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimeString;
use klaus_agent_core::schemas::message::Usage;
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::TerminalReason;
use klaus_agent_core::types::permission::{
    ApprovalHandler, ApprovalRequest, ApprovalResponse, ExternalPermissionMode,
};
use klaus_agent_core::types::provider::{
    ModelCapabilities, ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo, SystemPromptPart,
};
use serde_json::json;

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

fn usage() -> Usage {
    Usage {
        input_tokens: 100,
        output_tokens: 32,
        cache_read_input_tokens: 0,
        cache_creation_input_tokens: 0,
        total_tokens: None,
    }
}

fn text_reply(text: &str) -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::TextDelta { text: text.into() },
        ModelStreamEvent::MessageStop {
            stop_reason: ModelStopReason::EndTurn,
            usage: usage(),
        },
    ]
}

fn tool_call_reply(id: &str, name: &str, args: serde_json::Value) -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::ToolUseStart {
            id: id.into(),
            name: name.into(),
            thought_signature: None,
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
            usage: usage(),
        },
    ]
}

struct ScriptedProvider {
    info: ProviderInfo,
    steps: Mutex<VecDeque<Vec<ModelStreamEvent>>>,
    requests: Mutex<Vec<ModelRequest>>,
}

impl ScriptedProvider {
    fn new(name: &str, model: &str, steps: Vec<Vec<ModelStreamEvent>>) -> Arc<Self> {
        Arc::new(Self {
            info: ProviderInfo {
                name: name.into(),
                default_model: model.into(),
                base_url: None,
                env_key: None,
            },
            steps: Mutex::new(steps.into()),
            requests: Mutex::new(Vec::new()),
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

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 200_000,
            max_output_tokens: 8_192,
            native_pdf: false,
            vision: false,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn model_metadata(&self, _model: &RuntimeString) -> ModelCapabilities {
        ModelCapabilities::default()
    }

    fn stream(&self, request: ModelRequest, _signal: AbortSignal) -> ModelStream {
        self.requests.lock().unwrap().push(request);
        let events = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_reply("done"));
        Box::pin(futures::stream::iter(events))
    }
}

struct AllowOrchestrateHandler;

#[async_trait]
impl ApprovalHandler for AllowOrchestrateHandler {
    async fn approve(&self, req: ApprovalRequest, _signal: AbortSignal) -> ApprovalResponse {
        if req.tool_name == "orchestrate_execution" {
            ApprovalResponse::Allow {
                updated_input: None,
                updated_permissions: None,
            }
        } else {
            ApprovalResponse::Deny {
                message: Some("unexpected approval prompt".into()),
            }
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

async fn open_workspace_write_orchestrated_session(
    main: Arc<ScriptedProvider>,
    executor: Arc<ScriptedProvider>,
) -> (
    RuntimeProcessContext,
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<Session>,
) {
    let temp_dir = tempfile::tempdir().unwrap();
    let root = temp_dir.path();
    let project_dir = root.join("project");
    std::fs::create_dir_all(&project_dir).unwrap();
    let config_dir = root.join("config");
    std::fs::create_dir_all(&config_dir).unwrap();

    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(root.join("sessions").to_string_lossy().into_owned()),
        archive_dir: None,
    }));
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process.clone());
    options.provider = main;
    options.approval_handler = Some(Arc::new(AllowOrchestrateHandler));
    options.tools = None;
    options.include_default_agents = Some(true);
    options.system_prompt_provider = Some(Arc::new(|| {
        Box::pin(async {
            vec![SystemPromptPart {
                name: "base".into(),
                text: "Base instructions.".into(),
                cacheable: Some(true),
                cache_scope: Some(klaus_agent_core::types::provider::CacheScope::Global),
            }]
        })
    }));
    for (key, value) in json!({
        "model": "main-model",
        "approval_policy": "on-request",
        "sandbox_mode": "workspace-write",
        "sandbox_workspace_write": {
            "exclude_tmpdir_env_var": true,
            "exclude_slash_tmp": true
        },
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
    options.pricing = Some(std::collections::HashMap::from([(
        "main-model".into(),
        pricing_entry(),
    )]));

    let session = Agent::new(options)
        .open_session(
            store,
            StartSessionOptions {
                cwd: Some(project_dir.to_string_lossy().into_owned().into()),
                user_config_dir: Some(config_dir.to_string_lossy().into_owned().into()),
                permission_mode: Some(ExternalPermissionMode::Default),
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
                model_id: "exec-model".into(),
                model: "exec-model".into(),
                provider: executor,
                review_requirements: None,
                pricing: vec![("exec-model".into(), pricing_entry())],
            })),
            false,
        )
        .unwrap();

    (process, temp_dir, project_dir, session)
}

fn executor_tool_results_text(requests: &[ModelRequest]) -> String {
    let mut out = String::new();
    for req in requests {
        for msg in &req.messages {
            if let klaus_agent_core::schemas::message::Message::ToolResult(tr) = msg {
                for block in &tr.content {
                    if let klaus_agent_core::schemas::content::OutputBlock::Text(tb) = block {
                        if let Ok(text) = tb.text.try_to_utf8() {
                            out.push_str(&text);
                            out.push('\n');
                        }
                    }
                }
            }
        }
    }
    out
}

#[tokio::test]
async fn orchestrated_executor_can_write_in_workspace_under_workspace_write_policy() {
    let main = ScriptedProvider::new(
        "main",
        "main-model",
        vec![
            tool_call_reply(
                "call_orch_1",
                "orchestrate_execution",
                json!({
                    "description": "Write helper script in project",
                    "plan": "Create scripts/hello.py inside the current working directory."
                }),
            ),
            text_reply("Created scripts/hello.py."),
        ],
    );
    let executor = ScriptedProvider::new(
        "worker",
        "exec-model",
        vec![
            tool_call_reply(
                "call_write_1",
                "write",
                json!({
                    "path": "scripts/hello.py",
                    "content": "print('hello workspace')\n"
                }),
            ),
            text_reply("Wrote scripts/hello.py."),
        ],
    );

    let (_process, _temp_dir, project_dir, session) =
        open_workspace_write_orchestrated_session(main.clone(), executor.clone()).await;

    let turn = session
        .run(
            Input::Text("Write scripts/hello.py in the project.".into()),
            TurnOptions::default(),
        )
        .await;
    assert_eq!(turn.stop_reason, TerminalReason::Completed);

    let script_path = project_dir.join("scripts").join("hello.py");
    assert!(
        script_path.exists(),
        "orchestration executor should write inside cwd under workspace-write; main_reqs={}, main_results={:?}, worker_reqs={}, worker_results={:?}",
        main.captured_requests().len(),
        executor_tool_results_text(&main.captured_requests()),
        executor.captured_requests().len(),
        executor_tool_results_text(&executor.captured_requests())
    );
    assert_eq!(
        std::fs::read_to_string(&script_path).unwrap(),
        "print('hello workspace')\n"
    );
    let worker_results = executor_tool_results_text(&executor.captured_requests());
    assert!(
        !worker_results.contains("No approval handler available"),
        "in-workspace write must not require an approval prompt: {worker_results}"
    );
}

#[tokio::test]
async fn orchestrated_executor_still_gates_outside_and_sensitive_writes_under_workspace_write() {
    let outside_dir = tempfile::tempdir().unwrap();
    let outside_file = outside_dir.path().join("escaped.py");

    let main = ScriptedProvider::new(
        "main",
        "main-model",
        vec![
            tool_call_reply(
                "call_orch_1",
                "orchestrate_execution",
                json!({
                    "description": "Attempt outside and sensitive writes",
                    "plan": "Try writing outside the workspace and to a git hook."
                }),
            ),
            text_reply("Both gated writes were blocked."),
        ],
    );
    let executor = ScriptedProvider::new(
        "worker",
        "exec-model",
        vec![
            tool_call_reply(
                "call_write_outside",
                "write",
                json!({
                    "path": outside_file.to_string_lossy().into_owned(),
                    "content": "outside"
                }),
            ),
            tool_call_reply(
                "call_write_sensitive",
                "write",
                json!({
                    "path": ".git/hooks/pre-commit",
                    "content": "#!/bin/sh\necho hijacked\n"
                }),
            ),
            text_reply("Both writes were denied."),
        ],
    );

    let (_process, _temp_dir, project_dir, session) =
        open_workspace_write_orchestrated_session(main.clone(), executor.clone()).await;

    let turn = session
        .run(
            Input::Text("Test gated writes.".into()),
            TurnOptions::default(),
        )
        .await;
    assert_eq!(turn.stop_reason, TerminalReason::Completed);

    assert!(
        !outside_file.exists(),
        "outside-workspace write must remain denied without approval"
    );
    assert!(
        !project_dir.join(".git/hooks/pre-commit").exists(),
        "sensitive .git/hooks write must remain denied without approval"
    );
    let worker_results = executor_tool_results_text(&executor.captured_requests());
    assert!(
        worker_results.contains("No approval handler available"),
        "expected both outside and sensitive writes to be denied by missing child approval handler; got: {worker_results}"
    );
}
