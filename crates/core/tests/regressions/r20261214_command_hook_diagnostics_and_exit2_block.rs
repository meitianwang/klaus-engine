//! Defect: `PreToolUse` command hooks discarded stderr and concrete failure
//! causes (leaving only a generic `"hook failed"` in failure logs), and did not
//! recognize the exit-code-2 + stderr explicit blocking convention.
//!
//! Root cause: `run_command_hook` drained stderr without capturing a bounded
//! prefix, returned bare `FailedContinue` outcomes without diagnostic details,
//! and treated exit code 2 identically to any other non-zero exit status.
//!
//! Fix: add an internal `failure_detail` field on `HookOutcome` consumed by
//! `HookBus` failure reporting without polluting user-facing notifications,
//! capture up to 4 KiB of UTF-8-safe stderr plus concrete spawn/timeout/exit/
//! JSON failure diagnostics, and translate exit code 2 with non-empty stderr
//! into `HookDecision::Block` while degrading empty/whitespace stderr on exit 2
//! to `FailedContinue` with diagnostics.

use super::context_fixture;
use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};
use async_trait::async_trait;
use futures::StreamExt;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::extensions::failure::{ExtensionFailure, ExtensionFailureKind};
use klaus_agent_core::hooks::command_handler::MAX_HOOK_STDERR_BYTES;
use klaus_agent_core::hooks::types::{Hook, HookEvent, HookHandler};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_json, RuntimeJson as Json, RuntimeString};
use klaus_agent_core::schemas::content::OutputBlock;
use klaus_agent_core::schemas::message::{Message, Usage};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::tools::build_tool::{
    text_result, DEFAULT_IS_CONCURRENCY_SAFE, DEFAULT_IS_DESTRUCTIVE, DEFAULT_IS_ENABLED,
    DEFAULT_IS_READ_ONLY,
};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::ToolError;
use klaus_agent_core::types::events::{EngineEvent, NotificationLevel};
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use klaus_agent_core::types::tool::{Tool, ToolContext, ToolProgress, ToolResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

struct SingleToolCallProvider {
    info: ProviderInfo,
    step: AtomicUsize,
    requests: Arc<Mutex<Vec<ModelRequest>>>,
}

impl SingleToolCallProvider {
    fn new(requests: Arc<Mutex<Vec<ModelRequest>>>) -> Self {
        Self {
            info: ProviderInfo {
                name: "hook-pre-tool-fixture".into(),
                base_url: None,
                env_key: None,
                default_model: "hook-pre-tool-fixture".into(),
            },
            step: AtomicUsize::new(0),
            requests,
        }
    }
}

impl ModelProvider for SingleToolCallProvider {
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

    fn stream(&self, req: ModelRequest, _signal: AbortSignal) -> ModelStream {
        self.requests.lock().unwrap().push(req.clone());
        let turn = self.step.fetch_add(1, Ordering::SeqCst);
        let usage = Usage {
            input_tokens: 16,
            output_tokens: 8,
            cache_read_input_tokens: 0,
            cache_creation_input_tokens: 0,
            total_tokens: Some(24),
        };
        let events = if turn == 0 {
            vec![
                ModelStreamEvent::MessageStart {
                    model: req.model.clone(),
                },
                ModelStreamEvent::ToolUseStart {
                    id: "call-probe-1".into(),
                    name: "probe_action".into(),
                    thought_signature: None,
                    tool_kind: None,
                    input_format: None,
                },
                ModelStreamEvent::ToolUseInputDelta {
                    id: "call-probe-1".into(),
                    partial_json: "{}".into(),
                },
                ModelStreamEvent::ToolUseStop {
                    id: "call-probe-1".into(),
                },
                ModelStreamEvent::MessageStop {
                    stop_reason: ModelStopReason::ToolUse,
                    usage,
                },
            ]
        } else {
            vec![
                ModelStreamEvent::MessageStart {
                    model: req.model.clone(),
                },
                ModelStreamEvent::TextDelta {
                    text: "done".into(),
                },
                ModelStreamEvent::MessageStop {
                    stop_reason: ModelStopReason::EndTurn,
                    usage,
                },
            ]
        };
        Box::pin(futures::stream::iter(events))
    }
}

struct ProbeTool {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for ProbeTool {
    fn name(&self) -> RuntimeString {
        "probe_action".into()
    }

    fn description(&self) -> RuntimeString {
        "Read-only probe tool for PreToolUse hook verification".into()
    }

    fn input_schema(&self) -> Json {
        runtime_json::parse(&RuntimeString::from(r#"{"type":"object","properties":{}}"#)).unwrap()
    }

    fn is_enabled(&self) -> bool {
        DEFAULT_IS_ENABLED
    }

    fn is_concurrency_safe(&self, _input: &Json) -> bool {
        DEFAULT_IS_CONCURRENCY_SAFE
    }

    fn is_read_only(&self, _input: &Json) -> bool {
        let _ = DEFAULT_IS_READ_ONLY;
        true
    }

    fn is_destructive(&self, _input: &Json) -> Option<bool> {
        DEFAULT_IS_DESTRUCTIVE
    }

    async fn call(
        &self,
        _input: Json,
        _ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(text_result(Json::Null, "probe executed", false))
    }
}

fn tool_result_texts(requests: &[ModelRequest]) -> Vec<(bool, String)> {
    let mut results = Vec::new();
    for req in requests {
        for message in &req.messages {
            if let Message::ToolResult(result) = message {
                let text = result
                    .content
                    .iter()
                    .filter_map(|part| match part {
                        OutputBlock::Text(block) => Some(block.text.try_to_utf8().unwrap()),
                        OutputBlock::Image(_) => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                results.push((result.is_error, text));
            }
        }
    }
    results
}

async fn run_pre_tool_use_scenario(
    hooks: Vec<Hook>,
) -> (
    usize,
    Vec<(bool, String)>,
    Vec<(NotificationLevel, String)>,
    Vec<ExtensionFailure>,
) {
    let dir = context_fixture::tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let requests = Arc::new(Mutex::new(Vec::<ModelRequest>::new()));
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let tools: Vec<Arc<dyn Tool>> = vec![Arc::new(ProbeTool {
        calls: tool_calls.clone(),
    })];

    let cwd = dir.path().to_string_lossy().into_owned();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process);
    opts.provider = Arc::new(SingleToolCallProvider::new(requests.clone()));
    let agent = Agent::new(opts);

    let session = agent
        .open_session(
            store,
            StartSessionOptions {
                cwd: Some(cwd.clone().into()),
                user_config_dir: Some(cwd.into()),
                tools: Some(tools),
                hooks: Some(hooks),
                system_prompt_provider: Some(Arc::new(|| Box::pin(async { Vec::new() }))),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let failures = Arc::new(Mutex::new(Vec::<ExtensionFailure>::new()));
    let failure_sink_log = failures.clone();
    session.set_extension_failure_sink(Some(Arc::new(move |failure| {
        failure_sink_log.lock().unwrap().push(failure);
    })));

    let mut notifications = Vec::new();
    let mut stream = session
        .run_streamed(Input::Text("run probe".into()), TurnOptions::default())
        .events;
    while let Some(event) = stream.next().await {
        if let EngineEvent::Notification { level, message } = event {
            notifications.push((level, message.try_to_utf8().unwrap()));
        }
    }

    let captured_requests = requests.lock().unwrap().clone();
    let captured_failures = failures.lock().unwrap().clone();
    (
        tool_calls.load(Ordering::SeqCst),
        tool_result_texts(&captured_requests),
        notifications,
        captured_failures,
    )
}

#[tokio::test]
async fn pre_tool_use_exit_2_with_stderr_blocks_tool_with_stderr_reason() {
    let hooks = vec![Hook {
        event: HookEvent::PreToolUse,
        matcher: Some("probe_action".to_string()),
        handler: HookHandler::Command {
            command: "echo 'blocked: forbidden probe_action call' >&2; exit 2".to_string(),
            timeout_ms: Some(5_000),
        },
        is_async: false,
    }];

    let (calls, tool_results, notifications, failures) = run_pre_tool_use_scenario(hooks).await;

    assert_eq!(
        calls, 0,
        "exit 2 with non-empty stderr must block execution"
    );
    assert!(
        tool_results
            .iter()
            .any(|(is_error, text)| *is_error
                && text.contains("blocked: forbidden probe_action call")),
        "block reason from stderr must be returned to the model: {tool_results:?}"
    );
    assert!(
        notifications.is_empty(),
        "exit 2 block must not emit extra conversation notifications: {notifications:?}"
    );
    assert!(
        failures.is_empty(),
        "explicit exit 2 block must not be reported as a hook failure: {failures:?}"
    );
}

#[tokio::test]
async fn pre_tool_use_failures_degrade_open_and_report_concrete_diagnostics() {
    let oversized_cjk = "中".repeat(2000);
    let hooks = vec![
        Hook {
            event: HookEvent::PreToolUse,
            matcher: Some("probe_action".to_string()),
            handler: HookHandler::Command {
                command: "printf '   \\n\\t ' >&2; exit 2".to_string(),
                timeout_ms: Some(5_000),
            },
            is_async: false,
        },
        Hook {
            event: HookEvent::PreToolUse,
            matcher: Some("probe_action".to_string()),
            handler: HookHandler::Command {
                command: format!("printf '%s' '{oversized_cjk}' >&2; exit 1"),
                timeout_ms: Some(5_000),
            },
            is_async: false,
        },
        Hook {
            event: HookEvent::PreToolUse,
            matcher: Some("probe_action".to_string()),
            handler: HookHandler::Command {
                command: "sleep 5".to_string(),
                timeout_ms: Some(100),
            },
            is_async: false,
        },
        Hook {
            event: HookEvent::PreToolUse,
            matcher: Some("probe_action".to_string()),
            handler: HookHandler::Command {
                command: r#"printf '{"decision":"block"'"#.to_string(),
                timeout_ms: Some(5_000),
            },
            is_async: false,
        },
    ];

    let (calls, tool_results, notifications, failures) = run_pre_tool_use_scenario(hooks).await;

    assert_eq!(
        calls, 1,
        "failing PreToolUse hooks and empty-stderr exit 2 must fail open"
    );
    assert!(
        tool_results
            .iter()
            .any(|(is_error, text)| !*is_error && text.contains("probe executed")),
        "tool output must reach the model after fail-open hooks: {tool_results:?}"
    );
    assert!(
        notifications.is_empty(),
        "hook failure diagnostics must not pollute conversation notifications: {notifications:?}"
    );
    assert_eq!(failures.len(), 4);
    assert!(failures
        .iter()
        .all(|f| f.kind == ExtensionFailureKind::Hook && f.id == "PreToolUse"));

    let messages: Vec<String> = failures
        .iter()
        .map(|f| f.message.try_to_utf8().unwrap())
        .collect();
    assert!(
        messages[0].contains("code 2") && messages[0].contains("stderr"),
        "expected empty-stderr exit 2 diagnostic, got: {}",
        messages[0]
    );
    let stderr_tail = messages[1]
        .strip_prefix("hook exited with code 1: ")
        .expect("exit 1 prefix");
    assert!(stderr_tail.len() <= MAX_HOOK_STDERR_BYTES);
    assert!(stderr_tail.ends_with(" [stderr truncated]"));
    assert!(!stderr_tail.contains('\u{FFFD}'));
    assert_eq!(messages[2], "hook timed out after 100ms");
    assert!(
        messages[3].starts_with("hook returned invalid JSON output: "),
        "expected malformed JSON diagnostic, got: {}",
        messages[3]
    );
}
