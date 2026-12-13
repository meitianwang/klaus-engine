//! Regression tests for mid-session prefix-growth preflight compaction,
//! foreground PromptTooLong in-place reactive recovery with single-attempt
//! circuit breaker, and instruction-file bloat error guidance.

use futures::StreamExt;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, Session, TurnOptions};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimeString;
use klaus_agent_core::schemas::content::ContentBlock;
use klaus_agent_core::schemas::message::{Message, Usage};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::{ProviderError, ProviderErrorKind, TerminalReason};
use klaus_agent_core::types::events::EngineEvent;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo, SystemPromptPart,
};
use serde_json::json;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

#[derive(Clone, Copy, Debug)]
enum ScriptedReply {
    Ok(u64),
    PromptTooLong,
}

struct SharedProviderState {
    context_window: u64,
    normal_replies: VecDeque<ScriptedReply>,
    trace: Vec<&'static str>,
    normal_requests: Vec<ModelRequest>,
}

struct ScriptedProvider {
    info: ProviderInfo,
    state: Arc<Mutex<SharedProviderState>>,
}

impl ScriptedProvider {
    fn new(
        context_window: u64,
        normal_replies: Vec<ScriptedReply>,
    ) -> (Arc<Self>, Arc<Mutex<SharedProviderState>>) {
        let state = Arc::new(Mutex::new(SharedProviderState {
            context_window,
            normal_replies: normal_replies.into(),
            trace: Vec::new(),
            normal_requests: Vec::new(),
        }));
        let provider = Arc::new(Self {
            info: ProviderInfo {
                name: "scripted".into(),
                default_model: "scripted-model".into(),
                base_url: None,
                env_key: None,
            },
            state: state.clone(),
        });
        (provider, state)
    }
}

impl ModelProvider for ScriptedProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
        let context_window = self.state.lock().unwrap().context_window;
        ProviderCapabilities {
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window,
            max_output_tokens: 1_000,
            vision: true,
            native_pdf: false,
            image_limits: None,
            max_media_blocks: None,
            supports_image_detail_original: false,
        }
    }

    fn stream(&self, request: ModelRequest, _signal: AbortSignal) -> ModelStream {
        let mut state = self.state.lock().unwrap();
        if request.skip_cache_write == Some(true) {
            state.trace.push("summary");
            return Box::pin(futures::stream::iter(vec![
                ModelStreamEvent::TextDelta {
                    text: "<summary>Compact checkpoint summary.</summary>".into(),
                },
                ModelStreamEvent::MessageStop {
                    stop_reason: ModelStopReason::EndTurn,
                    usage: Usage {
                        input_tokens: 120,
                        output_tokens: 16,
                        cache_read_input_tokens: 0,
                        cache_creation_input_tokens: 0,
                        total_tokens: None,
                    },
                },
            ]));
        }
        state.trace.push("normal");
        state.normal_requests.push(request);
        let reply = state
            .normal_replies
            .pop_front()
            .unwrap_or(ScriptedReply::Ok(2_000));
        match reply {
            ScriptedReply::Ok(input_tokens) => Box::pin(futures::stream::iter(vec![
                ModelStreamEvent::TextDelta {
                    text: "Acknowledged.".into(),
                },
                ModelStreamEvent::MessageStop {
                    stop_reason: ModelStopReason::EndTurn,
                    usage: Usage {
                        input_tokens,
                        output_tokens: 16,
                        cache_read_input_tokens: 0,
                        cache_creation_input_tokens: 0,
                        total_tokens: None,
                    },
                },
            ])),
            ScriptedReply::PromptTooLong => {
                Box::pin(futures::stream::iter(vec![ModelStreamEvent::Error {
                    error: ProviderError {
                        kind: ProviderErrorKind::PromptTooLong,
                        message: "Prompt is too long for this model context window".into(),
                        status: Some(400),
                        retry_after_ms: None,
                        request_id: Some("req_ptl".into()),
                        code: Some("context_length_exceeded".into()),
                        error_type: Some("invalid_request_error".into()),
                        media_origins: None,
                        media_repair_complete: false,
                        credential_recovery: None,
                    },
                }]))
            }
        }
    }
}

struct TempWorkspace {
    root: PathBuf,
    cwd: PathBuf,
}

impl TempWorkspace {
    fn new(tag: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "klaus-overflow-resilience-{tag}-{}",
            uuid::Uuid::new_v4()
        ));
        let cwd = root.join("workspace");
        std::fs::create_dir_all(&cwd).unwrap();
        Self { root, cwd }
    }

    fn write_agents(&self, content: &str) {
        std::fs::write(self.cwd.join("AGENTS.md"), content).unwrap();
    }
}

impl Drop for TempWorkspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

async fn start_test_session(
    workspace: &TempWorkspace,
    provider: Arc<ScriptedProvider>,
    context_window: u64,
    auto_compact_window: Option<u64>,
    live_agents_reload: bool,
) -> (RuntimeProcessContext, Arc<Session>) {
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process.clone());
    opts.provider = provider;
    opts.cwd = Some(workspace.cwd.to_string_lossy().into_owned());
    opts.include_default_agents = Some(false);
    let mut config = json!({
        "model": "scripted-model",
        "contextWindow": context_window,
        "maxOutputTokens": 1_000,
        "prewarm": false,
        "thinking": false,
        "autoCompaction": true,
        "compactionStreamMaxRetries": 0,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "loopDetection": false,
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access"
    });
    if let Some(window) = auto_compact_window {
        config["autoCompactWindow"] = json!(window);
    }
    opts.config = Some(config);
    let agent = Agent::new(opts);
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(
            workspace
                .root
                .join("sessions")
                .to_string_lossy()
                .into_owned(),
        ),
        archive_dir: None,
    }));
    let system_prompt_provider: Option<klaus_agent_core::engine::session::SystemPromptProvider> =
        if live_agents_reload {
            let agents_path = workspace.cwd.join("AGENTS.md");
            Some(Arc::new(move || {
                let path = agents_path.clone();
                Box::pin(async move {
                    let body = std::fs::read_to_string(&path).unwrap_or_default();
                    vec![
                        SystemPromptPart {
                            name: "base".into(),
                            text: "You are a concise engineering assistant.".into(),
                            cacheable: Some(true),
                            cache_scope: None,
                        },
                        SystemPromptPart {
                            name: "memory".into(),
                            text: format!(
                                "Contents of {} (project instructions):\n\n{}",
                                path.display(),
                                body
                            )
                            .into(),
                            cacheable: Some(true),
                            cache_scope: None,
                        },
                    ]
                })
            }))
        } else {
            None
        };
    let session = agent
        .open_session(
            store,
            StartSessionOptions {
                cwd: Some(workspace.cwd.to_string_lossy().into_owned().into()),
                user_config_dir: Some(
                    workspace
                        .root
                        .join("user-cfg")
                        .to_string_lossy()
                        .into_owned()
                        .into(),
                ),
                system_prompt_provider,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (process, session)
}

#[tokio::test]
async fn mid_session_instruction_file_growth_triggers_preflight_compaction_on_same_model_anchor() {
    let workspace = TempWorkspace::new("prefix-growth");
    workspace.write_agents("Initial concise instructions.");
    let (provider, state) = ScriptedProvider::new(
        100_000,
        vec![ScriptedReply::Ok(4_000), ScriptedReply::Ok(3_000)],
    );
    // Keep auto_compact_context_window small enough that a ~28,000-char (~7,000-token)
    // AGENTS.md expansion crosses the preflight threshold even when the prior turn only
    // reported 4,000 input tokens.
    let (process, session) =
        start_test_session(&workspace, provider, 100_000, Some(10_000), true).await;

    let first = session
        .run_streamed(
            Input::Text("Start the implementation.".into()),
            TurnOptions::default(),
        )
        .events
        .collect::<Vec<_>>()
        .await;
    assert!(
        first.iter().any(|event| matches!(
            event,
            EngineEvent::TurnCompleted {
                stop_reason: TerminalReason::Completed,
                ..
            }
        )),
        "{first:?}"
    );
    assert_eq!(state.lock().unwrap().trace, vec!["normal"]);

    // Mid-session growth of AGENTS.md (under the single-file truncation limit).
    workspace.write_agents(&"Expanded workspace guidance line.\n".repeat(800));

    let second = session
        .run_streamed(
            Input::Text("Continue with the next step.".into()),
            TurnOptions::default(),
        )
        .events
        .collect::<Vec<_>>()
        .await;
    assert!(
        second.iter().any(|event| matches!(
            event,
            EngineEvent::TurnCompleted {
                stop_reason: TerminalReason::Completed,
                ..
            }
        )),
        "{second:?}"
    );
    assert_eq!(
        state.lock().unwrap().trace,
        vec!["normal", "summary", "normal"],
        "prefix growth relative to the same-model usage anchor must trigger preflight compaction"
    );

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
}

#[tokio::test]
async fn foreground_prompt_too_long_recovers_once_and_stops_when_retry_also_overflows() {
    let workspace = TempWorkspace::new("ptl-breaker");
    workspace.write_agents("Concise workspace instructions.");
    let (provider, state) = ScriptedProvider::new(
        100_000,
        vec![
            ScriptedReply::Ok(2_000),
            ScriptedReply::PromptTooLong,
            ScriptedReply::PromptTooLong,
        ],
    );
    let (process, session) = start_test_session(&workspace, provider, 100_000, None, false).await;

    // Build at least one completed exchange so recovery compaction has history to compact.
    let seed = session
        .run_streamed(
            Input::Text("Establish initial context.".into()),
            TurnOptions::default(),
        )
        .events
        .collect::<Vec<_>>()
        .await;
    assert!(seed.iter().any(|event| matches!(
        event,
        EngineEvent::TurnCompleted {
            stop_reason: TerminalReason::Completed,
            ..
        }
    )));

    let failed = session
        .run_streamed(
            Input::Text("Trigger an unrecoverable overflow.".into()),
            TurnOptions::default(),
        )
        .events
        .collect::<Vec<_>>()
        .await;
    let turn_error = failed.iter().find_map(|event| match event {
        EngineEvent::TurnFailed { error, .. } => Some(error),
        _ => None,
    });
    let error = turn_error.expect("second overflow must fail after single recovery attempt");
    assert_eq!(error.provider_kind, Some(ProviderErrorKind::PromptTooLong));
    assert_eq!(
        state.lock().unwrap().trace,
        vec!["normal", "normal", "summary", "normal"],
        "reactive recovery must run at most once per turn before surfacing the error"
    );
    assert!(session
        .history()
        .iter()
        .any(|message| matches!(message, Message::CompactBoundary(_))));

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
}

#[tokio::test]
async fn prompt_too_long_dominated_by_instruction_files_advises_shortening_instructions() {
    let workspace = TempWorkspace::new("ptl-instruction-hint");
    // ~36,000 chars (~9,000 tokens) fits under the 40,000-char single-file cap while
    // dominating a tight 12,000-token context window.
    workspace.write_agents(&"Detailed repository policy requirement.\n".repeat(900));
    let (provider, state) = ScriptedProvider::new(
        12_000,
        vec![ScriptedReply::PromptTooLong, ScriptedReply::PromptTooLong],
    );
    let (process, session) = start_test_session(&workspace, provider, 12_000, None, false).await;

    let events = session
        .run_streamed(
            Input::Text("Explain the repository layout.".into()),
            TurnOptions::default(),
        )
        .events
        .collect::<Vec<_>>()
        .await;
    let turn_error = events.iter().find_map(|event| match event {
        EngineEvent::TurnFailed { error, .. } => Some(error),
        _ => None,
    });
    let error = turn_error.expect("oversized instruction window must fail with guidance");
    assert_eq!(error.provider_kind, Some(ProviderErrorKind::PromptTooLong));
    assert!(
        error.message.contains("AGENTS.md") && error.message.contains("instruction files"),
        "expected instruction-file guidance in error message, got: {:?}",
        error.message
    );
    // Confirm the instruction file was indeed projected into the sent user context.
    {
        let requests = &state.lock().unwrap().normal_requests;
        assert!(!requests.is_empty());
        assert!(requests[0].messages.iter().any(|message| {
            matches!(
                message,
                Message::User(user)
                    if user.content.iter().any(|block| {
                        matches!(block, ContentBlock::Text(text) if text.text.contains("Detailed repository policy requirement."))
                    })
            )
        }));
    }

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
}
