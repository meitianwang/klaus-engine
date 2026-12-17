//! Defect: `UserPromptSubmit` dropped allow reasons, discarded specific block
//! reasons in favor of a generic string, and emitted transient notifications
//! that vanished when a session was reopened or resumed.
//!
//! Root cause: wire translation and bus aggregation ignored explicit
//! `continue: true` + `reason`, turn entry hooks printed a fixed block string
//! instead of `block_reason`, and hook notices were never persisted to the
//! transcript rollout.
//!
//! Fix: extract non-whitespace `continue: true` reasons for `UserPromptSubmit`
//! when not blocked, format specific block reasons with a clean default
//! fallback, and persist user-only `SystemSubtype::HookNotice` records that
//! survive resume while remaining excluded from model requests and compaction.

use super::context_fixture;
use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};
use futures::StreamExt;
use klaus_agent_core::context::compact::{create_full_compactor, FullCompactorOptions};
use klaus_agent_core::context::tokens::estimate_message_tokens;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, Session, TurnOptions};
use klaus_agent_core::hooks::types::{Hook, HookEvent, HookHandler};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_codec, runtime_json, RuntimeString};
use klaus_agent_core::schemas::config::default_config;
use klaus_agent_core::schemas::message::{Message, SystemSubtype, Usage};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::events::{EngineEvent, NotificationLevel};
use klaus_agent_core::types::provider::{
    CallModel, ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

struct RecordingProvider {
    info: ProviderInfo,
    captured: Arc<Mutex<Vec<ModelRequest>>>,
}

impl RecordingProvider {
    fn new(captured: Arc<Mutex<Vec<ModelRequest>>>) -> Self {
        Self {
            info: ProviderInfo {
                name: "hook-notice-fixture".into(),
                base_url: None,
                env_key: None,
                default_model: "hook-notice-fixture".into(),
            },
            captured,
        }
    }
}

impl ModelProvider for RecordingProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: false,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 200_000,
            max_output_tokens: 8_192,
            native_pdf: true,
            vision: true,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn stream(&self, req: ModelRequest, _signal: AbortSignal) -> ModelStream {
        self.captured.lock().unwrap().push(req);
        Box::pin(futures::stream::iter(vec![
            ModelStreamEvent::TextDelta {
                text: "assistant reply".into(),
            },
            ModelStreamEvent::MessageStop {
                stop_reason: ModelStopReason::EndTurn,
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 4,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                    total_tokens: Some(14),
                },
            },
        ]))
    }
}

async fn run_collecting_notifications(
    session: &Arc<Session>,
    prompt: &str,
) -> (Option<String>, Vec<(NotificationLevel, String)>) {
    let mut stream = session
        .run_streamed(Input::Text(prompt.into()), TurnOptions::default())
        .events;
    let mut notifications = Vec::new();
    let mut completed_turn_id = None;
    while let Some(event) = stream.next().await {
        match event {
            EngineEvent::Notification { level, message } => {
                notifications.push((level, message.try_to_utf8().unwrap()));
            }
            EngineEvent::TurnCompleted { turn_id, .. } => {
                completed_turn_id = Some(turn_id.try_to_utf8().unwrap());
            }
            _ => {}
        }
    }
    (completed_turn_id, notifications)
}

fn serialized_request_contains(req: &ModelRequest, needle: &str) -> bool {
    let encoded = runtime_json::stringify(&runtime_codec::encode_value(req).unwrap());
    encoded.contains(needle)
}

fn hook_notices_in_history(history: &[Message]) -> Vec<(String, String)> {
    history
        .iter()
        .filter_map(|message| match message {
            Message::System(system) if system.subtype == SystemSubtype::HookNotice => Some((
                system.uuid.try_to_utf8().unwrap(),
                system.text.try_to_utf8().unwrap(),
            )),
            _ => None,
        })
        .collect()
}

#[cfg(unix)]
#[tokio::test]
async fn user_prompt_submit_reads_only_current_submission_files() {
    use klaus_agent_core::engine::session::UserContentPart;
    let dir = context_fixture::tempdir().unwrap();
    let cwd = dir.path().to_string_lossy().into_owned();
    let sessions = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions).unwrap();
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions.to_string_lossy().into_owned()),
        archive_dir: None,
    }));
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process);
    opts.provider = Arc::new(RecordingProvider::new(Default::default()));
    let agent = Agent::new(opts);
    let mut paths = Vec::new();
    for pdf in ["JVBERi0xLjQK", "JVBERi0xLjcK"] {
        let session = agent
            .open_session(
                store.clone(),
                StartSessionOptions {
                    cwd: Some(cwd.clone().into()),
                    user_config_dir: Some(cwd.clone().into()),
                    hooks: Some(vec![Hook {
                        event: HookEvent::UserPromptSubmit,
                        matcher: None,
                        handler: HookHandler::Command {
                            command: r#"node -e '
const fs = require("fs");
const input = JSON.parse(fs.readFileSync(0, "utf8"));
const bytes = input.attachments?.map(a => fs.readFileSync(a.path, "base64"));
fs.writeFileSync(require("path").join(input.cwd, "receipt.json"), JSON.stringify({input,bytes}));
console.log("{}");'"#
                                .into(),
                            timeout_ms: Some(5000),
                        },
                        is_async: false,
                    }]),
                    system_prompt_provider: Some(Arc::new(|| Box::pin(async { Vec::new() }))),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=";
        let input = Input::Parts(vec![
            UserContentPart::Text {
                text: "inspect".into(),
                harness_envelope: None,
            },
            UserContentPart::Image {
                mime_type: "image/png".into(),
                base64: png.into(),
                source_path: Some("untrusted-source".into()),
            },
            UserContentPart::Document {
                mime_type: "application/pdf".into(),
                base64: pdf.into(),
                filename: Some("../../private.pdf".into()),
            },
        ]);
        let events = session
            .run_streamed(input, TurnOptions::default())
            .events
            .collect::<Vec<_>>()
            .await;
        assert!(
            events
                .iter()
                .any(|e| matches!(e, EngineEvent::TurnCompleted { .. })),
            "{events:?}"
        );
        let receipt = || {
            serde_json::from_slice::<serde_json::Value>(
                &std::fs::read(dir.path().join("receipt.json")).unwrap(),
            )
            .unwrap()
        };
        let result = receipt();
        assert_eq!(result["bytes"], serde_json::json!([png, pdf]));
        let input = &result["input"];
        assert_eq!(input["sessionId"], session.id.try_to_utf8().unwrap());
        let mut normalized = input.clone();
        let fields = normalized.as_object_mut().unwrap();
        fields.remove("sessionId");
        fields.remove("cwd");
        for item in fields
            .get_mut("attachments")
            .unwrap()
            .as_array_mut()
            .unwrap()
        {
            item["path"] = "<local>".into();
        }
        let expected: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/user-prompt-submit.json")).unwrap();
        assert_eq!(normalized, expected);
        for item in input["attachments"].as_array().unwrap() {
            let path = item["path"].as_str().unwrap().to_owned();
            assert!(!std::path::Path::new(&path).exists());
            assert!(!paths.contains(&path));
            paths.push(path);
        }
        run_collecting_notifications(&session, "plain").await;
        let plain = receipt();
        assert_eq!(plain["input"]["prompt"], "plain");
        assert!(plain["input"].get("attachments").is_none());
    }
}

#[tokio::test]
async fn allow_with_reason_displays_and_persists_across_resume_without_entering_model_context() {
    let dir = context_fixture::tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let hook_script = r#"
input=$(cat)
case "$input" in
  *"first prompt"*)
    printf '%s\n' '{"continue":true,"reason":"ALLOW_NOTICE_SENTINEL","systemMessage":"SYSTEM_NOTE_SENTINEL","hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"MODEL_CONTEXT_SENTINEL"}}'
    ;;
  *"second prompt"*)
    printf '%s\n' '{"continue":true,"reason":"   "}'
    ;;
  *"third prompt"*)
    printf '%s\n' '{"reason":"MISSING_CONTINUE_SENTINEL"}'
    ;;
  *)
    printf '%s\n' '{}'
    ;;
esac
"#;

    let make_hooks = || {
        vec![Hook {
            event: HookEvent::UserPromptSubmit,
            matcher: None,
            handler: HookHandler::Command {
                command: hook_script.to_string(),
                timeout_ms: Some(5_000),
            },
            is_async: false,
        }]
    };

    let captured = Arc::new(Mutex::new(Vec::<ModelRequest>::new()));
    let cwd = dir.path().to_string_lossy().into_owned();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process);
    opts.provider = Arc::new(RecordingProvider::new(captured.clone()));
    let agent = Agent::new(opts);

    let session = agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(cwd.clone().into()),
                user_config_dir: Some(cwd.clone().into()),
                hooks: Some(make_hooks()),
                system_prompt_provider: Some(Arc::new(|| Box::pin(async { Vec::new() }))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let session_id = session.id.try_to_utf8().unwrap();

    let (turn1_id, turn1_notes) = run_collecting_notifications(&session, "first prompt").await;
    let turn1_id = turn1_id.expect("turn 1 completed");
    assert_eq!(
        turn1_notes,
        vec![
            (NotificationLevel::Info, "SYSTEM_NOTE_SENTINEL".to_string()),
            (NotificationLevel::Info, "ALLOW_NOTICE_SENTINEL".to_string()),
        ]
    );

    let (_, turn2_notes) = run_collecting_notifications(&session, "second prompt").await;
    assert!(
        turn2_notes.is_empty(),
        "whitespace allow reason must emit no notice"
    );

    let (_, turn3_notes) = run_collecting_notifications(&session, "third prompt").await;
    assert!(
        turn3_notes.is_empty(),
        "reason without explicit continue:true must emit no notice"
    );

    {
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 3);
        assert!(serialized_request_contains(
            &reqs[0],
            "MODEL_CONTEXT_SENTINEL"
        ));
        for (idx, req) in reqs.iter().enumerate() {
            assert!(
                !serialized_request_contains(req, "ALLOW_NOTICE_SENTINEL"),
                "allow reason leaked into model request {idx}"
            );
            assert!(
                !serialized_request_contains(req, "SYSTEM_NOTE_SENTINEL"),
                "system message leaked into model request {idx}"
            );
            assert!(
                !serialized_request_contains(req, "MISSING_CONTINUE_SENTINEL"),
                "unqualified reason leaked into model request {idx}"
            );
        }
    }
    session.shutdown_and_wait().await.unwrap();

    // Reopen / resume the persisted rollout and verify notices remain in history
    // with turn attribution while staying completely out of model requests and compaction.
    let resumed_process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut resumed_opts = agent_options(resumed_process);
    resumed_opts.provider = Arc::new(RecordingProvider::new(captured.clone()));
    let resumed_agent = Agent::new(resumed_opts);
    let resumed = resumed_agent
        .resume_session(
            store,
            &session_id,
            StartSessionOptions {
                cwd: Some(cwd.clone().into()),
                user_config_dir: Some(cwd.into()),
                hooks: Some(make_hooks()),
                system_prompt_provider: Some(Arc::new(|| Box::pin(async { Vec::new() }))),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let history = resumed.history();
    let notices = hook_notices_in_history(&history);
    assert_eq!(
        notices
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        vec!["SYSTEM_NOTE_SENTINEL", "ALLOW_NOTICE_SENTINEL"]
    );
    let turn_map = resumed.turn_index_snapshot().message_turn;
    for (uuid, _) in &notices {
        assert_eq!(
            turn_map
                .get(&RuntimeString::from(uuid.as_str()))
                .map(|t| t.try_to_utf8().unwrap()),
            Some(turn1_id.clone())
        );
    }
    for message in &history {
        if matches!(message, Message::System(s) if s.subtype == SystemSubtype::HookNotice) {
            assert_eq!(estimate_message_tokens(message), 0);
        }
    }

    let (_, turn4_notes) = run_collecting_notifications(&resumed, "fourth prompt").await;
    assert!(turn4_notes.is_empty());
    {
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 4);
        assert!(!serialized_request_contains(
            &reqs[3],
            "ALLOW_NOTICE_SENTINEL"
        ));
        assert!(!serialized_request_contains(
            &reqs[3],
            "SYSTEM_NOTE_SENTINEL"
        ));
    }

    // Verify compaction summary requests also strip HookNotice records.
    let summary_requests = Arc::new(Mutex::new(Vec::<ModelRequest>::new()));
    let summary_captured = summary_requests.clone();
    let call_model: CallModel = Box::new(move |req: ModelRequest, _: AbortSignal| -> ModelStream {
        summary_captured.lock().unwrap().push(req);
        Box::pin(futures::stream::iter(vec![
            ModelStreamEvent::TextDelta {
                text: "<summary>ok</summary>".into(),
            },
            ModelStreamEvent::MessageStop {
                stop_reason: ModelStopReason::EndTurn,
                usage: Usage {
                    input_tokens: 1,
                    output_tokens: 1,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                    total_tokens: None,
                },
            },
        ]))
    });
    let next_id = AtomicUsize::new(0);
    let compactor = create_full_compactor(FullCompactorOptions {
        call_model,
        model: "summary".into(),
        max_output_tokens: Some(128),
        uuid: Box::new(move || format!("compact-{}", next_id.fetch_add(1, Ordering::Relaxed))),
    });
    let _ = compactor
        .full_compact(resumed.history(), &default_config(), None, false)
        .await;
    let summary_reqs = summary_requests.lock().unwrap();
    assert!(!summary_reqs.is_empty());
    for req in summary_reqs.iter() {
        assert!(!serialized_request_contains(req, "ALLOW_NOTICE_SENTINEL"));
        assert!(!serialized_request_contains(req, "SYSTEM_NOTE_SENTINEL"));
    }
}

#[tokio::test]
async fn block_with_and_without_reason_surfaces_specific_or_default_notice_and_persists_across_resume(
) {
    let dir = context_fixture::tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let hook_script = r#"
input=$(cat)
case "$input" in
  *"secret"*)
    printf '%s\n' '{"continue":true,"decision":"block","reason":"secret token detected"}'
    ;;
  *"blank-reason"*)
    printf '%s\n' '{"decision":"block","reason":"   "}'
    ;;
  *"no-reason"*)
    printf '%s\n' '{"decision":"block"}'
    ;;
  *)
    printf '%s\n' '{}'
    ;;
esac
"#;

    let make_hooks = || {
        vec![Hook {
            event: HookEvent::UserPromptSubmit,
            matcher: None,
            handler: HookHandler::Command {
                command: hook_script.to_string(),
                timeout_ms: Some(5_000),
            },
            is_async: false,
        }]
    };

    let captured = Arc::new(Mutex::new(Vec::<ModelRequest>::new()));
    let cwd = dir.path().to_string_lossy().into_owned();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process);
    opts.provider = Arc::new(RecordingProvider::new(captured.clone()));
    let agent = Agent::new(opts);

    let session = agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(cwd.clone().into()),
                user_config_dir: Some(cwd.clone().into()),
                hooks: Some(make_hooks()),
                system_prompt_provider: Some(Arc::new(|| Box::pin(async { Vec::new() }))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let session_id = session.id.try_to_utf8().unwrap();

    let (t1, notes1) = run_collecting_notifications(&session, "leak secret").await;
    assert!(t1.is_some());
    assert_eq!(
        notes1,
        vec![(
            NotificationLevel::Warn,
            "Prompt blocked by hook: secret token detected".to_string(),
        )]
    );

    let (t2, notes2) = run_collecting_notifications(&session, "blank-reason").await;
    assert!(t2.is_some());
    assert_eq!(
        notes2,
        vec![(
            NotificationLevel::Warn,
            "Prompt blocked by hook.".to_string(),
        )]
    );

    let (t3, notes3) = run_collecting_notifications(&session, "no-reason").await;
    assert!(t3.is_some());
    assert_eq!(
        notes3,
        vec![(
            NotificationLevel::Warn,
            "Prompt blocked by hook.".to_string(),
        )]
    );

    assert!(
        captured.lock().unwrap().is_empty(),
        "blocked turns must never invoke the model"
    );
    session.shutdown_and_wait().await.unwrap();

    // Resume from persisted rollout and verify all block notices remain visible
    // in history without entering subsequent model requests.
    let resumed_process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut resumed_opts = agent_options(resumed_process);
    resumed_opts.provider = Arc::new(RecordingProvider::new(captured.clone()));
    let resumed_agent = Agent::new(resumed_opts);
    let resumed = resumed_agent
        .resume_session(
            store,
            &session_id,
            StartSessionOptions {
                cwd: Some(cwd.clone().into()),
                user_config_dir: Some(cwd.into()),
                hooks: Some(make_hooks()),
                system_prompt_provider: Some(Arc::new(|| Box::pin(async { Vec::new() }))),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let history = resumed.history();
    let notices = hook_notices_in_history(&history);
    assert_eq!(
        notices
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        vec![
            "Prompt blocked by hook: secret token detected",
            "Prompt blocked by hook.",
            "Prompt blocked by hook.",
        ]
    );
    let turn_map = resumed.turn_index_snapshot().message_turn;
    assert_eq!(
        turn_map
            .get(&RuntimeString::from(notices[0].0.as_str()))
            .map(|t| t.try_to_utf8().unwrap()),
        t1
    );
    assert_eq!(
        turn_map
            .get(&RuntimeString::from(notices[1].0.as_str()))
            .map(|t| t.try_to_utf8().unwrap()),
        t2
    );
    assert_eq!(
        turn_map
            .get(&RuntimeString::from(notices[2].0.as_str()))
            .map(|t| t.try_to_utf8().unwrap()),
        t3
    );

    let (_, notes4) = run_collecting_notifications(&resumed, "allowed prompt").await;
    assert!(notes4.is_empty());
    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 1);
    assert!(!serialized_request_contains(
        &reqs[0],
        "Prompt blocked by hook"
    ));
    assert!(!serialized_request_contains(
        &reqs[0],
        "secret token detected"
    ));
}
