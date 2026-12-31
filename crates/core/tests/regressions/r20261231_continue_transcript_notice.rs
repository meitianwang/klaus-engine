//! Feature regression: continuing a paused conversation with an optional
//! `transcript_notice` must persist a provider-invisible `SystemSubtype::HookNotice`
//! record in history without appending any synthetic `Message::User` bubble and
//! without leaking the notice text into provider requests.

use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimeString;
use klaus_agent_core::schemas::message::{Message, SystemSubtype, Usage};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use std::sync::{Arc, Mutex};

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

struct RecordingProvider {
    info: ProviderInfo,
    requests: Mutex<Vec<ModelRequest>>,
}

impl ModelProvider for RecordingProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: false,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 32_000,
            max_output_tokens: 8192,
            native_pdf: true,
            vision: true,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn stream(&self, request: ModelRequest, _: AbortSignal) -> ModelStream {
        self.requests.lock().unwrap().push(request);
        Box::pin(futures::stream::iter(vec![
            ModelStreamEvent::TextDelta {
                text: "Continued.".into(),
            },
            ModelStreamEvent::MessageStop {
                stop_reason: ModelStopReason::EndTurn,
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 2,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                    total_tokens: None,
                },
            },
        ]))
    }
}

#[tokio::test]
async fn empty_continuation_persists_provider_invisible_transcript_notice_without_user_bubble() {
    let dir = std::env::temp_dir().join(format!("klaus-continue-notice-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let provider = Arc::new(RecordingProvider {
        info: ProviderInfo {
            name: "Test".into(),
            base_url: None,
            env_key: None,
            default_model: "test-model".into(),
        },
        requests: Mutex::new(Vec::new()),
    });
    let mut options = agent_options(process);
    options.provider = provider.clone();
    options.tools = Some(Vec::new());
    options.include_default_agents = Some(false);
    let agent = Agent::new(options);

    let session = agent.start_session(StartSessionOptions {
        cwd: Some(dir.to_string_lossy().into_owned().into()),
        user_config_dir: Some(dir.to_string_lossy().into_owned().into()),
        ..Default::default()
    });

    // Turn 1: initial real user message.
    let turn1 = session
        .run(
            Input::Text("Initial request".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn1.error.is_none(), "turn 1 failed: {:?}", turn1.error);

    // Turn 2: empty continuation with a lightweight transcript notice.
    let notice_text = "Switched to antigravity:gemini-4-neon-xhigh and continued by Content Bot";
    let expected_notice = RuntimeString::from_utf8(notice_text);
    let turn2 = session
        .run(
            Input::Parts(Vec::new()),
            TurnOptions {
                transcript_notice: Some(expected_notice.clone()),
                ..Default::default()
            },
        )
        .await;
    assert!(turn2.error.is_none(), "turn 2 failed: {:?}", turn2.error);

    // History has exactly one User message (Turn 1) and one HookNotice system row (Turn 2).
    let history = session.history();
    let user_count = history
        .iter()
        .filter(|m| matches!(m, Message::User(_)))
        .count();
    assert_eq!(user_count, 1, "continuation must not append a user bubble");
    let notices: Vec<RuntimeString> = history
        .iter()
        .filter_map(|m| match m {
            Message::System(sys) if sys.subtype == SystemSubtype::HookNotice => {
                Some(sys.text.clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(notices, vec![expected_notice.clone()]);

    // Provider request for Turn 2 must NOT contain the transcript notice text.
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let turn2_messages = &requests[1].messages;
    assert!(
        !turn2_messages.iter().any(|m| match m {
            Message::System(sys) => sys.text == expected_notice,
            _ => false,
        }),
        "transcript notice must stay provider-invisible"
    );
    assert_eq!(
        turn2_messages
            .iter()
            .filter(|m| matches!(m, Message::User(_)))
            .count(),
        1,
        "provider request must not contain a synthetic user message"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
