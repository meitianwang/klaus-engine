//! Defect: uncached and overflow-fallback compaction summary requests inherited the turn's full 64K/128K output reservation, OpenAI-compatible gateways could not downshift oversized output reservations in place, and Gemini outbound requests skipped capability output clamping.
//! Root cause: `FullCompactor::summary_request` fell back to `self.max_output_tokens` before applying the 20K summary cap, `lean_fallback` only pruned aged tool outputs on rate-limit errors, `reduce_output_reservation` matched only one provider error template, and `GeminiProvider` passed `req.max_output_tokens` unclamped.
//! Work item 20261224: cap default uncached/fallback summary output reservations at 20K while preserving cache-safe fork headers, prune aged tool outputs on overflow fallback copies, parse OpenAI/vLLM/SGLang output-reservation rejections, and clamp Gemini outbound `max_output_tokens`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use klaus_agent_core::context::compact::full_compact::{
    create_full_compactor, FullCompactorOptions, DEFAULT_SUMMARY_MAX_OUTPUT_TOKENS,
};
use klaus_agent_core::provider::auth::AuthSource;
use klaus_agent_core::provider::gemini::{
    GeminiApiError, GeminiChunkStream, GeminiClient, GeminiProvider, GeminiProviderOptions,
    GenerateContentParameters, GenerateContentResponse,
};
use klaus_agent_core::provider::openai::{OpenAIProvider, OpenAIProviderOptions, OpenAiApi};
use klaus_agent_core::provider::retry::RetryOptions;
use klaus_agent_core::runtime_values::{runtime_codec, RuntimeJson, RuntimeString};
use klaus_agent_core::schemas::config::default_config;
use klaus_agent_core::schemas::content::{ContentBlock, OutputBlock, TextBlock, ToolUseBlock};
use klaus_agent_core::schemas::message::{
    AssistantMessage, Message, ToolResultMessage, Usage, UserMessage,
};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::{ProviderError, ProviderErrorKind};
use klaus_agent_core::types::provider::{
    AuthHeaders, ModelCapabilities, ModelOutputTokenDefaults, ModelProvider, ModelRequest,
    ModelStopReason, ModelStream, ModelStreamEvent, ProviderCapabilities, ProviderInfo,
    ReasoningSummary, SystemPromptPart, ThinkingConfig, ToolSpec, ToolSpecKind,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn text_block(text: &str) -> TextBlock {
    TextBlock {
        text: text.into(),
        citations: None,
        harness_envelope: None,
        message_id: None,
        phase: None,
    }
}

struct SummaryCapFixtureProvider {
    info: ProviderInfo,
    max_output_tokens: u64,
    summary_default: Option<u64>,
}

impl ModelProvider for SummaryCapFixtureProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: true,
            structured_output: false,
            web_search: false,
            prompt_cache_control: true,
            context_window: 200_000,
            max_output_tokens: self.max_output_tokens,
            native_pdf: false,
            vision: false,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn output_token_defaults(&self, _model: &RuntimeString) -> ModelOutputTokenDefaults {
        ModelOutputTokenDefaults {
            turn: None,
            summary: self.summary_default,
        }
    }

    fn stream(&self, _req: ModelRequest, _signal: AbortSignal) -> ModelStream {
        Box::pin(futures::stream::empty())
    }
}

#[tokio::test]
async fn compaction_caps_uncached_and_overflow_fallback_output_and_prunes_aged_tool_outputs() {
    let seen = Arc::new(Mutex::new(Vec::<ModelRequest>::new()));
    let captured = seen.clone();
    let compactor = create_full_compactor(FullCompactorOptions {
        call_model: Box::new(move |request, _| {
            let mut list = captured.lock().unwrap();
            list.push(request);
            // First call (uncached full_compact) succeeds; second call (stage 1 cache-safe fork)
            // fails with PromptTooLong so stage 2 runs lean_fallback_summary_request.
            if list.len() == 2 {
                Box::pin(futures::stream::iter(vec![ModelStreamEvent::Error {
                    error: ProviderError {
                        kind: ProviderErrorKind::PromptTooLong,
                        message: "context limit exceeded".into(),
                        status: Some(400),
                        code: None,
                        error_type: None,
                        media_origins: None,
                        media_repair_complete: false,
                        credential_recovery: None,
                        retry_after_ms: None,
                        request_id: None,
                    },
                }]))
            } else {
                Box::pin(futures::stream::iter(vec![
                    ModelStreamEvent::TextMessageCompleted {
                        id: "msg-summary".into(),
                        phase: Some("final_answer".into()),
                        text: "<summary>Condensed state</summary>".into(),
                    },
                    ModelStreamEvent::MessageStop {
                        stop_reason: ModelStopReason::EndTurn,
                        usage: Usage {
                            input_tokens: 0,
                            output_tokens: 0,
                            cache_read_input_tokens: 0,
                            cache_creation_input_tokens: 0,
                            total_tokens: None,
                        },
                    },
                ]))
            }
        }),
        model: "fixture-128k".into(),
        max_output_tokens: Some(128_000),
        uuid: Box::new(|| "summary-uuid".to_owned()),
    });
    compactor.bind_capabilities_provider(Arc::new(SummaryCapFixtureProvider {
        info: ProviderInfo {
            name: "Fixture".into(),
            base_url: None,
            env_key: None,
            default_model: "fixture-128k".into(),
        },
        max_output_tokens: 128_000,
        summary_default: None,
    }));

    let large_tool_text = "L".repeat(20_000);
    let mut history = vec![
        Message::User(UserMessage {
            uuid: "u-init".into(),
            content: vec![ContentBlock::Text(text_block("Read diagnostics"))],
            is_meta: None,
            question_answer: None,
        }),
        Message::Assistant(AssistantMessage {
            uuid: "a-tool".into(),
            content: vec![ContentBlock::ToolUse(ToolUseBlock {
                id: "tu-1".into(),
                name: "read".into(),
                input: RuntimeJson::Object(Default::default()),
                tool_kind: None,
                thought_signature: None,
            })],
            model: "fixture-128k".into(),
            usage: None,
        }),
        Message::ToolResult(ToolResultMessage {
            uuid: "tr-aged".into(),
            tool_use_id: "tu-1".into(),
            content: vec![OutputBlock::Text(text_block(&large_tool_text))],
            is_error: false,
            skipped: false,
            tool_kind: None,
            native_tool_output: None,
            output: None,
            extra_user_blocks: None,
        }),
    ];
    for idx in 0..6 {
        history.push(Message::User(UserMessage {
            uuid: format!("u-recent-{idx}").into(),
            content: vec![ContentBlock::Text(text_block(&format!("step {idx}")))],
            is_meta: None,
            question_answer: None,
        }));
    }
    let durable_snapshot = history.clone();

    let mut config = default_config();
    config.max_output_tokens = Some(128_000);
    config.model_max_output_tokens = Some(128_000);

    // 1. Uncached compaction caps output tokens at 20,000 instead of inheriting 128,000.
    let uncached = compactor
        .full_compact(history.clone(), &config, None, false)
        .await;
    assert!(uncached.compacted);

    // 2. Cache-safe fork preserves 128,000 + enabled thinking, then overflow lean fallback
    //    caps output at 20,000 and prunes the aged 20,000-char tool result copy.
    let live_snapshot = ModelRequest {
        supports_image_detail_original: false,
        model_verbosity: None,
        reasoning_summary: ReasoningSummary::Auto,
        model: "fixture-128k".into(),
        image_limits: None,
        max_media_blocks: None,
        system: vec![SystemPromptPart {
            name: "base".into(),
            text: "Base prompt".into(),
            cacheable: Some(true),
            cache_scope: None,
        }],
        messages: history.clone(),
        tools: vec![ToolSpec {
            name: "read".into(),
            description: "Read a file".into(),
            input_schema: RuntimeJson::Object(Default::default()),
            kind: ToolSpecKind::Function,
            format: None,
            namespace: None,
        }],
        native_deferred_tools: None,
        deferred_tools: Vec::new(),
        surfaced_deferred_names: Vec::new(),
        wire_caps: None,
        frozen_tools: None,
        frozen_instructions: None,
        tool_inventory_events: Vec::new(),
        tool_choice: None,
        max_output_tokens: 128_000,
        task_budget: None,
        output_schema: None,
        web_search: None,
        thinking: Some(ThinkingConfig::Enabled {
            budget_tokens: Some(32_000),
        }),
        effort: None,
        skip_cache_write: None,
        cache_ttl: None,
        cache_domain: None,
        cache_key: Some("cache-live".into()),
        context_management: None,
        context_hints: None,
        thinking_context: None,
    };
    let signal = AbortSignal::new();
    compactor.prepare_request(&live_snapshot, &signal);
    let recovered = compactor
        .threshold_compact(history.clone(), &config, None)
        .await;
    assert!(recovered.compacted);
    assert_eq!(history, durable_snapshot);

    // 3. Explicit provider summary default (e.g. 32,768) is still honored and clamped to model ceiling.
    compactor.bind_capabilities_provider(Arc::new(SummaryCapFixtureProvider {
        info: ProviderInfo {
            name: "FixtureExplicit".into(),
            base_url: None,
            env_key: None,
            default_model: "fixture-128k".into(),
        },
        max_output_tokens: 128_000,
        summary_default: Some(32_768),
    }));
    let explicit_summary = compactor
        .full_compact(history.clone(), &config, None, false)
        .await;
    assert!(explicit_summary.compacted);

    // 4. Narrow model ceiling (< 20,000) clamps uncached summary requests below 20,000.
    compactor.bind_capabilities_provider(Arc::new(SummaryCapFixtureProvider {
        info: ProviderInfo {
            name: "FixtureNarrow".into(),
            base_url: None,
            env_key: None,
            default_model: "fixture-128k".into(),
        },
        max_output_tokens: 8_192,
        summary_default: None,
    }));
    let mut narrow_config = config.clone();
    narrow_config.model_max_output_tokens = Some(8_192);
    let narrow_summary = compactor
        .full_compact(history, &narrow_config, None, false)
        .await;
    assert!(narrow_summary.compacted);

    let requests = seen.lock().unwrap();
    assert_eq!(requests.len(), 5);
    assert_eq!(
        requests[0].max_output_tokens,
        DEFAULT_SUMMARY_MAX_OUTPUT_TOKENS
    );
    assert_eq!(requests[1].max_output_tokens, 128_000);
    assert_eq!(
        requests[1].thinking,
        Some(ThinkingConfig::Enabled {
            budget_tokens: Some(32_000),
        })
    );
    assert_eq!(
        requests[2].max_output_tokens,
        DEFAULT_SUMMARY_MAX_OUTPUT_TOKENS
    );
    assert_eq!(requests[2].thinking, Some(ThinkingConfig::Disabled));
    let aged_len = requests[2]
        .messages
        .iter()
        .find_map(|msg| match msg {
            Message::ToolResult(tr) if tr.uuid == "tr-aged" => match tr.content.first() {
                Some(OutputBlock::Text(t)) => Some(t.text.try_to_utf8().unwrap().len()),
                _ => None,
            },
            _ => None,
        })
        .expect("aged tool output must exist in lean fallback request");
    assert!(aged_len < 4_000, "expected pruned length, got {aged_len}");
    assert_eq!(requests[3].max_output_tokens, 32_768);
    assert_eq!(requests[4].max_output_tokens, 8_192);
}

struct StaticAuth;

#[async_trait]
impl AuthSource for StaticAuth {
    async fn get_headers(&self, _signal: &AbortSignal) -> Result<AuthHeaders, ProviderError> {
        Ok(HashMap::from([(
            "Authorization".to_owned(),
            "Bearer fixture-token".to_owned(),
        )]))
    }
}

async fn read_json_body(socket: &mut TcpStream) -> Value {
    let mut bytes = Vec::new();
    let mut buf = [0_u8; 4096];
    let (header_end, length) = loop {
        let count = socket.read(&mut buf).await.unwrap();
        assert!(count > 0);
        bytes.extend_from_slice(&buf[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&bytes[..end]);
            let length = headers
                .lines()
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            break (end + 4, length);
        }
    };
    while bytes.len() < header_end + length {
        let count = socket.read(&mut buf).await.unwrap();
        assert!(count > 0);
        bytes.extend_from_slice(&buf[..count]);
    }
    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap()
}

#[tokio::test]
async fn openai_provider_recovers_from_openai_vllm_and_sglang_output_reservation_errors() {
    let cases = [
        (
            OpenAiApi::Chat,
            "max_completion_tokens",
            "This model's maximum context length is 131072 tokens. However, you requested 180000 tokens (116000 in the messages, 64000 in the completion). Please reduce the length of the messages or completion.",
            14_072_u64,
        ),
        (
            OpenAiApi::Chat,
            "max_completion_tokens",
            "'max_tokens' or 'max_completion_tokens' is too large: 64000. This model's maximum context length is 131072 tokens and your request has 116000 input tokens (64000 > 131072 - 116000).",
            14_072,
        ),
        (
            OpenAiApi::Responses,
            "max_output_tokens",
            "Requested token count exceeds the model's maximum context length of 131072 tokens. You requested a total of 180000 tokens: 116000 tokens from the input messages and 64000 tokens for the completion.",
            14_072,
        ),
    ];

    for (api, wire_field, rejection_message, expected_adjusted) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let err_payload = json!({
            "error": {
                "type": "invalid_request_error",
                "message": rejection_message
            }
        })
        .to_string();
        let ok_sse = match api {
            OpenAiApi::Responses => "data: {\"type\":\"response.output_text.delta\",\"delta\":\"recovered\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"output\":[]}}\n\n",
            OpenAiApi::Chat => "data: {\"id\":\"cmpl-1\",\"model\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"recovered\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"cmpl-1\",\"model\":\"fixture\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
        };
        let server = tokio::spawn(async move {
            let mut seen = Vec::new();
            for (status, content_type, body) in [
                (400_u16, "application/json", err_payload.as_str()),
                (200_u16, "text/event-stream", ok_sse),
            ] {
                let (mut socket, _) =
                    tokio::time::timeout(Duration::from_secs(5), listener.accept())
                        .await
                        .unwrap()
                        .unwrap();
                seen.push(read_json_body(&mut socket).await);
                let resp = format!(
                    "HTTP/1.1 {status} Fixture\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(resp.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
            seen
        });

        let provider = OpenAIProvider::new(OpenAIProviderOptions {
            api_key: None,
            auth_source: Some(Arc::new(StaticAuth)),
            base_url: Some(base_url),
            default_model: Some("fixture".to_owned()),
            api: Some(api),
            capabilities: Some(ModelCapabilities {
                context_window: Some(131_072),
                max_output_tokens: Some(64_000),
                ..Default::default()
            }),
            retry: Some(RetryOptions {
                max_attempts: Some(1),
                congestion_hold_ms: Some(0),
                unbounded_network_retries: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        });

        let request = ModelRequest {
            supports_image_detail_original: false,
            model_verbosity: None,
            reasoning_summary: ReasoningSummary::Auto,
            model: "fixture".into(),
            image_limits: None,
            max_media_blocks: None,
            system: Vec::new(),
            messages: vec![Message::User(UserMessage {
                uuid: "u-1".into(),
                content: vec![ContentBlock::Text(text_block("hello"))],
                is_meta: None,
                question_answer: None,
            })],
            tools: Vec::new(),
            native_deferred_tools: None,
            deferred_tools: Vec::new(),
            surfaced_deferred_names: Vec::new(),
            wire_caps: None,
            frozen_tools: None,
            frozen_instructions: None,
            tool_inventory_events: Vec::new(),
            tool_choice: None,
            max_output_tokens: 64_000,
            task_budget: None,
            output_schema: None,
            web_search: None,
            thinking: None,
            effort: None,
            skip_cache_write: None,
            cache_ttl: None,
            cache_domain: None,
            cache_key: None,
            context_management: None,
            context_hints: None,
            thinking_context: None,
        };

        let events: Vec<ModelStreamEvent> =
            provider.stream(request, AbortSignal::new()).collect().await;
        let bodies = server.await.unwrap();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0][wire_field], json!(64_000));
        assert_eq!(bodies[1][wire_field], json!(expected_adjusted));
        assert!(events.iter().any(
            |event| matches!(event, ModelStreamEvent::TextDelta { text } if text == "recovered")
        ));
        assert!(!events
            .iter()
            .any(|event| matches!(event, ModelStreamEvent::Error { .. })));
    }
}

struct CapturingGeminiClient {
    seen: Arc<Mutex<Vec<GenerateContentParameters>>>,
}

#[async_trait]
impl GeminiClient for CapturingGeminiClient {
    async fn generate_content_stream(
        &self,
        params: GenerateContentParameters,
        _headers: Option<AuthHeaders>,
        _extra_headers: Vec<(String, String)>,
        _signal: AbortSignal,
    ) -> Result<GeminiChunkStream, GeminiApiError> {
        self.seen.lock().unwrap().push(params);
        let chunk: GenerateContentResponse = runtime_codec::decode_text(&RuntimeString::from(
            "{\"candidates\":[{\"finishReason\":\"STOP\"}]}",
        ))
        .unwrap();
        Ok(Box::pin(futures::stream::iter(vec![Ok(chunk)])))
    }
}

#[tokio::test]
async fn gemini_provider_clamps_outbound_max_output_tokens_to_model_capabilities() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let provider = GeminiProvider::new(GeminiProviderOptions {
        client: Some(Arc::new(CapturingGeminiClient { seen: seen.clone() })),
        capabilities: Some(ModelCapabilities {
            max_output_tokens: Some(16_384),
            ..Default::default()
        }),
        capabilities_by_model: Some(HashMap::from([(
            "gemini-8k".to_owned(),
            ModelCapabilities {
                max_output_tokens: Some(8_192),
                ..Default::default()
            },
        )])),
        ..Default::default()
    });

    let make_req = |model: &str, max_output_tokens: u64| ModelRequest {
        supports_image_detail_original: false,
        model_verbosity: None,
        reasoning_summary: ReasoningSummary::Auto,
        model: model.into(),
        image_limits: None,
        max_media_blocks: None,
        system: Vec::new(),
        messages: vec![Message::User(UserMessage {
            uuid: "u-1".into(),
            content: vec![ContentBlock::Text(text_block("hi"))],
            is_meta: None,
            question_answer: None,
        })],
        tools: Vec::new(),
        native_deferred_tools: None,
        deferred_tools: Vec::new(),
        surfaced_deferred_names: Vec::new(),
        wire_caps: None,
        frozen_tools: None,
        frozen_instructions: None,
        tool_inventory_events: Vec::new(),
        tool_choice: None,
        max_output_tokens,
        task_budget: None,
        output_schema: None,
        web_search: None,
        thinking: None,
        effort: None,
        skip_cache_write: None,
        cache_ttl: None,
        cache_domain: None,
        cache_key: None,
        context_management: None,
        context_hints: None,
        thinking_context: None,
    };

    let _: Vec<ModelStreamEvent> = provider
        .stream(make_req("gemini-8k", 128_000), AbortSignal::new())
        .collect()
        .await;
    let _: Vec<ModelStreamEvent> = provider
        .stream(make_req("gemini-default", 128_000), AbortSignal::new())
        .collect()
        .await;

    let captured = seen.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].config.max_output_tokens, 8_192);
    assert_eq!(captured[1].config.max_output_tokens, 16_384);
}
