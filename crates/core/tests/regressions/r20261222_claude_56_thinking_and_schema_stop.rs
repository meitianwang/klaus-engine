//! Defect: Claude 5.6 wire requests could emit forbidden disabled/manual-budget thinking fields
//! and `schema_enforcement_failed` stop reasons silently settled turns as normal `EndTurn`.
//! Root cause: adaptive-only protocol guards did not lock Claude 5.6 model IDs against manual
//! budgets or stale capabilities, and `map_stop_reason` mapped `schema_enforcement_failed` to `EndTurn`.

use futures::StreamExt;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::provider::anthropic::{AnthropicProvider, AnthropicProviderOptions};
use klaus_agent_core::provider::retry::RetryOptions;
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_codec, runtime_json};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::{EngineErrorCode, ProviderErrorKind};
use klaus_agent_core::types::events::EngineEvent;
use klaus_agent_core::types::provider::{
    ModelCapabilities, ModelProvider, ModelRequest, ThinkingCapability, ThinkingConfig,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn read_json_request_body(socket: &mut TcpStream) -> Value {
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0u8; 4096];
        let count = socket.read(&mut chunk).await.unwrap();
        assert!(count > 0, "expected complete HTTP request body");
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&bytes[..end]);
            let length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map(|(_, value)| value.trim().parse::<usize>().unwrap())
                .unwrap();
            if bytes.len() >= end + 4 + length {
                return serde_json::from_slice(&bytes[end + 4..end + 4 + length]).unwrap();
            }
        }
    }
}

fn sse_response(stop_reason: &str, text: &str) -> String {
    let body: String = [
        json!({
            "type": "message_start",
            "message": { "model": "claude-opus-5-6", "usage": { "input_tokens": 18, "output_tokens": 0 } }
        }),
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": { "type": "text", "text": "" }
        }),
        json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": { "type": "text_delta", "text": text }
        }),
        json!({
            "type": "content_block_stop",
            "index": 0
        }),
        json!({
            "type": "message_delta",
            "delta": { "stop_reason": stop_reason },
            "usage": { "output_tokens": 9 }
        }),
        json!({ "type": "message_stop" }),
    ]
    .into_iter()
    .map(|event| format!("data: {event}\n\n"))
    .collect();
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

#[tokio::test]
async fn schema_enforcement_failed_fails_turn_even_after_partial_streamed_text() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().to_string_lossy().into_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let _body = read_json_request_body(&mut socket).await;
        let reply = sse_response("schema_enforcement_failed", "{\"partial_unclosed_json\":");
        socket.write_all(reply.as_bytes()).await.unwrap();
        let _ = socket.shutdown().await;
    });

    let provider = Arc::new(AnthropicProvider::new(AnthropicProviderOptions {
        api_key: Some("sk-ant-fixture".into()),
        base_url: Some(base_url),
        default_model: Some("claude-opus-5-6".into()),
        retry: Some(RetryOptions {
            max_attempts: Some(1),
            congestion_hold_ms: Some(0),
            unbounded_network_retries: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    }));

    let process = RuntimeProcessContext::initialize(
        super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor(),
    )
    .unwrap();
    let mut options =
        super::r7c876d49_spec_restores_latest_permission_policy::agent_options(process.clone());
    options.provider = provider;
    options.cwd = Some(root.clone());
    options.tools = Some(Vec::new());
    options.config.as_mut().unwrap()["model"] = json!("claude-opus-5-6");
    options.config.as_mut().unwrap()["prewarm"] = json!(false);

    let session = Agent::new(options).start_session(StartSessionOptions {
        cwd: Some(root.clone().into()),
        user_config_dir: Some(root.into()),
        ..Default::default()
    });

    let events: Vec<EngineEvent> = session
        .run_streamed(
            Input::Text("produce structured json".into()),
            TurnOptions::default(),
        )
        .events
        .collect()
        .await;
    server.await.unwrap();
    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();

    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EngineEvent::TurnCompleted { .. })),
        "schema_enforcement_failed must never settle as TurnCompleted: {events:?}"
    );
    let failed = events
        .iter()
        .find_map(|event| match event {
            EngineEvent::TurnFailed { error, .. } => Some(error),
            _ => None,
        })
        .expect("expected TurnFailed event for schema_enforcement_failed");
    assert_eq!(failed.code, EngineErrorCode::ProviderError);
    assert_eq!(
        failed.provider_kind,
        Some(ProviderErrorKind::InvalidRequest)
    );
    let failed_message = failed.message.try_to_utf8().unwrap();
    assert!(
        failed_message.contains("schema enforcement"),
        "unexpected failure message: {failed_message}"
    );
}

#[tokio::test]
async fn claude_56_wire_requests_never_send_disabled_thinking_between_tools_or_budget_tokens() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured_server = captured.clone();

    let server = tokio::spawn(async move {
        for _ in 0..3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let body = read_json_request_body(&mut socket).await;
            captured_server.lock().unwrap().push(body);
            let reply = sse_response("end_turn", "{\"title\":\"ok\"}");
            socket.write_all(reply.as_bytes()).await.unwrap();
            let _ = socket.shutdown().await;
        }
    });

    // Deliberately supply stale `can_disable_thinking: true` capabilities on a
    // third-party base URL to verify the model-level Claude 5.6 protocol guard.
    let provider = AnthropicProvider::new(AnthropicProviderOptions {
        api_key: Some("sk-ant-fixture".into()),
        base_url: Some(base_url),
        default_model: Some("claude-opus-5-6-20261201".into()),
        capabilities: Some(ModelCapabilities {
            structured_output: false,
            thinking: Some(ThinkingCapability {
                adaptive: false,
                interleaved: true,
                can_disable_thinking: true,
            }),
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

    let build_req = |model: &str, thinking: Option<ThinkingConfig>, with_schema: bool| {
        let mut payload = json!({
            "model": model,
            "system": [],
            "messages": [{
                "type": "user",
                "uuid": "u-1",
                "content": [{ "type": "text", "text": "hello" }]
            }],
            "tools": [],
            "maxOutputTokens": 4096
        });
        if with_schema {
            payload["outputSchema"] = json!({
                "type": "object",
                "properties": { "title": { "type": "string" } },
                "required": ["title"]
            });
        }
        let raw = runtime_json::parse(&payload.to_string().into()).unwrap();
        let mut req: ModelRequest = runtime_codec::decode_value(&raw).unwrap();
        req.thinking = thinking;
        req
    };

    // 1) Legacy manual budget_tokens on dated Opus 5.6 -> coerced to adaptive.
    let _: Vec<_> = provider
        .stream(
            build_req(
                "claude-opus-5-6-20261201",
                Some(ThinkingConfig::Enabled {
                    budget_tokens: Some(2048),
                }),
                false,
            ),
            AbortSignal::new(),
        )
        .collect()
        .await;

    // 2) Forced structured output on Sonnet 5.6 -> adaptive thinking, never disabled.
    let _: Vec<_> = provider
        .stream(
            build_req("claude-sonnet-5-6", Some(ThinkingConfig::Disabled), true),
            AbortSignal::new(),
        )
        .collect()
        .await;

    // 3) Disabled thinking on Opus 5.6 -> omitted from wire JSON, never `type: "disabled"`.
    let _: Vec<_> = provider
        .stream(
            build_req("claude-opus-5-6", Some(ThinkingConfig::Disabled), false),
            AbortSignal::new(),
        )
        .collect()
        .await;

    server.await.unwrap();

    let bodies = captured.lock().unwrap();
    assert_eq!(bodies.len(), 3);
    assert_eq!(bodies[0]["thinking"], json!({ "type": "adaptive" }));
    assert_eq!(bodies[1]["thinking"], json!({ "type": "adaptive" }));
    assert!(bodies[2].get("thinking").is_none(), "{}", bodies[2]);
    for (idx, body) in bodies.iter().enumerate() {
        let serialized = body.to_string();
        assert!(
            !serialized.contains("\"disabled\""),
            "request {idx} leaked disabled thinking: {serialized}"
        );
        assert!(
            !serialized.contains("budget_tokens"),
            "request {idx} leaked budget_tokens: {serialized}"
        );
        assert!(
            !serialized.contains("between_tools"),
            "request {idx} leaked between_tools: {serialized}"
        );
    }
}
