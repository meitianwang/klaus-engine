//! Defect: Claude models whose default `thinking.display` is `"omitted"` (including Opus/Sonnet 5.6)
//! did not request `thinking.display = "titles"` with the `thinking-display-titles-2026-12-01` beta,
//! leaving long reasoning passes without streaming status updates.
//! Root cause: `AnthropicProvider::stream` omitted `thinking.display` and the titles beta header,
//! lacked 400 fallback/learning when an endpoint rejects the beta, and did not tag title deltas.

use futures::StreamExt;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::provider::anthropic::{AnthropicProvider, AnthropicProviderOptions};
use klaus_agent_core::provider::retry::RetryOptions;
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_codec, runtime_json};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::events::EngineEvent;
use klaus_agent_core::types::provider::{
    ModelCapabilities, ModelProvider, ModelRequest, ModelStreamEvent, ThinkingCapability,
    ThinkingConfig,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

type CapturedRequests = Arc<Mutex<Vec<(HashMap<String, String>, Value)>>>;

async fn read_http_json_request(socket: &mut TcpStream) -> (HashMap<String, String>, Value) {
    let mut bytes = Vec::new();
    loop {
        let mut chunk = [0u8; 4096];
        let count = socket.read(&mut chunk).await.unwrap();
        assert!(count > 0, "expected complete HTTP request");
        bytes.extend_from_slice(&chunk[..count]);
        if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let header_text = String::from_utf8_lossy(&bytes[..end]);
            let mut headers = HashMap::new();
            let mut length = 0usize;
            for line in header_text.lines().skip(1) {
                if let Some((name, value)) = line.split_once(':') {
                    let key = name.trim().to_ascii_lowercase();
                    let val = value.trim().to_string();
                    if key == "content-length" {
                        length = val.parse().unwrap_or(0);
                    }
                    headers.insert(key, val);
                }
            }
            if bytes.len() >= end + 4 + length {
                let body = serde_json::from_slice(&bytes[end + 4..end + 4 + length]).unwrap();
                return (headers, body);
            }
        }
    }
}

fn sse_titles_response(model: &str, titles: &[&str], answer: &str) -> String {
    let mut frames = vec![
        json!({
            "type": "message_start",
            "message": { "model": model, "usage": { "input_tokens": 24, "output_tokens": 0 } }
        }),
        json!({
            "type": "content_block_start",
            "index": 0,
            "content_block": { "type": "thinking", "thinking": "", "signature": "" }
        }),
    ];
    for title in titles {
        frames.push(json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": { "type": "thinking_delta", "thinking": title }
        }));
        frames.push(json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": { "type": "thinking_delta", "thinking": "" }
        }));
    }
    frames.extend([
        json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": { "type": "signature_delta", "signature": "sig-titles-001" }
        }),
        json!({ "type": "content_block_stop", "index": 0 }),
        json!({
            "type": "content_block_start",
            "index": 1,
            "content_block": { "type": "text", "text": "" }
        }),
        json!({
            "type": "content_block_delta",
            "index": 1,
            "delta": { "type": "text_delta", "text": answer }
        }),
        json!({ "type": "content_block_stop", "index": 1 }),
        json!({
            "type": "message_delta",
            "delta": { "stop_reason": "end_turn" },
            "usage": { "output_tokens": 12 }
        }),
        json!({ "type": "message_stop" }),
    ]);
    let body: String = frames
        .into_iter()
        .map(|frame| format!("data: {frame}\n\n"))
        .collect();
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

fn error_400_response(message: &str) -> String {
    let body = json!({
        "type": "error",
        "error": {
            "type": "invalid_request_error",
            "message": message
        }
    })
    .to_string();
    format!(
        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

fn adaptive_caps() -> ModelCapabilities {
    ModelCapabilities {
        thinking: Some(ThinkingCapability {
            adaptive: true,
            interleaved: true,
            can_disable_thinking: false,
        }),
        ..Default::default()
    }
}

fn build_provider(base_url: &str, model: &str, first_party: bool) -> AnthropicProvider {
    let mut provider = AnthropicProvider::new(AnthropicProviderOptions {
        api_key: Some("test-key".into()),
        base_url: Some(base_url.to_string()),
        default_model: Some(model.to_string()),
        capabilities: Some(adaptive_caps()),
        retry: Some(RetryOptions {
            max_attempts: Some(1),
            congestion_hold_ms: Some(0),
            unbounded_network_retries: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    });
    if first_party {
        provider.testing_set_first_party(true);
    }
    provider
}

fn sample_request(model: &str) -> ModelRequest {
    let payload = json!({
        "model": model,
        "system": [],
        "messages": [{
            "type": "user",
            "uuid": "u-1",
            "content": [{ "type": "text", "text": "hi" }]
        }],
        "tools": [],
        "maxOutputTokens": 4096
    });
    let mut req: ModelRequest =
        runtime_codec::decode_value(&runtime_json::parse(&payload.to_string().into()).unwrap())
            .unwrap();
    req.thinking = Some(ThinkingConfig::Adaptive);
    req
}

#[tokio::test]
async fn first_party_claude_56_sends_thinking_titles_and_streams_tagged_engine_events() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().to_string_lossy().into_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let captured: CapturedRequests = Arc::new(Mutex::new(Vec::new()));
    let captured_server = Arc::clone(&captured);

    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let req = read_http_json_request(&mut socket).await;
        captured_server.lock().unwrap().push(req);
        let resp = sse_titles_response(
            "claude-opus-5-6",
            &[
                "Checking workspace configuration.\n",
                "Preparing final answer.\n",
            ],
            "All set.",
        );
        socket.write_all(resp.as_bytes()).await.unwrap();
        let _ = socket.shutdown().await;
    });

    let provider = Arc::new(build_provider(&base_url, "claude-opus-5-6", true));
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
    options.config.as_mut().unwrap()["thinking"] = json!(true);
    options.config.as_mut().unwrap()["prewarm"] = json!(false);

    let session = Agent::new(options).start_session(StartSessionOptions {
        cwd: Some(root.clone().into()),
        user_config_dir: Some(root.into()),
        ..Default::default()
    });

    let events: Vec<EngineEvent> = session
        .run_streamed(Input::Text("Check config".into()), TurnOptions::default())
        .events
        .collect()
        .await;
    server.await.unwrap();
    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();

    let recorded = captured.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    let (headers, body) = &recorded[0];
    assert_eq!(
        body["thinking"],
        json!({ "type": "adaptive", "display": "titles" }),
        "first-party claude-opus-5-6 must request thinking.display = titles"
    );
    let beta = headers
        .get("anthropic-beta")
        .map(String::as_str)
        .unwrap_or("");
    assert!(
        beta.contains("thinking-display-titles-2026-12-01"),
        "expected titles beta header, got: {beta}"
    );

    let thinking_deltas: Vec<(String, Option<String>)> = events
        .iter()
        .filter_map(|event| match event {
            EngineEvent::ThinkingDelta { text, display, .. } => Some((
                text.try_to_utf8().unwrap(),
                display.as_ref().map(|d| d.try_to_utf8().unwrap()),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        thinking_deltas,
        vec![
            (
                "Checking workspace configuration.\n".to_string(),
                Some("titles".to_string())
            ),
            (
                "Preparing final answer.\n".to_string(),
                Some("titles".to_string())
            ),
        ],
        "empty keepalive thinking_delta frames must be skipped and title deltas tagged display=titles"
    );
}

#[tokio::test]
async fn third_party_gateway_and_legacy_models_omit_thinking_display_titles() {
    for (model, first_party) in [
        ("claude-opus-5-6", false),
        ("claude-opus-4-6", true),
        ("claude-sonnet-4-6", true),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let captured: CapturedRequests = Arc::new(Mutex::new(Vec::new()));
        let captured_server = Arc::clone(&captured);

        let model_owned = model.to_string();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let req = read_http_json_request(&mut socket).await;
            captured_server.lock().unwrap().push(req);
            let resp = sse_titles_response(&model_owned, &["Summary text"], "Done.");
            socket.write_all(resp.as_bytes()).await.unwrap();
            let _ = socket.shutdown().await;
        });

        let provider = build_provider(&base_url, model, first_party);
        let mut stream = provider.stream(sample_request(model), AbortSignal::new());
        let mut events = Vec::new();
        while let Some(ev) = stream.next().await {
            events.push(ev);
        }
        server.await.unwrap();

        let recorded = captured.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        let (headers, body) = &recorded[0];
        assert!(
            body["thinking"].get("display").is_none(),
            "{model} (first_party={first_party}) must omit thinking.display, got: {}",
            body["thinking"]
        );
        let beta = headers
            .get("anthropic-beta")
            .map(String::as_str)
            .unwrap_or("");
        assert!(
            !beta.contains("thinking-display-titles-2026-12-01"),
            "{model} (first_party={first_party}) must omit titles beta header, got: {beta}"
        );
        assert!(
            events
                .iter()
                .all(|ev| !matches!(ev, ModelStreamEvent::ThinkingTitleDelta { .. })),
            "{model} (first_party={first_party}) must emit ordinary ThinkingDelta, not ThinkingTitleDelta"
        );
    }
}

#[tokio::test]
async fn rejected_thinking_titles_400_retries_without_titles_and_learns_for_next_turn() {
    for (case_name, refusal_message) in [
        (
            "explicit_beta_refusal",
            "Unexpected value(s) `thinking-display-titles-2026-12-01` for the `anthropic-beta` header.",
        ),
        (
            "hipaa_org_refusal",
            "HIPAA-enabled organizations cannot use the thinking titles beta header.",
        ),
        (
            "generic_beta_refusal",
            "Unexpected value in anthropic-beta header",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let captured: CapturedRequests = Arc::new(Mutex::new(Vec::new()));
        let captured_server = Arc::clone(&captured);
        let refusal = refusal_message.to_string();

        let server = tokio::spawn(async move {
            // Attempt 0 (Turn 1): reject titles beta with 400.
            // Attempt 1 (Turn 1 retry): succeed without titles.
            // Attempt 2 (Turn 2): client remembers refusal and omits titles on first try.
            for attempt in 0..3 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let req = read_http_json_request(&mut socket).await;
                captured_server.lock().unwrap().push(req);
                let resp = if attempt == 0 {
                    error_400_response(&refusal)
                } else {
                    sse_titles_response("claude-sonnet-5-6", &["Plain thought"], "Recovered.")
                };
                socket.write_all(resp.as_bytes()).await.unwrap();
                let _ = socket.shutdown().await;
            }
        });

        let provider = build_provider(&base_url, "claude-sonnet-5-6", true);

        let mut turn1_events = Vec::new();
        let mut stream1 = provider.stream(sample_request("claude-sonnet-5-6"), AbortSignal::new());
        while let Some(ev) = stream1.next().await {
            turn1_events.push(ev);
        }
        assert!(
            turn1_events
                .iter()
                .any(|ev| matches!(ev, ModelStreamEvent::TextDelta { text } if text == "Recovered.")),
            "{case_name}: Turn 1 retry must succeed after stripping rejected titles beta: {turn1_events:?}"
        );
        assert!(
            turn1_events
                .iter()
                .all(|ev| !matches!(ev, ModelStreamEvent::ThinkingTitleDelta { .. })),
            "{case_name}: downgraded stream must not tag deltas as titles"
        );

        let mut turn2_events = Vec::new();
        let mut stream2 = provider.stream(sample_request("claude-sonnet-5-6"), AbortSignal::new());
        while let Some(ev) = stream2.next().await {
            turn2_events.push(ev);
        }
        assert!(turn2_events
            .iter()
            .any(|ev| matches!(ev, ModelStreamEvent::TextDelta { text } if text == "Recovered.")));

        server.await.unwrap();

        let recorded = captured.lock().unwrap();
        assert_eq!(recorded.len(), 3, "{case_name}");

        assert_eq!(
            recorded[0].1["thinking"],
            json!({ "type": "adaptive", "display": "titles" }),
            "{case_name}: attempt 0 must send thinking.display = titles"
        );
        assert!(
            recorded[0]
                .0
                .get("anthropic-beta")
                .is_some_and(|v| v.contains("thinking-display-titles-2026-12-01")),
            "{case_name}: attempt 0 must send titles beta header"
        );

        for idx in [1usize, 2usize] {
            assert_eq!(
                recorded[idx].1["thinking"],
                json!({ "type": "adaptive" }),
                "{case_name}: attempt {idx} must strip thinking.display while keeping thinking.type"
            );
            let beta = recorded[idx]
                .0
                .get("anthropic-beta")
                .map(String::as_str)
                .unwrap_or("");
            assert!(
                !beta.contains("thinking-display-titles-2026-12-01"),
                "{case_name}: attempt {idx} must omit rejected titles beta header, got: {beta}"
            );
        }
    }
}
