//! Defect: a persistent Codex subscription WebSocket stream could stall mid-tool-call
//! without TCP/WebSocket keepalive detection, remain silent up to the full prefill idle
//! timeout (300s) before retrying, keep retrying over the broken WebSocket path without
//! falling back to HTTP SSE for that session, and hide transient worker reconnect notices
//! during orchestrated execution stages.
//! Root cause: reqwest clients lacked TCP keepalive probes, `drive_codex_websocket_turn`
//! had no client-side Ping/Pong heartbeat or mid-stream session HTTP fallback tracking,
//! `RequestTiming` applied the full prefill idle budget even after active text/tool-argument
//! output began, and `drain_orchestration_stage` dropped all child `Notification` events.
//! Work item: 20261202 streaming stall resilience and WebSocket-to-SSE fallback.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::provider::auth::AuthSource;
use klaus_agent_core::provider::openai::{OpenAIProvider, OpenAIProviderOptions, OpenAiApi};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimePath;
use klaus_agent_core::schemas::effort::EffortLevel;
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::ProviderError;
use klaus_agent_core::types::events::{EngineEvent, NotificationLevel};
use klaus_agent_core::types::provider::{
    EffortCapability, ModelCapabilities, ModelProvider, ReasoningSummary, ThinkingCapability,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Message as WsMessage, Role};
use tokio_tungstenite::WebSocketStream;

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

struct SyntheticCodexOAuth {
    base_url: String,
    account_id: String,
}

#[async_trait]
impl AuthSource for SyntheticCodexOAuth {
    async fn get_headers(
        &self,
        _signal: &AbortSignal,
    ) -> Result<HashMap<String, String>, ProviderError> {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "Bearer synthetic-codex-oauth-token".to_string(),
        );
        headers.insert("chatgpt-account-id".to_string(), self.account_id.clone());
        Ok(headers)
    }

    fn base_url(&self) -> Option<&str> {
        Some(&self.base_url)
    }

    fn is_subscription_oauth(&self) -> bool {
        true
    }

    fn credential_account_id(&self) -> Option<String> {
        Some(self.account_id.clone())
    }
}

fn codex_model_capabilities() -> ModelCapabilities {
    ModelCapabilities {
        context_window: Some(272_000),
        effective_context_window_percent: Some(95),
        max_output_tokens: Some(128_000),
        thinking: Some(ThinkingCapability::default()),
        effort: Some(EffortCapability {
            levels: vec![EffortLevel::Low, EffortLevel::Medium, EffortLevel::High],
            default: Some(EffortLevel::Medium),
        }),
        supported_reasoning_efforts: vec!["low".into(), "medium".into(), "high".into()],
        default_reasoning_summary: Some(ReasoningSummary::None),
        supports_reasoning_summary_parameter: Some(true),
        responses_lite: Some(true),
        additional_tools: Some(true),
        mid_convo_system_messages: Some(true),
        ..Default::default()
    }
}

fn sse_text_response(resp_id: &str, text: &str) -> String {
    let msg_id = format!("msg_{resp_id}");
    let events = [
        json!({
            "type": "response.created",
            "response": {"id": resp_id, "status": "in_progress"}
        }),
        json!({
            "type": "response.output_item.added",
            "item": {"id": msg_id, "type": "message", "role": "assistant"}
        }),
        json!({
            "type": "response.output_text.delta",
            "item_id": msg_id,
            "delta": text
        }),
        json!({
            "type": "response.output_item.done",
            "item": {
                "id": msg_id,
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": text}]
            }
        }),
        json!({
            "type": "response.completed",
            "response": {
                "id": resp_id,
                "status": "completed",
                "usage": {
                    "input_tokens": 500,
                    "output_tokens": 12,
                    "total_tokens": 512,
                    "input_tokens_details": {"cached_tokens": 256}
                }
            }
        }),
    ];
    events
        .iter()
        .map(|ev| format!("data: {ev}\n\n"))
        .collect::<String>()
}

async fn read_http_request(
    stream: &mut tokio::net::TcpStream,
) -> (String, HashMap<String, String>, Vec<u8>) {
    let mut buf = Vec::new();
    let mut header_end = None;
    let mut chunk = [0u8; 4096];
    while header_end.is_none() {
        let n = stream.read(&mut chunk).await.expect("read request headers");
        assert!(n > 0, "unexpected EOF reading HTTP headers");
        buf.extend_from_slice(&chunk[..n]);
        header_end = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|idx| idx + 4);
    }
    let end = header_end.unwrap();
    let header_text = String::from_utf8_lossy(&buf[..end]).to_string();
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().unwrap_or_default().to_string();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let content_len = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buf[end..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut chunk).await.expect("read request body");
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_len);
    (request_line, headers, body)
}

async fn upgrade_ws(
    mut stream: tokio::net::TcpStream,
    headers: &HashMap<String, String>,
) -> WebSocketStream<tokio::net::TcpStream> {
    let key = headers
        .get("sec-websocket-key")
        .expect("missing sec-websocket-key");
    let accept = derive_accept_key(key.as_bytes());
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream
        .write_all(response.as_bytes())
        .await
        .expect("write 101");
    WebSocketStream::from_raw_socket(stream, Role::Server, None).await
}

fn build_codex_provider(base_url: String) -> Arc<OpenAIProvider> {
    let auth: Arc<dyn AuthSource> = Arc::new(SyntheticCodexOAuth {
        base_url: base_url.clone(),
        account_id: "acct_stall_test".to_string(),
    });
    Arc::new(
        OpenAIProvider::new(OpenAIProviderOptions {
            api: Some(OpenAiApi::Responses),
            base_url: Some(base_url),
            auth_source: Some(auth),
            default_model: Some("gpt-6.2-sol".into()),
            capabilities: Some(codex_model_capabilities()),
            ..Default::default()
        })
        .with_responses_websocket(Some(true)),
    )
}

fn session_config(idle_timeout_ms: u64, max_retries: u32) -> Value {
    json!({
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access",
        "model": "gpt-6.2-sol",
        "thinking": true,
        "modelSource": {
            "source": "codex",
            "modelId": "gpt-6.2-sol"
        },
        "maxRetries": max_retries,
        "streamIdleTimeoutMs": idle_timeout_ms,
        "streamTotalTimeoutMs": 30_000,
        "prewarm": false,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "checkpointing": false
    })
}

async fn send_partial_tool_call_then_stall(
    ws: &mut WebSocketStream<tokio::net::TcpStream>,
    resp_id: &str,
) {
    let events = [
        json!({
            "type": "response.created",
            "response": {"id": resp_id, "status": "in_progress"}
        }),
        json!({
            "type": "response.output_item.added",
            "item": {
                "id": "fc_1",
                "type": "function_call",
                "call_id": "call_1",
                "name": "write",
                "arguments": ""
            }
        }),
        json!({
            "type": "response.function_call_arguments.delta",
            "item_id": "fc_1",
            "delta": "{\"path\":\"migration.py\",\"content\":\"def upgrade():"
        }),
    ];
    for ev in events {
        ws.send(WsMessage::Text(ev.to_string()))
            .await
            .expect("send partial tool call frame");
    }
}

/// A half-open WebSocket connection that stops answering Ping frames mid-tool-call
/// must fail fast via `websocket_keepalive_timeout`, arm session-scoped HTTP SSE
/// fallback immediately, and complete on retry over HTTP SSE without waiting for
/// the full stream idle timeout.
#[tokio::test]
async fn codex_websocket_keepalive_timeout_midstream_falls_back_to_http_sse_and_completes_turn() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}/backend-api/codex");

    let transport_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let observed_pings = Arc::new(AtomicUsize::new(0));
    let log_srv = transport_log.clone();
    let pings_srv = observed_pings.clone();

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let log_srv = log_srv.clone();
            let pings_srv = pings_srv.clone();
            tokio::spawn(async move {
                let (req_line, headers, _body) = read_http_request(&mut stream).await;
                let is_ws = headers
                    .get("upgrade")
                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                log_srv.lock().unwrap().push(if is_ws {
                    format!("WS {req_line}")
                } else {
                    format!("HTTP {req_line}")
                });
                if is_ws {
                    let mut ws = upgrade_ws(stream, &headers).await;
                    if let Some(Ok(WsMessage::Text(_))) = ws.next().await {
                        send_partial_tool_call_then_stall(&mut ws, "resp_ws_dead").await;
                    }
                    // Consume incoming Ping frames WITHOUT sending Pong back.
                    while let Some(Ok(frame)) = ws.next().await {
                        if matches!(frame, WsMessage::Ping(_)) {
                            pings_srv.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            break;
                        }
                    }
                } else {
                    let sse = sse_text_response("resp_sse_recovered", "recovered over sse");
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Type: text/event-stream\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n{}",
                        sse.len(),
                        sse
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_dir = tempfile::tempdir().expect("cfgdir");
    let provider = build_codex_provider(base_url);
    provider.testing_set_ws_heartbeat(
        Duration::from_millis(200),
        Duration::from_millis(80),
        Duration::from_millis(80),
    );
    let provider_dyn: Arc<dyn ModelProvider> = provider;

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process);
    opts.provider = provider_dyn;
    opts.config = Some(session_config(10_000, 3));
    let agent = Agent::new(opts);
    let session = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session");

    let started = Instant::now();
    let streamed = session.run_streamed(
        Input::Text("generate migration".into()),
        TurnOptions::default(),
    );
    let mut events = streamed.events;
    let mut saw_reconnect_warn = false;
    let mut final_text = String::new();
    let mut turn_error: Option<String> = None;
    while let Some(ev) = events.next().await {
        match ev {
            EngineEvent::Notification {
                level: NotificationLevel::Warn,
                message,
            } => {
                if message
                    .try_to_utf8()
                    .is_ok_and(|m| m.starts_with("Reconnecting..."))
                {
                    saw_reconnect_warn = true;
                }
            }
            EngineEvent::TextDelta { text, .. } => {
                if let Ok(s) = text.try_to_utf8() {
                    final_text.push_str(&s);
                }
            }
            EngineEvent::TurnFailed { error, .. } => {
                turn_error = Some(error.message.try_to_utf8().unwrap_or_default());
            }
            _ => {}
        }
    }
    let elapsed = started.elapsed();

    server.abort();

    assert!(
        turn_error.is_none(),
        "turn should recover over HTTP SSE, got error: {turn_error:?}"
    );
    assert!(
        elapsed < Duration::from_secs(4),
        "half-open WebSocket keepalive timeout must fail fast well below 10s idle budget (took {elapsed:?})"
    );
    assert!(
        observed_pings.load(Ordering::SeqCst) >= 1,
        "client must have sent at least one WebSocket keepalive Ping frame"
    );
    assert!(
        final_text.contains("recovered over sse"),
        "turn must complete with HTTP SSE reply, got: {final_text:?}"
    );

    let transports = transport_log.lock().unwrap().clone();
    assert_eq!(
        transports.len(),
        2,
        "expected 1 WS attempt followed immediately by 1 HTTP SSE retry, got {transports:?}"
    );
    assert!(
        transports[0].starts_with("WS "),
        "first attempt should use WS: {transports:?}"
    );
    assert!(
        transports[1].starts_with("HTTP "),
        "retry after WS keepalive timeout must switch straight to HTTP SSE: {transports:?}"
    );
    assert!(
        saw_reconnect_warn,
        "retrying after WebSocket keepalive timeout should emit a Warn Reconnecting notification"
    );
}

/// When an intermediate proxy keeps answering WebSocket Ping with Pong while the
/// upstream model stops sending events, `Pong` must NOT reset the engine's outer
/// stream idle timeout. After consecutive mid-stream idle timeouts hit the fallback
/// threshold, the session must degrade to HTTP SSE and complete the turn.
#[tokio::test]
async fn codex_websocket_pong_does_not_mask_upstream_stall_and_repeated_stalls_fall_back_to_sse() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}/backend-api/codex");

    let transport_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let pong_replies = Arc::new(AtomicUsize::new(0));
    let log_srv = transport_log.clone();
    let pongs_srv = pong_replies.clone();

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let log_srv = log_srv.clone();
            let pongs_srv = pongs_srv.clone();
            tokio::spawn(async move {
                let (req_line, headers, _body) = read_http_request(&mut stream).await;
                let is_ws = headers
                    .get("upgrade")
                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                log_srv.lock().unwrap().push(if is_ws {
                    format!("WS {req_line}")
                } else {
                    format!("HTTP {req_line}")
                });
                if is_ws {
                    let mut ws = upgrade_ws(stream, &headers).await;
                    if let Some(Ok(WsMessage::Text(_))) = ws.next().await {
                        send_partial_tool_call_then_stall(&mut ws, "resp_ws_upstream_hung").await;
                    }
                    // Keep answering Ping with Pong (alive hop) while sending zero model frames.
                    while let Some(Ok(frame)) = ws.next().await {
                        if let WsMessage::Ping(payload) = frame {
                            pongs_srv.fetch_add(1, Ordering::SeqCst);
                            if ws.send(WsMessage::Pong(payload)).await.is_err() {
                                break;
                            }
                        }
                    }
                } else {
                    let sse = sse_text_response(
                        "resp_sse_after_threshold",
                        "recovered after ws threshold",
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Type: text/event-stream\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n{}",
                        sse.len(),
                        sse
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_dir = tempfile::tempdir().expect("cfgdir");
    let provider = build_codex_provider(base_url);
    provider.testing_set_ws_heartbeat(
        Duration::from_millis(200),
        Duration::from_millis(60),
        Duration::from_millis(60),
    );
    let provider_dyn: Arc<dyn ModelProvider> = provider;

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process);
    opts.provider = provider_dyn;
    opts.config = Some(session_config(250, 4));
    let agent = Agent::new(opts);
    let session = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session");

    let started = Instant::now();
    let result = session
        .run(
            Input::Text("generate migration".into()),
            TurnOptions::default(),
        )
        .await;
    let elapsed = started.elapsed();

    server.abort();

    assert!(
        result.error.is_none(),
        "turn should fall back to HTTP SSE after two WS mid-stream idle timeouts, got: {:?}",
        result.error
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "outer idle timeout must fire despite WS Pong replies (took {elapsed:?})"
    );
    assert!(
        pong_replies.load(Ordering::SeqCst) >= 2,
        "server must have replied with Pong frames during the upstream stall"
    );
    assert!(
        result
            .final_text
            .try_to_utf8()
            .unwrap()
            .contains("recovered after ws threshold"),
        "expected HTTP SSE recovery response, got: {:?}",
        result.final_text
    );

    let transports = transport_log.lock().unwrap().clone();
    assert_eq!(
        transports.len(),
        3,
        "expected 2 WS attempts hitting idle timeout followed by 1 HTTP SSE fallback, got {transports:?}"
    );
    assert!(
        transports[0].starts_with("WS "),
        "attempt 1 should use WS: {transports:?}"
    );
    assert!(
        transports[1].starts_with("WS "),
        "attempt 2 should retry WS once: {transports:?}"
    );
    assert!(
        transports[2].starts_with("HTTP "),
        "attempt 3 must switch to HTTP SSE after threshold: {transports:?}"
    );
}
