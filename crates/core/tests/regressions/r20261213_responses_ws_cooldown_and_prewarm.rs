//! Defect: Responses WebSocket fallback permanently locked a session to HTTP SSE
//! with no cooldown recovery, lacked `auth_scope` isolation, mis-scoped `400`
//! and `426` handshake rejections, dropped failure accounting when a pre-frame
//! disconnect fell back to HTTP, retained idle WebSocket transport state after
//! session close, warmed an isolated HTTP/2 pool instead of the HTTP/1.1
//! WebSocket upgrade pool, and blocked the first real turn on an in-flight
//! speculative prewarm probe.
//! Root cause: `CodexTransportState` stored only a proxy generation per
//! `(session_key, origin)` without cooldown deadlines, `Retry-After` handling,
//! or reconnect state reset; `open_codex_websocket` wrote `400`/`426` to origin
//! cooldown; pre-frame disconnect fallbacks omitted `record_ws_stream_failure`;
//! session shutdown lacked a provider eviction hook; `OpenAIProvider::prewarm_transport`
//! always probed `http_client()`; and `TransportPrewarm::resolve` waited up to
//! `PREWARM_CONNECT_TIMEOUT` for an in-flight speculative probe.
//! Work item: 20261213 Responses WebSocket cooldown recovery and prewarm alignment.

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

struct SyntheticSubscriptionAuth {
    base_url: String,
    account_id: String,
}

#[async_trait]
impl AuthSource for SyntheticSubscriptionAuth {
    async fn get_headers(
        &self,
        _signal: &AbortSignal,
    ) -> Result<HashMap<String, String>, ProviderError> {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "Bearer synthetic-subscription-token".to_string(),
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

fn responses_ws_capabilities() -> ModelCapabilities {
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

fn build_ws_provider(base_url: String, account_id: &str) -> Arc<OpenAIProvider> {
    let auth: Arc<dyn AuthSource> = Arc::new(SyntheticSubscriptionAuth {
        base_url: base_url.clone(),
        account_id: account_id.to_string(),
    });
    Arc::new(
        OpenAIProvider::new(OpenAIProviderOptions {
            api: Some(OpenAiApi::Responses),
            base_url: Some(base_url),
            auth_source: Some(auth),
            default_model: Some("gpt-6.2-sol".into()),
            capabilities: Some(responses_ws_capabilities()),
            ..Default::default()
        })
        .with_responses_websocket(Some(true)),
    )
}

fn session_config(prewarm: bool) -> Value {
    json!({
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access",
        "model": "gpt-6.2-sol",
        "thinking": true,
        "modelSource": {
            "source": "codex",
            "modelId": "gpt-6.2-sol"
        },
        "maxRetries": 2,
        "streamIdleTimeoutMs": 10_000,
        "streamTotalTimeoutMs": 30_000,
        "prewarm": prewarm,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "checkpointing": false
    })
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
                    "input_tokens": 120,
                    "output_tokens": 10,
                    "total_tokens": 130
                }
            }
        }),
    ];
    events
        .iter()
        .map(|ev| format!("data: {ev}\n\n"))
        .collect::<String>()
}

async fn send_ws_text_response(
    ws: &mut WebSocketStream<tokio::net::TcpStream>,
    resp_id: &str,
    text: &str,
) {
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
                    "input_tokens": 120,
                    "output_tokens": 10,
                    "total_tokens": 130
                }
            }
        }),
    ];
    for ev in events {
        ws.send(WsMessage::Text(ev.to_string()))
            .await
            .expect("send ws frame");
    }
}

async fn read_http_request(
    stream: &mut tokio::net::TcpStream,
) -> Option<(String, HashMap<String, String>, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut header_end = None;
    let mut chunk = [0u8; 4096];
    while header_end.is_none() {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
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
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_len);
    Some((request_line, headers, body))
}

async fn upgrade_ws(
    mut stream: tokio::net::TcpStream,
    headers: &HashMap<String, String>,
    extra_response_headers: &str,
) -> WebSocketStream<tokio::net::TcpStream> {
    let key = headers
        .get("sec-websocket-key")
        .expect("missing sec-websocket-key");
    let accept = derive_accept_key(key.as_bytes());
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\
         {extra_response_headers}\r\n"
    );
    stream
        .write_all(response.as_bytes())
        .await
        .expect("write 101");
    WebSocketStream::from_raw_socket(stream, Role::Server, None).await
}

fn start_agent_for_provider(provider: Arc<OpenAIProvider>, prewarm: bool) -> Agent {
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut opts = agent_options(process);
    opts.provider = provider;
    opts.config = Some(session_config(prewarm));
    Agent::new(opts)
}

/// `426 Upgrade Required` permanently disables WebSocket for the rejected
/// session under the current proxy generation (surviving past the cooldown
/// window) without disabling WebSocket for unrelated sessions sharing the same
/// provider.
#[tokio::test]
async fn responses_ws_426_permanently_disables_only_rejected_session() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}/backend-api/codex");

    let events_log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let rejected_session: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let log_srv = events_log.clone();
    let rej_srv = rejected_session.clone();

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let log_srv = log_srv.clone();
            let rej_srv = rej_srv.clone();
            tokio::spawn(async move {
                let Some((_req_line, headers, _body)) = read_http_request(&mut stream).await else {
                    return;
                };
                let sid = headers.get("session-id").cloned().unwrap_or_default();
                let is_ws = headers
                    .get("upgrade")
                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                if is_ws {
                    log_srv.lock().unwrap().push((sid.clone(), "WS".into()));
                    let reject_426 = rej_srv.lock().unwrap().as_deref() == Some(sid.as_str());
                    if reject_426 {
                        let body = "upgrade required";
                        let resp = format!(
                            "HTTP/1.1 426 Upgrade Required\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    } else {
                        let mut ws = upgrade_ws(stream, &headers, "").await;
                        if let Some(Ok(WsMessage::Text(_))) = ws.next().await {
                            send_ws_text_response(&mut ws, "resp_ws_ok", "ok over ws").await;
                        }
                    }
                } else {
                    log_srv.lock().unwrap().push((sid, "HTTP".into()));
                    let sse = sse_text_response("resp_http_ok", "ok over http");
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Type: text/event-stream\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n{sse}",
                        sse.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_dir = tempfile::tempdir().expect("cfgdir");
    let provider = build_ws_provider(base_url, "acct_426");
    provider.testing_set_ws_fallback_cooldown(Duration::from_millis(50));

    let agent = start_agent_for_provider(provider, false);
    let session_a = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session A");
    let session_b = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session B");

    let sid_a = session_a.id.try_to_utf8().unwrap();
    let sid_b = session_b.id.try_to_utf8().unwrap();
    *rejected_session.lock().unwrap() = Some(sid_a.clone());

    let out_a1 = session_a
        .run(Input::Text("turn 1".into()), TurnOptions::default())
        .await;
    assert!(out_a1.error.is_none(), "a1 error: {:?}", out_a1.error);
    assert!(out_a1
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("ok over http"));

    // Unrelated session B still uses WebSocket immediately.
    let out_b1 = session_b
        .run(Input::Text("turn b1".into()), TurnOptions::default())
        .await;
    assert!(out_b1.error.is_none(), "b1 error: {:?}", out_b1.error);
    assert!(out_b1
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("ok over ws"));

    // Wait beyond the 50ms test cooldown: 426 must remain permanent for session A.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let out_a2 = session_a
        .run(Input::Text("turn 2".into()), TurnOptions::default())
        .await;
    assert!(out_a2.error.is_none(), "a2 error: {:?}", out_a2.error);
    assert!(out_a2
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("ok over http"));

    session_a.dispose().await;
    session_b.dispose().await;
    server.abort();

    let log = events_log.lock().unwrap().clone();
    let a_events: Vec<&str> = log
        .iter()
        .filter(|(s, _)| s == &sid_a)
        .map(|(_, kind)| kind.as_str())
        .collect();
    let b_events: Vec<&str> = log
        .iter()
        .filter(|(s, _)| s == &sid_b)
        .map(|(_, kind)| kind.as_str())
        .collect();
    assert_eq!(a_events, vec!["WS", "HTTP", "HTTP"]);
    assert_eq!(b_events, vec!["WS"]);
}

/// A per-session `400` handshake rejection with `Retry-After` only cools down
/// the affected session (never poisoning sibling sessions), honors
/// `max(base_cooldown, Retry-After)`, and automatically reconnects over WS once
/// expired without carrying stale HTTP turn-state or `previous_response_id`.
#[tokio::test]
async fn responses_ws_400_scopes_cooldown_with_retry_after_and_recovers_cleanly() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}/backend-api/codex");

    let events_log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let recovered_ws_headers: Arc<Mutex<Option<HashMap<String, String>>>> =
        Arc::new(Mutex::new(None));
    let recovered_ws_frame: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let session_a_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let session_a_ws_attempts = Arc::new(AtomicUsize::new(0));

    let log_srv = events_log.clone();
    let hdr_srv = recovered_ws_headers.clone();
    let frame_srv = recovered_ws_frame.clone();
    let sid_a_srv = session_a_id.clone();
    let attempts_srv = session_a_ws_attempts.clone();

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let log_srv = log_srv.clone();
            let hdr_srv = hdr_srv.clone();
            let frame_srv = frame_srv.clone();
            let sid_a_srv = sid_a_srv.clone();
            let attempts_srv = attempts_srv.clone();
            tokio::spawn(async move {
                let Some((_req_line, headers, _body)) = read_http_request(&mut stream).await else {
                    return;
                };
                let sid = headers.get("session-id").cloned().unwrap_or_default();
                let is_a = sid_a_srv.lock().unwrap().as_deref() == Some(sid.as_str());
                let is_ws = headers
                    .get("upgrade")
                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                if is_ws {
                    log_srv.lock().unwrap().push((sid.clone(), "WS".into()));
                    if is_a && attempts_srv.fetch_add(1, Ordering::SeqCst) == 0 {
                        let body = "session handshake rejected";
                        let resp = format!(
                            "HTTP/1.1 400 Bad Request\r\n\
                             Retry-After: 0.25\r\n\
                             Content-Length: {}\r\n\
                             Connection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    } else {
                        if is_a {
                            *hdr_srv.lock().unwrap() = Some(headers.clone());
                        }
                        let mut ws = upgrade_ws(stream, &headers, "").await;
                        if let Some(Ok(WsMessage::Text(text))) = ws.next().await {
                            if is_a {
                                *frame_srv.lock().unwrap() = serde_json::from_str(&text).ok();
                            }
                            send_ws_text_response(&mut ws, "resp_ws_reconnected", "reconnected ws")
                                .await;
                        }
                    }
                } else {
                    log_srv.lock().unwrap().push((sid, "HTTP".into()));
                    let sse = sse_text_response("resp_http_fallback", "fallback http");
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Type: text/event-stream\r\n\
                         X-Codex-Turn-State: stale-http-sticky-token\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n{sse}",
                        sse.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_dir = tempfile::tempdir().expect("cfgdir");
    let provider = build_ws_provider(base_url, "acct_400");
    // Base cooldown 50ms; Retry-After 250ms must extend it to 250ms.
    provider.testing_set_ws_fallback_cooldown(Duration::from_millis(50));

    let agent = start_agent_for_provider(provider, false);
    let session_a = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session A");
    let session_b = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session B");

    let sid_a = session_a.id.try_to_utf8().unwrap();
    let sid_b = session_b.id.try_to_utf8().unwrap();
    *session_a_id.lock().unwrap() = Some(sid_a.clone());

    // Turn A1: 400 with Retry-After: 0.25 -> falls back to HTTP SSE.
    let out_a1 = session_a
        .run(Input::Text("a1".into()), TurnOptions::default())
        .await;
    assert!(out_a1.error.is_none(), "a1 error: {:?}", out_a1.error);
    assert!(out_a1
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("fallback http"));

    // Sibling session B must remain unaffected by session A's 400 rejection.
    let out_b1 = session_b
        .run(Input::Text("b1".into()), TurnOptions::default())
        .await;
    assert!(out_b1.error.is_none(), "b1 error: {:?}", out_b1.error);
    assert!(out_b1
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("reconnected ws"));

    // After 80ms (> 50ms base cooldown, < 250ms Retry-After), session A must still stay on HTTP.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let out_a2 = session_a
        .run(Input::Text("a2".into()), TurnOptions::default())
        .await;
    assert!(out_a2.error.is_none(), "a2 error: {:?}", out_a2.error);
    assert!(out_a2
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("fallback http"));

    // After another 230ms (> 250ms Retry-After), session A must recover WS cleanly.
    tokio::time::sleep(Duration::from_millis(230)).await;
    let out_a3 = session_a
        .run(Input::Text("a3".into()), TurnOptions::default())
        .await;
    assert!(out_a3.error.is_none(), "a3 error: {:?}", out_a3.error);
    assert!(out_a3
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("reconnected ws"));

    session_a.dispose().await;
    session_b.dispose().await;
    server.abort();

    let log = events_log.lock().unwrap().clone();
    let a_events: Vec<&str> = log
        .iter()
        .filter(|(s, _)| s == &sid_a)
        .map(|(_, kind)| kind.as_str())
        .collect();
    let b_events: Vec<&str> = log
        .iter()
        .filter(|(s, _)| s == &sid_b)
        .map(|(_, kind)| kind.as_str())
        .collect();
    assert_eq!(a_events, vec!["WS", "HTTP", "HTTP", "WS"]);
    assert_eq!(b_events, vec!["WS"]);

    let ws_headers = recovered_ws_headers
        .lock()
        .unwrap()
        .clone()
        .expect("recovered WS handshake headers");
    assert!(
        !ws_headers.contains_key("x-codex-turn-state"),
        "reconnected WS handshake must not carry stale HTTP turn state: {ws_headers:?}"
    );
    let ws_frame = recovered_ws_frame
        .lock()
        .unwrap()
        .clone()
        .expect("recovered WS frame");
    assert!(
        ws_frame.get("previous_response_id").is_none(),
        "reconnected WS frame must not carry stale previous_response_id: {ws_frame}"
    );
}

/// When WebSocket closes before emitting any downstream event and the
/// anchorless retry also closes before emitting any frame, the fallback path
/// must record the failure and arm session cooldown so the next turn goes
/// directly to HTTP SSE instead of failing twice on WebSocket again.
#[tokio::test]
async fn responses_ws_pre_first_frame_close_arms_fallback_for_subsequent_turns() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}/backend-api/codex");

    let transport_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let log_srv = transport_log.clone();

    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let log_srv = log_srv.clone();
            tokio::spawn(async move {
                let Some((_req_line, headers, _body)) = read_http_request(&mut stream).await else {
                    return;
                };
                let is_ws = headers
                    .get("upgrade")
                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                if is_ws {
                    log_srv.lock().unwrap().push("WS".into());
                    let mut ws = upgrade_ws(stream, &headers, "").await;
                    let _ = ws.next().await;
                    let _ = ws.send(WsMessage::Close(None)).await;
                } else {
                    log_srv.lock().unwrap().push("HTTP".into());
                    let sse = sse_text_response("resp_http_close_fallback", "served via http");
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Content-Type: text/event-stream\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n{sse}",
                        sse.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_dir = tempfile::tempdir().expect("cfgdir");
    let provider = build_ws_provider(base_url, "acct_preframe");
    let agent = start_agent_for_provider(provider, false);
    let session = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session");

    let out1 = session
        .run(Input::Text("turn 1".into()), TurnOptions::default())
        .await;
    assert!(out1.error.is_none(), "turn 1 error: {:?}", out1.error);

    let out2 = session
        .run(Input::Text("turn 2".into()), TurnOptions::default())
        .await;
    assert!(out2.error.is_none(), "turn 2 error: {:?}", out2.error);

    session.dispose().await;
    server.abort();

    let log = transport_log.lock().unwrap().clone();
    // Turn 1: initial WS + anchorless retry WS + HTTP fallback; Turn 2: straight to HTTP.
    assert_eq!(log, vec!["WS", "WS", "HTTP", "HTTP"]);
}

/// Closing a session must evict its idle WebSocket connection and per-session
/// transport state from the shared provider instead of leaking them until idle
/// expiry.
#[tokio::test]
async fn responses_ws_session_close_evicts_idle_socket_and_state() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}/backend-api/codex");

    let ws_closed = Arc::new(tokio::sync::Notify::new());
    let ws_closed_srv = ws_closed.clone();

    let server = tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let Some((_req_line, headers, _body)) = read_http_request(&mut stream).await else {
            return;
        };
        let mut ws = upgrade_ws(
            stream,
            &headers,
            "X-Codex-Turn-State: live-ws-turn-state\r\n",
        )
        .await;
        if let Some(Ok(WsMessage::Text(_))) = ws.next().await {
            send_ws_text_response(&mut ws, "resp_ws_idle", "idle ws reply").await;
        }
        // Wait until the client drops the idle WebSocket upon session shutdown.
        while let Some(Ok(_)) = ws.next().await {}
        ws_closed_srv.notify_one();
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_dir = tempfile::tempdir().expect("cfgdir");
    let provider = build_ws_provider(base_url, "acct_evict");
    let agent = start_agent_for_provider(provider.clone(), false);
    let session = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session");
    let sid = session.id.try_to_utf8().unwrap();

    let out = session
        .run(Input::Text("open ws".into()), TurnOptions::default())
        .await;
    assert!(out.error.is_none(), "turn error: {:?}", out.error);
    assert!(
        provider.testing_has_session_transport_state(&sid),
        "idle WS session and sticky turn state should be present after completed turn"
    );

    session.dispose().await;

    assert!(
        !provider.testing_has_session_transport_state(&sid),
        "session close must evict idle WS socket and per-session transport state"
    );
    tokio::time::timeout(Duration::from_secs(2), ws_closed.notified())
        .await
        .expect("server must observe the idle WS connection closing on session dispose");
    server.abort();
}

/// Prewarm on a WebSocket-enabled Responses provider warms the `http1_client`
/// pool reused by the WebSocket upgrade handshake (one TCP connection total),
/// and a real turn arriving while a speculative prewarm probe is stalled never
/// blocks waiting for the speculative probe.
#[tokio::test]
async fn responses_ws_prewarm_aligns_http1_pool_and_skips_slow_speculative_probe() {
    // Part 1: Pool alignment — prewarm GET / and subsequent WS Upgrade share one TCP socket.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}/backend-api/codex");

    let accepted_connections = Arc::new(AtomicUsize::new(0));
    let conn_counter = accepted_connections.clone();

    let align_server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            conn_counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                loop {
                    let Some((req_line, headers, _body)) = read_http_request(&mut stream).await
                    else {
                        break;
                    };
                    let is_ws = headers
                        .get("upgrade")
                        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                    if is_ws {
                        let mut ws = upgrade_ws(stream, &headers, "").await;
                        if let Some(Ok(WsMessage::Text(_))) = ws.next().await {
                            send_ws_text_response(&mut ws, "resp_pooled_ws", "pooled ws ok").await;
                        }
                        break;
                    } else if req_line.starts_with("GET / ") {
                        let resp = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
                        if stream.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    } else {
                        break;
                    }
                }
            });
        }
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let cfg_dir = tempfile::tempdir().expect("cfgdir");
    let provider = build_ws_provider(base_url, "acct_prewarm_align");
    let outcomes = provider.prewarm_transport().await;
    assert_eq!(outcomes.len(), 1);
    assert!(
        outcomes[0].warm,
        "prewarm probe should succeed: {outcomes:?}"
    );
    assert_eq!(accepted_connections.load(Ordering::SeqCst), 1);

    let agent = start_agent_for_provider(provider, false);
    let session = agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(cfg_dir.path().to_string_lossy().as_ref())),
            ..Default::default()
        })
        .await
        .expect("start session");

    let out = session
        .run(
            Input::Text("reuse warm socket".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(
        out.error.is_none(),
        "pooled WS turn failed: {:?}",
        out.error
    );
    assert!(out
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("pooled ws ok"));
    assert_eq!(
        accepted_connections.load(Ordering::SeqCst),
        1,
        "WS upgrade must reuse the warm http1_client connection created by prewarm_transport"
    );
    session.dispose().await;
    align_server.abort();

    // Part 2: First turn arriving while speculative GET / prewarm is slow must not block.
    let slow_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let slow_addr = slow_listener.local_addr().expect("addr");
    let slow_base_url = format!("http://{slow_addr}/backend-api/codex");

    let slow_server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = slow_listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let Some((req_line, headers, _body)) = read_http_request(&mut stream).await else {
                    return;
                };
                let is_ws = headers
                    .get("upgrade")
                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                if is_ws {
                    let mut ws = upgrade_ws(stream, &headers, "").await;
                    if let Some(Ok(WsMessage::Text(_))) = ws.next().await {
                        send_ws_text_response(&mut ws, "resp_fast_turn", "fast turn reply").await;
                    }
                } else if req_line.starts_with("GET / ") {
                    // Simulate a stalled speculative prewarm probe.
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            });
        }
    });

    let dir2 = tempfile::tempdir().expect("tempdir");
    let cfg_dir2 = tempfile::tempdir().expect("cfgdir");
    let slow_provider = build_ws_provider(slow_base_url, "acct_prewarm_skip");
    let slow_agent = start_agent_for_provider(slow_provider, true);
    let slow_session = slow_agent
        .try_start_session_async(StartSessionOptions {
            cwd: Some(RuntimePath::from(dir2.path().to_string_lossy().as_ref())),
            user_config_dir: Some(RuntimePath::from(
                cfg_dir2.path().to_string_lossy().as_ref(),
            )),
            ..Default::default()
        })
        .await
        .expect("start slow-prewarm session");

    let started = Instant::now();
    let fast_out = slow_session
        .run(
            Input::Text("arrive immediately".into()),
            TurnOptions::default(),
        )
        .await;
    let elapsed = started.elapsed();
    assert!(
        fast_out.error.is_none(),
        "fast turn error: {:?}",
        fast_out.error
    );
    assert!(fast_out
        .final_text
        .try_to_utf8()
        .unwrap()
        .contains("fast turn reply"));
    assert!(
        elapsed < Duration::from_secs(2),
        "first real turn must not block on a slow speculative prewarm probe (took {elapsed:?})"
    );
    slow_session.dispose().await;
    slow_server.abort();
}
