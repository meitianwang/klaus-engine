//! Defect: a half-open remote HTTP/SSE MCP endpoint stalled turn startup indefinitely
//! before user message persistence and kept `turn/interrupt` waiting past its RPC ceiling.
//! Root cause: `request_classified` awaited `transport.send_classified` outside its
//! active-time deadline and abort loop while remote `reqwest` clients had no connect
//! timeout, and session MCP initialization blocked turn cancellation.

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::mcp::client::{connect_mcp_server, ConnectMcpOptions};
use klaus_agent_core::mcp::types::{McpConnectionState, McpServerConfig, McpServerOptions};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::schemas::message::{Message, Usage};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::TerminalReason;
use klaus_agent_core::types::provider::{ModelStopReason, ModelStreamEvent};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};

struct SwitchableHttpMcpServer {
    url: String,
    stall: Arc<AtomicBool>,
    post_observed: Arc<Notify>,
    task: JoinHandle<()>,
}

impl SwitchableHttpMcpServer {
    async fn start(initial_stall: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let stall = Arc::new(AtomicBool::new(initial_stall));
        let post_observed = Arc::new(Notify::new());
        let stall_flag = stall.clone();
        let observed = post_observed.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let stall_flag = stall_flag.clone();
                let observed = observed.clone();
                connections.spawn(async move {
                    let mut reader = BufReader::new(socket);
                    let mut request_line = String::new();
                    if reader
                        .read_line(&mut request_line)
                        .await
                        .unwrap_or_default()
                        == 0
                    {
                        return;
                    }
                    let mut content_length = 0usize;
                    loop {
                        let mut header = String::new();
                        if reader.read_line(&mut header).await.unwrap_or_default() == 0
                            || header == "\r\n"
                        {
                            break;
                        }
                        if let Some((name, value)) = header.split_once(':') {
                            if name.eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    let mut body = vec![0u8; content_length];
                    if content_length > 0 && reader.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    observed.notify_waiters();
                    if request_line.starts_with("DELETE ") {
                        let mut socket = reader.into_inner();
                        let _ = socket
                            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
                            .await;
                        return;
                    }
                    if stall_flag.load(Ordering::SeqCst) {
                        // Hold the accepted TCP stream silent to simulate a half-open
                        // proxy or remote endpoint that never returns HTTP headers.
                        let _socket = reader.into_inner();
                        std::future::pending::<()>().await;
                        return;
                    }
                    let payload: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                    let id = payload.get("id").cloned();
                    let method = payload.get("method").and_then(Value::as_str).unwrap_or("");
                    let mut socket = reader.into_inner();
                    if id.is_none() {
                        let _ = socket
                            .write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n")
                            .await;
                        return;
                    }
                    let id = id.unwrap();
                    let result = match method {
                        "initialize" => json!({
                            "protocolVersion": "2025-11-25",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "switchable-http", "version": "1.0.0" }
                        }),
                        "tools/list" => json!({
                            "tools": [{
                                "name": "ping",
                                "description": "Check remote connectivity",
                                "inputSchema": { "type": "object", "properties": {} }
                            }]
                        }),
                        "resources/list" => json!({ "resources": [] }),
                        "resources/templates/list" => json!({ "resourceTemplates": [] }),
                        "prompts/list" => json!({ "prompts": [] }),
                        _ => json!({}),
                    };
                    let reply = serde_json::to_vec(&json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": result,
                    }))
                    .unwrap();
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nmcp-session-id: live-1\r\nContent-Length: {}\r\n\r\n",
                        reply.len()
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(&reply).await;
                });
            }
        });
        Self {
            url,
            stall,
            post_observed,
            task,
        }
    }

    fn config(&self, name: &str, startup_timeout_ms: u64) -> McpServerConfig {
        McpServerConfig::Http {
            name: name.to_string(),
            url: self.url.clone(),
            headers: None,
            oauth: None,
            options: McpServerOptions {
                always_load: Some(true),
                startup_timeout_ms: Some(startup_timeout_ms),
                ..Default::default()
            },
        }
    }
}

impl Drop for SwitchableHttpMcpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn stalled_http_mcp_handshake_times_out_and_aborts_while_post_is_in_flight() {
    let server = SwitchableHttpMcpServer::start(true).await;
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();

    // 1. Without cancellation, an accepted HTTP POST that never sends response
    // headers must honor both `startup_timeout_ms` and `connect_timeout_ms`
    // instead of hanging indefinitely in `send_classified`.
    let opts = ConnectMcpOptions::new(process.clone());
    let timed_out = tokio::time::timeout(
        Duration::from_secs(2),
        connect_mcp_server(&server.config("stalled-timeout", 120), &opts),
    )
    .await
    .expect("connect_mcp_server must enforce startup_timeout_ms on stalled HTTP POST");
    assert_eq!(timed_out.state, McpConnectionState::Failed);
    assert!(
        timed_out
            .error
            .as_ref()
            .and_then(|err| err.try_to_utf8().ok())
            .is_some_and(|msg| msg.contains("timed out")),
        "unexpected timeout error: {:?}",
        timed_out.error
    );

    let mut manager_opts = ConnectMcpOptions::new(process.clone());
    manager_opts.connect_timeout_ms = Some(120);
    let default_config = McpServerConfig::Http {
        name: "stalled-default-timeout".to_string(),
        url: server.url.clone(),
        headers: None,
        oauth: None,
        options: McpServerOptions {
            always_load: Some(true),
            ..Default::default()
        },
    };
    let manager_timed_out = tokio::time::timeout(
        Duration::from_secs(2),
        connect_mcp_server(&default_config, &manager_opts),
    )
    .await
    .expect("connect_mcp_server must enforce connect_timeout_ms on stalled HTTP POST");
    assert_eq!(manager_timed_out.state, McpConnectionState::Failed);

    // 2. With a long startup budget, cancelling the turn signal while the HTTP
    // POST is parked must abort immediately as `Cancelled`.
    let signal = AbortSignal::new();
    let mut abort_opts = ConnectMcpOptions::new(process);
    abort_opts.signal = Some(signal.clone());
    let observed = server.post_observed.notified();
    tokio::pin!(observed);
    observed.as_mut().enable();
    let connect_task = tokio::spawn({
        let config = server.config("stalled-abort", 30_000);
        async move { connect_mcp_server(&config, &abort_opts).await }
    });
    tokio::time::timeout(Duration::from_secs(2), observed)
        .await
        .expect("server must observe the initialize POST");
    signal.cancel();
    let cancelled = tokio::time::timeout(Duration::from_secs(1), connect_task)
        .await
        .expect("abort signal must immediately unblock stalled HTTP POST")
        .unwrap();
    assert_eq!(cancelled.state, McpConnectionState::Cancelled);
}

#[tokio::test]
async fn session_turn_interrupt_settles_promptly_during_stalled_mcp_init_and_next_turn_recovers() {
    let server = SwitchableHttpMcpServer::start(true).await;
    let directory = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process);
    options.config.as_mut().unwrap()["prewarm"] = json!(false);
    options.config.as_mut().unwrap()["agentMemory"] = json!(false);
    options.config.as_mut().unwrap()["autoMemory"] = json!(false);
    options.config.as_mut().unwrap()["memoryRecall"] = json!(false);
    options.deps.call_model = Some(Box::new(|_, _| {
        Box::pin(futures::stream::iter([
            ModelStreamEvent::MessageStart {
                model: "fixture".into(),
            },
            ModelStreamEvent::TextDelta {
                text: "recovered".into(),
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
    }));
    let agent = Agent::new(options);
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(
            directory
                .path()
                .join("sessions")
                .to_string_lossy()
                .into_owned(),
        ),
        archive_dir: None,
    }));
    let session = agent
        .open_session(
            store,
            StartSessionOptions {
                cwd: Some(directory.path().to_string_lossy().into_owned().into()),
                user_config_dir: Some(
                    directory
                        .path()
                        .join("config")
                        .to_string_lossy()
                        .into_owned()
                        .into(),
                ),
                mcp_server_configs: Some(vec![server.config("stalled-remote", 30_000)]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let observed = server.post_observed.notified();
    tokio::pin!(observed);
    observed.as_mut().enable();
    let first_turn = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .run(Input::Text("first message".into()), TurnOptions::default())
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(2), observed)
        .await
        .expect("turn preflight must start dialing the configured HTTP MCP server");

    session.interrupt();
    let interrupted = tokio::time::timeout(Duration::from_secs(2), first_turn)
        .await
        .expect("interrupting a turn stalled in MCP initialization must settle promptly")
        .unwrap();
    assert!(interrupted.error.is_none(), "{:?}", interrupted.error);
    assert_eq!(interrupted.stop_reason, TerminalReason::Aborted);
    assert!(
        session
            .history()
            .iter()
            .any(|msg| matches!(msg, Message::User(_))),
        "the interrupted turn must still persist its admitted user message"
    );

    // Once the remote endpoint recovers, the next turn must re-dial the server
    // whose initial handshake was cancelled rather than stranding it in Cancelled.
    server.stall.store(false, Ordering::SeqCst);
    let second = tokio::time::timeout(
        Duration::from_secs(5),
        session.run(Input::Text("second message".into()), TurnOptions::default()),
    )
    .await
    .expect("second turn must complete")
    .error;
    assert!(second.is_none(), "{second:?}");

    let snapshot = session.mcp_runtime_snapshot().await;
    let entry = snapshot
        .servers
        .iter()
        .find(|entry| entry.name == "stalled-remote")
        .expect("managed remote MCP server");
    assert_eq!(entry.state, McpConnectionState::Ready);
    assert!(
        entry.tools.iter().any(|tool| {
            tool.name
                .try_to_utf8()
                .is_ok_and(|name| name == "ping" || name.ends_with("__ping"))
        }),
        "unexpected tools: {:?}",
        entry.tools
    );

    tokio::time::timeout(Duration::from_secs(3), session.shutdown_and_wait())
        .await
        .expect("session shutdown completes within deadline")
        .unwrap();
}

#[tokio::test]
async fn turn_interrupt_does_not_wait_behind_an_earlier_unaborted_mcp_snapshot_dial() {
    let server = SwitchableHttpMcpServer::start(true).await;
    let directory = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process);
    options.config.as_mut().unwrap()["prewarm"] = json!(false);
    options.config.as_mut().unwrap()["agentMemory"] = json!(false);
    options.config.as_mut().unwrap()["autoMemory"] = json!(false);
    options.config.as_mut().unwrap()["memoryRecall"] = json!(false);
    let agent = Agent::new(options);
    let session = agent.start_session(StartSessionOptions {
        cwd: Some(directory.path().to_string_lossy().into_owned().into()),
        user_config_dir: Some(
            directory
                .path()
                .join("config")
                .to_string_lossy()
                .into_owned()
                .into(),
        ),
        mcp_server_configs: Some(vec![server.config("background-stalled", 10_000)]),
        ..Default::default()
    });

    // Trigger lazy MCP initialization outside any turn (`turn_abort == None`).
    let observed = server.post_observed.notified();
    tokio::pin!(observed);
    observed.as_mut().enable();
    let _snapshot_probe = tokio::spawn({
        let session = session.clone();
        async move { session.mcp_runtime_snapshot().await }
    });
    tokio::time::timeout(Duration::from_secs(2), observed)
        .await
        .expect("background snapshot must start dialing");

    let turn = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .run(
                    Input::Text("stop immediately".into()),
                    TurnOptions::default(),
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    session.interrupt();

    let result = tokio::time::timeout(Duration::from_secs(1), turn)
        .await
        .expect("turn interrupt must not block behind a 10s non-turn MCP snapshot dial")
        .unwrap();
    assert_eq!(result.stop_reason, TerminalReason::Aborted);

    tokio::time::timeout(Duration::from_secs(3), session.shutdown_and_wait())
        .await
        .expect("session shutdown must cancel the in-flight background MCP dial")
        .unwrap();
}
