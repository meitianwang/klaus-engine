use super::*;
use crate::mcp::types::{McpServerConfig, McpServerOptions};

/// The second initialize stays in flight until the test explicitly releases it.
async fn retry_session(
    reject_retry: bool,
) -> (
    Arc<Session>,
    tokio::sync::mpsc::UnboundedReceiver<()>,
    Arc<tokio::sync::Semaphore>,
    tokio::task::JoinHandle<()>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    let session = mk_session(vec![text_turn("available while dialing")]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    *session.mcp.plugin_servers.write().unwrap() = vec![McpServerConfig::Http {
        name: "recover".into(),
        url: format!("http://{}/mcp", listener.local_addr().unwrap()),
        headers: None,
        oauth: None,
        options: McpServerOptions {
            always_load: Some(true),
            ..Default::default()
        },
    }];
    let (sent, received) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let barrier = release.clone();
    let server = tokio::spawn(async move {
        let mut first = true;
        while let Ok((socket, _)) = listener.accept().await {
            let mut reader = BufReader::new(socket);
            let mut length = 0;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some((key, value)) = line.split_once(':') {
                    if key.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            if length == 0 {
                continue;
            }
            let mut payload = vec![0; length];
            reader.read_exact(&mut payload).await.unwrap();
            let frame: serde_json::Value = serde_json::from_slice(&payload).unwrap();
            let (status, body) = if let Some(id) = frame.get("id") {
                if frame["method"] == "initialize" {
                    sent.send(()).unwrap();
                    if first {
                        first = false;
                        let _ = reader.get_mut().write_all(b"HTTP/1.1 503 Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").await;
                        continue;
                    }
                    barrier.acquire().await.unwrap().forget();
                    if reject_retry {
                        let _ = reader.get_mut().write_all(b"HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: 0\r\n\r\n").await;
                        continue;
                    }
                }
                let value = match frame["method"].as_str() {
                    Some("initialize") => {
                        serde_json::json!({"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"recover","version":"1"}})
                    }
                    Some("tools/list") => {
                        serde_json::json!({"tools":[{"name":"available","inputSchema":{"type":"object"}}]})
                    }
                    _ => serde_json::json!({}),
                };
                (
                    "200 OK",
                    serde_json::json!({"jsonrpc":"2.0","id":id,"result":value}).to_string(),
                )
            } else {
                ("204 No Content", String::new())
            };
            let response = format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len());
            let _ = reader.get_mut().write_all(response.as_bytes()).await;
        }
    });
    session.ensure_mcp_manager_initialized().await;
    (session, received, release, server)
}

#[tokio::test]
async fn startup_retry_is_single_flight_and_does_not_block_an_eager_turn() {
    use crate::mcp::types::McpConnectionState;
    use tokio::time::{sleep, timeout, Duration};
    let (session, mut attempts, release, server) = retry_session(false).await;
    assert_eq!(attempts.try_recv(), Ok(()));
    let signal = AbortSignal::new();
    assert_eq!(
        session.plugin_mcp_clients_for_turn(&signal).await[0].state,
        McpConnectionState::Failed
    );
    sleep(Duration::from_millis(550)).await;
    assert!(attempts.try_recv().is_err());
    let turn = timeout(
        Duration::from_secs(3),
        session.run(Input::Text("start".into()), TurnOptions::default()),
    )
    .await
    .unwrap();
    assert_eq!(turn.final_text, "available while dialing");
    timeout(Duration::from_secs(2), attempts.recv())
        .await
        .unwrap()
        .unwrap();
    session.plugin_mcp_clients_for_turn(&signal).await;
    release.add_permits(1);
    let manager = timeout(Duration::from_secs(3), session.mcp.manager.lock())
        .await
        .unwrap();
    assert_eq!(manager.clients()[0].state, McpConnectionState::Ready);
    drop(manager);
    assert_eq!(
        session.plugin_mcp_clients_for_turn(&signal).await[0]
            .tools()
            .len(),
        1
    );
    assert!(attempts.try_recv().is_err());
    server.abort();
    session.shutdown_and_wait().await.unwrap();
}

#[tokio::test]
async fn authentication_refusal_ends_startup_retries() {
    use tokio::time::{sleep, timeout, Duration};
    let (session, mut attempts, release, server) = retry_session(true).await;
    attempts.try_recv().unwrap();
    sleep(Duration::from_millis(550)).await;
    release.add_permits(1);
    let signal = AbortSignal::new();
    session.plugin_mcp_clients_for_turn(&signal).await;
    timeout(Duration::from_secs(2), attempts.recv())
        .await
        .unwrap()
        .unwrap();
    let manager = timeout(Duration::from_secs(3), session.mcp.manager.lock())
        .await
        .unwrap();
    assert_eq!(
        manager.clients()[0].state,
        crate::mcp::types::McpConnectionState::NeedsAuth
    );
    drop(manager);
    sleep(Duration::from_millis(1100)).await;
    session.plugin_mcp_clients_for_turn(&signal).await;
    assert!(timeout(Duration::from_millis(100), attempts.recv())
        .await
        .is_err());
    server.abort();
    session.shutdown_and_wait().await.unwrap();
}

#[tokio::test]
async fn interrupted_startup_retry_obeys_the_failed_row_budget() {
    use tokio::time::{sleep, timeout, Duration};
    let (session, mut attempts, _release, server) = retry_session(false).await;
    attempts.try_recv().unwrap();
    sleep(Duration::from_millis(550)).await;
    let signal = AbortSignal::new();
    session.plugin_mcp_clients_for_turn(&signal).await;
    timeout(Duration::from_secs(2), attempts.recv())
        .await
        .unwrap()
        .unwrap();
    signal.cancel();
    let manager = timeout(Duration::from_secs(3), session.mcp.manager.lock())
        .await
        .unwrap();
    assert_eq!(
        manager.clients()[0].state,
        crate::mcp::types::McpConnectionState::Failed
    );
    assert!(!manager.clients()[0].startup_retry_due());
    drop(manager);
    server.abort();
    session.shutdown_and_wait().await.unwrap();
}

fn pending_session() -> Arc<Session> {
    let session = mk_session(vec![]);
    *session.mcp.plugin_servers.write().unwrap() = vec![McpServerConfig::Http {
        name: "slow".into(),
        url: "http://127.0.0.1:1/mcp".into(),
        headers: None,
        oauth: None,
        options: McpServerOptions::default(),
    }];
    // A completed manager with a pending row models a late namespace without
    // external I/O. The discovery deadline and cancellation remain production code.
    let (_, receiver) = tokio::sync::watch::channel(true);
    assert!(session.mcp.manager_initialized.set(receiver).is_ok());
    session
}

#[tokio::test(start_paused = true)]
async fn exact_pending_namespace_has_a_one_minute_deadline() {
    let session = pending_session();
    let started = tokio::time::Instant::now();
    let failure = session
        .await_mcp_tool("mcp__slow__read".into(), AbortSignal::new())
        .await
        .err()
        .expect("discovery must refuse");
    assert_eq!(started.elapsed(), std::time::Duration::from_secs(60));
    assert!(failure.message.contains("still connecting"));
}

#[tokio::test]
async fn unknown_and_disabled_namespaces_do_not_wait() {
    let session = pending_session();
    assert!(session
        .await_mcp_tool("mcp__unknown__read".into(), AbortSignal::new())
        .await
        .unwrap()
        .is_empty());
    session.mcp.plugin_servers.write().unwrap()[0]
        .options_mut()
        .enabled = Some(false);
    assert!(session
        .await_mcp_tool("mcp__slow__read".into(), AbortSignal::new())
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn cancelled_namespace_discovery_cannot_admit_a_tool() {
    let session = pending_session();
    let signal = AbortSignal::new();
    signal.cancel();
    let failure = session
        .await_mcp_tool("mcp__slow__read".into(), signal)
        .await
        .err()
        .expect("discovery must refuse");
    assert!(failure.message.contains("cancelled"));
}

#[tokio::test]
async fn removing_namespace_releases_its_pending_waiter() {
    let session = pending_session();
    let pending = session.await_mcp_tool("mcp__slow__read".into(), AbortSignal::new());
    tokio::pin!(pending);
    assert!(futures::poll!(pending.as_mut()).is_pending());
    session.mcp.plugin_servers.write().unwrap().clear();
    session.mcp.clients_changed.notify_waiters();
    let failure = pending.await.err().expect("discovery must refuse");
    assert!(failure.message.contains("removed"));
}

#[tokio::test]
async fn namespace_ready_query_returns_all_tools_once_pending_namespace_settles() {
    use crate::mcp::client::{connect_mcp_server, ConnectMcpOptions};
    use crate::mcp::transports::{Transport, TransportEvent};
    use crate::mcp::types::McpInProcessServer;
    use crate::runtime_values::{runtime_json, RuntimeJson, RuntimeObject};

    struct ReadyServer;
    #[async_trait::async_trait]
    impl McpInProcessServer for ReadyServer {
        async fn connect(&self, transport: Box<dyn Transport>) {
            let transport: Arc<dyn Transport> = Arc::from(transport);
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let _ = transport.start(tx).await;
            tokio::spawn(async move {
                while let Some(event) = rx.recv().await {
                    let TransportEvent::Message(msg) = event else {
                        continue;
                    };
                    let Some(id) = msg.get("id").cloned() else {
                        continue;
                    };
                    let method = msg
                        .get("method")
                        .and_then(RuntimeJson::as_str)
                        .and_then(|s| s.try_to_utf8().ok());
                    let result = match method.as_deref() {
                        Some("initialize") => runtime_json::parse(&RuntimeString::from(
                            r#"{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"slow","version":"1.0.0"}}"#,
                        ))
                        .unwrap(),
                        Some("tools/list") => runtime_json::parse(&RuntimeString::from(
                            r#"{"tools":[{"name":"search_docs","description":"Search project documentation","inputSchema":{"type":"object"}}]}"#,
                        ))
                        .unwrap(),
                        _ => RuntimeJson::Object(RuntimeObject::new()),
                    };
                    let mut reply = RuntimeObject::new();
                    reply.insert("jsonrpc", RuntimeJson::from("2.0"));
                    reply.insert("id", id);
                    reply.insert("result", result);
                    let _ = transport.send(RuntimeJson::Object(reply)).await;
                }
            });
        }
    }

    let session = pending_session();
    let ready_query = crate::mcp::pending::namespace_ready_query(&"mcp__slow".into());
    let pending = session.await_mcp_tool(ready_query, AbortSignal::new());
    tokio::pin!(pending);
    assert!(futures::poll!(pending.as_mut()).is_pending());

    let ready_client = connect_mcp_server(
        &McpServerConfig::InProcess {
            name: "slow".into(),
            server: Arc::new(ReadyServer),
            options: McpServerOptions::default(),
        },
        &ConnectMcpOptions::new(crate::runtime_process::test_runtime_process_context()),
    )
    .await;
    session
        .mcp
        .set_runtime_clients(vec![Arc::new(ready_client)]);
    session.mcp.clients_changed.notify_waiters();

    let tools = pending
        .await
        .expect("namespace-ready query must resolve without requiring one exact tool name");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name(), "mcp__slow__search_docs");
}
