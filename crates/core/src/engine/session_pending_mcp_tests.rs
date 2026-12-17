use super::*;
use crate::mcp::types::{McpServerConfig, McpServerOptions};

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
