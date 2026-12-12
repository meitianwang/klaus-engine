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
