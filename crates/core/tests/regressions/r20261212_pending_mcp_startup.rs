//! A slow optional server must not hold the model request behind unrelated startup.
use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::mcp::types::{McpServerConfig, McpServerOptions};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::schemas::message::Usage;
use klaus_agent_core::types::provider::{ModelStopReason, ModelStreamEvent};
use serde_json::json;
use std::time::Duration;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn slow_optional_namespace_does_not_delay_unrelated_model_request() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut bytes = [0; 4096];
                let _ = socket.read(&mut bytes).await;
                let _socket = socket;
                std::future::pending::<()>().await;
            });
        }
    });
    let directory = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process);
    options.config =
        Some(json!({"prewarm":false,"agentMemory":false,"autoMemory":false,"memoryRecall":false}));
    options.deps.call_model = Some(Box::new(|_, _| {
        Box::pin(futures::stream::iter([
            ModelStreamEvent::MessageStart {
                model: "fixture".into(),
            },
            ModelStreamEvent::TextDelta {
                text: "ready".into(),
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
        mcp_server_configs: Some(vec![McpServerConfig::Http {
            name: "slow".into(),
            url: endpoint,
            headers: None,
            oauth: None,
            options: McpServerOptions {
                startup_timeout_ms: Some(30_000),
                ..Default::default()
            },
        }]),
        ..Default::default()
    });
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        session.run(
            Input::Text("Do unrelated work".into()),
            TurnOptions::default(),
        ),
    )
    .await
    .expect("optional MCP initialization blocked model work");
    assert!(result.error.is_none(), "{:?}", result.error);
    session.shutdown_and_wait().await.unwrap();
    server.abort();
}
