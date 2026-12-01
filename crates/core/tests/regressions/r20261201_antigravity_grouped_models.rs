//! Defect: Antigravity catalog sanitization dropped top-level `groupedModels`
//! and `tieredModelIds` declarations, forcing downstream clients onto static
//! model-family tables while internal tiered routing variants shared display
//! names with curated family members.
//! Root cause: `antigravity::catalog::public_payload` stripped `groupedModels`
//! and `tieredModelIds`, and `antigravity/models` omitted `groupedModels` and
//! per-entry `modelGroup` / `inTieredModels` markers.
//! Work item: 20261201 Antigravity groupedModels preservation and tiered-route
//! isolation. Mounted by the app-server aggregate to exercise the public facade.

use super::{make_create_session, TestClient};
use crate::app_server::antigravity;
use klaus_agent_core::runtime_process::{
    remove_process_environment_var, set_process_environment_var,
};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct Environment(Vec<(&'static str, Option<OsString>)>);

impl Environment {
    fn set(endpoint: &str) -> Self {
        let oauth = format!("{endpoint}/token");
        let settings = [
            ("KLAUS_ANTIGRAVITY_API_URL", endpoint),
            ("KLAUS_ANTIGRAVITY_OAUTH_URL", oauth.as_str()),
            ("KLAUS_ANTIGRAVITY_ALLOW_DIRECT", "1"),
            ("KLAUS_ANTIGRAVITY_HUB_IDENTITY", "9.9.9:123456"),
        ];
        Self(
            settings
                .into_iter()
                .map(|(key, value)| {
                    let previous = std::env::var_os(key);
                    set_process_environment_var(key, value);
                    (key, previous)
                })
                .collect(),
        )
    }
}

impl Drop for Environment {
    fn drop(&mut self) {
        for (key, previous) in self.0.drain(..) {
            if let Some(previous) = previous {
                set_process_environment_var(key, previous);
            } else {
                remove_process_environment_var(key);
            }
        }
    }
}

fn sample_service_catalog() -> Value {
    json!({
        "defaultAgentModelId": "gemini-4-hydrogen-medium",
        "agentModelSorts": [{
            "displayName": "Recommended",
            "groups": [{
                "modelIds": [
                    "gemini-4-hydrogen-high",
                    "gemini-4-hydrogen-xhigh",
                    "gemini-4-hydrogen-medium",
                    "gemini-4-hydrogen-low",
                    "gemini-5-boron-high",
                    "gemini-5-boron-xhigh",
                    "gemini-5-boron-low"
                ]
            }]
        }],
        "groupedModels": {
            "gemini-4-hydrogen": {
                "displayName": "Gemini 4 Hydrogen",
                "defaultThinkingSuffix": "medium",
                "privateServerHint": "strip-me",
                "supportedThinkingLevels": [
                    { "thinkingSuffix": "low", "thinkingDisplayName": "Low" },
                    { "thinkingSuffix": "medium", "thinkingDisplayName": "Medium" },
                    { "thinkingSuffix": "high", "thinkingDisplayName": "High" },
                    { "thinkingSuffix": "xhigh", "thinkingDisplayName": "Extra High" }
                ]
            },
            "gemini-5-boron": {
                "displayName": "Gemini 5 Boron",
                "defaultThinkingSuffix": "high",
                "supportedThinkingLevels": [
                    { "thinkingSuffix": "low", "thinkingDisplayName": "Low" },
                    { "thinkingSuffix": "high", "thinkingDisplayName": "High" },
                    { "thinkingSuffix": "xhigh", "thinkingDisplayName": "Extra High" }
                ]
            }
        },
        "tieredModelIds": {
            "flash": ["gemini-4-hydrogen-tiered-high"],
            "pro": ["gemini-4-hydrogen-tiered-xhigh"],
            "privateRoute": ["strip-me"]
        },
        "models": {
            "gemini-4-hydrogen-low": {
                "displayName": "Gemini 4 Hydrogen (Low)",
                "recommended": true,
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 1,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-4-hydrogen-medium": {
                "displayName": "Gemini 4 Hydrogen (Medium)",
                "recommended": true,
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 2,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-4-hydrogen-high": {
                "displayName": "Gemini 4 Hydrogen (High)",
                "recommended": true,
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 3,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-4-hydrogen-xhigh": {
                "displayName": "Gemini 4 Hydrogen (XHigh)",
                "recommended": true,
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 100,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-4-hydrogen-tiered-high": {
                "displayName": "Gemini 4 Hydrogen (High)",
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 3,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-4-hydrogen-tiered-xhigh": {
                "displayName": "Gemini 4 Hydrogen (XHigh)",
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 100,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-5-boron-low": {
                "displayName": "Gemini 5 Boron (Low)",
                "recommended": true,
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 1,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-5-boron-high": {
                "displayName": "Gemini 5 Boron (High)",
                "recommended": true,
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 3,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            },
            "gemini-5-boron-xhigh": {
                "displayName": "Gemini 5 Boron (Extra High)",
                "recommended": true,
                "maxTokens": 1_048_576,
                "maxOutputTokens": 262_144,
                "supportsThinking": true,
                "thinkingLevel": 100,
                "modelProvider": "MODEL_PROVIDER_GOOGLE"
            }
        }
    })
}

async fn run_grouped_models_facade_contract() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let arrived = Arc::new(tokio::sync::Notify::new());
    let server_arrived = Arc::clone(&arrived);
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let server_release = Arc::clone(&release);
    let catalog_payload = sample_service_catalog();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let server_arrived = Arc::clone(&server_arrived);
            let server_release = Arc::clone(&server_release);
            let catalog_payload = catalog_payload.clone();
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let mut received = Vec::new();
                let target = loop {
                    let count = socket.read(&mut buffer).await.unwrap_or(0);
                    if count == 0 {
                        return;
                    }
                    received.extend_from_slice(&buffer[..count]);
                    if let Some(end) = received.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                        break String::from_utf8_lossy(&received[..end])
                            .lines()
                            .next()
                            .and_then(|line| line.split_whitespace().nth(1))
                            .unwrap_or_default()
                            .to_string();
                    }
                };
                if target.ends_with(":fetchAvailableModels") {
                    server_arrived.notify_one();
                    let _ = server_release.acquire().await;
                }
                let body = if target.ends_with(":fetchAvailableModels") {
                    catalog_payload.to_string()
                } else {
                    "{}".to_string()
                };
                let _ = socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let _env = Environment::set(&origin);
    let root = tempfile::tempdir().unwrap();
    antigravity::set_config_root(root.path());
    antigravity::auth::adopt(antigravity::auth::Credential {
        access_token: "fixture-access".into(),
        refresh_token: None,
        expires_at: None,
        account: Some("grouped-models@example.invalid".into()),
        auth_method: "consumer".into(),
        project: Some("fixture-project".into()),
        client_id: None,
        client_secret: None,
    })
    .await
    .unwrap();

    let mut client = TestClient::start_full(
        make_create_session(&["OK"]),
        None,
        Some(root.path().join("rules.json")),
        Some(root.path().join("config.toml")),
    );
    client.initialize().await;

    // 1. Cold baseline read immediately exposes bundled groupedModels while refresh is held.
    let before = antigravity::refresh_completions();
    client
        .send(json!({"id": 301, "method": "antigravity/models", "params": {"read": "cached"}}))
        .await;
    let baseline_reply = client.response_for(301).await.0;
    assert_eq!(baseline_reply["result"]["catalogBaseline"], json!(true));
    assert_eq!(
        baseline_reply["result"]["groupedModels"]["gemini-4-hydrogen"]["defaultThinkingSuffix"],
        json!("medium"),
        "{baseline_reply}"
    );

    // 2. Release live refresh; verify disk snapshot sanitization and live RPC reply.
    tokio::time::timeout(Duration::from_secs(5), arrived.notified())
        .await
        .expect("background fetchAvailableModels request arrived");
    release.add_permits(4);
    let deadline = Instant::now() + Duration::from_secs(5);
    while antigravity::refresh_completions() <= before {
        assert!(Instant::now() < deadline, "live catalog refresh timed out");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let persisted: Value = serde_json::from_slice(
        &std::fs::read(root.path().join("antigravity-models.json")).unwrap(),
    )
    .unwrap();
    assert!(
        persisted["payload"]["groupedModels"]["gemini-4-hydrogen"]
            .get("privateServerHint")
            .is_none(),
        "private server fields must not persist: {persisted}"
    );
    assert!(
        persisted["payload"]["tieredModelIds"]
            .get("privateRoute")
            .is_none(),
        "unknown tiered route fields must not persist: {persisted}"
    );
    assert_eq!(
        persisted["payload"]["tieredModelIds"]["flash"],
        json!(["gemini-4-hydrogen-tiered-high"])
    );

    client
        .send(json!({"id": 302, "method": "antigravity/models", "params": {"read": "cached"}}))
        .await;
    let live_reply = client.response_for(302).await.0;
    assert_eq!(live_reply["result"]["catalogBaseline"], json!(false));
    assert_eq!(
        live_reply["result"]["groupedModels"]["gemini-5-boron"],
        json!({
            "displayName": "Gemini 5 Boron",
            "defaultThinkingSuffix": "high",
            "supportedThinkingLevels": [
                { "thinkingSuffix": "low", "thinkingDisplayName": "Low" },
                { "thinkingSuffix": "high", "thinkingDisplayName": "High" },
                { "thinkingSuffix": "xhigh", "thinkingDisplayName": "Extra High" }
            ]
        }),
        "{live_reply}"
    );
    let models = live_reply["result"]["models"].as_array().unwrap();
    let hydrogen_xhigh = models
        .iter()
        .find(|row| row["key"] == "gemini-4-hydrogen-xhigh")
        .unwrap();
    assert_eq!(
        hydrogen_xhigh["modelGroup"]["familyId"],
        json!("gemini-4-hydrogen")
    );
    assert_eq!(
        hydrogen_xhigh["modelGroup"]["thinkingSuffix"],
        json!("xhigh")
    );
    assert_eq!(
        hydrogen_xhigh["modelGroup"]["thinkingDisplayName"],
        json!("Extra High")
    );
    for tiered_id in [
        "gemini-4-hydrogen-tiered-high",
        "gemini-4-hydrogen-tiered-xhigh",
    ] {
        let row = models.iter().find(|row| row["key"] == tiered_id).unwrap();
        assert_eq!(row["inTieredModels"], json!(true), "{row}");
        assert!(
            row.get("modelGroup").is_none(),
            "tiered route {tiered_id} must not carry modelGroup: {row}"
        );
    }

    client.close().await;
    antigravity::auth::logout().await.unwrap();
    server.abort();
}

#[test]
fn antigravity_models_surfaces_grouped_families_and_isolates_tiered_routes() {
    std::thread::Builder::new()
        .name("antigravity-grouped-models".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(Box::pin(run_grouped_models_facade_contract()));
        })
        .unwrap()
        .join()
        .unwrap();
}
