//! Defect: QwenWork OpenAPI requests sent Rust `consts::OS` and `consts::ARCH`
//! identifiers (`windows`, `x86_64`, `aarch64`) instead of the QwenWork desktop
//! platform and architecture identifiers (`win32`, `darwin`, `x64`, `arm64`, `ia32`).
//! Root cause: `qwenwork::auth::with_client_headers` translated only `macos` ->
//! `darwin` and left `windows` and architecture names untranslated.
//! Work item: 20261128 QwenWork Windows platform and architecture client headers.

use super::*;
use crate::app_server::qwenwork;
use crate::app_server::qwenwork::auth::{client_arch_for, client_platform_for, TEST_OPENAPI_BASE};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn qwenwork_usage_facade_sends_normalized_platform_and_arch_headers() {
    let _guard = qwenwork::test_env_lock().lock().await;
    let captured: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let state = captured.clone();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let body = json!({
            "data": {
                "user": { "id": "fixture-user", "is_biz": false },
                "quota": {
                    "user_type": "personal",
                    "user_quota": { "total": 100.0, "used": 10.0, "remaining": 90.0, "unit": "credits" }
                }
            }
        })
        .to_string();
        while let Ok((stream, _)) = listener.accept().await {
            let store = state.clone();
            let reply_body = body.clone();
            tokio::spawn(async move {
                let (read_half, mut write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                let mut platform = String::new();
                let mut arch = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    let trimmed = line.trim_end_matches(['\r', '\n']);
                    if trimmed.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = trimmed.split_once(':') {
                        let lower = name.trim().to_ascii_lowercase();
                        if lower == "x-qwenwork-platform" {
                            platform = value.trim().to_string();
                        } else if lower == "x-qwenwork-arch" {
                            arch = value.trim().to_string();
                        }
                    }
                }
                store.lock().unwrap().push((platform, arch));
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    reply_body.len(),
                    reply_body
                );
                let _ = write_half.write_all(response.as_bytes()).await;
            });
        }
    });

    struct BaseGuard;
    impl Drop for BaseGuard {
        fn drop(&mut self) {
            *TEST_OPENAPI_BASE.write().unwrap() = None;
        }
    }
    *TEST_OPENAPI_BASE.write().unwrap() = Some(format!("http://{addr}"));
    let _base_guard = BaseGuard;

    let root = tempfile::tempdir().unwrap();
    qwenwork::set_config_root(root.path());
    let config = root.path().join("config.toml");
    std::fs::write(&config, "").unwrap();
    let mut client = TestClient::start_full(
        make_create_session(&[]),
        None,
        Some(root.path().join("rules.json")),
        Some(config),
    );
    client.initialize().await;
    client
        .send(json!({
            "id": 911,
            "method": "qwenwork/adoptCredential",
            "params": {
                "machineId": "01234567-89ab-cdef-0123-456789abcdef",
                "userInfo": {
                    "uid": "fixture-user",
                    "name": "Fixture User",
                    "security_oauth_token": "fixture-token",
                    "expire_time": chrono::Utc::now().timestamp() + 7200
                }
            }
        }))
        .await;
    assert_eq!(client.response_for(911).await.0["result"]["ok"], true);

    client
        .send(json!({"id": 912, "method": "qwenwork/usage", "params": {}}))
        .await;
    let usage = client.response_for(912).await.0;
    assert_eq!(usage["result"]["signedIn"], true, "{usage}");
    assert_eq!(usage["result"]["quota"]["userQuota"]["remaining"], 90.0);

    let observed = captured.lock().unwrap().clone();
    assert!(!observed.is_empty(), "expected OpenAPI request");
    let expected_platform = client_platform_for(std::env::consts::OS);
    let expected_arch = client_arch_for(std::env::consts::ARCH);
    for (platform, arch) in &observed {
        assert_eq!(platform, expected_platform);
        assert_eq!(arch, expected_arch);
        assert_ne!(platform, "macos");
        assert_ne!(platform, "windows");
        assert_ne!(arch, "x86_64");
        assert_ne!(arch, "aarch64");
    }

    assert_eq!(client_platform_for("macos"), "darwin");
    assert_eq!(client_platform_for("windows"), "win32");
    assert_eq!(client_platform_for("linux"), "linux");
    assert_eq!(client_arch_for("x86_64"), "x64");
    assert_eq!(client_arch_for("aarch64"), "arm64");
    assert_eq!(client_arch_for("x86"), "ia32");

    let _ = qwenwork::auth::logout();
    server.abort();
}
