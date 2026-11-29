//! Defect: QwenWork personal account-context quota payloads carrying only
//! `remaining` (with `total: null` and `used: null`) were normalized with
//! `total: 0.0` and `used: 0.0`, which caused clients to render `0 / 0 credits ·
//! 100% remaining` with a full progress bar instead of the real credit balance.
//! Root cause: `qwenwork::auth::normalized_credit` defaulted missing or null
//! `total` and `used` fields to `0.0` via `.unwrap_or_default()`.
//! Work item: 20261129 QwenWork personal remaining-only quota normalization.

use super::*;
use crate::app_server::qwenwork;
use crate::app_server::qwenwork::auth::TEST_OPENAPI_BASE;

#[tokio::test]
async fn qwenwork_usage_facade_preserves_remaining_only_personal_quota_without_zero_totals() {
    let _guard = qwenwork::test_env_lock().lock().await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let body = json!({
            "data": {
                "user": { "id": "fixture-user", "is_biz": false },
                "plan": { "type": "personal_standard" },
                "quota": {
                    "total": null,
                    "used": null,
                    "remaining": 2065.9378,
                    "exceeded": false
                }
            }
        })
        .to_string();
        while let Ok((stream, _)) = listener.accept().await {
            let reply_body = body.clone();
            tokio::spawn(async move {
                let (read_half, mut write_half) = stream.into_split();
                let mut reader = BufReader::new(read_half);
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                        break;
                    }
                    if line.trim_end_matches(['\r', '\n']).is_empty() {
                        break;
                    }
                }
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
            "id": 921,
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
    assert_eq!(client.response_for(921).await.0["result"]["ok"], true);

    client
        .send(json!({"id": 922, "method": "qwenwork/usage", "params": {}}))
        .await;
    let usage = client.response_for(922).await.0;
    assert_eq!(usage["result"]["signedIn"], true, "{usage}");
    assert_eq!(usage["result"]["quota"]["userType"], json!("personal"));
    let user_quota = &usage["result"]["quota"]["userQuota"];
    assert_eq!(user_quota["remaining"], json!(2065.9378));
    assert_eq!(user_quota["unit"], json!("credits"));
    assert!(
        user_quota.get("total").is_none(),
        "missing total must not default to zero: {user_quota}"
    );
    assert!(
        user_quota.get("used").is_none(),
        "missing used must not default to zero: {user_quota}"
    );

    let _ = qwenwork::auth::logout();
    server.abort();
}
