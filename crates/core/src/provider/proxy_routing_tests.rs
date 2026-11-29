use std::collections::HashSet;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use super::*;

static TEST_LOCK: Mutex<()> = Mutex::const_new(());

#[test]
fn builtin_source_defaults_separate_overseas_dual_site_and_domestic() {
    let empty = HashSet::new();
    for source in ["subscription", "codex", "antigravity", "cursor", "kiro"] {
        assert!(
            default_use_proxy_for_source(source, &empty),
            "expected {source} to default to proxied"
        );
    }
    for source in ["qoder", "qwenwork", "trae", "ark"] {
        assert!(
            !default_use_proxy_for_source(source, &empty),
            "expected {source} to default to direct"
        );
    }
    for source in ["workbuddy", "bailian", "minimax", "zhipu", "kimi"] {
        assert!(
            !default_use_proxy_for_source(source, &empty),
            "expected dual-site {source} without international binding to default to direct"
        );
    }
    let intl = HashSet::from(["bailian".to_string(), "kimi".to_string()]);
    assert!(default_use_proxy_for_source("bailian", &intl));
    assert!(default_use_proxy_for_source("kimi", &intl));
    assert!(!default_use_proxy_for_source("zhipu", &intl));
}

#[test]
fn custom_endpoint_defaults_respect_domestic_and_private_hosts() {
    assert!(default_use_proxy_for_custom_endpoint(None));
    assert!(default_use_proxy_for_custom_endpoint(Some(
        "https://api.openai.com/v1"
    )));
    assert!(default_use_proxy_for_custom_endpoint(Some(
        "https://openrouter.ai/api/v1"
    )));
    assert!(default_use_proxy_for_custom_endpoint(Some(
        "https://api.moonshot.ai/v1"
    )));
    assert!(!default_use_proxy_for_custom_endpoint(Some(
        "https://api.deepseek.com/v1"
    )));
    assert!(!default_use_proxy_for_custom_endpoint(Some(
        "https://api.moonshot.cn/v1"
    )));
    assert!(!default_use_proxy_for_custom_endpoint(Some(
        "https://dashscope.aliyuncs.com/compatible-mode/v1"
    )));
    assert!(!default_use_proxy_for_custom_endpoint(Some(
        "https://ark.cn-beijing.volces.com/api/v3"
    )));
    assert!(!default_use_proxy_for_custom_endpoint(Some(
        "http://127.0.0.1:11434/v1"
    )));
    assert!(!default_use_proxy_for_custom_endpoint(Some(
        "http://10.24.8.12:8080/v1"
    )));
    assert!(!default_use_proxy_for_custom_endpoint(Some(
        "https://llm.corp/v1"
    )));
}

#[test]
fn socks5_url_normalizes_to_remote_dns_socks5h_for_reqwest_and_socks5_for_env() {
    let user = "proxy_user";
    let secret = "proxy_secret";
    let parsed = normalize_reqwest_proxy_url("socks5://127.0.0.1:10808", Some(user), Some(secret))
        .expect("socks5 URL parses");
    assert_eq!(parsed.scheme(), "socks5h");
    assert_eq!(parsed.host_str(), Some("127.0.0.1"));
    assert_eq!(parsed.port(), Some(10808));
    assert_eq!(parsed.username(), user);
    assert_eq!(parsed.password(), Some(secret));
    let env_formatted = format_env_proxy_url(&parsed);
    assert!(env_formatted.starts_with("socks5://"));
    assert!(env_formatted.ends_with("@127.0.0.1:10808"));
}

#[test]
fn bypass_rules_match_loopback_rfc1918_wildcards_and_windows_shorthand() {
    let rules = compile_bypass_rules(&[
        "127.0.0.1,localhost,10.0.0.0/8,172.16.0.0/12,192.168.*,*.internal.example.invalid,<local>",
    ]);
    let check = |raw: &str| {
        let u = reqwest::Url::parse(raw).unwrap();
        url_matches_bypass(&u, &rules)
    };
    assert!(check("http://127.0.0.1:8080/mcp"));
    assert!(check("http://localhost:3000/api"));
    assert!(check("https://10.12.34.56/v1"));
    assert!(check("https://172.20.1.9/v1"));
    assert!(check("https://192.168.31.5/v1"));
    assert!(check("https://gateway.internal.example.invalid/v1"));
    assert!(check("https://internal.example.invalid/v1"));
    assert!(check("http://intranet-box/health"));
    assert!(!check("https://api.openai.com/v1/responses"));
    assert!(!check("https://172.32.0.1/v1"));
}

#[test]
fn parses_macos_scutil_and_windows_registry_proxy_outputs() {
    let scutil = r#"
<dictionary> {
  ExceptionsList : <array> {
    0 : *.local
    1 : 169.254/16
    2 : *.corp.example.invalid
  }
  HTTPEnable : 1
  HTTPPort : 7897
  HTTPProxy : 127.0.0.1
  HTTPSEnable : 1
  HTTPSPort : 7897
  HTTPSProxy : 127.0.0.1
}
"#;
    let (mac_proxy, mac_bypass) = parse_macos_scutil_proxy(scutil);
    assert_eq!(mac_proxy.as_deref(), Some("http://127.0.0.1:7897"));
    assert_eq!(
        mac_bypass,
        vec!["*.local", "169.254/16", "*.corp.example.invalid"]
    );

    let (win_proxy, win_bypass) = parse_windows_registry_proxy(
        "    ProxyEnable    REG_DWORD    0x1\r\n",
        "    ProxyServer    REG_SZ    socks=127.0.0.1:10808\r\n",
        "    ProxyOverride    REG_SZ    localhost;10.*;<local>\r\n",
    );
    assert_eq!(win_proxy.as_deref(), Some("socks5h://127.0.0.1:10808"));
    assert_eq!(win_bypass, vec!["localhost", "10.*", "<local>"]);
}

#[tokio::test]
async fn split_pool_routes_proxied_source_via_proxy_and_keeps_domestic_source_direct() {
    let _guard = TEST_LOCK.lock().await;
    let prev = current_network_proxy();

    // Local HTTP proxy server that answers with "via-proxy" for any proxied HTTP request.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = proxy_listener.local_addr().unwrap().port();
    let proxy_task = tokio::spawn(async move {
        if let Ok((mut socket, _)) = proxy_listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = socket.read(&mut buf).await;
            let body = b"via-proxy";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(resp.as_bytes()).await;
            let _ = socket.write_all(body).await;
        }
    });

    // Local origin server on 127.0.0.1 (loopback always bypasses proxy, proving NoProxy!).
    let local_origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_port = local_origin.local_addr().unwrap().port();
    let origin_task = tokio::spawn(async move {
        if let Ok((mut socket, _)) = local_origin.accept().await {
            let mut buf = [0u8; 1024];
            let _ = socket.read(&mut buf).await;
            let body = b"direct-loopback";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(resp.as_bytes()).await;
            let _ = socket.write_all(body).await;
        }
    });

    let mut settings = NetworkProxySettings::from_config_json(&json!({
        "mode": "manual",
        "protocol": "http",
        "host": "127.0.0.1",
        "port": proxy_port,
        "sourceOverrides": {
            "codex": true,
            "qoder": false
        },
        "terminal": true
    }));
    settings.international_sources.insert("bailian".to_string());
    configure_network_proxy(settings);

    // 1. Overseas source ("codex") hits the local HTTP proxy for external hosts.
    let codex_client = http_client_for_source("codex");
    let text = codex_client
        .get("http://example.invalid/v1/models")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(text, "via-proxy");

    // 2. Even on a proxied source, loopback MCP/relay endpoints bypass the proxy!
    let loop_text = codex_client
        .get(format!("http://127.0.0.1:{local_port}/health"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(loop_text, "direct-loopback");

    // 3. Domestic source ("qoder") resolves `None` for proxy even on external URLs,
    // while dual-site "bailian" with international credential resolves `Some`.
    let ext_url = reqwest::Url::parse("https://dashscope-intl.aliyuncs.com/v1").unwrap();
    assert!(resolve_proxy_for_url(&TransportRoute::for_source("qoder"), &ext_url).is_none());
    assert!(resolve_proxy_for_url(&TransportRoute::for_source("bailian"), &ext_url).is_some());
    assert!(proxy_env_for_source("antigravity").is_some());
    assert!(proxy_env_for_source("qoder").is_none());
    assert!(terminal_proxy_env().is_some());

    let _ = proxy_task.await;
    let _ = origin_task.await;
    configure_network_proxy(prev);
}
