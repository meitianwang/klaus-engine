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
    for source in [
        "subscription",
        "codex",
        "antigravity",
        "gemini",
        "cursor",
        "kiro",
    ] {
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

static ROUTER_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn split_pool_routes_proxied_source_via_proxy_and_keeps_domestic_source_direct() {
    let _lock = ROUTER_TEST_LOCK.lock().await;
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

#[tokio::test]
async fn socks5_pool_authenticates_and_resolves_remote_dns_without_local_leak() {
    let _lock = ROUTER_TEST_LOCK.lock().await;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let prev = current_network_proxy();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socks_port = listener.local_addr().unwrap().port();

    let socks_task = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut greeting = [0u8; 4];
        let n = sock.read(&mut greeting).await.unwrap();
        assert!(n >= 3);
        assert_eq!(greeting[0], 0x05);
        assert!(
            greeting[2..n].contains(&0x02),
            "client must offer RFC1929 auth"
        );
        sock.write_all(&[0x05, 0x02]).await.unwrap();

        let mut auth_hdr = [0u8; 2];
        sock.read_exact(&mut auth_hdr).await.unwrap();
        assert_eq!(auth_hdr[0], 0x01);
        let ulen = auth_hdr[1] as usize;
        let mut user = vec![0u8; ulen];
        sock.read_exact(&mut user).await.unwrap();
        let mut plen_buf = [0u8; 1];
        sock.read_exact(&mut plen_buf).await.unwrap();
        let mut pass = vec![0u8; plen_buf[0] as usize];
        sock.read_exact(&mut pass).await.unwrap();
        assert_eq!(user, b"socks-unit");
        assert_eq!(pass, b"synthetic-socks-pass");
        sock.write_all(&[0x01, 0x00]).await.unwrap();

        let mut req_hdr = [0u8; 5];
        sock.read_exact(&mut req_hdr).await.unwrap();
        assert_eq!(req_hdr[0], 0x05);
        assert_eq!(req_hdr[1], 0x01);
        assert_eq!(req_hdr[3], 0x03, "socks5h must send ATYP=0x03 domain");
        let dlen = req_hdr[4] as usize;
        let mut domain = vec![0u8; dlen];
        sock.read_exact(&mut domain).await.unwrap();
        assert_eq!(domain, b"remote-only.example.invalid");
        let mut port_buf = [0u8; 2];
        sock.read_exact(&mut port_buf).await.unwrap();
        assert_eq!(u16::from_be_bytes(port_buf), 80);

        sock.write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0])
            .await
            .unwrap();
        let mut http_req = vec![0u8; 512];
        let _ = sock.read(&mut http_req).await.unwrap();
        sock.write_all(
            b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 10\r\nConnection: close\r\n\r\nvia-socks5",
        )
        .await
        .unwrap();
    });

    let mut settings = NetworkProxySettings::from_config_json(&json!({
        "mode": "manual",
        "protocol": "socks5",
        "host": "127.0.0.1",
        "port": socks_port,
        "authEnabled": true,
        "username": "socks-unit"
    }));
    settings.password = Some("synthetic-socks-pass".to_string());
    configure_network_proxy(settings);

    let client = http_client_for_source("subscription");
    let body = client
        .get("http://remote-only.example.invalid/v1/messages")
        .send()
        .await
        .expect("reqwest socks feature must establish authenticated socks5h tunnel")
        .text()
        .await
        .unwrap();
    assert_eq!(body, "via-socks5");

    socks_task.await.unwrap();
    configure_network_proxy(prev);
}

#[tokio::test]
async fn loopback_liveness_probe_and_expanded_domestic_domains_protect_existing_setups() {
    let open_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let open_port = open_listener.local_addr().unwrap().port();
    assert!(
        is_loopback_proxy_reachable(&format!("http://127.0.0.1:{open_port}")),
        "listening loopback proxy port must report reachable"
    );

    let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_port = closed_listener.local_addr().unwrap().port();
    drop(closed_listener);
    assert!(
        !is_loopback_proxy_reachable(&format!("http://127.0.0.1:{closed_port}")),
        "closed zombie loopback proxy port must report unreachable"
    );
    assert!(
        is_loopback_proxy_reachable("http://proxy.corp.example.invalid:8080"),
        "non-loopback proxy host must not be probed locally"
    );

    for domestic_url in [
        "https://api.siliconflow.com/v1",
        "https://api.stepfun.com/v1",
        "https://api.baichuan-ai.com/v1",
        "https://api.lingyiwanwu.com/v1",
        "https://cloud.infini-ai.com/maas/v1",
        "https://api.hunyuan.cloud.tencent.com/v1",
    ] {
        assert!(
            !default_use_proxy_for_custom_endpoint(Some(domestic_url)),
            "expected {domestic_url} to default to direct"
        );
    }
}

#[test]
fn strict_local_or_private_endpoint_url_enforces_security_boundary() {
    for allowed in [
        "http://localhost:11434/v1",
        "http://LOCALHOST./v1",
        "http://ollama.localhost:11434/v1",
        "http://localhost.localdomain:8080/v1",
        "http://mac-studio.local:1234/v1",
        "http://127.0.0.1:11434/v1",
        "http://127.0.0.2:8080/v1",
        "http://0.0.0.0:8000/v1",
        "http://[::1]:11434/v1",
        "http://[::]:8000/v1",
        "http://10.0.0.5:8000/v1",
        "http://172.16.0.1:8000/v1",
        "http://172.31.255.254:8000/v1",
        "http://192.168.1.50:1234/v1",
        "http://169.254.1.10:8080/v1",
        "https://[fd00::1]:8443/v1",
        "http://[fe80::1]:8080/v1",
        "http://[::ffff:127.0.0.1]:11434/v1",
        "http://[::ffff:192.168.1.2]:11434/v1",
    ] {
        assert!(
            is_local_or_private_endpoint_url(Some(allowed)),
            "expected {allowed} to be accepted as local/private"
        );
    }

    for rejected in [
        "",
        "localhost:11434/v1",
        "file:///etc/passwd",
        "ftp://127.0.0.1:21/v1",
        "https://api.openai.com/v1",
        "https://fc.example.com/v1",
        "https://fd.example.com/v1",
        "https://localhost.example.com/v1",
        "http://127.0.0.1.nip.io:8080/v1",
        "http://172.32.0.1:8000/v1",
        "http://100.64.0.1:8000/v1",
        "http://8.8.8.8:8000/v1",
        "http://[2001:db8::1]:8000/v1",
        "http://[::ffff:8.8.8.8]:8000/v1",
    ] {
        assert!(
            !is_local_or_private_endpoint_url(Some(rejected)),
            "expected {rejected} to be rejected as non-local"
        );
    }
    assert!(!is_local_or_private_endpoint_url(None));
}

#[tokio::test]
async fn unavailable_proxy_rejects_http_and_preserves_direct_routes() {
    let settings = NetworkProxySettings::from_config_json(&serde_json::json!({"mode": "manual"}));
    assert!(ResolvedRoutingSnapshot::from_settings(settings)
        .fail_closed_block_reason()
        .is_some());
    let mut settings =
        NetworkProxySettings::from_config_json(&serde_json::json!({"mode": "system"}));
    settings.system_proxy_unreachable_url = Some("http://127.0.0.1:1".into());
    let snapshot = ResolvedRoutingSnapshot::from_settings(settings.clone());
    let target = reqwest::Url::parse("http://example.invalid/guard").unwrap();
    let sink = snapshot
        .proxy_for_route_and_url(&TransportRoute::for_source("codex"), &target)
        .unwrap();
    assert_eq!(sink, fail_closed_sink_proxy_url());
    for route in [
        TransportRoute::for_source("qoder"),
        TransportRoute::explicit(false),
    ] {
        assert!(snapshot.proxy_for_route_and_url(&route, &target).is_none());
    }
    let response = reqwest::Client::builder()
        .no_proxy()
        .proxy(reqwest::Proxy::all(sink).unwrap())
        .timeout(std::time::Duration::from_secs(3))
        .build()
        .unwrap()
        .get(target)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["x-klaus-proxy-guard"], "fail-closed");

    settings.tun_active = true;
    assert!(ResolvedRoutingSnapshot::from_settings(settings.clone())
        .fail_closed_block_reason()
        .is_some());
    settings.system_proxy_unreachable_url = None;
    let tun = ResolvedRoutingSnapshot::from_settings(settings.clone());
    assert!(tun.fail_closed_block_reason().is_none());
    settings.tun_active = false;
    let mut disconnected = ResolvedRoutingSnapshot::from_settings(settings.clone());
    disconnected.carry_guard_from(&tun);
    assert!(disconnected.fail_closed_block_reason().is_some());
    settings.system_proxy_url = Some("http://proxy.example.invalid:8080".into());
    let active = ResolvedRoutingSnapshot::from_settings(settings.clone());
    assert!(active.effective_proxy.is_some());
    settings.system_proxy_url = None;
    disconnected = ResolvedRoutingSnapshot::from_settings(settings.clone());
    disconnected.carry_guard_from(&active);
    assert!(disconnected.fail_closed_block_reason().is_some());
    settings.fail_closed_reset = true;
    let mut reset = ResolvedRoutingSnapshot::from_settings(settings.clone());
    reset.carry_guard_from(&disconnected);
    assert!(reset.fail_closed_block_reason().is_none());
    settings.fail_closed_reset = false;
    settings.fail_closed = false;
    let mut opted_out = ResolvedRoutingSnapshot::from_settings(settings.clone());
    opted_out.carry_guard_from(&disconnected);
    assert!(opted_out.fail_closed_block_reason().is_none());
    settings.fail_closed = true;
    settings.mode = NetworkProxyMode::Direct;
    let mut direct = ResolvedRoutingSnapshot::from_settings(settings);
    direct.carry_guard_from(&disconnected);
    assert!(direct.fail_closed_block_reason().is_none());
}

#[test]
fn persisted_guard_blocks_cold_start_but_allows_pac() {
    let mut settings = NetworkProxySettings {
        mode: NetworkProxyMode::System,
        fail_closed: true,
        guard_armed: true,
        ..Default::default()
    };
    let previous = ResolvedRoutingSnapshot::from_settings(NetworkProxySettings::default());
    let mut cold = ResolvedRoutingSnapshot::from_settings(settings.clone());
    cold.carry_guard_from(&previous);
    assert!(cold.fail_closed_block_reason().is_some());
    settings.pac_enabled = true;
    let mut pac = ResolvedRoutingSnapshot::from_settings(settings);
    pac.carry_guard_from(&cold);
    assert!(pac.fail_closed_block_reason().is_none());
}
