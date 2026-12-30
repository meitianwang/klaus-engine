//! Per-source and per-endpoint HTTP/SOCKS5 proxy routing for engine transports.
//!
//! Model sources in a mixed domestic/international workspace have opposite
//! routing needs: international providers commonly require a local HTTP or
//! SOCKS5 proxy, whereas domestic providers and private enterprise gateways
//! degrade or fail when routed through an overseas tunnel. This module keeps a
//! process-wide, hot-reloadable routing table and constructs `reqwest` clients
//! whose proxy behavior is pinned per source or explicit endpoint flag rather
//! than left to ambient process environment variables.

use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex, RwLock};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Built-in proxy exclusions that always stay direct regardless of user rules.
pub const BUILTIN_BYPASS_RULES: &[&str] = &[
    "127.0.0.1",
    "localhost",
    "::1",
    "127.0.0.0/8",
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "169.254.0.0/16",
    "fc00::/7",
    "fe80::/10",
    ".local",
    "localhost.localdomain",
];

/// Overseas built-in sources that default to using the configured proxy.
pub const OVERSEAS_MODEL_SOURCES: &[&str] = &[
    "subscription",
    "codex",
    "antigravity",
    "gemini",
    "cursor",
    "kiro",
];

/// Dual-site sources that default to direct unless bound to an international site.
pub const DUAL_SITE_MODEL_SOURCES: &[&str] = &["workbuddy", "bailian", "minimax", "zhipu", "kimi"];

/// Domestic built-in sources that default to direct connections.
pub const DOMESTIC_MODEL_SOURCES: &[&str] = &["qoder", "qwenwork", "trae", "ark"];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkProxyMode {
    #[default]
    System,
    Manual,
    Direct,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkProxyProtocol {
    #[default]
    Http,
    Socks5,
}

#[derive(Clone, PartialEq, Eq)]
pub struct NetworkProxySettings {
    /// Whether runtime proxy settings were explicitly supplied by host/config.
    /// When false and `mode == System`, ambient `HTTPS_PROXY`/`HTTP_PROXY`/`ALL_PROXY`
    /// environment variables act as the system proxy fallback for CLI sessions.
    pub configured: bool,
    pub mode: NetworkProxyMode,
    pub protocol: NetworkProxyProtocol,
    pub host: String,
    pub port: Option<u16>,
    pub auth_enabled: bool,
    pub username: String,
    pub password: Option<String>,
    pub bypass: Vec<String>,
    pub source_overrides: HashMap<String, bool>,
    pub international_sources: HashSet<String>,
    pub fail_closed: bool,
    pub system_proxy_unreachable_url: Option<String>,
    pub tun_active: bool,
    pub guard_armed: bool,
    pub pac_enabled: bool,
    pub fail_closed_blocked_reason: Option<String>,
    pub fail_closed_reset: bool,
    pub system_proxy_url: Option<String>,
    pub system_bypass: Vec<String>,
    pub browser_and_search: bool,
    pub channels: bool,
    pub terminal: bool,
}

impl Default for NetworkProxySettings {
    fn default() -> Self {
        Self {
            configured: false,
            mode: NetworkProxyMode::System,
            protocol: NetworkProxyProtocol::Http,
            host: "127.0.0.1".to_string(),
            port: None,
            auth_enabled: false,
            username: String::new(),
            password: None,
            bypass: Vec::new(),
            source_overrides: HashMap::new(),
            international_sources: HashSet::new(),
            fail_closed: true,
            system_proxy_unreachable_url: None,
            tun_active: false,
            guard_armed: false,
            pac_enabled: false,
            fail_closed_blocked_reason: None,
            fail_closed_reset: false,
            system_proxy_url: None,
            system_bypass: Vec::new(),
            browser_and_search: true,
            channels: true,
            terminal: false,
        }
    }
}

impl fmt::Debug for NetworkProxySettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NetworkProxySettings")
            .field("configured", &self.configured)
            .field("mode", &self.mode)
            .field("protocol", &self.protocol)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("auth_enabled", &self.auth_enabled)
            .field("username", &self.username)
            .field(
                "has_password",
                &self.password.as_ref().is_some_and(|p| !p.is_empty()),
            )
            .field("bypass", &self.bypass)
            .field("source_overrides", &self.source_overrides)
            .field("international_sources", &self.international_sources)
            .field("has_system_proxy_url", &self.system_proxy_url.is_some())
            .field("browser_and_search", &self.browser_and_search)
            .field("channels", &self.channels)
            .field("terminal", &self.terminal)
            .finish()
    }
}

impl NetworkProxySettings {
    /// Parse the persisted `[desktop.networkProxy]` config section.
    pub fn from_config_json(value: &Value) -> Self {
        let Some(obj) = value.as_object() else {
            return Self::default();
        };
        if obj.is_empty() {
            return Self::default();
        }
        let mode = match obj.get("mode").and_then(Value::as_str) {
            Some("manual") => NetworkProxyMode::Manual,
            Some("direct") => NetworkProxyMode::Direct,
            _ => NetworkProxyMode::System,
        };
        let protocol = match obj.get("protocol").and_then(Value::as_str) {
            Some("socks5") => NetworkProxyProtocol::Socks5,
            _ => NetworkProxyProtocol::Http,
        };
        let host = obj
            .get("host")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .unwrap_or("127.0.0.1")
            .to_string();
        let port = obj
            .get("port")
            .and_then(Value::as_u64)
            .and_then(|p| u16::try_from(p).ok())
            .filter(|p| *p > 0);
        let auth_enabled = obj
            .get("authEnabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let username = obj
            .get("username")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
            .to_string();
        let bypass = obj
            .get("bypass")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|entry| !entry.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let source_overrides = obj
            .get("sourceOverrides")
            .and_then(Value::as_object)
            .map(|map| {
                map.iter()
                    .filter_map(|(k, v)| v.as_bool().map(|flag| (k.trim().to_string(), flag)))
                    .filter(|(k, _)| !k.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let browser_and_search = obj
            .get("browserAndSearch")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let channels = obj.get("channels").and_then(Value::as_bool).unwrap_or(true);
        let terminal = obj
            .get("terminal")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Self {
            configured: true,
            mode,
            protocol,
            host,
            port,
            auth_enabled,
            username,
            password: None,
            bypass,
            source_overrides,
            international_sources: HashSet::new(),
            fail_closed: obj
                .get("failClosed")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            system_proxy_unreachable_url: None,
            tun_active: false,
            guard_armed: false,
            pac_enabled: false,
            fail_closed_blocked_reason: None,
            fail_closed_reset: false,
            system_proxy_url: None,
            system_bypass: Vec::new(),
            browser_and_search,
            channels,
            terminal,
        }
    }
}

/// Transport routing policy attached to a provider or auxiliary HTTP client.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum TransportRoute {
    /// Route by target URL domain when a proxy is active, keeping domestic API
    /// hosts and private addresses direct.
    #[default]
    Auto,
    /// Route according to a named built-in model source (`"codex"`, `"qoder"`, etc.).
    Source(String),
    /// Route according to an explicit per-endpoint proxy flag (custom models).
    Explicit { use_proxy: bool },
    /// Route built-in web fetch / search requests when `browserAndSearch` is enabled.
    BrowserAndSearch,
}

impl TransportRoute {
    pub fn for_source(source: impl Into<String>) -> Self {
        let trimmed = source.into().trim().to_ascii_lowercase();
        if trimmed.is_empty() {
            Self::Auto
        } else {
            Self::Source(trimmed)
        }
    }

    pub fn explicit(use_proxy: bool) -> Self {
        Self::Explicit { use_proxy }
    }

    pub fn http_client(&self) -> reqwest::Client {
        http_client_for_route(self)
    }

    pub fn http1_client(&self) -> reqwest::Client {
        http1_client_for_route(self)
    }

    pub fn no_redirect_http_client(&self) -> reqwest::Client {
        no_redirect_http_client_for_route(self)
    }
}

/// Recommended proxy default for a built-in model source.
pub fn default_use_proxy_for_source(source: &str, international_sources: &HashSet<String>) -> bool {
    let normalized = source.trim().to_ascii_lowercase();
    if OVERSEAS_MODEL_SOURCES.contains(&normalized.as_str()) {
        return true;
    }
    if DUAL_SITE_MODEL_SOURCES.contains(&normalized.as_str()) {
        return international_sources.contains(&normalized);
    }
    if DOMESTIC_MODEL_SOURCES.contains(&normalized.as_str()) {
        return false;
    }
    true
}

/// Recommended proxy default for a custom model endpoint based on its base URL.
pub fn default_use_proxy_for_custom_endpoint(base_url: Option<&str>) -> bool {
    let Some(raw) = base_url.map(str::trim).filter(|s| !s.is_empty()) else {
        // Default first-party Anthropic / OpenAI / Gemini endpoints are overseas.
        return true;
    };
    let candidate = if raw.contains("://") {
        raw.to_string()
    } else {
        format!("https://{raw}")
    };
    let Ok(url) = reqwest::Url::parse(&candidate) else {
        return true;
    };
    let Some(host) = url.host_str() else {
        return true;
    };
    if is_private_or_local_host(host) || is_domestic_api_host(host) {
        return false;
    }
    true
}

fn is_domestic_api_host(host: &str) -> bool {
    let lower = host.trim().trim_matches(['[', ']']).to_ascii_lowercase();
    if lower.ends_with(".cn") {
        return true;
    }
    const DOMESTIC_SUFFIXES: &[&str] = &[
        "deepseek.com",
        "aliyuncs.com",
        "aliyun.com",
        "qwen.ai",
        "tongyi.com",
        "minimaxi.com",
        "volces.com",
        "volcengine.com",
        "hunyuan.cloud.tencent.com",
        "myqcloud.com",
        "tencentcloudapi.com",
        "tencent.com",
        "baidubce.com",
        "baidu.com",
        "qoder.com",
        "moonshot.cn",
        "bigmodel.cn",
        "zhipuai.cn",
        "siliconflow.cn",
        "siliconflow.com",
        "stepfun.com",
        "baichuan-ai.com",
        "lingyiwanwu.com",
        "infini-ai.com",
        "sensenova.cn",
        "modelscope.cn",
        "gitee.com",
        "xfyun.cn",
        "xf-yun.com",
    ];
    DOMESTIC_SUFFIXES
        .iter()
        .any(|suffix| lower == *suffix || lower.ends_with(&format!(".{suffix}")))
}

fn is_private_or_local_host(host: &str) -> bool {
    let lower = host.trim().trim_matches(['[', ']']).to_ascii_lowercase();
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.ends_with(".local")
        || lower.ends_with(".localdomain")
        || lower.ends_with(".internal")
        || lower.ends_with(".lan")
        || lower.ends_with(".corp")
        || lower.ends_with(".home.arpa")
    {
        return true;
    }
    if let Ok(ip) = lower.parse::<IpAddr>() {
        return is_private_or_loopback_ip(ip);
    }
    false
}

fn is_private_or_loopback_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || (v4.octets()[0] == 100 && (v4.octets()[1] & 0b1100_0000) == 64)
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || ((v6.segments()[0] & 0xfe00) == 0xfc00)
                || ((v6.segments()[0] & 0xffc0) == 0xfe80)
                || v6
                    .to_ipv4_mapped()
                    .is_some_and(|v4| is_private_or_loopback_ip(IpAddr::V4(v4)))
        }
    }
}

fn is_strict_local_or_private_ipv4(v4: Ipv4Addr) -> bool {
    v4.is_unspecified() || v4.is_loopback() || v4.is_private() || v4.is_link_local()
}

fn is_strict_local_or_private_ipv6(v6: Ipv6Addr) -> bool {
    v6.is_loopback()
        || v6.is_unspecified()
        || ((v6.segments()[0] & 0xfe00) == 0xfc00)
        || ((v6.segments()[0] & 0xffc0) == 0xfe80)
        || v6
            .to_ipv4_mapped()
            .is_some_and(is_strict_local_or_private_ipv4)
}

/// Strict local/loopback/RFC1918/link-local endpoint check used for security-sensitive
/// policies (keyless local custom endpoints and single-slot local KV-cache protection).
pub fn is_local_or_private_endpoint_url(base_url: Option<&str>) -> bool {
    let Some(raw) = base_url.map(str::trim).filter(|value| !value.is_empty()) else {
        return false;
    };
    let Ok(url) = reqwest::Url::parse(raw) else {
        return false;
    };
    if !matches!(url.scheme(), "http" | "https") {
        return false;
    }
    match url.host() {
        Some(url::Host::Domain(domain)) => {
            let normalized = domain.trim_end_matches('.').to_ascii_lowercase();
            normalized == "localhost"
                || normalized.ends_with(".localhost")
                || normalized == "localhost.localdomain"
                || normalized.ends_with(".local")
        }
        Some(url::Host::Ipv4(v4)) => is_strict_local_or_private_ipv4(v4),
        Some(url::Host::Ipv6(v6)) => is_strict_local_or_private_ipv6(v6),
        None => false,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum BypassRule {
    All,
    Domain { suffix: String, port: Option<u16> },
    Ipv4Net { network: u32, mask: u32 },
    Ipv6Net { network: u128, mask: u128 },
}

fn parse_bypass_token(raw: &str) -> Vec<BypassRule> {
    let token = raw.trim();
    if token.is_empty() {
        return Vec::new();
    }
    if token == "*" {
        return vec![BypassRule::All];
    }
    if token.eq_ignore_ascii_case("<local>") {
        return vec![BypassRule::Domain {
            suffix: ".local".to_string(),
            port: None,
        }];
    }
    // Expand Windows Internet Settings shorthand wildcards such as `10.*` or `192.168.*`.
    if let Some(prefix) = token.strip_suffix(".*") {
        let parts: Vec<&str> = prefix.split('.').collect();
        if !parts.is_empty() && parts.len() <= 3 && parts.iter().all(|p| p.parse::<u8>().is_ok()) {
            let mut octets = [0u8; 4];
            for (idx, part) in parts.iter().enumerate() {
                octets[idx] = part.parse::<u8>().unwrap_or(0);
            }
            let prefix_len = (parts.len() * 8) as u32;
            let mask = if prefix_len == 0 {
                0
            } else {
                u32::MAX << (32 - prefix_len)
            };
            let network = u32::from_be_bytes(octets) & mask;
            return vec![BypassRule::Ipv4Net { network, mask }];
        }
    }
    if let Some((addr_str, len_str)) = token.split_once('/') {
        let addr_clean = addr_str.trim().trim_matches(['[', ']']);
        if let (Ok(ip), Ok(prefix_len)) =
            (addr_clean.parse::<IpAddr>(), len_str.trim().parse::<u32>())
        {
            match ip {
                IpAddr::V4(v4) if prefix_len <= 32 => {
                    let mask = if prefix_len == 0 {
                        0
                    } else {
                        u32::MAX << (32 - prefix_len)
                    };
                    let network = u32::from(v4) & mask;
                    return vec![BypassRule::Ipv4Net { network, mask }];
                }
                IpAddr::V6(v6) if prefix_len <= 128 => {
                    let mask = if prefix_len == 0 {
                        0
                    } else {
                        u128::MAX << (128 - prefix_len)
                    };
                    let network = u128::from(v6) & mask;
                    return vec![BypassRule::Ipv6Net { network, mask }];
                }
                _ => {}
            }
        }
    }
    let clean = token.trim_matches(['[', ']']);
    if let Ok(ip) = clean.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => vec![BypassRule::Ipv4Net {
                network: u32::from(v4),
                mask: u32::MAX,
            }],
            IpAddr::V6(v6) => vec![BypassRule::Ipv6Net {
                network: u128::from(v6),
                mask: u128::MAX,
            }],
        };
    }
    let (host_part, port) = if let Some((h, p)) = token.rsplit_once(':') {
        if !h.contains(':') {
            if let Ok(port_num) = p.parse::<u16>() {
                (h, Some(port_num))
            } else {
                (token, None)
            }
        } else {
            (token, None)
        }
    } else {
        (token, None)
    };
    let mut normalized = host_part.trim().to_ascii_lowercase();
    if let Some(stripped) = normalized.strip_prefix("*.") {
        normalized = format!(".{stripped}");
    }
    if normalized.is_empty() {
        return Vec::new();
    }
    vec![BypassRule::Domain {
        suffix: normalized,
        port,
    }]
}

fn compile_bypass_rules(sources: &[&str]) -> Vec<BypassRule> {
    let mut out = Vec::new();
    for raw in sources {
        for part in raw.split([',', ';', '\n', '\r']) {
            for rule in parse_bypass_token(part) {
                if !out.contains(&rule) {
                    out.push(rule);
                }
            }
        }
    }
    out
}

fn url_matches_bypass(url: &reqwest::Url, rules: &[BypassRule]) -> bool {
    let Some(raw_host) = url.host_str() else {
        return true;
    };
    let host = raw_host.trim_matches(['[', ']']).to_ascii_lowercase();
    if is_private_or_local_host(&host) {
        return true;
    }
    let effective_port = url.port_or_known_default();
    let parsed_ip = host.parse::<IpAddr>().ok();
    for rule in rules {
        match rule {
            BypassRule::All => return true,
            BypassRule::Ipv4Net { network, mask } => {
                if let Some(IpAddr::V4(v4)) = parsed_ip {
                    if (u32::from(v4) & *mask) == *network {
                        return true;
                    }
                } else if let Some(IpAddr::V6(v6)) = parsed_ip {
                    if let Some(v4) = v6.to_ipv4_mapped() {
                        if (u32::from(v4) & *mask) == *network {
                            return true;
                        }
                    }
                }
            }
            BypassRule::Ipv6Net { network, mask } => {
                if let Some(IpAddr::V6(v6)) = parsed_ip {
                    if (u128::from(v6) & *mask) == *network {
                        return true;
                    }
                }
            }
            BypassRule::Domain { suffix, port } => {
                if let Some(expected_port) = port {
                    if effective_port != Some(*expected_port) {
                        continue;
                    }
                }
                let bare = suffix.trim_start_matches('.');
                if host == bare || host.ends_with(&format!(".{bare}")) {
                    return true;
                }
                // Windows `<local>` also matches single-label intranet hostnames without dots.
                if suffix == ".local" && parsed_ip.is_none() && !host.contains('.') {
                    return true;
                }
            }
        }
    }
    false
}

/// Normalize a proxy URL for `reqwest` (`socks5://` becomes `socks5h://` so DNS
/// resolution happens on the proxy rather than leaking or failing locally).
pub fn normalize_reqwest_proxy_url(
    raw: &str,
    username: Option<&str>,
    password: Option<&str>,
) -> Option<reqwest::Url> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let with_scheme = if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    let mut url = reqwest::Url::parse(&with_scheme).ok()?;
    match url.scheme() {
        "http" | "https" | "socks5h" => {}
        "socks5" | "socks" => {
            let tail = url.as_str().split_once("://")?.1;
            url = reqwest::Url::parse(&format!("socks5h://{tail}")).ok()?;
        }
        _ => return None,
    }
    url.host_str()?;
    if let Some(user) = username.map(str::trim).filter(|u| !u.is_empty()) {
        let _ = url.set_username(user);
        let _ = url.set_password(password.filter(|p| !p.is_empty()));
    }
    Some(url)
}

/// Format a proxy URL for standard `HTTP_PROXY` / Go `http.ProxyFromEnvironment`
/// consumers (`socks5://` instead of `socks5h://` for broad runtime compatibility).
fn format_env_proxy_url(url: &reqwest::Url) -> String {
    if url.scheme() == "socks5h" {
        if let Some((_, tail)) = url.as_str().split_once("://") {
            return format!("socks5://{tail}");
        }
    }
    url.as_str().trim_end_matches('/').to_string()
}

fn ambient_env_proxy_url() -> Option<String> {
    for key in [
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn ambient_env_no_proxy() -> Option<String> {
    for key in ["NO_PROXY", "no_proxy"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

pub fn is_loopback_proxy_reachable(raw_proxy_url: &str) -> bool {
    let Some(parsed) = normalize_reqwest_proxy_url(raw_proxy_url, None, None) else {
        return false;
    };
    let Some(raw_host) = parsed.host_str() else {
        return false;
    };
    let clean_host = raw_host.trim_matches(['[', ']']).to_ascii_lowercase();
    if clean_host != "127.0.0.1" && clean_host != "localhost" && clean_host != "::1" {
        return true;
    }
    let Some(port) = parsed.port_or_known_default() else {
        return false;
    };
    let timeout = std::time::Duration::from_millis(200);
    let v4 = std::net::SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let v6 = std::net::SocketAddr::from((Ipv6Addr::LOCALHOST, port));
    match clean_host.as_str() {
        "127.0.0.1" => std::net::TcpStream::connect_timeout(&v4, timeout).is_ok(),
        "::1" => std::net::TcpStream::connect_timeout(&v6, timeout).is_ok(),
        _ => {
            std::net::TcpStream::connect_timeout(&v4, timeout).is_ok()
                || std::net::TcpStream::connect_timeout(&v6, timeout).is_ok()
        }
    }
}

/// Detect the operating system proxy when running without a host-supplied
/// `system_proxy_url` (for example in standalone CLI sessions).
pub fn detect_os_system_proxy() -> (Option<String>, Vec<String>, Option<String>) {
    let mut merged_bypass: Vec<String> = Vec::new();
    let mut os_proxy: Option<String> = None;

    #[cfg(target_os = "macos")]
    if let Some((proxy, bypass)) = detect_macos_scutil_proxy() {
        merged_bypass.extend(bypass);
        os_proxy = proxy;
    }

    #[cfg(target_os = "windows")]
    if let Some((proxy, bypass)) = detect_windows_registry_proxy() {
        merged_bypass.extend(bypass);
        os_proxy = proxy;
    }

    if let Some(proxy) = os_proxy.clone().filter(|u| is_loopback_proxy_reachable(u)) {
        return (Some(proxy), merged_bypass, None);
    }

    let env_proxy = ambient_env_proxy_url();
    let reachable = env_proxy.clone().filter(|u| is_loopback_proxy_reachable(u));
    let unreachable = reachable
        .is_none()
        .then(|| os_proxy.or(env_proxy))
        .flatten();
    if let Some(raw_np) = ambient_env_no_proxy() {
        for part in raw_np.split([',', ';']) {
            let trimmed = part.trim();
            if !trimmed.is_empty() && !merged_bypass.iter().any(|b| b == trimmed) {
                merged_bypass.push(trimmed.to_string());
            }
        }
    }
    (reachable, merged_bypass, unreachable)
}

#[cfg(target_os = "macos")]
fn detect_macos_scutil_proxy() -> Option<(Option<String>, Vec<String>)> {
    let output = std::process::Command::new("/usr/sbin/scutil")
        .arg("--proxy")
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    Some(parse_macos_scutil_proxy(&text))
}

pub fn parse_macos_scutil_proxy(text: &str) -> (Option<String>, Vec<String>) {
    let mut kv: HashMap<String, String> = HashMap::new();
    let mut exceptions: Vec<String> = Vec::new();
    let mut in_exceptions = false;
    for line in text.lines() {
        let trimmed = line.trim();
        if in_exceptions {
            if trimmed == "}" {
                in_exceptions = false;
                continue;
            }
            if let Some((_, val)) = trimmed.split_once(':') {
                let entry = val.trim();
                if !entry.is_empty() {
                    exceptions.push(entry.to_string());
                }
            }
            continue;
        }
        if trimmed.starts_with("ExceptionsList") && trimmed.ends_with('{') {
            in_exceptions = true;
            continue;
        }
        if let Some((key, val)) = trimmed.split_once(':') {
            kv.insert(key.trim().to_string(), val.trim().to_string());
        }
    }
    let pick = |enable_key: &str, host_key: &str, port_key: &str, scheme: &str| -> Option<String> {
        if kv.get(enable_key).map(String::as_str) != Some("1") {
            return None;
        }
        let host = kv.get(host_key)?.trim();
        let port = kv
            .get(port_key)?
            .trim()
            .parse::<u16>()
            .ok()
            .filter(|p| *p > 0)?;
        if host.is_empty() {
            return None;
        }
        let bracketed = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        Some(format!("{scheme}://{bracketed}:{port}"))
    };
    let proxy = pick("HTTPSEnable", "HTTPSProxy", "HTTPSPort", "http")
        .or_else(|| pick("HTTPEnable", "HTTPProxy", "HTTPPort", "http"))
        .or_else(|| pick("SOCKSEnable", "SOCKSProxy", "SOCKSPort", "socks5h"));
    (proxy, exceptions)
}

#[cfg(target_os = "windows")]
fn detect_windows_registry_proxy() -> Option<(Option<String>, Vec<String>)> {
    const KEY: &str = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings";
    let query = |value_name: &str| -> Option<String> {
        let out = std::process::Command::new("reg.exe")
            .args(["query", KEY, "/v", value_name])
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
    };
    let enable_out = query("ProxyEnable")?;
    let server_out = query("ProxyServer").unwrap_or_default();
    let override_out = query("ProxyOverride").unwrap_or_default();
    Some(parse_windows_registry_proxy(
        &enable_out,
        &server_out,
        &override_out,
    ))
}

pub fn parse_windows_registry_proxy(
    enable_out: &str,
    server_out: &str,
    override_out: &str,
) -> (Option<String>, Vec<String>) {
    let enabled = enable_out.lines().any(|line| {
        let lower = line.to_ascii_lowercase();
        lower.contains("proxyenable") && (lower.ends_with("0x1") || lower.ends_with(" 1"))
    });
    if !enabled {
        return (None, Vec::new());
    }
    let reg_sz_value = |raw: &str, name: &str| -> Option<String> {
        for line in raw.lines() {
            let trimmed = line.trim();
            if !trimmed
                .to_ascii_lowercase()
                .starts_with(&name.to_ascii_lowercase())
            {
                continue;
            }
            if let Some((_, rest)) = trimmed.split_once("REG_SZ") {
                let val = rest.trim();
                if !val.is_empty() {
                    return Some(val.to_string());
                }
            }
        }
        None
    };
    let Some(server) = reg_sz_value(server_out, "ProxyServer") else {
        return (None, Vec::new());
    };
    let mut entries: HashMap<String, String> = HashMap::new();
    let mut bare: Option<String> = None;
    for part in server.split(';') {
        let item = part.trim();
        if item.is_empty() {
            continue;
        }
        if let Some((k, v)) = item.split_once('=') {
            if !k.contains("://") {
                entries.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                continue;
            }
        }
        if bare.is_none() {
            bare = Some(item.to_string());
        }
    }
    let proxy = if let Some(https) = entries.get("https").or_else(|| entries.get("http")) {
        if https.contains("://") {
            Some(https.clone())
        } else {
            Some(format!("http://{https}"))
        }
    } else if let Some(socks) = entries.get("socks") {
        if socks.contains("://") {
            Some(socks.clone())
        } else {
            Some(format!("socks5h://{socks}"))
        }
    } else {
        bare.map(|b| {
            if b.contains("://") {
                b
            } else {
                format!("http://{b}")
            }
        })
    };
    let bypass = reg_sz_value(override_out, "ProxyOverride")
        .map(|raw| {
            raw.split(';')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    (proxy, bypass)
}

#[derive(Clone, Debug)]
struct ResolvedRoutingSnapshot {
    settings: NetworkProxySettings,
    effective_proxy: Option<reqwest::Url>,
    bypass_rules: Vec<BypassRule>,
    no_proxy_env_string: String,
}

impl ResolvedRoutingSnapshot {
    fn from_settings(mut settings: NetworkProxySettings) -> Self {
        let (effective_proxy, extra_system_bypass) = match settings.mode {
            NetworkProxyMode::Direct => (None, Vec::new()),
            NetworkProxyMode::Manual => {
                let raw = settings.port.filter(|p| *p > 0).map(|port| {
                    let scheme = match settings.protocol {
                        NetworkProxyProtocol::Http => "http",
                        NetworkProxyProtocol::Socks5 => "socks5h",
                    };
                    let host = settings.host.trim();
                    let bracketed = if host.contains(':') && !host.starts_with('[') {
                        format!("[{host}]")
                    } else {
                        host.to_string()
                    };
                    format!("{scheme}://{bracketed}:{port}")
                });
                let url = raw.and_then(|u| {
                    let (user, pass) = if settings.auth_enabled {
                        (
                            Some(settings.username.as_str()),
                            settings.password.as_deref(),
                        )
                    } else {
                        (None, None)
                    };
                    normalize_reqwest_proxy_url(&u, user, pass)
                });
                (url, Vec::new())
            }
            NetworkProxyMode::System => {
                let candidate = settings.system_proxy_url.clone().or_else(|| {
                    if settings.configured {
                        None
                    } else {
                        ambient_env_proxy_url()
                    }
                });
                let proxy = candidate.and_then(|raw| {
                    if is_loopback_proxy_reachable(&raw) {
                        normalize_reqwest_proxy_url(&raw, None, None)
                    } else {
                        settings.system_proxy_unreachable_url = Some(raw);
                        None
                    }
                });
                (proxy, settings.system_bypass.clone())
            }
        };

        let mut raw_bypass: Vec<String> = BUILTIN_BYPASS_RULES
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        for item in &extra_system_bypass {
            raw_bypass.push(item.clone());
        }
        for item in &settings.bypass {
            raw_bypass.push(item.clone());
        }
        if !settings.configured {
            if let Some(env_np) = ambient_env_no_proxy() {
                raw_bypass.push(env_np);
            }
        }
        let refs: Vec<&str> = raw_bypass.iter().map(String::as_str).collect();
        let bypass_rules = compile_bypass_rules(&refs);
        let no_proxy_env_string = format_no_proxy_env(&raw_bypass);

        Self {
            settings,
            effective_proxy,
            bypass_rules,
            no_proxy_env_string,
        }
    }

    fn had_active_protection(&self) -> bool {
        self.settings.mode != NetworkProxyMode::Direct
            && self.settings.fail_closed
            && (self.effective_proxy.is_some()
                || self.settings.tun_active
                || self.settings.fail_closed_blocked_reason.is_some())
    }

    fn carry_guard_from(&mut self, previous: &Self) {
        let reset = std::mem::take(&mut self.settings.fail_closed_reset);
        if reset || self.settings.mode == NetworkProxyMode::Direct {
            self.settings.guard_armed = false;
        } else {
            self.settings.guard_armed |=
                previous.settings.guard_armed || previous.had_active_protection();
        }
        self.settings.fail_closed_blocked_reason = (self.settings.fail_closed
            && self.settings.mode == NetworkProxyMode::System
            && self.effective_proxy.is_none()
            && !self.settings.tun_active
            && !self.settings.pac_enabled
            && self.settings.system_proxy_unreachable_url.is_none()
            && self.settings.guard_armed)
            .then(|| "Proxy protection blocked the request because the proxy disconnected.".into());
    }

    fn fail_closed_block_reason(&self) -> Option<&str> {
        if !self.settings.fail_closed || self.effective_proxy.is_some() {
            return None;
        }
        match self.settings.mode {
            NetworkProxyMode::Manual => Some("Proxy protection blocked the request because the manual proxy is invalid or missing."),
            NetworkProxyMode::System if self.settings.system_proxy_unreachable_url.is_some() =>
                Some("Proxy protection blocked the request because the system proxy is unreachable."),
            NetworkProxyMode::System if !self.settings.tun_active => self.settings.fail_closed_blocked_reason.as_deref(),
            _ => None,
        }
    }

    fn should_proxy_source(&self, source: &str) -> bool {
        self.effective_proxy.is_some() && self.source_prefers_proxy(source)
    }

    fn source_prefers_proxy(&self, source: &str) -> bool {
        if self.settings.mode == NetworkProxyMode::Direct {
            return false;
        }
        let normalized = source.trim().to_ascii_lowercase();
        if let Some(&override_val) = self.settings.source_overrides.get(&normalized) {
            return override_val;
        }
        default_use_proxy_for_source(&normalized, &self.settings.international_sources)
    }

    fn proxy_for_route_and_url(
        &self,
        route: &TransportRoute,
        url: &reqwest::Url,
    ) -> Option<reqwest::Url> {
        if self.settings.mode == NetworkProxyMode::Direct {
            return None;
        }
        if url_matches_bypass(url, &self.bypass_rules) {
            return None;
        }
        let route_allows = match route {
            TransportRoute::Explicit { use_proxy } => *use_proxy,
            TransportRoute::BrowserAndSearch => self.settings.browser_and_search,
            TransportRoute::Source(source) => self.source_prefers_proxy(source),
            TransportRoute::Auto => {
                // When configured, auto-routed requests keep domestic API hosts direct unless
                // overridden on their corresponding source. When unconfigured (legacy env fallback),
                // honor ambient proxy for non-bypassed hosts.
                if self.settings.configured || self.effective_proxy.is_none() {
                    !url.host_str().is_some_and(is_domestic_api_host)
                } else {
                    true
                }
            }
        };
        if !route_allows {
            return None;
        }
        self.effective_proxy.clone().or_else(|| {
            self.fail_closed_block_reason()
                .map(|_| fail_closed_sink_proxy_url())
        })
    }
}

fn format_no_proxy_env(entries: &[String]) -> String {
    let mut normalized: Vec<String> = Vec::new();
    let mut push_unique = |item: String| {
        if !item.is_empty() && !normalized.contains(&item) {
            normalized.push(item);
        }
    };
    for raw in entries {
        for part in raw.split([',', ';', '\n', '\r']) {
            let trimmed = part.trim();
            if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("<local>") {
                continue;
            }
            if let Some(stripped) = trimmed.strip_prefix("*.") {
                push_unique(format!(".{stripped}"));
            } else if let Some(prefix) = trimmed.strip_suffix(".*") {
                let segs: Vec<&str> = prefix.split('.').collect();
                if !segs.is_empty()
                    && segs.len() <= 3
                    && segs.iter().all(|p| p.parse::<u8>().is_ok())
                {
                    let mut octets = [0u8; 4];
                    for (i, s) in segs.iter().enumerate() {
                        octets[i] = s.parse::<u8>().unwrap_or(0);
                    }
                    push_unique(format!(
                        "{}.{}.{}.{}/{}",
                        octets[0],
                        octets[1],
                        octets[2],
                        octets[3],
                        segs.len() * 8
                    ));
                }
            } else {
                push_unique(trimmed.to_string());
            }
        }
    }
    normalized.join(",")
}

static ROUTER_STATE: LazyLock<RwLock<ResolvedRoutingSnapshot>> = LazyLock::new(|| {
    RwLock::new(ResolvedRoutingSnapshot::from_settings(
        NetworkProxySettings::default(),
    ))
});

static ROUTER_GENERATION: AtomicU64 = AtomicU64::new(1);

type TransportEnvSnapshot = [Option<OsString>; 10];

fn current_transport_env() -> TransportEnvSnapshot {
    [
        std::env::var_os("HTTP_PROXY"),
        std::env::var_os("http_proxy"),
        std::env::var_os("HTTPS_PROXY"),
        std::env::var_os("https_proxy"),
        std::env::var_os("ALL_PROXY"),
        std::env::var_os("all_proxy"),
        std::env::var_os("NO_PROXY"),
        std::env::var_os("no_proxy"),
        std::env::var_os("SSL_CERT_FILE"),
        std::env::var_os("SSL_CERT_DIR"),
    ]
}

fn current_snapshot() -> ResolvedRoutingSnapshot {
    let guard = ROUTER_STATE
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if guard.settings.configured {
        return guard.clone();
    }
    drop(guard);
    let mut guard = ROUTER_STATE
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !guard.settings.configured {
        let mut settings = guard.settings.clone();
        settings.system_proxy_unreachable_url = None;
        let mut next = ResolvedRoutingSnapshot::from_settings(settings);
        next.carry_guard_from(&guard);
        *guard = next;
    }
    guard.clone()
}

fn fail_closed_sink_proxy_url() -> reqwest::Url {
    static SINK: LazyLock<reqwest::Url> = LazyLock::new(|| {
        let socket = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).and_then(|listener| {
            let addr = listener.local_addr()?;
            std::thread::Builder::new().name("proxy-guard".into()).spawn(move || {
                use std::io::{Read, Write};
                for mut stream in listener.incoming().filter_map(Result::ok) {
                    let timeout = std::time::Duration::from_millis(250);
                    let deadline = std::time::Instant::now() + timeout;
                    let mut buffer = [0; 8192];
                    let mut received = 0;
                    while received < buffer.len() {
                        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                        if remaining.is_zero() { break; }
                        let _ = stream.set_read_timeout(Some(remaining));
                        match stream.read(&mut buffer[received..]) {
                            Ok(n) if n > 0 => received += n,
                            _ => break,
                        }
                        if buffer[..received].windows(4).any(|w| w == b"\r\n\r\n") { break; }
                    }
                    let _ = stream.write_all(b"HTTP/1.1 503 Service Unavailable\r\nX-Klaus-Proxy-Guard: fail-closed\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
                    let _ = stream.flush();
                    let _ = stream.shutdown(std::net::Shutdown::Write);
                }
            })?;
            Ok(addr.to_string())
        });
        let addr = socket.unwrap_or_else(|_| "127.0.0.1:0".into());
        reqwest::Url::parse(&format!("http://{addr}")).expect("valid loopback proxy URL")
    });
    SINK.clone()
}

pub fn current_fail_closed_block_reason() -> Option<String> {
    current_snapshot()
        .fail_closed_block_reason()
        .map(str::to_owned)
}

pub fn check_source_egress_allowed(source: &str) -> Result<(), String> {
    check_route_egress_allowed(&TransportRoute::for_source(source))
}

pub fn check_route_egress_allowed(route: &TransportRoute) -> Result<(), String> {
    let snapshot = current_snapshot();
    let requires_proxy = match route {
        TransportRoute::Source(source) => snapshot.source_prefers_proxy(source),
        TransportRoute::Explicit { use_proxy } => *use_proxy,
        TransportRoute::BrowserAndSearch => snapshot.settings.browser_and_search,
        // Auto requires a URL to decide. The client proxy callback checks it.
        TransportRoute::Auto => false,
    };
    if let Some(reason) = snapshot
        .fail_closed_block_reason()
        .filter(|_| requires_proxy)
    {
        return Err(reason.to_owned());
    }
    Ok(())
}

/// Replace the active network proxy configuration and bump the pool generation
/// whenever the effective routing parameters changed.
pub fn configure_network_proxy(settings: NetworkProxySettings) -> u64 {
    let mut next = ResolvedRoutingSnapshot::from_settings(settings);
    let mut guard = ROUTER_STATE
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    next.carry_guard_from(&guard);
    let changed = guard.settings != next.settings
        || guard.effective_proxy != next.effective_proxy
        || guard.bypass_rules != next.bypass_rules;
    *guard = next;
    drop(guard);
    if changed {
        clear_cached_clients();
        ROUTER_GENERATION.fetch_add(1, Ordering::SeqCst) + 1
    } else {
        ROUTER_GENERATION.load(Ordering::SeqCst)
    }
}

pub fn current_network_proxy() -> NetworkProxySettings {
    ROUTER_STATE
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .settings
        .clone()
}

pub fn generation() -> u64 {
    ROUTER_GENERATION.load(Ordering::SeqCst)
}

/// Whether `source` currently routes through an active proxy.
pub fn should_proxy_source(source: &str) -> bool {
    current_snapshot().should_proxy_source(source)
}

/// Resolve the proxy URL (if any) to use for a specific route and target URL.
pub fn resolve_proxy_for_url(route: &TransportRoute, url: &reqwest::Url) -> Option<reqwest::Url> {
    current_snapshot().proxy_for_route_and_url(route, url)
}

const DEFAULT_TCP_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(30);
const DEFAULT_TCP_KEEPALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);
const DEFAULT_TCP_KEEPALIVE_RETRIES: u32 = 3;

/// Return a `reqwest::ClientBuilder` whose proxy behavior is strictly governed
/// by `route` (never leaking ambient OS/environment proxies onto direct routes).
pub fn client_builder_for_route(route: &TransportRoute) -> reqwest::ClientBuilder {
    let owned_route = route.clone();
    reqwest::Client::builder()
        .no_proxy()
        .tcp_keepalive(Some(DEFAULT_TCP_KEEPALIVE))
        .tcp_keepalive_interval(Some(DEFAULT_TCP_KEEPALIVE_INTERVAL))
        .tcp_keepalive_retries(Some(DEFAULT_TCP_KEEPALIVE_RETRIES))
        .proxy(reqwest::Proxy::custom(move |url| {
            resolve_proxy_for_url(&owned_route, url)
        }))
}

/// Return a `reqwest::ClientBuilder` scoped to a named built-in model source.
pub fn client_builder_for_source(source: &str) -> reqwest::ClientBuilder {
    client_builder_for_route(&TransportRoute::for_source(source))
}

/// Cache a customized `reqwest::Client` for `source` across requests and rebuild
/// it automatically whenever [`generation()`] advances.
pub fn cached_client_for_source<F>(
    slot: &Mutex<Option<(u64, reqwest::Client)>>,
    source: &str,
    configure: F,
) -> reqwest::Client
where
    F: FnOnce(reqwest::ClientBuilder) -> reqwest::ClientBuilder,
{
    let gen = generation();
    let mut guard = slot
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((cached_gen, ref client)) = *guard {
        if cached_gen == gen {
            return client.clone();
        }
    }
    let client = configure(client_builder_for_source(source))
        .build()
        .unwrap_or_else(|_| http_client_for_source(source));
    *guard = Some((gen, client.clone()));
    client
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ClientCacheKey {
    generation: u64,
    env: TransportEnvSnapshot,
    route: TransportRoute,
}

#[derive(Clone)]
struct PooledClientSet {
    default: reqwest::Client,
    http1: reqwest::Client,
    no_redirect: reqwest::Client,
}

static POOLED_CLIENTS: LazyLock<Mutex<HashMap<ClientCacheKey, PooledClientSet>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn clear_cached_clients() {
    if let Ok(mut map) = POOLED_CLIENTS.lock() {
        map.clear();
    }
}

fn build_client_set_for_route(route: &TransportRoute) -> PooledClientSet {
    let default = client_builder_for_route(route)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let http1 = client_builder_for_route(route)
        .http1_only()
        .build()
        .unwrap_or_else(|_| default.clone());
    let no_redirect = client_builder_for_route(route)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_else(|_| default.clone());
    PooledClientSet {
        default,
        http1,
        no_redirect,
    }
}

fn client_set_for_route(route: &TransportRoute) -> PooledClientSet {
    let key = ClientCacheKey {
        generation: generation(),
        env: current_transport_env(),
        route: route.clone(),
    };
    let mut guard = POOLED_CLIENTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(set) = guard.get(&key) {
        return set.clone();
    }
    if guard.len() >= 32 {
        guard.retain(|k, _| k.generation == key.generation);
    }
    let set = build_client_set_for_route(route);
    guard.insert(key, set.clone());
    set
}

pub fn http_client_for_route(route: &TransportRoute) -> reqwest::Client {
    client_set_for_route(route).default
}

pub fn http1_client_for_route(route: &TransportRoute) -> reqwest::Client {
    client_set_for_route(route).http1
}

pub fn no_redirect_http_client_for_route(route: &TransportRoute) -> reqwest::Client {
    client_set_for_route(route).no_redirect
}

pub fn http_client_for_source(source: &str) -> reqwest::Client {
    http_client_for_route(&TransportRoute::for_source(source))
}

pub fn http1_client_for_source(source: &str) -> reqwest::Client {
    http1_client_for_route(&TransportRoute::for_source(source))
}

/// Environment `(proxy_url, no_proxy)` pair for external helper processes bound
/// to `source` (such as the Go `antigravity-egress` relay). Returns `None` when
/// `source` is configured for direct access.
pub fn proxy_env_for_source(source: &str) -> Option<(String, String)> {
    proxy_env_from_snapshot(current_snapshot(), source)
}

pub fn checked_proxy_env_for_source(source: &str) -> Result<Option<(String, String)>, String> {
    let snap = current_snapshot();
    if let Some(reason) = snap
        .fail_closed_block_reason()
        .filter(|_| snap.source_prefers_proxy(source))
    {
        return Err(reason.to_owned());
    }
    Ok(proxy_env_from_snapshot(snap, source))
}

fn proxy_env_from_snapshot(
    snap: ResolvedRoutingSnapshot,
    source: &str,
) -> Option<(String, String)> {
    if !snap.should_proxy_source(source) {
        return None;
    }
    let proxy = snap.effective_proxy.as_ref()?;
    Some((format_env_proxy_url(proxy), snap.no_proxy_env_string))
}

/// Environment variables to overlay onto `Bash` child processes when the user
/// explicitly opts terminal commands into the configured proxy (`terminal = true`).
pub fn terminal_proxy_env() -> Option<Vec<(String, String)>> {
    let snap = current_snapshot();
    if !snap.settings.terminal || snap.settings.mode == NetworkProxyMode::Direct {
        return None;
    }
    let proxy = snap.effective_proxy.as_ref()?;
    let formatted = format_env_proxy_url(proxy);
    let no_proxy = snap.no_proxy_env_string;
    Some(vec![
        ("HTTP_PROXY".to_string(), formatted.clone()),
        ("http_proxy".to_string(), formatted.clone()),
        ("HTTPS_PROXY".to_string(), formatted.clone()),
        ("https_proxy".to_string(), formatted.clone()),
        ("ALL_PROXY".to_string(), formatted.clone()),
        ("all_proxy".to_string(), formatted),
        ("NO_PROXY".to_string(), no_proxy.clone()),
        ("no_proxy".to_string(), no_proxy),
    ])
}

/// Suppress unused-import warnings across platform cfgs.
#[allow(dead_code)]
const _: (Ipv4Addr, Ipv6Addr) = (Ipv4Addr::LOCALHOST, Ipv6Addr::LOCALHOST);

#[cfg(test)]
#[path = "proxy_routing_tests.rs"]
mod tests;
