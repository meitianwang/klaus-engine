//! Direct cloud requests and bounded streamed response decoding.

use super::auth;
use futures::StreamExt;
use klaus_agent_core::provider::classify::RawProviderError;
use klaus_agent_core::provider::gemini::{
    generate_content_request, Candidate, Content, GeminiApiError, GeminiChunkStream, GeminiClient,
    GenerateContentParameters, GenerateContentResponse, UsageMetadata,
};
use klaus_agent_core::provider::rotation::RotateOutcome;
use klaus_agent_core::runtime_values::{runtime_codec, runtime_json, RuntimeJson, RuntimeString};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::provider::AuthHeaders;
use serde_json::{json, Value};

const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
const MAX_SSE_FRAME_BYTES: usize = 8 * 1024 * 1024;
const MAX_CONTINUATION_ATTEMPTS: usize = 32;
const MAX_MID_STREAM_RETRIES: usize = 3;
const MID_STREAM_RETRY_BASE_BACKOFF_MS: u64 = 100;
const MID_STREAM_RETRY_MAX_BACKOFF_MS: u64 = 5_000;
const MID_STREAM_RETRY_MAX_DELAY_MS: u64 = 60_000;

pub(super) fn validate_endpoint(endpoint: &str) -> Result<(), String> {
    let url = url::Url::parse(endpoint).map_err(|_| "antigravity_endpoint_invalid")?;
    let local = matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
    );
    let service = matches!(
        url.host_str(),
        Some("daily-cloudcode-pa.googleapis.com" | "oauth2.googleapis.com")
    );
    if (url.scheme() != "https" && !(url.scheme() == "http" && local))
        || !(local || service)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("antigravity_endpoint_invalid".into());
    }
    Ok(())
}

/// Hub build claimed by the protocol identity when no installed application
/// can be inspected. Bump these alongside any re-captured wire baseline.
const FALLBACK_HUB_VERSION: &str = "2.34.0";
const FALLBACK_HUB_CL: &str = "1026637980";

/// The token endpoint sees the Go HTTP stack's default client identity rather
/// than the hub protocol user agent that every v1internal call carries.
pub(super) const TOKEN_ENDPOINT_USER_AGENT: &str = "Go-http-client/2.0";

/// Identity tokens end up inside request headers, so values read from the
/// environment or from disk are accepted only when they fit a conservative
/// header-safe character set.
fn safe_identity_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
}

fn parse_hub_package_version(bytes: &[u8]) -> Option<String> {
    let pkg: Value = serde_json::from_slice(bytes).ok()?;
    let is_hub = pkg
        .get("name")
        .and_then(Value::as_str)
        .is_some_and(|name| name.eq_ignore_ascii_case("antigravity"));
    if !is_hub {
        return None;
    }
    pkg.get("version")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| safe_identity_token(value))
        .map(str::to_string)
}

fn read_package_json_version(pkg_path: &std::path::Path) -> Option<String> {
    let meta = std::fs::metadata(pkg_path).ok()?;
    if !meta.is_file() || meta.len() == 0 || meta.len() > 256 * 1024 {
        return None;
    }
    let bytes = std::fs::read(pkg_path).ok()?;
    parse_hub_package_version(&bytes)
}

/// Extract the application version from a packaged `app.asar` archive without
/// unpacking the bundle on disk.
fn read_asar_package_version(asar_path: &std::path::Path) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};

    let mut file = std::fs::File::open(asar_path).ok()?;
    let mut header = [0u8; 16];
    file.read_exact(&mut header).ok()?;
    if u32::from_le_bytes([header[0], header[1], header[2], header[3]]) != 4 {
        return None;
    }
    let header_size = u64::from(u32::from_le_bytes([
        header[4], header[5], header[6], header[7],
    ]));
    let json_len = usize::try_from(u32::from_le_bytes([
        header[12], header[13], header[14], header[15],
    ]))
    .ok()?;
    if !(8..=32 * 1024 * 1024).contains(&header_size)
        || json_len == 0
        || json_len > 16 * 1024 * 1024
        || (json_len as u64) > header_size
    {
        return None;
    }
    let mut toc_bytes = vec![0u8; json_len];
    file.read_exact(&mut toc_bytes).ok()?;
    let toc: Value = serde_json::from_slice(&toc_bytes).ok()?;
    let entry = toc.get("files")?.get("package.json")?;
    if entry.get("unpacked").and_then(Value::as_bool) == Some(true) {
        let unpacked = asar_path
            .parent()?
            .join("app.asar.unpacked")
            .join("package.json");
        return read_package_json_version(&unpacked);
    }
    let size = usize::try_from(entry.get("size")?.as_u64()?).ok()?;
    if size == 0 || size > 256 * 1024 {
        return None;
    }
    let offset = entry.get("offset").and_then(|value| {
        value
            .as_str()
            .and_then(|text| text.parse::<u64>().ok())
            .or_else(|| value.as_u64())
    })?;
    let data_start = 8u64.checked_add(header_size)?.checked_add(offset)?;
    file.seek(SeekFrom::Start(data_start)).ok()?;
    let mut pkg_bytes = vec![0u8; size];
    file.read_exact(&mut pkg_bytes).ok()?;
    parse_hub_package_version(&pkg_bytes)
}

fn run_language_server_stamp(bin_path: &std::path::Path) -> Option<String> {
    if !bin_path.is_file() {
        return None;
    }
    let mut cmd = std::process::Command::new(bin_path);
    cmd.arg("--stamp")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let mut child = cmd.spawn().ok()?;
    let stdout_pipe = child.stdout.take()?;
    let reader = std::thread::spawn(move || {
        use std::io::Read;
        let mut buf = Vec::with_capacity(256);
        let _ = stdout_pipe.take(64 * 1024).read_to_end(&mut buf);
        buf
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {
                if std::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(std::time::Duration::from_millis(15));
            }
            Err(_) => break None,
        }
    }?;
    if !status.success() {
        return None;
    }
    let stdout = reader.join().ok()?;
    let stamp = String::from_utf8(stdout).ok()?;
    stamp
        .lines()
        .find_map(|line| line.strip_prefix("Built at CL: "))
        .map(str::trim)
        .filter(|value| {
            !value.is_empty()
                && value.bytes().all(|byte| byte.is_ascii_digit())
                && safe_identity_token(value)
        })
        .map(str::to_string)
}

/// Inspect a hub `resources` directory (`Contents/Resources` on macOS or
/// `resources` on Windows/Linux) and return `(version, cl)` only when both
/// values come from the same installation.
fn read_hub_build_from_resources_dir(resources_dir: &std::path::Path) -> Option<(String, String)> {
    if !resources_dir.is_dir() {
        return None;
    }
    let version = read_asar_package_version(&resources_dir.join("app.asar"))
        .or_else(|| read_package_json_version(&resources_dir.join("app").join("package.json")))?;
    let bin_dir = resources_dir.join("bin");
    let server_bin = if cfg!(windows) {
        let exe = bin_dir.join("language_server.exe");
        if exe.is_file() {
            exe
        } else {
            bin_dir.join("language_server")
        }
    } else {
        bin_dir.join("language_server")
    };
    let cl = run_language_server_stamp(&server_bin)?;
    Some((version, cl))
}

/// Read the (version, changelist) pair of the installed hub application. Both
/// values must come from the same install, or the fallback pair is used instead.
#[cfg(target_os = "macos")]
fn installed_hub_build() -> Option<(String, String)> {
    let mut candidates = vec![std::path::PathBuf::from("/Applications/Antigravity.app")];
    if let Some(home) = std::env::var_os("HOME") {
        candidates.push(std::path::Path::new(&home).join("Applications/Antigravity.app"));
    }
    for app in candidates {
        if !app.is_dir() {
            continue;
        }
        let resources = app.join("Contents/Resources");
        if let Some(pair) = read_hub_build_from_resources_dir(&resources) {
            return Some(pair);
        }
        let version = std::process::Command::new("/usr/bin/plutil")
            .args(["-extract", "CFBundleShortVersionString", "raw"])
            .arg(app.join("Contents/Info.plist"))
            .output()
            .ok()
            .filter(|output| output.status.success())
            .and_then(|output| String::from_utf8(output.stdout).ok())
            .map(|value| value.trim().to_string())
            .filter(|value| safe_identity_token(value));
        let cl = run_language_server_stamp(&resources.join("bin/language_server"));
        if let (Some(version), Some(cl)) = (version, cl) {
            return Some((version, cl));
        }
    }
    None
}

#[cfg(target_os = "windows")]
fn installed_hub_build() -> Option<(String, String)> {
    let mut roots = Vec::new();
    if let Some(local) = std::env::var_os("LOCALAPPDATA") {
        let base = std::path::Path::new(&local);
        roots.push(base.join("Programs").join("Antigravity"));
        roots.push(base.join("Antigravity"));
    }
    for env_key in ["ProgramFiles", "ProgramW6432", "ProgramFiles(x86)"] {
        if let Some(dir) = std::env::var_os(env_key) {
            let candidate = std::path::Path::new(&dir).join("Antigravity");
            if !roots.contains(&candidate) {
                roots.push(candidate);
            }
        }
    }
    roots
        .into_iter()
        .find_map(|root| read_hub_build_from_resources_dir(&root.join("resources")))
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
fn installed_hub_build() -> Option<(String, String)> {
    let mut roots = vec![
        std::path::PathBuf::from("/opt/Antigravity"),
        std::path::PathBuf::from("/opt/antigravity"),
        std::path::PathBuf::from("/usr/lib/antigravity"),
        std::path::PathBuf::from("/usr/share/antigravity"),
    ];
    if let Some(home) = std::env::var_os("HOME") {
        let home_dir = std::path::Path::new(&home);
        roots.push(home_dir.join(".local/share/Antigravity"));
        roots.push(home_dir.join(".local/share/antigravity"));
    }
    roots
        .into_iter()
        .find_map(|root| read_hub_build_from_resources_dir(&root.join("resources")))
}

/// Identity pair pinned via the environment as "version:changelist". Tests
/// use it to stay deterministic without inspecting the installed app; it
/// also serves as an explicit override where that inspection is unwanted.
fn env_hub_build() -> Option<(String, String)> {
    let raw = std::env::var("KLAUS_ANTIGRAVITY_HUB_IDENTITY").ok()?;
    let (version, cl) = raw.split_once(':')?;
    let (version, cl) = (version.trim(), cl.trim());
    if safe_identity_token(version) && safe_identity_token(cl) {
        Some((version.to_string(), cl.to_string()))
    } else {
        None
    }
}

static HUB_BUILD: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();

/// The (version, changelist) pair the protocol identity claims, resolved at
/// most once per process.
fn hub_build() -> &'static (String, String) {
    HUB_BUILD.get_or_init(|| {
        env_hub_build()
            .or_else(installed_hub_build)
            .unwrap_or_else(|| {
                (
                    FALLBACK_HUB_VERSION.to_string(),
                    FALLBACK_HUB_CL.to_string(),
                )
            })
    })
}

/// The first resolution may spawn helper processes to inspect the installed
/// application, which must not block an async worker; park that work on the
/// blocking pool ahead of any identity consumer.
pub(super) async fn ensure_identity() {
    if HUB_BUILD.get().is_some() {
        return;
    }
    let _ = tokio::task::spawn_blocking(hub_build).await;
}

/// User-Agent claimed by every hub protocol request: product line and
/// version, client class, platform, architecture and source changelist.
pub(super) fn identity_ua(version: &str, cl: &str) -> String {
    let os = match std::env::consts::OS {
        "macos" => "darwin",
        other => other,
    };
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    };
    format!("antigravity/hub/{version} (aidev_client; os_type={os}; arch={arch}; cl={cl})")
}

pub(super) fn client_identity() -> String {
    let (version, cl) = hub_build();
    identity_ua(version, cl)
}

pub(super) fn http_client() -> Result<reqwest::Client, String> {
    // Model discovery and inference share the hub protocol identity, and one
    // pooled client keeps connections warm across calls. No total request
    // timeout is set here: control-plane RPCs cap each request themselves, and
    // inference streams stay open so the engine-level idle/total stream budgets
    // govern them instead of an adapter-side deadline cutting them short.
    static CLIENT: std::sync::OnceLock<std::sync::Mutex<Option<(u64, reqwest::Client)>>> =
        std::sync::OnceLock::new();
    Ok(
        klaus_agent_core::provider::proxy_routing::cached_client_for_source(
            CLIENT.get_or_init(|| std::sync::Mutex::new(None)),
            "antigravity",
            |builder| {
                builder
                    .connect_timeout(std::time::Duration::from_secs(15))
                    .pool_idle_timeout(std::time::Duration::from_secs(30))
                    .redirect(reqwest::redirect::Policy::none())
                    .user_agent(client_identity())
            },
        ),
    )
}

pub(super) fn api_base() -> Result<String, String> {
    let base = std::env::var("KLAUS_ANTIGRAVITY_API_URL")
        .unwrap_or_else(|_| "https://daily-cloudcode-pa.googleapis.com".into());
    validate_endpoint(&base)?;
    Ok(base.trim_end_matches('/').to_string())
}

pub(super) async fn read_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, String> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err("antigravity_response_too_large".into());
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| "antigravity_response_interrupted")?;
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err("antigravity_response_too_large".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub(super) const STREAM_HEADER_TIMEOUT_MAX_ATTEMPTS: u32 = 10;
const DEFAULT_STREAM_RESPONSE_HEADER_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(120);
const EXTENDED_STREAM_RESPONSE_HEADER_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(180);

fn is_neon_model(model: &str) -> bool {
    model
        .split(['-', '_', '/', ':'])
        .any(|segment| segment.eq_ignore_ascii_case("neon"))
}

fn is_high_thinking_request(model: &str, base_request: &RuntimeJson) -> bool {
    if let Some(thinking_config) = base_request
        .get("generationConfig")
        .and_then(|config| config.get("thinkingConfig"))
    {
        if thinking_config
            .get("includeThoughts")
            .and_then(RuntimeJson::as_bool)
            == Some(false)
        {
            return false;
        }
        if let Some(level) = thinking_config
            .get("thinkingLevel")
            .and_then(RuntimeJson::as_string)
            .and_then(|value| value.try_to_utf8().ok())
        {
            if level.eq_ignore_ascii_case("HIGH")
                || level.eq_ignore_ascii_case("EXTRA_HIGH")
                || level.eq_ignore_ascii_case("XHIGH")
                || level.eq_ignore_ascii_case("MAX")
            {
                return true;
            }
            if level.eq_ignore_ascii_case("LOW")
                || level.eq_ignore_ascii_case("MEDIUM")
                || level.eq_ignore_ascii_case("MINIMAL")
            {
                return false;
            }
        }
    }

    let lower = model.trim().to_ascii_lowercase();
    lower.ends_with("-high") || lower.ends_with("-xhigh") || lower.ends_with("-max")
}

fn resolve_stream_response_header_timeout(
    model: &str,
    base_request: &RuntimeJson,
) -> std::time::Duration {
    if is_neon_model(model) || is_high_thinking_request(model, base_request) {
        EXTENDED_STREAM_RESPONSE_HEADER_TIMEOUT
    } else {
        DEFAULT_STREAM_RESPONSE_HEADER_TIMEOUT
    }
}

#[cfg(test)]
tokio::task_local! {
    static TEST_STREAM_RESPONSE_HEADER_TIMEOUT: std::time::Duration;
}

fn stream_response_header_timeout(model: &str, base_request: &RuntimeJson) -> std::time::Duration {
    #[cfg(test)]
    if let Ok(override_duration) = TEST_STREAM_RESPONSE_HEADER_TIMEOUT.try_with(|value| *value) {
        return override_duration;
    }
    resolve_stream_response_header_timeout(model, base_request)
}

fn has_explicit_quota_wording(
    lower: &str,
    status: Option<u16>,
    service_code: Option<&str>,
) -> bool {
    // Generic gRPC `RESOURCE_EXHAUSTED` gateway responses format their default
    // text as `"Resource has been exhausted (e.g. check quota)."`. Matching the
    // unordered words `"quota"` + `"exhaust"` hits that parenthetical hint and
    // turns transient upstream capacity throttling into a non-retryable quota
    // failure. Require an explicit allowance, daily-cap, billing, or credit
    // exhaustion phrase instead.
    if [
        "individual quota reached",
        "quota reached",
        "quota is exhausted",
        "quota has been exhausted",
        "quota exhausted",
        "quota exceeded",
        "exceeded your current quota",
        "insufficient quota",
        "allowance is exhausted",
        "allowance has been exhausted",
        "allowance exhausted",
        "allowance exceeded",
        "allowance reached",
        "insufficient allowance",
        "billing account",
        "spend cap",
        "spend limit",
        "generate_content_tokens_per_model_per_user",
    ]
    .iter()
    .any(|phrase| lower.contains(phrase))
    {
        return true;
    }
    if (status == Some(429) || service_code == Some("RESOURCE_EXHAUSTED"))
        && ["per day", "daily quota", "daily limit"]
            .iter()
            .any(|phrase| lower.contains(phrase))
    {
        return true;
    }
    ["credit balance", "credits"].iter().any(|word| {
        lower.contains(word)
            && (lower.contains("exhaust")
                || lower.contains("exceed")
                || lower.contains("insufficient")
                || lower.contains("reached")
                || lower.contains("too low"))
    })
}

const ERROR_TAGS: [&str; 20] = [
    "antigravity_model_access_denied",
    "antigravity_model_not_offered",
    "antigravity_model_unlisted",
    "antigravity_quota_exhausted",
    "antigravity_request_rejected",
    "antigravity_region_unsupported",
    "antigravity_account_disabled",
    "antigravity_account_restricted",
    "antigravity_verification_required",
    "antigravity_permission_denied",
    "antigravity_egress_unavailable",
    "antigravity_proxy_blocked",
    "antigravity_auth_required",
    "antigravity_login_expired",
    "antigravity_refresh_unavailable",
    "antigravity_not_signed_in",
    "antigravity_rate_limited",
    "antigravity_service_unavailable",
    "antigravity_response_timeout",
    "model_context_window_exceeded",
];

fn safe_machine_code(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn service_error(
    http_status: Option<u16>,
    bytes: &[u8],
    mut headers: std::collections::HashMap<String, String>,
) -> GeminiApiError {
    let parsed: Value = serde_json::from_slice(bytes).unwrap_or(Value::Null);
    let error = parsed.get("error").unwrap_or(&parsed);
    let status = http_status.or_else(|| {
        error
            .get("code")
            .and_then(Value::as_u64)
            .filter(|code| (100..600).contains(code))
            .map(|code| code as u16)
    });
    let service_code = error
        .get("status")
        .and_then(Value::as_str)
        .filter(|code| safe_machine_code(code));
    let reason: String = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("")
        .chars()
        .filter(|character| !character.is_control())
        .take(2048)
        .collect();
    let lower = reason.to_ascii_lowercase();
    let details: Vec<&Value> = error
        .get("details")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .take(16)
        .collect();
    let reasons: Vec<&str> = details
        .iter()
        .filter_map(|detail| detail.get("reason").and_then(Value::as_str))
        .collect();
    let context_overflow = status == Some(400)
        && lower.contains("input token count")
        && lower.contains("exceeds")
        && lower.contains("maximum");
    let explicit_rate = reasons.iter().any(|reason| {
        matches!(
            *reason,
            "RATE_LIMIT_EXCEEDED" | "REQUEST_RATE_LIMIT_EXCEEDED"
        )
    });
    let rate_wording = ["per minute", "per second", "requests per", "rate limit"]
        .iter()
        .any(|word| lower.contains(word));
    let explicit_quota = !explicit_rate
        && (status == Some(402)
            || reasons.iter().any(|reason| {
                matches!(
                    *reason,
                    "QUOTA_EXCEEDED"
                        | "QUOTA_EXHAUSTED"
                        | "GEMINI_ENTERPRISE_USER_QUOTA_EXHAUSTED"
                        | "CREDIT_BALANCE_EXHAUSTED"
                        | "INSUFFICIENT_CREDITS"
                        | "INSUFFICIENT_G1_CREDITS_BALANCE"
                        | "MONETIZATION_DENIED"
                        | "BILLING_ACCOUNT_SPEND_LIMIT_EXCEEDED"
                        | "PROJECT_SPEND_CAP_EXCEEDED"
                        | "TIER_SPEND_CAP_EXCEEDED"
                )
            })
            || (!rate_wording && has_explicit_quota_wording(&lower, status, service_code)));
    let auth_reason = reasons.iter().any(|reason| {
        matches!(
            *reason,
            "ACCESS_TOKEN_EXPIRED"
                | "ACCESS_TOKEN_INVALID"
                | "UNAUTHENTICATED"
                | "INSUFFICIENT_AUTHENTICATION_SCOPES"
        )
    });
    let model_access = reasons.iter().any(|reason| {
        matches!(
            *reason,
            "MODEL_ACCESS_DENIED"
                | "MODEL_NOT_ALLOWED"
                | "MODEL_NOT_ENTITLED"
                | "SUBSCRIPTION_REQUIRED"
        )
    }) || (!auth_reason
        && ([
            "access to this model",
            "access to the model",
            "model access",
            "use this model",
            "use the model",
            "model is not allowed",
            "model is not available",
            "model requires a subscription",
        ]
        .iter()
        .any(|word| lower.contains(word))
            || (lower.contains("model")
                && lower.contains("your account")
                && [
                    "not available",
                    "not enabled",
                    "not allowed",
                    "not entitled",
                ]
                .iter()
                .any(|word| lower.contains(word)))));
    // A region eligibility verdict rejects the request's egress location, not
    // its content: the localized sentence must point at the network path
    // instead of inviting the user to rewrite the message. The verdict flips
    // with the egress route (proxy or VPN up/down), so it arrives through the
    // same refusal shape as content rejections while needing its own wording.
    let region_unsupported = lower.contains("location is not supported")
        && matches!(
            service_code,
            Some("FAILED_PRECONDITION" | "PERMISSION_DENIED")
        );
    // An account-level ban is not a stale token. Re-login with the same Google
    // account cannot clear it, so it must not be reported as an auth refresh.
    let account_disabled = reasons.iter().any(|reason| {
        matches!(
            *reason,
            "ACCOUNT_DISABLED" | "ACCOUNT_SUSPENDED" | "USER_DISABLED" | "CONSUMER_SUSPENDED"
        )
    }) || [
        "account has been disabled",
        "account is disabled",
        "account has been suspended",
        "account is suspended",
        "banned from antigravity",
        "this service has been disabled in this account",
        "this service has been disabled for this account",
    ]
    .iter()
    .any(|phrase| lower.contains(phrase));
    // Eligibility restrictions do not establish that an account was banned.
    let account_restricted = reasons.iter().any(|reason| {
        matches!(
            *reason,
            "ACCOUNT_RESTRICTED" | "ACCOUNT_INELIGIBLE" | "USER_NOT_ELIGIBLE"
        )
    }) || [
        "not eligible to use antigravity",
        "antigravity is not available for this account",
    ]
    .iter()
    .any(|phrase| lower.contains(phrase));
    let validation_required = reasons.contains(&"VALIDATION_REQUIRED")
        || lower.contains("verify your account")
        || lower.contains("verification required");
    // Every outbound cloud request carries a non-empty Bearer token (an absent
    // local credential fails before the socket opens). A 401/UNAUTHENTICATED
    // response reporting that credentials are missing — or an internal stub
    // authentication drop after a multi-minute prefill — is an upstream proxy
    // hop failure rather than a rejected user sign-in, so it belongs with the
    // other retryable service capacity/routing faults.
    let upstream_hop_credential_drop = (status == Some(401)
        || service_code == Some("UNAUTHENTICATED"))
        && (lower.contains("missing required authentication credential")
            || reasons.contains(&"CREDENTIALS_MISSING")
            || lower.contains("extensible_stubs"));
    // Upstream capacity verdicts arrive shaped like ordinary refusals but clear
    // on their own, so the retry schedule can wait them out instead of failing
    // the turn fast. HTTP 408 is the service's own request-timeout verdict.
    let transient_overload = status == Some(408)
        || upstream_hop_credential_drop
        || matches!(
            service_code,
            Some(
                "PREFILL_QUEUE_OVERLOADED"
                    | "PREFILL_QUEUE_PREEMPTED"
                    | "DECODE_PREEMPTED"
                    | "TPU_EXECUTE_ERROR"
                    | "MODEL_CAPACITY_EXHAUSTED"
                    | "THROTTLED_TASK_LIMIT"
                    | "OVERLOADED_TOO_MANY_RETRIES_PER_REQUEST"
                    | "OVERLOADED_TOO_MANY_RETRIES_PER_STUB"
            )
        )
        || reasons.iter().any(|reason| {
            matches!(
                *reason,
                "PREFILL_QUEUE_OVERLOADED"
                    | "PREFILL_QUEUE_PREEMPTED"
                    | "DECODE_PREEMPTED"
                    | "TPU_EXECUTE_ERROR"
                    | "MODEL_CAPACITY_EXHAUSTED"
                    | "THROTTLED_TASK_LIMIT"
                    | "OVERLOADED_TOO_MANY_RETRIES_PER_REQUEST"
                    | "OVERLOADED_TOO_MANY_RETRIES_PER_STUB"
            )
        })
        || (!explicit_quota
            && [
                "overloaded prefill queue",
                "overloaded local recovery queue",
                "thread is cancelled before we get prefill results",
                "preempted out of decode queue",
                "tpu device returned error",
                "pony address resolution failed",
                "incomplete envelope: unexpected eof",
            ]
            .iter()
            .any(|phrase| lower.contains(phrase)));
    let tag = if context_overflow {
        "model_context_window_exceeded"
    } else if account_disabled {
        "antigravity_account_disabled"
    } else if region_unsupported {
        "antigravity_region_unsupported"
    } else if validation_required {
        "antigravity_verification_required"
    } else if !transient_overload
        && (status == Some(401) || service_code == Some("UNAUTHENTICATED") || auth_reason)
    {
        "antigravity_auth_required"
    } else if explicit_quota {
        "antigravity_quota_exhausted"
    } else if (status == Some(403) || service_code == Some("PERMISSION_DENIED")) && model_access {
        "antigravity_model_access_denied"
    } else if account_restricted {
        "antigravity_account_restricted"
    } else if status == Some(403) || service_code == Some("PERMISSION_DENIED") {
        "antigravity_permission_denied"
    } else if status.is_some_and(|status| status >= 500)
        || transient_overload
        || matches!(
            service_code,
            Some("UNAVAILABLE" | "INTERNAL" | "DEADLINE_EXCEEDED")
        )
    {
        "antigravity_service_unavailable"
    } else if explicit_rate || status == Some(429) || service_code == Some("RESOURCE_EXHAUSTED") {
        "antigravity_rate_limited"
    } else {
        "antigravity_request_rejected"
    };
    for detail in details {
        if let Some(seconds) = detail
            .get("retryDelay")
            .and_then(Value::as_str)
            .and_then(|delay| delay.strip_suffix('s'))
            .and_then(|delay| delay.parse::<f64>().ok())
            .filter(|delay| delay.is_finite() && *delay >= 0.0 && *delay <= 86400.0)
        {
            headers
                .entry("retry-after".into())
                .or_insert_with(|| seconds.to_string());
        }
    }
    if let Some(request_id) = error
        .get("requestId")
        .or_else(|| parsed.get("requestId"))
        .and_then(Value::as_str)
        .filter(|id| {
            safe_machine_code(id)
                || (id.len() <= 128
                    && id
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'))
        })
    {
        headers
            .entry("x-request-id".into())
            .or_insert_with(|| request_id.to_string());
    }
    // Do not forward arbitrary body fields, prompts, or agent configuration.
    let reason = if context_overflow {
        "context window exceeded"
    } else {
        &reason
    };
    GeminiApiError {
        status,
        message: match (service_code, reason.is_empty()) {
            (Some(code), false) => format!("{tag} [{code}]: {reason}"),
            (Some(code), true) => format!("{tag} [{code}]"),
            (None, false) => format!("{tag}: {reason}"),
            (None, true) => tag.into(),
        },
        headers: Some(headers),
    }
}

fn error_details(error: &GeminiApiError) -> RawProviderError {
    let code = ERROR_TAGS.into_iter().find(|tag| {
        error.message == *tag
            || error
                .message
                .strip_prefix(tag)
                .is_some_and(|suffix| suffix.starts_with(":") || suffix.starts_with(" ["))
    });
    let error_type = code
        .and_then(|code| error.message.strip_prefix(code))
        .and_then(|suffix| suffix.strip_prefix(" ["))
        .and_then(|suffix| suffix.split_once(']'))
        .map(|(code, _)| code)
        .filter(|code| safe_machine_code(code));
    // Preserve the localized key while exposing a transport signal understood
    // by the engine's bounded stream recovery. Local refusals remain terminal.
    let message = match (error.status, error.message.as_str()) {
        (None, "antigravity_stream_incomplete") => format!(
            "{}: network stream ended before its terminal event",
            error.message
        ),
        (None, "antigravity_stream_interrupted") => format!(
            "{}: network stream interrupted while reading response",
            error.message
        ),
        // A transport failure below produced no response bytes, so no output or
        // tool side effect was consumed: it re-enters the engine retry schedule
        // with network semantics, and the stage label stays as a URL-free
        // diagnostic.
        (None, "antigravity_transport_unavailable (connect)") => format!(
            "{}: network connection failed before the request was delivered",
            error.message
        ),
        (None, "antigravity_transport_unavailable (sent)") => format!(
            "{}: network transport failed while awaiting the first response byte",
            error.message
        ),
        (None, "antigravity_response_timeout") => format!(
            "{}: timed out awaiting initial stream response headers",
            error.message
        ),
        _ => error.message.clone(),
    };
    RawProviderError {
        status: error.status,
        message,
        code: code.map(str::to_string),
        error_type: error_type.map(str::to_string),
        headers: error.headers.clone().unwrap_or_default(),
        ..Default::default()
    }
}

async fn read_refusal_body(
    response: reqwest::Response,
    generation: Option<&str>,
    signal: &AbortSignal,
) -> Result<Vec<u8>, GeminiApiError> {
    let read = read_body(response, 64 * 1024);
    tokio::pin!(read);
    let bytes = loop {
        tokio::select! {
            _ = signal.cancelled() => return Err(api_error("antigravity_request_cancelled")),
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                if generation.is_some_and(|generation| !auth::is_current(generation)) {
                    return Err(api_error("antigravity_credential_changed"));
                }
            },
            result = &mut read => break result.unwrap_or_default(),
        }
    };
    if generation.is_some_and(|generation| !auth::is_current(generation)) {
        return Err(api_error("antigravity_credential_changed"));
    }
    Ok(bytes)
}

/// Where a transport failure happened. Only `Connect` proves the request
/// bytes never left the client, so it is the only stage a bounded replay may
/// trust: a failure after upload may already have reached the service, and
/// replaying it could duplicate an inference generation or a quota charge.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TransportStage {
    Connect,
    Sent,
}

impl TransportStage {
    /// Safe diagnostic suffix: names the stage without echoing the URL.
    fn label(self) -> &'static str {
        match self {
            TransportStage::Connect => "connect",
            TransportStage::Sent => "sent",
        }
    }
}

fn transport_error(stage: TransportStage) -> GeminiApiError {
    api_error(format!(
        "antigravity_transport_unavailable ({})",
        stage.label()
    ))
}

fn map_refresh_failure(refresh_err: String, original: GeminiApiError) -> GeminiApiError {
    match refresh_err.as_str() {
        "antigravity_login_expired"
        | "antigravity_refresh_unavailable"
        | "antigravity_credential_changed"
        | "antigravity_not_signed_in" => api_error(refresh_err),
        _ => original,
    }
}

/// Replays the request once on a connect-stage transport failure — the one
/// stage that proves the request bytes never reached the service — and renews
/// the OAuth access token once on a service authentication refusal when the
/// stored credential was invalidated ahead of its local expiry timestamp.
/// Post-upload transport failures surface immediately so an inference request
/// is never duplicated, and the stage stays in the error message as a URL-free
/// diagnostic so callers can classify the network verdict correctly.
async fn send(
    method: &str,
    body: Option<Vec<u8>>,
    generation: Option<&str>,
    signal: &AbortSignal,
    extra_headers: Vec<(String, String)>,
    header_timeout: Option<std::time::Duration>,
) -> Result<reqwest::Response, GeminiApiError> {
    let first = send_once(
        method,
        body.clone(),
        generation,
        signal,
        extra_headers.clone(),
        header_timeout,
    )
    .await;
    let Err((error, used_token)) = first else {
        return first.map(|(response, _)| response).map_err(|(err, _)| err);
    };
    let replayable =
        error.status.is_none() && error.message == transport_error(TransportStage::Connect).message;
    if replayable {
        return tokio::select! {
            _ = signal.cancelled() => Err(api_error("antigravity_request_cancelled")),
            _ = tokio::time::sleep(std::time::Duration::from_millis(800)) => {
                send_once(method, body, generation, signal, extra_headers, header_timeout)
                    .await
                    .map(|(response, _)| response)
                    .map_err(|(err, _)| err)
            }
        };
    }
    if let Some(generation) = generation {
        if is_auth_refusal_message(&error.message) && !signal.is_cancelled() {
            return match auth::force_refresh(generation, used_token.as_deref()).await {
                Ok(_) => send_once(
                    method,
                    body,
                    Some(generation),
                    signal,
                    extra_headers,
                    header_timeout,
                )
                .await
                .map(|(response, _)| response)
                .map_err(|(err, _)| err),
                Err(refresh_err) => Err(map_refresh_failure(refresh_err, error)),
            };
        }
    }
    Err(error)
}

async fn send_once(
    method: &str,
    body: Option<Vec<u8>>,
    generation: Option<&str>,
    signal: &AbortSignal,
    extra_headers: Vec<(String, String)>,
    header_timeout: Option<std::time::Duration>,
) -> Result<(reqwest::Response, String), (GeminiApiError, Option<String>)> {
    ensure_identity().await;
    let credential = auth::credential(generation)
        .await
        .map_err(|err| (api_error(err), None))?;
    let used_token = credential.access_token;
    let base = api_base().map_err(|err| (api_error(err), Some(used_token.clone())))?;
    let suffix = if method == "streamGenerateContent" {
        "?alt=sse"
    } else {
        ""
    };
    let url = format!("{base}/v1internal:{method}{suffix}");
    let (url, egress_headers) = super::egress::route(&url, generation)
        .map_err(|err| (api_error(err), Some(used_token.clone())))?;
    let http = http_client().map_err(|err| (api_error(err), Some(used_token.clone())))?;
    let mut request = match &body {
        Some(bytes) => http
            .post(url)
            .header("content-type", "application/json")
            .body(bytes.clone()),
        None => http.get(url),
    };
    if method != "streamGenerateContent" {
        // Control-plane RPCs stay bounded. The inference stream carries no
        // adapter-side total deadline: engine-level idle/total stream budgets
        // own it, and a long prefill or generation must not be cut short here.
        request = request.timeout(std::time::Duration::from_secs(180));
    }
    for (name, value) in extra_headers.into_iter().chain(egress_headers) {
        if name.eq_ignore_ascii_case("authorization") || name.eq_ignore_ascii_case("host") {
            continue;
        }
        request = request.header(name, value);
    }
    request = request.bearer_auth(&used_token);
    let wire_request = (method == "streamGenerateContent")
        .then(|| {
            body.as_deref()
                .map(|bytes| super::cache_diagnostics::WireRequest::record(bytes, generation))
        })
        .flatten();
    let mut wire_send = super::cache_diagnostics::WireSend::new(wire_request.clone());
    let send_started_ms = chrono::Utc::now().timestamp_millis();
    let send_future = async {
        if method == "streamGenerateContent" {
            let timeout = header_timeout.unwrap_or(DEFAULT_STREAM_RESPONSE_HEADER_TIMEOUT);
            match tokio::time::timeout(timeout, request.send()).await {
                Ok(result) => Ok(result),
                Err(_) => Err(()),
            }
        } else {
            Ok(request.send().await)
        }
    };
    let mut response = tokio::select! {
        _ = signal.cancelled() => {
            wire_send.outcome("cancelled", None);
            return Err((api_error("antigravity_request_cancelled"), Some(used_token)));
        },
        outcome = send_future => match outcome {
            Err(()) => {
                wire_send.outcome("header_timeout", None);
                if should_reset_pool_on_header_timeout(generation, send_started_ms) {
                    super::egress::reset_pool(generation).await;
                }
                return Err((api_error("antigravity_response_timeout"), Some(used_token)));
            }
            Ok(Ok(response)) => response,
            // A connect error is the only reqwest stage that proves the
            // request was never uploaded; every other transport failure is
            // treated as possibly delivered and must not be replayed.
            Ok(Err(error)) => {
                let stage = if error.is_connect() {
                    super::egress::invalidate();
                    TransportStage::Connect
                } else {
                    TransportStage::Sent
                };
                wire_send.outcome(match stage {
                    TransportStage::Connect => "connect_error",
                    TransportStage::Sent => "transport_error",
                }, None);
                return Err((transport_error(stage), Some(used_token)));
            }
        },
    };
    let response_status = Some(response.status().as_u16());
    record_upstream_activity(generation);
    wire_send.outcome("response_started", response_status);
    if let Some(diagnostics) = wire_request {
        response.extensions_mut().insert(diagnostics);
    }
    if generation.is_some_and(|generation| !auth::is_current(generation)) {
        wire_send.outcome("credential_changed", response_status);
        return Err((
            api_error("antigravity_credential_changed"),
            Some(used_token),
        ));
    }
    if !response.status().is_success() {
        wire_send.outcome("http_error", response_status);
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.to_string(), value.to_string()))
            })
            .collect();
        let bytes = read_refusal_body(response, generation, signal)
            .await
            .map_err(|err| (err, Some(used_token.clone())))?;
        let error = service_error(Some(status), &bytes, headers);
        if has_tag_prefix(&error.message, "antigravity_account_disabled") {
            if let Some(gen) = generation {
                auth::mark_generation_disabled(gen);
                super::egress::reset_pool(Some(gen)).await;
            }
        }
        return Err((error, Some(used_token)));
    }
    Ok((response, used_token))
}

pub(super) async fn rpc(
    method: &str,
    body: Value,
    generation: Option<&str>,
    signal: &AbortSignal,
) -> Result<Value, String> {
    let bytes = serde_json::to_vec(&body).map_err(|_| "antigravity_request_invalid")?;
    send_json(method, Some(bytes), generation, signal).await
}

/// Body-less GET variant for the catalog-adjacent surfaces the hub client
/// reads without a request payload.
pub(super) async fn rpc_get(
    method: &str,
    generation: Option<&str>,
    signal: &AbortSignal,
) -> Result<Value, String> {
    send_json(method, None, generation, signal).await
}

async fn send_json(
    method: &str,
    body: Option<Vec<u8>>,
    generation: Option<&str>,
    signal: &AbortSignal,
) -> Result<Value, String> {
    let response = send(method, body, generation, signal, Vec::new(), None)
        .await
        .map_err(|e| e.message)?;
    let bytes = tokio::select! {
        _ = signal.cancelled() => return Err("antigravity_request_cancelled".into()),
        result = read_body(response,MAX_BODY_BYTES) => result?,
    };
    let result: Value =
        serde_json::from_slice(&bytes).map_err(|_| "antigravity_response_invalid")?;
    if let Some(generation) = generation {
        super::record_credits(generation, &result);
    }
    Ok(result)
}

/// Derive the stable 64-bit signed FNV-1a decimal session identifier stamped on
/// every `GenerateContent` inner request for a conversation.
pub(super) fn compute_session_id(conversation_id: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in conversation_id.as_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    (hash as i64).to_string()
}

/// Format the scoped request identifier carried by the outer protocol envelope.
pub(super) fn compute_request_id(
    request_type: &str,
    conversation_id: Option<&str>,
    step: Option<usize>,
) -> String {
    let kind = if request_type.trim().is_empty() {
        "agent"
    } else {
        request_type.trim()
    };
    if let Some(conv_id) = conversation_id.filter(|id| !id.trim().is_empty()) {
        let now_ms = chrono::Utc::now().timestamp_millis().max(0);
        let step_idx = step.unwrap_or(0);
        format!("{kind}/{now_ms}/{conv_id}/{step_idx}")
    } else {
        format!("{kind}/{}", uuid::Uuid::new_v4())
    }
}

pub(super) fn envelope_with_context(
    project: &str,
    model: &str,
    request: Value,
    request_type: &str,
    conversation_id: Option<&str>,
    step: Option<usize>,
) -> Value {
    json!({
        "project": project,
        "model": model,
        "requestId": compute_request_id(request_type, conversation_id, step),
        "userAgent": "antigravity",
        "requestType": request_type,
        "request": request,
    })
}

fn api_error(message: impl Into<String>) -> GeminiApiError {
    GeminiApiError {
        status: None,
        message: message.into(),
        headers: None,
    }
}

fn is_not_found(error: &GeminiApiError) -> bool {
    error.status == Some(404) && error.message.contains("[NOT_FOUND]")
}

fn retag(error: GeminiApiError, tag: &str) -> GeminiApiError {
    let mut error = error;
    for known in ERROR_TAGS {
        if let Some(suffix) = error.message.strip_prefix(known) {
            error.message = format!("{tag}{suffix}");
            return error;
        }
    }
    error
}

/// A NOT_FOUND refusal that survives a fresh project resolution is read against
/// the live account catalog only: a model the service listed before and no
/// longer lists is an entitlement verdict, while an identity the live catalog
/// never carried is a stale selection the picker must re-resolve, not an
/// account limitation. The hardcoded known-model inventory must not count as
/// listing, or every stale identity would read as entitled.
async fn not_offered_or_original(
    generation: &str,
    model: &str,
    error: GeminiApiError,
) -> GeminiApiError {
    let was_listed = super::cached_payload(generation).is_some_and(|cached| {
        cached
            .payload
            .get("models")
            .and_then(|models| models.get(model))
            .is_some()
    });
    let listed_now = match super::refresh_catalog(generation).await {
        Ok(payload) => payload
            .get("models")
            .and_then(|models| models.get(model))
            .is_some(),
        Err(_) => return error,
    };
    if listed_now {
        return error;
    }
    retag(
        error,
        if was_listed {
            "antigravity_model_not_offered"
        } else {
            "antigravity_model_unlisted"
        },
    )
}

const DEFAULT_ROTATION_COOLDOWN_MS: u64 = 1_200;
const SESSION_LEASE_TTL_MS: i64 = 30 * 60 * 1000;
const MAX_RECORDED_SIGNATURES: usize = 4096;
const SKIP_SIGNATURE_VALIDATOR: &str = "skip_thought_signature_validator";

struct SessionLease {
    generation: String,
    last_active_ms: i64,
    manual_switch_epoch: u64,
}

struct ConversationSegment {
    generation: String,
    segment: u64,
    first_step: usize,
}

#[derive(Default)]
struct AccountPoolRouting {
    in_flight: std::collections::HashMap<String, usize>,
    last_upstream_activity_ms: std::collections::HashMap<String, i64>,
    leases: std::collections::HashMap<String, SessionLease>,
    conversation_segments: std::collections::HashMap<String, ConversationSegment>,
    conversation_last_generation: std::collections::HashMap<String, String>,
    signature_generations: std::collections::HashMap<u64, String>,
}

fn fnv1a_u64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn base_conversation_key(conversation_id: &str) -> &str {
    let without_sub = conversation_id
        .split_once(":sub:")
        .map_or(conversation_id, |(base, _)| base);
    without_sub
        .split_once(":readonly:")
        .map_or(without_sub, |(base, _)| base)
}

fn derive_isolated_conversation_id(
    conversation_id: &str,
    generation: &str,
    segment: u64,
) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"antigravity-conv-segment\0");
    hasher.update(conversation_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(generation.as_bytes());
    hasher.update(b"\0");
    hasher.update(segment.to_le_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// Derive the isolated `(wire_conversation_id, wire_step, wire_session_id)` tuple
/// for `(conversation_id, generation, step)`.
///
/// Conversations that stay on their initial account (`segment == 0`) preserve the
/// exact original `conversation_id`, `step`, and `compute_session_id(conversation_id)`.
/// Any automatic failover or manual account switch advances `segment`, derives a
/// fresh UUID v4 `wire_conversation_id` and matching `sessionId`, and resets
/// `wire_step` to `0` so two accounts never share upstream session or request IDs.
pub(super) fn wire_conversation_context(
    conversation_id: &str,
    generation: &str,
    step: usize,
) -> (String, usize, String) {
    if generation.is_empty() || conversation_id.is_empty() {
        return (
            conversation_id.to_string(),
            step,
            compute_session_id(conversation_id),
        );
    }
    let base_key = base_conversation_key(conversation_id);
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    if state.conversation_segments.len() > MAX_RECORDED_SIGNATURES
        && !state.conversation_segments.contains_key(base_key)
    {
        let live = auth::generations();
        state
            .conversation_segments
            .retain(|_, seg| live.contains(&seg.generation));
        if state.conversation_segments.len() > MAX_RECORDED_SIGNATURES {
            state.conversation_segments.clear();
        }
    }
    let entry = state
        .conversation_segments
        .entry(base_key.to_string())
        .or_insert_with(|| ConversationSegment {
            generation: generation.to_string(),
            segment: 0,
            first_step: step,
        });
    if entry.generation != generation {
        entry.generation = generation.to_string();
        entry.segment = entry.segment.saturating_add(1);
        entry.first_step = step;
    }
    let (wire_conv_id, wire_step) = if entry.segment == 0 {
        (conversation_id.to_string(), step)
    } else {
        (
            derive_isolated_conversation_id(conversation_id, generation, entry.segment),
            step.saturating_sub(entry.first_step),
        )
    };
    let wire_session_id = compute_session_id(&wire_conv_id);
    (wire_conv_id, wire_step, wire_session_id)
}

fn record_response_signatures(generation: &str, response: &GenerateContentResponse) {
    if generation.is_empty() {
        return;
    }
    let Some(candidates) = response.candidates.as_ref() else {
        return;
    };
    let mut hashes = Vec::new();
    for cand in candidates {
        let Some(content) = cand.content.as_ref() else {
            continue;
        };
        for part in &content.parts {
            if let Some(sig) = part
                .thought_signature
                .as_ref()
                .and_then(|s| s.try_to_utf8().ok())
                .filter(|s| !s.is_empty() && s != SKIP_SIGNATURE_VALIDATOR)
            {
                hashes.push(fnv1a_u64(sig.as_bytes()));
            }
        }
    }
    if hashes.is_empty() {
        return;
    }
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    if state
        .signature_generations
        .len()
        .saturating_add(hashes.len())
        > MAX_RECORDED_SIGNATURES
    {
        let live = auth::generations();
        state
            .signature_generations
            .retain(|_, owner| live.contains(owner));
        if state
            .signature_generations
            .len()
            .saturating_add(hashes.len())
            > MAX_RECORDED_SIGNATURES
        {
            state.signature_generations.clear();
        }
    }
    for hash in hashes {
        state
            .signature_generations
            .insert(hash, generation.to_string());
    }
}

/// Strip foreign-account `thoughtSignature` and signed `thought` blocks when an
/// existing conversation continues after a manual account switch, while leaving
/// same-account requests byte-identical.
fn isolate_foreign_account_signatures(
    conversation_id: &str,
    generation: &str,
    request: &mut RuntimeJson,
) {
    if generation.is_empty() {
        return;
    }
    let base_key = base_conversation_key(conversation_id);
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    let previous = state
        .conversation_last_generation
        .insert(base_key.to_string(), generation.to_string());

    let Some(contents) = request
        .as_object_mut()
        .and_then(|root| root.get_mut("contents"))
        .and_then(RuntimeJson::as_array_mut)
    else {
        return;
    };

    if let Some(prev_gen) = previous.as_deref().filter(|prev| *prev != generation) {
        for content in contents.iter() {
            let Some(parts) = content.get("parts").and_then(RuntimeJson::as_array) else {
                continue;
            };
            for part in parts {
                if let Some(sig) = part
                    .get("thoughtSignature")
                    .and_then(RuntimeJson::as_string)
                    .and_then(|s| s.try_to_utf8().ok())
                    .filter(|s| !s.is_empty() && s != SKIP_SIGNATURE_VALIDATOR)
                {
                    state
                        .signature_generations
                        .entry(fnv1a_u64(sig.as_bytes()))
                        .or_insert_with(|| prev_gen.to_string());
                }
            }
        }
    }

    if state.signature_generations.is_empty() {
        return;
    }

    for content in contents.iter_mut() {
        let Some(content_obj) = content.as_object_mut() else {
            continue;
        };
        if content_obj
            .get("role")
            .and_then(RuntimeJson::as_string)
            .is_none_or(|role| role != "model")
        {
            continue;
        }
        let Some(parts) = content_obj
            .get_mut("parts")
            .and_then(RuntimeJson::as_array_mut)
        else {
            continue;
        };
        let has_foreign_sig = parts.iter().any(|part| {
            part.get("thoughtSignature")
                .and_then(RuntimeJson::as_string)
                .and_then(|s| s.try_to_utf8().ok())
                .filter(|s| !s.is_empty() && s != SKIP_SIGNATURE_VALIDATOR)
                .and_then(|sig| state.signature_generations.get(&fnv1a_u64(sig.as_bytes())))
                .is_some_and(|owner| owner != generation)
        });
        if !has_foreign_sig {
            continue;
        }
        let has_non_thought_part = parts.iter().any(|part| {
            part.get("functionCall").is_some()
                || part.get("functionResponse").is_some()
                || part.get("inlineData").is_some()
                || (part.get("thought").and_then(RuntimeJson::as_bool) != Some(true)
                    && part
                        .get("text")
                        .and_then(RuntimeJson::as_string)
                        .is_some_and(|t| !t.is_empty()))
        });
        if has_non_thought_part {
            parts.retain(|part| {
                !(part.get("thought").and_then(RuntimeJson::as_bool) == Some(true)
                    && part.get("functionCall").is_none())
            });
            let mut marked_first_call = false;
            for part in parts.iter_mut() {
                let Some(part_obj) = part.as_object_mut() else {
                    continue;
                };
                if !marked_first_call && part_obj.get("functionCall").is_some() {
                    marked_first_call = true;
                    part_obj.insert(
                        "thoughtSignature",
                        RuntimeJson::String(RuntimeString::from(SKIP_SIGNATURE_VALIDATOR)),
                    );
                } else {
                    part_obj.remove("thoughtSignature");
                    if part_obj.get("thought").and_then(RuntimeJson::as_bool) == Some(true) {
                        part_obj.remove("thought");
                    }
                }
            }
        } else {
            let combined = parts
                .iter()
                .filter_map(|part| part.get("text").and_then(RuntimeJson::as_string))
                .filter(|t| !t.is_empty())
                .fold(RuntimeString::default(), |acc, t| acc.concat(t));
            let fallback = if combined.is_empty() {
                RuntimeString::from(" ")
            } else {
                combined
            };
            parts.clear();
            let mut plain = klaus_agent_core::runtime_values::RuntimeObject::default();
            plain.insert("text", RuntimeJson::String(fallback));
            parts.push(RuntimeJson::Object(plain));
        }
    }
}

fn record_upstream_activity(generation: Option<&str>) {
    let Some(generation) = generation.filter(|value| !value.is_empty()) else {
        return;
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    state
        .last_upstream_activity_ms
        .insert(generation.to_string(), now_ms);
}

/// Only evict the relay's shared account transport when no sibling stream is
/// active on the same account and no upstream bytes have arrived since this
/// request started. Otherwise a single slow prefill would tear down healthy
/// HTTP/2 connections and sticky cache routing for every other open session.
fn should_reset_pool_on_header_timeout(generation: Option<&str>, send_started_ms: i64) -> bool {
    let Some(generation) = generation.filter(|value| !value.is_empty()) else {
        return true;
    };
    let state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    if state.in_flight.get(generation).copied().unwrap_or(0) > 1 {
        return false;
    }
    if state
        .last_upstream_activity_ms
        .get(generation)
        .copied()
        .is_some_and(|ts| ts >= send_started_ms)
    {
        return false;
    }
    true
}

fn pool_routing() -> &'static std::sync::Mutex<AccountPoolRouting> {
    static ROUTING: std::sync::OnceLock<std::sync::Mutex<AccountPoolRouting>> =
        std::sync::OnceLock::new();
    ROUTING.get_or_init(|| std::sync::Mutex::new(AccountPoolRouting::default()))
}

pub(super) fn clear_session_leases() {
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    state.leases.clear();
    state.conversation_segments.clear();
    state.conversation_last_generation.clear();
    state.signature_generations.clear();
}

pub(super) fn switch_session_leases(generation: &str, epoch: u64) {
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    for lease in state.leases.values_mut() {
        lease.generation = generation.to_string();
        lease.manual_switch_epoch = epoch;
    }
}

pub(super) fn prune_session_leases(generation: &str) {
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    state.in_flight.remove(generation);
    state.last_upstream_activity_ms.remove(generation);
    state
        .leases
        .retain(|_, lease| lease.generation != generation);
    state
        .signature_generations
        .retain(|_, owner| owner != generation);
}

struct ActiveGenerationGuard {
    generation: String,
}

impl Drop for ActiveGenerationGuard {
    fn drop(&mut self) {
        let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
        if let Some(count) = state.in_flight.get_mut(&self.generation) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                state.in_flight.remove(&self.generation);
            }
        }
    }
}

fn enter_active_generation(generation: &str) -> ActiveGenerationGuard {
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    *state.in_flight.entry(generation.to_string()).or_insert(0) += 1;
    ActiveGenerationGuard {
        generation: generation.to_string(),
    }
}

fn select_pooled_generation(
    session_key: Option<&str>,
    model: Option<&str>,
    epoch: u64,
) -> Option<String> {
    let usable = auth::usable_generations();
    if usable.is_empty() {
        return auth::generation();
    }
    // Evaluate model suitability strictly outside `pool_routing()` to avoid
    // nested locks and keep routing completely memory-only.
    let (fresh_omitted, stale_omitted) = super::partition_model_suitability(&usable, model);
    let pick_usable = |candidates: &[String]| -> Option<String> {
        candidates
            .iter()
            .find(|gen| !fresh_omitted.contains(gen) && !stale_omitted.contains(gen))
            .or_else(|| candidates.iter().find(|gen| !fresh_omitted.contains(gen)))
            .or_else(|| candidates.first())
            .cloned()
    };
    let eligible_exists = usable
        .iter()
        .any(|gen| !fresh_omitted.contains(gen) && !stale_omitted.contains(gen));
    let non_fresh_omitted_exists = usable.iter().any(|gen| !fresh_omitted.contains(gen));
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    if auth::manual_switch_epoch() != epoch {
        return auth::generation();
    }
    state.leases.retain(|_, lease| {
        lease.manual_switch_epoch == epoch
            && now_ms.saturating_sub(lease.last_active_ms) <= SESSION_LEASE_TTL_MS
            && usable.contains(&lease.generation)
            && !auth::is_generation_disabled(&lease.generation)
    });
    let Some(key) = session_key.filter(|k| !k.is_empty()) else {
        return pick_usable(&usable);
    };
    if let Some(existing) = state.leases.get_mut(key) {
        let lease_unsuitable = (fresh_omitted.contains(&existing.generation)
            && non_fresh_omitted_exists)
            || (stale_omitted.contains(&existing.generation) && eligible_exists);
        if !lease_unsuitable {
            existing.last_active_ms = now_ms;
            return Some(existing.generation.clone());
        }
        state.leases.remove(key);
    }
    let chosen = pick_usable(&usable)?;
    state.leases.insert(
        key.to_string(),
        SessionLease {
            generation: chosen.clone(),
            last_active_ms: now_ms,
            manual_switch_epoch: epoch,
        },
    );
    Some(chosen)
}

fn evict_session_lease(session_key: Option<&str>, failed_generation: &str, epoch: u64) {
    let Some(key) = session_key.filter(|k| !k.is_empty()) else {
        return;
    };
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    if auth::manual_switch_epoch() != epoch {
        return;
    }
    if state
        .leases
        .get(key)
        .is_some_and(|lease| lease.generation == failed_generation)
    {
        state.leases.remove(key);
    }
}

fn rebind_session_lease(session_key: Option<&str>, generation: &str, epoch: u64) {
    let Some(key) = session_key.filter(|k| !k.is_empty()) else {
        return;
    };
    let now_ms = chrono::Utc::now().timestamp_millis();
    let mut state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
    // An older in-flight request must not undo an explicit account selection.
    if auth::manual_switch_epoch() != epoch {
        return;
    }
    state.leases.insert(
        key.to_string(),
        SessionLease {
            generation: generation.to_string(),
            last_active_ms: now_ms,
            manual_switch_epoch: epoch,
        },
    );
}

pub(super) async fn wait_rotation_cooldown(signal: &AbortSignal) -> Result<(), &'static str> {
    let base_ms = std::env::var("KLAUS_ANTIGRAVITY_ROTATION_COOLDOWN_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_ROTATION_COOLDOWN_MS);
    if base_ms == 0 {
        return if signal.is_cancelled() {
            Err("antigravity_request_cancelled")
        } else {
            Ok(())
        };
    }
    let jitter_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::from(d.subsec_nanos()) % (base_ms / 3).max(1))
        .unwrap_or(0);
    tokio::select! {
        _ = signal.cancelled() => Err("antigravity_request_cancelled"),
        _ = tokio::time::sleep(std::time::Duration::from_millis(base_ms + jitter_ms)) => Ok(()),
    }
}

#[derive(Clone)]
pub(super) struct CloudSessionContext {
    pub conversation_id: String,
    pub step_counter: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Clone, Default)]
pub(super) struct CloudClient {
    pub generation: String,
    pub session: Option<CloudSessionContext>,
}

impl CloudClient {
    pub(super) fn pooled(conversation_id: String) -> Self {
        Self {
            generation: String::new(),
            session: Some(CloudSessionContext {
                conversation_id,
                step_counter: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }),
        }
    }

    fn sticky_session_key(&self) -> Option<&str> {
        self.session
            .as_ref()
            .map(|ctx| ctx.conversation_id.as_str())
    }

    fn next_conversation_step(&self) -> (String, usize) {
        if let Some(ctx) = &self.session {
            let step = ctx
                .step_counter
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            (ctx.conversation_id.clone(), step)
        } else {
            (uuid::Uuid::new_v4().to_string(), 0)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum FinishReasonKind {
    #[default]
    Unspecified,
    Continuation,
    MaxTokens,
    OtherTerminal,
}

struct DecodedCloudFrame {
    response: GenerateContentResponse,
    continuation_token: Option<RuntimeString>,
    finish_reason_kind: FinishReasonKind,
    prompt_feedback_blocked: bool,
}

fn classify_finish_reason_value(
    value: Option<&RuntimeJson>,
) -> (FinishReasonKind, Option<Option<&'static str>>) {
    let Some(value) = value else {
        return (FinishReasonKind::Unspecified, None);
    };
    if let Some(reason) = value.as_string() {
        if reason.is_empty() || reason == "FINISH_REASON_UNSPECIFIED" {
            (FinishReasonKind::Unspecified, None)
        } else if reason == "FINISH_REASON_CONTINUATION" || reason == "CONTINUATION" {
            (
                FinishReasonKind::Continuation,
                Some(Some("FINISH_REASON_CONTINUATION")),
            )
        } else if reason == "MAX_TOKENS" || reason == "FINISH_REASON_MAX_DECODED_TOKENS" {
            (FinishReasonKind::MaxTokens, Some(Some("MAX_TOKENS")))
        } else if reason == "STOP"
            || reason == "FINISH_REASON_STOP"
            || reason == "FINISH_REASON_NATURAL_STOP"
        {
            (FinishReasonKind::OtherTerminal, Some(Some("STOP")))
        } else {
            (FinishReasonKind::OtherTerminal, None)
        }
    } else if let Some(number) = value.as_i64() {
        match number {
            0 => (FinishReasonKind::Unspecified, Some(None)),
            1 => (FinishReasonKind::OtherTerminal, Some(Some("STOP"))),
            2 => (FinishReasonKind::MaxTokens, Some(Some("MAX_TOKENS"))),
            3 => (FinishReasonKind::OtherTerminal, Some(Some("SAFETY"))),
            4 => (FinishReasonKind::OtherTerminal, Some(Some("RECITATION"))),
            6 => (FinishReasonKind::OtherTerminal, Some(Some("BLOCKLIST"))),
            7 => (
                FinishReasonKind::OtherTerminal,
                Some(Some("PROHIBITED_CONTENT")),
            ),
            8 => (FinishReasonKind::OtherTerminal, Some(Some("SPII"))),
            9 => (
                FinishReasonKind::OtherTerminal,
                Some(Some("MALFORMED_FUNCTION_CALL")),
            ),
            10 => (FinishReasonKind::OtherTerminal, Some(Some("IMAGE_SAFETY"))),
            18 => (
                FinishReasonKind::Continuation,
                Some(Some("FINISH_REASON_CONTINUATION")),
            ),
            _ => (FinishReasonKind::OtherTerminal, Some(Some("OTHER"))),
        }
    } else {
        (FinishReasonKind::OtherTerminal, None)
    }
}

#[cfg(test)]
fn decode_raw_frame(
    bytes: &[u8],
    generation: Option<&str>,
) -> Result<DecodedCloudFrame, GeminiApiError> {
    decode_raw_frame_observed(bytes, generation, None)
}

fn decode_raw_frame_observed(
    bytes: &[u8],
    generation: Option<&str>,
    diagnostics: Option<&mut super::cache_diagnostics::WireResponse>,
) -> Result<DecodedCloudFrame, GeminiApiError> {
    let payload = runtime_json::parse(&RuntimeString::from(
        String::from_utf8_lossy(bytes).as_ref(),
    ))
    .map_err(|_| api_error("antigravity_stream_invalid"))?;
    if let Some(diagnostics) = diagnostics {
        diagnostics.observe(&super::cache_diagnostics::RawUsage::of(
            payload.get("response").unwrap_or(&payload),
        ));
    }
    if payload.get("error").is_some()
        || (payload.get("code").is_some()
            && payload.get("status").is_some()
            && payload.get("message").is_some())
    {
        let error = service_error(None, bytes, Default::default());
        if has_tag_prefix(&error.message, "antigravity_account_disabled") {
            if let Some(gen) = generation {
                auth::mark_generation_disabled(gen);
            }
        }
        return Err(error);
    }
    if let Some(generation) = generation {
        if payload.get("remainingCredits").is_some() || payload.get("consumedCredits").is_some() {
            if let Ok(credits) = serde_json::from_slice(bytes) {
                super::record_credits(generation, &credits);
            }
        }
    }
    let mut inner = payload.get("response").unwrap_or(&payload).clone();
    let mut continuation_token = None;
    let mut finish_reason_kind = FinishReasonKind::Unspecified;
    if let Some(cand) = inner
        .get_mut("candidates")
        .and_then(RuntimeJson::as_array_mut)
        .and_then(|candidates| candidates.first_mut())
        .and_then(RuntimeJson::as_object_mut)
    {
        continuation_token = cand
            .get("continuationToken")
            .or_else(|| cand.get("continuation_token"))
            .and_then(RuntimeJson::as_string)
            .filter(|token| !token.is_empty())
            .cloned();
        let raw_reason = cand
            .get("finishReason")
            .or_else(|| cand.get("finish_reason"));
        let (kind, normalized) = classify_finish_reason_value(raw_reason);
        finish_reason_kind = kind;
        if let Some(replacement) = normalized {
            cand.remove("finish_reason");
            match replacement {
                Some(text) => {
                    cand.insert("finishReason", RuntimeJson::String(text.into()));
                }
                None => {
                    cand.remove("finishReason");
                }
            }
        }
    }
    let prompt_feedback_blocked = inner
        .get("promptFeedback")
        .or_else(|| inner.get("prompt_feedback"))
        .and_then(|feedback| {
            feedback
                .get("blockReason")
                .or_else(|| feedback.get("block_reason"))
        })
        .is_some_and(|reason| {
            if let Some(value) = reason.as_string() {
                !value.is_empty() && value != "BLOCK_REASON_UNSPECIFIED"
            } else if let Some(value) = reason.as_i64() {
                value != 0
            } else {
                false
            }
        });
    let response: GenerateContentResponse =
        runtime_codec::decode_value(&inner).map_err(|_| api_error("antigravity_stream_invalid"))?;
    if let Some(generation) = generation {
        record_response_signatures(generation, &response);
    }
    Ok(DecodedCloudFrame {
        response,
        continuation_token,
        finish_reason_kind,
        prompt_feedback_blocked,
    })
}

#[cfg(test)]
fn decode_frame(
    bytes: &[u8],
    generation: Option<&str>,
) -> Result<GenerateContentResponse, GeminiApiError> {
    decode_raw_frame(bytes, generation).map(|frame| frame.response)
}

fn candidate_has_content(candidate: &Candidate) -> bool {
    candidate.content.as_ref().is_some_and(|content| {
        content.parts.iter().any(|part| {
            part.text.as_ref().is_some_and(|text| !text.is_empty())
                || part.function_call.is_some()
                || part.inline_data.is_some()
                || part.function_response.is_some()
        })
    })
}

fn is_continuation_budget_exhausted_error(error: &GeminiApiError) -> bool {
    let invalid_arg = error.status == Some(400) || error.message.contains("[INVALID_ARGUMENT]");
    invalid_arg
        && error
            .message
            .to_ascii_lowercase()
            .contains("more than the max tokens limit allowed")
}

#[derive(Default)]
struct LegState {
    thinking_tokens: u64,
    response_tokens: u64,
    checkpoint_thinking_tokens: u64,
    checkpoint_response_tokens: u64,
    last_finish_reason: FinishReasonKind,
    has_checkpoint: bool,
    saw_candidate: bool,
}

enum LegEndAction {
    Continue {
        is_mid_stream_retry: bool,
        retry_delay_ms: Option<u64>,
    },
    EmitSyntheticMaxTokens,
    FinishCleanly,
    Fail(GeminiApiError),
}

enum DialErrorAction {
    Retry { retry_delay_ms: Option<u64> },
    EmitSyntheticMaxTokens,
    Fail(GeminiApiError),
}

struct StreamContinuationTracker {
    latest_continuation_token: Option<RuntimeString>,
    initial_input_tokens: u64,
    max_cache_read_tokens: u64,
    max_prompt_tokens: u64,
    prior_legs_thinking_tokens: u64,
    prior_legs_response_tokens: u64,
    leg: LegState,
    last_usage: Option<UsageMetadata>,
    max_continuation_attempts: usize,
    continuation_count: usize,
    max_mid_stream_retries: usize,
    mid_stream_retry_count: usize,
    mid_stream_retry_base_backoff_ms: u64,
    initial_max_output_tokens: Option<u64>,
    last_mid_stream_err: Option<GeminiApiError>,
    has_prior_leg: bool,
    has_initial_input_tokens: bool,
    has_last_usage: bool,
    suppressed_max_tokens_reason: bool,
    has_uncheckpointed_chunks: bool,
    resuming_from_mid_stream_error: bool,
    last_model_version: Option<RuntimeString>,
}

impl StreamContinuationTracker {
    fn new(initial_max_output_tokens: Option<u64>) -> Self {
        Self {
            latest_continuation_token: None,
            initial_input_tokens: 0,
            max_cache_read_tokens: 0,
            max_prompt_tokens: 0,
            prior_legs_thinking_tokens: 0,
            prior_legs_response_tokens: 0,
            leg: LegState::default(),
            last_usage: None,
            max_continuation_attempts: MAX_CONTINUATION_ATTEMPTS,
            continuation_count: 0,
            max_mid_stream_retries: MAX_MID_STREAM_RETRIES,
            mid_stream_retry_count: 0,
            mid_stream_retry_base_backoff_ms: MID_STREAM_RETRY_BASE_BACKOFF_MS,
            initial_max_output_tokens,
            last_mid_stream_err: None,
            has_prior_leg: false,
            has_initial_input_tokens: false,
            has_last_usage: false,
            suppressed_max_tokens_reason: false,
            has_uncheckpointed_chunks: false,
            resuming_from_mid_stream_error: false,
            last_model_version: None,
        }
    }

    fn has_remaining_output_token_budget(&self) -> bool {
        match self.initial_max_output_tokens {
            None | Some(0) => true,
            Some(max_tokens) => {
                let total = self
                    .prior_legs_thinking_tokens
                    .saturating_add(self.prior_legs_response_tokens)
                    .saturating_add(self.leg.thinking_tokens)
                    .saturating_add(self.leg.response_tokens);
                total < max_tokens
            }
        }
    }

    fn should_continue_on_leg_end(&self) -> bool {
        self.leg.has_checkpoint
            && !self.has_uncheckpointed_chunks
            && self
                .latest_continuation_token
                .as_ref()
                .is_some_and(|token| !token.is_empty())
            && self.continuation_count < self.max_continuation_attempts
            && matches!(
                self.leg.last_finish_reason,
                FinishReasonKind::Continuation | FinishReasonKind::MaxTokens
            )
            && self.has_remaining_output_token_budget()
    }

    fn record_candidate(
        &mut self,
        continuation_token: Option<RuntimeString>,
        has_content: bool,
        finish_reason_kind: FinishReasonKind,
        usage: Option<&UsageMetadata>,
    ) -> bool {
        self.leg.saw_candidate = true;
        self.resuming_from_mid_stream_error = false;
        self.last_mid_stream_err = None;
        if has_content && self.leg.last_finish_reason == FinishReasonKind::Unspecified {
            self.suppressed_max_tokens_reason = false;
        }
        let has_token = continuation_token
            .as_ref()
            .is_some_and(|token| !token.is_empty());
        if let Some(token) = continuation_token.filter(|token| !token.is_empty()) {
            let same = self.latest_continuation_token.as_ref() == Some(&token);
            self.latest_continuation_token = Some(token);
            self.has_uncheckpointed_chunks = false;
            self.leg.has_checkpoint = true;
            if !same {
                self.mid_stream_retry_count = 0;
            }
        } else if has_content {
            self.has_uncheckpointed_chunks = true;
            if self.leg.last_finish_reason != FinishReasonKind::Unspecified
                && finish_reason_kind == FinishReasonKind::Unspecified
            {
                self.suppressed_max_tokens_reason = false;
            }
        }
        if let Some(usage) = usage {
            let thoughts = usage.thoughts_token_count.unwrap_or(0);
            let candidates = usage.candidates_token_count.unwrap_or(0);
            self.leg.thinking_tokens = thoughts;
            self.leg.response_tokens = candidates;
            if has_token || (!self.has_uncheckpointed_chunks && self.leg.has_checkpoint) {
                self.leg.checkpoint_thinking_tokens = thoughts;
                self.leg.checkpoint_response_tokens = candidates;
            }
            let prompt = usage.prompt_token_count.unwrap_or(0);
            let cached = usage.cached_content_token_count.unwrap_or(0).min(prompt);
            let uncached_input = prompt.saturating_sub(cached);
            // Continuation legs are dispatched back to back, so their cache
            // coverage is usually better than the first leg's, which follows
            // the idle gap since the previous turn. Track the best coverage
            // seen this turn for reporting, while the input side stays pinned
            // to the first leg's uncached prompt so one multi-leg turn is
            // still accounted as a single request.
            self.max_cache_read_tokens = self.max_cache_read_tokens.max(cached);
            self.max_prompt_tokens = self.max_prompt_tokens.max(prompt);
            let (pinned_input, pinned_cached) = if self.has_prior_leg {
                if self.has_initial_input_tokens {
                    (self.initial_input_tokens, self.max_cache_read_tokens)
                } else {
                    (uncached_input, self.max_cache_read_tokens)
                }
            } else {
                self.initial_input_tokens = uncached_input;
                self.has_initial_input_tokens = true;
                (uncached_input, self.max_cache_read_tokens)
            };
            // When leg 1 was cache-cold (`uncached_input == prompt`) and a
            // continuation leg hits the implicit cache (or a trailing frame in
            // the same leg omits `cachedContentTokenCount`), `pinned_input +
            // pinned_cached` would double-count the same prefix tokens. Cap the
            // reconstructed prompt total at the largest upstream prompt seen
            // across frames so cache-read upgrades shift tokens from uncached to
            // cached instead of inflating `promptTokenCount`.
            let pinned_prompt = pinned_input
                .saturating_add(pinned_cached)
                .min(self.max_prompt_tokens);
            let pinned_cached = pinned_cached.min(pinned_prompt);
            let total_thinking = self
                .prior_legs_thinking_tokens
                .saturating_add(self.leg.thinking_tokens);
            let total_response = self
                .prior_legs_response_tokens
                .saturating_add(self.leg.response_tokens);
            let total_output = total_thinking.saturating_add(total_response);
            let total_tokens = pinned_prompt.saturating_add(total_output);
            self.last_usage = Some(UsageMetadata {
                prompt_token_count: Some(pinned_prompt),
                cached_content_token_count: Some(pinned_cached),
                candidates_token_count: Some(total_response),
                thoughts_token_count: Some(total_thinking),
                total_token_count: Some(total_tokens),
            });
            self.has_last_usage = true;
        } else if has_token {
            self.leg.checkpoint_thinking_tokens = self.leg.thinking_tokens;
            self.leg.checkpoint_response_tokens = self.leg.response_tokens;
        }
        let mut suppress_finish_reason = false;
        if finish_reason_kind != FinishReasonKind::Unspecified {
            self.leg.last_finish_reason = finish_reason_kind;
            self.suppressed_max_tokens_reason = false;
            if self.should_continue_on_leg_end() {
                self.suppressed_max_tokens_reason = true;
                suppress_finish_reason = true;
            }
        }
        suppress_finish_reason
    }

    fn record_frame(&mut self, mut decoded: DecodedCloudFrame) -> GenerateContentResponse {
        if decoded
            .response
            .model_version
            .as_ref()
            .is_some_and(|version| !version.is_empty())
        {
            self.last_model_version = decoded.response.model_version.clone();
        }
        let has_candidates = decoded
            .response
            .candidates
            .as_ref()
            .is_some_and(|candidates| !candidates.is_empty());
        if has_candidates {
            let has_content = decoded
                .response
                .candidates
                .as_ref()
                .and_then(|candidates| candidates.first())
                .is_some_and(candidate_has_content);
            let suppress_finish_reason = self.record_candidate(
                decoded.continuation_token,
                has_content,
                decoded.finish_reason_kind,
                decoded.response.usage_metadata.as_ref(),
            );
            if decoded.response.usage_metadata.is_some() && self.has_last_usage {
                decoded.response.usage_metadata = self.last_usage.clone();
            }
            if let Some(cand) = decoded
                .response
                .candidates
                .as_mut()
                .and_then(|candidates| candidates.first_mut())
            {
                if suppress_finish_reason {
                    cand.finish_reason = None;
                    if cand.content.is_none() {
                        cand.content = Some(Content {
                            role: "model".into(),
                            parts: Vec::new(),
                        });
                    }
                } else if matches!(
                    decoded.finish_reason_kind,
                    FinishReasonKind::Continuation | FinishReasonKind::MaxTokens
                ) {
                    cand.finish_reason = Some("MAX_TOKENS".into());
                }
            }
        } else if decoded.prompt_feedback_blocked
            || (decoded.response.usage_metadata.is_some() && self.leg.saw_candidate)
        {
            let has_content = decoded.prompt_feedback_blocked;
            let kind = if decoded.prompt_feedback_blocked {
                FinishReasonKind::OtherTerminal
            } else {
                FinishReasonKind::Unspecified
            };
            let _ = self.record_candidate(
                None,
                has_content,
                kind,
                decoded.response.usage_metadata.as_ref(),
            );
            if decoded.response.usage_metadata.is_some() && self.has_last_usage {
                decoded.response.usage_metadata = self.last_usage.clone();
            }
        } else if decoded.response.usage_metadata.is_some() && self.has_prior_leg {
            if self.has_last_usage {
                decoded.response.usage_metadata = self.last_usage.clone();
            } else {
                decoded.response.usage_metadata = None;
            }
        }
        decoded.response
    }

    fn can_resume_on_error(&self, error: &GeminiApiError) -> Option<Option<u64>> {
        if self.has_uncheckpointed_chunks
            || self
                .latest_continuation_token
                .as_ref()
                .is_none_or(RuntimeString::is_empty)
            || (self.leg.last_finish_reason != FinishReasonKind::Unspecified
                && !self.suppressed_max_tokens_reason)
            || self.max_continuation_attempts == 0
            || self.continuation_count >= self.max_continuation_attempts
            || self.mid_stream_retry_count >= self.max_mid_stream_retries
        {
            return None;
        }
        if error.status == Some(429)
            || error.message.contains("[RESOURCE_EXHAUSTED]")
            || error.message.starts_with("antigravity_quota_exhausted")
            || error.message.starts_with("antigravity_rate_limited")
        {
            return None;
        }
        let classified =
            klaus_agent_core::provider::classify::classify_error(&error_details(error));
        if !klaus_agent_core::provider::retry::is_retryable(&classified)
            || matches!(
                classified.kind,
                klaus_agent_core::types::errors::ProviderErrorKind::Quota
                    | klaus_agent_core::types::errors::ProviderErrorKind::RateLimit
            )
        {
            return None;
        }
        if classified
            .retry_after_ms
            .is_some_and(|delay| delay > MID_STREAM_RETRY_MAX_DELAY_MS)
        {
            return None;
        }
        Some(classified.retry_after_ms)
    }

    fn commit_leg_boundary_tokens(&mut self) {
        self.prior_legs_thinking_tokens = self
            .prior_legs_thinking_tokens
            .saturating_add(self.leg.thinking_tokens);
        self.prior_legs_response_tokens = self
            .prior_legs_response_tokens
            .saturating_add(self.leg.response_tokens);
    }

    fn commit_checkpoint_tokens(&mut self) {
        self.prior_legs_thinking_tokens = self
            .prior_legs_thinking_tokens
            .saturating_add(self.leg.checkpoint_thinking_tokens);
        self.prior_legs_response_tokens = self
            .prior_legs_response_tokens
            .saturating_add(self.leg.checkpoint_response_tokens);
    }

    fn evaluate_leg_end(&mut self, mut leg_err: Option<GeminiApiError>) -> LegEndAction {
        if leg_err.is_none() {
            if self.resuming_from_mid_stream_error
                && !self.leg.saw_candidate
                && !self.suppressed_max_tokens_reason
            {
                leg_err = Some(
                    self.last_mid_stream_err
                        .clone()
                        .unwrap_or_else(|| api_error("antigravity_stream_interrupted")),
                );
            } else if self.should_continue_on_leg_end() {
                self.commit_leg_boundary_tokens();
                self.continuation_count += 1;
                self.has_prior_leg = true;
                self.resuming_from_mid_stream_error = false;
                self.last_mid_stream_err = None;
                self.leg = LegState::default();
                return LegEndAction::Continue {
                    is_mid_stream_retry: false,
                    retry_delay_ms: None,
                };
            } else if self.suppressed_max_tokens_reason {
                self.suppressed_max_tokens_reason = false;
                self.resuming_from_mid_stream_error = false;
                self.last_mid_stream_err = None;
                return LegEndAction::EmitSyntheticMaxTokens;
            } else {
                return LegEndAction::FinishCleanly;
            }
        }
        let err = leg_err.expect("checked Some above");
        if (self.continuation_count > 0 || self.resuming_from_mid_stream_error)
            && !self.has_uncheckpointed_chunks
            && is_continuation_budget_exhausted_error(&err)
        {
            self.suppressed_max_tokens_reason = false;
            self.resuming_from_mid_stream_error = false;
            self.last_mid_stream_err = None;
            return LegEndAction::EmitSyntheticMaxTokens;
        }
        if let Some(retry_delay_ms) = self.can_resume_on_error(&err) {
            self.mid_stream_retry_count += 1;
            self.commit_checkpoint_tokens();
            self.continuation_count += 1;
            self.has_prior_leg = true;
            self.resuming_from_mid_stream_error = true;
            self.last_mid_stream_err = Some(err);
            self.leg = LegState::default();
            return LegEndAction::Continue {
                is_mid_stream_retry: true,
                retry_delay_ms,
            };
        }
        LegEndAction::Fail(err)
    }

    fn evaluate_dial_error(&mut self, dial_err: GeminiApiError) -> DialErrorAction {
        if is_continuation_budget_exhausted_error(&dial_err) {
            self.suppressed_max_tokens_reason = false;
            self.resuming_from_mid_stream_error = false;
            self.last_mid_stream_err = None;
            return DialErrorAction::EmitSyntheticMaxTokens;
        }
        if let Some(retry_delay_ms) = self.can_resume_on_error(&dial_err) {
            self.mid_stream_retry_count += 1;
            if self.resuming_from_mid_stream_error {
                self.last_mid_stream_err = Some(dial_err);
            }
            return DialErrorAction::Retry { retry_delay_ms };
        }
        DialErrorAction::Fail(dial_err)
    }

    fn mid_stream_retry_delay_ms(&self, retry_after_ms: Option<u64>) -> u64 {
        let backoff = if self.mid_stream_retry_base_backoff_ms > 0 {
            let shift = self.mid_stream_retry_count.saturating_sub(1).min(6) as u32;
            let raw = self
                .mid_stream_retry_base_backoff_ms
                .saturating_mul(1u64 << shift)
                .min(MID_STREAM_RETRY_MAX_BACKOFF_MS);
            let half = raw / 2;
            if half > 0 {
                half.saturating_add(rand::random::<u64>() % half)
            } else {
                raw
            }
        } else {
            0
        };
        retry_after_ms.unwrap_or(0).max(backoff)
    }

    fn new_synthetic_max_tokens_response(&self) -> GenerateContentResponse {
        GenerateContentResponse {
            model_version: self.last_model_version.clone(),
            candidates: Some(vec![Candidate {
                content: Some(Content {
                    role: "model".into(),
                    parts: Vec::new(),
                }),
                finish_reason: Some("MAX_TOKENS".into()),
                finish_message: None,
                grounding_metadata: None,
            }]),
            usage_metadata: if self.has_last_usage {
                self.last_usage.clone()
            } else {
                None
            },
            prompt_feedback: None,
        }
    }
}

fn build_leg_body(
    project: &str,
    model: &str,
    conversation_id: &str,
    step: usize,
    base_request: &RuntimeJson,
    continuation_token: Option<&RuntimeString>,
) -> Result<Vec<u8>, GeminiApiError> {
    let mut request = base_request.clone();
    if let Some(token) = continuation_token {
        request
            .as_object_mut()
            .ok_or_else(|| api_error("antigravity_request_invalid"))?
            .insert("continuationToken", RuntimeJson::String(token.clone()));
    }
    let envelope_value = envelope_with_context(
        project,
        model,
        Value::Null,
        "agent",
        Some(conversation_id),
        Some(step),
    );
    let mut body: RuntimeJson =
        runtime_codec::decode_text(&RuntimeString::from(envelope_value.to_string()))
            .map_err(|_| api_error("antigravity_request_invalid"))?;
    body.as_object_mut()
        .ok_or_else(|| api_error("antigravity_request_invalid"))?
        .insert("request", request);
    let mut bytes = Vec::new();
    runtime_json::write_to(&body, &mut bytes)
        .map_err(|_| api_error("antigravity_request_invalid"))?;
    Ok(bytes)
}

#[allow(clippy::too_many_arguments)]
async fn send_stream_leg(
    generation: &str,
    model: &str,
    project: &mut String,
    conversation_id: &str,
    step: usize,
    base_request: &RuntimeJson,
    continuation_token: Option<&RuntimeString>,
    signal: &AbortSignal,
    extra_headers: &[(String, String)],
) -> Result<reqwest::Response, GeminiApiError> {
    let header_timeout = Some(stream_response_header_timeout(model, base_request));
    let body = build_leg_body(
        project,
        model,
        conversation_id,
        step,
        base_request,
        continuation_token,
    )?;
    match send(
        "streamGenerateContent",
        Some(body),
        Some(generation),
        signal,
        extra_headers.to_vec(),
        header_timeout,
    )
    .await
    {
        Ok(response) => Ok(response),
        // A NOT_FOUND refusal can mean the cached project no longer resolves
        // rather than the request being wrong; resolve a fresh project and
        // replay the request once before trusting the refusal.
        Err(first) if is_not_found(&first) => {
            let healed = super::heal_project(generation, signal)
                .await
                .map_err(api_error)?;
            let retry_body = build_leg_body(
                &healed,
                model,
                conversation_id,
                step,
                base_request,
                continuation_token,
            )?;
            match send(
                "streamGenerateContent",
                Some(retry_body),
                Some(generation),
                signal,
                extra_headers.to_vec(),
                header_timeout,
            )
            .await
            {
                Ok(response) => {
                    *project = healed;
                    Ok(response)
                }
                Err(second) if is_not_found(&second) => {
                    Err(not_offered_or_original(generation, model, second).await)
                }
                Err(second) => Err(second),
            }
        }
        Err(first) => Err(first),
    }
}

async fn sleep_for_mid_stream_retry(
    delay_ms: u64,
    generation: &str,
    signal: &AbortSignal,
) -> Result<(), GeminiApiError> {
    if !auth::is_current(generation) {
        return Err(api_error("antigravity_credential_changed"));
    }
    if signal.is_cancelled() {
        return Err(api_error("antigravity_request_cancelled"));
    }
    if delay_ms == 0 {
        return Ok(());
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(delay_ms);
    loop {
        tokio::select! {
            _ = signal.cancelled() => return Err(api_error("antigravity_request_cancelled")),
            _ = tokio::time::sleep_until(deadline) => break,
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                if !auth::is_current(generation) {
                    return Err(api_error("antigravity_credential_changed"));
                }
            }
        }
    }
    if !auth::is_current(generation) {
        return Err(api_error("antigravity_credential_changed"));
    }
    Ok(())
}

// This family completes a reasoning run with a signature-only trailer. Keep
// genuine signatures opaque and apply this grouping only at its cloud boundary.
fn adapt_anthropic_parts(parts: &mut Vec<RuntimeJson>) {
    let mut completed: Vec<RuntimeJson> = Vec::with_capacity(parts.len());
    for mut part in std::mem::take(parts) {
        let signed_trailer = part.get("thought").and_then(RuntimeJson::as_bool) == Some(true)
            && part
                .get("thoughtSignature")
                .and_then(RuntimeJson::as_string)
                .is_some()
            && part
                .get("text")
                .and_then(RuntimeJson::as_string)
                .is_none_or(RuntimeString::is_empty)
            && ["inlineData", "functionCall", "functionResponse"]
                .iter()
                .all(|key| part.get(*key).is_none());
        if signed_trailer {
            let start = completed
                .iter()
                .rposition(|previous| {
                    previous.get("thought").and_then(RuntimeJson::as_bool) != Some(true)
                        || [
                            "thoughtSignature",
                            "inlineData",
                            "functionCall",
                            "functionResponse",
                        ]
                        .iter()
                        .any(|key| previous.get(*key).is_some())
                })
                .map_or(0, |index| index + 1);
            if start < completed.len() {
                let text = completed[start..]
                    .iter()
                    .filter_map(|previous| previous.get("text").and_then(RuntimeJson::as_string))
                    .fold(RuntimeString::default(), |text, delta| text.concat(delta));
                completed.truncate(start);
                part.as_object_mut()
                    .expect("thought part is an object")
                    .insert("text", RuntimeJson::String(text));
            }
        }
        if let Some(object) = part.as_object_mut() {
            if object.get("functionCall").is_some()
                && object
                    .get("thoughtSignature")
                    .and_then(RuntimeJson::as_string)
                    .is_some_and(|signature| signature == "skip_thought_signature_validator")
            {
                object.remove("thoughtSignature");
            }
        }
        completed.push(part);
    }

    // The cloud service attaches at most one `thinking.signature` per model
    // Content (on the first `thought: true` part). When a turn emits multiple
    // signed thought runs (for example, a `thinking` run followed by a
    // `narration` run), leaving a second `thought: true` part in the same
    // Content produces an unsigned `thinking` block that Anthropic rejects with
    // `thinking.signature: Field required`. Coalesce all `thought: true` parts
    // into the first signed thought part and drop unsigned thought parts when
    // no signed thought part exists.
    let mut primary_thought_index: Option<usize> = None;
    let mut pending_thought_text = RuntimeString::default();
    let mut coalesced: Vec<RuntimeJson> = Vec::with_capacity(completed.len());
    for mut part in completed {
        if part.get("thought").and_then(RuntimeJson::as_bool) == Some(true) {
            let text = part
                .get("text")
                .and_then(RuntimeJson::as_string)
                .cloned()
                .unwrap_or_default();
            let has_signature = part
                .get("thoughtSignature")
                .and_then(RuntimeJson::as_string)
                .is_some_and(|sig| !sig.is_empty());
            if primary_thought_index.is_none() && has_signature {
                let merged_text = if pending_thought_text.is_empty() {
                    text
                } else {
                    std::mem::take(&mut pending_thought_text).concat(&text)
                };
                if !merged_text.is_empty() {
                    if let Some(obj) = part.as_object_mut() {
                        obj.insert("text", RuntimeJson::String(merged_text));
                    }
                    primary_thought_index = Some(coalesced.len());
                    coalesced.push(part);
                }
            } else if let Some(idx) = primary_thought_index {
                if !text.is_empty() {
                    let existing = coalesced[idx]
                        .get("text")
                        .and_then(RuntimeJson::as_string)
                        .cloned()
                        .unwrap_or_default();
                    if let Some(obj) = coalesced[idx].as_object_mut() {
                        obj.insert("text", RuntimeJson::String(existing.concat(&text)));
                    }
                }
            } else if !text.is_empty() {
                pending_thought_text = pending_thought_text.concat(&text);
            }
        } else {
            coalesced.push(part);
        }
    }

    // Parallel tool results with inlineData/text attachments must keep all
    // `functionResponse` parts contiguous at the front of the user Content so
    // the translated Anthropic user message has all `tool_result` blocks
    // immediately after the assistant `tool_use` turn.
    if coalesced
        .iter()
        .any(|part| part.get("functionResponse").is_some())
    {
        let mut responses = Vec::with_capacity(coalesced.len());
        let mut attachments = Vec::new();
        for part in coalesced {
            if part.get("functionResponse").is_some() {
                responses.push(part);
            } else {
                attachments.push(part);
            }
        }
        responses.extend(attachments);
        *parts = responses;
    } else {
        *parts = coalesced;
    }
}

fn adapt_model_request(request: &mut RuntimeJson, details: &Value) -> Result<(), GeminiApiError> {
    let object = request
        .as_object_mut()
        .ok_or_else(|| api_error("antigravity_request_invalid"))?;
    if details.get("modelProvider").is_some_and(|provider| {
        provider.as_str() == Some("MODEL_PROVIDER_ANTHROPIC") || provider.as_i64() == Some(3)
    }) {
        for content in object
            .get_mut("contents")
            .and_then(RuntimeJson::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(parts) = content.get_mut("parts").and_then(RuntimeJson::as_array_mut) {
                adapt_anthropic_parts(parts);
            }
        }
    }
    if details
        .get("doesNotSupportToolChoice")
        .and_then(Value::as_bool)
        == Some(true)
        || details.get("supportsToolChoice").and_then(Value::as_bool) == Some(false)
    {
        let mode = object
            .get("toolConfig")
            .and_then(|config| config.get("functionCallingConfig"))
            .and_then(|config| config.get("mode"))
            .and_then(RuntimeJson::as_string);
        if mode.is_some_and(|mode| mode != "AUTO") {
            return Err(api_error("antigravity_tool_choice_unsupported"));
        }
        object.remove("toolConfig");
    }
    let Some(config) = object
        .get_mut("generationConfig")
        .and_then(RuntimeJson::as_object_mut)
        .and_then(|config| config.get_mut("thinkingConfig"))
        .and_then(RuntimeJson::as_object_mut)
    else {
        return Ok(());
    };
    if config.get("includeThoughts").and_then(RuntimeJson::as_bool) == Some(false) {
        return Ok(());
    }
    if let Some(level) = details
        .get("thinkingLevel")
        .and_then(Value::as_i64)
        .filter(|level| *level > 0)
    {
        let level = match level {
            1 => "LOW",
            2 => "MEDIUM",
            3 => "HIGH",
            4 => "MINIMAL",
            5 | 100 => "EXTRA_HIGH",
            6 | 200 => "MAX",
            _ => return Err(api_error("antigravity_thinking_level_unsupported")),
        };
        config.remove("thinkingBudget");
        config.insert("thinkingLevel", RuntimeJson::String(level.into()));
    } else if let Some(budget) = details
        .get("thinkingBudget")
        .and_then(Value::as_i64)
        .filter(|budget| *budget > 0 || *budget == -1)
    {
        config.remove("thinkingLevel");
        config.insert("thinkingBudget", RuntimeJson::from(budget));
    } else if details
        .get("supportsAdaptiveThinking")
        .and_then(Value::as_bool)
        == Some(true)
    {
        config.remove("thinkingBudget");
    }
    if config
        .get("thinkingLevel")
        .and_then(RuntimeJson::as_string)
        .is_some_and(|level| level == "XHIGH")
    {
        config.insert("thinkingLevel", RuntimeJson::String("EXTRA_HIGH".into()));
    }
    Ok(())
}

fn has_tag_prefix(message: &str, tag: &str) -> bool {
    message == tag
        || message
            .strip_prefix(tag)
            .is_some_and(|suffix| suffix.starts_with(':') || suffix.starts_with(" ["))
}

pub(super) fn is_auth_refusal_message(message: &str) -> bool {
    has_tag_prefix(message, "antigravity_auth_required")
}

pub(super) fn is_rotatable_message(message: &str) -> bool {
    [
        "antigravity_rate_limited",
        "antigravity_quota_exhausted",
        "antigravity_auth_required",
        "antigravity_login_expired",
        "antigravity_service_unavailable",
        "antigravity_model_access_denied",
        "antigravity_model_not_offered",
        "antigravity_model_unlisted",
        "antigravity_native_model_unavailable",
        "antigravity_capability_unavailable",
    ]
    .iter()
    .any(|tag| has_tag_prefix(message, tag))
}

fn should_evict_session_lease(message: &str) -> bool {
    is_rotatable_message(message)
        || [
            "antigravity_account_disabled",
            "antigravity_account_restricted",
            "antigravity_region_unsupported",
            "antigravity_verification_required",
            "antigravity_permission_denied",
        ]
        .iter()
        .any(|tag| has_tag_prefix(message, tag))
}

/// Diagnostic priority for account-rotatable Antigravity errors.
///
/// Returns `None` for non-rotatable request errors (such as context overflow,
/// malformed payloads, or cancellations) so those errors are never masked by an
/// earlier account's quota error.
pub(super) fn rotation_error_rank(message: &str) -> Option<u8> {
    if has_tag_prefix(message, "antigravity_quota_exhausted") {
        Some(4)
    } else if has_tag_prefix(message, "antigravity_rate_limited") {
        Some(3)
    } else if has_tag_prefix(message, "antigravity_service_unavailable") {
        Some(2)
    } else if ["antigravity_auth_required", "antigravity_login_expired"]
        .iter()
        .any(|tag| has_tag_prefix(message, tag))
    {
        Some(1)
    } else if [
        "antigravity_model_unlisted",
        "antigravity_model_not_offered",
        "antigravity_model_access_denied",
        "antigravity_native_model_unavailable",
        "antigravity_capability_unavailable",
    ]
    .iter()
    .any(|tag| has_tag_prefix(message, tag))
    {
        Some(0)
    } else {
        None
    }
}

pub(super) fn prefer_rotatable_message(prior: Option<String>, latest: String) -> String {
    let Some(latest_rank) = rotation_error_rank(&latest) else {
        return latest;
    };
    match prior {
        Some(prev) => match rotation_error_rank(&prev) {
            Some(prev_rank) if prev_rank >= latest_rank => prev,
            _ => latest,
        },
        None => latest,
    }
}

fn prefer_rotatable_error(prior: Option<GeminiApiError>, latest: GeminiApiError) -> GeminiApiError {
    let Some(latest_rank) = rotation_error_rank(&latest.message) else {
        return latest;
    };
    match prior {
        Some(prev) => match rotation_error_rank(&prev.message) {
            Some(prev_rank) if prev_rank >= latest_rank => prev,
            _ => latest,
        },
        None => latest,
    }
}

#[allow(clippy::too_many_arguments)]
async fn establish_initial_leg_for_generation(
    generation: &str,
    params: &GenerateContentParameters,
    model: &str,
    conversation_id: &str,
    step: usize,
    signal: &AbortSignal,
    extra_headers: &[(String, String)],
) -> Result<
    (
        String,
        String,
        usize,
        RuntimeJson,
        super::sanitize::ToolProjection,
        Option<u64>,
        reqwest::Response,
    ),
    GeminiApiError,
> {
    let (wire_conv_id, wire_step, wire_session_id) =
        wire_conversation_context(conversation_id, generation, step);
    let mut base_request = generate_content_request(params);
    if let Some(req_obj) = base_request.as_object_mut() {
        req_obj.insert(
            "sessionId",
            RuntimeJson::String(RuntimeString::from(wire_session_id)),
        );
    }
    isolate_foreign_account_signatures(conversation_id, generation, &mut base_request);
    let tool_projection = super::sanitize::sanitize_outbound_request(&mut base_request);
    if let Some(details) = super::model_details(generation, model) {
        adapt_model_request(&mut base_request, &details)?;
    }
    let initial_max_output_tokens = base_request
        .get("generationConfig")
        .and_then(|config| config.get("maxOutputTokens"))
        .and_then(RuntimeJson::as_i64)
        .filter(|value| *value > 0)
        .map(|value| value as u64);

    let mut project = super::project(Some(generation), signal)
        .await
        .map_err(api_error)?;
    let response = send_stream_leg(
        generation,
        model,
        &mut project,
        &wire_conv_id,
        wire_step,
        &base_request,
        None,
        signal,
        extra_headers,
    )
    .await?;
    Ok((
        project,
        wire_conv_id,
        wire_step,
        base_request,
        tool_projection,
        initial_max_output_tokens,
        response,
    ))
}

fn finalize_recorded_frame(
    mut mapped: GenerateContentResponse,
    projection: &super::sanitize::ToolProjection,
    restorer: &mut super::sanitize::TextRestorer,
) -> GenerateContentResponse {
    let is_terminal = mapped
        .candidates
        .as_ref()
        .and_then(|c| c.first())
        .and_then(|c| c.finish_reason.as_ref())
        .is_some();
    projection.restore_response(&mut mapped, restorer, is_terminal);
    mapped
}

#[async_trait::async_trait]
impl GeminiClient for CloudClient {
    fn error_details(&self, error: &GeminiApiError) -> RawProviderError {
        error_details(error)
    }

    async fn generate_content_stream(
        &self,
        params: GenerateContentParameters,
        headers: Option<AuthHeaders>,
        mut extra_headers: Vec<(String, String)>,
        signal: AbortSignal,
    ) -> Result<GeminiChunkStream, GeminiApiError> {
        if let Some(headers) = headers {
            extra_headers.extend(headers);
        }
        let model = params
            .model
            .try_to_utf8()
            .map_err(|_| api_error("antigravity_model_invalid"))?;
        let request_routing_key = params
            .routing_session_key
            .as_ref()
            .and_then(|key| key.try_to_utf8().ok())
            .map(|key| key.trim().to_owned())
            .filter(|key| !key.is_empty());
        let (default_conversation_id, step) = self.next_conversation_step();
        let conversation_id = request_routing_key
            .clone()
            .unwrap_or(default_conversation_id);
        let lease_routing_key = request_routing_key.as_deref().map(|key| {
            key.split_once(":readonly:")
                .map_or(key, |(base, _)| base)
                .to_owned()
        });
        let sticky_key = self
            .sticky_session_key()
            .map(str::to_string)
            .or(lease_routing_key);
        let pooled = self.generation.is_empty();
        let mut attempted: Vec<String> = Vec::new();
        const MAX_ROTATION_ATTEMPTS: usize = 32;
        let mut forced_next: Option<String> = None;
        let mut preferred_err: Option<GeminiApiError> = None;
        let mut routing_epoch = auth::manual_switch_epoch();
        let mut initial_rotations = 0usize;
        let (
            mut generation,
            active_guard,
            mut project,
            mut wire_conv_id,
            mut wire_step,
            mut base_request,
            mut tool_projection,
            initial_max_output_tokens,
            response,
        ) = loop {
            let current_epoch = auth::manual_switch_epoch();
            if current_epoch != routing_epoch {
                routing_epoch = current_epoch;
                forced_next = None;
                preferred_err = None;
                attempted.clear();
                initial_rotations = 0;
            }
            let candidate_gen = if let Some(next) = forced_next.take() {
                next
            } else if pooled {
                select_pooled_generation(sticky_key.as_deref(), Some(&model), routing_epoch)
                    .ok_or_else(|| api_error("antigravity_not_signed_in"))?
            } else {
                self.generation.clone()
            };
            let guard = enter_active_generation(&candidate_gen);
            match establish_initial_leg_for_generation(
                &candidate_gen,
                &params,
                &model,
                &conversation_id,
                step,
                &signal,
                &extra_headers,
            )
            .await
            {
                Ok((
                    project,
                    wire_conv_id,
                    wire_step,
                    base_request,
                    projection,
                    max_tokens,
                    response,
                )) => {
                    if pooled {
                        rebind_session_lease(sticky_key.as_deref(), &candidate_gen, routing_epoch);
                    }
                    break (
                        candidate_gen,
                        guard,
                        project,
                        wire_conv_id,
                        wire_step,
                        base_request,
                        projection,
                        max_tokens,
                        response,
                    );
                }
                Err(err)
                    if pooled
                        && !signal.is_cancelled()
                        && is_rotatable_message(&err.message)
                        && auth::account_count() > 1
                        && initial_rotations < MAX_ROTATION_ATTEMPTS
                        && !attempted.contains(&candidate_gen) =>
                {
                    drop(guard);
                    evict_session_lease(sticky_key.as_deref(), &candidate_gen, routing_epoch);
                    attempted.push(candidate_gen.clone());
                    preferred_err = Some(prefer_rotatable_error(preferred_err.take(), err));
                    let all_gens = auth::generations();
                    let (fresh_omitted, stale_omitted) =
                        super::partition_model_suitability(&all_gens, Some(&model));
                    match auth::rotate_excluding_ineligible(
                        &candidate_gen,
                        &attempted,
                        &fresh_omitted,
                        &stale_omitted,
                    )
                    .await
                    {
                        RotateOutcome::Rotated(next) if !attempted.contains(&next) => {
                            initial_rotations += 1;
                            forced_next = Some(next);
                            wait_rotation_cooldown(&signal).await.map_err(api_error)?;
                            continue;
                        }
                        RotateOutcome::AlreadyAdvanced(next) if !attempted.contains(&next) => {
                            initial_rotations += 1;
                            forced_next = Some(next);
                            continue;
                        }
                        _ => return Err(preferred_err.expect("recorded rotation error")),
                    }
                }
                Err(err) => {
                    if pooled && !signal.is_cancelled() && should_evict_session_lease(&err.message)
                    {
                        evict_session_lease(sticky_key.as_deref(), &candidate_gen, routing_epoch);
                    }
                    if signal.is_cancelled() {
                        return Err(err);
                    }
                    return Err(prefer_rotatable_error(preferred_err, err));
                }
            }
        };

        Ok(Box::pin(async_stream::stream! {
            let mut _active_guard = active_guard;
            let mut preferred_err = preferred_err;
            let mut tracker = StreamContinuationTracker::new(initial_max_output_tokens);
            let mut text_restorer = super::sanitize::TextRestorer::default();
            let mut response = response;
            let mut leg_token = auth::peek_access_token(&generation);
            let mut in_stream_auth_renewed = false;
            let mut pre_candidate_overload_retries = 0usize;
            let mut stream_rotations = 0usize;
            'leg: loop {
                let mut wire_response = super::cache_diagnostics::WireResponse::new(
                    response.extensions().get::<std::sync::Arc<super::cache_diagnostics::WireRequest>>().cloned(),
                );
                let mut stream = response.bytes_stream();
                let mut buffered = Vec::new();
                let mut data = Vec::new();
                let mut total_bytes = 0usize;
                let mut leg_err: Option<GeminiApiError> = None;
                'read: loop {
                    let chunk = tokio::select! {
                        _ = signal.cancelled() => {
                            wire_response.outcome("cancelled");
                            return;
                        },
                        _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {
                            if !auth::is_current(&generation) {
                                wire_response.outcome("credential_changed");
                                yield Err(api_error("antigravity_credential_changed"));
                                return;
                            }
                            continue;
                        },
                        chunk = stream.next() => chunk,
                    };
                    let Some(chunk) = chunk else {
                        wire_response.outcome("eof");
                        break 'read;
                    };
                    if !auth::is_current(&generation) {
                        wire_response.outcome("credential_changed");
                        yield Err(api_error("antigravity_credential_changed"));
                        return;
                    }
                    let chunk = match chunk {
                        Ok(chunk) => chunk,
                        Err(_) => {
                            wire_response.outcome("transport_error");
                            leg_err = Some(api_error("antigravity_stream_interrupted"));
                            break 'read;
                        }
                    };
                    record_upstream_activity(Some(&generation));
                    total_bytes = total_bytes.saturating_add(chunk.len());
                    if total_bytes > MAX_BODY_BYTES {
                        wire_response.outcome("response_too_large");
                        yield Err(api_error("antigravity_stream_response_too_large"));
                        return;
                    }
                    if buffered.len().saturating_add(data.len()).saturating_add(chunk.len()) > MAX_SSE_FRAME_BYTES {
                        wire_response.outcome("frame_too_large");
                        yield Err(api_error("antigravity_stream_frame_too_large"));
                        return;
                    }
                    buffered.extend_from_slice(&chunk);
                    while let Some(index) = buffered.iter().position(|byte| *byte == b'\n') {
                        let mut line: Vec<u8> = buffered.drain(..=index).collect();
                        line.pop();
                        if line.last() == Some(&b'\r') {
                            line.pop();
                        }
                        if line.is_empty() {
                            if !data.is_empty() {
                                if data.as_slice() != b"[DONE]" {
                                    if !auth::is_current(&generation) {
                                        wire_response.outcome("credential_changed");
                                        yield Err(api_error("antigravity_credential_changed"));
                                        return;
                                    }
                                    match decode_raw_frame_observed(&data, Some(&generation), Some(&mut wire_response)) {
                                        Ok(decoded) => {
                                            yield Ok(finalize_recorded_frame(
                                                tracker.record_frame(decoded),
                                                &tool_projection,
                                                &mut text_restorer,
                                            ));
                                        }
                                        Err(error) => {
                                            wire_response.outcome("frame_error");
                                            leg_err = Some(error);
                                            break 'read;
                                        }
                                    }
                                }
                                data.clear();
                            }
                        } else if let Some(payload) = line.strip_prefix(b"data:") {
                            let payload = payload.strip_prefix(b" ").unwrap_or(payload);
                            if !data.is_empty() {
                                data.push(b'\n');
                            }
                            data.extend_from_slice(payload);
                        } else if data.is_empty() && line.trim_ascii().starts_with(b"{") {
                            if let Err(error) = decode_raw_frame_observed(line.trim_ascii(), Some(&generation), Some(&mut wire_response)) {
                                if error.message != "antigravity_stream_invalid" {
                                    wire_response.outcome("frame_error");
                                    leg_err = Some(error);
                                    break 'read;
                                }
                            }
                        }
                    }
                }
                if leg_err.is_none() {
                    if let Some(payload) = buffered.strip_prefix(b"data:") {
                        if !data.is_empty() {
                            data.push(b'\n');
                        }
                        data.extend_from_slice(payload.strip_prefix(b" ").unwrap_or(payload));
                    } else if data.is_empty() && buffered.trim_ascii().starts_with(b"{") {
                        if let Err(error) = decode_raw_frame_observed(buffered.trim_ascii(), Some(&generation), Some(&mut wire_response)) {
                            if error.message != "antigravity_stream_invalid" {
                                wire_response.outcome("frame_error");
                                leg_err = Some(error);
                            }
                        }
                    }
                    if leg_err.is_none() && !data.is_empty() && data.as_slice() != b"[DONE]" {
                        if !auth::is_current(&generation) {
                            wire_response.outcome("credential_changed");
                            yield Err(api_error("antigravity_credential_changed"));
                            return;
                        }
                        match decode_raw_frame_observed(&data, Some(&generation), Some(&mut wire_response)) {
                            Ok(decoded) => {
                                yield Ok(finalize_recorded_frame(
                                    tracker.record_frame(decoded),
                                    &tool_projection,
                                    &mut text_restorer,
                                ));
                            }
                            Err(error) => {
                                wire_response.outcome("frame_error");
                                leg_err = Some(error);
                            }
                        }
                    }
                }
                if !auth::is_current(&generation) {
                    wire_response.outcome("credential_changed");
                    yield Err(api_error("antigravity_credential_changed"));
                    return;
                }
                if signal.is_cancelled() {
                    wire_response.outcome("cancelled");
                    return;
                }
                if !tracker.leg.saw_candidate
                    && !tracker.has_prior_leg
                    && leg_err.as_ref().is_some_and(|err| is_rotatable_message(&err.message))
                {
                    if pooled {
                        evict_session_lease(sticky_key.as_deref(), &generation, routing_epoch);
                    }
                    let mut first_err = leg_err.take().unwrap();
                    if !in_stream_auth_renewed
                        && is_auth_refusal_message(&first_err.message)
                        && !signal.is_cancelled()
                    {
                        in_stream_auth_renewed = true;
                        match auth::force_refresh(&generation, leg_token.as_deref()).await {
                            Ok(_) => {
                                match establish_initial_leg_for_generation(
                                    &generation,
                                    &params,
                                    &model,
                                    &conversation_id,
                                    step,
                                    &signal,
                                    &extra_headers,
                                )
                                .await
                                {
                                    Ok((
                                        next_proj,
                                        next_wire_conv,
                                        next_wire_step,
                                        next_base,
                                        next_proj_map,
                                        _,
                                        next_resp,
                                    )) => {
                                        project = next_proj;
                                        wire_conv_id = next_wire_conv;
                                        wire_step = next_wire_step;
                                        base_request = next_base;
                                        tool_projection = next_proj_map;
                                        response = next_resp;
                                        leg_token = auth::peek_access_token(&generation);
                                        tracker =
                                            StreamContinuationTracker::new(initial_max_output_tokens);
                                        text_restorer = Default::default();
                                        wire_response.outcome("retry");
                                        continue 'leg;
                                    }
                                    Err(retry_err) => {
                                        first_err = retry_err;
                                    }
                                }
                            }
                            Err(refresh_err) => {
                                first_err = map_refresh_failure(refresh_err, first_err);
                            }
                        }
                    }
                    let mut rotated_and_exhausted = false;
                    if pooled && !signal.is_cancelled() && should_evict_session_lease(&first_err.message) {
                        evict_session_lease(sticky_key.as_deref(), &generation, routing_epoch);
                    }
                    if pooled
                        && !signal.is_cancelled()
                        && auth::manual_switch_epoch() == routing_epoch
                        && is_rotatable_message(&first_err.message)
                        && auth::account_count() > 1
                        && stream_rotations < MAX_ROTATION_ATTEMPTS
                        && !attempted.contains(&generation)
                    {
                        attempted.push(generation.clone());
                        let mut terminal_err =
                            prefer_rotatable_error(preferred_err.take(), first_err);
                        let mut last_failed_gen = generation.clone();
                        loop {
                            if signal.is_cancelled()
                                || auth::manual_switch_epoch() != routing_epoch
                                || stream_rotations >= MAX_ROTATION_ATTEMPTS
                            {
                                break;
                            }
                            let all_gens = auth::generations();
                            let (fresh_omitted, stale_omitted) =
                                super::partition_model_suitability(&all_gens, Some(&model));
                            let rotated = auth::rotate_excluding_ineligible(
                                &last_failed_gen,
                                &attempted,
                                &fresh_omitted,
                                &stale_omitted,
                            )
                            .await;
                            let (candidate, was_rotated) = match rotated {
                                RotateOutcome::Rotated(next) => (next, true),
                                RotateOutcome::AlreadyAdvanced(next) => (next, false),
                                RotateOutcome::Exhausted => break,
                            };
                            if attempted.contains(&candidate) || signal.is_cancelled() {
                                break;
                            }
                            if was_rotated {
                                if let Err(cancel_err) = wait_rotation_cooldown(&signal).await {
                                    if !signal.is_cancelled() {
                                        yield Err(api_error(cancel_err));
                                    }
                                    return;
                                }
                            }
                            stream_rotations += 1;
                            let next_guard = enter_active_generation(&candidate);
                            match establish_initial_leg_for_generation(
                                &candidate,
                                &params,
                                &model,
                                &conversation_id,
                                step,
                                &signal,
                                &extra_headers,
                            )
                            .await
                            {
                                Ok((
                                    next_proj,
                                    next_wire_conv,
                                    next_wire_step,
                                    next_base,
                                    next_proj_map,
                                    _,
                                    next_resp,
                                )) => {
                                    generation = candidate;
                                    _active_guard = next_guard;
                                    in_stream_auth_renewed = false;
                                    preferred_err = Some(terminal_err);
                                    rebind_session_lease(
                                        sticky_key.as_deref(),
                                        &generation,
                                        routing_epoch,
                                    );
                                    project = next_proj;
                                    wire_conv_id = next_wire_conv;
                                    wire_step = next_wire_step;
                                    base_request = next_base;
                                    tool_projection = next_proj_map;
                                    response = next_resp;
                                    leg_token = auth::peek_access_token(&generation);
                                    tracker =
                                        StreamContinuationTracker::new(initial_max_output_tokens);
                                    text_restorer = Default::default();
                                    wire_response.outcome("retry");
                                    continue 'leg;
                                }
                                Err(err)
                                    if !signal.is_cancelled()
                                        && is_rotatable_message(&err.message)
                                        && !attempted.contains(&candidate) =>
                                {
                                    drop(next_guard);
                                    evict_session_lease(
                                        sticky_key.as_deref(),
                                        &candidate,
                                        routing_epoch,
                                    );
                                    attempted.push(candidate.clone());
                                    last_failed_gen = candidate;
                                    terminal_err =
                                        prefer_rotatable_error(Some(terminal_err), err);
                                }
                                Err(err) => {
                                    drop(next_guard);
                                    if !signal.is_cancelled()
                                        && should_evict_session_lease(&err.message)
                                    {
                                        evict_session_lease(
                                            sticky_key.as_deref(),
                                            &candidate,
                                            routing_epoch,
                                        );
                                    }
                                    if !signal.is_cancelled() {
                                        yield Err(prefer_rotatable_error(Some(terminal_err), err));
                                    }
                                    return;
                                }
                            }
                        }
                        rotated_and_exhausted = true;
                        leg_err = Some(terminal_err);
                    } else {
                        leg_err = Some(if signal.is_cancelled() {
                            first_err
                        } else {
                            prefer_rotatable_error(preferred_err.take(), first_err)
                        });
                    }
                    if rotated_and_exhausted {
                        // The multi-account pool already exhausted every eligible account;
                        // do not retry overload against the previously evicted generation.
                        pre_candidate_overload_retries = 2;
                    }
                }
                if !tracker.leg.saw_candidate
                    && !tracker.has_prior_leg
                    && pre_candidate_overload_retries < 2
                    && leg_err
                        .as_ref()
                        .is_some_and(|err| has_tag_prefix(&err.message, "antigravity_service_unavailable"))
                    && !signal.is_cancelled()
                {
                    let backoff_ms = MID_STREAM_RETRY_BASE_BACKOFF_MS
                        .saturating_mul(1u64 << pre_candidate_overload_retries);
                    pre_candidate_overload_retries += 1;
                    let _ = leg_err.take();
                    if let Err(error) =
                        sleep_for_mid_stream_retry(backoff_ms, &generation, &signal).await
                    {
                        if !signal.is_cancelled() {
                            yield Err(error);
                        }
                        return;
                    }
                    match establish_initial_leg_for_generation(
                        &generation,
                        &params,
                        &model,
                        &conversation_id,
                        step,
                        &signal,
                        &extra_headers,
                    )
                    .await
                    {
                        Ok((
                            next_proj,
                            next_wire_conv,
                            next_wire_step,
                            next_base,
                            next_proj_map,
                            _,
                            next_resp,
                        )) => {
                            project = next_proj;
                            wire_conv_id = next_wire_conv;
                            wire_step = next_wire_step;
                            base_request = next_base;
                            tool_projection = next_proj_map;
                            response = next_resp;
                            leg_token = auth::peek_access_token(&generation);
                            tracker = StreamContinuationTracker::new(initial_max_output_tokens);
                            text_restorer = Default::default();
                            wire_response.outcome("retry");
                            continue 'leg;
                        }
                        Err(retry_err) => {
                            yield Err(retry_err);
                            return;
                        }
                    }
                } else if (tracker.leg.saw_candidate || tracker.has_prior_leg)
                    && leg_err.as_ref().is_some_and(|err| is_auth_refusal_message(&err.message))
                    && !signal.is_cancelled()
                {
                    // An in-band SSE error after HTTP 200 and emitted chunks is a
                    // mid-stream interruption unless OAuth renewal proves the saved
                    // refresh token itself was revoked.
                    let _ = leg_err.take();
                    leg_err = match auth::force_refresh(&generation, leg_token.as_deref()).await {
                        Err(refresh_err)
                            if matches!(
                                refresh_err.as_str(),
                                "antigravity_login_expired"
                                    | "antigravity_credential_changed"
                                    | "antigravity_not_signed_in"
                            ) =>
                        {
                            Some(api_error(refresh_err))
                        }
                        _ => Some(api_error("antigravity_stream_interrupted")),
                    };
                }
                match tracker.evaluate_leg_end(leg_err) {
                    LegEndAction::FinishCleanly => {
                        wire_response.outcome("completed");
                        let leftover = text_restorer.flush();
                        if !leftover.is_empty() {
                            yield Ok(GenerateContentResponse {
                                model_version: tracker.last_model_version.clone(),
                                candidates: Some(vec![Candidate {
                                    content: Some(Content {
                                        role: "model".into(),
                                        parts: vec![klaus_agent_core::provider::gemini::Part {
                                            text: Some(RuntimeString::from(leftover)),
                                            ..Default::default()
                                        }],
                                    }),
                                    finish_reason: None,
                                    finish_message: None,
                                    grounding_metadata: None,
                                }]),
                                usage_metadata: None,
                                prompt_feedback: None,
                            });
                        }
                        return;
                    }
                    LegEndAction::EmitSyntheticMaxTokens => {
                        wire_response.outcome("max_tokens");
                        let leftover = text_restorer.flush();
                        if !leftover.is_empty() {
                            yield Ok(GenerateContentResponse {
                                model_version: tracker.last_model_version.clone(),
                                candidates: Some(vec![Candidate {
                                    content: Some(Content {
                                        role: "model".into(),
                                        parts: vec![klaus_agent_core::provider::gemini::Part {
                                            text: Some(RuntimeString::from(leftover)),
                                            ..Default::default()
                                        }],
                                    }),
                                    finish_reason: None,
                                    finish_message: None,
                                    grounding_metadata: None,
                                }]),
                                usage_metadata: None,
                                prompt_feedback: None,
                            });
                        }
                        yield Ok(tracker.new_synthetic_max_tokens_response());
                        return;
                    }
                    LegEndAction::Fail(error) => {
                        wire_response.outcome("error");
                        yield Err(error);
                        return;
                    }
                    LegEndAction::Continue {
                        is_mid_stream_retry,
                        retry_delay_ms,
                    } => {
                        wire_response.outcome(if is_mid_stream_retry { "retry" } else { "continuation" });
                        if is_mid_stream_retry {
                            let delay_ms = tracker.mid_stream_retry_delay_ms(retry_delay_ms);
                            if let Err(error) =
                                sleep_for_mid_stream_retry(delay_ms, &generation, &signal).await
                            {
                                if !signal.is_cancelled() {
                                    yield Err(error);
                                }
                                return;
                            }
                        }
                        loop {
                            if signal.is_cancelled() {
                                return;
                            }
                            if !auth::is_current(&generation) {
                                yield Err(api_error("antigravity_credential_changed"));
                                return;
                            }
                            let token = tracker.latest_continuation_token.clone();
                            match send_stream_leg(
                                &generation,
                                &model,
                                &mut project,
                                &wire_conv_id,
                                wire_step,
                                &base_request,
                                token.as_ref(),
                                &signal,
                                &extra_headers,
                            )
                            .await
                            {
                                Ok(next_response) => {
                                    response = next_response;
                                    leg_token = auth::peek_access_token(&generation);
                                    continue 'leg;
                                }
                                Err(dial_err) => match tracker.evaluate_dial_error(dial_err) {
                                    DialErrorAction::EmitSyntheticMaxTokens => {
                                        let leftover = text_restorer.flush();
                                        if !leftover.is_empty() {
                                            yield Ok(GenerateContentResponse {
                                                model_version: tracker.last_model_version.clone(),
                                                candidates: Some(vec![Candidate {
                                                    content: Some(Content {
                                                        role: "model".into(),
                                                        parts: vec![
                                                            klaus_agent_core::provider::gemini::Part {
                                                                text: Some(RuntimeString::from(
                                                                    leftover,
                                                                )),
                                                                ..Default::default()
                                                            },
                                                        ],
                                                    }),
                                                    finish_reason: None,
                                                    finish_message: None,
                                                    grounding_metadata: None,
                                                }]),
                                                usage_metadata: None,
                                                prompt_feedback: None,
                                            });
                                        }
                                        yield Ok(tracker.new_synthetic_max_tokens_response());
                                        return;
                                    }
                                    DialErrorAction::Fail(error) => {
                                        yield Err(error);
                                        return;
                                    }
                                    DialErrorAction::Retry { retry_delay_ms } => {
                                        let delay_ms =
                                            tracker.mid_stream_retry_delay_ms(retry_delay_ms);
                                        if let Err(error) = sleep_for_mid_stream_retry(
                                            delay_ms,
                                            &generation,
                                            &signal,
                                        )
                                        .await
                                        {
                                            if !signal.is_cancelled() {
                                                yield Err(error);
                                            }
                                            return;
                                        }
                                    }
                                },
                            }
                        }
                    }
                }
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotation_classification_ranks_account_errors_and_never_masks_request_failures() {
        for rotatable in [
            "antigravity_quota_exhausted [RESOURCE_EXHAUSTED]",
            "antigravity_rate_limited [TOO_MANY_REQUESTS]",
            "antigravity_service_unavailable [UNAVAILABLE]",
            "antigravity_auth_required",
            "antigravity_login_expired",
            "antigravity_model_unlisted [NOT_FOUND]",
            "antigravity_model_not_offered",
            "antigravity_model_access_denied",
            "antigravity_native_model_unavailable",
            "antigravity_capability_unavailable",
        ] {
            assert!(is_rotatable_message(rotatable), "{rotatable} should rotate");
            assert!(rotation_error_rank(rotatable).is_some());
        }

        for non_rotatable in [
            "model_context_window_exceeded",
            "antigravity_request_rejected",
            "antigravity_account_disabled",
            "antigravity_region_unsupported",
            "antigravity_credential_changed",
        ] {
            assert!(
                !is_rotatable_message(non_rotatable),
                "{non_rotatable} must not rotate"
            );
            assert_eq!(rotation_error_rank(non_rotatable), None);
        }

        // Strict diagnostic hierarchy: quota > rate_limited > service_unavailable > auth > entitlement.
        assert!(
            rotation_error_rank("antigravity_quota_exhausted")
                > rotation_error_rank("antigravity_rate_limited")
        );
        assert!(
            rotation_error_rank("antigravity_rate_limited")
                > rotation_error_rank("antigravity_service_unavailable")
        );
        assert!(
            rotation_error_rank("antigravity_service_unavailable")
                > rotation_error_rank("antigravity_auth_required")
        );
        assert!(
            rotation_error_rank("antigravity_auth_required")
                > rotation_error_rank("antigravity_model_unlisted")
        );

        // Quota error wins over subsequent model-unlisted and transient 503.
        let preferred = prefer_rotatable_error(
            Some(api_error("antigravity_quota_exhausted: primary")),
            api_error("antigravity_model_unlisted [NOT_FOUND]"),
        );
        assert!(preferred.message.starts_with("antigravity_quota_exhausted"));

        let preferred = prefer_rotatable_error(
            Some(api_error("antigravity_quota_exhausted: primary")),
            api_error("antigravity_service_unavailable"),
        );
        assert!(preferred.message.starts_with("antigravity_quota_exhausted"));

        // Ties retain the first (primary) account's diagnostic error.
        let preferred = prefer_rotatable_message(
            Some("antigravity_quota_exhausted: primary".into()),
            "antigravity_quota_exhausted: secondary".into(),
        );
        assert_eq!(preferred, "antigravity_quota_exhausted: primary");

        // Non-rotatable request errors must NEVER be masked by an earlier quota error.
        let preferred = prefer_rotatable_error(
            Some(api_error("antigravity_quota_exhausted: primary")),
            api_error("model_context_window_exceeded"),
        );
        assert_eq!(preferred.message, "model_context_window_exceeded");

        // Only rotatable and account-blocked errors evict sticky leases; request errors keep stickiness.
        assert!(should_evict_session_lease("antigravity_model_unlisted"));
        assert!(should_evict_session_lease("antigravity_account_disabled"));
        assert!(!should_evict_session_lease("model_context_window_exceeded"));
        assert!(!should_evict_session_lease("antigravity_request_rejected"));
    }

    #[test]
    fn failed_generation_evicts_only_its_matching_session_lease() {
        clear_session_leases();
        let epoch = auth::manual_switch_epoch();
        rebind_session_lease(Some("chat"), "starter", epoch);
        rebind_session_lease(Some("other-chat"), "ultra", epoch);
        evict_session_lease(Some("chat"), "ultra", epoch);
        assert_eq!(
            pool_routing()
                .lock()
                .unwrap()
                .leases
                .get("chat")
                .unwrap()
                .generation,
            "starter"
        );
        evict_session_lease(Some("chat"), "starter", epoch);
        let state = pool_routing().lock().unwrap();
        assert!(!state.leases.contains_key("chat"));
        assert_eq!(state.leases.get("other-chat").unwrap().generation, "ultra");
        drop(state);
        clear_session_leases();
    }

    #[test]
    fn cached_catalog_distinguishes_fresh_stale_and_eligible_accounts() {
        let fresh_gen = format!("catalog-fresh-{}", uuid::Uuid::new_v4());
        let stale_gen = format!("catalog-stale-{}", uuid::Uuid::new_v4());
        let eligible_gen = format!("catalog-eligible-{}", uuid::Uuid::new_v4());
        let now = chrono::Utc::now().timestamp_millis();
        {
            let mut map = super::super::cache().lock().unwrap();
            map.insert(
                fresh_gen.clone(),
                super::super::CachedCatalog {
                    payload: json!({"models": {"gemini-4-neon-high": {}}}),
                    fetched_at: now,
                    from_disk: false,
                },
            );
            map.insert(
                stale_gen.clone(),
                super::super::CachedCatalog {
                    payload: json!({"models": {"gemini-4-neon-high": {}}}),
                    fetched_at: now,
                    from_disk: true,
                },
            );
            map.insert(
                eligible_gen.clone(),
                super::super::CachedCatalog {
                    payload: json!({"models": {"gemini-4-carbon-high": {}, "gemini-4-neon-high": {}}}),
                    fetched_at: now,
                    from_disk: false,
                },
            );
        }
        let all = vec![fresh_gen.clone(), stale_gen.clone(), eligible_gen.clone()];
        let (fresh_omitted, stale_omitted) =
            super::super::partition_model_suitability(&all, Some("gemini-4-carbon-high"));
        assert_eq!(fresh_omitted, vec![fresh_gen.clone()]);
        assert_eq!(stale_omitted, vec![stale_gen.clone()]);
        assert_eq!(
            super::super::catalog_model_suitability(&eligible_gen, "gemini-4-carbon-high"),
            super::super::CatalogModelSuitability::Eligible
        );
        let mut map = super::super::cache().lock().unwrap();
        map.remove(&fresh_gen);
        map.remove(&stale_gen);
        map.remove(&eligible_gen);
    }

    #[test]
    fn manual_account_selection_fences_late_lease_replies() {
        let epoch = auth::manual_switch_epoch();
        clear_session_leases();
        rebind_session_lease(Some("chat"), "old-account", epoch);
        let _active = enter_active_generation("selected-account");
        switch_session_leases("selected-account", epoch);
        rebind_session_lease(Some("chat"), "old-account", epoch.wrapping_sub(1));
        let state = pool_routing().lock().unwrap_or_else(|p| p.into_inner());
        let lease = state.leases.get("chat").unwrap();
        assert_eq!(lease.generation, "selected-account");
        assert_eq!(lease.manual_switch_epoch, epoch);
        assert_eq!(state.in_flight.get("selected-account"), Some(&1));
    }

    #[test]
    fn header_timeout_resets_the_account_pool_only_for_a_silent_solitary_stream() {
        let solitary = format!("timeout-solitary-{}", uuid::Uuid::new_v4());
        let started_ms = chrono::Utc::now().timestamp_millis();
        let _own = enter_active_generation(&solitary);
        assert!(
            should_reset_pool_on_header_timeout(Some(&solitary), started_ms),
            "a lone stream with no upstream bytes may recover by resetting the pool"
        );

        let shared = format!("timeout-shared-{}", uuid::Uuid::new_v4());
        let _first = enter_active_generation(&shared);
        let _sibling = enter_active_generation(&shared);
        assert!(
            !should_reset_pool_on_header_timeout(Some(&shared), started_ms),
            "a sibling stream on the same account must keep its connection"
        );

        let active = format!("timeout-active-{}", uuid::Uuid::new_v4());
        let _single = enter_active_generation(&active);
        record_upstream_activity(Some(&active));
        assert!(
            !should_reset_pool_on_header_timeout(Some(&active), started_ms),
            "upstream bytes since the send started prove the transport is healthy"
        );
        assert!(
            should_reset_pool_on_header_timeout(
                Some(&active),
                chrono::Utc::now().timestamp_millis() + 1
            ),
            "activity older than this send does not vouch for the transport"
        );
        prune_session_leases(&active);
    }

    #[test]
    fn raw_usage_is_recorded_even_when_typed_frame_decoding_fails() {
        let id = format!("usage-rejection-{}", uuid::Uuid::new_v4());
        let request = super::super::cache_diagnostics::WireRequest::record(
            &serde_json::to_vec(&json!({
                "model": "fixture-model", "requestId": id, "request": {"contents": []}
            }))
            .unwrap(),
            Some("fixture-generation"),
        );
        let mut response =
            super::super::cache_diagnostics::WireResponse::new(Some(request.clone()));
        let result = decode_raw_frame_observed(
            br#"{"response":{"candidates":[{"content":"invalid-shape"}],"usageMetadata":{"promptTokenCount":20,"cachedContentTokenCount":"private-invalid-value"}}}"#,
            None,
            Some(&mut response),
        );
        assert!(result.is_err());
        response.outcome("frame_error");
        drop(response);
        let mut send = super::super::cache_diagnostics::WireSend::new(Some(request));
        send.outcome("http_error", Some(503));
        drop(send);
        let path = klaus_agent_core::observability::provider_diagnostics::log_path_named(
            "antigravity-cache.log",
        );
        let records: Vec<Value> = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|record| record["upstreamRequestId"].as_str() == Some(id.as_str()))
            .collect();
        let usage = records
            .iter()
            .find(|record| record["kind"] == "wire_usage")
            .unwrap();
        assert_eq!(
            usage["rawUsage"]["fields"]["cachedContentTokenCount"]["present"],
            true
        );
        assert!(usage["rawUsage"]["fields"]["cachedContentTokenCount"]["value"].is_null());
        assert!(records
            .iter()
            .any(|record| record["kind"] == "wire_response_end"
                && record["rawFrames"] == 1
                && record["usageMetadataFrames"] == 1
                && record["outcome"] == "frame_error"));
        assert!(records
            .iter()
            .any(|record| record["kind"] == "wire_send_end"
                && record["outcome"] == "http_error"
                && record["status"] == 503));
        assert!(!serde_json::to_string(&records)
            .unwrap()
            .contains("private-invalid-value"));
    }

    // A truncated cloud response was classified as Unknown and skipped the
    // engine's bounded stream recovery. Response-read and transport failures
    // below the first response byte carry network semantics so the engine
    // retry schedule owns recovery; local verdicts stay terminal.
    #[test]
    fn interrupted_streams_enter_recovery_without_retrying_local_refusals() {
        use klaus_agent_core::provider::classify::classify_error;
        use klaus_agent_core::provider::retry::is_retryable;
        use klaus_agent_core::types::errors::ProviderErrorKind;

        for key in [
            "antigravity_stream_incomplete",
            "antigravity_stream_interrupted",
            "antigravity_transport_unavailable (connect)",
            "antigravity_transport_unavailable (sent)",
        ] {
            let classified = classify_error(&error_details(&api_error(key)));
            assert_eq!(classified.kind, ProviderErrorKind::Network, "{key}");
            assert_eq!(classified.status, None);
            assert!(classified.message.starts_with(key));
            assert!(is_retryable(&classified));
        }
        for key in [
            "antigravity_credential_changed",
            "antigravity_request_cancelled",
            "antigravity_stream_invalid",
            "antigravity_stream_response_too_large",
            "antigravity_stream_frame_too_large",
        ] {
            let classified = classify_error(&error_details(&api_error(key)));
            assert!(!is_retryable(&classified), "{key}");
            assert_eq!(classified.message, key);
        }
    }

    // Upstream capacity verdicts clear on their own, so they must reach the
    // engine retry schedule as overload instead of failing the turn fast as a
    // request fault — on the refusal path and inside the stream alike.
    #[test]
    fn transient_capacity_verdicts_stay_retryable() {
        use klaus_agent_core::provider::classify::classify_error;
        use klaus_agent_core::provider::retry::is_retryable;
        use klaus_agent_core::types::errors::ProviderErrorKind;

        for service_status in [
            "PREFILL_QUEUE_OVERLOADED",
            "PREFILL_QUEUE_PREEMPTED",
            "DECODE_PREEMPTED",
            "TPU_EXECUTE_ERROR",
            "MODEL_CAPACITY_EXHAUSTED",
            "OVERLOADED_TOO_MANY_RETRIES_PER_REQUEST",
            "OVERLOADED_TOO_MANY_RETRIES_PER_STUB",
        ] {
            let bytes = serde_json::to_vec(&json!({
                "error": {
                    "code": 400,
                    "status": service_status,
                    "message": "Upstream capacity is temporarily busy."
                }
            }))
            .unwrap();
            for error in [
                service_error(Some(400), &bytes, Default::default()),
                decode_frame(&bytes, None).unwrap_err(),
            ] {
                let classified = classify_error(&error_details(&error));
                assert_eq!(
                    classified.kind,
                    ProviderErrorKind::Overloaded,
                    "{service_status}"
                );
                assert_eq!(
                    classified.code.as_ref().unwrap(),
                    "antigravity_service_unavailable"
                );
                assert!(is_retryable(&classified), "{service_status}");
            }
        }
        let classified = classify_error(&error_details(&service_error(
            Some(408),
            b"{}",
            Default::default(),
        )));
        assert_eq!(classified.kind, ProviderErrorKind::Overloaded);
        assert_eq!(
            classified.code.as_ref().unwrap(),
            "antigravity_service_unavailable"
        );
        assert!(is_retryable(&classified));

        for (http_status, payload) in [
            (
                Some(401),
                json!({
                    "error": {
                        "code": 401,
                        "status": "UNAUTHENTICATED",
                        "message": "Request is missing required authentication credential. Expected OAuth 2 access token, login cookie or other valid authentication credential."
                    }
                }),
            ),
            (
                Some(401),
                json!({
                    "error": {
                        "code": 401,
                        "status": "UNAUTHENTICATED",
                        "message": "Upstream credential missing.",
                        "details": [{"reason": "CREDENTIALS_MISSING"}]
                    }
                }),
            ),
            (
                Some(400),
                json!({
                    "error": {
                        "code": 400,
                        "status": "INVALID_ARGUMENT",
                        "message": "Pony address resolution failed for upstream target."
                    }
                }),
            ),
            (
                Some(500),
                json!({
                    "error": {
                        "code": 500,
                        "status": "UNKNOWN",
                        "message": "incomplete envelope: unexpected EOF"
                    }
                }),
            ),
        ] {
            let bytes = serde_json::to_vec(&payload).unwrap();
            for error in [
                service_error(http_status, &bytes, Default::default()),
                decode_frame(&bytes, None).unwrap_err(),
            ] {
                let classified = classify_error(&error_details(&error));
                assert_eq!(classified.kind, ProviderErrorKind::Overloaded, "{payload}");
                assert_eq!(
                    classified.code.as_ref().unwrap(),
                    "antigravity_service_unavailable"
                );
                assert!(is_retryable(&classified), "{payload}");
            }
        }
    }

    #[test]
    fn account_verdicts_do_not_guess_suspension_from_eligibility_or_permission() {
        use klaus_agent_core::provider::classify::classify_error;
        use klaus_agent_core::types::errors::ProviderErrorKind;
        for (message, reason, expected) in [
            (
                "This service has been disabled in this account for violation of Terms of Service.",
                None,
                "antigravity_account_disabled",
            ),
            (
                "Account access denied.",
                Some("ACCOUNT_SUSPENDED"),
                "antigravity_account_disabled",
            ),
            (
                "Account access denied.",
                Some("ACCOUNT_RESTRICTED"),
                "antigravity_account_restricted",
            ),
            (
                "You are not eligible to use Antigravity.",
                None,
                "antigravity_account_restricted",
            ),
            (
                "Verify your account to continue.",
                Some("VALIDATION_REQUIRED"),
                "antigravity_verification_required",
            ),
            (
                "Access has been disabled.",
                None,
                "antigravity_permission_denied",
            ),
            (
                "This model is not available for this account.",
                None,
                "antigravity_model_access_denied",
            ),
            (
                "Credentials expired.",
                Some("ACCESS_TOKEN_EXPIRED"),
                "antigravity_auth_required",
            ),
        ] {
            let details: Vec<Value> = reason
                .into_iter()
                .map(|reason| json!({"reason": reason}))
                .collect();
            let body = serde_json::to_vec(&json!({"error": {
                "code": 403, "status": "PERMISSION_DENIED", "message": message, "details": details
            }}))
            .unwrap();
            for error in [
                service_error(Some(403), &body, Default::default()),
                decode_frame(&body, None).unwrap_err(),
            ] {
                let classified = classify_error(&error_details(&error));
                assert_eq!(classified.code.as_ref().unwrap(), expected, "{message}");
                assert_eq!(
                    classified.kind,
                    if expected == "antigravity_auth_required" {
                        ProviderErrorKind::Auth
                    } else {
                        ProviderErrorKind::InvalidRequest
                    }
                );
            }
        }
    }

    #[test]
    fn service_failures_preserve_bounded_details_and_context_classification() {
        use klaus_agent_core::provider::classify::classify_error;
        use klaus_agent_core::types::errors::ProviderErrorKind;
        let error = service_error(Some(400),br#"{"error":{"status":"INVALID_ARGUMENT","message":"The input token count exceeds the maximum number of tokens allowed 32768. private detail"}}"#,Default::default());
        let classified = classify_error(&error_details(&error));
        assert_eq!(classified.kind, ProviderErrorKind::PromptTooLong);
        assert!(!error.message.contains("private detail"));
        for (status, service_status, message, code, kind) in [
            (
                401,
                "UNAUTHENTICATED",
                "The credentials are invalid.",
                "antigravity_auth_required",
                ProviderErrorKind::Auth,
            ),
            (
                403,
                "PERMISSION_DENIED",
                "The caller does not have permission.",
                "antigravity_permission_denied",
                ProviderErrorKind::InvalidRequest,
            ),
            (
                403,
                "PERMISSION_DENIED",
                "Access to this model requires a subscription.",
                "antigravity_model_access_denied",
                ProviderErrorKind::InvalidRequest,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                "Individual quota reached. Please upgrade your subscription.",
                "antigravity_quota_exhausted",
                ProviderErrorKind::Quota,
            ),
            (
                402,
                "FAILED_PRECONDITION",
                "Your credits balance is too low to continue.",
                "antigravity_quota_exhausted",
                ProviderErrorKind::Quota,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                "Too many requests, try again in 2 seconds.",
                "antigravity_rate_limited",
                ProviderErrorKind::RateLimit,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                "Resource has been exhausted (e.g. check quota).",
                "antigravity_rate_limited",
                ProviderErrorKind::RateLimit,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                "Resource exhausted. Please try again later.",
                "antigravity_rate_limited",
                ProviderErrorKind::RateLimit,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                "Daily quota limit reached for this model.",
                "antigravity_quota_exhausted",
                ProviderErrorKind::Quota,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                "Billing account spend cap reached.",
                "antigravity_quota_exhausted",
                ProviderErrorKind::Quota,
            ),
            (
                503,
                "UNAVAILABLE",
                "Model capacity is unavailable.",
                "antigravity_service_unavailable",
                ProviderErrorKind::Overloaded,
            ),
            (
                403,
                "PERMISSION_DENIED",
                "User location is not supported for the API use.",
                "antigravity_region_unsupported",
                ProviderErrorKind::InvalidRequest,
            ),
            (
                400,
                "INVALID_ARGUMENT",
                "Invalid generation configuration.",
                "antigravity_request_rejected",
                ProviderErrorKind::InvalidRequest,
            ),
            (
                400,
                "FAILED_PRECONDITION",
                "User location is not supported for the API use.",
                "antigravity_region_unsupported",
                ProviderErrorKind::InvalidRequest,
            ),
        ] {
            let bytes=serde_json::to_vec(&json!({"error":{"code":status,"status":service_status,"message":message},"privatePrompt":"not-public"})).unwrap();
            for error in [
                service_error(Some(status), &bytes, Default::default()),
                decode_frame(&bytes, None).unwrap_err(),
            ] {
                let classified = classify_error(&error_details(&error));
                assert_eq!(classified.kind, kind);
                assert_eq!(classified.status, Some(status));
                assert_eq!(classified.code.as_ref().unwrap(), code);
                assert_eq!(classified.error_type.as_ref().unwrap(), service_status);
                assert!(classified.message.contains(message));
                assert!(!classified.message.contains("not-public"));
            }
        }
        for reason in [
            "INSUFFICIENT_G1_CREDITS_BALANCE",
            "MONETIZATION_DENIED",
            "GEMINI_ENTERPRISE_USER_QUOTA_EXHAUSTED",
            "BILLING_ACCOUNT_SPEND_LIMIT_EXCEEDED",
        ] {
            let payload = json!({
                "error": {
                    "code": 403,
                    "status": "PERMISSION_DENIED",
                    "message": "Action denied.",
                    "details": [{"reason": reason}]
                }
            })
            .to_string();
            let classified = classify_error(&error_details(&service_error(
                Some(403),
                payload.as_bytes(),
                Default::default(),
            )));
            assert_eq!(classified.kind, ProviderErrorKind::Quota, "{reason}");
            assert_eq!(
                classified.code.as_ref().unwrap(),
                "antigravity_quota_exhausted"
            );
        }
        let iam=json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Permission denied on projects/fixture/publishers/google/models/fixture.","details":[{"reason":"IAM_PERMISSION_DENIED"}]}}).to_string();
        let classified = classify_error(&error_details(&service_error(
            Some(403),
            iam.as_bytes(),
            Default::default(),
        )));
        assert_eq!(classified.kind, ProviderErrorKind::InvalidRequest);
        assert_eq!(
            classified.code.as_ref().unwrap(),
            "antigravity_permission_denied"
        );
        let banned=json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Your account has been disabled.","details":[{"reason":"ACCOUNT_DISABLED"}]}}).to_string();
        let classified = classify_error(&error_details(&service_error(
            Some(403),
            banned.as_bytes(),
            Default::default(),
        )));
        assert_eq!(classified.kind, ProviderErrorKind::InvalidRequest);
        assert_eq!(
            classified.code.as_ref().unwrap(),
            "antigravity_account_disabled"
        );
        let ineligible=br#"{"error":{"code":403,"status":"PERMISSION_DENIED","message":"Antigravity is not available for this account."}}"#;
        let classified = classify_error(&error_details(&service_error(
            Some(403),
            ineligible,
            Default::default(),
        )));
        assert_eq!(
            classified.code.as_ref().unwrap(),
            "antigravity_account_restricted"
        );
        for details in [
            json!([]),
            json!([{"reason":"RATE_LIMIT_EXCEEDED"},{"retryDelay":"2s"}]),
        ] {
            let body=json!({"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"Quota exceeded for requests per minute.","details":details}}).to_string();
            let error = service_error(Some(429), body.as_bytes(), Default::default());
            let classified = classify_error(&error_details(&error));
            assert_eq!(classified.kind, ProviderErrorKind::RateLimit);
            assert_eq!(
                classified.code.as_ref().unwrap(),
                "antigravity_rate_limited"
            );
            assert!(klaus_agent_core::provider::retry::is_retryable(&classified));
        }
        let direct=br#"{"code":403,"status":"PERMISSION_DENIED","message":"Your model access requires a subscription."}"#;
        let classified = classify_error(&error_details(&decode_frame(direct, None).unwrap_err()));
        assert_eq!(classified.kind, ProviderErrorKind::InvalidRequest);
        assert_eq!(classified.status, Some(403));
        let long=json!({"error":{"status":"INVALID_ARGUMENT","message":format!("reason\n{}","x".repeat(9000))}}).to_string();
        let error = service_error(Some(400), long.as_bytes(), Default::default());
        assert!(error.message.len() < 2200);
        assert!(!error.message.contains('\n'));
        let invalid = service_error(
            Some(400),
            b"<html>private response</html>",
            Default::default(),
        );
        assert_eq!(invalid.message, "antigravity_request_rejected");
    }

    #[tokio::test]
    async fn a_pending_error_body_is_cancelled_and_fenced_after_account_replacement() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let root = tempfile::tempdir().unwrap();
        super::super::set_config_root(root.path());
        for cancelled in [true, false] {
            auth::adopt(
                serde_json::from_value(
                    json!({"accessToken":"fixture-token","authMethod":"consumer"}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
            let generation = auth::generation().unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let mut chunk = [0u8; 4096];
                    let count = socket.read(&mut chunk).await.unwrap();
                    assert!(count > 0);
                    request.extend_from_slice(&chunk[..count]);
                    assert!(request.len() < 16384);
                }
                socket.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 4096\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n").await.unwrap();
                std::future::pending::<()>().await;
            });
            let signal = AbortSignal::new();
            let response = http_client()
                .unwrap()
                .post(endpoint)
                .body("{}")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), 403);
            let read = read_refusal_body(response, Some(&generation), &signal);
            tokio::pin!(read);
            assert!(
                futures::poll!(&mut read).is_pending(),
                "the refusal-body reader must be active before invalidation"
            );
            if cancelled {
                signal.cancel();
            } else {
                auth::adopt(
                    serde_json::from_value(
                        json!({"accessToken":"fixture-replacement","authMethod":"consumer"}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            }
            let error = tokio::time::timeout(std::time::Duration::from_secs(2), read)
                .await
                .expect("a blocked refusal body must not delay cancellation")
                .unwrap_err();
            assert_eq!(
                error.message,
                if cancelled {
                    "antigravity_request_cancelled"
                } else {
                    "antigravity_credential_changed"
                }
            );
            server.abort();
        }
        auth::logout().await.unwrap();
    }

    #[test]
    fn known_inventory_metadata_drives_thinking_and_signed_tool_replay() {
        let details =
            super::super::catalog::model_details(&json!({"models":{}}), "claude-sonnet-5-5-max")
                .unwrap();
        let mut request:RuntimeJson=runtime_codec::decode_text(&RuntimeString::from(json!({
            "contents":[{"role":"model","parts":[
                {"thought":true,"text":"Reasoning"},
                {"thought":true,"text":"","thoughtSignature":"opaque-signature"},
                {"functionCall":{"name":"fixture","args":{}},"thoughtSignature":"skip_thought_signature_validator"}
            ]}],
            "generationConfig":{"thinkingConfig":{"includeThoughts":true,"thinkingBudget":8192}},
            "toolConfig":{"functionCallingConfig":{"mode":"AUTO"}}
        }).to_string())).unwrap();
        adapt_model_request(&mut request, &details).unwrap();
        let json: Value =
            serde_json::from_slice(&runtime_codec::encode_bytes(&request).unwrap()).unwrap();
        assert_eq!(
            json["generationConfig"]["thinkingConfig"]["thinkingLevel"],
            "MAX"
        );
        assert!(json["generationConfig"]["thinkingConfig"]
            .get("thinkingBudget")
            .is_none());
        assert!(json.get("toolConfig").is_none());
        let parts = json["contents"][0]["parts"].as_array().unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0]["text"], "Reasoning");
        assert_eq!(parts[0]["thoughtSignature"], "opaque-signature");
        assert!(parts[1].get("thoughtSignature").is_none());
        let live =
            json!({"models":{"claude-sonnet-5-5-max":{"thinkingLevel":1,"supportsThinking":true}}});
        assert_eq!(
            super::super::catalog::model_details(&live, "claude-sonnet-5-5-max").unwrap(),
            live["models"]["claude-sonnet-5-5-max"]
        );
        assert!(super::super::catalog::model_details(&live, "unknown-model").is_none());
    }

    #[test]
    fn consumer_endpoints_are_bound_to_the_cloud_and_oauth_services() {
        assert!(validate_endpoint("https://daily-cloudcode-pa.googleapis.com").is_ok());
        assert!(validate_endpoint("https://oauth2.googleapis.com/token").is_ok());
        assert!(validate_endpoint("http://127.0.0.1:1234").is_ok());
        assert!(validate_endpoint("https://cloudcode-pa.googleapis.com").is_err());
        assert!(validate_endpoint("https://example.com").is_err());
        assert!(validate_endpoint("https://daily-cloudcode-pa.googleapis.com@evil.test").is_err());
    }

    #[test]
    fn fixed_level_models_do_not_receive_stale_numeric_budgets() {
        let base = json!({"contents":[],"generationConfig":{"thinkingConfig":{"includeThoughts":true,"thinkingBudget":8192}}});
        for (details, expected) in [
            (
                json!({"thinkingLevel":3,"thinkingBudget":0,"supportsAdaptiveThinking":false}),
                "HIGH",
            ),
            (
                json!({"thinkingLevel":100,"thinkingBudget":0,"supportsAdaptiveThinking":false}),
                "EXTRA_HIGH",
            ),
            (
                json!({"thinkingLevel":200,"thinkingBudget":0,"supportsAdaptiveThinking":true}),
                "MAX",
            ),
        ] {
            let mut request: RuntimeJson =
                runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
            adapt_model_request(&mut request, &details).unwrap();
            let config = request
                .get("generationConfig")
                .unwrap()
                .get("thinkingConfig")
                .unwrap();
            assert!(config.get("thinkingBudget").is_none());
            assert_eq!(
                config.get("thinkingLevel").unwrap().as_string().unwrap(),
                expected
            );
        }
    }

    #[test]
    fn anthropic_replay_removes_only_the_synthetic_function_call_signature() {
        let base = json!({"contents":[{"role":"model","parts":[
            {"thought":true,"text":"reason","thoughtSignature":"opaque-thought"},
            {"functionCall":{"id":"call","name":"read","args":{}},"thoughtSignature":"skip_thought_signature_validator"},
            {"functionCall":{"id":"signed","name":"read","args":{}},"thoughtSignature":"opaque-call"},
            {"text":"","thoughtSignature":"opaque-text"}
        ]}]});
        for provider in [json!("MODEL_PROVIDER_ANTHROPIC"), json!(3)] {
            let mut request: RuntimeJson =
                runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
            adapt_model_request(&mut request, &json!({"modelProvider":provider})).unwrap();
            let contents = request.get("contents").unwrap().as_array().unwrap();
            let parts = contents[0].get("parts").unwrap().as_array().unwrap();
            assert_eq!(
                parts[0]
                    .get("thoughtSignature")
                    .unwrap()
                    .as_string()
                    .unwrap(),
                "opaque-thought"
            );
            assert!(parts[1].get("thoughtSignature").is_none());
            assert_eq!(
                parts[2]
                    .get("thoughtSignature")
                    .unwrap()
                    .as_string()
                    .unwrap(),
                "opaque-call"
            );
            assert_eq!(
                parts[3]
                    .get("thoughtSignature")
                    .unwrap()
                    .as_string()
                    .unwrap(),
                "opaque-text"
            );
        }
        let mut google: RuntimeJson =
            runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
        adapt_model_request(
            &mut google,
            &json!({"modelProvider":"MODEL_PROVIDER_GOOGLE"}),
        )
        .unwrap();
        let original: RuntimeJson =
            runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
        assert_eq!(google, original);
    }

    #[test]
    fn anthropic_thought_trailers_complete_only_their_unsigned_text_run() {
        let base = json!({"contents":[{"role":"model","parts":[
            {"text":"visible prefix"},
            {"thought":true,"text":"signed thought","thoughtSignature":"previous-signature"},
            {"thought":true,"text":"New"},
            {"thought":true,"text":" reasoning"},
            {"thought":true,"text":"","thoughtSignature":"new-signature/+=="},
            {"functionCall":{"id":"call","name":"read","args":{}},"thoughtSignature":"skip_thought_signature_validator"},
            {"text":"","thoughtSignature":"nonthought-signature"}
        ]}]});
        let mut request: RuntimeJson =
            runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
        adapt_model_request(
            &mut request,
            &json!({"modelProvider":"MODEL_PROVIDER_ANTHROPIC"}),
        )
        .unwrap();
        let contents = request.get("contents").unwrap().as_array().unwrap();
        let parts = contents[0].get("parts").unwrap().as_array().unwrap();
        assert_eq!(parts.len(), 4);
        assert_eq!(
            parts[0].get("text").unwrap().as_string().unwrap(),
            "visible prefix"
        );
        assert_eq!(
            parts[1].get("text").unwrap().as_string().unwrap(),
            "signed thoughtNew reasoning"
        );
        assert_eq!(
            parts[1]
                .get("thoughtSignature")
                .unwrap()
                .as_string()
                .unwrap(),
            "previous-signature"
        );
        assert!(parts[2].get("functionCall").is_some());
        assert!(parts[2].get("thoughtSignature").is_none());
        assert_eq!(
            parts[3]
                .get("thoughtSignature")
                .unwrap()
                .as_string()
                .unwrap(),
            "nonthought-signature"
        );
        let mut google: RuntimeJson =
            runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
        adapt_model_request(
            &mut google,
            &json!({"modelProvider":"MODEL_PROVIDER_GOOGLE"}),
        )
        .unwrap();
        assert_eq!(
            google,
            runtime_codec::decode_text::<RuntimeJson>(&RuntimeString::from(base.to_string()))
                .unwrap()
        );
    }

    #[test]
    fn anthropic_parallel_function_responses_precede_inline_data_attachments() {
        let base = json!({"contents":[{"role":"user","parts":[
            {"functionResponse":{"id":"call_1","name":"read","response":{"output":""}}},
            {"inlineData":{"mimeType":"image/png","data":"aW1nMQ=="}},
            {"functionResponse":{"id":"call_2","name":"read","response":{"output":""}}},
            {"inlineData":{"mimeType":"image/png","data":"aW1nMg=="}}
        ]}]});
        let mut request: RuntimeJson =
            runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
        adapt_model_request(
            &mut request,
            &json!({"modelProvider":"MODEL_PROVIDER_ANTHROPIC"}),
        )
        .unwrap();
        let contents = request.get("contents").unwrap().as_array().unwrap();
        let parts = contents[0].get("parts").unwrap().as_array().unwrap();
        assert_eq!(parts.len(), 4);
        assert_eq!(
            parts[0]
                .get("functionResponse")
                .unwrap()
                .get("id")
                .unwrap()
                .as_string()
                .unwrap(),
            "call_1"
        );
        assert_eq!(
            parts[1]
                .get("functionResponse")
                .unwrap()
                .get("id")
                .unwrap()
                .as_string()
                .unwrap(),
            "call_2"
        );
        assert_eq!(
            parts[2]
                .get("inlineData")
                .unwrap()
                .get("data")
                .unwrap()
                .as_string()
                .unwrap(),
            "aW1nMQ=="
        );
        assert_eq!(
            parts[3]
                .get("inlineData")
                .unwrap()
                .get("data")
                .unwrap()
                .as_string()
                .unwrap(),
            "aW1nMg=="
        );
    }

    #[test]
    fn fixed_budget_variants_and_tool_choice_limits_are_explicit() {
        let base = json!({"contents":[],"generationConfig":{"thinkingConfig":{"includeThoughts":true,"thinkingLevel":"HIGH"}},"toolConfig":{"functionCallingConfig":{"mode":"AUTO"}}});
        let mut request: RuntimeJson =
            runtime_codec::decode_text(&RuntimeString::from(base.to_string())).unwrap();
        adapt_model_request(&mut request, &json!({"thinkingBudget":4000})).unwrap();
        let config = request
            .get("generationConfig")
            .unwrap()
            .get("thinkingConfig")
            .unwrap();
        assert_eq!(config.get("thinkingBudget").unwrap().as_i64(), Some(4000));
        assert!(config.get("thinkingLevel").is_none());
        adapt_model_request(&mut request, &json!({"supportsToolChoice":false})).unwrap();
        assert!(request.get("toolConfig").is_none());
        let mut forced: RuntimeJson = runtime_codec::decode_text(&RuntimeString::from(
            json!({"toolConfig":{"functionCallingConfig":{"mode":"ANY"}}}).to_string(),
        ))
        .unwrap();
        assert_eq!(
            adapt_model_request(&mut forced, &json!({"supportsToolChoice":false}))
                .unwrap_err()
                .message,
            "antigravity_tool_choice_unsupported"
        );
    }

    #[test]
    fn direct_envelope_has_scoped_request_id_and_omits_user_prompt_id() {
        let body = envelope_with_context(
            "project",
            "fixture-model",
            json!({"contents":[],"sessionId":compute_session_id("conv-123")}),
            "agent",
            Some("conv-123"),
            Some(4),
        );
        assert_eq!(body["requestType"], "agent");
        let req_id = body["requestId"].as_str().unwrap();
        assert!(
            req_id.starts_with("agent/"),
            "unexpected requestId: {req_id}"
        );
        assert!(
            req_id.ends_with("/conv-123/4"),
            "unexpected requestId: {req_id}"
        );
        assert!(body.get("userPromptId").is_none());
        assert!(body.get("enabledCreditTypes").is_none());
        assert!(body.get("session_id").is_none());
        let session_id = body["request"]["sessionId"].as_str().unwrap();
        assert!(
            session_id.parse::<i64>().is_ok(),
            "sessionId must be signed 64-bit decimal: {session_id}"
        );
    }

    #[test]
    fn wrapped_chunks_preserve_thought_signature_and_token_usage() {
        let chunk = decode_frame(br#"{"response":{"candidates":[{"content":{"parts":[{"functionCall":{"name":"echo","args":{"x":1}},"thoughtSignature":"signature"}]}}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2}}}"#,None).unwrap();
        let candidates = chunk.candidates.unwrap();
        let part = &candidates[0].content.as_ref().unwrap().parts[0];
        assert_eq!(part.thought_signature.as_ref().unwrap(), "signature");
        assert_eq!(chunk.usage_metadata.unwrap().prompt_token_count, Some(4));
    }

    #[test]
    fn continuation_tracker_suppresses_intermediate_leg_finish_reasons_and_accumulates_usage() {
        let mut tracker = StreamContinuationTracker::new(Some(10_000));
        let leg1 = decode_raw_frame(
            br#"{"response":{"modelVersion":"gemini-4-argon-medium","candidates":[{"content":{"role":"model","parts":[{"text":"part one "}]},"finishReason":"FINISH_REASON_CONTINUATION","continuationToken":"tok-leg-1"}],"usageMetadata":{"promptTokenCount":1000,"cachedContentTokenCount":800,"thoughtsTokenCount":300,"candidatesTokenCount":200,"totalTokenCount":1500}}}"#,
            None,
        )
        .unwrap();
        let mapped1 = tracker.record_frame(leg1);
        assert!(
            mapped1.candidates.as_ref().unwrap()[0]
                .finish_reason
                .is_none(),
            "intermediate continuation finishReason must be suppressed"
        );
        assert!(matches!(
            tracker.evaluate_leg_end(None),
            LegEndAction::Continue {
                is_mid_stream_retry: false,
                ..
            }
        ));
        assert_eq!(tracker.continuation_count, 1);
        assert_eq!(
            tracker.latest_continuation_token.as_ref().unwrap(),
            "tok-leg-1"
        );

        let leg2 = decode_raw_frame(
            br#"{"response":{"modelVersion":"gemini-4-argon-medium","candidates":[{"content":{"role":"model","parts":[{"text":"part two"}]},"finishReason":"STOP","continuationToken":"tok-leg-2"}],"usageMetadata":{"promptTokenCount":1500,"cachedContentTokenCount":1200,"thoughtsTokenCount":100,"candidatesTokenCount":400,"totalTokenCount":2000}}}"#,
            None,
        )
        .unwrap();
        let mapped2 = tracker.record_frame(leg2);
        assert_eq!(
            mapped2.candidates.as_ref().unwrap()[0]
                .finish_reason
                .as_ref()
                .unwrap(),
            "STOP"
        );
        let usage = mapped2.usage_metadata.unwrap();
        // The input side stays pinned to leg 1 (1000 - 800 = 200 uncached)
        // while cache coverage reports the best leg (1200), so the pinned
        // prompt total is 200 + 1200 = 1400 and the turn total is 2400.
        assert_eq!(usage.prompt_token_count, Some(1400));
        assert_eq!(usage.cached_content_token_count, Some(1200));
        assert_eq!(usage.thoughts_token_count, Some(400));
        assert_eq!(usage.candidates_token_count, Some(600));
        assert_eq!(usage.total_token_count, Some(2400));
        assert!(matches!(
            tracker.evaluate_leg_end(None),
            LegEndAction::FinishCleanly
        ));
    }

    #[test]
    fn continuation_tracker_keeps_best_cache_coverage_when_a_later_leg_regresses() {
        let mut tracker = StreamContinuationTracker::new(Some(10_000));
        let leg1 = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"part one "}]},"finishReason":"FINISH_REASON_CONTINUATION","continuationToken":"tok-leg-1"}],"usageMetadata":{"promptTokenCount":1000,"cachedContentTokenCount":800,"thoughtsTokenCount":300,"candidatesTokenCount":200}}}"#,
            None,
        )
        .unwrap();
        let _ = tracker.record_frame(leg1);
        assert!(matches!(
            tracker.evaluate_leg_end(None),
            LegEndAction::Continue {
                is_mid_stream_retry: false,
                ..
            }
        ));
        // A later leg whose cache coverage regressed (for example the implicit
        // cache was evicted mid-turn) must not drag the reported coverage
        // below the best seen this turn: cached stays 800 and the uncached
        // input stays pinned to leg 1's 200.
        let leg2 = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"part two"}]},"finishReason":"STOP","continuationToken":"tok-leg-2"}],"usageMetadata":{"promptTokenCount":1500,"cachedContentTokenCount":300,"thoughtsTokenCount":100,"candidatesTokenCount":400}}}"#,
            None,
        )
        .unwrap();
        let mapped2 = tracker.record_frame(leg2);
        let usage = mapped2.usage_metadata.unwrap();
        assert_eq!(usage.cached_content_token_count, Some(800));
        assert_eq!(usage.prompt_token_count, Some(1000));
    }

    #[test]
    fn continuation_tracker_clamps_prompt_when_cold_first_leg_hits_cache_later() {
        let mut tracker = StreamContinuationTracker::new(Some(10_000));
        let leg1 = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"part one "}]},"finishReason":"FINISH_REASON_CONTINUATION","continuationToken":"tok-cold-1"}],"usageMetadata":{"promptTokenCount":150000,"cachedContentTokenCount":0,"thoughtsTokenCount":100,"candidatesTokenCount":200}}}"#,
            None,
        )
        .unwrap();
        let _ = tracker.record_frame(leg1);
        assert!(matches!(
            tracker.evaluate_leg_end(None),
            LegEndAction::Continue {
                is_mid_stream_retry: false,
                ..
            }
        ));

        let leg2 = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"part two"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":151000,"cachedContentTokenCount":148000,"thoughtsTokenCount":50,"candidatesTokenCount":300}}}"#,
            None,
        )
        .unwrap();
        let mapped2 = tracker.record_frame(leg2);
        let usage = mapped2.usage_metadata.unwrap();
        assert_eq!(usage.cached_content_token_count, Some(148_000));
        assert_eq!(usage.prompt_token_count, Some(151_000));
        assert_eq!(usage.total_token_count, Some(151_650));

        // Intra-leg frame omitting `cachedContentTokenCount` after an earlier
        // cache-bearing frame must also stay bounded by `max_prompt_tokens`.
        let mut single_leg = StreamContinuationTracker::new(None);
        let f1 = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"a"}]}}],"usageMetadata":{"promptTokenCount":150000,"cachedContentTokenCount":148000,"candidatesTokenCount":10}}}"#,
            None,
        )
        .unwrap();
        let _ = single_leg.record_frame(f1);
        let f2 = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"b"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":150000,"candidatesTokenCount":25}}}"#,
            None,
        )
        .unwrap();
        let mapped_f2 = single_leg.record_frame(f2);
        let single_usage = mapped_f2.usage_metadata.unwrap();
        assert_eq!(single_usage.cached_content_token_count, Some(148_000));
        assert_eq!(single_usage.prompt_token_count, Some(150_000));
    }

    #[test]
    fn continuation_tracker_resumes_mid_stream_errors_only_when_checkpoint_is_current() {
        let mut tracker = StreamContinuationTracker::new(None);
        let checkpointed = decode_raw_frame(
            br#"{"response":{"modelVersion":"gemini-4-argon-medium","candidates":[{"content":{"role":"model","parts":[{"text":"checkpointed"}]},"continuationToken":"tok-1"}],"usageMetadata":{"promptTokenCount":500,"cachedContentTokenCount":400,"thoughtsTokenCount":50,"candidatesTokenCount":100}}}"#,
            None,
        )
        .unwrap();
        let _ = tracker.record_frame(checkpointed);
        assert!(matches!(
            tracker.evaluate_leg_end(Some(api_error("antigravity_stream_interrupted"))),
            LegEndAction::Continue {
                is_mid_stream_retry: true,
                ..
            }
        ));
        assert_eq!(tracker.mid_stream_retry_count, 1);

        // An empty 200 EOF on a mid-stream resume leg must restore the error and retry.
        assert!(matches!(
            tracker.evaluate_leg_end(None),
            LegEndAction::Continue {
                is_mid_stream_retry: true,
                ..
            }
        ));
        assert_eq!(tracker.mid_stream_retry_count, 2);

        // Uncheckpointed content after a checkpoint prevents mid-stream resume so
        // uncheckpointed text is never duplicated.
        let uncheckpointed = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"tail without token"}]}}]}}"#,
            None,
        )
        .unwrap();
        let _ = tracker.record_frame(uncheckpointed);
        assert!(matches!(
            tracker.evaluate_leg_end(Some(api_error("antigravity_stream_interrupted"))),
            LegEndAction::Fail(_)
        ));
    }

    #[test]
    fn continuation_tracker_synthesizes_max_tokens_when_continuation_budget_is_exhausted() {
        let mut tracker = StreamContinuationTracker::new(None);
        let leg1 = decode_raw_frame(
            br#"{"response":{"modelVersion":"gemini-4-argon-medium","candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]},"finishReason":18,"continuationToken":"tok-1"}],"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":20,"thoughtsTokenCount":10,"candidatesTokenCount":30}}}"#,
            None,
        )
        .unwrap();
        let _ = tracker.record_frame(leg1);
        assert!(matches!(
            tracker.evaluate_leg_end(None),
            LegEndAction::Continue {
                is_mid_stream_retry: false,
                ..
            }
        ));
        let budget_err = service_error(
            Some(400),
            br#"{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"Request contains more than the max tokens limit allowed."}}"#,
            Default::default(),
        );
        assert!(matches!(
            tracker.evaluate_dial_error(budget_err),
            DialErrorAction::EmitSyntheticMaxTokens
        ));
        let synthetic = tracker.new_synthetic_max_tokens_response();
        assert_eq!(
            synthetic.candidates.as_ref().unwrap()[0]
                .finish_reason
                .as_ref()
                .unwrap(),
            "MAX_TOKENS"
        );
        assert_eq!(
            synthetic.usage_metadata.unwrap().candidates_token_count,
            Some(30)
        );
    }

    #[test]
    fn stream_response_header_timeout_scales_for_neon_and_high_thinking() {
        let decode = |value: serde_json::Value| -> RuntimeJson {
            runtime_codec::decode_text(&RuntimeString::from(value.to_string())).unwrap()
        };

        let empty = decode(json!({}));
        let low = decode(
            json!({"generationConfig": {"thinkingConfig": {"includeThoughts": true, "thinkingLevel": "LOW"}}}),
        );
        let medium = decode(
            json!({"generationConfig": {"thinkingConfig": {"includeThoughts": true, "thinkingLevel": "MEDIUM"}}}),
        );
        let high = decode(
            json!({"generationConfig": {"thinkingConfig": {"includeThoughts": true, "thinkingLevel": "HIGH"}}}),
        );
        let extra_high = decode(
            json!({"generationConfig": {"thinkingConfig": {"includeThoughts": true, "thinkingLevel": "EXTRA_HIGH"}}}),
        );
        let max_level = decode(
            json!({"generationConfig": {"thinkingConfig": {"includeThoughts": true, "thinkingLevel": "MAX"}}}),
        );
        let disabled = decode(
            json!({"generationConfig": {"thinkingConfig": {"includeThoughts": false, "thinkingLevel": "HIGH"}}}),
        );

        // Standard non-Neon models default to 120s.
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-argon-medium", &medium),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-carbon-low", &low),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-hydrogen-medium", &medium),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-2.5-flash", &empty),
            std::time::Duration::from_secs(120)
        );

        // Neon models and high/ultra-thinking tiers relax to 180s.
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-neon-low", &low),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-neon-medium", &medium),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-neon-high", &high),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-neon-high", &empty),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-neon-xhigh", &extra_high),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-argon-high", &high),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-carbon-high", &high),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("claude-opus-5-5-high", &empty),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-3-flash", &high),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-hydrogen-xhigh", &extra_high),
            std::time::Duration::from_secs(180)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("claude-opus-5-5-max", &max_level),
            std::time::Duration::from_secs(180)
        );

        // Explicitly disabling thoughts or lowering thinking level drops non-Neon high back to
        // 120s, while Neon stays at 180s.
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-carbon-high", &disabled),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-carbon-high", &low),
            std::time::Duration::from_secs(120)
        );
        assert_eq!(
            resolve_stream_response_header_timeout("gemini-4-neon-high", &disabled),
            std::time::Duration::from_secs(180)
        );
    }

    #[tokio::test]
    async fn stream_response_header_timeout_classifies_as_timeout_and_auto_retries_bounded() {
        use futures::StreamExt;
        use klaus_agent_core::provider::classify::classify_error;
        use klaus_agent_core::provider::gemini::{GeminiProvider, GeminiProviderOptions};
        use klaus_agent_core::provider::retry::{is_retryable, RetryOptions};
        use klaus_agent_core::types::abort::AbortSignal;
        use klaus_agent_core::types::errors::ProviderErrorKind;
        use klaus_agent_core::types::provider::{ModelProvider, ModelRequest, ModelStreamEvent};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let classified = classify_error(&error_details(&api_error("antigravity_response_timeout")));
        assert_eq!(classified.kind, ProviderErrorKind::Timeout);
        assert_eq!(
            classified
                .code
                .as_ref()
                .and_then(|c| c.try_to_utf8().ok())
                .as_deref(),
            Some("antigravity_response_timeout")
        );
        assert!(is_retryable(&classified));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepted_srv = accepted.clone();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let attempt_num =
                    accepted_srv.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = socket.read(&mut buf).await;
                    if attempt_num < STREAM_HEADER_TIMEOUT_MAX_ATTEMPTS as usize {
                        // Stall without writing HTTP response headers until the client drops.
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    } else {
                        let sse = "data: {\"response\":{\"modelVersion\":\"gemini-4-carbon-high\",\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"recovered\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":12,\"candidatesTokenCount\":1,\"totalTokenCount\":13}}}\n\ndata: [DONE]\n\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            sse.len(),
                            sse
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let root = tempfile::tempdir().unwrap();
        crate::app_server::antigravity::set_config_root(root.path());
        klaus_agent_core::runtime_process::set_process_environment_var(
            "KLAUS_ANTIGRAVITY_API_URL",
            format!("http://{addr}"),
        );
        auth::adopt(auth::Credential {
            access_token: "fixture-tok".into(),
            refresh_token: None,
            expires_at: None,
            account: Some("test@example.com".into()),
            auth_method: "consumer".into(),
            project: Some("fixture-project".into()),
            client_id: None,
            client_secret: None,
        })
        .await
        .unwrap();
        let generation = auth::generation().unwrap();

        let provider = GeminiProvider::new(GeminiProviderOptions {
            default_model: Some("gemini-4-carbon-high".into()),
            client: Some(std::sync::Arc::new(CloudClient {
                generation,
                session: None,
            })),
            retry: Some(RetryOptions {
                max_timeout_attempts: Some(STREAM_HEADER_TIMEOUT_MAX_ATTEMPTS),
                base_delay_ms: Some(1),
                max_delay_ms: Some(5),
                jitter: Some(0.0),
                ..Default::default()
            }),
            ..Default::default()
        });

        // 1. Attempts 1..9 stall on headers (30ms timeout), automatically retry,
        //    emit `RetryScheduled` events, and succeed on Attempt 10.
        let req: ModelRequest =
            klaus_agent_core::runtime_values::runtime_codec::decode_text(&RuntimeString::from(
                serde_json::json!({
                    "model": "gemini-4-carbon-high",
                    "system": [],
                    "messages": [],
                    "tools": [],
                    "maxOutputTokens": 64
                })
                .to_string(),
            ))
            .unwrap();
        let events: Vec<ModelStreamEvent> = TEST_STREAM_RESPONSE_HEADER_TIMEOUT
            .scope(std::time::Duration::from_millis(30), async {
                provider.stream(req, AbortSignal::new()).collect().await
            })
            .await;

        assert_eq!(
            accepted.load(std::sync::atomic::Ordering::SeqCst),
            STREAM_HEADER_TIMEOUT_MAX_ATTEMPTS as usize
        );
        let retries: Vec<_> = events
            .iter()
            .filter(|ev| matches!(ev, ModelStreamEvent::RetryScheduled { .. }))
            .collect();
        assert_eq!(
            retries.len(),
            (STREAM_HEADER_TIMEOUT_MAX_ATTEMPTS - 1) as usize,
            "expected 9 automatic header-timeout retries"
        );
        assert!(events.iter().any(
            |ev| matches!(ev, ModelStreamEvent::TextDelta { text, .. } if text == "recovered")
        ));

        server.abort();
        klaus_agent_core::runtime_process::remove_process_environment_var(
            "KLAUS_ANTIGRAVITY_API_URL",
        );
        auth::logout().await.unwrap();
    }

    fn build_synthetic_asar(toc: &Value, payload: &[u8]) -> Vec<u8> {
        let toc_bytes = serde_json::to_vec(toc).unwrap();
        let json_len = u32::try_from(toc_bytes.len()).unwrap();
        // Chromium pickle header: [4, header_size, header_size - 4, json_len], padded to 4 bytes.
        let padded_json_len = (json_len + 3) & !3;
        let header_size = 8 + padded_json_len;
        let mut out = Vec::new();
        out.extend_from_slice(&4u32.to_le_bytes());
        out.extend_from_slice(&header_size.to_le_bytes());
        out.extend_from_slice(&(header_size - 4).to_le_bytes());
        out.extend_from_slice(&json_len.to_le_bytes());
        out.extend_from_slice(&toc_bytes);
        out.resize(16 + padded_json_len as usize, 0);
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn asar_and_resources_hub_build_inspector_verifies_same_install_pair() {
        let dir = tempfile::tempdir().unwrap();
        let resources = dir.path().join("resources");
        let bin_dir = resources.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();

        let pkg = br#"{"name":"antigravity","version":"2.40.1"}"#;
        let toc = json!({
            "files": {
                "package.json": {
                    "size": pkg.len(),
                    "offset": "0"
                }
            }
        });
        let asar_path = resources.join("app.asar");
        std::fs::write(&asar_path, build_synthetic_asar(&toc, pkg)).unwrap();
        assert_eq!(
            read_asar_package_version(&asar_path).as_deref(),
            Some("2.40.1")
        );

        // Non-hub ASAR packages are rejected even when structurally valid.
        let wrong_pkg = br#"{"name":"other-electron-app","version":"9.9.9"}"#;
        let wrong_asar = dir.path().join("other.asar");
        std::fs::write(&wrong_asar, build_synthetic_asar(&toc, wrong_pkg)).unwrap();
        assert!(read_asar_package_version(&wrong_asar).is_none());

        // Missing stamp binary rejects partial detection rather than mixing sources.
        assert!(read_hub_build_from_resources_dir(&resources).is_none());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let stamp_bin = bin_dir.join("language_server");
            std::fs::write(
                &stamp_bin,
                "#!/bin/sh\nif [ \"$1\" = \"--stamp\" ]; then\n  echo \"Built at CL: 1099887766\"\nfi\n",
            )
            .unwrap();
            std::fs::set_permissions(&stamp_bin, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert_eq!(
                read_hub_build_from_resources_dir(&resources),
                Some(("2.40.1".to_string(), "1099887766".to_string()))
            );
        }
    }

    #[test]
    fn account_switch_isolates_wire_conversation_session_id_and_strips_foreign_signatures() {
        clear_session_leases();
        let decode_rt = |val: Value| -> RuntimeJson {
            runtime_codec::decode_text(&RuntimeString::from(val.to_string())).unwrap()
        };
        let encode_serde = |val: &RuntimeJson| -> Value {
            serde_json::from_slice(&runtime_codec::encode_bytes(val).unwrap()).unwrap()
        };

        // Initial account keeps the canonical conversation ID, step, and sessionId, and replays its own signatures intact.
        let (alpha_conv, alpha_step, alpha_sid) =
            wire_conversation_context("conv-iso", "gen-alpha", 3);
        assert_eq!(alpha_conv, "conv-iso");
        assert_eq!(alpha_step, 3);
        assert_eq!(alpha_sid, compute_session_id("conv-iso"));
        let _ = decode_raw_frame(
            br#"{"response":{"candidates":[{"content":{"role":"model","parts":[{"thought":true,"text":"alpha-thought","thoughtSignature":"sig-alpha-thought"},{"functionCall":{"id":"c1","name":"read","args":{}},"thoughtSignature":"sig-alpha-call"}]}}]}}"#,
            Some("gen-alpha"),
        )
        .unwrap();
        let turn_payload = json!({
            "contents": [
                {"role": "user", "parts": [{"text": "hello"}]},
                {"role": "model", "parts": [
                    {"thought": true, "text": "alpha-thought", "thoughtSignature": "sig-alpha-thought"},
                    {"functionCall": {"id": "c1", "name": "read", "args": {}}, "thoughtSignature": "sig-alpha-call"}
                ]},
                {"role": "user", "parts": [{"functionResponse": {"id": "c1", "name": "read", "response": {"output": "ok"}}}]}
            ]
        });
        let mut same_acct = decode_rt(turn_payload.clone());
        isolate_foreign_account_signatures("conv-iso", "gen-alpha", &mut same_acct);
        assert_eq!(encode_serde(&same_acct), turn_payload);

        // Automatic or manual failover to a second account assigns a fresh UUID v4 wire conversation ID,
        // resets wire step to 0, derives a matching sessionId, and strips Account A's signatures.
        let (beta_conv, beta_step0, beta_sid) =
            wire_conversation_context("conv-iso", "gen-beta", 4);
        assert_ne!(beta_conv, "conv-iso");
        assert!(uuid::Uuid::parse_str(&beta_conv).is_ok());
        assert_eq!(beta_step0, 0);
        assert_eq!(beta_sid, compute_session_id(&beta_conv));
        assert_ne!(beta_sid, compute_session_id("conv-iso"));

        // Follow-up turn on Account B reuses the same isolated conversation UUID and sessionId with step 1.
        let (beta_conv_next, beta_step1, beta_sid_next) =
            wire_conversation_context("conv-iso", "gen-beta", 5);
        assert_eq!(beta_conv_next, beta_conv);
        assert_eq!(beta_step1, 1);
        assert_eq!(beta_sid_next, beta_sid);

        // Readonly/subagent forks on Account B also derive isolated IDs without advancing the segment.
        let (fork_conv, _, fork_sid) =
            wire_conversation_context("conv-iso:readonly:fork", "gen-beta", 0);
        assert_ne!(fork_conv, "conv-iso:readonly:fork");
        assert_ne!(fork_conv, beta_conv);
        assert_eq!(fork_sid, compute_session_id(&fork_conv));

        let mut cross_acct = decode_rt(turn_payload);
        isolate_foreign_account_signatures("conv-iso", "gen-beta", &mut cross_acct);
        let scrubbed = encode_serde(&cross_acct);
        let model_parts = scrubbed["contents"][1]["parts"].as_array().unwrap();
        assert_eq!(
            model_parts.len(),
            1,
            "foreign signed thought block must be stripped"
        );
        assert_eq!(model_parts[0]["functionCall"]["name"], "read");
        assert_eq!(
            model_parts[0]["thoughtSignature"],
            "skip_thought_signature_validator"
        );
        clear_session_leases();
    }
}
