//! Direct Gemini API Key credentials and connection verification.
//!
//! Authenticates exclusively with an official Gemini API key passed via the
//! `x-goog-api-key` header against `{base}/v1beta/models`.
//!
//! When driven by the desktop host, the host encrypts the key in the OS
//! credential store (macOS Keychain / Windows DPAPI via Electron `safeStorage`)
//! and passes `persistSecret: false` so only non-secret metadata is written to
//! `gemini-api-key.json` while the live secret lives in engine memory. CLI and
//! headless callers omit `persistSecret` (default `true`) and store the key in
//! `gemini-api-key.json` with `0o600` permissions.

use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

pub const DEFAULT_API_BASE: &str = "https://generativelanguage.googleapis.com";
pub(crate) const MODELS_PATH: &str = "/v1beta/models";
const HTTP_TIMEOUT_MS: u64 = 20_000;

#[derive(Clone, Debug)]
struct InMemoryCredential {
    api_key: String,
    api_base: String,
}

fn memory_store() -> &'static Mutex<HashMap<PathBuf, InMemoryCredential>> {
    static STORE: OnceLock<Mutex<HashMap<PathBuf, InMemoryCredential>>> = OnceLock::new();
    STORE.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn user_agent() -> String {
    std::env::var("GEMINI_USER_AGENT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            format!(
                "Klaus-Desktop/{}",
                option_env!("CARGO_PKG_VERSION").unwrap_or("0.0.0")
            )
        })
}

pub(crate) fn api_client_header() -> String {
    format!(
        "klaus-desktop/{}",
        option_env!("CARGO_PKG_VERSION").unwrap_or("0.0.0")
    )
}

pub(crate) fn store_path() -> PathBuf {
    super::config_root().join("gemini-api-key.json")
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn read_store() -> Option<Value> {
    let raw = std::fs::read_to_string(store_path()).ok()?;
    serde_json::from_str::<Value>(&raw).ok()
}

fn write_store(value: &Value) -> Result<(), String> {
    let path = store_path();
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    }
    let serialized = serde_json::to_string_pretty(value).map_err(|error| error.to_string())?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, &serialized).map_err(|error| error.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, &path).map_err(|error| {
        let _ = std::fs::remove_file(&tmp);
        error.to_string()
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

fn string_field(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Normalize an optional base URL so `{base}/v1beta/models` and
/// `GeminiProvider`'s `{base}/v1beta/models/{model}:streamGenerateContent`
/// compose identically without double `/v1beta` segments.
pub(crate) fn normalize_base_url(raw: Option<&str>) -> Result<String, String> {
    let candidate = raw
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .or_else(|| {
            std::env::var("GEMINI_API_BASE")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_API_BASE.to_string());

    let parsed =
        reqwest::Url::parse(&candidate).map_err(|_| "gemini_base_url_invalid".to_string())?;
    match parsed.scheme() {
        "http" | "https" if parsed.host_str().is_some() => {}
        _ => return Err("gemini_base_url_invalid".to_string()),
    }
    let mut trimmed = candidate.trim_end_matches('/').to_string();
    for suffix in ["/v1beta", "/v1"] {
        if let Some(stripped) = trimmed.strip_suffix(suffix) {
            trimmed = stripped.trim_end_matches('/').to_string();
            break;
        }
    }
    if trimmed.is_empty() {
        return Err("gemini_base_url_invalid".to_string());
    }
    Ok(trimmed)
}

/// The active Gemini API key: prefers the in-memory key hydrated by the OS
/// credential store, falling back to `gemini-api-key.json` for CLI/headless use.
pub fn api_key() -> Option<String> {
    let root = super::config_root();
    if let Ok(guard) = memory_store().lock() {
        if let Some(entry) = guard.get(&root) {
            if !entry.api_key.is_empty() {
                return Some(entry.api_key.clone());
            }
        }
    }
    read_store().and_then(|store| string_field(&store, "apiKey"))
}

/// The active Gemini API base URL (`GEMINI_API_BASE` override > active credential > default).
pub fn api_base() -> String {
    if let Ok(value) = std::env::var("GEMINI_API_BASE") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            if let Ok(normalized) = normalize_base_url(Some(trimmed)) {
                return normalized;
            }
        }
    }
    let root = super::config_root();
    if let Ok(guard) = memory_store().lock() {
        if let Some(entry) = guard.get(&root) {
            if !entry.api_base.is_empty() {
                return entry.api_base.clone();
            }
        }
    }
    read_store()
        .and_then(|store| string_field(&store, "apiBase"))
        .and_then(|base| normalize_base_url(Some(&base)).ok())
        .unwrap_or_else(|| DEFAULT_API_BASE.to_string())
}

#[cfg(test)]
pub(crate) fn clear_in_memory_for_root(root: &std::path::Path) {
    if let Ok(mut guard) = memory_store().lock() {
        guard.remove(root);
    }
}

fn client() -> Result<reqwest::Client, String> {
    klaus_agent_core::provider::proxy_routing::client_builder_for_source("gemini")
        .timeout(std::time::Duration::from_millis(HTTP_TIMEOUT_MS))
        .user_agent(user_agent())
        .build()
        .map_err(|error| error.to_string())
}

fn mask_key(key: &str) -> String {
    if key.chars().count() <= 10 {
        return "•".repeat(8);
    }
    let head: String = key.chars().take(6).collect();
    let tail: String = key
        .chars()
        .rev()
        .take(4)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{head}…{tail}")
}

/// Classify a non-2xx response from `{base}/v1beta/models`.
///
/// The Gemini Generative Language API returns HTTP **400** (`INVALID_ARGUMENT`
/// with `reason: "API_KEY_INVALID"`) for an invalid key rather than 401, and
/// HTTP **400** (`FAILED_PRECONDITION`, `"User location is not supported for
/// the API use."`) when a request originates from an unsupported region.
pub(crate) fn classify_http_error(status_code: u16, body: &str) -> String {
    let lower = body.to_ascii_lowercase();
    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let reason_is_invalid_key = parsed
        .pointer("/error/details")
        .and_then(Value::as_array)
        .is_some_and(|details| {
            details.iter().any(|item| {
                item.get("reason")
                    .and_then(Value::as_str)
                    .is_some_and(|r| r == "API_KEY_INVALID" || r == "API_KEY_EXPIRED")
            })
        });
    if lower.contains("user location is not supported")
        || lower.contains("location is not supported")
    {
        return "gemini_region_unsupported".to_string();
    }
    if reason_is_invalid_key
        || lower.contains("api_key_invalid")
        || lower.contains("api key not valid")
        || lower.contains("api key expired")
        || status_code == 401
        || status_code == 403
    {
        return "gemini_key_rejected".to_string();
    }
    if status_code == 429 {
        return "gemini_rate_limited".to_string();
    }
    let detail: String = body.chars().take(200).collect();
    format!("gemini_key_check_failed:{status_code}:{detail}")
}

async fn verify_key(http: &reqwest::Client, base: &str, key: &str) -> Result<Vec<Value>, String> {
    let response = http
        .get(format!("{base}{MODELS_PATH}"))
        .header("x-goog-api-key", key)
        .header("x-goog-api-client", api_client_header())
        .query(&[("pageSize", "200")])
        .send()
        .await
        .map_err(|error| format!("gemini_network_error:{error}"))?;
    let status_code = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if !(200..300).contains(&status_code) {
        return Err(classify_http_error(status_code, &body));
    }
    let parsed: Value = serde_json::from_str(&body)
        .map_err(|_| "gemini_key_check_failed:invalid_json".to_string())?;
    let Some(rows) = parsed.get("models").and_then(Value::as_array) else {
        let detail: String = body.chars().take(200).collect();
        return Err(format!("gemini_key_check_failed:missing_models:{detail}"));
    };
    let models = super::catalog::project_models(rows);
    Ok(models)
}

/// Save (or hydrate) a Gemini API key.
///
/// - When `hydrate` is `true`, loads the decrypted key into engine memory
///   without hitting the network (used by the desktop host on startup/engine
///   restart after unlocking the OS credential store).
/// - When `hydrate` is `false`, validates the key against `{base}/v1beta/models`
///   first, caches the returned catalog, and notifies subscribers of the
///   updated model list.
/// - When `persist_secret` is `false`, writes only non-secret metadata to
///   `gemini-api-key.json` (never the raw key).
pub async fn set_api_key(
    key: &str,
    base_url: Option<&str>,
    persist_secret: bool,
    hydrate: bool,
) -> Result<Value, Value> {
    let key = key.trim();
    if key.is_empty() {
        return Ok(json!({ "ok": false, "error": "gemini_api_key_empty" }));
    }
    let base = match normalize_base_url(base_url) {
        Ok(url) => url,
        Err(code) => return Ok(json!({ "ok": false, "error": code })),
    };

    let root = super::config_root();

    if hydrate {
        if let Ok(mut guard) = memory_store().lock() {
            guard.insert(
                root.clone(),
                InMemoryCredential {
                    api_key: key.to_string(),
                    api_base: base.clone(),
                },
            );
        }
        // Keep existing non-secret metadata if present; strip any legacy plaintext key
        // when the host has migrated it into OS secure storage.
        let mut store = read_store()
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        if !persist_secret {
            store.remove("apiKey");
            store.insert("storage".into(), json!("secure"));
        } else {
            store.insert("apiKey".into(), json!(key));
            store.insert("storage".into(), json!("file"));
        }
        store.insert("apiKeyMasked".into(), json!(mask_key(key)));
        store.insert("apiBase".into(), json!(base));
        if !store.contains_key("updatedAt") {
            store.insert("updatedAt".into(), json!(now_ms()));
        }
        let _ = write_store(&Value::Object(store));
        let mut out = status();
        if let Some(obj) = out.as_object_mut() {
            obj.insert("ok".into(), json!(true));
        }
        return Ok(out);
    }

    let http = client().map_err(|error| json!({ "ok": false, "error": error }))?;
    match verify_key(&http, &base, key).await {
        Ok(models) => {
            if let Ok(mut guard) = memory_store().lock() {
                guard.insert(
                    root.clone(),
                    InMemoryCredential {
                        api_key: key.to_string(),
                        api_base: base.clone(),
                    },
                );
            }
            let mut store = Map::new();
            if persist_secret {
                store.insert("apiKey".into(), json!(key));
                store.insert("storage".into(), json!("file"));
            } else {
                store.insert("storage".into(), json!("secure"));
            }
            store.insert("apiKeyMasked".into(), json!(mask_key(key)));
            store.insert("apiBase".into(), json!(base));
            store.insert("modelCount".into(), json!(models.len()));
            store.insert("updatedAt".into(), json!(now_ms()));
            super::catalog::forget_cache();
            if let Err(error) = write_store(&Value::Object(store)) {
                return Ok(json!({ "ok": false, "error": error }));
            }
            if !models.is_empty() {
                let fp = catalog_fingerprint();
                super::catalog::remember_verified(&models, fp);
                super::super::model_sources::notify_catalog_changed(root, "gemini");
            }
            let mut out = status();
            if let Some(obj) = out.as_object_mut() {
                obj.insert("ok".into(), json!(true));
            }
            Ok(out)
        }
        Err(error) => Ok(json!({ "ok": false, "error": error })),
    }
}

pub fn status() -> Value {
    let Some(key) = api_key() else {
        return json!({ "loggedIn": false });
    };
    let store = read_store();
    let base = api_base();
    let masked = mask_key(&key);
    let mut out = Map::new();
    out.insert("loggedIn".into(), json!(true));
    out.insert("account".into(), json!(masked));
    out.insert("apiKeyMasked".into(), json!(masked));
    out.insert("apiBase".into(), json!(base));
    out.insert("customBaseUrl".into(), json!(base != DEFAULT_API_BASE));
    if let Some(count) = store
        .as_ref()
        .and_then(|s| s.get("modelCount"))
        .and_then(Value::as_i64)
    {
        out.insert("modelCount".into(), json!(count));
    }
    let storage = store
        .as_ref()
        .and_then(|s| string_field(s, "storage"))
        .unwrap_or_else(|| "file".to_string());
    out.insert("storage".into(), json!(storage));
    Value::Object(out)
}

pub(crate) fn catalog_fingerprint() -> Option<String> {
    use sha2::{Digest, Sha256};
    let key = api_key()?;
    let base = api_base();
    Some(format!("{:x}:{base}", Sha256::digest(key.as_bytes())))
}

pub fn logout() -> Result<Value, Value> {
    let root = super::config_root();
    if let Ok(mut guard) = memory_store().lock() {
        guard.remove(&root);
    }
    super::catalog::forget_cache();
    let _ = std::fs::remove_file(root.join("gemini-model-catalog.json"));
    match std::fs::remove_file(store_path()) {
        Ok(()) => Ok(json!({ "ok": true })),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(json!({ "ok": true })),
        Err(error) => Ok(json!({ "ok": false, "error": error.to_string() })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_base_url_strips_version_suffix_and_rejects_bad_schemes() {
        assert_eq!(
            normalize_base_url(None).unwrap(),
            "https://generativelanguage.googleapis.com"
        );
        assert_eq!(
            normalize_base_url(Some("https://generativelanguage.googleapis.com/v1beta/")).unwrap(),
            "https://generativelanguage.googleapis.com"
        );
        assert_eq!(
            normalize_base_url(Some("https://proxy.example.com/gemini/v1")).unwrap(),
            "https://proxy.example.com/gemini"
        );
        assert_eq!(
            normalize_base_url(Some("ftp://example.com")).unwrap_err(),
            "gemini_base_url_invalid"
        );
        assert_eq!(
            normalize_base_url(Some("not-a-url")).unwrap_err(),
            "gemini_base_url_invalid"
        );
    }

    #[test]
    fn classify_http_error_distinguishes_invalid_key_region_and_rate_limit() {
        let bad_key_400 = r#"{"error":{"code":400,"message":"API key not valid. Please pass a valid API key.","status":"INVALID_ARGUMENT","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"API_KEY_INVALID"}]}}"#;
        assert_eq!(classify_http_error(400, bad_key_400), "gemini_key_rejected");

        let region_400 = r#"{"error":{"code":400,"message":"User location is not supported for the API use.","status":"FAILED_PRECONDITION"}}"#;
        assert_eq!(
            classify_http_error(400, region_400),
            "gemini_region_unsupported"
        );

        assert_eq!(classify_http_error(401, "{}"), "gemini_key_rejected");
        assert_eq!(classify_http_error(403, "{}"), "gemini_key_rejected");
        assert_eq!(classify_http_error(429, "{}"), "gemini_rate_limited");
    }

    #[tokio::test]
    async fn hydrate_keeps_secret_in_memory_without_writing_plaintext_to_disk() {
        let _lock = super::super::test_env_lock().lock().await;
        let temp = tempfile::tempdir().expect("tempdir");
        super::super::set_config_root(temp.path());
        clear_in_memory_for_root(temp.path());

        let secret = "AIzaSyTestKeySecret1234567890";
        let result = set_api_key(secret, None, false, true)
            .await
            .expect("hydrate succeeds");
        assert_eq!(result["ok"], true);
        assert_eq!(result["loggedIn"], true);
        assert_eq!(result["storage"], "secure");
        assert_eq!(api_key().as_deref(), Some(secret));

        let on_disk = std::fs::read_to_string(store_path()).expect("metadata file exists");
        assert!(
            !on_disk.contains(secret),
            "plaintext API key must never be written to disk when persistSecret=false"
        );

        let out = logout().expect("logout");
        assert_eq!(out["ok"], true);
        assert!(api_key().is_none());
        assert_eq!(status()["loggedIn"], false);
    }
}
