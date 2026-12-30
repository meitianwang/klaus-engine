//! Model catalog and capability projection for the direct Gemini API Key source.
//!
//! Reads `{base}/v1beta/models` with `x-goog-api-key`, filters out dedicated
//! media/embedding/legacy entries, and projects each model's context window,
//! multimodal capabilities, and Gemini thinking wire dialect (`budget` for
//! Gemini 2.5 vs `level` for Gemini 3+/4+).

use serde_json::{json, Map, Value};
use std::sync::{Mutex, OnceLock};

const CATALOG_TTL_MS: i64 = 300_000;
const FETCH_TIMEOUT_MS: u64 = 15_000;
const WARM_TIMEOUT_MS: u64 = 6_000;
const MAX_PAGES: usize = 8;
const PROJECTION_VERSION: u64 = 1;

const FALLBACK_MODEL: &str = super::DEFAULT_SELECTION;
const DEFAULT_CONTEXT_WINDOW: i64 = 1_048_576;
const DEFAULT_OUTPUT_TOKENS: i64 = 65_536;

const BUDGET_LADDER: [&str; 3] = ["low", "medium", "high"];
const LEVEL_LADDER_V3: [&str; 2] = ["low", "high"];
const LEVEL_LADDER_V4: [&str; 5] = ["minimal", "low", "medium", "high", "xhigh"];

#[derive(Debug, Clone)]
enum ThinkingProfile {
    None,
    Budget {
        min: u64,
        max: u64,
        can_disable: bool,
    },
    Level {
        can_disable: bool,
        ladder: &'static [&'static str],
    },
}

#[derive(Debug, Clone)]
struct ModelFacts {
    context_tokens: i64,
    max_output_tokens: i64,
    vision: bool,
    native_pdf: bool,
    structured_output: bool,
    thinking: ThinkingProfile,
}

fn facts(
    key: &str,
    raw_thinking: Option<bool>,
    raw_input: Option<i64>,
    raw_output: Option<i64>,
) -> ModelFacts {
    let lower = key.to_ascii_lowercase();
    let is_gemma = lower.starts_with("gemma-");
    let is_gemini = lower.starts_with("gemini-");

    let context_tokens = raw_input.filter(|v| *v > 0).unwrap_or(if is_gemma {
        128_000
    } else {
        DEFAULT_CONTEXT_WINDOW
    });
    let max_output_tokens = raw_output.filter(|v| *v > 0).unwrap_or(if is_gemma {
        8_192
    } else {
        DEFAULT_OUTPUT_TOKENS
    });

    let vision = is_gemini || lower.starts_with("gemma-3");
    let native_pdf = is_gemini;
    let structured_output = is_gemini;

    let thinking = if raw_thinking == Some(false) || is_gemma {
        ThinkingProfile::None
    } else if lower.starts_with("gemini-4") {
        ThinkingProfile::Level {
            can_disable: false,
            ladder: &LEVEL_LADDER_V4,
        }
    } else if lower.starts_with("gemini-3") {
        let is_pro = lower.contains("-pro");
        ThinkingProfile::Level {
            can_disable: !is_pro,
            ladder: &LEVEL_LADDER_V3,
        }
    } else if lower.starts_with("gemini-2.5") {
        if lower.contains("-pro") {
            ThinkingProfile::Budget {
                min: 128,
                max: 32_768,
                can_disable: false,
            }
        } else {
            ThinkingProfile::Budget {
                min: 0,
                max: 24_576,
                can_disable: true,
            }
        }
    } else if raw_thinking == Some(true) {
        ThinkingProfile::Level {
            can_disable: true,
            ladder: &LEVEL_LADDER_V3,
        }
    } else {
        ThinkingProfile::None
    };

    ModelFacts {
        context_tokens,
        max_output_tokens,
        vision,
        native_pdf,
        structured_output,
        thinking,
    }
}

/// Whether a raw `/v1beta/models` entry is a usable conversation chat model.
fn is_chat_model(key: &str, raw: &Value) -> bool {
    let lower = key.to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    if let Some(methods) = raw
        .get("supportedGenerationMethods")
        .and_then(Value::as_array)
    {
        if !methods.is_empty()
            && !methods
                .iter()
                .any(|m| m.as_str() == Some("generateContent"))
        {
            return false;
        }
    }
    // Exclude dedicated media, embedding, audio-only, robotics, tuning, and retired generations.
    let excluded_prefixes = [
        "embedding-",
        "text-embedding-",
        "gemini-embedding-",
        "aqa",
        "imagen-",
        "veo-",
        "lyria-",
        "learnlm-",
        "deep-research-",
        "gemini-1.0",
        "gemini-1.5",
        "gemini-2.0",
        "gemini-pro-vision",
    ];
    if excluded_prefixes.iter().any(|p| lower.starts_with(p)) || lower == "gemini-pro" {
        return false;
    }
    let excluded_substrings = [
        "-tts",
        "-image",
        "-audio",
        "-live",
        "-robotics",
        "-tuning",
        "native-audio",
        "dialog",
        "computer-use",
        "embedding",
    ];
    if excluded_substrings.iter().any(|s| lower.contains(s)) {
        return false;
    }
    // Keep Gemini and Gemma families (or any custom proxy chat model id that passes above).
    true
}

fn rank_model(key: &str) -> (u8, String) {
    let lower = key.to_ascii_lowercase();
    let bucket = if lower.starts_with("gemini-4") {
        0
    } else if lower.starts_with("gemini-3.1-pro") {
        1
    } else if lower.starts_with("gemini-3-pro") {
        2
    } else if lower.starts_with("gemini-3.1-flash") {
        3
    } else if lower.starts_with("gemini-3-flash") {
        4
    } else if lower == "gemini-2.5-pro" {
        5
    } else if lower.starts_with("gemini-2.5-pro") {
        6
    } else if lower == "gemini-2.5-flash" {
        7
    } else if lower == "gemini-2.5-flash-lite" {
        8
    } else if lower.starts_with("gemini-2.5-flash") {
        9
    } else if lower.starts_with("gemini-") {
        10
    } else if lower.starts_with("gemma-") {
        20
    } else {
        15
    };
    (bucket, lower)
}

#[derive(Debug, Clone)]
pub struct GeminiSourceError {
    pub message: String,
    pub not_found: bool,
    pub login_expired: bool,
}

impl std::fmt::Display for GeminiSourceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

struct CatalogCache {
    fingerprint: Option<String>,
    models: Vec<Value>,
    expires_at: i64,
}

fn catalog_cache() -> &'static Mutex<Option<CatalogCache>> {
    static CACHE: OnceLock<Mutex<Option<CatalogCache>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(None))
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn http_client() -> Result<reqwest::Client, GeminiSourceError> {
    klaus_agent_core::provider::proxy_routing::client_builder_for_source("gemini")
        .timeout(std::time::Duration::from_millis(FETCH_TIMEOUT_MS))
        .user_agent(super::auth::user_agent())
        .build()
        .map_err(|error| GeminiSourceError {
            message: error.to_string(),
            not_found: false,
            login_expired: false,
        })
}

/// Bundled baseline entries returned when a signed-in user hits a cold start
/// timeout before the live `/v1beta/models` catalog answers.
pub fn bundled_baseline_models() -> Vec<Value> {
    let raw = vec![
        json!({
            "name": "models/gemini-2.5-pro",
            "displayName": "Gemini 2.5 Pro",
            "inputTokenLimit": 1_048_576,
            "outputTokenLimit": 65_536,
            "supportedGenerationMethods": ["generateContent"],
            "thinking": true,
        }),
        json!({
            "name": "models/gemini-2.5-flash",
            "displayName": "Gemini 2.5 Flash",
            "inputTokenLimit": 1_048_576,
            "outputTokenLimit": 65_536,
            "supportedGenerationMethods": ["generateContent"],
            "thinking": true,
        }),
        json!({
            "name": "models/gemini-2.5-flash-lite",
            "displayName": "Gemini 2.5 Flash-Lite",
            "inputTokenLimit": 1_048_576,
            "outputTokenLimit": 65_536,
            "supportedGenerationMethods": ["generateContent"],
            "thinking": true,
        }),
    ];
    project_models(&raw)
}

pub(crate) fn project_models(rows: &[Value]) -> Vec<Value> {
    let mut entries: Vec<Value> = rows.iter().filter_map(catalog_entry).collect();
    entries.sort_by(|a, b| {
        let ka = a.get("key").and_then(Value::as_str).unwrap_or_default();
        let kb = b.get("key").and_then(Value::as_str).unwrap_or_default();
        rank_model(ka).cmp(&rank_model(kb))
    });
    entries.dedup_by(|a, b| a.get("key") == b.get("key"));
    entries
}

fn catalog_entry(model: &Value) -> Option<Value> {
    let raw_id = model
        .get("name")
        .or_else(|| model.get("id"))
        .or_else(|| model.get("key"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())?;
    let key = raw_id.strip_prefix("models/").unwrap_or(raw_id);
    if !is_chat_model(key, model) {
        return None;
    }

    let raw_thinking = model.get("thinking").and_then(Value::as_bool);
    let raw_input = model.get("inputTokenLimit").and_then(Value::as_i64);
    let raw_output = model.get("outputTokenLimit").and_then(Value::as_i64);
    let facts = facts(key, raw_thinking, raw_input, raw_output);

    let display = model
        .get("displayName")
        .or_else(|| model.get("display_name"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or(key);

    let mut entry = Map::new();
    entry.insert("key".into(), json!(key));
    entry.insert("display_name".into(), json!(display));
    entry.insert("contextTokens".into(), json!(facts.context_tokens));
    entry.insert("maxOutputTokens".into(), json!(facts.max_output_tokens));
    entry.insert("is_vl".into(), json!(facts.vision));
    if let Some(description) = model
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        entry.insert("description".into(), json!(description));
    }

    match facts.thinking {
        ThinkingProfile::None => {}
        ThinkingProfile::Budget { can_disable, .. } => {
            entry.insert("canDisableThinking".into(), json!(can_disable));
            entry.insert("efforts".into(), json!(BUDGET_LADDER));
            entry.insert("defaultEffort".into(), json!("medium"));
        }
        ThinkingProfile::Level {
            can_disable,
            ladder,
        } => {
            entry.insert("canDisableThinking".into(), json!(can_disable));
            entry.insert("efforts".into(), json!(ladder));
            entry.insert("defaultEffort".into(), json!("high"));
        }
    }

    super::super::conversation_catalog::mark_purpose("gemini", model, &mut entry);
    Some(Value::Object(entry))
}

async fn fetch_live_models() -> Result<Vec<Value>, GeminiSourceError> {
    let key = super::auth::api_key().ok_or_else(|| GeminiSourceError {
        message: "not signed in to Gemini API Key".into(),
        not_found: true,
        login_expired: false,
    })?;
    let http = http_client()?;
    let base = super::auth::api_base();
    let mut raw_rows = Vec::new();
    let mut page_token: Option<String> = None;

    for _ in 0..MAX_PAGES {
        let mut request = http
            .get(format!("{base}{}", super::auth::MODELS_PATH))
            .header("x-goog-api-key", &key)
            .header("x-goog-api-client", super::auth::api_client_header())
            .query(&[("pageSize", "200")]);
        if let Some(token) = page_token.as_deref() {
            request = request.query(&[("pageToken", token)]);
        }
        let response = request.send().await.map_err(|error| GeminiSourceError {
            message: format!("gemini_network_error:{error}"),
            not_found: false,
            login_expired: false,
        })?;
        let status_code = response.status().as_u16();
        let body = response.text().await.unwrap_or_default();
        if !(200..300).contains(&status_code) {
            let code = super::auth::classify_http_error(status_code, &body);
            let login_expired = code == "gemini_key_rejected";
            return Err(GeminiSourceError {
                message: code,
                not_found: false,
                login_expired,
            });
        }
        let parsed: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
        if let Some(rows) = parsed.get("models").and_then(Value::as_array) {
            raw_rows.extend(rows.iter().cloned());
        }
        match parsed
            .get("nextPageToken")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            Some(token) => page_token = Some(token.to_string()),
            None => break,
        }
    }

    let models = project_models(&raw_rows);
    if models.is_empty() {
        return Err(GeminiSourceError {
            message: "the Gemini API catalog listed no usable chat model".into(),
            not_found: true,
            login_expired: false,
        });
    }
    Ok(models)
}

fn owned_catalog_path() -> std::path::PathBuf {
    super::config_root().join("gemini-model-catalog.json")
}

fn read_local_models() -> Vec<Value> {
    let Some(fingerprint) = super::auth::catalog_fingerprint() else {
        return Vec::new();
    };
    std::fs::read_to_string(owned_catalog_path())
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .filter(|value| {
            value.get("projectionVersion").and_then(Value::as_u64) == Some(PROJECTION_VERSION)
                && value.get("fingerprint").and_then(Value::as_str) == Some(fingerprint.as_str())
        })
        .and_then(|value| value.get("models").and_then(Value::as_array).cloned())
        .unwrap_or_default()
}

fn write_owned_catalog(models: &[Value], fingerprint: &str) {
    let path = owned_catalog_path();
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(serialized) = serde_json::to_string(&json!({
        "projectionVersion": PROJECTION_VERSION,
        "models": models,
        "fingerprint": fingerprint,
    })) {
        let _ = std::fs::write(&path, serialized);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        }
    }
}

#[cfg(test)]
pub fn seed_owned_catalog(models: &[Value]) {
    if let Some(fingerprint) = super::auth::catalog_fingerprint() {
        write_owned_catalog(models, &fingerprint);
    }
}

pub fn forget_cache() {
    *catalog_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
}

pub(crate) fn remember_verified(models: &[Value], fingerprint: Option<String>) {
    remember(models, fingerprint, false);
}

fn remember(models: &[Value], fingerprint: Option<String>, notify_if_changed: bool) {
    if fingerprint != super::auth::catalog_fingerprint() {
        return;
    }
    let previous = {
        let mut guard = catalog_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let prev = guard
            .as_ref()
            .filter(|cache| cache.fingerprint == fingerprint)
            .map(|cache| cache.models.clone());
        *guard = Some(CatalogCache {
            fingerprint: fingerprint.clone(),
            models: models.to_vec(),
            expires_at: now_ms() + CATALOG_TTL_MS,
        });
        prev
    };
    let disk_prev = if previous.is_none() {
        let local = read_local_models();
        if local.is_empty() {
            None
        } else {
            Some(local)
        }
    } else {
        previous
    };
    if let Some(fp) = fingerprint.as_deref() {
        write_owned_catalog(models, fp);
    }
    if notify_if_changed && disk_prev.as_deref() != Some(models) {
        super::super::model_sources::notify_catalog_changed(super::config_root(), "gemini");
    }
}

/// Stale-while-revalidate catalog read for settings and model resolution.
pub async fn fetch_models() -> Result<Vec<Value>, GeminiSourceError> {
    if super::auth::api_key().is_none() {
        return Err(GeminiSourceError {
            message: "not signed in to Gemini API Key".into(),
            not_found: true,
            login_expired: false,
        });
    }
    let fingerprint = super::auth::catalog_fingerprint();
    {
        let guard = catalog_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(cache) = guard
            .as_ref()
            .filter(|cache| cache.fingerprint == fingerprint)
        {
            if now_ms() < cache.expires_at && !cache.models.is_empty() {
                return Ok(cache.models.clone());
            }
        }
    }
    let stale = {
        let guard = catalog_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.as_ref() {
            Some(cache) if !cache.models.is_empty() && cache.fingerprint == fingerprint => {
                cache.models.clone()
            }
            _ => read_local_models(),
        }
    };
    if !stale.is_empty() {
        tokio::spawn(async move {
            match fetch_live_models().await {
                Ok(models) => remember(&models, fingerprint, true),
                Err(error) => eprintln!("[Gemini] catalog refresh failed: {}", error.message),
            }
        });
        return Ok(stale);
    }
    match fetch_live_models().await {
        Ok(models) => {
            remember(&models, fingerprint, true);
            Ok(models)
        }
        Err(error) if error.login_expired => Err(error),
        Err(_) => Ok(bundled_baseline_models()),
    }
}

/// Picker catalog read: returns immediately from cache/disk or bounded live fetch,
/// falling back to the bundled baseline on transient network timeout so signed-in
/// users are never left with an empty model menu.
pub async fn fetch_models_warm() -> Result<Vec<Value>, GeminiSourceError> {
    if super::auth::api_key().is_none() {
        return Err(GeminiSourceError {
            message: "not signed in to Gemini API Key".into(),
            not_found: true,
            login_expired: false,
        });
    }
    let fingerprint = super::auth::catalog_fingerprint();
    {
        let guard = catalog_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(cache) = guard
            .as_ref()
            .filter(|cache| cache.fingerprint == fingerprint)
        {
            if now_ms() < cache.expires_at && !cache.models.is_empty() {
                return Ok(cache.models.clone());
            }
        }
    }
    let local = read_local_models();
    if !local.is_empty() {
        tokio::spawn(async move {
            match fetch_live_models().await {
                Ok(models) => remember(&models, fingerprint, true),
                Err(error) => eprintln!("[Gemini] catalog refresh failed: {}", error.message),
            }
        });
        return Ok(local);
    }
    match tokio::time::timeout(
        std::time::Duration::from_millis(WARM_TIMEOUT_MS),
        fetch_live_models(),
    )
    .await
    {
        Ok(Ok(models)) => {
            remember(&models, fingerprint, true);
            Ok(models)
        }
        Ok(Err(error)) if error.login_expired => Err(error),
        Ok(Err(_)) | Err(_) => {
            let local = read_local_models();
            if !local.is_empty() {
                return Ok(local);
            }
            tokio::spawn(async move {
                if let Ok(models) = fetch_live_models().await {
                    remember(&models, fingerprint, true);
                }
            });
            Ok(bundled_baseline_models())
        }
    }
}

pub fn first_model_key() -> Option<String> {
    let models = {
        let guard = catalog_cache()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.as_ref() {
            Some(cache)
                if !cache.models.is_empty()
                    && cache.fingerprint == super::auth::catalog_fingerprint() =>
            {
                cache.models.clone()
            }
            _ => {
                drop(guard);
                read_local_models()
            }
        }
    };
    first_key_of(&models)
}

fn first_key_of(models: &[Value]) -> Option<String> {
    models
        .iter()
        .find(|model| model.get("key").and_then(Value::as_str) == Some(FALLBACK_MODEL))
        .or_else(|| models.first())
        .and_then(|model| model.get("key"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

pub fn resolve_model_key(models: &[Value], requested: &str) -> String {
    if models
        .iter()
        .any(|model| model.get("key").and_then(Value::as_str) == Some(requested))
    {
        return requested.to_string();
    }
    // Preserve explicit concrete Gemini/Gemma model IDs so newly released preview
    // models work immediately even before a catalog refresh completes.
    let lower = requested.to_ascii_lowercase();
    if lower.starts_with("gemini-") || lower.starts_with("gemma-") {
        return requested.to_string();
    }
    first_key_of(models).unwrap_or_else(|| FALLBACK_MODEL.to_string())
}

pub async fn lookup_model(key: &str) -> Option<Value> {
    let models = fetch_models().await.ok()?;
    models
        .into_iter()
        .find(|model| model.get("key").and_then(Value::as_str) == Some(key))
}

pub fn context_window(entry: Option<&Value>) -> i64 {
    entry
        .and_then(|model| model.get("contextTokens"))
        .and_then(Value::as_i64)
        .filter(|tokens| *tokens > 0)
        .unwrap_or(DEFAULT_CONTEXT_WINDOW)
}

pub async fn model_capabilities(key: &str) -> Value {
    capabilities_of(lookup_model(key).await.as_ref(), key)
}

pub fn capabilities_of(entry: Option<&Value>, key: &str) -> Value {
    let raw_input = entry
        .and_then(|e| e.get("contextTokens"))
        .and_then(Value::as_i64);
    let raw_output = entry
        .and_then(|e| e.get("maxOutputTokens"))
        .and_then(Value::as_i64);
    let facts = facts(key, None, raw_input, raw_output);
    let window = context_window(entry);

    let mut capabilities = json!({
        "vision": facts.vision,
        "nativePdf": facts.native_pdf,
        "contextWindow": window,
        "maxOutputTokens": facts.max_output_tokens,
        "structuredOutput": facts.structured_output,
    });

    if let Some(obj) = capabilities.as_object_mut() {
        match facts.thinking {
            ThinkingProfile::None => {}
            ThinkingProfile::Budget {
                min,
                max,
                can_disable,
            } => {
                obj.insert(
                    "thinking".into(),
                    json!({
                        "adaptive": true,
                        "interleaved": false,
                        "canDisableThinking": can_disable,
                    }),
                );
                obj.insert(
                    "geminiThinking".into(),
                    json!({
                        "mode": "budget",
                        "min": min,
                        "max": max,
                        "canDisable": can_disable,
                    }),
                );
                obj.insert(
                    "effort".into(),
                    json!({
                        "supported": BUDGET_LADDER,
                        "default": "medium",
                    }),
                );
            }
            ThinkingProfile::Level {
                can_disable,
                ladder,
            } => {
                obj.insert(
                    "thinking".into(),
                    json!({
                        "adaptive": true,
                        "interleaved": false,
                        "canDisableThinking": can_disable,
                    }),
                );
                obj.insert(
                    "geminiThinking".into(),
                    json!({
                        "mode": "level",
                        "canDisable": can_disable,
                    }),
                );
                obj.insert(
                    "effort".into(),
                    json!({
                        "supported": ladder,
                        "default": "high",
                    }),
                );
            }
        }
    }

    capabilities
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_models_filters_non_chat_and_sorts_flagships_first() {
        let rows = vec![
            json!({
                "name": "models/text-embedding-004",
                "displayName": "Text Embedding 004",
                "supportedGenerationMethods": ["embedContent"]
            }),
            json!({
                "name": "models/imagen-4.0-generate-001",
                "displayName": "Imagen 4",
                "supportedGenerationMethods": ["predict"]
            }),
            json!({
                "name": "models/gemini-2.5-flash-image-preview",
                "displayName": "Gemini 2.5 Flash Image",
                "supportedGenerationMethods": ["generateContent"]
            }),
            json!({
                "name": "models/gemini-2.0-flash",
                "displayName": "Gemini 2.0 Flash",
                "supportedGenerationMethods": ["generateContent"]
            }),
            json!({
                "name": "models/gemini-2.5-flash",
                "displayName": "Gemini 2.5 Flash",
                "inputTokenLimit": 1048576,
                "outputTokenLimit": 65536,
                "supportedGenerationMethods": ["generateContent"],
                "thinking": true
            }),
            json!({
                "name": "models/gemini-2.5-pro",
                "displayName": "Gemini 2.5 Pro",
                "inputTokenLimit": 1048576,
                "outputTokenLimit": 65536,
                "supportedGenerationMethods": ["generateContent"],
                "thinking": true
            }),
            json!({
                "name": "models/gemini-3.1-pro-preview",
                "displayName": "Gemini 3.1 Pro Preview",
                "inputTokenLimit": 1048576,
                "outputTokenLimit": 65536,
                "supportedGenerationMethods": ["generateContent"],
                "thinking": true
            }),
        ];
        let projected = project_models(&rows);
        let keys: Vec<&str> = projected
            .iter()
            .filter_map(|m| m.get("key").and_then(Value::as_str))
            .collect();
        assert_eq!(
            keys,
            vec![
                "gemini-3.1-pro-preview",
                "gemini-2.5-pro",
                "gemini-2.5-flash"
            ]
        );
    }

    #[test]
    fn capabilities_of_sets_accurate_gemini_thinking_dialects() {
        let pro25 = capabilities_of(None, "gemini-2.5-pro");
        assert_eq!(pro25["vision"], true);
        assert_eq!(pro25["nativePdf"], true);
        assert_eq!(pro25["structuredOutput"], true);
        assert_eq!(pro25["geminiThinking"]["mode"], "budget");
        assert_eq!(pro25["geminiThinking"]["min"], 128);
        assert_eq!(pro25["geminiThinking"]["canDisable"], false);
        assert_eq!(pro25["thinking"]["canDisableThinking"], false);

        let flash25 = capabilities_of(None, "gemini-2.5-flash");
        assert_eq!(flash25["geminiThinking"]["mode"], "budget");
        assert_eq!(flash25["geminiThinking"]["min"], 0);
        assert_eq!(flash25["geminiThinking"]["canDisable"], true);

        let pro3 = capabilities_of(None, "gemini-3.1-pro-preview");
        assert_eq!(pro3["geminiThinking"]["mode"], "level");
        assert_eq!(pro3["effort"]["supported"], json!(["low", "high"]));
        assert_eq!(pro3["thinking"]["canDisableThinking"], false);

        let gemma = capabilities_of(None, "gemma-3-27b-it");
        assert!(gemma.get("thinking").is_none());
        assert_eq!(gemma["vision"], true);
    }
}
