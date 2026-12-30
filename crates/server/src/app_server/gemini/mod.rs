//! Direct Google Gemini API Key model source.
//!
//! Uses a user-supplied official Gemini API key (Google AI Studio / Google AI
//! plan monthly API credits) directly against the Gemini Generative Language
//! REST endpoint (`{base}/v1beta/models/...`) with `x-goog-api-key`
//! authentication, reusing the engine's existing `GeminiProvider` streaming
//! transport without any local bridge or OAuth subscription wrapper.

pub mod auth;
pub mod catalog;

use serde_json::{json, Value};
use std::path::{Path, PathBuf};

static CONFIG_ROOT: std::sync::RwLock<Option<PathBuf>> = std::sync::RwLock::new(None);

pub fn set_config_root(root: &Path) {
    if let Ok(mut guard) = CONFIG_ROOT.write() {
        *guard = Some(root.to_path_buf());
    }
}

pub(crate) fn config_root() -> PathBuf {
    if let Ok(guard) = CONFIG_ROOT.read() {
        if let Some(root) = guard.as_ref() {
            return root.clone();
        }
    }
    match std::env::var("KLAUS_CONFIG_DIR") {
        Ok(value) if !value.trim().is_empty() => PathBuf::from(value.trim()),
        _ => PathBuf::from(std::env::var("HOME").unwrap_or_default()).join(".klaus"),
    }
}

/// Fallback model used when a bare or `auto` selection resolves before a live
/// catalog has been fetched.
pub const DEFAULT_SELECTION: &str = "gemini-2.5-pro";

/// The catalog key a `gemini:<key>` selection puts on the wire.
///
/// The Gemini REST API has no `auto` alias, so empty and `auto` selections
/// resolve to the preferred head of the user's catalog (or [`DEFAULT_SELECTION`]
/// when offline).
pub fn wire_model(selection: &str) -> String {
    let trimmed = selection.trim();
    match trimmed {
        "" | "auto" => catalog::first_model_key().unwrap_or_else(|| DEFAULT_SELECTION.to_string()),
        other => other.strip_prefix("models/").unwrap_or(other).to_string(),
    }
}

pub async fn resolved_model(selection: &str) -> String {
    let requested = wire_model(selection);
    match catalog::fetch_models().await {
        Ok(models) if !models.is_empty() => catalog::resolve_model_key(&models, &requested),
        _ => requested,
    }
}

/// Resolve a `gemini:<key>` selection to the direct `GeminiProvider` config
/// and `api_key` auth payload (`x-goog-api-key`).
pub async fn resolve(selection: &str) -> Result<(Value, Value), String> {
    let key = auth::api_key().ok_or_else(|| {
        "not signed in to Gemini API Key — add your Gemini API key in Settings".to_string()
    })?;
    let base_url = auth::api_base();
    let model = resolved_model(selection).await;
    let provider = json!({
        "type": "gemini",
        "model": model,
        "baseUrl": base_url,
    });
    let auth = json!({ "type": "api_key", "key": key });
    Ok((provider, auth))
}

pub use auth::{api_base, api_key, logout, set_api_key, status};
pub use catalog::{
    capabilities_of, fetch_models, fetch_models_warm, model_capabilities, GeminiSourceError,
};

pub async fn lookup_model(key: &str) -> Option<Value> {
    catalog::lookup_model(key).await
}

pub async fn model_context_window(key: &str) -> Option<i64> {
    let entry = catalog::lookup_model(key).await?;
    Some(catalog::context_window(Some(&entry)))
}

#[cfg(test)]
pub(crate) fn test_env_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn seed(models: &[&str]) {
        catalog::forget_cache();
        auth::clear_in_memory_for_root(&config_root());
        crate::app_server::catalog_test_support::store_credential("gemini", &config_root(), "head");
        let entries: Vec<Value> = models
            .iter()
            .map(|id| json!({ "key": id, "display_name": id }))
            .collect();
        catalog::seed_owned_catalog(&entries);
    }

    #[tokio::test]
    async fn auto_and_empty_route_to_preferred_catalog_head() {
        let _lock = test_env_lock().lock().await;
        let temp = tempfile::tempdir().expect("tempdir");
        set_config_root(temp.path());
        seed(&["gemini-2.5-flash", "gemini-2.5-pro"]);
        assert_eq!(
            catalog::first_model_key().as_deref(),
            Some(DEFAULT_SELECTION)
        );
        assert_eq!(wire_model("auto"), DEFAULT_SELECTION);
        assert_eq!(wire_model(""), DEFAULT_SELECTION);
        assert_eq!(wire_model("models/gemini-2.5-flash"), "gemini-2.5-flash");
        assert_eq!(wire_model("gemini-2.5-flash"), "gemini-2.5-flash");
    }

    #[tokio::test]
    async fn offline_auto_falls_back_to_default_selection() {
        let _lock = test_env_lock().lock().await;
        let temp = tempfile::tempdir().expect("tempdir");
        set_config_root(temp.path());
        catalog::forget_cache();
        auth::clear_in_memory_for_root(temp.path());
        assert_eq!(wire_model("auto"), DEFAULT_SELECTION);
        assert_eq!(wire_model(""), DEFAULT_SELECTION);
    }

    #[tokio::test]
    async fn resolve_returns_gemini_provider_with_api_key_auth() {
        let _lock = test_env_lock().lock().await;
        let temp = tempfile::tempdir().expect("tempdir");
        set_config_root(temp.path());
        seed(&["gemini-2.5-pro", "gemini-2.5-flash"]);
        let (provider, auth_val) = resolve("gemini-2.5-flash").await.expect("resolve");
        assert_eq!(provider["type"], "gemini");
        assert_eq!(provider["model"], "gemini-2.5-flash");
        assert_eq!(provider["baseUrl"], auth::DEFAULT_API_BASE);
        assert_eq!(auth_val["type"], "api_key");
        assert!(auth_val["key"]
            .as_str()
            .is_some_and(|k| k.starts_with("secret-")));
    }
}
