//! Model providers: request assembly, streaming, auth, retry and fallback.

pub mod access_policy;
pub mod anthropic;
pub mod approval_classifier_transport;
pub mod auth;
pub mod aws_eventstream;
pub mod behavior;
pub mod classify;
pub mod claude_subscription;
pub mod codex_subscription;
pub mod gemini;
pub mod gemini_code_assist;
pub mod gemini_subscription;
pub mod interceptor;
pub mod model_catalog;
pub mod model_fallback;
pub mod native_compaction;
pub mod native_media;
pub(crate) mod native_tools;
pub mod oauth;
pub mod observability;
pub mod openai;
pub(crate) mod output_reservation;
pub mod prewarm;
pub mod proxy_routing;
pub mod retry;
pub mod review_target;
pub mod rotation;
pub mod sigv4;
pub mod tool_choice;
pub(crate) mod util;

pub use util::{extract_nested_error_code, read_bounded_body_stream, MAX_ERROR_BODY_BYTES};

use std::sync::LazyLock;

/// Process-wide native root certificate store so provider and classifier client
/// construction does not repeatedly scan system certificate stores.
pub(crate) fn shared_native_root_store() -> &'static rustls::RootCertStore {
    static NATIVE_ROOTS: LazyLock<rustls::RootCertStore> = LazyLock::new(|| {
        let mut roots = rustls::RootCertStore::empty();
        let native = rustls_native_certs::load_native_certs();
        if !native.errors.is_empty() {
            tracing::warn!(
                native_root_error_count = native.errors.len(),
                "encountered errors while loading system root certificates"
            );
        }
        roots.add_parsable_certificates(native.certs);
        roots
    });
    &NATIVE_ROOTS
}

/// Shared default HTTP client reused across provider targets when transport
/// environment variables and proxy routing generation have not changed.
pub fn shared_http_client() -> reqwest::Client {
    proxy_routing::http_client_for_route(&proxy_routing::TransportRoute::Auto)
}

/// Shared HTTP/1.1 client for WebSocket upgrade paths reused across provider
/// targets when transport environment variables and proxy routing generation
/// have not changed.
pub fn shared_http1_client() -> reqwest::Client {
    proxy_routing::http1_client_for_route(&proxy_routing::TransportRoute::Auto)
}

/// Reject controls a transport cannot represent before opening a network request.
pub(crate) fn unsupported_inference_control(
    request: &crate::types::provider::ModelRequest,
    provider: &str,
    verbosity_supported: bool,
    summary_supported: bool,
    cached_search_supported: bool,
) -> Option<crate::types::errors::ProviderError> {
    use crate::schemas::config::WebSearchAccess;
    use crate::types::provider::ReasoningSummary;
    let control = if request.model_verbosity.is_some() && !verbosity_supported {
        "modelVerbosity"
    } else if !matches!(
        request.reasoning_summary,
        ReasoningSummary::Auto | ReasoningSummary::None
    ) && !summary_supported
    {
        "reasoningSummary"
    } else if request.web_search.as_ref().is_some_and(|search| {
        search.access == WebSearchAccess::Disabled
            || (!cached_search_supported && search.access != WebSearchAccess::Live)
    }) {
        "webSearch.access"
    } else {
        return None;
    };
    Some(crate::types::errors::ProviderError {
        kind: crate::types::errors::ProviderErrorKind::InvalidRequest,
        message: format!("{provider} cannot apply the requested {control} setting for this model. Choose a supported setting or model.").into(),
        status: None,
        code: Some("unsupported_inference_setting".into()),
        error_type: None,
        media_origins: None,
        media_repair_complete: false, credential_recovery: None,
        retry_after_ms: None,
        request_id: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_native_roots_and_http_clients_initialize_without_reloading_certificates() {
        let first_roots = shared_native_root_store();
        let second_roots = shared_native_root_store();
        assert!(
            std::ptr::eq(first_roots, second_roots),
            "native root certificate store must be initialized once per process"
        );
        let _c1 = shared_http_client();
        let _c2 = shared_http_client();
        let _h1 = shared_http1_client();
        let _h2 = shared_http1_client();
    }
}
