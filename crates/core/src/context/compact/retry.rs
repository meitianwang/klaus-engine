//! Stream reconnection retries with provider timing and parent cancellation.

use super::full_compact::CompactionResult;
use super::outcome::{
    CompactionDiagnostic, CompactionDiagnosticKind, CompactionDiagnosticStage, CompactionNoopReason,
};
use crate::schemas::message::Message;
use crate::types::abort::AbortSignal;
use crate::types::errors::ProviderError;
use rand::Rng;
use std::future::Future;
use std::time::Duration;

pub const DEFAULT_STREAM_MAX_RETRIES: u64 = 5;
pub const MAX_STREAM_MAX_RETRIES: u64 = 100;

/// One initial attempt plus the configured number of reconnects. Cancellation
/// remains authoritative during both the provider stream and its retry delay.
pub(crate) async fn run<F, Fut>(
    messages: &[Message],
    signal: &AbortSignal,
    max_retries: u64,
    mut operation: F,
) -> CompactionResult
where
    F: FnMut() -> Fut,
    Fut: Future<Output = CompactionResult>,
{
    for retry in 0..=max_retries.min(MAX_STREAM_MAX_RETRIES) {
        let result = tokio::select! {
            biased;
            _ = signal.cancelled() => return failed(messages, "Context compaction was interrupted."),
            result = operation() => result,
        };
        if result.compacted || retry == max_retries.min(MAX_STREAM_MAX_RETRIES) {
            return result;
        }
        let Some(delay) = retry_delay_for_result(&result, retry + 1) else {
            return result;
        };
        tokio::select! {
            biased;
            _ = signal.cancelled() => return failed(messages, "Context compaction was interrupted."),
            _ = tokio::time::sleep(delay) => {},
        }
    }
    unreachable!("The finite retry loop always returns")
}

/// Decide whether a failed compaction summary attempt should be retried.
///
/// Only genuine retryable transport or server errors (which carry a classified
/// `provider_error`) qualify for stream-reconnect backoff. Semantic failures
/// after a completed response (empty summary, refusal, zero-text tool stop,
/// schema enforcement failure, or interruption) have no `provider_error` and
/// must degrade or fail immediately after a single attempt.
pub(crate) fn retry_delay_for_result(
    result: &CompactionResult,
    next_retry: u64,
) -> Option<Duration> {
    result.diagnostics.iter().find_map(|diagnostic| {
        if diagnostic.stage != CompactionDiagnosticStage::Summary
            || matches!(
                diagnostic.kind,
                CompactionDiagnosticKind::PromptTooLong
                    | CompactionDiagnosticKind::OutputTruncated
                    | CompactionDiagnosticKind::EmptyOutput
            )
        {
            return None;
        }
        let error = diagnostic.provider_error.as_ref()?;
        stream_retry_delay(error, next_retry)
    })
}

/// Server retry advice replaces the local exponential delay, including an
/// explicit zero. Only retryable transport and transient server errors retry;
/// deterministic client, budget, quota, auth, or context-limit errors fail fast.
pub(crate) fn stream_retry_delay(error: &ProviderError, retry: u64) -> Option<Duration> {
    if error
        .code
        .as_ref()
        .is_some_and(|code| code == "session_budget_exceeded" || code == "budget_exceeded")
        || !crate::provider::retry::is_retryable(error)
    {
        return None;
    }
    Some(
        error
            .retry_after_ms
            .map_or_else(|| backoff(retry), Duration::from_millis),
    )
}

/// Start at 200 ms, doubling with each retry and up to ten percent jitter.
pub(crate) fn backoff(retry: u64) -> Duration {
    let exponent = retry.saturating_sub(1).min(i32::MAX as u64) as i32;
    let base_ms = 200.0 * 2.0_f64.powi(exponent);
    let jitter = rand::thread_rng().gen_range(0.9..1.1);
    Duration::from_millis((base_ms * jitter) as u64)
}

fn failed(messages: &[Message], message: &str) -> CompactionResult {
    CompactionResult {
        messages: messages.to_vec(),
        freed_tokens: 0,
        compacted: false,
        reason: Some(CompactionNoopReason::NoProgress),
        diagnostics: vec![CompactionDiagnostic::new(
            CompactionDiagnosticStage::Summary,
            CompactionDiagnosticKind::ProviderError,
            Some(message.into()),
        )],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::errors::ProviderErrorKind;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn error(kind: ProviderErrorKind, retry_after_ms: Option<u64>) -> ProviderError {
        ProviderError {
            kind,
            message: "summary transport failed".into(),
            status: None,
            code: None,
            error_type: None,
            media_origins: None,
            media_repair_complete: false,
            credential_recovery: None,
            retry_after_ms,
            request_id: None,
        }
    }

    fn rejected(error: ProviderError) -> CompactionResult {
        CompactionResult {
            messages: Vec::new(),
            freed_tokens: 0,
            compacted: false,
            reason: Some(CompactionNoopReason::NoProgress),
            diagnostics: vec![CompactionDiagnostic::from_provider(
                CompactionDiagnosticStage::Summary,
                CompactionDiagnosticKind::ProviderError,
                error,
            )],
        }
    }

    #[test]
    fn exponential_backoff_stays_inside_its_jitter_bounds() {
        for retry in 1..=6 {
            let base = 200_u64 * (1 << (retry - 1));
            let delay = backoff(retry).as_millis() as u64;
            assert!((base * 9 / 10..base * 11 / 10).contains(&delay));
        }
    }

    #[test]
    fn service_retry_advice_overrides_local_backoff() {
        let limited = error(ProviderErrorKind::RateLimit, Some(7_500));
        assert_eq!(
            stream_retry_delay(&limited, 5),
            Some(Duration::from_millis(7_500))
        );
        let immediate = error(ProviderErrorKind::Network, Some(0));
        assert_eq!(stream_retry_delay(&immediate, 5), Some(Duration::ZERO));
        for kind in [
            ProviderErrorKind::Overloaded,
            ProviderErrorKind::Timeout,
            ProviderErrorKind::RateLimit,
            ProviderErrorKind::Network,
        ] {
            assert_eq!(
                stream_retry_delay(&error(kind, Some(1)), 1),
                Some(Duration::from_millis(1))
            );
        }
        let mut server_502 = error(ProviderErrorKind::Unknown, Some(1));
        server_502.status = Some(502);
        assert_eq!(
            stream_retry_delay(&server_502, 1),
            Some(Duration::from_millis(1))
        );
        for kind in [
            ProviderErrorKind::PromptTooLong,
            ProviderErrorKind::RequestTooLarge,
            ProviderErrorKind::Auth,
            ProviderErrorKind::InvalidRequest,
            ProviderErrorKind::Quota,
            ProviderErrorKind::Withheld,
            ProviderErrorKind::MaxOutput,
            ProviderErrorKind::Unknown,
        ] {
            assert_eq!(
                stream_retry_delay(&error(kind, Some(1)), 1),
                None,
                "non-retryable provider error {kind:?} must fail fast"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn default_retry_budget_has_one_initial_call_and_five_reconnects() {
        let calls = AtomicU64::new(0);
        let signal = AbortSignal::new();
        let result = run(&[], &signal, DEFAULT_STREAM_MAX_RETRIES, || async {
            calls.fetch_add(1, Ordering::SeqCst);
            rejected(error(ProviderErrorKind::Network, Some(0)))
        })
        .await;
        assert!(!result.compacted);
        assert_eq!(calls.load(Ordering::SeqCst), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn premature_eof_diagnostics_use_the_same_finite_retry_budget() {
        let calls = AtomicU64::new(0);
        let signal = AbortSignal::new();
        let result = run(&[], &signal, 2, || async {
            calls.fetch_add(1, Ordering::SeqCst);
            rejected(ProviderError {
                kind: ProviderErrorKind::Network,
                message: "The summary stream ended before completion.".into(),
                status: None,
                code: None,
                error_type: None,
                media_origins: None,
                media_repair_complete: false,
                credential_recovery: None,
                retry_after_ms: Some(0),
                request_id: None,
            })
        })
        .await;
        assert!(!result.compacted);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn semantic_failures_without_provider_error_never_retry() {
        for (label, result_factory) in [
            (
                "empty-summary",
                Box::new(|| CompactionResult {
                    messages: Vec::new(),
                    freed_tokens: 0,
                    compacted: false,
                    reason: Some(CompactionNoopReason::NoProgress),
                    diagnostics: vec![CompactionDiagnostic::new(
                        CompactionDiagnosticStage::Summary,
                        CompactionDiagnosticKind::EmptyOutput,
                        Some("The completed summary was empty.".into()),
                    )],
                }) as Box<dyn Fn() -> CompactionResult + Send + Sync>,
            ),
            (
                "refusal",
                Box::new(|| failed(&[], "The model refused the summary request.")),
            ),
            (
                "zero-text-tool-use",
                Box::new(|| {
                    failed(
                        &[],
                        "The summary response stopped with a tool call and produced no usable text.",
                    )
                }),
            ),
            (
                "schema-enforcement-failed",
                Box::new(|| {
                    failed(
                        &[],
                        "The summary response failed structured output schema enforcement.",
                    )
                }),
            ),
        ] {
            let calls = AtomicU64::new(0);
            let signal = AbortSignal::new();
            let result = run(&[], &signal, DEFAULT_STREAM_MAX_RETRIES, || {
                calls.fetch_add(1, Ordering::SeqCst);
                let out = result_factory();
                async move { out }
            })
            .await;
            assert!(!result.compacted, "{label}");
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "{label} must fail after a single attempt without burning retries"
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_during_server_wait_does_not_open_another_stream() {
        let calls = AtomicU64::new(0);
        let signal = AbortSignal::new();
        let operation = run(&[], &signal, DEFAULT_STREAM_MAX_RETRIES, || async {
            calls.fetch_add(1, Ordering::SeqCst);
            rejected(error(ProviderErrorKind::RateLimit, Some(60_000)))
        });
        tokio::pin!(operation);
        tokio::select! {
            _ = &mut operation => panic!("the server wait must remain pending"),
            _ = tokio::time::sleep(Duration::from_millis(1)) => {},
        }
        signal.cancel();
        let result = operation.await;
        assert!(!result.compacted);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
