//! One compaction operation replaces history only after a completed model response.

use super::full_compact::{
    create_full_compactor, CompactionResult, FullCompactor, FullCompactorOptions,
    PartialCompactionDirection, UuidFn,
};
use super::outcome::CompactionNoopReason;
use crate::runtime_values::RuntimeString;
use crate::schemas::config::ResolvedConfig;
use crate::schemas::message::Message;
use crate::types::abort::AbortSignal;
use crate::types::provider::{CallModel, ModelProvider};
use async_trait::async_trait;
use std::sync::Arc;

/// Construction options for [`create_compactor`].
pub struct CompactorOptions {
    pub call_model: CallModel,
    pub model: RuntimeString,
    pub max_output_tokens: Option<u64>,
    pub uuid: UuidFn,
}

impl std::fmt::Debug for CompactorOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactorOptions")
            .field("model", &self.model)
            .field("max_output_tokens", &self.max_output_tokens)
            .finish_non_exhaustive()
    }
}

/// The context-compaction seam.
#[async_trait]
pub trait Compactor: Send + Sync {
    /// Preserve every input message when the provider rejects an oversized summary.
    async fn local_compact_exact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.local_compact(messages, config, instructions).await
    }

    fn bind_native_provider(&self, _provider: Arc<dyn ModelProvider>) {}

    /// True when a summary would run through the provider's native remote
    /// compaction channel instead of a model request.
    fn native_summary_active(&self) -> bool {
        false
    }
    fn native_precompute_context(&self) -> Option<RuntimeString> {
        None
    }
    fn fork_precompute(
        &self,
        call_model: CallModel,
        config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        self.fork_isolated(call_model, config)
    }

    async fn local_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.manual_compact(messages, config, instructions).await
    }

    async fn post_turn_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.manual_compact(messages, config, instructions).await
    }

    /// Create independent state for an isolated query runtime.
    fn fork_isolated(
        &self,
        _call_model: CallModel,
        _config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        Err("the configured compactor does not support isolated sessions".to_owned())
    }

    fn rebind_summary(
        &self,
        call_model: CallModel,
        config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        self.rebind_model(call_model, config)
    }

    fn rebind_model(
        &self,
        _call_model: CallModel,
        _config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        Err("the configured compactor does not support model reconfiguration".to_string())
    }

    /// User-requested compaction is a fresh operation, independent of a prior turn.
    async fn manual_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.reactive_compact(messages, config, instructions).await
    }

    /// Compact a selected conversation side while retaining the opposite side.
    async fn partial_compact(
        &self,
        messages: Vec<Message>,
        _selected_index: usize,
        _direction: PartialCompactionDirection,
        _config: &ResolvedConfig,
        _instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        CompactionResult {
            messages,
            freed_tokens: 0,
            compacted: false,
            reason: Some(CompactionNoopReason::NoProgress),
            diagnostics: Vec::new(),
        }
    }

    /// Whether the session-scoped automatic-compaction circuit breaker is open.
    fn is_auto_circuit_breaker_open(&self) -> bool {
        false
    }

    /// Clear consecutive automatic-compaction failures and close the breaker.
    fn reset_auto_circuit_breaker(&self) {}

    fn bind_output_observer(
        &self,
        _observer: Option<crate::context::compact::full_compact::CompactionOutputSink>,
    ) {
    }

    fn bind_session_memory(
        &self,
        _provider: Option<
            Arc<dyn crate::context::compact::full_compact::SessionMemoryCompactProvider>,
        >,
    ) {
    }

    fn bind_capabilities_provider(&self, _provider: Arc<dyn ModelProvider>) {}

    /// Supply the live request prefix for a cache-preserving summary fork.
    fn prepare_request(
        &self,
        _request: &crate::types::provider::ModelRequest,
        _signal: &crate::types::abort::AbortSignal,
    ) {
    }

    fn prepare_rate_limited_recovery(
        &self,
        request: &crate::types::provider::ModelRequest,
        signal: &crate::types::abort::AbortSignal,
    ) {
        self.prepare_request(request, signal);
    }

    /// Proactive compaction. `estimated_tokens` is the caller's estimate of the
    /// full request context, including fixed prefix and protected messages that
    /// are not present in `messages`.
    async fn maybe_compact(
        &self,
        messages: Vec<Message>,
        estimated_tokens: u64,
        config: &ResolvedConfig,
        custom_instructions: Option<&RuntimeString>,
    ) -> CompactionResult;

    /// Whether this seam permits an automatic reactive summary request.
    fn reactive_enabled(&self) -> bool {
        true
    }

    /// Proactive grouped recovery obeys automatic-failure protection. A real
    /// provider overflow can still use the independent reactive entry point.
    async fn threshold_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        custom_instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.reactive_compact(messages, config, custom_instructions)
            .await
    }

    /// Reactive compaction goes straight to a fresh full summarization.
    async fn reactive_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        custom_instructions: Option<&RuntimeString>,
    ) -> CompactionResult;
}

pub struct RealCompactor {
    full: Arc<FullCompactor>,
}

impl std::fmt::Debug for RealCompactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RealCompactor")
            .field("full", &self.full)
            .finish()
    }
}

pub fn create_compactor(options: CompactorOptions) -> RealCompactor {
    RealCompactor {
        full: Arc::new(create_full_compactor(FullCompactorOptions {
            call_model: options.call_model,
            model: options.model,
            max_output_tokens: options.max_output_tokens,
            uuid: options.uuid,
        })),
    }
}

#[async_trait]
impl Compactor for RealCompactor {
    fn native_precompute_context(&self) -> Option<RuntimeString> {
        self.full.native_precompute_context()
    }
    fn fork_precompute(
        &self,
        call_model: CallModel,
        config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        let full = self.full.rebind_model(call_model, config);
        full.retain_native_provider_from(&self.full)?;
        full.retain_session_memory_from(&self.full);
        Ok(Arc::new(Self {
            full: Arc::new(full),
        }))
    }
    fn bind_native_provider(&self, provider: Arc<dyn ModelProvider>) {
        self.full.bind_native_provider(provider);
    }

    fn bind_capabilities_provider(&self, provider: Arc<dyn ModelProvider>) {
        self.full.bind_capabilities_provider(provider);
    }

    fn native_summary_active(&self) -> bool {
        self.full.native_summary_active()
    }

    fn fork_isolated(
        &self,
        call_model: CallModel,
        config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        Ok(Arc::new(Self {
            full: Arc::new(self.full.rebind_model(call_model, config)),
        }))
    }

    fn rebind_summary(
        &self,
        call_model: CallModel,
        config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        let mut full = self.full.rebind_model(call_model, config);
        full.pin_summary_target(config);
        full.retain_session_memory_from(&self.full);
        full.retain_auto_circuit_breaker_if_same_model(&self.full);
        Ok(Arc::new(Self {
            full: Arc::new(full),
        }))
    }

    fn rebind_model(
        &self,
        call_model: CallModel,
        config: &ResolvedConfig,
    ) -> Result<Arc<dyn Compactor>, String> {
        let mut full = self.full.rebind_model(call_model, config);
        full.pin_summary_target(config);
        full.retain_session_memory_from(&self.full);
        Ok(Arc::new(Self {
            full: Arc::new(full),
        }))
    }

    fn is_auto_circuit_breaker_open(&self) -> bool {
        self.full.auto_circuit_breaker_open()
    }

    fn reset_auto_circuit_breaker(&self) {
        self.full.reset_auto_circuit_breaker();
    }

    fn bind_output_observer(&self, observer: Option<super::full_compact::CompactionOutputSink>) {
        self.full.bind_output_observer(observer);
    }

    fn bind_session_memory(
        &self,
        provider: Option<Arc<dyn super::full_compact::SessionMemoryCompactProvider>>,
    ) {
        self.full.bind_session_memory(provider);
    }

    fn prepare_request(
        &self,
        request: &crate::types::provider::ModelRequest,
        signal: &AbortSignal,
    ) {
        self.full.prepare_request(request, signal);
    }

    fn prepare_rate_limited_recovery(
        &self,
        request: &crate::types::provider::ModelRequest,
        signal: &AbortSignal,
    ) {
        self.full.prepare_rate_limited_recovery(request, signal);
    }

    async fn maybe_compact(
        &self,
        messages: Vec<Message>,
        estimated_tokens: u64,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        if config.compaction_disabled {
            return CompactionResult {
                messages,
                freed_tokens: 0,
                compacted: false,
                reason: Some(CompactionNoopReason::CompactorDisabled),
                diagnostics: Vec::new(),
            };
        }
        if !config.auto_compaction
            || estimated_tokens < super::policy::preflight_threshold(config) as u64
        {
            return CompactionResult {
                messages,
                freed_tokens: 0,
                compacted: false,
                reason: Some(CompactionNoopReason::NoProgress),
                diagnostics: Vec::new(),
            };
        }
        self.full
            .threshold_compact(messages, config, instructions)
            .await
    }

    async fn manual_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.full
            .manual_compact(messages, config, instructions)
            .await
    }

    async fn local_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.full
            .local_compact(messages, config, instructions)
            .await
    }

    async fn local_compact_exact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.full
            .local_compact_exact(messages, config, instructions)
            .await
    }

    async fn post_turn_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.full
            .post_turn_compact(messages, config, instructions)
            .await
    }

    async fn partial_compact(
        &self,
        messages: Vec<Message>,
        index: usize,
        direction: PartialCompactionDirection,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.full
            .partial_compact(messages, index, direction, config, instructions)
            .await
    }

    async fn threshold_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.full
            .threshold_compact(messages, config, instructions)
            .await
    }

    async fn reactive_compact(
        &self,
        messages: Vec<Message>,
        config: &ResolvedConfig,
        instructions: Option<&RuntimeString>,
    ) -> CompactionResult {
        self.full
            .reactive_compact(messages, config, instructions)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schemas::content::{ContentBlock, TextBlock};
    use crate::schemas::message::{Usage, UserMessage};
    use crate::types::provider::{ModelStopReason, ModelStreamEvent};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    fn sample_messages() -> Vec<Message> {
        vec![Message::User(UserMessage {
            uuid: "u-1".into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: "Continue work".into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            is_meta: None,
            question_answer: None,
        })]
    }

    fn end_turn() -> ModelStreamEvent {
        ModelStreamEvent::MessageStop {
            stop_reason: ModelStopReason::EndTurn,
            usage: Usage {
                input_tokens: 0,
                output_tokens: 0,
                cache_read_input_tokens: 0,
                cache_creation_input_tokens: 0,
                total_tokens: None,
            },
        }
    }

    #[tokio::test(start_paused = true)]
    async fn real_compactor_maybe_compact_and_post_turn_share_circuit_breaker_and_reset_on_manual_or_rebind(
    ) {
        let calls = Arc::new(AtomicU64::new(0));
        let succeed = Arc::new(AtomicBool::new(false));
        let seen = calls.clone();
        let allow_success = succeed.clone();
        let ids = AtomicU64::new(0);
        let compactor = create_compactor(CompactorOptions {
            call_model: Box::new(move |_, _| {
                seen.fetch_add(1, Ordering::SeqCst);
                if allow_success.load(Ordering::SeqCst) {
                    Box::pin(futures::stream::iter(vec![
                        ModelStreamEvent::TextDelta {
                            text: "Compacted summary".into(),
                        },
                        end_turn(),
                    ]))
                } else {
                    Box::pin(futures::stream::iter(vec![ModelStreamEvent::MessageStop {
                        stop_reason: ModelStopReason::Refusal,
                        usage: Usage {
                            input_tokens: 0,
                            output_tokens: 0,
                            cache_read_input_tokens: 0,
                            cache_creation_input_tokens: 0,
                            total_tokens: None,
                        },
                    }]))
                }
            }),
            model: "model-a".into(),
            max_output_tokens: Some(2000),
            uuid: Box::new(move || format!("id-{}", ids.fetch_add(1, Ordering::Relaxed))),
        });

        let mut config = crate::schemas::config::default_config();
        config.auto_compaction = true;
        let threshold_tokens = super::super::policy::preflight_threshold(&config) as u64 + 1_000;

        // Mix maybe_compact and post_turn_compact across 3 consecutive failures.
        let r1 = compactor
            .maybe_compact(sample_messages(), threshold_tokens, &config, None)
            .await;
        assert!(!r1.compacted);
        let r2 = compactor
            .post_turn_compact(sample_messages(), &config, None)
            .await;
        assert!(!r2.compacted);
        let r3 = compactor
            .maybe_compact(sample_messages(), threshold_tokens, &config, None)
            .await;
        assert!(!r3.compacted);
        assert!(compactor.is_auto_circuit_breaker_open());
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // 4th automatic call short-circuits with zero provider calls.
        let r4 = compactor
            .maybe_compact(sample_messages(), threshold_tokens, &config, None)
            .await;
        assert!(!r4.compacted);
        assert_eq!(r4.reason, Some(CompactionNoopReason::CircuitBreakerOpen));
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Manual compact bypasses and resets the breaker.
        succeed.store(true, Ordering::SeqCst);
        let manual = compactor
            .manual_compact(sample_messages(), &config, None)
            .await;
        assert!(manual.compacted);
        assert!(!compactor.is_auto_circuit_breaker_open());
        assert_eq!(calls.load(Ordering::SeqCst), 4);

        // Trip again, then switch models via rebind_model -> breaker resets.
        succeed.store(false, Ordering::SeqCst);
        for _ in 0..3 {
            let _ = compactor
                .maybe_compact(sample_messages(), threshold_tokens, &config, None)
                .await;
        }
        assert!(compactor.is_auto_circuit_breaker_open());
        let mut next_config = config.clone();
        next_config.model = "model-b".into();
        let rebound_calls = Arc::new(AtomicU64::new(0));
        let rebound_seen = rebound_calls.clone();
        let rebound = compactor
            .rebind_model(
                Box::new(move |_, _| {
                    rebound_seen.fetch_add(1, Ordering::SeqCst);
                    Box::pin(futures::stream::iter(vec![
                        ModelStreamEvent::TextDelta {
                            text: "New model summary".into(),
                        },
                        end_turn(),
                    ]))
                }),
                &next_config,
            )
            .expect("rebind_model should succeed");
        assert!(!rebound.is_auto_circuit_breaker_open());
        let after_switch = rebound
            .maybe_compact(sample_messages(), threshold_tokens, &next_config, None)
            .await;
        assert!(after_switch.compacted);
        assert_eq!(rebound_calls.load(Ordering::SeqCst), 1);
    }
}
