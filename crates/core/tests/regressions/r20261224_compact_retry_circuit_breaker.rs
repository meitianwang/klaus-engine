//! Defect: automatic compaction retried non-network semantic failures up to the
//! full stream retry budget, had no active consecutive-failure circuit breaker,
//! and allowed unbounded oldest-history trimming on repeated `PromptTooLong`.
//! Root cause: `retry.rs` / `run_cache_safe_stage` retried diagnostics without a
//! `provider_error`, `CircuitBreakerOpen` was never wired into `FullCompactor`,
//! and `trim_oldest_request_chunk` looped without a round cap.
//! Work item 20261224: fail fast on semantic failures, open the session circuit
//! breaker after 3 consecutive automatic compaction failures (resetting on
//! success, manual `/compact`, or model switch), and cap oldest-history trim
//! rounds.

use futures::{stream, StreamExt};
use klaus_agent_core::context::compact::engine::Compactor as _;
use klaus_agent_core::context::compact::{
    create_compactor, create_full_compactor, CompactionDiagnosticKind, CompactionNoopReason,
    CompactorOptions, FullCompactorOptions, AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD,
    MAX_PROMPT_TOO_LONG_TRIM_ROUNDS,
};
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimeString;
use klaus_agent_core::schemas::config::default_config;
use klaus_agent_core::schemas::content::{ContentBlock, TextBlock};
use klaus_agent_core::schemas::message::{Message, Usage, UserMessage};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::{ProviderError, ProviderErrorKind};
use klaus_agent_core::types::events::EngineEvent;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use serde_json::json;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

fn stop(reason: ModelStopReason) -> ModelStreamEvent {
    ModelStreamEvent::MessageStop {
        stop_reason: reason,
        usage: Usage {
            input_tokens: 1_000,
            output_tokens: 64,
            cache_read_input_tokens: 0,
            cache_creation_input_tokens: 0,
            total_tokens: None,
        },
    }
}

fn user_messages(count: usize) -> Vec<Message> {
    (0..count)
        .map(|index| {
            Message::User(UserMessage {
                uuid: format!("u-{index}").into(),
                content: vec![ContentBlock::Text(TextBlock {
                    text: format!("Conversation turn {index} payload with context.").into(),
                    citations: None,
                    harness_envelope: None,
                    message_id: None,
                    phase: None,
                })],
                is_meta: None,
                question_answer: None,
            })
        })
        .collect()
}

struct SessionCompactionProvider {
    info: ProviderInfo,
    summary_calls: Arc<AtomicU64>,
    turn_calls: Arc<AtomicU64>,
    allow_summary_success: Arc<AtomicBool>,
}

impl ModelProvider for SessionCompactionProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 10_000,
            max_output_tokens: 1_000,
            native_pdf: false,
            vision: false,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn stream(&self, request: ModelRequest, _: AbortSignal) -> ModelStream {
        let is_summary = request.messages.last().is_some_and(
            |message| matches!(message, Message::User(user) if user.is_meta == Some(true)),
        );
        if is_summary {
            self.summary_calls.fetch_add(1, Ordering::SeqCst);
            if self.allow_summary_success.load(Ordering::SeqCst) {
                return Box::pin(stream::iter(vec![
                    ModelStreamEvent::TextDelta {
                        text: "Session checkpoint summary.".into(),
                    },
                    stop(ModelStopReason::EndTurn),
                ]));
            }
            return Box::pin(stream::iter(vec![stop(ModelStopReason::Refusal)]));
        }

        self.turn_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter(vec![
            ModelStreamEvent::TextDelta {
                text: "Done.".into(),
            },
            ModelStreamEvent::MessageStop {
                stop_reason: ModelStopReason::EndTurn,
                usage: Usage {
                    // Push above the post-turn compaction threshold.
                    input_tokens: 7_000,
                    output_tokens: 64,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                    total_tokens: None,
                },
            },
        ]))
    }
}

async fn run_text_turn(session: &Arc<klaus_agent_core::engine::session::Session>, prompt: &str) {
    let events: Vec<EngineEvent> = session
        .run_streamed(Input::Text(prompt.into()), TurnOptions::default())
        .events
        .collect()
        .await;
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EngineEvent::TurnCompleted { .. })),
        "turn `{prompt}` should complete: {events:?}"
    );
}

#[tokio::test]
async fn session_auto_compaction_trips_breaker_and_recovers_on_manual_or_model_switch() {
    let dir = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let summary_calls = Arc::new(AtomicU64::new(0));
    let turn_calls = Arc::new(AtomicU64::new(0));
    let allow_summary_success = Arc::new(AtomicBool::new(false));

    let provider = Arc::new(SessionCompactionProvider {
        info: ProviderInfo {
            name: "compact-cb-test".into(),
            base_url: None,
            env_key: None,
            default_model: "model-alpha".into(),
        },
        summary_calls: summary_calls.clone(),
        turn_calls: turn_calls.clone(),
        allow_summary_success: allow_summary_success.clone(),
    });

    let mut options = agent_options(process.clone());
    options.provider = provider;
    options.config = Some(json!({
        "model": "model-alpha",
        "contextWindow": 10_000,
        "maxOutputTokens": 1_000,
        "autoCompaction": true,
        "postTurnCompactThresholdPercent": 50,
        "compactionStreamMaxRetries": 5,
        "prewarm": false,
        "thinking": false,
        "loopDetection": false,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "maxRetries": 0,
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access"
    }));
    options.cwd = Some(dir.path().to_string_lossy().into_owned());
    options.include_default_agents = Some(false);

    let session = Agent::new(options).start_session(StartSessionOptions {
        user_config_dir: Some(dir.path().to_string_lossy().into_owned().into()),
        base_instructions: Some("Answer briefly.".into()),
        ..Default::default()
    });

    // Three turns trigger 3 post-turn auto-compaction attempts. Because the
    // session carries live tools + cache key, each failed attempt tries stage 1
    // (cache-safe fork) once and degrades once to stage 2 (lean fallback) with
    // zero stream retries even though `compactionStreamMaxRetries` is 5
    // (2 summary calls per turn = 6 total, never 7-12 per turn).
    for index in 1..=AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD {
        run_text_turn(&session, &format!("turn {index}")).await;
        assert_eq!(
            summary_calls.load(Ordering::SeqCst),
            u64::from(index) * 2,
            "semantic failure on turn {index} must degrade once without stream retries"
        );
    }

    // Fourth turn must short-circuit auto-compaction with zero summary requests.
    run_text_turn(&session, "turn 4 under open breaker").await;
    assert_eq!(
        summary_calls.load(Ordering::SeqCst),
        u64::from(AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD) * 2,
        "open circuit breaker must skip automatic compaction with zero summary calls"
    );

    // Manual `/compact` bypasses and resets the automatic breaker.
    allow_summary_success.store(true, Ordering::SeqCst);
    let manual = session
        .compact(None)
        .await
        .expect("manual compact should succeed");
    assert!(manual.compacted, "{manual:?}");
    assert_eq!(
        summary_calls.load(Ordering::SeqCst),
        u64::from(AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD) * 2 + 1
    );

    // Trip the breaker again, then switch models via `set_model` to verify
    // model switching resets the breaker without needing manual `/compact`.
    allow_summary_success.store(false, Ordering::SeqCst);
    let baseline = summary_calls.load(Ordering::SeqCst);
    for index in 1..=AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD {
        run_text_turn(&session, &format!("re-trip {index}")).await;
    }
    assert_eq!(
        summary_calls.load(Ordering::SeqCst),
        baseline + u64::from(AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD) * 2
    );
    run_text_turn(&session, "blocked again").await;
    assert_eq!(
        summary_calls.load(Ordering::SeqCst),
        baseline + u64::from(AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD) * 2
    );

    // Switching models resets the breaker so automatic compaction runs again.
    allow_summary_success.store(true, Ordering::SeqCst);
    session
        .set_model("model-beta")
        .expect("set_model should succeed");
    run_text_turn(&session, "after model switch").await;
    assert_eq!(
        summary_calls.load(Ordering::SeqCst),
        baseline + u64::from(AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD) * 2 + 1,
        "switching models must reset the automatic compaction circuit breaker"
    );

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn compactor_retry_and_trim_bounds_hold_across_public_api() {
    let ids = AtomicU64::new(0);
    let calls = Arc::new(AtomicU64::new(0));
    let seen = calls.clone();
    let compactor = create_full_compactor(FullCompactorOptions {
        call_model: Box::new(move |_, _| {
            seen.fetch_add(1, Ordering::SeqCst);
            Box::pin(stream::iter(vec![ModelStreamEvent::Error {
                error: ProviderError {
                    kind: ProviderErrorKind::PromptTooLong,
                    message: "prompt exceeds context window".into(),
                    status: Some(400),
                    code: None,
                    error_type: None,
                    media_origins: None,
                    media_repair_complete: false,
                    credential_recovery: None,
                    retry_after_ms: None,
                    request_id: None,
                },
            }]))
        }),
        model: "model".into(),
        max_output_tokens: Some(2_000),
        uuid: Box::new(move || format!("trim-{}", ids.fetch_add(1, Ordering::Relaxed))),
    });
    let config = default_config();
    let result = compactor
        .full_compact(user_messages(16), &config, None, false)
        .await;
    assert!(!result.compacted);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        (MAX_PROMPT_TOO_LONG_TRIM_ROUNDS + 1) as u64
    );
    assert!(result
        .diagnostics
        .iter()
        .any(|diag| diag.kind == CompactionDiagnosticKind::PromptTooLong));

    // Also verify `create_compactor` exposes `CircuitBreakerOpen` after 3 auto failures.
    let auto_calls = Arc::new(AtomicU64::new(0));
    let auto_seen = auto_calls.clone();
    let ids2 = AtomicU64::new(0);
    let engine_compactor = create_compactor(CompactorOptions {
        call_model: Box::new(move |_, _| {
            auto_seen.fetch_add(1, Ordering::SeqCst);
            Box::pin(stream::iter(vec![stop(ModelStopReason::ToolUse)]))
        }),
        model: "model".into(),
        max_output_tokens: Some(2_000),
        uuid: Box::new(move || format!("cb-{}", ids2.fetch_add(1, Ordering::Relaxed))),
    });
    for _ in 0..AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD {
        let failed = engine_compactor
            .post_turn_compact(user_messages(2), &config, None)
            .await;
        assert!(!failed.compacted);
    }
    assert_eq!(
        auto_calls.load(Ordering::SeqCst),
        u64::from(AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD)
    );
    let skipped = engine_compactor
        .post_turn_compact(user_messages(2), &config, None)
        .await;
    assert!(!skipped.compacted);
    assert_eq!(
        skipped.reason,
        Some(CompactionNoopReason::CircuitBreakerOpen)
    );
    assert_eq!(
        auto_calls.load(Ordering::SeqCst),
        u64::from(AUTO_COMPACT_CIRCUIT_BREAKER_THRESHOLD)
    );
}
