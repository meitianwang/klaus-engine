//! Defect: switching a long multi-step tool session (such as an encrypted
//! remote checkpoint or a larger-window transcript) onto a Gemini / Cloud Code
//! Assist model failed during chunked migration or downshift compaction with
//! HTTP 400 `antigravity_request_rejected [INVALID_ARGUMENT]: Please ensure that function call turn comes immediately after a user turn or after a function response turn.`
//! Root cause: `portable_migration` split and bisected chunks after any closed
//! `ToolResult` even when an earlier user-turn boundary fit within the chunk
//! budget (leaving the next chunk starting at `Message::Assistant(ToolUse)`),
//! `closed_exchange_end` capped parallel tool batches at 8 items, and
//! `GeminiProvider` serialized leading `Message::Assistant` turns at
//! `contents[0]` with `role: "model"` and no preceding `user` turn.
//! Work item: 2026-12-19 Gemini chunked migration and downshift tool-turn ordering fix.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{resolve_config, Input, TurnOptions};
use klaus_agent_core::provider::gemini::{
    Content, GeminiApiError, GeminiChunkStream, GeminiClient, GeminiProvider,
    GeminiProviderOptions, GenerateContentParameters, GenerateContentResponse,
};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_codec, RuntimeString};
use klaus_agent_core::schemas::message::{Message, NativeCompactionCheckpoint, Usage};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::{ProviderError, ProviderErrorKind};
use klaus_agent_core::types::events::EngineEvent;
use klaus_agent_core::types::provider::{
    AuthHeaders, ModelCapabilities, ModelProvider, ModelRequest, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo, RemoteCompactionResult, RemoteCompactionSupport,
};
use serde_json::json;

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

const LARGE_WINDOW: u64 = 400_000;
const TINY_WINDOW: u64 = 16_000;

fn msg(value: serde_json::Value) -> Message {
    runtime_codec::decode_text(&value.to_string().into()).unwrap()
}

fn source_config(name: &str, model: &str, window: u64) -> serde_json::Value {
    json!({
        "model": model,
        "contextWindow": window,
        "maxOutputTokens": 1_000,
        "autoCompaction": true,
        "prewarm": false,
        "thinking": false,
        "loopDetection": false,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "maxRetries": 0,
        "compactionStreamMaxRetries": 0,
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access",
        "modelSource": {
            "source": name,
            "modelId": model,
            "selection": format!("{name}:{model}")
        }
    })
}

struct EncryptedCheckpointSourceProvider {
    info: ProviderInfo,
    blocked: Arc<AtomicBool>,
    stream_calls: Arc<AtomicUsize>,
}

impl EncryptedCheckpointSourceProvider {
    fn new(blocked: Arc<AtomicBool>, stream_calls: Arc<AtomicUsize>) -> Arc<Self> {
        Arc::new(Self {
            info: ProviderInfo {
                name: "remote-checkpoint-source".into(),
                default_model: "large-remote-model".into(),
                base_url: None,
                env_key: None,
            },
            blocked,
            stream_calls,
        })
    }
}

#[async_trait]
impl ModelProvider for EncryptedCheckpointSourceProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            streaming: true,
            tools: true,
            thinking: true,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: LARGE_WINDOW,
            max_output_tokens: 4_000,
            vision: true,
            native_pdf: true,
            image_limits: None,
            max_media_blocks: None,
            supports_image_detail_original: false,
        }
    }

    fn remote_compaction_support(&self, _: &RuntimeString) -> RemoteCompactionSupport {
        RemoteCompactionSupport::ResponsesV2
    }

    async fn native_checkpoint_compatibility(
        &self,
        checkpoint: &NativeCompactionCheckpoint,
        _: &RuntimeString,
        _: &AbortSignal,
    ) -> Result<bool, ProviderError> {
        Ok(checkpoint.source == "https://checkpoint-origin.example.invalid/v1")
    }

    async fn compact_remote(
        &self,
        _: ModelRequest,
        _: AbortSignal,
    ) -> Result<RemoteCompactionResult, ProviderError> {
        if self.blocked.load(Ordering::SeqCst) {
            return Err(ProviderError {
                kind: ProviderErrorKind::Quota,
                message: "Deselected source must not be called".into(),
                status: Some(429),
                code: Some("insufficient_quota".into()),
                error_type: None,
                retry_after_ms: None,
                request_id: None,
                media_origins: None,
                media_repair_complete: false,
                credential_recovery: None,
            });
        }
        Ok(RemoteCompactionResult {
            checkpoint: NativeCompactionCheckpoint {
                source: "https://checkpoint-origin.example.invalid/v1".into(),
                auth_scope: "scope-a".into(),
                model: "large-remote-model".into(),
                comp_hash: None,
                response_id: "resp-checkpoint-1".into(),
                encrypted_content: "opaque-encrypted-checkpoint-payload".into(),
                retained_input: Vec::new(),
                retained_input_metadata: Vec::new(),
            },
            usage: Some(Usage {
                input_tokens: 1_000,
                output_tokens: 50,
                cache_read_input_tokens: 0,
                cache_creation_input_tokens: 0,
                total_tokens: None,
            }),
        })
    }

    fn stream(&self, _: ModelRequest, _: AbortSignal) -> ModelStream {
        self.stream_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(futures::stream::iter([ModelStreamEvent::Error {
            error: ProviderError {
                kind: ProviderErrorKind::Quota,
                message: "Deselected source must not be streamed".into(),
                status: Some(429),
                code: Some("insufficient_quota".into()),
                error_type: None,
                retry_after_ms: None,
                request_id: None,
                media_origins: None,
                media_repair_complete: false,
                credential_recovery: None,
            },
        }]))
    }
}

fn validate_strict_gemini_function_turns(contents: &[Content]) -> Result<(), GeminiApiError> {
    if contents.is_empty() {
        return Err(GeminiApiError {
            status: Some(400),
            message: "antigravity_request_rejected [INVALID_ARGUMENT]: contents must not be empty."
                .into(),
            headers: None,
        });
    }
    if contents.last().is_some_and(|last| last.role == "model") {
        return Err(GeminiApiError {
            status: Some(400),
            message: "antigravity_request_rejected [INVALID_ARGUMENT]: Requests ending with a model turn are not supported."
                .into(),
            headers: None,
        });
    }
    let mut prev_role: Option<&RuntimeString> = None;
    for (idx, content) in contents.iter().enumerate() {
        if prev_role.is_some_and(|role| role == &content.role) {
            return Err(GeminiApiError {
                status: Some(400),
                message: format!(
                    "antigravity_request_rejected [INVALID_ARGUMENT]: non-alternating role at index {idx}"
                ),
                headers: None,
            });
        }
        prev_role = Some(&content.role);
        if content.parts.is_empty() {
            return Err(GeminiApiError {
                status: Some(400),
                message: format!(
                    "antigravity_request_rejected [INVALID_ARGUMENT]: empty parts at index {idx}"
                ),
                headers: None,
            });
        }
        if content.role == "model" {
            let call_count = content
                .parts
                .iter()
                .filter(|part| part.function_call.is_some())
                .count();
            if call_count > 0 {
                let preceded_by_user_or_response = idx > 0
                    && contents[idx - 1].role == "user"
                    && !contents[idx - 1].parts.is_empty();
                if !preceded_by_user_or_response {
                    return Err(GeminiApiError {
                        status: Some(400),
                        message: "antigravity_request_rejected [INVALID_ARGUMENT]: Please ensure that function call turn comes immediately after a user turn or after a function response turn."
                            .into(),
                        headers: None,
                    });
                }
                let followed_by_matching_responses = contents.get(idx + 1).is_some_and(|next| {
                    next.role == "user"
                        && next
                            .parts
                            .iter()
                            .filter(|part| part.function_response.is_some())
                            .count()
                            == call_count
                });
                if !followed_by_matching_responses {
                    return Err(GeminiApiError {
                        status: Some(400),
                        message: "antigravity_request_rejected [INVALID_ARGUMENT]: Please ensure that function response turn comes immediately after a function call turn."
                            .into(),
                        headers: None,
                    });
                }
            } else if idx == 0 {
                return Err(GeminiApiError {
                    status: Some(400),
                    message: "antigravity_request_rejected [INVALID_ARGUMENT]: Please ensure that multiturn requests start with a user turn."
                        .into(),
                    headers: None,
                });
            }
        }
    }
    Ok(())
}

struct StrictGeminiMigrationClient {
    requests: Arc<Mutex<Vec<GenerateContentParameters>>>,
    overflow_once_when_contents_exceed: Option<usize>,
    overflow_fired: AtomicBool,
}

impl StrictGeminiMigrationClient {
    fn new(
        requests: Arc<Mutex<Vec<GenerateContentParameters>>>,
        overflow_once_when_contents_exceed: Option<usize>,
    ) -> Arc<Self> {
        Arc::new(Self {
            requests,
            overflow_once_when_contents_exceed,
            overflow_fired: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl GeminiClient for StrictGeminiMigrationClient {
    async fn generate_content_stream(
        &self,
        params: GenerateContentParameters,
        _headers: Option<AuthHeaders>,
        _extra_headers: Vec<(String, String)>,
        _signal: AbortSignal,
    ) -> Result<GeminiChunkStream, GeminiApiError> {
        self.requests.lock().unwrap().push(params.clone());
        validate_strict_gemini_function_turns(&params.contents)?;
        if let Some(threshold) = self.overflow_once_when_contents_exceed {
            if params.contents.len() > threshold
                && !self.overflow_fired.swap(true, Ordering::SeqCst)
            {
                return Err(GeminiApiError {
                    status: Some(400),
                    message: "INVALID_ARGUMENT: input token count exceeds the maximum number of tokens allowed"
                        .into(),
                    headers: None,
                });
            }
        }
        let is_summary = params.config.tools.is_none();
        let reply_text = if is_summary {
            "Structured checkpoint: preserved user requirements, tool findings, and verification state."
        } else {
            "Gemini resumed cleanly from the migrated multi-step tool history."
        };
        let response: GenerateContentResponse = runtime_codec::decode_value(
            &runtime_codec::decode_text(
                &json!({
                    "candidates": [{
                        "content": {
                            "role": "model",
                            "parts": [{"text": reply_text}]
                        },
                        "finishReason": "STOP"
                    }],
                    "usageMetadata": {
                        "promptTokenCount": 200,
                        "candidatesTokenCount": 24,
                        "totalTokenCount": 224
                    }
                })
                .to_string()
                .into(),
            )
            .unwrap(),
        )
        .unwrap();
        Ok(Box::pin(futures::stream::iter([Ok(response)])))
    }
}

fn gemini_target_provider(
    client: Arc<StrictGeminiMigrationClient>,
    window: u64,
) -> Arc<dyn ModelProvider> {
    Arc::new(GeminiProvider::new(GeminiProviderOptions {
        client: Some(client),
        default_model: Some("gemini-4-carbon-high".into()),
        capabilities: Some(ModelCapabilities {
            context_window: Some(window),
            max_output_tokens: Some(1_000),
            tools: Some(true),
            vision: true,
            native_pdf: true,
            ..Default::default()
        }),
        ..Default::default()
    }))
}

fn rendered_contents_text(contents: &[Content]) -> String {
    let mut text = String::new();
    for content in contents {
        for part in &content.parts {
            if let Some(part_text) = &part.text {
                if let Ok(utf8) = part_text.try_to_utf8() {
                    text.push_str(&utf8);
                    text.push('\n');
                }
            }
            if let Some(resp) = &part.function_response {
                if let Ok(encoded) = runtime_codec::encode_text(&resp.response) {
                    if let Ok(utf8) = encoded.try_to_utf8() {
                        text.push_str(&utf8);
                        text.push('\n');
                    }
                }
            }
        }
    }
    text
}

#[tokio::test]
async fn encrypted_checkpoint_multi_turn_tool_session_migrates_to_gemini_at_user_turn_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let blocked = Arc::new(AtomicBool::new(false));
    let old_stream_calls = Arc::new(AtomicUsize::new(0));
    let gemini_requests = Arc::new(Mutex::new(Vec::new()));
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.path().join("sessions").to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    // Build 3 user turns, each with 3 sequential tool calls (~7.5K tokens per user turn).
    // With TINY_WINDOW = 16_000 (chunk budget ~12K), Turn 0 + first tool step of Turn 1
    // fits in budget (~10K), whereas Turn 0 + all of Turn 1 exceeds budget (~15K).
    // Splitting inside Turn 1 previously started Chunk 1 on `Assistant(ToolUse)` and
    // triggered Gemini HTTP 400 `function call turn comes immediately after a user turn...`.
    let mut history = Vec::new();
    for turn_idx in 0..3 {
        history.push(msg(json!({
            "type": "user",
            "uuid": format!("u-turn-{turn_idx}"),
            "content": [{"type": "text", "text": format!("TURN_{turn_idx}_USER_ANCHOR: verify subsystem {turn_idx} thoroughly.")}]
        })));
        for step_idx in 0..3 {
            let call_id = format!("turn-{turn_idx}-call-{step_idx}");
            history.push(msg(json!({
                "type": "assistant",
                "uuid": format!("a-{turn_idx}-{step_idx}"),
                "model": "large-remote-model",
                "content": [
                    {"type": "text", "text": format!("TURN_{turn_idx}_STEP_{step_idx}: {}", "Detailed subsystem inspection notes. ".repeat(180))},
                    {"type": "tool_use", "id": call_id, "name": "read", "input": {"path": format!("src/sub_{turn_idx}_{step_idx}.rs")}}
                ]
            })));
            history.push(msg(json!({
                "type": "tool_result",
                "uuid": format!("tr-{turn_idx}-{step_idx}"),
                "toolUseId": call_id,
                "content": [{"type": "text", "text": format!("OUTPUT_{turn_idx}_{step_idx}: {}", "Validated module invariants. ".repeat(60))}],
                "isError": false
            })));
        }
        history.push(msg(json!({
            "type": "assistant",
            "uuid": format!("a-final-{turn_idx}"),
            "model": "large-remote-model",
            "content": [{"type": "text", "text": format!("Completed subsystem {turn_idx} verification.")}]
        })));
    }

    let mut options = agent_options(process.clone());
    options.provider =
        EncryptedCheckpointSourceProvider::new(blocked.clone(), old_stream_calls.clone());
    options.config = Some(source_config(
        "remote-checkpoint-source",
        "large-remote-model",
        LARGE_WINDOW,
    ));
    options.cwd = Some(dir.path().to_string_lossy().into_owned());
    options.include_default_agents = Some(false);

    let session = Agent::new(options)
        .open_session(
            store,
            StartSessionOptions {
                initial_history: Some(history),
                user_config_dir: Some(dir.path().to_string_lossy().into_owned().into()),
                base_instructions: Some("System instructions for verification.".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // Compact into an opaque remote checkpoint (archived raw turns remain in JsonlSessionStore).
    let compacted = session.compact(None).await.unwrap();
    assert!(compacted.compacted);
    blocked.store(true, Ordering::SeqCst);

    // Switch inference to Gemini (`TINY_WINDOW`) and continue the conversation.
    let client = StrictGeminiMigrationClient::new(gemini_requests.clone(), None);
    session
        .reconfigure_inference(
            gemini_target_provider(client, TINY_WINDOW),
            resolve_config(source_config(
                "antigravity",
                "gemini-4-carbon-high",
                TINY_WINDOW,
            ))
            .unwrap(),
            None,
            None,
            session.model_revision(),
        )
        .unwrap();

    let events: Vec<_> = tokio::time::timeout(
        Duration::from_secs(15),
        session
            .run_streamed(
                Input::Text("Summarize status across all three subsystems.".into()),
                TurnOptions::default(),
            )
            .events
            .collect(),
    )
    .await
    .unwrap();

    assert!(
        !events
            .iter()
            .any(|e| matches!(e, EngineEvent::TurnFailed { .. })),
        "migrating encrypted multi-turn tool session onto Gemini must not 400: {events:?}"
    );
    assert_eq!(old_stream_calls.load(Ordering::SeqCst), 0);

    {
        let recorded = gemini_requests.lock().unwrap();
        let summary_calls: Vec<_> = recorded
            .iter()
            .filter(|params| params.config.tools.is_none())
            .collect();
        assert!(
            summary_calls.len() >= 3,
            "expected multi-chunk migration summaries on Gemini, got {}",
            summary_calls.len()
        );
        // Every chunk must cut cleanly at a user-turn boundary rather than inside a
        // multi-step tool loop when user boundaries fit within the chunk budget.
        for (chunk_idx, params) in summary_calls.iter().enumerate() {
            let first_turn_text = rendered_contents_text(&params.contents[..1]);
            assert!(
                !first_turn_text.contains("Continue from where you left off"),
                "chunk {chunk_idx} unnecessarily fell back to a mid-tool-loop synthetic continuation anchor: {first_turn_text}"
            );
            assert!(
                first_turn_text.contains(&format!("TURN_{chunk_idx}_USER_ANCHOR"))
                    || first_turn_text.contains("Earlier conversation summarized")
                    || first_turn_text.contains("Structured checkpoint"),
                "chunk {chunk_idx} did not align to user turn boundary; first user turn was: {first_turn_text}"
            );
        }
    }

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
}

#[tokio::test]
async fn single_oversized_multi_round_and_wide_parallel_tool_turn_downshifts_to_gemini_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let blocked = Arc::new(AtomicBool::new(true));
    let old_stream_calls = Arc::new(AtomicUsize::new(0));
    let gemini_requests = Arc::new(Mutex::new(Vec::new()));

    // One giant user turn with 16 sequential tool rounds (including a 10-way parallel
    // tool batch in round 0, exceeding the old 8-item `closed_exchange_end` cap) so
    // `split_chunks` and `bisect_closed_messages` MUST split between `ToolResult` and
    // the next `Assistant(ToolUse)` inside the same user turn.
    let mut history = vec![msg(json!({
        "type": "user",
        "uuid": "u-single-giant",
        "content": [{"type": "text", "text": "SINGLE_TURN_ANCHOR: audit all 16 crates in one pass."}]
    }))];

    // Round 0: 10 parallel tool calls in a single assistant turn.
    let mut parallel_blocks = vec![json!({
        "type": "text",
        "text": format!("PARALLEL_ROUND_0: {}", "Coordinated multi-file inspection. ".repeat(60))
    })];
    for p in 0..10 {
        parallel_blocks.push(json!({
            "type": "tool_use",
            "id": format!("wide-call-{p}"),
            "name": "read",
            "input": {"path": format!("crates/mod_{p}/lib.rs")}
        }));
    }
    history.push(msg(json!({
        "type": "assistant",
        "uuid": "a-wide-0",
        "model": "large-remote-model",
        "content": parallel_blocks
    })));
    for p in 0..10 {
        history.push(msg(json!({
            "type": "tool_result",
            "uuid": format!("tr-wide-{p}"),
            "toolUseId": format!("wide-call-{p}"),
            "content": [{"type": "text", "text": format!("WIDE_RESULT_{p}: verified.")}],
            "isError": false
        })));
    }

    for i in 1..16 {
        let call_id = format!("seq-call-{i}");
        history.push(msg(json!({
            "type": "assistant",
            "uuid": format!("a-seq-{i}"),
            "model": "large-remote-model",
            "content": [
                {"type": "text", "text": format!("SEQ_ROUND_{i}: {}", "Deep crate invariant trace sentence. ".repeat(150))},
                {"type": "tool_use", "id": call_id, "name": "read", "input": {"path": format!("crates/crate_{i}.rs")}}
            ]
        })));
        history.push(msg(json!({
            "type": "tool_result",
            "uuid": format!("tr-seq-{i}"),
            "toolUseId": call_id,
            "content": [{"type": "text", "text": format!("SEQ_RESULT_{i}: ok.")}],
            "isError": false
        })));
    }

    let mut options = agent_options(process.clone());
    options.provider = EncryptedCheckpointSourceProvider::new(blocked, old_stream_calls.clone());
    options.config = Some(source_config(
        "remote-checkpoint-source",
        "large-remote-model",
        LARGE_WINDOW,
    ));
    options.cwd = Some(dir.path().to_string_lossy().into_owned());
    options.include_default_agents = Some(false);

    let session = Agent::new(options).start_session(StartSessionOptions {
        initial_history: Some(history),
        user_config_dir: Some(dir.path().to_string_lossy().into_owned().into()),
        base_instructions: Some("Continue the single-turn multi-crate audit.".into()),
        ..Default::default()
    });

    // Inject one PromptTooLong rejection on >4 contents as well so `bisect_closed_messages`
    // and Gemini token-count overflow classification are exercised against strict Gemini
    // turn-order validation.
    let client = StrictGeminiMigrationClient::new(gemini_requests.clone(), Some(4));
    session
        .reconfigure_inference(
            gemini_target_provider(client, TINY_WINDOW),
            resolve_config(source_config(
                "antigravity",
                "gemini-4-carbon-high",
                TINY_WINDOW,
            ))
            .unwrap(),
            None,
            None,
            session.model_revision(),
        )
        .unwrap();

    let events: Vec<_> = tokio::time::timeout(
        Duration::from_secs(15),
        session
            .run_streamed(
                Input::Text("Proceed with final audit report.".into()),
                TurnOptions::default(),
            )
            .events
            .collect(),
    )
    .await
    .unwrap();

    assert!(
        !events
            .iter()
            .any(|e| matches!(e, EngineEvent::TurnFailed { .. })),
        "single oversized multi-step tool turn downshifting onto Gemini must not 400: {events:?}"
    );
    assert_eq!(old_stream_calls.load(Ordering::SeqCst), 0);

    {
        let recorded = gemini_requests.lock().unwrap();
        assert!(
            recorded.len() >= 4,
            "expected multi-chunk + bisected Gemini summary calls plus turn call, got {}",
            recorded.len()
        );
        let combined: String = recorded
            .iter()
            .filter(|params| params.config.tools.is_none())
            .map(|params| rendered_contents_text(&params.contents))
            .collect();
        assert!(combined.contains("SINGLE_TURN_ANCHOR"));
        for p in 0..10 {
            assert!(
                combined.contains(&format!("WIDE_RESULT_{p}")),
                "parallel tool result {p} missing"
            );
        }
        for i in 1..16 {
            assert!(
                combined.contains(&format!("SEQ_ROUND_{i}:")),
                "sequential round {i} missing"
            );
        }
    }

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
}

#[tokio::test]
async fn manual_compaction_overflow_trim_on_gemini_anchors_leading_function_call_turn() {
    let dir = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let gemini_requests = Arc::new(Mutex::new(Vec::new()));

    // History starts with User -> Assistant(ToolUse) -> ToolResult so when manual
    // compaction hits PromptTooLong once and `trim_oldest_request_chunk` drops
    // `messages[0]` (`User`), the retry slice begins directly with `Assistant(ToolUse)`.
    let history = vec![
        msg(json!({
            "type": "user",
            "uuid": "u-head",
            "content": [{"type": "text", "text": "Initial user prompt dropped on overflow trim."}]
        })),
        msg(json!({
            "type": "assistant",
            "uuid": "a-head-tool",
            "model": "gemini-4-carbon-high",
            "content": [
                {"type": "tool_use", "id": "head-tool-1", "name": "read", "input": {"path": "src/lib.rs"}}
            ]
        })),
        msg(json!({
            "type": "tool_result",
            "uuid": "tr-head-tool",
            "toolUseId": "head-tool-1",
            "content": [{"type": "text", "text": "RETAINED_TOOL_OUTPUT: pub fn entry() {}"}],
            "isError": false
        })),
        msg(json!({
            "type": "assistant",
            "uuid": "a-tail",
            "model": "gemini-4-carbon-high",
            "content": [{"type": "text", "text": "Inspected src/lib.rs."}]
        })),
    ];

    let client = StrictGeminiMigrationClient::new(gemini_requests.clone(), Some(2));
    let mut options = agent_options(process.clone());
    options.provider = gemini_target_provider(client, TINY_WINDOW);
    options.config = Some(source_config(
        "antigravity",
        "gemini-4-carbon-high",
        TINY_WINDOW,
    ));
    options.cwd = Some(dir.path().to_string_lossy().into_owned());
    options.include_default_agents = Some(false);

    let session = Agent::new(options).start_session(StartSessionOptions {
        initial_history: Some(history),
        user_config_dir: Some(dir.path().to_string_lossy().into_owned().into()),
        base_instructions: Some("Compact cleanly on overflow.".into()),
        ..Default::default()
    });

    let outcome = session.compact(None).await.unwrap();
    assert!(
        outcome.compacted,
        "overflow-trimmed manual compaction on Gemini must succeed: {outcome:?}"
    );
    assert_eq!(gemini_requests.lock().unwrap().len(), 2);

    session.shutdown_and_wait().await.unwrap();
    process.shutdown().await.unwrap();
}
