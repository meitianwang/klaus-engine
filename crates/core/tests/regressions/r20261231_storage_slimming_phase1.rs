//! Regression fixtures for Phase 1 rollout/index storage slimming:
//! 1. 10x compactions + history repair + rollback with a 3 MB inline image:
//!    verifies every `compacted` line stays `< 128 KiB`, oversized media is
//!    pooled to `<config_dir>/media/`, no redundant `approvalParentHistory` is
//!    written, `runtime_resume` anchors at the latest `model_start > 0`, and
//!    resumed/rehydrated model context stays exact.
//! 2. `thread_index` write-before-chunk display bounding with a 4 MB inline
//!    image + 2 MB `tool_result_output`: verifies SQLite chunk bytes are
//!    bounded prior to chunking, Schema v10 is unchanged, and legacy un-trimmed
//!    rows remain readable.
//! 3. `search_index` streaming line-by-line rebuild over a >= 100 MB synthetic
//!    rollout: verifies search hits match post-rollback semantics while keeping
//!    memory overhead bounded.

use base64::Engine as _;
use futures::StreamExt;
use klaus_agent_core::engine::agent::{Agent, AgentOptions, StartSessionOptions};
use klaus_agent_core::engine::deps::EngineDepsOverrides;
use klaus_agent_core::engine::session::{resolve_config, Input, TurnOptions, UserContentPart};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_codec, runtime_json, RuntimeString};
use klaus_agent_core::schemas::content::ContentBlock;
use klaus_agent_core::schemas::message::{Message, Usage};
use klaus_agent_core::schemas::rollout::{RolloutItem, SessionMeta, SessionRole};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::media_pool::hydrate_messages_media;
use klaus_agent_core::store::rollout::parse_rollout_line;
use klaus_agent_core::store::runtime_resume;
use klaus_agent_core::store::search::SessionSearchOptions;
use klaus_agent_core::store::search_index::SearchIndexCoordinator;
use klaus_agent_core::store::session_store::SessionStore;
use klaus_agent_core::store::thread_index::{MessageWindow, TurnIndexDb};
use klaus_agent_core::testing::shared_test_process_supervisor;
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::events::EngineEvent;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tempfile::tempdir;

/// Build a valid-header synthetic PNG payload whose base64 encoding exceeds
/// `min_base64_bytes`.
fn make_synthetic_png_base64(min_base64_bytes: usize) -> (Vec<u8>, String) {
    let min_raw = (min_base64_bytes * 3) / 4 + 64;
    let mut raw = Vec::with_capacity(min_raw);
    // Standard 8-byte PNG signature so magic-byte MIME sniffing recognizes image/png.
    raw.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    while raw.len() < min_raw {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        raw.extend_from_slice(&state.to_le_bytes());
    }
    let b64 = base64::engine::general_purpose::STANDARD.encode(&raw);
    assert!(b64.len() >= min_base64_bytes);
    (raw, b64)
}

struct StubProvider {
    info: ProviderInfo,
    counter: AtomicUsize,
    captured_requests: Mutex<Vec<ModelRequest>>,
}

impl StubProvider {
    fn new(name: &str, model: &str) -> Arc<Self> {
        Arc::new(Self {
            info: ProviderInfo {
                name: name.into(),
                default_model: model.into(),
                base_url: None,
                env_key: None,
            },
            counter: AtomicUsize::new(0),
            captured_requests: Mutex::new(Vec::new()),
        })
    }
}

impl ModelProvider for StubProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: true,
            context_window: 200_000,
            max_output_tokens: 4_000,
            vision: true,
            native_pdf: true,
            image_limits: None,
            max_media_blocks: None,
            supports_image_detail_original: false,
        }
    }

    fn stream(&self, req: ModelRequest, _signal: AbortSignal) -> ModelStream {
        let model = req.model.clone();
        self.captured_requests.lock().unwrap().push(req);
        let n = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        let text = format!("Summary or reply #{n}");
        Box::pin(futures::stream::iter(vec![
            ModelStreamEvent::MessageStart { model },
            ModelStreamEvent::TextDelta { text: text.into() },
            ModelStreamEvent::MessageStop {
                stop_reason: ModelStopReason::EndTurn,
                usage: Usage {
                    input_tokens: 1_200,
                    output_tokens: 64,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                    total_tokens: None,
                },
            },
        ]))
    }
}

fn minimal_config(source: &str, model: &str) -> Value {
    json!({
        "model": model,
        "contextWindow": 200_000,
        "maxOutputTokens": 4_000,
        "autoCompaction": true,
        "precomputeCompaction": false,
        "prewarm": false,
        "thinking": false,
        "loopDetection": false,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "contextHints": false,
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access",
        "modelSource": {
            "source": source,
            "modelId": model,
            "selection": format!("{source}:{model}")
        }
    })
}

fn build_agent_options(
    process_context: RuntimeProcessContext,
    provider: Arc<dyn ModelProvider>,
    cwd: String,
    config: Value,
) -> AgentOptions {
    AgentOptions {
        process_context,
        provider,
        config: Some(config),
        tools: Some(Vec::new()),
        web_fetch_page: None,
        browser_runtime: None,
        capability_roots: Vec::new(),
        cwd: Some(cwd),
        deps: EngineDepsOverrides::default(),
        compactor: None,
        approval_handler: None,
        approval_reviewer: None,
        elicit_handler: None,
        credential_store: None,
        hooks: Vec::new(),
        observer: Some(None),
        logger: None,
        pricing: None,
        agents: None,
        include_default_agents: Some(false),
        skills: None,
        output_styles: None,
        workflows: None,
        mcp_catalog: None,
        plugin_catalog: None,
        lsp_servers: None,
        agent_memory: None,
        mcp_clients: None,
        mcp_server_configs: Vec::new(),
        mcp_tools: None,
        refresh_tools: None,
        system_prompt_provider: None,
        plugins: Vec::new(),
        plugin_load_report: None,
    }
}

fn find_rollout_path(sessions_dir: &Path, thread_id: &str) -> std::path::PathBuf {
    for entry in std::fs::read_dir(sessions_dir).unwrap() {
        let path = entry.unwrap().path();
        if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
            if name.contains(thread_id) && name.ends_with(".jsonl") {
                return path;
            }
        }
    }
    panic!("rollout file for {thread_id} not found in {sessions_dir:?}");
}

#[tokio::test]
async fn ten_compactions_history_repair_and_rollback_stay_bounded_and_resumable() {
    let dir = tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();

    let process = RuntimeProcessContext::initialize(shared_test_process_supervisor()).unwrap();
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let provider_a = StubProvider::new("stub-a", "model-alpha");
    let provider_b = StubProvider::new("stub-b", "model-beta");

    let options = build_agent_options(
        process.clone(),
        provider_a.clone(),
        dir.path().to_string_lossy().into_owned(),
        minimal_config("stub-a", "model-alpha"),
    );

    let session = Agent::new(options)
        .open_session(
            store.clone(),
            StartSessionOptions {
                user_config_dir: Some(dir.path().to_string_lossy().into_owned().into()),
                base_instructions: Some("Assistant.".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let thread_id = session.id.try_to_utf8().unwrap();

    // Turn 1: attach a 3 MB inline base64 PNG image (without a pre-existing source_path).
    let (raw_png, b64_3mb) = make_synthetic_png_base64(3 * 1024 * 1024);
    let turn1_events: Vec<_> = session
        .run_streamed(
            Input::Parts(vec![
                UserContentPart::Text {
                    text: "Inspect this 3MB image.".into(),
                    harness_envelope: None,
                },
                UserContentPart::Image {
                    mime_type: "image/png".into(),
                    base64: b64_3mb.clone().into(),
                    source_path: None,
                },
            ]),
            TurnOptions::default(),
        )
        .events
        .collect()
        .await;
    assert!(turn1_events
        .iter()
        .any(|ev| matches!(ev, EngineEvent::TurnCompleted { .. })));

    // Run 10 consecutive compactions interspersed with ordinary turns.
    for round in 1..=10usize {
        let evs: Vec<_> = session
            .run_streamed(
                Input::Text(format!("Round {round} work item.").into()),
                TurnOptions::default(),
            )
            .events
            .collect()
            .await;
        assert!(evs
            .iter()
            .any(|ev| matches!(ev, EngineEvent::TurnCompleted { .. })));
        let outcome = session
            .compact(Some(format!("Keep round {round} concise.").into()))
            .await
            .expect("compaction succeeds");
        assert!(outcome.compacted, "round {round} should compact");
    }

    // Trigger a model switch (causing history_repair with usage invalidation),
    // then another turn on the new model, then a rollback of the last turn.
    session
        .reconfigure_inference(
            provider_b.clone(),
            resolve_config(minimal_config("stub-b", "model-beta")).unwrap(),
            None,
            None,
            session.model_revision(),
        )
        .unwrap();
    let switch_evs: Vec<_> = session
        .run_streamed(
            Input::Text("Post-switch turn to be kept.".into()),
            TurnOptions::default(),
        )
        .events
        .collect()
        .await;
    assert!(switch_evs
        .iter()
        .any(|ev| matches!(ev, EngineEvent::TurnCompleted { .. })));

    let rollback_turn_evs: Vec<_> = session
        .run_streamed(
            Input::Text("Turn that will be rolled back.".into()),
            TurnOptions::default(),
        )
        .events
        .collect()
        .await;
    assert!(rollback_turn_evs
        .iter()
        .any(|ev| matches!(ev, EngineEvent::TurnCompleted { .. })));

    let rollback_outcome = session.rollback(1).await.expect("rollback succeeds");
    assert_eq!(rollback_outcome.dropped_turns, 1);

    // Flush and close session before inspecting the rollout file on disk.
    session.shutdown_and_wait().await.unwrap();
    let rollout_path = find_rollout_path(&sessions_dir, &thread_id);
    let raw_rollout = std::fs::read_to_string(&rollout_path).unwrap();
    let rollout_bytes = raw_rollout.len();

    let mut compacted_count = 0usize;
    let mut max_compacted_bytes = 0usize;
    let mut approval_inline_count = 0usize;
    let mut pooled_image_path: Option<String> = None;

    for line in raw_rollout.lines().filter(|l| !l.trim().is_empty()) {
        assert!(
            line.len() < 512 * 1024,
            "no rollout line should still embed a raw 3 MB base64 image (saw {} bytes)",
            line.len()
        );
        let parsed: Value = serde_json::from_str(line).unwrap();
        if parsed.get("kind").and_then(Value::as_str) == Some("compacted") {
            compacted_count += 1;
            max_compacted_bytes = max_compacted_bytes.max(line.len());
            if parsed
                .get("approvalParentHistory")
                .is_some_and(|v| !v.is_null())
            {
                approval_inline_count += 1;
            }
        }
        if let Some(RolloutItem::Message {
            message: Message::User(user),
        }) = parse_rollout_line(line)
        {
            for block in &user.content {
                if let ContentBlock::Image(img) = block {
                    assert!(
                        img.base64.is_empty(),
                        "3 MB inline image must be cleared after write-time pooling"
                    );
                    let sp = img
                        .source_path
                        .as_ref()
                        .expect("pooled image must retain source_path")
                        .try_to_utf8()
                        .unwrap();
                    pooled_image_path = Some(sp);
                }
            }
        }
    }

    assert!(
        compacted_count >= 10,
        "expected >= 10 compacted rows, got {compacted_count}"
    );
    assert!(
        max_compacted_bytes < 128 * 1024,
        "max compacted row must be < 128 KiB, got {max_compacted_bytes} bytes"
    );
    assert_eq!(
        approval_inline_count, 0,
        "sessions without automatic reviewer or manual approval evidence must not inline approvalParentHistory"
    );

    let pooled_path = pooled_image_path.expect("expected pooled image path on user message");
    let pooled_bytes = std::fs::read(&pooled_path).expect("pooled media file must exist on disk");
    assert_eq!(
        pooled_bytes, raw_png,
        "pooled media file must match original 3 MB PNG bytes"
    );
    let expected_media_dir = klaus_agent_core::fs::paths::media_pool_dir();
    assert!(
        Path::new(&pooled_path).starts_with(Path::new(&expected_media_dir)),
        "pooled file {pooled_path} must live under isolated media pool {expected_media_dir}"
    );

    // Verify `runtime_resume` anchors at latest `model_start > 0` without scanning from line 0.
    // Check a pre-rollback snapshot (excluding trailing rollback) to verify `model_start > 0`,
    // then verify full post-rollback resume accuracy on the real rollout.
    let pre_rollback_lines: Vec<&str> = raw_rollout
        .lines()
        .filter(|l| {
            serde_json::from_str::<Value>(l)
                .ok()
                .and_then(|v| v.get("kind").and_then(Value::as_str).map(|s| s.to_string()))
                .as_deref()
                != Some("rollback")
        })
        .collect();
    let pre_rollback_path = dir.path().join("pre_rollback.jsonl");
    std::fs::write(&pre_rollback_path, pre_rollback_lines.join("\n") + "\n").unwrap();
    let cancel = AtomicBool::new(false);
    let (pre_resumed, model_start, evidence_start) = runtime_resume::load_with_anchors_for_test(
        pre_rollback_path.to_str().unwrap(),
        &thread_id,
        &cancel,
    )
    .unwrap();
    assert!(
        model_start > 0,
        "runtime_resume must fast-forward to latest compacted replacement anchor (got model_start={model_start})"
    );
    assert!(!pre_resumed.messages.is_empty());

    // Now verify full post-rollback resume accuracy on the real rollout.
    let resumed = store.resume(&thread_id).await.unwrap();
    let resumed_texts: Vec<String> = resumed
        .messages
        .iter()
        .filter_map(|m| match m {
            Message::User(u) => Some(
                u.content
                    .iter()
                    .filter_map(|b| match b {
                        ContentBlock::Text(t) => t.text.try_to_utf8().ok(),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            ),
            _ => None,
        })
        .collect();
    assert!(
        resumed_texts
            .iter()
            .any(|t| t.contains("Post-switch turn to be kept.")),
        "kept post-switch turn must survive resume after rollback: {resumed_texts:?}"
    );
    assert!(
        !resumed_texts
            .iter()
            .any(|t| t.contains("Turn that will be rolled back.")),
        "rolled-back turn must not reappear after resume: {resumed_texts:?}"
    );

    // Verify pooled image re-hydrates back to exact base64 for model request construction.
    let first_user_msg = raw_rollout
        .lines()
        .filter_map(parse_rollout_line)
        .find_map(|item| match item {
            RolloutItem::Message { message }
                if matches!(message, Message::User(ref u) if u.content.iter().any(|b| matches!(b, ContentBlock::Image(_)))) =>
            {
                Some(message)
            }
            _ => None,
        })
        .expect("first user message with pooled image");
    let mut to_hydrate = vec![first_user_msg];
    assert!(
        hydrate_messages_media(&mut to_hydrate),
        "pooled message must hydrate from disk"
    );
    match &to_hydrate[0] {
        Message::User(u) => {
            let hydrated_img = u
                .content
                .iter()
                .find_map(|b| match b {
                    ContentBlock::Image(i) => Some(i),
                    _ => None,
                })
                .unwrap();
            assert_eq!(
                hydrated_img.base64.try_to_utf8().unwrap(),
                b64_3mb,
                "hydrated image base64 must match original 3 MB upload byte-for-byte"
            );
        }
        _ => unreachable!(),
    }

    println!(
        "[FIXTURE1_METRICS] rollout_bytes={} compacted_count={} max_compacted_bytes={} approval_inline_count={} model_start={} evidence_start={} pooled_file_bytes={}",
        rollout_bytes,
        compacted_count,
        max_compacted_bytes,
        approval_inline_count,
        model_start,
        evidence_start,
        pooled_bytes.len()
    );

    process.shutdown().await.unwrap();
}

#[test]
fn thread_index_bounds_oversized_media_and_tool_output_before_chunking_and_reads_legacy_rows() {
    let dir = tempdir().unwrap();
    let rollout_path = dir.path().join("rollout.jsonl");
    let db_path = dir.path().join("threads-index.sqlite3");

    let (raw_png, b64_4mb) = make_synthetic_png_base64(4 * 1024 * 1024);
    let big_tool_input = "x".repeat(512 * 1024);
    let big_tool_output = "L".repeat(2 * 1024 * 1024);

    {
        let mut f = std::fs::File::create(&rollout_path).unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "turn_context",
                "ctx": {
                    "cwd": ".",
                    "model": "test-model",
                    "permissionMode": "default",
                    "turnId": "turn-1",
                    "startedAtMs": 1_700_000_000_000i64
                }
            })
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "message",
                "message": {
                    "type": "user",
                    "uuid": "u-img",
                    "content": [
                        {"type": "text", "text": "Analyze this 4 MB image"},
                        {"type": "image", "mimeType": "image/png", "base64": b64_4mb}
                    ]
                }
            })
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "message",
                "message": {
                    "type": "assistant",
                    "uuid": "a-tool",
                    "model": "test-model",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "call-1",
                            "name": "bash",
                            "input": { "command": big_tool_input }
                        }
                    ]
                }
            })
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "message",
                "message": {
                    "type": "tool_result",
                    "uuid": "tr-1",
                    "toolUseId": "call-1",
                    "isError": false,
                    "content": [{"type": "text", "text": "ok"}]
                }
            })
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "event",
                "event": "tool_result_output",
                "turnId": "turn-1",
                "payload": {
                    "toolUseId": "call-1",
                    "output": { "stdout": big_tool_output }
                }
            })
        )
        .unwrap();
        f.flush().unwrap();
    }

    let raw_rollout_len = std::fs::metadata(&rollout_path).unwrap().len();
    let rollout_str = rollout_path.to_string_lossy().into_owned();
    let db_str = db_path.to_string_lossy().into_owned();

    let mut db = TurnIndexDb::open(&db_str).unwrap();
    let page = db
        .turn_slice(
            "thread-bounded",
            &rollout_str,
            raw_rollout_len,
            1,
            "turn-1",
            MessageWindow {
                cursor: None,
                limit: 10,
                desc: false,
            },
        )
        .unwrap()
        .expect("turn slice returned");
    assert_eq!(page.history.history.len(), 3);

    // Inspect SQLite directly to verify Schema v10 and pre-chunk bounding.
    let conn = Connection::open(&db_str).unwrap();
    let user_version: i64 = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(user_version, 10, "SQLite schema user_version must stay 10");

    let total_chunk_bytes: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM history_item_chunks WHERE thread = ?1",
            params!["thread-bounded"],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        total_chunk_bytes < 256 * 1024,
        "indexed chunk bytes must be bounded (< 256 KiB) after write-before-chunk bounding, got {total_chunk_bytes} (raw rollout was {raw_rollout_len})"
    );

    // Confirm the 4 MB image was pooled to disk and its stored message chunk has empty base64 + surviving sourcePath.
    let encoded_page = runtime_codec::encode_value(&page.history).unwrap();
    let img_block = &encoded_page["history"][0]["content"][1];
    assert_eq!(img_block["base64"].as_string().unwrap(), "");
    let sp = img_block["sourcePath"]
        .as_string()
        .expect("pooled image must have sourcePath")
        .try_to_utf8()
        .unwrap();
    assert_eq!(
        std::fs::read(&sp).unwrap(),
        raw_png,
        "pooled 4 MB PNG must match original bytes"
    );

    // Confirm the 2 MB tool_result_output was bounded before writing to SQLite.
    let out_chunk_bytes: i64 = conn
        .query_row(
            "SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM history_item_chunks WHERE thread = ?1 AND item_id = 'output:tr-1'",
            params!["thread-bounded"],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        out_chunk_bytes < 128 * 1024,
        "tool_result_output chunk must be < 128 KiB, got {out_chunk_bytes}"
    );

    // Legacy compatibility: inject an un-trimmed legacy row directly into `history_item_chunks`
    // (simulating an existing pre-Phase-1 v10 SQLite database) and verify `turn_slice` reads it cleanly.
    let legacy_rollout = dir.path().join("legacy.jsonl");
    {
        let mut f = std::fs::File::create(&legacy_rollout).unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "turn_context",
                "ctx": {
                    "cwd": ".",
                    "model": "test-model",
                    "permissionMode": "default",
                    "turnId": "legacy-turn",
                    "startedAtMs": 1_700_000_000_001i64
                }
            })
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "message",
                "message": {
                    "type": "user",
                    "uuid": "legacy-u1",
                    "content": [{"type": "text", "text": "placeholder"}]
                }
            })
        )
        .unwrap();
        f.flush().unwrap();
    }
    let legacy_len = std::fs::metadata(&legacy_rollout).unwrap().len();
    let legacy_str = legacy_rollout.to_string_lossy().into_owned();
    let _ = db
        .turn_slice(
            "thread-legacy",
            &legacy_str,
            legacy_len,
            1,
            "legacy-turn",
            MessageWindow {
                cursor: None,
                limit: 10,
                desc: false,
            },
        )
        .unwrap()
        .unwrap();

    // Overwrite the stored chunk with an un-trimmed legacy payload carrying inline base64 > 64 KiB.
    let (_legacy_png, legacy_b64) = make_synthetic_png_base64(128 * 1024);
    let legacy_untrimmed_json = json!({
        "type": "user",
        "uuid": "legacy-u1",
        "content": [
            {"type": "text", "text": "legacy untrimmed row"},
            {"type": "image", "mimeType": "image/png", "base64": legacy_b64}
        ]
    })
    .to_string();
    conn.execute(
        "UPDATE history_item_chunks SET payload = ?1 WHERE thread = 'thread-legacy' AND item_id = 'message:legacy-u1' AND part = 0",
        params![legacy_untrimmed_json.as_bytes()],
    )
    .unwrap();
    drop(conn);

    // Re-read the legacy un-trimmed row via TurnIndexDb::turn_slice (guarded read_projection).
    let legacy_page = db
        .turn_slice(
            "thread-legacy",
            &legacy_str,
            legacy_len,
            1,
            "legacy-turn",
            MessageWindow {
                cursor: None,
                limit: 10,
                desc: false,
            },
        )
        .unwrap()
        .expect("legacy un-trimmed row must remain readable");
    assert_eq!(legacy_page.history.history.len(), 1);
    let legacy_encoded = runtime_codec::encode_value(&legacy_page.history).unwrap();
    let legacy_text = legacy_encoded["history"][0]["content"][0]["text"]
        .as_string()
        .unwrap()
        .try_to_utf8()
        .unwrap();
    assert_eq!(legacy_text, "legacy untrimmed row");
    // Ensure display-time bounding remains idempotent on legacy rows.
    let mut display_row = legacy_encoded["history"][0].clone();
    klaus_agent_core::store::thread_history::bound_history_row_for_display(&mut display_row);
    assert!(
        display_row["content"][1]["path"].as_string().is_some(),
        "display-time bounding must still pool legacy inline base64 rows idempotently"
    );
    let _ = runtime_json::stringify(&display_row);

    println!(
        "[FIXTURE2_METRICS] raw_rollout_bytes={} total_sqlite_chunk_bytes={} output_chunk_bytes={} user_version={} legacy_row_readable=true",
        raw_rollout_len, total_chunk_bytes, out_chunk_bytes, user_version
    );
}

#[cfg(unix)]
fn current_rss_bytes() -> u64 {
    #[cfg(target_os = "macos")]
    {
        let pid = std::process::id().to_string();
        if let Ok(out) = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
        {
            if let Ok(text) = std::str::from_utf8(&out.stdout) {
                if let Ok(kib) = text.trim().parse::<u64>() {
                    return kib * 1024;
                }
            }
        }
        0
    }
    #[cfg(not(target_os = "macos"))]
    {
        if let Ok(statm) = std::fs::read_to_string("/proc/self/statm") {
            if let Some(pages) = statm
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse::<u64>().ok())
            {
                return pages * 4096;
            }
        }
        0
    }
}

#[cfg(not(unix))]
fn current_rss_bytes() -> u64 {
    0
}

#[tokio::test]
async fn search_index_streams_100mb_rollout_matching_legacy_hits_with_bounded_memory() {
    let dir = tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    let archive_dir = dir.path().join("archive");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::create_dir_all(&archive_dir).unwrap();

    let thread_id = "large-stream-session-001";
    let rollout_path = sessions_dir.join(format!("20261231-000000-{thread_id}.jsonl"));

    // Build a >= 100 MB synthetic rollout containing:
    // - SessionMeta header
    // - Early needle (turn-start)
    // - Rolled-back turn with needle that MUST NOT match
    // - Hundreds of large padding records + multi-MB overlong lines (> 2 MiB MAX_SEARCH_LINE_BYTES)
    // - Mid needle (turn-mid)
    // - Tail needle (turn-end)
    {
        let mut f = std::io::BufWriter::with_capacity(
            256 * 1024,
            std::fs::File::create(&rollout_path).unwrap(),
        );
        let meta = SessionMeta {
            id: thread_id.into(),
            created_at: 1_700_000_000_000,
            cwd: dir.path().to_string_lossy().into_owned().into(),
            model: "test-model".into(),
            title: Some("Streaming Search Stress Session".into()),
            originator: None,
            cli_version: None,
            source: None,
            role: Some(SessionRole::Main),
            parent_thread_id: None,
            forked_from_id: None,
            git: None,
            host_metadata: None,
        };
        let meta_line =
            klaus_agent_core::store::rollout::serialize_rollout_item(&RolloutItem::SessionMeta {
                schema_version: 2,
                meta,
            });
        writeln!(f, "{meta_line}").unwrap();

        // Turn 1 (kept)
        writeln!(
            f,
            "{}",
            json!({"kind":"turn_context","ctx":{"cwd":".","model":"test-model","permissionMode":"default","turnId":"turn-start","startedAtMs":1_700_000_001_000i64}})
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind":"message",
                "message":{
                    "type":"user",
                    "uuid":"u-start",
                    "content":[{"type":"text","text":"needleAlphaStart quantum telemetry checkpoint"}]
                }
            })
        )
        .unwrap();

        // Turn 2 (will be rolled back -> needleGhostRollback MUST NOT be indexed)
        writeln!(
            f,
            "{}",
            json!({"kind":"turn_context","ctx":{"cwd":".","model":"test-model","permissionMode":"default","turnId":"turn-ghost","startedAtMs":1_700_000_002_000i64}})
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind":"message",
                "message":{
                    "type":"user",
                    "uuid":"u-ghost",
                    "content":[{"type":"text","text":"needleGhostRollback should disappear after rollback"}]
                }
            })
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({"kind":"rollback","numTurns":1,"timestamp":1_700_000_002_500i64})
        )
        .unwrap();

        // Write ~52 MB of padding: mix of 200 KiB ordinary event lines and 3 MiB overlong lines.
        let event_pad = "p".repeat(200 * 1024);
        let overlong_pad = "Z".repeat(3 * 1024 * 1024);
        for i in 0..160usize {
            writeln!(
                f,
                "{{\"kind\":\"event\",\"event\":\"bulk_pad\",\"payload\":{{\"seq\":{i},\"data\":\"{event_pad}\"}}}}"
            )
            .unwrap();
            if i % 20 == 0 {
                // Overlong line (> 2 MiB MAX_SEARCH_LINE_BYTES) containing a sentinel that MUST be skipped.
                writeln!(
                    f,
                    "{{\"kind\":\"message\",\"message\":{{\"type\":\"user\",\"uuid\":\"overlong-{i}\",\"content\":[{{\"type\":\"text\",\"text\":\"needleOverlongSkipped {overlong_pad}\"}}]}}}}"
                )
                .unwrap();
            }
        }

        // Mid needle (kept)
        writeln!(
            f,
            "{}",
            json!({"kind":"turn_context","ctx":{"cwd":".","model":"test-model","permissionMode":"default","turnId":"turn-mid","startedAtMs":1_700_000_003_000i64}})
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind":"message",
                "message":{
                    "type":"assistant",
                    "uuid":"a-mid",
                    "model":"test-model",
                    "content":[{"type":"text","text":"needleBetaMiddle streaming verification marker"}]
                }
            })
        )
        .unwrap();

        // Another ~52 MB of padding so total file strictly exceeds 100 MiB.
        for i in 160..320usize {
            writeln!(
                f,
                "{{\"kind\":\"event\",\"event\":\"bulk_pad\",\"payload\":{{\"seq\":{i},\"data\":\"{event_pad}\"}}}}"
            )
            .unwrap();
            if i % 20 == 0 {
                writeln!(
                    f,
                    "{{\"kind\":\"message\",\"message\":{{\"type\":\"user\",\"uuid\":\"overlong-{i}\",\"content\":[{{\"type\":\"text\",\"text\":\"needleOverlongSkipped {overlong_pad}\"}}]}}}}"
                )
                .unwrap();
            }
        }

        // Tail needle (kept)
        writeln!(
            f,
            "{}",
            json!({"kind":"turn_context","ctx":{"cwd":".","model":"test-model","permissionMode":"default","turnId":"turn-end","startedAtMs":1_700_000_004_000i64}})
        )
        .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind":"message",
                "message":{
                    "type":"user",
                    "uuid":"u-end",
                    "content":[{"type":"text","text":"needleGammaTail final streaming anchor"}]
                }
            })
        )
        .unwrap();
        f.flush().unwrap();
    }

    let rollout_bytes = std::fs::metadata(&rollout_path).unwrap().len();
    assert!(
        rollout_bytes >= 100 * 1024 * 1024,
        "synthetic rollout must be >= 100 MiB, got {rollout_bytes} bytes"
    );

    let rss_before = current_rss_bytes();
    let started = Instant::now();
    let coord = SearchIndexCoordinator::new(sessions_dir.clone(), archive_dir.clone());
    coord
        .sync_now(true)
        .await
        .expect("full streaming rebuild succeeds");
    let elapsed_ms = started.elapsed().as_millis();
    let rss_after = current_rss_bytes();
    let rss_delta = rss_after.saturating_sub(rss_before);

    // Helper to query the freshly built FTS5 index.
    let run_query = |q: &str| {
        let coord = Arc::clone(&coord);
        let q = q.to_string();
        async move {
            let mut opts = SessionSearchOptions::default();
            opts.query = q.into();
            let (page, _) = coord
                .try_query(&opts, &AbortSignal::new())
                .await
                .unwrap()
                .expect("index query ready");
            page
        }
    };

    let hit_start = run_query("needleAlphaStart").await;
    assert_eq!(hit_start.items.len(), 1);
    assert_eq!(
        hit_start.items[0]
            .turn_id
            .as_ref()
            .and_then(|t| t.try_to_utf8().ok())
            .as_deref(),
        Some("turn-start")
    );

    let hit_mid = run_query("needleBetaMiddle").await;
    assert_eq!(hit_mid.items.len(), 1);
    assert_eq!(
        hit_mid.items[0]
            .turn_id
            .as_ref()
            .and_then(|t| t.try_to_utf8().ok())
            .as_deref(),
        Some("turn-mid")
    );

    let hit_end = run_query("needleGammaTail").await;
    assert_eq!(hit_end.items.len(), 1);
    assert_eq!(
        hit_end.items[0]
            .turn_id
            .as_ref()
            .and_then(|t| t.try_to_utf8().ok())
            .as_deref(),
        Some("turn-end")
    );

    let hit_ghost = run_query("needleGhostRollback").await;
    assert!(
        hit_ghost.items.is_empty(),
        "rolled-back turn must not appear in search hits"
    );

    let hit_overlong = run_query("needleOverlongSkipped").await;
    assert!(
        hit_overlong.items.is_empty(),
        "lines exceeding MAX_SEARCH_LINE_BYTES must be skipped"
    );

    // Streaming rebuild must not materialize the entire 100+ MiB file into a single String.
    assert!(
        rss_delta < 64 * 1024 * 1024,
        "streaming rebuild RSS delta ({rss_delta} bytes) must stay well below 100 MiB rollout size ({rollout_bytes} bytes)"
    );

    println!(
        "[FIXTURE3_METRICS] rollout_bytes={} elapsed_ms={} rss_before_bytes={} rss_after_bytes={} rss_delta_bytes={}",
        rollout_bytes, elapsed_ms, rss_before, rss_after, rss_delta
    );
}
