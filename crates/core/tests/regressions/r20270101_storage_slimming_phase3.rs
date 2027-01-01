//! Regression fixtures for Phase 3 rollout storage slimming:
//! 1. `rollout_migration v2` cold-segment archiving under `sessions/.segments/<threadId>/`
//!    and CAS externalization of multi-round `compacted` snapshots, nested base64
//!    media, and `approvalParentHistory` payloads:
//!    - verifies read-only `preview`, >99% active rollout byte reduction,
//!      CAS deduplication across repeated compaction rounds, SHA-256 + offset +
//!      rolling prefix-hash verification on cold segments, `JsonlSessionStore`
//!      ghost-session exclusion, paged history across cold and hot segments,
//!      streaming `SearchIndexCoordinator` rebuild across cold and hot turns,
//!      `runtime_resume` fast-forward anchoring (`model_start > 0`,
//!      `evidence_start > 0`) with hydrated `$klausCas` approval checkpoints,
//!      and cross-segment `rollback` replay.
//! 2. Self-contained `portable_history` bundle export, integrity verification,
//!    broken-link detection, source-directory deletion, and isolated destination
//!    config-root import with rewritten CAS/media paths and intact resume/history.
//! 3. Operational guardrails: active writer-lease yield (`conflict` / `WouldBlock`),
//!    corrupt JSON line safe skip without data loss, injected commit-failure
//!    atomic rollback with zero orphan files, and idempotent second-run behavior.

use base64::Engine as _;
use klaus_agent_core::engine::approval_capture::ReviewParentHistory;
use klaus_agent_core::runtime_values::{runtime_codec, runtime_json, RuntimeString};
use klaus_agent_core::schemas::content::ContentBlock;
use klaus_agent_core::schemas::message::Message;
use klaus_agent_core::schemas::rollout::RolloutItem;
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::media_pool::hydrate_messages_media;
use klaus_agent_core::store::portable_history::{
    export_portable_session_bundle, import_portable_session_bundle, recover_portable_history,
    verify_portable_session_bundle,
};
use klaus_agent_core::store::rollout::parse_rollout_line;
use klaus_agent_core::store::rollout_migration::{
    acknowledge, apply, apply_with_commit_guard_for_test, preview_with_options, MigrationKind,
    MigrationOptions, MigrationStatus, VERSION,
};
use klaus_agent_core::store::rollout_segments::{
    for_each_logical_rollout_line, read_manifest_for_rollout, verify_manifest_segments,
    COLD_MANIFEST_VERSION,
};
use klaus_agent_core::store::runtime_resume;
use klaus_agent_core::store::search::SessionSearchOptions;
use klaus_agent_core::store::search_index::SearchIndexCoordinator;
use klaus_agent_core::store::session_store::{
    ListOptions, RolloutMigrationMode, RolloutMigrationRequest, SessionStore,
};
use klaus_agent_core::types::abort::AbortSignal;
use serde_json::{json, Value};
use std::io::Write;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tempfile::tempdir;

fn make_synthetic_png_base64(min_base64_bytes: usize, seed: u64) -> (Vec<u8>, String) {
    let min_raw = (min_base64_bytes * 3) / 4 + 64;
    let mut raw = Vec::with_capacity(min_raw);
    raw.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15 ^ seed.wrapping_mul(0xBF58_476D_1CE4_E5B9);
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

fn dir_bytes_recursive(path: &Path) -> u64 {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return 0;
    };
    if meta.is_file() {
        return meta.len();
    }
    if !meta.is_dir() {
        return 0;
    }
    let Ok(entries) = std::fs::read_dir(path) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .map(|entry| dir_bytes_recursive(&entry.path()))
        .sum()
}

fn count_files_with_ext(dir: &Path, suffix: &str) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .filter(|e| {
            e.path().is_file()
                && e.file_name()
                    .to_str()
                    .is_some_and(|name| name.ends_with(suffix))
        })
        .count()
}

fn parse_message(value: &Value) -> Message {
    match parse_rollout_line(&value.to_string()).expect("valid message rollout line") {
        RolloutItem::Message { message } => message,
        other => panic!("expected message item, got {other:?}"),
    }
}

fn messages_text_dump(messages: &[Message]) -> String {
    messages
        .iter()
        .map(|m| {
            let v = runtime_codec::encode_value(m).unwrap();
            runtime_json::stringify(&v).try_to_utf8().unwrap()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Construct a multi-round bloated resident-bot rollout containing:
/// - 5 completed compaction cycles (`compacted` rows), each duplicating the same
///   1.5 MiB inline PNG screenshot inside `replacementHistory` AND embedding a
///   multi-MiB `approvalParentHistory` snapshot with a `data:image/png;base64,...`
///   data URL;
/// - distinct searchable markers in early cold rounds and the hot tail;
/// - a live post-compaction hot tail with one user turn (including the image)
///   and one assistant reply.
fn write_bloated_resident_bot_rollout(
    sessions_dir: &Path,
    thread_id: &str,
    png_b64: &str,
) -> PathBuf {
    std::fs::create_dir_all(sessions_dir).unwrap();
    let rollout_path = sessions_dir.join(format!("1735689600000-{thread_id}.jsonl"));
    let mut out = std::io::BufWriter::with_capacity(
        256 * 1024,
        std::fs::File::create(&rollout_path).unwrap(),
    );

    writeln!(
        out,
        "{}",
        json!({
            "kind": "session_meta",
            "schemaVersion": 3,
            "meta": {
                "id": thread_id,
                "createdAt": 1_735_689_600_000i64,
                "cwd": "/tmp/isolated-bot-workspace",
                "model": "fixture-model",
                "title": "Resident Coordinator Long-Lived Session",
                "role": "main",
                "hostMetadata": {"botId": "bot-fixture"}
            }
        })
    )
    .unwrap();

    let mut approval = ReviewParentHistory::default();
    let data_url = format!("data:image/png;base64,{png_b64}");

    for round in 1..=5 {
        let turn_id = format!("turn-cold-{round}");
        let needle = match round {
            1 => "phase3_cold_needle_alpha_8842",
            3 => "phase3_cold_needle_gamma_9913",
            _ => "ordinary_cold_round_progress",
        };
        writeln!(
            out,
            "{}",
            json!({
                "kind": "turn_context",
                "ctx": {
                    "cwd": "/tmp/isolated-bot-workspace",
                    "model": "fixture-model",
                    "permissionMode": "default",
                    "turnId": turn_id,
                    "startedAtMs": 1_735_689_600_000i64 + (round as i64) * 10_000
                }
            })
        )
        .unwrap();

        let user_row = json!({
            "kind": "message",
            "message": {
                "type": "user",
                "uuid": format!("u-cold-{round}"),
                "content": [
                    {"type": "text", "text": format!("Round {round} inspection request ({needle})")},
                    {"type": "image", "mimeType": "image/png", "base64": png_b64}
                ]
            }
        });
        let assistant_row = json!({
            "kind": "message",
            "message": {
                "type": "assistant",
                "uuid": format!("a-cold-{round}"),
                "model": "fixture-model",
                "content": [
                    {"type": "text", "text": format!("Completed round {round} audit for {needle}. {}", "detail ".repeat(512))}
                ],
                "usage": {
                    "inputTokens": 1200_u64,
                    "outputTokens": 350_u64
                }
            }
        });

        // Feed the message into approval capture, including a large inline data-URL note so
        // `approvalParentHistory` mirrors real multi-MiB nested base64 bloat across rounds.
        let approval_user = json!({
            "kind": "message",
            "message": {
                "type": "user",
                "uuid": format!("u-cold-{round}"),
                "content": [
                    {"type": "text", "text": format!("Approval evidence round {round}: {data_url}")}
                ]
            }
        });
        approval
            .accept(&parse_message(&approval_user), &turn_id)
            .unwrap();
        approval
            .accept(&parse_message(&assistant_row), &turn_id)
            .unwrap();

        writeln!(out, "{user_row}").unwrap();
        writeln!(out, "{assistant_row}").unwrap();

        let cp_runtime = approval.checkpoint().to_runtime_value().unwrap();
        let cp_json: Value =
            serde_json::from_str(&runtime_json::stringify(&cp_runtime).try_to_utf8().unwrap())
                .unwrap();

        // Each compaction embeds the repeated 1.5 MiB screenshot in `replacementHistory`
        // AND embeds the cumulative multi-MiB `approvalParentHistory`.
        let source_ids: Vec<String> = (1..=round)
            .flat_map(|r| [format!("u-cold-{r}"), format!("a-cold-{r}")])
            .collect();
        let compacted_row = json!({
            "kind": "compacted",
            "summary": format!("Compacted summary through round {round}"),
            "replacedRange": [0_u64, (round as u64) * 2],
            "sourceMessageIds": source_ids,
            "replacementHistory": [
                {
                    "type": "user",
                    "uuid": format!("u-summary-{round}"),
                    "content": [
                        {"type": "text", "text": format!("Carried context summary round {round}")},
                        {"type": "image", "mimeType": "image/png", "base64": png_b64}
                    ]
                },
                {
                    "type": "assistant",
                    "uuid": format!("a-summary-{round}"),
                    "model": "fixture-model",
                    "content": [
                        {"type": "text", "text": format!("Ready to continue after round {round}.")}
                    ]
                }
            ],
            "approvalParentHistory": cp_json
        });
        writeln!(out, "{compacted_row}").unwrap();
    }

    // Active hot tail (Round 6) after the latest compaction boundary.
    writeln!(
        out,
        "{}",
        json!({
            "kind": "turn_context",
            "ctx": {
                "cwd": "/tmp/isolated-bot-workspace",
                "model": "fixture-model",
                "permissionMode": "default",
                "turnId": "turn-hot-6",
                "startedAtMs": 1_735_689_700_000i64
            }
        })
    )
    .unwrap();
    writeln!(
        out,
        "{}",
        json!({
            "kind": "message",
            "message": {
                "type": "user",
                "uuid": "u-hot-6",
                "content": [
                    {"type": "text", "text": "Final live turn phase3_hot_needle_omega_7721"},
                    {"type": "image", "mimeType": "image/png", "base64": png_b64}
                ]
            }
        })
    )
    .unwrap();
    writeln!(
        out,
        "{}",
        json!({
            "kind": "message",
            "message": {
                "type": "assistant",
                "uuid": "a-hot-6",
                "model": "fixture-model",
                "content": [
                    {"type": "text", "text": "Live hot-tail response delivered."}
                ],
                "usage": {
                    "inputTokens": 1500_u64,
                    "outputTokens": 420_u64
                }
            }
        })
    )
    .unwrap();
    out.flush().unwrap();
    rollout_path
}

#[tokio::test]
async fn phase3_cold_segments_cas_dedup_search_resume_and_portable_bundle_roundtrip() {
    assert_eq!(VERSION, 2, "rollout_migration version must be 2");

    let src_root = tempdir().unwrap();
    let sessions_dir = src_root.path().join("sessions");
    let archive_dir = sessions_dir.join("archived");
    std::fs::create_dir_all(&archive_dir).unwrap();

    // 1.5 MiB base64 PNG repeated across 5 compaction cycles + approvalParentHistory + hot tail.
    let (raw_png, png_b64) = make_synthetic_png_base64(1_536 * 1024, 42);
    let thread_id = "sess-bot-bloated";
    let rollout_path = write_bloated_resident_bot_rollout(&sessions_dir, thread_id, &png_b64);

    let before_bytes = std::fs::metadata(&rollout_path).unwrap().len();
    assert!(
        before_bytes > 25 * 1024 * 1024,
        "synthetic bloated rollout must exceed 25 MiB before Phase 3 migration, got {before_bytes}"
    );
    let before_raw = std::fs::read(&rollout_path).unwrap();

    // 1. Read-only preview check: must report substantial reclaim without mutating disk or creating media/segments.
    let cancelled = AtomicBool::new(false);
    let opts = MigrationOptions::default();
    let plan = preview_with_options(&rollout_path, MigrationKind::Main, opts, &cancelled).unwrap();
    assert_eq!(plan.report.status, MigrationStatus::Preview);
    assert!(plan.report.cold_segment_count >= 1);
    assert!(plan.report.archived_cold_records >= 1);
    assert!(
        std::fs::read(&rollout_path).unwrap() == before_raw,
        "preview_with_options must stay strictly read-only"
    );
    assert!(
        !src_root.path().join("media").exists(),
        "preview_with_options must not materialize media/ or CAS directories"
    );
    assert!(
        !sessions_dir.join(".segments").exists(),
        "preview_with_options must not materialize sessions/.segments/"
    );

    // 2. Apply v2 migration (cold-segment archiving + CAS externalization).
    let applied = apply(&rollout_path, &plan, &cancelled).unwrap();
    acknowledge(&rollout_path).unwrap();
    assert_eq!(applied.status, MigrationStatus::Applied);
    assert!(applied.cas_externalized_bytes > 0);

    let hot_after_bytes = std::fs::metadata(&rollout_path).unwrap().len();
    let (seg_dir, manifest, _) = read_manifest_for_rollout(&rollout_path)
        .unwrap()
        .expect("cold segments manifest exists");
    assert_eq!(
        seg_dir,
        sessions_dir.join(".segments").join(thread_id),
        "cold segments must reside strictly inside hidden sessions/.segments/<threadId>/"
    );
    let cold_seg_bytes = dir_bytes_recursive(&seg_dir);
    let media_dir = src_root.path().join("media");
    let cas_dir = media_dir.join("cas");
    let total_media_and_cas_bytes = dir_bytes_recursive(&media_dir);
    let cas_only_bytes = dir_bytes_recursive(&cas_dir);
    let media_pool_only_bytes = total_media_and_cas_bytes.saturating_sub(cas_only_bytes);
    let total_after_bytes = hot_after_bytes + cold_seg_bytes + total_media_and_cas_bytes;

    let hot_reduction_pct = (1.0 - (hot_after_bytes as f64 / before_bytes as f64)) * 100.0;
    let total_reduction_pct = (1.0 - (total_after_bytes as f64 / before_bytes as f64)) * 100.0;

    println!(
        "[PHASE3_METRICS] before_rollout_bytes={} hot_after_bytes={} hot_reduction_pct={:.2}% cold_segments_bytes={} media_pool_bytes={} cas_store_bytes={} total_after_bytes={} total_disk_reduction_pct={:.2}% archived_cold_records={} cold_segment_count={} cas_externalized_bytes={}",
        before_bytes,
        hot_after_bytes,
        hot_reduction_pct,
        cold_seg_bytes,
        media_pool_only_bytes,
        cas_only_bytes,
        total_after_bytes,
        total_reduction_pct,
        applied.archived_cold_records,
        applied.cold_segment_count,
        applied.cas_externalized_bytes,
    );

    assert!(
        hot_after_bytes < 64 * 1024,
        "hot rollout should shrink below 64 KiB after cold-segment split + CAS externalization, got {hot_after_bytes}"
    );
    assert!(
        hot_reduction_pct > 99.0,
        "active rollout reduction must exceed 99%, got {hot_reduction_pct:.2}%"
    );
    assert!(
        total_reduction_pct > 85.0,
        "overall on-disk footprint (hot + compressed cold segments + deduplicated CAS/media) must shrink > 85%, got {total_reduction_pct:.2}%"
    );

    // 3. Verify CAS & media deduplication: the 1.5 MiB PNG repeated 16+ times across messages,
    // compacted replacementHistory, and approvalParentHistory data URLs is stored once in media/
    // and once as a deduplicated `.blob.zst` in media/cas/.
    let png_files_in_pool = count_files_with_ext(&media_dir, ".png");
    let blob_files_in_cas = count_files_with_ext(&cas_dir, ".blob.zst");
    let cas_envelopes_in_cas = count_files_with_ext(&cas_dir, ".cas.zst");
    assert_eq!(
        png_files_in_pool, 1,
        "identical PNG across 5 compaction cycles + hot tail must deduplicate to 1 pooled .png file"
    );
    assert_eq!(
        blob_files_in_cas, 1,
        "identical nested data-URL PNG across 5 approvalParentHistory snapshots must deduplicate to 1 .blob.zst"
    );
    assert!(
        cas_envelopes_in_cas >= 1,
        "approvalParentHistory snapshots must externalize to .cas.zst objects"
    );

    // Verify no line in the hot rollout embeds raw inline base64 or oversized payloads.
    let hot_text = std::fs::read_to_string(&rollout_path).unwrap();
    for line in hot_text.lines() {
        assert!(
            line.len() < 32 * 1024,
            "every hot rollout line must stay compact (< 32 KiB), saw {} bytes",
            line.len()
        );
        assert!(
            !line.contains(&png_b64[..256]),
            "hot rollout must not retain inline base64 PNG data"
        );
    }

    // 4. Verify cold segment manifest integrity and tamper detection.
    assert_eq!(manifest.version, COLD_MANIFEST_VERSION);
    assert!(!manifest.segments.is_empty());
    verify_manifest_segments(&seg_dir, &manifest, &cancelled)
        .expect("cold segment SHA-256, byte offsets, and rolling prefix hashes verify");

    // Flip one byte in the compressed segment file and prove `verify_manifest_segments` rejects it.
    let first_seg_path = seg_dir.join(&manifest.segments[0].file_name);
    let orig_seg_bytes = std::fs::read(&first_seg_path).unwrap();
    let mut tampered = orig_seg_bytes.clone();
    let last_idx = tampered.len() - 1;
    tampered[last_idx] ^= 0xFF;
    std::fs::write(&first_seg_path, &tampered).unwrap();
    assert!(
        verify_manifest_segments(&seg_dir, &manifest, &cancelled).is_err(),
        "corrupted cold segment must fail manifest integrity verification"
    );
    std::fs::write(&first_seg_path, &orig_seg_bytes).unwrap();
    verify_manifest_segments(&seg_dir, &manifest, &cancelled).unwrap();

    // 5. Verify JsonlSessionStore list (no ghost sessions from .segments), read_thread, and paged_thread_history.
    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: Some(archive_dir.to_string_lossy().into_owned()),
    });
    let listed = store.list(ListOptions::default()).await.unwrap();
    assert_eq!(
        listed.items.len(),
        1,
        "hidden sessions/.segments/ must never appear as ghost sessions in JsonlSessionStore::list"
    );
    assert_eq!(listed.items[0].id, thread_id);

    // Page backwards across hot tail into cold segments in pages of 2 turns.
    let mut cursor: Option<String> = None;
    let mut collected_texts = Vec::new();
    let mut pages_fetched = 0usize;
    loop {
        let page = store
            .paged_thread_history(thread_id, cursor.as_deref(), Some(2), None, None)
            .await
            .unwrap()
            .expect("thread exists");
        pages_fetched += 1;
        let encoded_history = runtime_codec::encode_value(&page.history).unwrap();
        collected_texts.push(
            runtime_json::stringify(&encoded_history)
                .try_to_utf8()
                .unwrap(),
        );
        if !page.page.has_more {
            break;
        }
        cursor = page.page.next_cursor;
        assert!(cursor.is_some());
    }
    let joined_paged = collected_texts.join("\n");
    assert!(
        pages_fetched >= 3,
        "expected multi-page traversal across hot and cold segments, got {pages_fetched} pages"
    );
    assert!(
        joined_paged.contains("phase3_cold_needle_alpha_8842"),
        "oldest cold-segment round 1 turn must be returned via paged_thread_history"
    );
    assert!(
        joined_paged.contains("phase3_cold_needle_gamma_9913"),
        "middle cold-segment round 3 turn must be returned via paged_thread_history"
    );
    assert!(
        joined_paged.contains("phase3_hot_needle_omega_7721"),
        "hot-tail round 6 turn must be returned via paged_thread_history"
    );

    // 6. Verify Phase 1 SearchIndexCoordinator streaming rebuild indexes both cold segments and hot tail.
    let search_coord = SearchIndexCoordinator::new(sessions_dir.clone(), archive_dir.clone());
    search_coord
        .sync_now(true)
        .await
        .expect("streaming search index rebuild over segmented rollout succeeds");
    for needle in [
        "phase3_cold_needle_alpha_8842",
        "phase3_cold_needle_gamma_9913",
        "phase3_hot_needle_omega_7721",
    ] {
        let mut q = SessionSearchOptions::default();
        q.query = needle.into();
        let (res, _) = search_coord
            .try_query(&q, &AbortSignal::new())
            .await
            .unwrap()
            .expect("search index ready");
        assert_eq!(
            res.items.len(),
            1,
            "streaming search rebuild must index {needle} across cold/hot segments"
        );
        assert_eq!(res.items[0].thread.id, thread_id);
    }

    // 7. Verify `runtime_resume` fast-forward anchor (`model_start > 0`, `evidence_start > 0`)
    // and full `$klausCas` hydration of `approvalParentHistory` + media hydration.
    let rollout_str = rollout_path.to_string_lossy().into_owned();
    let (resumed, model_start, evidence_start) =
        runtime_resume::load_with_anchors_for_test(&rollout_str, thread_id, &cancelled).unwrap();
    println!(
        "[PHASE3_RESUME_ANCHORS] model_start={} evidence_start={} model_items={} persisted_user_uuids={} usage_records={}",
        model_start,
        evidence_start,
        resumed.messages.len(),
        resumed.persisted_user_uuids.len(),
        resumed.usage.len()
    );
    assert!(
        model_start > 0,
        "runtime_resume model_start must fast-forward to hot compacted row (> 0), got {model_start}"
    );
    assert!(
        evidence_start > 0,
        "runtime_resume evidence_start must fast-forward via non-null $klausCas approvalParentHistory (> 0), got {evidence_start}"
    );
    let hydrated_approval = ReviewParentHistory::from_rollout(&resumed.recovery_items)
        .expect("ReviewParentHistory::from_rollout hydrates $klausCas checkpoint cleanly");
    let cp_val = hydrated_approval.checkpoint().to_runtime_value().unwrap();
    let cp_str = runtime_json::stringify(&cp_val).try_to_utf8().unwrap();
    assert!(
        cp_str.contains("Approval evidence round 5:") && cp_str.contains(&png_b64[..128]),
        "hydrated ReviewParentCheckpoint must restore nested data-URL payload from CAS blob"
    );
    // Cold-segment anchor must preserve deduplicated pre-cutoff user message IDs and token usage.
    assert!(
        resumed
            .persisted_user_uuids
            .contains(&RuntimeString::from("u-cold-1")),
        "cold_segment_anchor must preserve pre-cutoff persisted_user_uuids without scanning cold segments"
    );
    assert_eq!(
        resumed.usage.len(),
        6,
        "cold_segment_anchor + hot tail must preserve cumulative usage records (5 cold + 1 hot)"
    );

    // Ensure pooled images on resumed model messages are hydrated (either eagerly by
    // runtime_resume or via idempotent hydrate_messages_media) and prove exact 1.5 MiB PNG bytes.
    let mut resumed_msgs = resumed.messages.clone();
    let _ = hydrate_messages_media(&mut resumed_msgs);
    let hydrated_hot_b64 = resumed_msgs
        .iter()
        .filter_map(|m| match m {
            Message::User(u) => Some(u),
            _ => None,
        })
        .flat_map(|u| u.content.iter())
        .find_map(|b| match b {
            ContentBlock::Image(img) if !img.base64.is_empty() => {
                Some(img.base64.try_to_utf8().unwrap())
            }
            _ => None,
        })
        .expect("hydrated PNG base64 present");
    assert_eq!(hydrated_hot_b64, png_b64);

    // 8. Verify idempotent re-run: running `preview_with_options` again on the segmented rollout reports Unchanged.
    let second_plan =
        preview_with_options(&rollout_path, MigrationKind::Main, opts, &cancelled).unwrap();
    assert_eq!(
        second_plan.report.status,
        MigrationStatus::Unchanged,
        "second migration pass on an already-segmented v2 rollout must be idempotent Unchanged"
    );

    // 9. Verify `portable_history` self-contained bundle export, broken-link verification,
    // source config-root deletion, and isolated destination import.
    let bundle_root = tempdir().unwrap();
    let bundle_dir = bundle_root.path().join("portable-bundle");
    let export_report = export_portable_session_bundle(&rollout_path, &bundle_dir).unwrap();
    assert_eq!(export_report.thread_id, thread_id);
    assert!(export_report.segment_count >= 1);
    assert!(
        export_report.assets.len() >= 3,
        "bundle must pack pooled .png, .cas.zst, and transitive .blob.zst assets, got {}",
        export_report.assets.len()
    );

    let verified = verify_portable_session_bundle(&bundle_dir).unwrap();
    assert_eq!(verified.assets.len(), export_report.assets.len());

    // Temporarily quarantine one CAS blob inside the bundle to prove broken-link verification fails loudly.
    let bundle_cas_dir = bundle_dir.join("assets").join("media").join("cas");
    let one_blob = std::fs::read_dir(&bundle_cas_dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".blob.zst"))
        })
        .expect("transitive .blob.zst packed in bundle");
    let quarantined = bundle_root.path().join("quarantined.blob.zst");
    std::fs::rename(&one_blob, &quarantined).unwrap();
    assert!(
        verify_portable_session_bundle(&bundle_dir).is_err(),
        "missing CAS blob in portable bundle must be caught by verify_portable_session_bundle"
    );
    std::fs::rename(&quarantined, &one_blob).unwrap();
    verify_portable_session_bundle(&bundle_dir).unwrap();

    // Completely wipe the original source config directory so any un-rewritten absolute path would break!
    let old_root_str = src_root.path().to_string_lossy().into_owned();
    drop(store);
    drop(search_coord);
    src_root.close().unwrap();
    assert!(
        !Path::new(&old_root_str).exists(),
        "source config root must be completely deleted before isolated destination import"
    );

    // Import into a brand-new isolated destination config root.
    let dest_root = tempdir().unwrap();
    let imported_rollout_path =
        import_portable_session_bundle(&bundle_dir, dest_root.path(), false).unwrap();
    assert!(imported_rollout_path.exists());

    let imported_hot = std::fs::read_to_string(&imported_rollout_path).unwrap();
    assert!(
        !imported_hot.contains(&old_root_str),
        "imported hot rollout must rewrite all asset paths to dest_root without dangling references to deleted src_root"
    );

    // Verify imported cold segments, paged history, runtime_resume, and recover_portable_history in dest_root.
    let dest_sessions = dest_root.path().join("sessions");
    let dest_archive = dest_sessions.join("archived");
    let dest_store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dest_sessions.to_string_lossy().into_owned()),
        archive_dir: Some(dest_archive.to_string_lossy().into_owned()),
    });
    let dest_page = dest_store
        .paged_thread_history(thread_id, None, Some(50), None, None)
        .await
        .unwrap()
        .expect("imported thread readable");
    let dest_encoded = runtime_codec::encode_value(&dest_page.history).unwrap();
    let dest_page_json = runtime_json::stringify(&dest_encoded)
        .try_to_utf8()
        .unwrap();
    assert!(dest_page_json.contains("phase3_cold_needle_alpha_8842"));
    assert!(dest_page_json.contains("phase3_hot_needle_omega_7721"));

    let (dest_resumed, dest_model_start, dest_evidence_start) =
        runtime_resume::load_with_anchors_for_test(
            &imported_rollout_path.to_string_lossy(),
            thread_id,
            &cancelled,
        )
        .unwrap();
    assert!(dest_model_start > 0 && dest_evidence_start > 0);
    let dest_approval = ReviewParentHistory::from_rollout(&dest_resumed.recovery_items).unwrap();
    let dest_cp_val = dest_approval.checkpoint().to_runtime_value().unwrap();
    let dest_cp_str = runtime_json::stringify(&dest_cp_val).try_to_utf8().unwrap();
    assert!(dest_cp_str.contains("Approval evidence round 5:"));
    let mut dest_msgs = dest_resumed.messages.clone();
    let _ = hydrate_messages_media(&mut dest_msgs);
    let dest_hydrated_b64 = dest_msgs
        .iter()
        .filter_map(|m| match m {
            Message::User(u) => Some(u),
            _ => None,
        })
        .flat_map(|u| u.content.iter())
        .find_map(|b| match b {
            ContentBlock::Image(img) if !img.base64.is_empty() => {
                Some(img.base64.try_to_utf8().unwrap())
            }
            _ => None,
        })
        .expect("imported destination resumed messages retain hydrated PNG base64");
    assert_eq!(dest_hydrated_b64, png_b64);

    // Verify `recover_portable_history` over logical lines re-hydrates pooled media to raw PNG bytes.
    let mut logical_items = Vec::new();
    for_each_logical_rollout_line(&imported_rollout_path, 4 * 1024 * 1024, |line| {
        if let Some(item) = parse_rollout_line(line) {
            logical_items.push(item);
        }
        ControlFlow::Continue(())
    })
    .unwrap();
    let portable_msgs = recover_portable_history(&dest_resumed.messages, &[logical_items]).unwrap();
    let recovered_png_bytes = portable_msgs
        .iter()
        .filter_map(|m| match m {
            Message::User(u) => Some(u),
            _ => None,
        })
        .flat_map(|u| u.content.iter())
        .find_map(|b| match b {
            ContentBlock::Image(img) if !img.base64.is_empty() => Some(
                base64::engine::general_purpose::STANDARD
                    .decode(img.base64.try_to_utf8().unwrap())
                    .unwrap(),
            ),
            _ => None,
        })
        .expect("portable history recovers inline base64 from rewritten pooled media");
    assert!(
        recovered_png_bytes == raw_png,
        "recovered PNG bytes len {} != expected {}",
        recovered_png_bytes.len(),
        raw_png.len()
    );

    // 10. Cross-segment `rollback` verification on the imported segmented session:
    // Rewind 4 turns (hot Round 6 + cold Rounds 5, 4, 3) so only Rounds 1 and 2 remain active.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&imported_rollout_path)
            .unwrap();
        writeln!(f, "{}", json!({"kind": "rollback", "numTurns": 4})).unwrap();
    }
    let (rewound, _, _) = runtime_resume::load_with_anchors_for_test(
        &imported_rollout_path.to_string_lossy(),
        thread_id,
        &cancelled,
    )
    .unwrap();
    let rewound_dump = messages_text_dump(&rewound.messages);
    assert!(
        rewound_dump.contains("Carried context summary round 2"),
        "cross-segment rollback of 4 turns must replay cold-segment Round 2 compaction state, got: {rewound_dump}"
    );
    assert!(
        !rewound_dump.contains("Carried context summary round 5")
            && !rewound_dump.contains("phase3_hot_needle_omega_7721"),
        "Rounds 3..6 and later compactions must be excluded after cross-segment rollback"
    );

    let dest_search = SearchIndexCoordinator::new(dest_sessions, dest_archive);
    dest_search.sync_now(true).await.unwrap();
    let mut keep_q = SessionSearchOptions::default();
    keep_q.query = "phase3_cold_needle_alpha_8842".into();
    let (keep_hits, _) = dest_search
        .try_query(&keep_q, &AbortSignal::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(keep_hits.items.len(), 1);

    let mut dropped_q = SessionSearchOptions::default();
    dropped_q.query = "phase3_cold_needle_gamma_9913".into();
    let (dropped_hits, _) = dest_search
        .try_query(&dropped_q, &AbortSignal::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        dropped_hits.items.len(),
        0,
        "rolled-back cold-segment turn must not remain searchable after streaming rebuild"
    );
}

#[tokio::test]
async fn phase3_safety_guardrails_corrupt_skip_active_lock_yield_and_atomic_rollback() {
    let root = tempdir().unwrap();
    let sessions_dir = root.path().join("sessions");
    let archive_dir = sessions_dir.join("archived");
    std::fs::create_dir_all(&archive_dir).unwrap();

    let (_raw_png, png_b64) = make_synthetic_png_base64(512 * 1024, 99);

    // Session A: healthy bloated session eligible for v2 cold-segment + CAS migration.
    let healthy_path = write_bloated_resident_bot_rollout(&sessions_dir, "sess-healthy", &png_b64);

    // Session B: active session holding a live writer lease (must yield immediately with `conflict`).
    let locked_path = write_bloated_resident_bot_rollout(&sessions_dir, "sess-locked", &png_b64);

    // Session C: session with a malformed/truncated JSON line (must log & skip safely without mutating bytes).
    let corrupt_path = sessions_dir.join("1735689600009-sess-corrupt.jsonl");
    {
        let mut f = std::fs::File::create(&corrupt_path).unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "kind": "session_meta",
                "schemaVersion": 3,
                "meta": {
                    "id": "sess-corrupt",
                    "createdAt": 1_735_689_600_009i64,
                    "cwd": "/tmp",
                    "model": "fixture-model"
                }
            })
        )
        .unwrap();
        writeln!(f, "{{\"kind\":\"message\",\"message\":{{\"broken_json\":").unwrap();
    }
    let corrupt_before = std::fs::read(&corrupt_path).unwrap();

    // 1. Test atomic rollback on injected pre-commit failure against `healthy_path` BEFORE store batch run.
    let cancelled = AtomicBool::new(false);
    let healthy_before = std::fs::read(&healthy_path).unwrap();
    let preview_plan = preview_with_options(
        &healthy_path,
        MigrationKind::Main,
        MigrationOptions::default(),
        &cancelled,
    )
    .unwrap();
    let injected_err =
        apply_with_commit_guard_for_test(&healthy_path, &preview_plan, &cancelled, || {
            Err(std::io::Error::other(
                "injected commit failure before publication",
            ))
        });
    assert!(
        injected_err.is_err(),
        "injected commit failure must abort apply"
    );
    assert!(
        std::fs::read(&healthy_path).unwrap() == healthy_before,
        "failed apply must preserve original rollout bytes atomically"
    );
    assert!(
        !sessions_dir.join(".segments").join("sess-healthy").exists(),
        "failed apply must clean up staged cold segment directory with zero orphans"
    );

    // 2. Acquire real writer lease on `sess-locked` and run `SessionStore::migrate_rollouts` across all three sessions.
    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: Some(archive_dir.to_string_lossy().into_owned()),
    });
    let active_lease = store
        .resume_runtime_for_write("sess-locked")
        .await
        .expect("acquire writer lease on sess-locked");
    active_lease.rollout.flush().await.unwrap();
    let locked_before = std::fs::read(&locked_path).unwrap();

    let batch_report = store
        .migrate_rollouts(
            RolloutMigrationRequest {
                mode: RolloutMigrationMode::Apply,
                expected_source_revisions: None,
            },
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .expect("store batch migration must succeed while skipping corrupt and locked sessions");

    let status_for = |id: &str| -> String {
        batch_report
            .files
            .iter()
            .find(|entry| {
                entry
                    .get("path")
                    .and_then(|v| v.as_string())
                    .and_then(|s| s.try_to_utf8().ok())
                    .is_some_and(|p| p.contains(id))
            })
            .and_then(|entry| entry.get("status"))
            .and_then(|v| v.as_string())
            .and_then(|s| s.try_to_utf8().ok())
            .unwrap_or_else(|| panic!("missing report entry for {id}: {:?}", batch_report.files))
    };
    assert_eq!(
        status_for("sess-healthy"),
        "applied",
        "healthy session must migrate in the same batch"
    );
    assert_eq!(
        status_for("sess-locked"),
        "conflict",
        "active writer-locked session must immediately yield with conflict status"
    );
    assert_eq!(
        status_for("sess-corrupt"),
        "failed",
        "corrupt rollout must be skipped safely without aborting the batch"
    );

    // Verify locked and corrupt files are byte-for-byte untouched by migration and have no `.segments/<id>`.
    assert!(std::fs::read(&locked_path).unwrap() == locked_before);
    assert!(std::fs::read(&corrupt_path).unwrap() == corrupt_before);
    assert!(!sessions_dir.join(".segments").join("sess-locked").exists());
    assert!(!sessions_dir.join(".segments").join("sess-corrupt").exists());
    assert!(sessions_dir.join(".segments").join("sess-healthy").exists());

    active_lease.rollout.shutdown().await.unwrap();

    // 3. Delete `sess-healthy` through `SessionStore::delete` and verify its `.segments/sess-healthy` directory is removed.
    store.delete("sess-healthy").await.unwrap();
    assert!(
        !sessions_dir.join(".segments").join("sess-healthy").exists(),
        "SessionStore::delete must remove sessions/.segments/<threadId>"
    );
}
