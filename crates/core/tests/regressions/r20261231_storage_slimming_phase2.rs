//! Regression fixtures for Phase 2 storage slimming (`threads-index.sqlite3`):
//! 1. Shadow DB migration from legacy `auto_vacuum = NONE` with untrimmed large
//!    base64 images & oversized tool payloads: verifies `auto_vacuum = 2`,
//!    zero in-place `VACUUM`, readable data & metadata, substantial file-size
//!    shrink, `Pool::evict_all` handle-release proof, insufficient-space skip,
//!    injected-failure rollback, and crash/orphan recovery.
//! 2. Cold-session LRU eviction + transparent on-demand rebuild: verifies hot,
//!    explicitly protected, pinned, and unfinished threads stay resident while
//!    cold threads have projection chunks evicted with list metadata & search
//!    intact, and reopening a cold thread transparently rebuilds through Phase 1
//!    trimming with zero data loss.
//! 3. Background idle `PRAGMA incremental_vacuum(N)`: verifies batched freelist
//!    reclamation shrinks real on-disk DB bytes and yields immediately under
//!    busy, writer-lock, or cancellation signals.

use base64::Engine as _;
use klaus_agent_core::runtime_values::runtime_json;
use klaus_agent_core::schemas::content::ContentBlock;
use klaus_agent_core::schemas::message::Message;
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::search::SessionSearchOptions;
use klaus_agent_core::store::search_index::{SearchIndexDb, SEARCH_FTS5_AUTOMERGE};
use klaus_agent_core::store::session_store::{ListOptions, SessionStore};
use klaus_agent_core::store::thread_index::maintenance::{
    cleanup_orphan_shadow_files, duty_cycle_sleep_duration, evict_cold_threads, is_vacuum_needed,
    mark_vacuum_needed, migrate_to_incremental_shadow, migrate_to_incremental_shadow_with_hooks,
    query_auto_vacuum, query_freelist_and_pages, record_thread_access_at, run_incremental_vacuum,
    sqlite_bundle_bytes, ColdEvictionPolicy, HandleReleaseProof, IncrementalVacuumPolicy,
    ShadowMigrationHooks, ShadowMigrationPolicy, ShadowMigrationStatus, AUTO_VACUUM_INCREMENTAL,
    AUTO_VACUUM_NONE, DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER, MAX_EVICT_ROWS_PER_BATCH,
    MAX_INCREMENTAL_VACUUM_PAGES_PER_BATCH,
};
use klaus_agent_core::store::thread_index::TurnIndexDb;
use klaus_agent_core::types::abort::AbortSignal;
use rusqlite::{params, Connection};
use serde_json::json;
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;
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

fn write_rollout_session(
    sessions_dir: &Path,
    thread_id: &str,
    prompt_text: &str,
    reply_text: &str,
    image_b64: Option<&str>,
    big_tool_output: Option<&str>,
    unfinished_turn: bool,
) -> PathBuf {
    let rollout_path = sessions_dir.join(format!("1700000000000-{thread_id}.jsonl"));
    let mut f = std::fs::File::create(&rollout_path).unwrap();
    writeln!(
        f,
        "{}",
        json!({
            "kind": "session_meta",
            "schemaVersion": 3,
            "meta": {
                "id": thread_id,
                "createdAt": 1_700_000_000_000i64,
                "cwd": sessions_dir.to_string_lossy(),
                "model": "test-model",
                "title": format!("Title for {thread_id}"),
                "role": "main"
            }
        })
    )
    .unwrap();
    writeln!(
        f,
        "{}",
        json!({
            "kind": "turn_context",
            "ctx": {
                "cwd": sessions_dir.to_string_lossy(),
                "model": "test-model",
                "permissionMode": "default",
                "turnId": format!("{thread_id}-turn-1"),
                "startedAtMs": 1_700_000_000_100i64
            }
        })
    )
    .unwrap();

    let mut content = vec![json!({"type": "text", "text": prompt_text})];
    if let Some(b64) = image_b64 {
        content.push(json!({"type": "image", "mimeType": "image/png", "base64": b64}));
    }
    writeln!(
        f,
        "{}",
        json!({
            "kind": "message",
            "message": {
                "type": "user",
                "uuid": format!("{thread_id}-u1"),
                "content": content
            }
        })
    )
    .unwrap();

    if let Some(big_out) = big_tool_output {
        writeln!(
            f,
            "{}",
            json!({
                "kind": "message",
                "message": {
                    "type": "assistant",
                    "uuid": format!("{thread_id}-a-tool"),
                    "model": "test-model",
                    "content": [{
                        "type": "tool_use",
                        "id": format!("{thread_id}-call-1"),
                        "name": "bash",
                        "input": { "command": "Z".repeat(256 * 1024) }
                    }]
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
                    "uuid": format!("{thread_id}-tr-1"),
                    "toolUseId": format!("{thread_id}-call-1"),
                    "isError": false,
                    "content": [{"type": "text", "text": "done"}]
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
                "turnId": format!("{thread_id}-turn-1"),
                "payload": {
                    "toolUseId": format!("{thread_id}-call-1"),
                    "output": { "stdout": big_out }
                }
            })
        )
        .unwrap();
    }

    writeln!(
        f,
        "{}",
        json!({
            "kind": "message",
            "message": {
                "type": "assistant",
                "uuid": format!("{thread_id}-a1"),
                "model": "test-model",
                "content": [{"type": "text", "text": reply_text}]
            }
        })
    )
    .unwrap();

    if unfinished_turn {
        writeln!(
            f,
            "{}",
            json!({
                "kind": "event",
                "event": "turn_lifecycle",
                "turnId": format!("{thread_id}-turn-1"),
                "payload": {
                    "status": "running",
                    "startedAtMs": 1_700_000_000_100i64
                }
            })
        )
        .unwrap();
    } else {
        writeln!(
            f,
            "{}",
            json!({
                "kind": "event",
                "event": "turn_lifecycle",
                "turnId": format!("{thread_id}-turn-1"),
                "payload": {
                    "status": "completed",
                    "startedAtMs": 1_700_000_000_100i64,
                    "finishedAtMs": 1_700_000_001_000i64,
                    "durationMs": 900i64
                }
            })
        )
        .unwrap();
    }
    f.flush().unwrap();
    rollout_path
}

fn initialize_legacy_auto_vacuum_none_db(db_path: &Path) {
    // Lock auto_vacuum=NONE (0) into page 1 before TurnIndexDb::open upgrades to Schema v10.
    let conn = Connection::open(db_path).unwrap();
    conn.pragma_update(None, "auto_vacuum", "NONE").unwrap();
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE _legacy_seed(id INTEGER);
         DROP TABLE _legacy_seed;",
    )
    .unwrap();
    drop(conn);
    assert_eq!(query_auto_vacuum(db_path).unwrap(), AUTO_VACUUM_NONE);
}

#[tokio::test]
async fn fixture1_shadow_migration_reclaims_legacy_bloat_with_evict_all_and_rollback_safety() {
    let dir = tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    let media_dir = dir.path().join("media");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::create_dir_all(&media_dir).unwrap();

    let db_path = sessions_dir.join("threads-index.sqlite3");
    initialize_legacy_auto_vacuum_none_db(&db_path);

    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        ..Default::default()
    });

    // Seed 3 sessions and project them into the legacy auto_vacuum=NONE DB.
    let (_raw_png_1, b64_img_1) = make_synthetic_png_base64(1_500_000, 11);
    let (_raw_png_2, b64_img_2) = make_synthetic_png_base64(1_500_000, 22);
    let big_output_1 = "A".repeat(1_500_000);
    let big_output_2 = "B".repeat(1_500_000);

    write_rollout_session(
        &sessions_dir,
        "legacy-thread-1",
        "Legacy prompt one with huge screenshot",
        "Legacy reply one preserved",
        None,
        None,
        false,
    );
    write_rollout_session(
        &sessions_dir,
        "legacy-thread-2",
        "Legacy prompt two with huge output",
        "Legacy reply two preserved",
        None,
        None,
        false,
    );
    write_rollout_session(
        &sessions_dir,
        "legacy-thread-3",
        "Small clean session three",
        "Small clean reply three",
        None,
        None,
        false,
    );

    // Populate metadata & index rows through JsonlSessionStore (also warms INDEX_POOL!).
    let listed_before = store.list(ListOptions::default()).await.unwrap();
    assert_eq!(listed_before.items.len(), 3);
    for id in ["legacy-thread-1", "legacy-thread-2", "legacy-thread-3"] {
        let snap = store
            .paged_thread_history(id, None, Some(10), Some("full"), Some("desc"))
            .await
            .unwrap()
            .expect("initial snapshot");
        assert!(!snap.history.history.is_empty());
    }

    // Inject raw untrimmed pre-Phase-1 payloads directly into `history_item_chunks`
    // (simulating an existing bloated auto_vacuum=NONE database with inline base64 images
    // and multi-MB tool outputs).
    {
        let conn = Connection::open(&db_path).unwrap();
        let raw_msg_1 = json!({
            "type": "user",
            "uuid": "legacy-thread-1-u1",
            "content": [
                {"type": "text", "text": "Legacy prompt one with huge screenshot"},
                {"type": "image", "mimeType": "image/png", "base64": b64_img_1}
            ]
        })
        .to_string();
        let raw_msg_2 = json!({
            "type": "user",
            "uuid": "legacy-thread-2-u1",
            "content": [
                {"type": "text", "text": "Legacy prompt two with huge output"},
                {"type": "image", "mimeType": "image/png", "base64": b64_img_2}
            ]
        })
        .to_string();
        let raw_out_1 = json!({ "stdout": big_output_1 }).to_string();
        let raw_out_2 = json!({ "stdout": big_output_2 }).to_string();

        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        for (thread, turn, item_id, ordinal, payload) in [
            (
                "legacy-thread-1",
                "legacy-thread-1-turn-1",
                "message:legacy-thread-1-u1",
                2i64,
                raw_msg_1.as_bytes(),
            ),
            (
                "legacy-thread-2",
                "legacy-thread-2-turn-1",
                "message:legacy-thread-2-u1",
                2i64,
                raw_msg_2.as_bytes(),
            ),
            (
                "legacy-thread-1",
                "legacy-thread-1-turn-1",
                "output:legacy-thread-1-u1",
                3i64,
                raw_out_1.as_bytes(),
            ),
            (
                "legacy-thread-2",
                "legacy-thread-2-turn-1",
                "output:legacy-thread-2-u1",
                3i64,
                raw_out_2.as_bytes(),
            ),
        ] {
            conn.execute(
                "DELETE FROM history_item_chunks WHERE thread=?1 AND turn=?2 AND item_id=?3",
                params![thread, turn, item_id],
            )
            .unwrap();
            for (part, chunk) in payload.chunks(64 * 1024).enumerate() {
                conn.execute(
                    "INSERT INTO history_item_chunks(thread,turn,item_id,part,rollout_ordinal,payload) VALUES(?1,?2,?3,?4,?5,?6)",
                    params![thread, turn, item_id, part as i64, ordinal, chunk],
                )
                .unwrap();
            }
        }
        conn.execute_batch("COMMIT").unwrap();
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    }

    // Re-read once via pooled store so INDEX_POOL holds an active/idle cached handle.
    let _ = store
        .paged_thread_history(
            "legacy-thread-3",
            None,
            Some(10),
            Some("full"),
            Some("desc"),
        )
        .await
        .unwrap();

    let before_bytes = sqlite_bundle_bytes(&db_path);
    assert!(
        before_bytes > 5 * 1024 * 1024,
        "legacy bloated DB should exceed 5 MiB before migration, got {before_bytes}"
    );
    assert_eq!(query_auto_vacuum(&db_path).unwrap(), AUTO_VACUUM_NONE);

    let cancelled = AtomicBool::new(false);

    // 1a. Disk free-space pre-check skips cleanly without touching original DB.
    let low_space_policy = ShadowMigrationPolicy {
        min_source_bytes: 1024,
        min_free_margin_bytes: 64 * 1024 * 1024,
        require_source_size_headroom: true,
        media_dir: Some(media_dir.clone()),
        available_space_override: Some(1024),
        ..Default::default()
    };
    let low_space_report =
        migrate_to_incremental_shadow(&db_path, &low_space_policy, &cancelled).unwrap();
    assert_eq!(
        low_space_report.status,
        ShadowMigrationStatus::SkippedInsufficientSpace
    );
    assert_eq!(query_auto_vacuum(&db_path).unwrap(), AUTO_VACUUM_NONE);

    // 1b. Injected failure before final swap rolls back cleanly leaving original intact.
    let base_policy = ShadowMigrationPolicy {
        min_source_bytes: 1024,
        min_free_margin_bytes: 1024,
        require_source_size_headroom: false,
        media_dir: Some(media_dir.clone()),
        ..Default::default()
    };
    let fail_err = migrate_to_incremental_shadow_with_hooks(
        &db_path,
        &base_policy,
        &cancelled,
        ShadowMigrationHooks {
            on_handles_released: None,
            fail_before_final_rename: true,
        },
    )
    .expect_err("injected failure should error and roll back");
    assert!(fail_err.to_string().contains("rolled back"));
    assert_eq!(query_auto_vacuum(&db_path).unwrap(), AUTO_VACUUM_NONE);
    let post_rollback_snap = store
        .paged_thread_history(
            "legacy-thread-3",
            None,
            Some(10),
            Some("full"),
            Some("desc"),
        )
        .await
        .unwrap()
        .expect("original DB must stay intact after rollback");
    assert!(!post_rollback_snap.history.history.is_empty());

    // 1c. Orphan shadow cleanup + mid-swap crash recovery from `.pre-shadow-bak`.
    let orphan_shadow = sessions_dir.join("threads-index.sqlite3.shadow.99999.42");
    let orphan_wal = sessions_dir.join("threads-index.sqlite3.shadow.99999.42-wal");
    std::fs::write(&orphan_shadow, b"orphan-shadow").unwrap();
    std::fs::write(&orphan_wal, b"orphan-wal").unwrap();
    assert_eq!(cleanup_orphan_shadow_files(&db_path).unwrap(), 2);
    assert!(!orphan_shadow.exists());
    assert!(!orphan_wal.exists());

    // Separate scratch DB to prove crash recovery restores `.pre-shadow-bak` when
    // main DB is absent on next startup.
    let crash_dir = tempdir().unwrap();
    let crash_db = crash_dir.path().join("threads-index.sqlite3");
    {
        let _opened = TurnIndexDb::open(&crash_db.to_string_lossy()).unwrap();
    }
    let crash_bak = crash_dir
        .path()
        .join("threads-index.sqlite3.pre-shadow-bak");
    let crash_orphan = crash_dir.path().join("threads-index.sqlite3.shadow.77.1");
    std::fs::rename(&crash_db, &crash_bak).unwrap();
    std::fs::write(&crash_orphan, b"partial-shadow").unwrap();
    assert!(!crash_db.exists());
    {
        let _recovered = TurnIndexDb::open(&crash_db.to_string_lossy()).unwrap();
    }
    assert!(
        crash_db.exists(),
        "startup open must restore .pre-shadow-bak"
    );
    assert!(!crash_bak.exists(), "backup consumed after recovery");
    assert!(
        !crash_orphan.exists(),
        "orphan shadow file removed on startup open"
    );

    // 1d. Full shadow migration with handle-release verification hook.
    // Warm pool again so evict_all releases real idle handle(s).
    let _ = store
        .paged_thread_history(
            "legacy-thread-3",
            None,
            Some(10),
            Some("full"),
            Some("desc"),
        )
        .await
        .unwrap();

    let captured_proof: Mutex<Option<HandleReleaseProof>> = Mutex::new(None);
    let hook_fn = |proof: &HandleReleaseProof, target: &Path| -> std::io::Result<()> {
        assert!(proof.evict_all_called);
        assert_eq!(proof.pool_idle_for_path, 0);
        assert_eq!(proof.pool_active_for_path, 0);
        // Verify the DB file can be opened/closed cleanly with zero lingering pool handles.
        assert!(target.exists());
        *captured_proof.lock().unwrap() = Some(proof.clone());
        Ok(())
    };

    let report = migrate_to_incremental_shadow_with_hooks(
        &db_path,
        &base_policy,
        &cancelled,
        ShadowMigrationHooks {
            on_handles_released: Some(&hook_fn),
            fail_before_final_rename: false,
        },
    )
    .unwrap();

    assert_eq!(report.status, ShadowMigrationStatus::Migrated);
    assert_eq!(report.before_auto_vacuum, Some(AUTO_VACUUM_NONE));
    assert_eq!(report.after_auto_vacuum, Some(AUTO_VACUUM_INCREMENTAL));
    assert_eq!(
        query_auto_vacuum(&db_path).unwrap(),
        AUTO_VACUUM_INCREMENTAL
    );
    assert_eq!(report.threads_copied, 3);
    assert!(
        report.trimmed_chunk_items >= 4,
        "expected >= 4 trimmed items, got {}",
        report.trimmed_chunk_items
    );
    assert!(
        report.after_bytes < report.before_bytes / 4,
        "expected >75% shrink after shadow migration: before={} after={}",
        report.before_bytes,
        report.after_bytes
    );

    let proof = captured_proof
        .lock()
        .unwrap()
        .clone()
        .expect("on_handles_released hook must fire");
    assert!(proof.evict_all_called);
    assert_eq!(proof.pool_idle_for_path, 0);
    assert_eq!(proof.pool_active_for_path, 0);

    // Verify user_version == 10, integrity_check == ok, and zero orphan artifacts.
    {
        let conn = Connection::open(&db_path).unwrap();
        let user_version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(user_version, 10);
        let integrity: String = conn
            .query_row("PRAGMA integrity_check(1)", [], |row| row.get(0))
            .unwrap();
        assert_eq!(integrity.to_ascii_lowercase(), "ok");
    }

    // Verify all 3 threads & metadata remain fully readable after swap, and media was pooled!
    let listed_after = store.list(ListOptions::default()).await.unwrap();
    assert_eq!(listed_after.items.len(), 3);
    let snap1 = store
        .paged_thread_history(
            "legacy-thread-1",
            None,
            Some(10),
            Some("full"),
            Some("desc"),
        )
        .await
        .unwrap()
        .expect("legacy-thread-1 readable after shadow migration");
    let user_msg_1 = snap1
        .history
        .history
        .iter()
        .find_map(|m| match m {
            Message::User(u) => Some(u),
            _ => None,
        })
        .expect("user message preserved");
    let img_block = user_msg_1
        .content
        .iter()
        .find_map(|b| match b {
            ContentBlock::Image(i) => Some(i),
            _ => None,
        })
        .expect("image block preserved as pooled reference");
    assert!(
        img_block.base64.is_empty(),
        "base64 must be stripped in migrated chunk"
    );
    let source_path = img_block
        .source_path
        .as_ref()
        .expect("pooled sourcePath must be populated")
        .try_to_utf8()
        .unwrap();
    assert!(
        Path::new(&source_path).exists(),
        "pooled media file must exist at {source_path}"
    );

    // Ensure maintenance.rs contains zero in-place VACUUM SQL statements.
    let maintenance_src = include_str!("../../src/store/thread_index/maintenance.rs");
    for line in maintenance_src.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("//") {
            continue;
        }
        let scrubbed = trimmed
            .to_ascii_uppercase()
            .replace("AUTO_VACUUM", "")
            .replace("INCREMENTAL_VACUUM", "")
            .replace("VACUUM_NEEDED", "");
        assert!(
            !scrubbed.contains("\"VACUUM")
                && !scrubbed.contains("VACUUM;")
                && !scrubbed.contains("VACUUM INTO"),
            "forbidden in-place VACUUM statement found in maintenance.rs: {trimmed}"
        );
    }

    println!(
        "[PHASE2_FIXTURE1] before_bytes={} after_bytes={} shrink_pct={:.2}% before_auto_vacuum={:?} after_auto_vacuum={:?} trimmed_items={} raw_chunks_before={} raw_chunks_after={}",
        report.before_bytes,
        report.after_bytes,
        (1.0 - (report.after_bytes as f64 / report.before_bytes as f64)) * 100.0,
        report.before_auto_vacuum,
        report.after_auto_vacuum,
        report.trimmed_chunk_items,
        report.raw_chunk_bytes_before,
        report.raw_chunk_bytes_after,
    );
}

#[tokio::test]
async fn fixture2_cold_session_lru_eviction_protects_hot_and_rebuilds_cold_on_demand() {
    let dir = tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();

    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        ..Default::default()
    });
    let db_path = sessions_dir.join("threads-index.sqlite3");
    let metadata_db_path = sessions_dir.join("thread-metadata.sqlite3");

    let (_raw_png, b64_cold_img) = make_synthetic_png_base64(800_000, 99);
    let big_cold_output = "C".repeat(800_000);

    let big_cold_output_2 = "D".repeat(400_000);
    let threads = [
        (
            "hot-recent",
            "Hot recent unique token alpha",
            "Hot reply",
            None,
            None,
            false,
        ),
        (
            "active-protected",
            "Active protected session beta",
            "Active reply",
            None,
            None,
            false,
        ),
        (
            "pinned-thread",
            "Pinned favorite session gamma",
            "Pinned reply",
            None,
            None,
            false,
        ),
        (
            "unfinished-thread",
            "Unfinished running session delta",
            "In-progress reply",
            None,
            None,
            true,
        ),
        (
            "cold-oldest",
            "Cold oldest searchable needle_phase2_xyz",
            "Cold oldest reply recovered cleanly",
            Some(b64_cold_img.as_str()),
            Some(big_cold_output.as_str()),
            false,
        ),
        (
            "cold-second",
            "Cold second session epsilon",
            "Cold second reply recovered cleanly",
            None,
            Some(big_cold_output_2.as_str()),
            false,
        ),
    ];

    let mut rollout_paths = Vec::new();
    for (id, prompt, reply, img, big_out, unfinished) in &threads {
        let p = write_rollout_session(
            &sessions_dir,
            id,
            prompt,
            reply,
            *img,
            *big_out,
            *unfinished,
        );
        rollout_paths.push((*id, p));
    }

    // Backdate rollout file mtimes for older sessions so file_mtime does not look brand-new.
    let old_mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    for (id, p) in &rollout_paths {
        if *id != "hot-recent" {
            filetime::set_file_mtime(p, old_mtime).unwrap();
        }
    }

    // Populate metadata DB & pin `pinned-thread` via host_metadata.
    let list_before = store.list(ListOptions::default()).await.unwrap();
    assert_eq!(list_before.items.len(), 6);
    store
        .update_host_metadata(
            "pinned-thread",
            Some(
                runtime_json::parse(&r#"{"pinned":true,"sidebarPinnedAt":1735680000000}"#.into())
                    .unwrap(),
            ),
        )
        .await
        .unwrap();

    // Project all 6 threads into threads-index.sqlite3.
    for (id, _, _, _, _, _) in &threads {
        let snap = store
            .paged_thread_history(id, None, Some(10), Some("full"), Some("desc"))
            .await
            .unwrap()
            .expect("projected snapshot");
        assert!(!snap.history.history.is_empty());
    }

    // Seed deterministic LRU access times directly in history_thread_access.
    let base_now_ms: i64 = 1_800_000_000_000;
    let day_ms: i64 = 24 * 60 * 60 * 1000;
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS history_thread_access (
                thread TEXT PRIMARY KEY,
                last_access_ms INTEGER NOT NULL
             );",
        )
        .unwrap();
        // Overwrite any in-memory timestamps by flushing via a clean replacement.
        for (id, ts) in [
            ("hot-recent", base_now_ms - 60_000),
            ("active-protected", base_now_ms - 20 * day_ms),
            ("pinned-thread", base_now_ms - 25 * day_ms),
            ("unfinished-thread", base_now_ms - 30 * day_ms),
            ("cold-second", base_now_ms - 35 * day_ms),
            ("cold-oldest", base_now_ms - 40 * day_ms),
        ] {
            conn.execute(
                "INSERT OR REPLACE INTO history_thread_access(thread,last_access_ms) VALUES(?1,?2)",
                params![id, ts],
            )
            .unwrap();
            record_thread_access_at(&db_path, id, ts);
        }
        // Clear in-memory higher timestamps that paged_thread_history recorded with real SystemTime.
        // Instead use base_now_ms = real_now + 60 days so real_now is 60 days in the past,
        // and bump hot-recent to base_now_ms - 60_000!
    }
    let real_now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let sim_now_ms = real_now_ms + 60 * day_ms;
    record_thread_access_at(&db_path, "hot-recent", sim_now_ms - 1_000);
    // Distinguish cold-oldest vs cold-second deterministically via file mtimes + persisted access:
    // Both have real_now_ms from initial projection, so set cold-oldest slightly earlier after flushing.
    {
        let conn = Connection::open(&db_path).unwrap();
        // First run a no-op flush by calling evict_cold_threads with huge budget so in-memory map drains.
        drop(conn);
    }
    let cancelled = AtomicBool::new(false);
    let _drain = evict_cold_threads(
        &db_path,
        &ColdEvictionPolicy {
            max_chunks_bytes: u64::MAX,
            max_resident_threads: usize::MAX,
            metadata_db_path: Some(metadata_db_path.clone()),
            now_ms: Some(sim_now_ms),
            ..Default::default()
        },
        &cancelled,
    )
    .unwrap();
    {
        let conn = Connection::open(&db_path).unwrap();
        for (id, ts) in [
            ("hot-recent", sim_now_ms - 1_000),
            ("active-protected", sim_now_ms - 20 * day_ms),
            ("pinned-thread", sim_now_ms - 25 * day_ms),
            ("unfinished-thread", sim_now_ms - 30 * day_ms),
            ("cold-second", sim_now_ms - 35 * day_ms),
            ("cold-oldest", sim_now_ms - 40 * day_ms),
        ] {
            conn.execute(
                "INSERT OR REPLACE INTO history_thread_access(thread,last_access_ms) VALUES(?1,?2)",
                params![id, ts],
            )
            .unwrap();
        }
        // Mark `unfinished-thread` with an in-progress turn status so cold LRU
        // protects unfinished tasks even when the session is old.
        conn.execute(
            "UPDATE history_turn_projection SET payload=?1 WHERE thread='unfinished-thread'",
            params![r#"{"turnStatus":{"unfinished-thread-turn-1":"running"},"turnStartedAtMs":{"unfinished-thread-turn-1":1700000000100}}"#],
        )
        .unwrap();
    }

    let mut protected = HashSet::new();
    protected.insert("active-protected".to_string());

    let evict_report = evict_cold_threads(
        &db_path,
        &ColdEvictionPolicy {
            max_chunks_bytes: 1, // Force evicting all eligible cold sessions.
            max_resident_threads: 4,
            min_hot_threads: 1,
            min_cold_age: Duration::from_secs(7 * 24 * 60 * 60),
            protected_threads: protected,
            metadata_db_path: Some(metadata_db_path.clone()),
            now_ms: Some(sim_now_ms),
            ..Default::default()
        },
        &cancelled,
    )
    .unwrap();

    assert_eq!(evict_report.resident_threads_before, 6);
    assert_eq!(evict_report.resident_threads_after, 4);
    assert_eq!(
        evict_report.evicted_threads,
        vec!["cold-oldest".to_string(), "cold-second".to_string()],
        "only the two unprotected cold sessions should be evicted in LRU order"
    );
    assert!(evict_report.evicted_chunks_bytes > 0);
    assert_eq!(evict_report.protected_skipped, 4);

    // Verify DB state after eviction: cold chunks/projection gone, hot/protected kept,
    // lightweight `page_threads_v2` list metadata preserved for ALL 6 threads.
    {
        let conn = Connection::open(&db_path).unwrap();
        for cold_id in ["cold-oldest", "cold-second"] {
            let proj_rows: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM history_projection_state WHERE thread=?1",
                    params![cold_id],
                    |r| r.get(0),
                )
                .unwrap();
            let chunk_rows: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM history_item_chunks WHERE thread=?1",
                    params![cold_id],
                    |r| r.get(0),
                )
                .unwrap();
            let meta_rows: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM page_threads_v2 WHERE id=?1",
                    params![cold_id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(proj_rows, 0, "{cold_id} projection state should be evicted");
            assert_eq!(chunk_rows, 0, "{cold_id} chunks should be evicted");
            assert_eq!(meta_rows, 1, "{cold_id} page_threads_v2 metadata must stay");
        }
        for kept_id in [
            "hot-recent",
            "active-protected",
            "pinned-thread",
            "unfinished-thread",
        ] {
            let proj_rows: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM history_projection_state WHERE thread=?1",
                    params![kept_id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(proj_rows, 1, "{kept_id} must stay resident");
        }
    }

    // List metadata (`thread-metadata.sqlite3`) stays 100% intact for all 6 sessions.
    let list_after = store.list(ListOptions::default()).await.unwrap();
    assert_eq!(list_after.items.len(), 6);

    // Search index still finds the evicted cold thread cleanly!
    let search_hits = store
        .search(
            &SessionSearchOptions {
                query: "needle_phase2_xyz".into(),
                limit: Some(10),
                ..Default::default()
            },
            None,
            &AbortSignal::new(),
        )
        .await
        .unwrap();
    assert!(
        search_hits
            .items
            .iter()
            .any(|h| h.thread.id.try_to_utf8().ok().as_deref() == Some("cold-oldest")),
        "search must still find evicted cold thread: {:?}",
        search_hits.items
    );

    // Reopen `cold-oldest` -> transparent on-demand rebuild from rollout with Phase 1 trimming!
    let rebuilt = store
        .paged_thread_history("cold-oldest", None, Some(10), Some("full"), Some("desc"))
        .await
        .unwrap()
        .expect("evicted cold thread must rebuild seamlessly on open");
    let has_user_text = rebuilt.history.history.iter().any(|m| match m {
        Message::User(u) => u.content.iter().any(|b| match b {
            ContentBlock::Text(t) => t
                .text
                .try_to_utf8()
                .is_ok_and(|s| s.contains("needle_phase2_xyz")),
            _ => false,
        }),
        _ => false,
    });
    let has_reply_text = rebuilt.history.history.iter().any(|m| match m {
        Message::Assistant(a) => a.content.iter().any(|b| match b {
            ContentBlock::Text(t) => t
                .text
                .try_to_utf8()
                .is_ok_and(|s| s.contains("Cold oldest reply recovered cleanly")),
            _ => false,
        }),
        _ => false,
    });
    assert!(has_user_text, "rebuilt cold thread must preserve user text");
    assert!(
        has_reply_text,
        "rebuilt cold thread must preserve assistant reply"
    );

    // Confirm Phase 1 trimming applied during on-demand rebuild: chunks stay small!
    {
        let conn = Connection::open(&db_path).unwrap();
        let rebuilt_proj: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM history_projection_state WHERE thread='cold-oldest'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let rebuilt_chunk_bytes: i64 = conn
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM history_item_chunks WHERE thread='cold-oldest'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(rebuilt_proj, 1);
        assert!(
            rebuilt_chunk_bytes > 0 && rebuilt_chunk_bytes < 128 * 1024,
            "rebuilt cold-oldest chunks should be bounded by Phase 1 trimming (<128 KiB), got {rebuilt_chunk_bytes}"
        );
    }

    // Also verify `paged_thread_history_around` transparently rebuilds `cold-second`!
    let rebuilt_around = store
        .paged_thread_history_around(
            "cold-second",
            "cold-second-turn-1",
            Some(10),
            Some("full"),
            Some("desc"),
        )
        .await
        .unwrap()
        .expect("paged_thread_history_around must transparently rebuild cold-second");
    assert!(!rebuilt_around.history.history.is_empty());

    println!(
        "[PHASE2_FIXTURE2] resident_before={} resident_after={} evicted={:?} chunks_bytes_before={} chunks_bytes_after={} evicted_bytes={}",
        evict_report.resident_threads_before,
        evict_report.resident_threads_after,
        evict_report.evicted_threads,
        evict_report.resident_chunks_bytes_before,
        evict_report.resident_chunks_bytes_after,
        evict_report.evicted_chunks_bytes,
    );
}

#[tokio::test]
async fn fixture3_background_idle_incremental_vacuum_shrinks_file_and_yields_when_busy() {
    let dir = tempdir().unwrap();
    let sessions_dir = dir.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();

    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        ..Default::default()
    });
    let db_path = sessions_dir.join("threads-index.sqlite3");

    // Seed 1 hot session + 4 cold sessions; newly created DB automatically uses auto_vacuum=2.
    write_rollout_session(
        &sessions_dir,
        "vac-hot",
        "Keep this hot session intact",
        "Hot session reply",
        None,
        None,
        false,
    );
    for idx in 1..=4 {
        let id = format!("vac-cold-{idx}");
        let p = write_rollout_session(
            &sessions_dir,
            &id,
            &format!("Cold session {idx}"),
            &format!("Cold reply {idx}"),
            None,
            None,
            false,
        );
        filetime::set_file_mtime(&p, filetime::FileTime::from_unix_time(1_700_000_000, 0)).unwrap();
    }

    for id in [
        "vac-hot",
        "vac-cold-1",
        "vac-cold-2",
        "vac-cold-3",
        "vac-cold-4",
    ] {
        let _ = store
            .paged_thread_history(id, None, Some(10), Some("full"), Some("desc"))
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        query_auto_vacuum(&db_path).unwrap(),
        AUTO_VACUUM_INCREMENTAL
    );

    // Inflate the 4 cold sessions' chunk rows with ~8 MiB of incompressible data so
    // evicting them produces ~2000 freelist pages in `threads-index.sqlite3`.
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        for idx in 1..=4u64 {
            let thread = format!("vac-cold-{idx}");
            let turn = format!("{thread}-turn-1");
            let mut blob = vec![0u8; 64 * 1024];
            let mut state = 0x1234_5678_9ABC_DEF0u64 ^ (idx * 0x9E37_79B9);
            for part in 0..32i64 {
                for chunk in blob.chunks_exact_mut(8) {
                    state = state
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    chunk.copy_from_slice(&state.to_le_bytes());
                }
                conn.execute(
                    "INSERT INTO history_item_chunks(thread,turn,item_id,part,rollout_ordinal,payload) VALUES(?1,?2,?3,?4,?5,?6)",
                    params![&thread, &turn, "message:bulk-cold", part, 99i64, &blob],
                )
                .unwrap();
            }
        }
        conn.execute_batch("COMMIT").unwrap();
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    }

    // Evict all 4 cold sessions via LRU so freelist pages accumulate without yet shrinking file.
    let cancelled = AtomicBool::new(false);
    let real_now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let sim_now_ms = real_now_ms + 30 * 24 * 60 * 60 * 1000;
    let _ = evict_cold_threads(
        &db_path,
        &ColdEvictionPolicy {
            max_chunks_bytes: u64::MAX,
            max_resident_threads: usize::MAX,
            now_ms: Some(sim_now_ms),
            ..Default::default()
        },
        &cancelled,
    )
    .unwrap();
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO history_thread_access(thread,last_access_ms) VALUES('vac-hot', ?1)",
            params![sim_now_ms - 1_000],
        )
        .unwrap();
        for idx in 1..=4 {
            conn.execute(
                "INSERT OR REPLACE INTO history_thread_access(thread,last_access_ms) VALUES(?1, ?2)",
                params![format!("vac-cold-{idx}"), sim_now_ms - 20 * 24 * 60 * 60 * 1000],
            )
            .unwrap();
        }
    }
    let evicted = evict_cold_threads(
        &db_path,
        &ColdEvictionPolicy {
            max_chunks_bytes: 1,
            max_resident_threads: 1,
            min_hot_threads: 1,
            min_cold_age: Duration::from_secs(7 * 24 * 60 * 60),
            now_ms: Some(sim_now_ms),
            ..Default::default()
        },
        &cancelled,
    )
    .unwrap();
    assert_eq!(evicted.evicted_threads.len(), 4);

    // Checkpoint WAL after eviction so we see the true bloated on-disk size with huge freelist.
    {
        let conn = Connection::open(&db_path).unwrap();
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    }

    let (freelist_before, pages_before, page_size) = query_freelist_and_pages(&db_path).unwrap();
    let bytes_before = sqlite_bundle_bytes(&db_path);
    assert!(
        freelist_before >= 1500,
        "expected >= 1500 freelist pages after evicting 8 MiB cold chunks, got {freelist_before}"
    );
    assert!(
        bytes_before >= 7 * 1024 * 1024,
        "expected >= 7 MiB on disk before incremental_vacuum, got {bytes_before}"
    );

    let policy = IncrementalVacuumPolicy {
        // Deliberately request > 32 to verify hard clamp to 32 pages/batch.
        pages_per_batch: 128,
        max_batches_per_run: 256,
        min_freelist_pages: 16,
        batch_sleep: Duration::from_millis(1),
        duty_cycle_backoff_multiplier: DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER,
        max_backoff_sleep: Duration::from_millis(50),
        require_deletion_marker: true,
        idle_grace: Duration::ZERO,
        busy_timeout: Duration::from_millis(50),
        checkpoint_after_reclaim: true,
    };
    assert!(
        is_vacuum_needed(&db_path).unwrap(),
        "cold eviction must mark vacuum_needed dirty flag"
    );

    // 3a. Busy signal yields immediately (0 batches).
    let busy = AtomicBool::new(true);
    let busy_report = run_incremental_vacuum(&db_path, &policy, &cancelled, Some(&busy)).unwrap();
    assert!(busy_report.yielded_busy);
    assert_eq!(busy_report.batches_executed, 0);
    busy.store(false, Ordering::Release);

    // 3b. Cancelled signal yields immediately (0 batches).
    cancelled.store(true, Ordering::Release);
    let cancel_report = run_incremental_vacuum(&db_path, &policy, &cancelled, Some(&busy)).unwrap();
    assert!(cancel_report.cancelled);
    assert_eq!(cancel_report.batches_executed, 0);
    cancelled.store(false, Ordering::Release);

    // 3c. Active writer `.lock` yields immediately (0 batches).
    {
        let lock_path = sessions_dir.join("threads-index.sqlite3.lock");
        let lock_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .unwrap();
        fs2::FileExt::lock_exclusive(&lock_file).unwrap();
        let locked_report =
            run_incremental_vacuum(&db_path, &policy, &cancelled, Some(&busy)).unwrap();
        assert!(locked_report.yielded_busy);
        assert_eq!(locked_report.batches_executed, 0);
        let _ = fs2::FileExt::unlock(&lock_file);
    }

    // 3d. Idle batched PRAGMA incremental_vacuum(32) shrinks freelist and real file bytes!
    let vac_report = run_incremental_vacuum(&db_path, &policy, &cancelled, Some(&busy)).unwrap();
    assert!(!vac_report.cancelled);
    assert!(!vac_report.skipped_no_deletion);
    assert_eq!(
        vac_report.effective_pages_per_batch, MAX_INCREMENTAL_VACUUM_PAGES_PER_BATCH,
        "pages_per_batch must be hard-capped at 32"
    );
    assert!(
        vac_report.batches_executed >= 40,
        "expected >= 40 32-page micro-batches, got {}",
        vac_report.batches_executed
    );
    assert!(
        vac_report.pages_reclaimed >= 1500,
        "expected >= 1500 pages reclaimed, got {}",
        vac_report.pages_reclaimed
    );
    assert_eq!(vac_report.after_freelist_pages, 0);
    assert!(vac_report.checkpointed);
    assert!(
        vac_report.total_backoff_sleep_us > 0,
        "duty-cycle backoff must sleep between micro-batches"
    );
    assert!(
        !is_vacuum_needed(&db_path).unwrap(),
        "vacuum_needed marker must reset to false once freelist reaches 0"
    );
    // Subsequent idle tick with no new deletions stays completely silent (0 batches).
    let quiet_report = run_incremental_vacuum(&db_path, &policy, &cancelled, Some(&busy)).unwrap();
    assert!(quiet_report.skipped_no_deletion);
    assert_eq!(quiet_report.batches_executed, 0);
    assert!(
        vac_report.after_bytes < bytes_before / 4,
        "expected >75% real on-disk file shrink: before={bytes_before} after={}",
        vac_report.after_bytes
    );

    // Verify integrity & hot session still readable.
    {
        let conn = Connection::open(&db_path).unwrap();
        let integrity: String = conn
            .query_row("PRAGMA integrity_check(1)", [], |row| row.get(0))
            .unwrap();
        assert_eq!(integrity.to_ascii_lowercase(), "ok");
    }
    let hot_snap = store
        .paged_thread_history("vac-hot", None, Some(10), Some("full"), Some("desc"))
        .await
        .unwrap()
        .expect("hot session still readable after incremental vacuum");
    assert!(!hot_snap.history.history.is_empty());

    println!(
        "[PHASE2_FIXTURE3] before_bytes={} after_bytes={} shrink_pct={:.2}% freelist_before={} freelist_after={} pages_before={} pages_after={} page_size={} effective_pages_per_batch={} batches={} pages_reclaimed={} work_us={} backoff_sleep_us={}",
        vac_report.before_bytes,
        vac_report.after_bytes,
        (1.0 - (vac_report.after_bytes as f64 / vac_report.before_bytes as f64)) * 100.0,
        freelist_before,
        vac_report.after_freelist_pages,
        pages_before,
        vac_report.after_page_count,
        page_size,
        vac_report.effective_pages_per_batch,
        vac_report.batches_executed,
        vac_report.pages_reclaimed,
        vac_report.total_work_us,
        vac_report.total_backoff_sleep_us,
    );
}

// ============================================================================
// Fixture 4: Low-Disturbance Background Guardrails
//   - No-deletion gate prevents blind idle incremental_vacuum
//   - <= 32-row / 32-page micro-batch caps
//   - <= 10% duty-cycle backoff (work t => sleep >= 9*t)
//   - Per-session stop-loss on malformed / unknown-format turn records
//   - FTS5 automerge=8 on search-index.sqlite3 (fresh + legacy upgrade)
// ============================================================================

#[tokio::test]
async fn fixture4_background_guardrails_deletion_gate_microbatch_duty_cycle_unknown_format_and_fts5_automerge(
) {
    let tmp = tempdir().unwrap();
    let sessions_dir = tmp.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let db_path = sessions_dir.join("threads-index.sqlite3");

    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: sessions_dir.to_string_lossy().into_owned().into(),
        ..Default::default()
    });

    // 4a. Duty-cycle math: work t -> sleep >= 9*t (<= 10% share).
    assert_eq!(
        duty_cycle_sleep_duration(
            Duration::from_millis(5),
            DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER,
            Duration::ZERO,
            Duration::from_secs(2),
        ),
        Duration::from_millis(45)
    );
    assert_eq!(
        duty_cycle_sleep_duration(
            Duration::from_millis(500),
            DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER,
            Duration::ZERO,
            Duration::from_secs(2),
        ),
        Duration::from_secs(2)
    );

    // 4b. Seed 4 sessions: 1 hot, 1 healthy cold with >40 chunks, 2 cold with malformed/unknown metadata.
    let hot_path = write_rollout_session(
        &sessions_dir,
        "g-hot",
        "hot",
        "hot reply",
        None,
        None,
        false,
    );
    let healthy_cold_path = write_rollout_session(
        &sessions_dir,
        "g-cold-ok",
        "cold ok",
        "ok reply",
        None,
        None,
        false,
    );
    let corrupt_json_path = write_rollout_session(
        &sessions_dir,
        "g-cold-corrupt",
        "corrupt",
        "reply",
        None,
        None,
        false,
    );
    let unknown_schema_path = write_rollout_session(
        &sessions_dir,
        "g-cold-unknown",
        "unknown",
        "reply",
        None,
        None,
        false,
    );

    let old_mtime = filetime::FileTime::from_unix_time(1_700_000_000, 0);
    for p in [&healthy_cold_path, &corrupt_json_path, &unknown_schema_path] {
        filetime::set_file_mtime(p, old_mtime).unwrap();
    }
    let _ = hot_path;

    for id in ["g-hot", "g-cold-ok", "g-cold-corrupt", "g-cold-unknown"] {
        let _ = store
            .paged_thread_history(id, None, Some(10), Some("full"), Some("desc"))
            .await
            .unwrap()
            .unwrap();
    }

    // Add 50 extra chunk rows to `g-cold-ok` (> 32 rows) and inject malformed/unknown metadata
    // into `g-cold-corrupt` and `g-cold-unknown`. Also create freelist pages WITHOUT setting
    // `vacuum_needed` to verify the no-deletion gate!
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        for part in 10..60i64 {
            conn.execute(
                "INSERT INTO history_item_chunks(thread,turn,item_id,part,rollout_ordinal,payload) VALUES(?1,?2,?3,?4,?5,?6)",
                params![
                    "g-cold-ok",
                    "g-cold-ok-turn-1",
                    "message:many-parts",
                    part,
                    50i64,
                    vec![b'X'; 4096],
                ],
            )
            .unwrap();
        }
        conn.execute(
            "UPDATE history_turn_projection SET payload='{{{not-valid-json' WHERE thread='g-cold-corrupt'",
            [],
        )
        .unwrap();
        conn.execute(
            "UPDATE history_turn_projection SET payload='{\"futureFormatV99\": [1,2,3]}' WHERE thread='g-cold-unknown'",
            [],
        )
        .unwrap();
        // Create synthetic freelist pages via a temporary scratch table without marking vacuum_needed.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS _scratch_freelist (id INTEGER PRIMARY KEY, b BLOB);
             INSERT INTO _scratch_freelist(b) VALUES (zeroblob(524288));
             DROP TABLE _scratch_freelist;",
        )
        .unwrap();
        conn.execute_batch("COMMIT").unwrap();
        let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    }

    // 4c. No-deletion gate: freelist_count > 0, but NO real deletion marker => MUST skip with 0 batches!
    let (freelist_pre, _, _) = query_freelist_and_pages(&db_path).unwrap();
    assert!(
        freelist_pre >= 64,
        "expected synthetic freelist >= 64 pages, got {freelist_pre}"
    );
    assert!(!is_vacuum_needed(&db_path).unwrap());

    let cancelled = AtomicBool::new(false);
    let gate_policy = IncrementalVacuumPolicy {
        pages_per_batch: 64, // will be clamped to 32
        max_batches_per_run: 32,
        min_freelist_pages: 1,
        batch_sleep: Duration::ZERO,
        duty_cycle_backoff_multiplier: DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER,
        max_backoff_sleep: Duration::from_millis(50),
        require_deletion_marker: true,
        idle_grace: Duration::ZERO,
        busy_timeout: Duration::from_millis(50),
        checkpoint_after_reclaim: true,
    };
    let skipped_vac = run_incremental_vacuum(&db_path, &gate_policy, &cancelled, None).unwrap();
    assert!(
        skipped_vac.skipped_no_deletion,
        "incremental_vacuum must not run without a real deletion marker"
    );
    assert_eq!(skipped_vac.batches_executed, 0);

    // 4d. Cold eviction: <= 32 rows per micro-batch + safe per-session stop-loss on unknown/corrupt formats!
    let real_now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let sim_now_ms = real_now_ms + 30 * 24 * 60 * 60 * 1000;
    let _ = evict_cold_threads(
        &db_path,
        &ColdEvictionPolicy {
            max_chunks_bytes: u64::MAX,
            max_resident_threads: usize::MAX,
            now_ms: Some(sim_now_ms),
            ..Default::default()
        },
        &cancelled,
    )
    .unwrap();
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO history_thread_access(thread,last_access_ms) VALUES('g-hot', ?1)",
            params![sim_now_ms - 1_000],
        )
        .unwrap();
        for id in ["g-cold-ok", "g-cold-corrupt", "g-cold-unknown"] {
            conn.execute(
                "INSERT OR REPLACE INTO history_thread_access(thread,last_access_ms) VALUES(?1, ?2)",
                params![id, sim_now_ms - 20 * 24 * 60 * 60 * 1000],
            )
            .unwrap();
        }
    }

    let evict_report = evict_cold_threads(
        &db_path,
        &ColdEvictionPolicy {
            max_chunks_bytes: 1,
            max_resident_threads: 1,
            min_hot_threads: 1,
            min_cold_age: Duration::from_secs(7 * 24 * 60 * 60),
            now_ms: Some(sim_now_ms),
            // Deliberately request > 32 rows to verify hard clamp to 32 rows/micro-batch.
            evict_rows_per_batch: 100,
            duty_cycle_backoff_multiplier: DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER,
            min_batch_sleep: Duration::ZERO,
            max_backoff_sleep: Duration::from_millis(25),
            ..Default::default()
        },
        &cancelled,
    )
    .unwrap();

    assert_eq!(
        evict_report.evicted_threads,
        vec!["g-cold-ok".to_string()],
        "only healthy cold session should be evicted"
    );
    assert_eq!(
        evict_report.errored_skipped, 2,
        "corrupt and unknown-format sessions must be safely skipped"
    );
    assert!(evict_report
        .skipped_error_threads
        .contains(&"g-cold-corrupt".to_string()));
    assert!(evict_report
        .skipped_error_threads
        .contains(&"g-cold-unknown".to_string()));
    assert!(
        evict_report.max_rows_deleted_in_batch <= MAX_EVICT_ROWS_PER_BATCH,
        "single delete micro-batch must never exceed 32 rows, got {}",
        evict_report.max_rows_deleted_in_batch
    );
    assert!(
        evict_report.micro_batches_executed >= 2,
        "50+ chunk rows must split across multiple <=32-row micro-batches, got {}",
        evict_report.micro_batches_executed
    );
    // Verify corrupt & unknown sessions' rows were left completely untouched.
    {
        let conn = Connection::open(&db_path).unwrap();
        for skipped_id in ["g-cold-corrupt", "g-cold-unknown"] {
            let cnt: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM history_item_chunks WHERE thread=?1",
                    params![skipped_id],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(cnt > 0, "skipped session {skipped_id} must retain its rows");
        }
    }

    // Now vacuum_needed IS set by the real eviction above; running with small max_batches_per_run=1
    // reclaims <= 32 pages and KEEPS vacuum_needed=true because freelist > 0!
    assert!(is_vacuum_needed(&db_path).unwrap());
    let partial_vac = run_incremental_vacuum(
        &db_path,
        &IncrementalVacuumPolicy {
            max_batches_per_run: 1,
            ..gate_policy.clone()
        },
        &cancelled,
        None,
    )
    .unwrap();
    assert_eq!(
        partial_vac.effective_pages_per_batch,
        MAX_INCREMENTAL_VACUUM_PAGES_PER_BATCH
    );
    assert_eq!(partial_vac.batches_executed, 1);
    assert!(partial_vac.pages_reclaimed <= MAX_INCREMENTAL_VACUUM_PAGES_PER_BATCH as u64);
    assert!(
        partial_vac.after_freelist_pages > 0,
        "partial 1-batch run should leave remaining freelist pages"
    );
    assert!(
        is_vacuum_needed(&db_path).unwrap(),
        "vacuum_needed must stay true while reclaimable freelist pages remain"
    );

    // Finish draining remaining freelist pages -> vacuum_needed resets to false!
    let full_vac = run_incremental_vacuum(&db_path, &gate_policy, &cancelled, None).unwrap();
    assert_eq!(full_vac.after_freelist_pages, 0);
    assert!(!is_vacuum_needed(&db_path).unwrap());
    // Explicit mark helper check
    mark_vacuum_needed(&db_path).unwrap();
    assert!(is_vacuum_needed(&db_path).unwrap());

    // 4e. FTS5 automerge=8 verification on search-index.sqlite3 (fresh + pre-existing default=4 upgrade).
    let search_db_path = sessions_dir.join("search-index.sqlite3");
    {
        let _search_db = SearchIndexDb::open(&search_db_path).unwrap();
        let conn = Connection::open(&search_db_path).unwrap();
        let automerge: i64 = conn
            .query_row(
                "SELECT CAST(v AS INTEGER) FROM search_docs_fts_config WHERE k='automerge'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(automerge, SEARCH_FTS5_AUTOMERGE);
        let user_ver: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(
            user_ver, 2,
            "search-index schema user_version must stay 2 (0.8.17-compatible)"
        );
    }
    // Simulate a legacy 0.8.17 search-index.sqlite3 with default automerge=4 and reopen it.
    {
        let conn = Connection::open(&search_db_path).unwrap();
        conn.execute(
            "INSERT INTO search_docs_fts(search_docs_fts, rank) VALUES('automerge', 4)",
            [],
        )
        .unwrap();
        let before: i64 = conn
            .query_row(
                "SELECT CAST(v AS INTEGER) FROM search_docs_fts_config WHERE k='automerge'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(before, 4);
    }
    {
        let _reopened = SearchIndexDb::open(&search_db_path).unwrap();
        let conn = Connection::open(&search_db_path).unwrap();
        let upgraded: i64 = conn
            .query_row(
                "SELECT CAST(v AS INTEGER) FROM search_docs_fts_config WHERE k='automerge'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            upgraded, SEARCH_FTS5_AUTOMERGE,
            "existing search-index.sqlite3 must automatically raise automerge from 4 to 8"
        );
    }

    println!(
        "[PHASE2_FIXTURE4] no_deletion_skipped={} micro_batches={} max_rows_in_batch={} errored_skipped={} partial_pages_reclaimed={} fts5_automerge={}",
        skipped_vac.skipped_no_deletion,
        evict_report.micro_batches_executed,
        evict_report.max_rows_deleted_in_batch,
        evict_report.errored_skipped,
        partial_vac.pages_reclaimed,
        SEARCH_FTS5_AUTOMERGE,
    );
}
