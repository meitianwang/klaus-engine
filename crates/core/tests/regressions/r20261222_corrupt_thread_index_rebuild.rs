//! Regression coverage for automatic quarantine and lazy `.jsonl` rebuild of
//! corrupt `threads-index.sqlite3` without ever resetting `thread-metadata.sqlite3`.

use std::io;

use klaus_agent_core::schemas::message::Message;
use klaus_agent_core::schemas::rollout::{RolloutItem, SessionMeta, TurnContextSnapshot};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::rollout::parse_rollout_line;
use klaus_agent_core::store::session_store::{ListOptions, SessionStore};
use klaus_agent_core::store::thread_metadata::ThreadMetadataDb;
use serde_json::json;

fn open_store(dir: &std::path::Path) -> JsonlSessionStore {
    JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.to_string_lossy().into_owned()),
        archive_dir: None,
    })
}

fn meta(id: &str, created_at: i64, title: &str) -> SessionMeta {
    match parse_rollout_line(
        &json!({
            "kind": "session_meta",
            "schemaVersion": 2,
            "meta": {
                "id": id,
                "createdAt": created_at,
                "cwd": "/workspace",
                "model": "claude-sonnet-5-6",
                "title": title
            }
        })
        .to_string(),
    )
    .unwrap()
    {
        RolloutItem::SessionMeta { meta, .. } => meta,
        _ => unreachable!(),
    }
}

fn turn_context(turn_id: &str) -> TurnContextSnapshot {
    match parse_rollout_line(
        &json!({
            "kind": "turn_context",
            "ctx": {
                "cwd": "/workspace",
                "model": "claude-sonnet-5-6",
                "turnId": turn_id
            }
        })
        .to_string(),
    )
    .unwrap()
    {
        RolloutItem::TurnContext { ctx } => ctx,
        _ => unreachable!(),
    }
}

fn user_msg(uuid: &str, text: &str) -> Message {
    match parse_rollout_line(
        &json!({
            "kind": "message",
            "message": {
                "type": "user",
                "uuid": uuid,
                "content": [{"type": "text", "text": text}]
            }
        })
        .to_string(),
    )
    .unwrap()
    {
        RolloutItem::Message { message } => message,
        _ => unreachable!(),
    }
}

fn assistant_msg(uuid: &str, text: &str) -> Message {
    match parse_rollout_line(
        &json!({
            "kind": "message",
            "message": {
                "type": "assistant",
                "uuid": uuid,
                "model": "claude-sonnet-5-6",
                "content": [{"type": "text", "text": text}]
            }
        })
        .to_string(),
    )
    .unwrap()
    {
        RolloutItem::Message { message } => message,
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn corrupt_threads_index_rebuilds_lazily_from_jsonl_across_store_reads() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_store(dir.path());

    for (idx, (thread_id, title)) in [
        ("alpha-thread", "Alpha Conversation"),
        ("beta-thread", "Beta Conversation"),
    ]
    .into_iter()
    .enumerate()
    {
        let writer = store
            .create(meta(
                thread_id,
                1_700_000_000_000 + idx as i64 * 1000,
                title,
            ))
            .await
            .unwrap();
        writer
            .append_turn_context(turn_context(&format!("{thread_id}-t1")))
            .await;
        writer
            .append_message(user_msg(&format!("{thread_id}-u1"), "initial question"))
            .await;
        writer
            .append_message(assistant_msg(&format!("{thread_id}-a1"), "initial answer"))
            .await;
        writer
            .append_turn_context(turn_context(&format!("{thread_id}-t2")))
            .await;
        writer
            .append_message(user_msg(&format!("{thread_id}-u2"), "follow-up question"))
            .await;
        writer
            .append_message(assistant_msg(
                &format!("{thread_id}-a2"),
                "follow-up answer",
            ))
            .await;
        writer.shutdown().await.unwrap();
    }

    let mut baseline_snapshots = std::collections::BTreeMap::new();
    for thread_id in ["alpha-thread", "beta-thread"] {
        let baseline = store
            .paged_thread_history(thread_id, None, Some(10), Some("full"), Some("asc"))
            .await
            .unwrap()
            .expect("baseline snapshot before corruption");
        assert_eq!(baseline.history.history.len(), 4);
        assert!(baseline.items_revision.is_some());
        baseline_snapshots.insert(thread_id, baseline);
    }

    let index_path = dir.path().join("threads-index.sqlite3");
    let metadata_path = dir.path().join("thread-metadata.sqlite3");
    assert!(index_path.exists());
    assert!(metadata_path.exists());
    let metadata_before = std::fs::read(&metadata_path).unwrap();

    // Overwrite `threads-index.sqlite3` with non-SQLite corrupt bytes and a corrupt WAL sidecar.
    std::fs::write(&index_path, b"corrupted-derived-index-payload-not-sqlite").unwrap();
    std::fs::write(
        dir.path().join("threads-index.sqlite3-wal"),
        b"corrupted-wal-payload",
    )
    .unwrap();

    let fresh_store = open_store(dir.path());
    let listed = fresh_store
        .list(ListOptions {
            limit: Some(10),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 2);

    // `thread_history_head` recovers the corrupt index into a clean empty index (cache miss)
    // and `paged_thread_history` lazily backfills complete turns from `.jsonl`.
    let head_before_backfill = fresh_store
        .thread_history_head("alpha-thread")
        .await
        .unwrap()
        .expect("existing rollout produces a history head");
    assert!(head_before_backfill.items_revision.is_none());

    for thread_id in ["alpha-thread", "beta-thread"] {
        let snapshot = fresh_store
            .paged_thread_history(thread_id, None, Some(10), Some("full"), Some("asc"))
            .await
            .unwrap()
            .expect("rollout must project cleanly into rebuilt index");
        let baseline = &baseline_snapshots[thread_id];
        assert_eq!(snapshot.shells.len(), baseline.shells.len());
        assert_eq!(
            snapshot
                .shells
                .iter()
                .map(|shell| (&shell.id, shell.ord, shell.ordinal))
                .collect::<Vec<_>>(),
            baseline
                .shells
                .iter()
                .map(|shell| (&shell.id, shell.ord, shell.ordinal))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            klaus_agent_core::runtime_values::runtime_codec::encode_value(&snapshot.history)
                .unwrap(),
            klaus_agent_core::runtime_values::runtime_codec::encode_value(&baseline.history)
                .unwrap()
        );
        assert_eq!(snapshot.items_revision, baseline.items_revision);
    }

    assert!(dir.path().join("threads-index.sqlite3.corrupt").exists());
    assert!(dir
        .path()
        .join("threads-index.sqlite3.corrupt-wal")
        .exists());
    assert_eq!(
        std::fs::read(&metadata_path).unwrap(),
        metadata_before,
        "recovering threads-index.sqlite3 must never mutate thread-metadata.sqlite3"
    );
}

#[tokio::test]
async fn authoritative_thread_metadata_database_never_auto_rebuilds_on_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_store(dir.path());
    let writer = store
        .create(meta(
            "guarded-thread",
            1_700_000_100_000,
            "Authoritative Title",
        ))
        .await
        .unwrap();
    writer
        .update_title("Updated Authoritative Title")
        .await
        .unwrap();
    writer.shutdown().await.unwrap();

    let metadata_path = dir.path().join("thread-metadata.sqlite3");
    let corrupt_payload = b"not-a-sqlite-authority-file-must-never-be-auto-deleted".to_vec();
    std::fs::write(&metadata_path, &corrupt_payload).unwrap();

    let direct_err = match ThreadMetadataDb::open(&metadata_path) {
        Ok(_) => panic!("corrupt thread-metadata.sqlite3 must fail directly"),
        Err(error) => error,
    };
    assert_eq!(direct_err.kind(), io::ErrorKind::InvalidData);
    assert!(
        !dir.path().join("thread-metadata.sqlite3.corrupt").exists(),
        "thread-metadata.sqlite3 must never enter the derived index quarantine path"
    );
    assert_eq!(
        std::fs::read(&metadata_path).unwrap(),
        corrupt_payload,
        "corrupt thread-metadata.sqlite3 bytes must remain untouched on disk"
    );

    let fresh_store = open_store(dir.path());
    let store_err = fresh_store
        .update_title("guarded-thread", "Should Fail")
        .await
        .expect_err("store mutations against corrupt thread-metadata.sqlite3 must fail");
    assert_eq!(store_err.kind(), io::ErrorKind::InvalidData);
    assert!(!dir.path().join("thread-metadata.sqlite3.corrupt").exists());
    assert_eq!(std::fs::read(&metadata_path).unwrap(), corrupt_payload);
}
