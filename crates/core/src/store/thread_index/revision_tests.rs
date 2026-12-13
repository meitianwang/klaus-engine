//! Content revisions remain stable for metadata and detect equal-size source rewrites.
use super::*;
use std::io::Write;

#[test]
fn metadata_only_append_preserves_item_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.jsonl");
    std::fs::write(&path, "{\"kind\":\"turn_context\",\"ctx\":{\"cwd\":\"/tmp\",\"model\":\"m\",\"permissionMode\":\"default\",\"turnId\":\"one\"}}\n{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"u\",\"content\":[{\"type\":\"text\",\"text\":\"body\"}]}}\n").unwrap();
    let mut db = TurnIndexDb::open(dir.path().join("index.sqlite3").to_str().unwrap()).unwrap();
    db.materialize_rollout("t", path.to_str().unwrap()).unwrap();
    let before = db.history_head("t").unwrap().items_revision.unwrap();
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "{{\"kind\":\"event\",\"event\":\"turn_lifecycle\",\"turnId\":\"one\",\"payload\":{{\"status\":\"completed\"}}}}").unwrap();
    drop(file);
    db.materialize_rollout("t", path.to_str().unwrap()).unwrap();
    assert_eq!(
        db.history_head("t").unwrap().items_revision.as_deref(),
        Some(before.as_str())
    );
}

#[test]
fn equal_length_rewrite_with_preserved_mtime_invalidates_then_rebuilds_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.jsonl");
    std::fs::write(&path, "{\"kind\":\"turn_context\",\"ctx\":{\"cwd\":\"/tmp\",\"model\":\"m\",\"permissionMode\":\"default\",\"turnId\":\"one\"}}\n{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"u\",\"content\":[{\"type\":\"text\",\"text\":\"aaaa\"}]}}\n").unwrap();
    let mut db = TurnIndexDb::open(dir.path().join("index.sqlite3").to_str().unwrap()).unwrap();
    db.materialize_rollout("t", path.to_str().unwrap()).unwrap();
    let before = db.history_head("t").unwrap().items_revision.unwrap();
    let original = std::fs::read_to_string(&path).unwrap();
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::fs::write(&path, original.replace("aaaa", "bbbb")).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    assert_eq!(db.history_head("t").unwrap().items_revision, None);
    let metadata = std::fs::metadata(&path).unwrap();
    let page = db
        .window(
            "t",
            path.to_str().unwrap(),
            metadata.len(),
            crate::store::jsonl_store::file_stamp(&metadata),
            None,
            10,
            true,
            "full",
        )
        .unwrap();
    assert_ne!(page.items_revision.as_deref(), Some(before.as_str()));
    assert!(format!("{:?}", page.history.history).contains("bbbb"));
}

#[test]
fn history_head_degrades_to_unknown_when_projection_lock_is_held() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.jsonl");
    std::fs::write(&path, "{\"kind\":\"turn_context\",\"ctx\":{\"cwd\":\"/tmp\",\"model\":\"m\",\"permissionMode\":\"default\",\"turnId\":\"one\"}}\n{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"u\",\"content\":[{\"type\":\"text\",\"text\":\"body\"}]}}\n").unwrap();
    let db_path = dir.path().join("index.sqlite3");
    let mut writer = TurnIndexDb::open(db_path.to_str().unwrap()).unwrap();
    writer
        .materialize_rollout("t", path.to_str().unwrap())
        .unwrap();
    let mut reader = TurnIndexDb::open(db_path.to_str().unwrap()).unwrap();
    let _held = writer.try_projection_lease().unwrap();
    let head = reader.history_head("t").unwrap();
    assert_eq!(head, ThreadHistoryHead::default());
}

#[test]
fn history_head_encodes_migration_epoch_on_cursors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.jsonl");
    std::fs::write(&path, "{\"kind\":\"turn_context\",\"ctx\":{\"cwd\":\"/tmp\",\"model\":\"m\",\"permissionMode\":\"default\",\"turnId\":\"one\"}}\n{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"u1\",\"content\":[{\"type\":\"text\",\"text\":\"first\"}]}}\n{\"kind\":\"turn_context\",\"ctx\":{\"cwd\":\"/tmp\",\"model\":\"m\",\"permissionMode\":\"default\",\"turnId\":\"two\"}}\n{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"u2\",\"content\":[{\"type\":\"text\",\"text\":\"second\"}]}}\n").unwrap();
    let db_path = dir.path().join("index.sqlite3");
    let mut db = TurnIndexDb::open(db_path.to_str().unwrap()).unwrap();
    db.materialize_rollout("t", path.to_str().unwrap()).unwrap();
    db.conn
        .execute(
            "INSERT INTO page_epochs_v1(thread,epoch) VALUES (?1,?2)",
            params!["t", "e7"],
        )
        .unwrap();
    let head = db.history_head("t").unwrap();
    let turns_cursor = head.turns_backwards_cursor.as_deref().unwrap();
    let items_cursor = head.items_backwards_cursor.as_deref().unwrap();
    assert_eq!(turns_cursor, "migration:e7:two");
    assert_eq!(items_cursor, "migration:e7:u2");
    let metadata = std::fs::metadata(&path).unwrap();
    let page = db
        .window(
            "t",
            path.to_str().unwrap(),
            metadata.len(),
            crate::store::jsonl_store::file_stamp(&metadata),
            Some(turns_cursor),
            10,
            true,
            "full",
        )
        .unwrap();
    assert_eq!(page.shells.len(), 1);
    assert_eq!(page.shells[0].id, "one");
}

#[test]
fn low_stamp_source_length_change_still_invalidates_item_revision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.jsonl");
    std::fs::write(&path, "{\"kind\":\"turn_context\",\"ctx\":{\"cwd\":\"/tmp\",\"model\":\"m\",\"permissionMode\":\"default\",\"turnId\":\"one\"}}\n{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"u1\",\"content\":[{\"type\":\"text\",\"text\":\"first\"}]}}\n").unwrap();
    let mut db = TurnIndexDb::open(dir.path().join("index.sqlite3").to_str().unwrap()).unwrap();
    db.materialize_rollout("t", path.to_str().unwrap()).unwrap();
    db.conn
        .execute(
            "UPDATE page_threads_v2 SET stamp=0 WHERE id=?1",
            params!["t"],
        )
        .unwrap();
    assert!(db.history_head("t").unwrap().items_revision.is_some());
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "{{\"kind\":\"message\",\"message\":{{\"type\":\"assistant\",\"uuid\":\"a1\",\"content\":[{{\"type\":\"text\",\"text\":\"reply\"}}]}}}}").unwrap();
    drop(file);
    assert_eq!(db.history_head("t").unwrap().items_revision, None);
}
