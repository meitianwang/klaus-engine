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
