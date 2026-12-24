//! 2026-12-24 import boundary regression: publishing a summary as an ordinary
//! message caused resume to replay the full prefix along with the summary.

use klaus_agent_core::runtime_values::runtime_codec;
use klaus_agent_core::schemas::message::Message;
use klaus_agent_core::schemas::rollout::RolloutItem;
use klaus_agent_core::store::external_import::{ExternalImportMessage, ExternalSessionImport};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::session_store::SessionStore;
use klaus_agent_core::store::thread_history::project_thread_history;
use serde_json::{json, Value};

fn imported(message: Value) -> ExternalImportMessage {
    ExternalImportMessage {
        origin: runtime_codec::decode_text(
            &json!({"messageId": message["uuid"]}).to_string().into(),
        )
        .unwrap(),
        message: runtime_codec::decode_text(&message.to_string().into()).unwrap(),
    }
}

fn user(id: &str) -> ExternalImportMessage {
    imported(json!({"type":"user", "uuid":id, "content":[{"type":"text", "text":id}]}))
}

fn summary(id: &str) -> ExternalImportMessage {
    imported(json!({"type":"compact_boundary", "uuid":id, "summary":id}))
}

#[tokio::test]
async fn imported_boundaries_replace_only_the_running_prompt_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        JsonlSessionStore::new(JsonlSessionStoreOptions {
            dir: Some(dir.path().to_string_lossy().into_owned()),
            archive_dir: None,
        })
    };
    let id = "24dc1a02-5725-4269-be62-0fbfb186c846";
    let import = ExternalSessionImport {
        allow_create: true,
        meta: runtime_codec::decode_text(
            &json!({"id":id, "createdAt":1, "cwd":"/fixture", "model":"external"})
                .to_string()
                .into(),
        )
        .unwrap(),
        provenance: runtime_codec::decode_text(&r#"{"version":1}"#.into()).unwrap(),
        messages: vec![
            user("old"),
            user("older"),
            summary("first"),
            user("between"),
            user("middle"),
            summary("latest"),
            user("tail"),
        ],
        receipt: runtime_codec::decode_text(&r#"{"messageCount":7}"#.into()).unwrap(),
    };
    let stored = open()
        .import_external_session(import.clone())
        .await
        .unwrap();
    assert_eq!(stored.message_count, 7);
    let store = open();
    assert!(
        store
            .import_external_session(import)
            .await
            .unwrap()
            .already_imported
    );
    let saved = store.read_thread(id).await.unwrap();
    let ranges: Vec<_> = saved
        .raw_items
        .iter()
        .filter_map(|item| match item {
            RolloutItem::Compacted(item) => Some(item.replaced_range),
            _ => None,
        })
        .collect();
    assert_eq!(ranges, [(0, 2), (0, 3)]);
    let history = project_thread_history(saved.raw_items).history;
    assert_eq!(history.len(), 7);
    assert!(matches!(&history[2], Message::CompactBoundary(b) if b.summary == "first"));
    assert!(matches!(&history[5], Message::CompactBoundary(b) if b.summary == "latest"));
    let resumed = store.resume(id).await.unwrap();
    assert!(matches!(resumed.messages.as_slice(),
        [Message::CompactBoundary(b), Message::User(t)] if b.summary == "latest" && t.uuid == "tail"));
}
