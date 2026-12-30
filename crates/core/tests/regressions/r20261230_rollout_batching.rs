//! 2026-12-30: each rollout batch closed the final index handle,
//! checkpointing WAL repeatedly. Keep a live connection across writer flushes.
use klaus_agent_core::schemas::rollout::SessionMeta;
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::session_store::SessionStore;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_retain_the_index_and_project_every_record() {
    let dir = tempfile::tempdir().unwrap();
    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.path().to_string_lossy().into_owned()),
        archive_dir: None,
    });
    let starts = (0..6).map(|i| {
        let store = &store;
        async move {
            store
                .create(SessionMeta {
                    id: format!("thread-{i}").into(),
                    created_at: 1_700_000_000,
                    cwd: "/tmp".into(),
                    model: "m".into(),
                    title: None,
                    originator: None,
                    cli_version: None,
                    source: None,
                    role: None,
                    parent_thread_id: None,
                    forked_from_id: None,
                    git: None,
                    host_metadata: None,
                })
                .await
                .unwrap()
        }
    });
    let writers = futures::future::join_all(starts).await;
    assert!(dir.path().join("threads-index.sqlite3-wal").exists());
    let mut jobs = tokio::task::JoinSet::new();
    for writer in writers {
        jobs.spawn(async move {
            for i in 0..100 {
                writer.append_event(format!("event-{i}").into(), None).await;
            }
            writer.flush().await.unwrap();
            writer.shutdown().await.unwrap();
        });
    }
    while let Some(result) = jobs.join_next().await {
        result.unwrap();
    }
    let db = rusqlite::Connection::open(dir.path().join("threads-index.sqlite3")).unwrap();
    for i in 0..6 {
        let id = format!("thread-{i}");
        let resume = store.resume(&id).await.unwrap();
        let count: usize = db
            .query_row(
                "SELECT next_rollout_ordinal FROM history_projection_state WHERE thread=?1",
                [&id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(resume.raw_items.len(), 101);
        assert_eq!(count, resume.raw_items.len());
    }
}
