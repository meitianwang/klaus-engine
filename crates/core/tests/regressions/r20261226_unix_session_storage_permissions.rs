//! Regression coverage for owner-only Unix permissions (`0o600` files, `0o700`
//! directories) across newly created session rollouts, subagent transcripts,
//! indexes, locks, temporary rewrite outputs, and session directories.

#[cfg(unix)]
mod unix_tests {
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::process::Command;

    use klaus_agent_core::goal::store as goal_store;
    use klaus_agent_core::runtime_values::RuntimeString;
    use klaus_agent_core::schemas::message::Message;
    use klaus_agent_core::schemas::rollout::{RolloutItem, SessionMeta, TurnContextSnapshot};
    use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
    use klaus_agent_core::store::rollout::parse_rollout_line;
    use klaus_agent_core::store::session_store::{ListOptions, SessionStore, SubAgentMeta};
    use klaus_agent_core::store::thread_index::TurnIndexDb;
    use klaus_agent_core::store::thread_metadata::ThreadMetadataDb;
    use serde_json::json;

    fn mode_bits(path: &Path) -> u32 {
        std::fs::symlink_metadata(path)
            .unwrap_or_else(|error| panic!("stat {}: {error}", path.display()))
            .permissions()
            .mode()
            & 0o777
    }

    fn assert_private_dir(path: &Path) {
        assert!(
            path.is_dir(),
            "expected directory to exist: {}",
            path.display()
        );
        let actual = mode_bits(path);
        assert_eq!(
            actual,
            0o700,
            "expected 0o700 on directory {}, got {actual:#o}",
            path.display()
        );
    }

    fn assert_private_file(path: &Path) {
        assert!(path.is_file(), "expected file to exist: {}", path.display());
        let actual = mode_bits(path);
        assert_eq!(
            actual,
            0o600,
            "expected 0o600 on file {}, got {actual:#o}",
            path.display()
        );
    }

    fn open_store(dir: &Path) -> JsonlSessionStore {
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
                    "content": [{ "type": "text", "text": text }]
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

    async fn verify_all_session_storage_permissions(base: &Path) {
        let sessions_dir = base.join("sessions");
        let store = open_store(&sessions_dir);

        // 1. Main session directory, rollout JSONL, live writer lock, and lifecycle lock.
        let created_at = 1_766_700_000_000_i64;
        let thread_id = "sess-unix-perm";
        let live = store
            .create(meta(thread_id, created_at, "Unix Permission Check"))
            .await
            .unwrap();
        live.append_turn_context(turn_context("turn-1")).await;
        live.append_message(user_msg("u-1", "hello")).await;
        live.flush().await.unwrap();

        let main_rollout = sessions_dir.join(format!("{created_at}-{thread_id}.jsonl"));
        let main_lock = sessions_dir.join(format!("{created_at}-{thread_id}.jsonl.lock"));
        let lifecycle_locks_dir = sessions_dir.join(".lifecycle-locks");
        assert_private_dir(&sessions_dir);
        assert_private_file(&main_rollout);
        assert_private_file(&main_lock);
        assert_private_dir(&lifecycle_locks_dir);
        for entry in std::fs::read_dir(&lifecycle_locks_dir).unwrap() {
            assert_private_file(&entry.unwrap().path());
        }

        // 2. Subagent session directory, subagents/ subdir, transcript, meta, and lock.
        let sub_live = store
            .open_sub_agent(
                thread_id,
                "agent-1",
                SubAgentMeta {
                    agent_type: Some(RuntimeString::from("worker")),
                    model: RuntimeString::from("claude-sonnet-5-6"),
                    permission_mode: None,
                    effort: None,
                    created_at: created_at + 1,
                },
            )
            .await
            .unwrap();
        sub_live
            .append_message(user_msg("sub-u-1", "subagent hello"))
            .await;
        sub_live.flush().await.unwrap();

        let session_data_dir = sessions_dir.join(format!("{created_at}-{thread_id}"));
        let subagents_dir = session_data_dir.join("subagents");
        let subagent_jsonl = subagents_dir.join("agent-agent-1.jsonl");
        let subagent_meta = subagents_dir.join("agent-agent-1.meta.json");
        let subagent_lock = subagents_dir.join("agent-agent-1.jsonl.lock");
        assert_private_dir(&session_data_dir);
        assert_private_dir(&subagents_dir);
        assert_private_file(&subagent_jsonl);
        assert_private_file(&subagent_meta);
        assert_private_file(&subagent_lock);

        sub_live.shutdown().await.unwrap();
        live.shutdown().await.unwrap();

        // 3. Header index cache written by listing sessions.
        let listed = store.list(ListOptions::default()).await.unwrap();
        assert_eq!(listed.items.len(), 1);
        let header_cache = sessions_dir.join(".session-header-index-v1.json");
        assert_private_file(&header_cache);

        // 4. Thread projection SQLite index, lock, and WAL/SHM sidecars while open.
        let index_path = sessions_dir.join("threads-index.sqlite3");
        let index_lock = sessions_dir.join("threads-index.sqlite3.lock");
        let index_wal = sessions_dir.join("threads-index.sqlite3-wal");
        let index_shm = sessions_dir.join("threads-index.sqlite3-shm");
        let main_len = std::fs::metadata(&main_rollout).unwrap().len();
        let mut index_db = TurnIndexDb::open(&index_path.to_string_lossy()).unwrap();
        let _window = index_db
            .window(
                thread_id,
                &main_rollout.to_string_lossy(),
                main_len,
                created_at,
                None,
                10,
                false,
                "full",
            )
            .unwrap();
        assert_private_file(&index_path);
        assert_private_file(&index_lock);
        if index_wal.exists() {
            assert_private_file(&index_wal);
        }
        if index_shm.exists() {
            assert_private_file(&index_shm);
        }
        drop(index_db);

        // 5. Thread metadata authority SQLite and WAL/SHM sidecars while open.
        let metadata_path = sessions_dir.join("thread-metadata.sqlite3");
        let metadata_wal = sessions_dir.join("thread-metadata.sqlite3-wal");
        let metadata_shm = sessions_dir.join("thread-metadata.sqlite3-shm");
        let metadata_db = ThreadMetadataDb::open(&metadata_path).unwrap();
        metadata_db
            .seed_if_absent(&meta(thread_id, created_at, "Authority Title"))
            .unwrap();
        assert_private_file(&metadata_path);
        if metadata_wal.exists() {
            assert_private_file(&metadata_wal);
        }
        if metadata_shm.exists() {
            assert_private_file(&metadata_shm);
        }
        drop(metadata_db);

        // 6. Temporary rewrite publish path (rename) and archive/unarchive directories.
        let renamed_id = "sess-unix-perm-renamed";
        store.rename(thread_id, renamed_id).await.unwrap();
        let renamed_rollout = sessions_dir.join(format!("{created_at}-{renamed_id}.jsonl"));
        assert_private_file(&renamed_rollout);

        let archived_path = store.archive(renamed_id).await.unwrap();
        assert_private_dir(&sessions_dir.join("archived"));
        assert_private_file(Path::new(&archived_path));
        let unarchived = store.unarchive(renamed_id).await;
        assert!(unarchived.error.is_none());
        assert_private_file(&renamed_rollout);

        // 7. Existing legacy 0o644 rollout is not forcibly chmodded on reopen/append.
        let legacy_id = "sess-legacy-mode";
        let legacy_created = created_at + 10;
        let legacy_rollout = sessions_dir.join(format!("{legacy_created}-{legacy_id}.jsonl"));
        let header_line = json!({
            "kind": "session_meta",
            "schemaVersion": 2,
            "meta": {
                "id": legacy_id,
                "createdAt": legacy_created,
                "cwd": "/workspace",
                "model": "claude-sonnet-5-6",
                "title": "Legacy"
            }
        })
        .to_string();
        std::fs::write(&legacy_rollout, format!("{header_line}\n")).unwrap();
        std::fs::set_permissions(&legacy_rollout, std::fs::Permissions::from_mode(0o644)).unwrap();

        let legacy_live = store.reopen(legacy_id).await.unwrap();
        legacy_live
            .append_message(user_msg("legacy-u-1", "append"))
            .await;
        legacy_live.flush().await.unwrap();
        legacy_live.shutdown().await.unwrap();
        assert_eq!(mode_bits(&legacy_rollout), 0o644);

        // 8. Goal SQLite store under the isolated test profile directory.
        let config_dir = std::path::PathBuf::from(klaus_agent_core::fs::paths::config_home());
        goal_store::set_thread_goal_eligibility(renamed_id, true)
            .await
            .unwrap();
        assert_private_file(&config_dir.join("goals.sqlite3"));
        for suffix in ["-wal", "-shm"] {
            let sidecar = config_dir.join(format!("goals.sqlite3{suffix}"));
            if sidecar.exists() {
                assert_private_file(&sidecar);
            }
        }
    }

    #[tokio::test]
    async fn newly_created_session_artifacts_use_private_unix_permissions() {
        let fixture = tempfile::tempdir().unwrap();
        verify_all_session_storage_permissions(fixture.path()).await;
    }

    #[test]
    fn private_permissions_hold_under_standard_0022_umask_in_isolated_subprocess() {
        let module = module_path!().split_once("::").unwrap().1;
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("{module}::umask_0022_probe"),
                "--ignored",
                "--nocapture",
            ])
            .status()
            .unwrap();
        assert!(status.success(), "umask 0o022 permission probe failed");
    }

    #[tokio::test]
    #[ignore = "invoked in a dedicated subprocess to set process umask safely"]
    async fn umask_0022_probe() {
        // Safe because this ignored probe runs in a dedicated single-test subprocess.
        unsafe {
            libc::umask(0o022);
        }
        let fixture = tempfile::tempdir().unwrap();
        verify_all_session_storage_permissions(fixture.path()).await;
    }
}
