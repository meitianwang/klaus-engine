//! Cross-compaction rewind regressions (2026-12-24).
//!
//! Root causes fixed:
//! 1. `project_for_prompt` and `project_checkpoint_entries` previously compacted
//!    away pre-compaction user turn boundaries before replaying `Rollback`,
//!    preventing a cross-compaction rewind from cutting the earlier `Compacted`
//!    record and reconstructing the uncompacted pre-compaction conversation.
//! 2. `Session::rollback` and `RewindController` previously counted only turns
//!    after the latest `CompactBoundary` in active prompt memory, dropping
//!    pre-compaction turn counts and file checkpoint associations both live and
//!    after a cold `runtime_resume`.

use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::rewind::{BoxError, RewindController, RewindScope, RewindSession};
use klaus_agent_core::engine::session::{Input, Session, TurnOptions};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_codec, RuntimePath, RuntimeString};
use klaus_agent_core::schemas::content::{ContentBlock, TextBlock};
use klaus_agent_core::schemas::message::{AssistantMessage, Message, UserMessage};
use klaus_agent_core::schemas::rollout::{
    CheckpointItem, CompactedItem, RollbackItem, RolloutItem, TurnContextSnapshot,
};
use klaus_agent_core::store::external_import::{ExternalImportMessage, ExternalSessionImport};
use klaus_agent_core::store::history_rewind::CheckpointEntry;
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::projection::{
    project_checkpoint_entries, project_for_prompt, project_user_turn_boundaries,
};
use klaus_agent_core::store::session_store::{RollbackRecord, SessionStore};
use klaus_agent_core::store::thread_history::project_thread_history;
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::permission::ExternalPermissionMode;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;

struct DeterministicCompactingProvider;

impl ModelProvider for DeterministicCompactingProvider {
    fn info(&self) -> &ProviderInfo {
        static INFO: std::sync::OnceLock<ProviderInfo> = std::sync::OnceLock::new();
        INFO.get_or_init(|| ProviderInfo {
            name: "rewind-across-compact-test".into(),
            default_model: "rewind-test-model".into(),
            base_url: None,
            env_key: None,
        })
    }

    fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 200_000,
            max_output_tokens: 8_192,
            native_pdf: false,
            vision: false,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn stream(&self, request: ModelRequest, _: AbortSignal) -> ModelStream {
        use klaus_agent_core::schemas::message::Usage;
        let last_user_text = request
            .messages
            .iter()
            .rev()
            .find_map(|msg| match msg {
                Message::User(u) => u.content.iter().find_map(|b| match b {
                    ContentBlock::Text(t) => t.text.try_to_utf8().ok(),
                    _ => None,
                }),
                _ => None,
            })
            .unwrap_or_default();
        let reply = if last_user_text.contains("<summary>") || request.tools.is_empty() {
            "<summary>Compacted earlier turns summary.</summary>".to_string()
        } else {
            format!("assistant reply for: {last_user_text}")
        };
        let usage = Usage {
            input_tokens: 32,
            output_tokens: 16,
            cache_read_input_tokens: 0,
            cache_creation_input_tokens: 0,
            total_tokens: None,
        };
        Box::pin(futures::stream::iter(vec![
            ModelStreamEvent::MessageStart {
                model: "rewind-test-model".into(),
            },
            ModelStreamEvent::TextDelta { text: reply.into() },
            ModelStreamEvent::MessageStop {
                stop_reason: ModelStopReason::EndTurn,
                usage,
            },
        ]))
    }
}

struct SessionRewindBridge(Arc<Session>);

#[async_trait::async_trait]
impl RewindSession for SessionRewindBridge {
    fn history(&self) -> Vec<Message> {
        self.0.history()
    }
    fn message_turns(&self) -> BTreeMap<RuntimeString, RuntimeString> {
        self.0
            .turn_index_snapshot()
            .message_turn
            .into_iter()
            .collect()
    }
    fn turn_boundaries(&self) -> Vec<klaus_agent_core::store::history_rewind::UserTurnBoundary> {
        self.0.full_user_turn_boundaries()
    }
    fn resumed_checkpoints(&self) -> Vec<Option<String>> {
        self.0.resumed_checkpoints().to_vec()
    }
    fn resumed_checkpoint_entries(&self) -> Vec<CheckpointEntry> {
        self.0.resumed_checkpoint_entries().to_vec()
    }
    async fn snapshot(&self, label: &str) -> Result<Option<String>, BoxError> {
        Ok(self.0.snapshot(Some(label.to_string())).await)
    }
    async fn record_checkpoint(&self, hash: Option<String>) {
        self.0.record_checkpoint(hash).await;
    }
    async fn record_checkpoint_for(&self, turn_id: Option<String>, hash: Option<String>) {
        self.0.record_checkpoint_for(turn_id, hash).await;
    }
    async fn rollback(
        &self,
        num_turns: f64,
    ) -> Result<klaus_agent_core::engine::rewind::RollbackResult, BoxError> {
        let o = self.0.rollback(num_turns as u32).await?;
        Ok(klaus_agent_core::engine::rewind::RollbackResult {
            dropped_turns: o.dropped_turns,
            remaining_turns: o.remaining_turns,
            messages: o.messages,
        })
    }
    async fn restore_checkpoint(&self, hash: &str) -> Result<(), BoxError> {
        self.0.restore_checkpoint(hash).await.map_err(Into::into)
    }
    async fn checkpoint_changed_files(&self, hash: &str) -> Result<Vec<String>, BoxError> {
        self.0
            .checkpoint_changed_files(hash)
            .await
            .map_err(Into::into)
    }
}

fn make_agent() -> Agent {
    let process = RuntimeProcessContext::initialize(
        super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor(),
    )
    .unwrap();
    let mut options =
        super::r7c876d49_spec_restores_latest_permission_policy::agent_options(process);
    options.provider = Arc::new(DeterministicCompactingProvider);
    options.config = Some(json!({
        "model": "rewind-test-model",
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access",
        "checkpointing": true,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "agentMemory": false
    }));
    Agent::new(options)
}

fn init_git_repo(path: &std::path::Path) {
    let run = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(path)
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .status()
            .expect("git command should execute");
        assert!(status.success(), "git {args:?} failed");
    };
    run(&["init", "-q"]);
    std::fs::write(path.join("notes.txt"), "initial\n").unwrap();
    run(&["add", "notes.txt"]);
    run(&["commit", "-q", "-m", "init"]);
}

async fn run_turn_with_checkpoint(
    session: &Arc<Session>,
    controller: &mut RewindController,
    turn_id: &str,
    prompt: &str,
) {
    controller.before_turn_for(Some(turn_id.to_string())).await;
    let res = session
        .run(
            Input::Text(prompt.into()),
            TurnOptions {
                turn_id: Some(turn_id.into()),
                ..Default::default()
            },
        )
        .await;
    assert!(res.error.is_none(), "turn failed: {:?}", res.error);
    session.flush_rollout().await.unwrap();
}

fn user_texts(messages: &[Message]) -> Vec<String> {
    messages
        .iter()
        .filter_map(|m| match m {
            Message::User(u) => u.content.iter().find_map(|b| match b {
                ContentBlock::Text(t) => t.text.try_to_utf8().ok(),
                _ => None,
            }),
            _ => None,
        })
        .collect()
}

fn has_compact_boundary(messages: &[Message]) -> bool {
    messages
        .iter()
        .any(|m| matches!(m, Message::CompactBoundary(_)))
}

#[test]
fn projection_and_checkpoints_fold_across_single_and_multi_compaction_boundaries() {
    let text = |s: &str| {
        ContentBlock::Text(TextBlock {
            text: s.into(),
            citations: None,
            harness_envelope: None,
            message_id: None,
            phase: None,
        })
    };
    let u = |id: &str| RolloutItem::Message {
        message: Message::User(UserMessage {
            uuid: id.into(),
            content: vec![text(id)],
            is_meta: None,
            question_answer: None,
        }),
    };
    let a = |id: &str| RolloutItem::Message {
        message: Message::Assistant(AssistantMessage {
            uuid: id.into(),
            content: vec![text(id)],
            model: "m".into(),
            usage: None,
        }),
    };
    let ctx = |tid: &str| RolloutItem::TurnContext {
        ctx: TurnContextSnapshot {
            cwd: "/tmp".into(),
            model: "m".into(),
            permission_mode: ExternalPermissionMode::Default,
            turn_id: Some(tid.into()),
            started_at_ms: None,
            approval_policy: None,
            sandbox_mode: None,
            approvals_reviewer: None,
            network_allowed: None,
            writable_roots: None,
        },
    };
    let cp = |tid: &str, hash: &str| {
        RolloutItem::Checkpoint(CheckpointItem {
            turn_id: Some(tid.into()),
            hash: Some(hash.into()),
        })
    };
    let compact = |summary: &str, end: u64| {
        RolloutItem::Compacted(CompactedItem {
            summary: summary.into(),
            replaced_range: (0, end),
            replacement_history: None,
            source_message_ids: None,
            approval_parent_history: None,
        })
    };
    let rb = |n: u32| RolloutItem::Rollback(RollbackItem { num_turns: n });

    let base = vec![
        cp("t1", "h1"),
        ctx("t1"),
        u("u1"),
        a("a1"),
        cp("t2", "h2"),
        ctx("t2"),
        u("u2"),
        a("a2"),
        compact("sum-1-2", 4),
        cp("t3", "h3"),
        ctx("t3"),
        u("u3"),
        a("a3"),
        compact("sum-1-3", 3),
        cp("t4", "h4"),
        ctx("t4"),
        u("u4"),
        a("a4"),
    ];

    assert_eq!(project_user_turn_boundaries(&base).len(), 4);
    assert_eq!(project_checkpoint_entries(&base).len(), 4);

    // Rewinding 1 turn stays after the second compaction (keeps sum-1-3).
    let mut post_only = base.clone();
    post_only.push(rb(1));
    let projected_post = project_for_prompt(&post_only);
    assert!(has_compact_boundary(&projected_post));
    assert_eq!(user_texts(&projected_post), Vec::<String>::new());
    assert_eq!(project_checkpoint_entries(&post_only).len(), 3);

    // Rewinding 2 turns crosses the second compaction (drops t4, sum-1-3, t3),
    // keeping sum-1-2 from the first compaction!
    let mut cross_second = base.clone();
    cross_second.push(rb(2));
    let projected_mid = project_for_prompt(&cross_second);
    assert!(has_compact_boundary(&projected_mid));
    assert_eq!(
        project_checkpoint_entries(&cross_second),
        vec![
            CheckpointEntry {
                turn_id: Some("t1".into()),
                hash: Some("h1".into()),
            },
            CheckpointEntry {
                turn_id: Some("t2".into()),
                hash: Some("h2".into()),
            },
        ]
    );

    // Rewinding 3 turns crosses BOTH compactions, restoring raw turn 1 (u1, a1)
    // without any compact boundary!
    let mut cross_both = base;
    cross_both.push(rb(3));
    let projected_raw = project_for_prompt(&cross_both);
    assert!(!has_compact_boundary(&projected_raw));
    assert_eq!(user_texts(&projected_raw), vec!["u1".to_string()]);
    assert_eq!(
        project_checkpoint_entries(&cross_both),
        vec![CheckpointEntry {
            turn_id: Some("t1".into()),
            hash: Some("h1".into()),
        }]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_and_cold_resumed_rewind_across_compaction_restores_messages_and_files() {
    let temp = tempfile::tempdir().unwrap();
    let workspace = temp.path().join("workspace");
    let store_dir = temp.path().join("sessions");
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(&workspace).unwrap();
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::create_dir_all(&config_dir).unwrap();
    init_git_repo(&workspace);

    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(store_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));
    let agent = make_agent();
    let cfg_dir_path: RuntimePath = config_dir.to_string_lossy().into_owned().into();

    // 1. Live session: 3 turns with distinct file edits, compact, then turn 4.
    let session = agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                id: Some("live-compact-rewind".into()),
                cwd: Some(workspace.to_string_lossy().into_owned().into()),
                user_config_dir: Some(cfg_dir_path.clone()),
                permission_mode: Some(ExternalPermissionMode::BypassPermissions),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let mut controller = RewindController::new(Arc::new(SessionRewindBridge(session.clone())));

    run_turn_with_checkpoint(&session, &mut controller, "turn-1", "first user request").await;
    std::fs::write(workspace.join("notes.txt"), "after turn 1\n").unwrap();

    run_turn_with_checkpoint(&session, &mut controller, "turn-2", "second user request").await;
    std::fs::write(workspace.join("notes.txt"), "after turn 2\n").unwrap();
    std::fs::write(workspace.join("extra.txt"), "created in turn 2\n").unwrap();

    run_turn_with_checkpoint(&session, &mut controller, "turn-3", "third user request").await;
    std::fs::write(workspace.join("notes.txt"), "after turn 3\n").unwrap();

    let compact_res = session.compact(None).await.unwrap();
    assert!(compact_res.compacted, "manual compact should succeed");
    assert!(has_compact_boundary(&session.history()));

    run_turn_with_checkpoint(&session, &mut controller, "turn-4", "fourth user request").await;
    std::fs::write(workspace.join("notes.txt"), "after turn 4\n").unwrap();
    assert_eq!(session.full_user_turn_boundaries().len(), 4);

    // Post-compaction rewind (drop turn 4 only) keeps the compaction boundary.
    let post_preview = controller.preview(1.0).await;
    assert!(post_preview.can_rewind);
    assert_eq!(post_preview.dropped_turns, 1);
    let post_outcome = controller.rewind(1.0, RewindScope::Both).await;
    assert_eq!(post_outcome.error, None);
    assert_eq!(post_outcome.dropped_turns, 1);
    assert_eq!(post_outcome.remaining_turns, 3);
    assert!(post_outcome.files_restored);
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes.txt")).unwrap(),
        "after turn 3\n"
    );
    assert!(has_compact_boundary(&session.history()));

    // Live cross-compaction rewind: drop turn 3 and turn 2 (2 turns), crossing
    // the compaction boundary back to the end of turn 1 + pre-turn-2 file state!
    std::fs::write(workspace.join("notes.txt"), "dirty again\n").unwrap();
    let live_cross_preview = controller.preview(2.0).await;
    assert!(live_cross_preview.can_rewind);
    assert_eq!(live_cross_preview.dropped_turns, 2);
    assert!(live_cross_preview.files.iter().any(|p| p == "notes.txt"));

    let live_cross = controller.rewind(2.0, RewindScope::Both).await;
    assert_eq!(live_cross.error, None);
    assert_eq!(live_cross.dropped_turns, 2);
    assert_eq!(live_cross.remaining_turns, 1);
    assert!(live_cross.files_restored);
    assert!(!has_compact_boundary(&session.history()));
    assert_eq!(
        user_texts(&session.history()),
        vec!["first user request".to_string()]
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes.txt")).unwrap(),
        "after turn 1\n"
    );
    assert!(!workspace.join("extra.txt").exists());
    session.shutdown_and_wait().await.unwrap();

    // 2. Cold-resume scenario: build a fresh session, compact, close it,
    // reopen via `resume_session` (which uses `runtime_resume` selective loading),
    // preview across compaction, and rewind Both conversation + files.
    std::fs::write(workspace.join("notes.txt"), "cold base\n").unwrap();
    let cold_id = "cold-compact-rewind";
    {
        let s = agent
            .open_session(
                store.clone(),
                StartSessionOptions {
                    id: Some(cold_id.into()),
                    cwd: Some(workspace.to_string_lossy().into_owned().into()),
                    user_config_dir: Some(cfg_dir_path.clone()),
                    permission_mode: Some(ExternalPermissionMode::BypassPermissions),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut ctrl = RewindController::new(Arc::new(SessionRewindBridge(s.clone())));
        run_turn_with_checkpoint(&s, &mut ctrl, "c-turn-1", "cold prompt one").await;
        std::fs::write(workspace.join("notes.txt"), "cold after 1\n").unwrap();

        run_turn_with_checkpoint(&s, &mut ctrl, "c-turn-2", "cold prompt two").await;
        std::fs::write(workspace.join("notes.txt"), "cold after 2\n").unwrap();
        std::fs::write(workspace.join("cold_added.txt"), "added in cold 2\n").unwrap();

        run_turn_with_checkpoint(&s, &mut ctrl, "c-turn-3", "cold prompt three").await;
        std::fs::write(workspace.join("notes.txt"), "cold after 3\n").unwrap();

        assert!(s.compact(None).await.unwrap().compacted);

        run_turn_with_checkpoint(&s, &mut ctrl, "c-turn-4", "cold prompt four").await;
        std::fs::write(workspace.join("notes.txt"), "cold after 4\n").unwrap();
        s.shutdown_and_wait().await.unwrap();
    }

    // Reopen cold via `resume_session`.
    let resumed = agent
        .resume_session(
            store.clone(),
            cold_id,
            StartSessionOptions {
                cwd: Some(workspace.to_string_lossy().into_owned().into()),
                user_config_dir: Some(cfg_dir_path.clone()),
                permission_mode: Some(ExternalPermissionMode::BypassPermissions),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(has_compact_boundary(&resumed.history()));
    assert_eq!(resumed.full_user_turn_boundaries().len(), 4);

    let mut resumed_ctrl = RewindController::new(Arc::new(SessionRewindBridge(resumed.clone())));
    // Rewind 3 turns (c-turn-4, c-turn-3, c-turn-2) -> back to after c-turn-1,
    // restoring the working tree to the snapshot taken right before c-turn-2!
    let preview = resumed_ctrl.preview(3.0).await;
    assert!(
        preview.can_rewind,
        "cold preview error: {:?}",
        preview.error
    );
    assert_eq!(preview.dropped_turns, 3);
    assert!(preview.files.iter().any(|f| f == "notes.txt"));
    assert!(preview.files.iter().any(|f| f == "cold_added.txt"));

    let outcome = resumed_ctrl.rewind(3.0, RewindScope::Both).await;
    assert_eq!(outcome.error, None);
    assert_eq!(outcome.dropped_turns, 3);
    assert_eq!(outcome.remaining_turns, 1);
    assert!(outcome.files_restored);
    assert!(!has_compact_boundary(&resumed.history()));
    assert_eq!(
        user_texts(&resumed.history()),
        vec!["cold prompt one".to_string()]
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("notes.txt")).unwrap(),
        "cold after 1\n"
    );
    assert!(!workspace.join("cold_added.txt").exists());
    resumed.shutdown_and_wait().await.unwrap();

    // Verify a second cold reopen after the cross-compaction rollback reconstructs
    // the exact same uncompacted 1-turn prompt and transcript.
    let reopened_again = agent
        .resume_session(
            store.clone(),
            cold_id,
            StartSessionOptions {
                cwd: Some(workspace.to_string_lossy().into_owned().into()),
                user_config_dir: Some(cfg_dir_path),
                permission_mode: Some(ExternalPermissionMode::BypassPermissions),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!has_compact_boundary(&reopened_again.history()));
    assert_eq!(
        user_texts(&reopened_again.history()),
        vec!["cold prompt one".to_string()]
    );
    let saved = store.read_thread(cold_id).await.unwrap();
    let ui_history = project_thread_history(saved.raw_items);
    assert!(!has_compact_boundary(&ui_history.history));
    assert_eq!(
        user_texts(&ui_history.history),
        vec!["cold prompt one".to_string()]
    );
    reopened_again.shutdown_and_wait().await.unwrap();
}

#[tokio::test]
async fn imported_long_session_with_multiple_compact_boundaries_rewinds_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.path().to_string_lossy().into_owned()),
        archive_dir: None,
    });
    let imported = |message: Value| ExternalImportMessage {
        origin: runtime_codec::decode_text(
            &json!({"messageId": message["uuid"]}).to_string().into(),
        )
        .unwrap(),
        message: runtime_codec::decode_text(&message.to_string().into()).unwrap(),
    };
    let user = |id: &str| {
        imported(json!({"type":"user", "uuid":id, "content":[{"type":"text", "text":id}]}))
    };
    let summary = |id: &str| imported(json!({"type":"compact_boundary", "uuid":id, "summary":id}));

    let id = "88dc1a02-5725-4269-be62-0fbfb186c899";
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
            user("turn-1"),
            user("turn-2"),
            summary("boundary-1"),
            user("turn-3"),
            summary("boundary-2"),
            user("turn-4"),
        ],
        receipt: runtime_codec::decode_text(&r#"{"messageCount":6}"#.into()).unwrap(),
    };
    store.import_external_session(import).await.unwrap();

    // Append a rollback of 2 turns (turn-4 and turn-3, crossing boundary-2 while keeping boundary-1).
    let resumed = store.resume_runtime_for_write(id).await.unwrap();
    assert_eq!(resumed.resume.user_turn_boundaries.len(), 4);
    resumed
        .rollout
        .append_rollback(RollbackRecord { num_turns: 2 })
        .await;
    resumed.rollout.shutdown().await.unwrap();

    let after_first_rb = store.resume(id).await.unwrap();
    assert!(has_compact_boundary(&after_first_rb.messages));
    assert_eq!(user_texts(&after_first_rb.messages), Vec::<String>::new());

    // Append one more rollback of 1 turn (turn-2, crossing boundary-1 back to raw turn-1).
    let resumed2 = store.resume_runtime_for_write(id).await.unwrap();
    assert_eq!(resumed2.resume.user_turn_boundaries.len(), 2);
    resumed2
        .rollout
        .append_rollback(RollbackRecord { num_turns: 1 })
        .await;
    resumed2.rollout.shutdown().await.unwrap();

    let after_second_rb = store.resume(id).await.unwrap();
    assert!(!has_compact_boundary(&after_second_rb.messages));
    assert_eq!(
        user_texts(&after_second_rb.messages),
        vec!["turn-1".to_string()]
    );
}
