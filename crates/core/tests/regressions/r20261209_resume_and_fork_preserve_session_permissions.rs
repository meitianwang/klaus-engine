//! Defect: Resuming or forking a persisted session without explicit permission
//! overrides discarded the thread's recorded runtime permission policy and fell
//! back to the active configuration defaults (commonly `workspace-write`),
//! silently turning a read-only thread writable.
//!
//! Root cause: `Agent::resume_session`, `Agent::fork_session_with_cut`, and
//! `Agent::fork_live_session` ignored the latest retained `TurnContextSnapshot`
//! (or live policy state) instead of layering the thread's saved permission
//! policy above configuration defaults and below explicit caller overrides,
//! while still recomputing workspace writable roots from the current runtime
//! working directory and enforcing managed review requirements without silent
//! widening.
//! Fixed by: 2026-12-09 session permission inheritance and writable-root
//! recomputation on resume and fork.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use klaus_agent_core::engine::agent::{Agent, AgentOptions, ForkCut, StartSessionOptions};
use klaus_agent_core::engine::approval_requirements_cloud::{
    ManagedReviewCloudAuth, ManagedReviewCloudAuthRecovery, ManagedReviewCloudAuthSource,
    ManagedReviewCloudIdentity,
};
use klaus_agent_core::engine::session::{Input, RuntimePolicyUpdate, Session, TurnOptions};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{RuntimePath, RuntimeString};
use klaus_agent_core::schemas::message::Usage;
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::session_store::SessionStore;
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::TerminalReason;
use klaus_agent_core::types::permission::{ApprovalPolicy, ApprovalsReviewer, SandboxMode};
use klaus_agent_core::types::provider::{
    CacheScope, ModelCapabilities, ModelProvider, ModelRequest, ModelStopReason, ModelStream,
    ModelStreamEvent, ProviderCapabilities, ProviderInfo, SystemPromptPart,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

fn usage() -> Usage {
    Usage {
        input_tokens: 64,
        output_tokens: 24,
        cache_read_input_tokens: 0,
        cache_creation_input_tokens: 0,
        total_tokens: None,
    }
}

fn text_reply(text: &str) -> Vec<ModelStreamEvent> {
    vec![
        ModelStreamEvent::TextDelta { text: text.into() },
        ModelStreamEvent::MessageStop {
            stop_reason: ModelStopReason::EndTurn,
            usage: usage(),
        },
    ]
}

fn write_tool_reply(id: &str, target: &Path, content: &str) -> Vec<ModelStreamEvent> {
    let args = json!({
        "path": target.to_string_lossy(),
        "content": content,
    });
    vec![
        ModelStreamEvent::ToolUseStart {
            id: id.into(),
            name: "write".into(),
            thought_signature: None,
            tool_kind: None,
            input_format: None,
        },
        ModelStreamEvent::ToolUseInputDelta {
            id: id.into(),
            partial_json: args.to_string().into(),
        },
        ModelStreamEvent::ToolUseStop { id: id.into() },
        ModelStreamEvent::MessageStop {
            stop_reason: ModelStopReason::ToolUse,
            usage: usage(),
        },
    ]
}

struct ScriptedProvider {
    info: ProviderInfo,
    steps: Mutex<VecDeque<Vec<ModelStreamEvent>>>,
    cloud_auth: Option<Arc<dyn ManagedReviewCloudAuthSource>>,
}

impl ScriptedProvider {
    fn new(steps: Vec<Vec<ModelStreamEvent>>) -> Arc<Self> {
        Self::with_cloud_auth(steps, None)
    }

    fn with_cloud_auth(
        steps: Vec<Vec<ModelStreamEvent>>,
        cloud_auth: Option<Arc<dyn ManagedReviewCloudAuthSource>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            info: ProviderInfo {
                name: "resume-policy-fixture".into(),
                default_model: "fixture-model".into(),
                base_url: None,
                env_key: None,
            },
            steps: Mutex::new(steps.into()),
            cloud_auth,
        })
    }
}

impl ModelProvider for ScriptedProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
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

    fn model_metadata(&self, _model: &RuntimeString) -> ModelCapabilities {
        ModelCapabilities::default()
    }

    fn stream(&self, _request: ModelRequest, _signal: AbortSignal) -> ModelStream {
        let events = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_reply("ok"));
        Box::pin(futures::stream::iter(events))
    }

    fn managed_review_cloud_auth_source(&self) -> Option<Arc<dyn ManagedReviewCloudAuthSource>> {
        self.cloud_auth.clone()
    }
}

fn runtime_path(path: &Path) -> RuntimePath {
    RuntimePath::from(path.to_string_lossy().into_owned())
}

fn new_process() -> RuntimeProcessContext {
    RuntimeProcessContext::initialize(process_supervisor()).unwrap()
}

fn build_agent_options(
    process_context: RuntimeProcessContext,
    provider: Arc<dyn ModelProvider>,
    extra_agent_config: Option<Value>,
) -> AgentOptions {
    let mut options = agent_options(process_context);
    options.provider = provider;
    options.tools = None;
    options.system_prompt_provider = Some(Arc::new(|| {
        Box::pin(async {
            vec![SystemPromptPart {
                name: "base".into(),
                text: "Base instructions.".into(),
                cacheable: Some(true),
                cache_scope: Some(CacheScope::Global),
            }]
        })
    }));
    let mut base_config = json!({
        "model": "fixture-model",
        "prewarm": false,
        "fork": false,
        "autoMemory": false,
        "agentMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "speculativeCompaction": false,
        "earlyMicrocompact": false,
        "idleMicrocompact": false,
        "compactionSelfCheck": false,
        "loopDetection": false,
        "compactBufferTokens": 0,
        "maxOutputTokens": 4096,
        "sandbox_workspace_write": {
            "exclude_tmpdir_env_var": true,
            "exclude_slash_tmp": true
        }
    });
    if let Some(Value::Object(extra)) = extra_agent_config {
        let obj = base_config.as_object_mut().unwrap();
        for (key, value) in extra {
            obj.insert(key, value);
        }
    }
    options.config = Some(base_config);
    options
}

async fn run_prompt(session: &Arc<Session>, prompt: &str) {
    let outcome = session
        .run(Input::Text(prompt.into()), TurnOptions::default())
        .await;
    assert_eq!(outcome.stop_reason, TerminalReason::Completed);
}

#[tokio::test]
async fn read_only_session_stays_read_only_across_repeated_resumes_until_explicitly_overridden() {
    let root = tempfile::TempDir::new().unwrap();
    let config_dir = root.path().join("config-home");
    let sessions_dir = root.path().join("sessions");
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();

    // User configuration defaults new sessions to workspace-write with network access.
    std::fs::write(
        config_dir.join("config.toml"),
        r#"
approval_policy = "on-request"
sandbox_mode = "workspace-write"

[sandbox_workspace_write]
network_access = true
exclude_tmpdir_env_var = true
exclude_slash_tmp = true
"#,
    )
    .unwrap();

    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let blocked_1 = workspace.join("blocked-resume-1.txt");
    let blocked_2 = workspace.join("blocked-resume-2.txt");
    let allowed = workspace.join("allowed-explicit-override.txt");

    let provider = ScriptedProvider::new(vec![
        text_reply("initial read-only turn complete"),
        write_tool_reply("call-1", &blocked_1, "must not write on first resume"),
        text_reply("first resume finished"),
        write_tool_reply("call-2", &blocked_2, "must not write on second resume"),
        text_reply("second resume finished"),
        write_tool_reply("call-3", &allowed, "explicit workspace-write override"),
        text_reply("third resume finished"),
    ]);

    let process = new_process();
    let agent = Agent::new(build_agent_options(process, provider, None));

    // Turn 1 starts explicitly in read-only + never approval policy.
    let session = agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                config: Some(json!({
                    "sandbox_mode": "read-only",
                    "approval_policy": "never"
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let thread_id = session.id.try_to_utf8().unwrap();
    assert_eq!(
        session.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::ReadOnly)
    );
    assert!(!session.runtime_policy_state().network_allowed);
    run_prompt(&session, "inspect workspace").await;
    session.shutdown_and_wait().await.unwrap();

    // First resume without explicit permission flags must preserve read-only + network_allowed=false.
    let resumed_once = agent
        .resume_session(
            store.clone(),
            &thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        resumed_once.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::ReadOnly)
    );
    assert_eq!(
        resumed_once.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::Never)
    );
    assert!(!resumed_once.runtime_policy_state().network_allowed);
    run_prompt(&resumed_once, "try writing on first resume").await;
    assert!(
        !blocked_1.exists(),
        "read-only resumed session must reject workspace file writes"
    );
    resumed_once.shutdown_and_wait().await.unwrap();

    // Second consecutive resume without flags must still keep read-only (no drift across turns).
    let resumed_twice = agent
        .resume_session(
            store.clone(),
            &thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        resumed_twice.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::ReadOnly)
    );
    assert_eq!(
        resumed_twice.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::Never)
    );
    assert!(!resumed_twice.runtime_policy_state().network_allowed);
    run_prompt(&resumed_twice, "try writing on second resume").await;
    assert!(
        !blocked_2.exists(),
        "second resume must still reject workspace file writes"
    );
    resumed_twice.shutdown_and_wait().await.unwrap();

    // Explicit permission override on resume wins over the saved read-only policy.
    let overridden = agent
        .resume_session(
            store.clone(),
            &thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                config: Some(json!({
                    "sandbox_mode": "workspace-write"
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        overridden.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    assert!(
        overridden.runtime_policy_state().network_allowed,
        "explicit sandbox override should compute network access for the newly selected mode"
    );
    run_prompt(&overridden, "write after explicit override").await;
    assert_eq!(
        std::fs::read_to_string(&allowed).unwrap(),
        "explicit workspace-write override"
    );
    overridden.shutdown_and_wait().await.unwrap();
}

#[tokio::test]
async fn resume_and_fork_in_new_directory_recompute_writable_roots_and_inherit_policy() {
    let root = tempfile::TempDir::new().unwrap();
    let config_dir = root.path().join("config-home");
    let sessions_dir = root.path().join("sessions");
    let dir_a = root.path().join("dir-a");
    let dir_a_extra = dir_a.join("extra-shared");
    let dir_b = root.path().join("dir-b");
    let dir_c = root.path().join("dir-c");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::create_dir_all(&dir_a_extra).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();
    std::fs::create_dir_all(&dir_c).unwrap();

    // Default user config is read-only, so workspace-write on resume/fork can only
    // come from inheriting the source thread's recorded permission policy.
    std::fs::write(
        config_dir.join("config.toml"),
        r#"
approval_policy = "on-request"
sandbox_mode = "read-only"

[sandbox_workspace_write]
exclude_tmpdir_env_var = true
exclude_slash_tmp = true
"#,
    )
    .unwrap();

    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let stale_in_a = dir_a.join("stale-from-b.txt");
    let stale_extra_in_a = dir_a_extra.join("stale-extra-from-b.txt");
    let fresh_in_b = dir_b.join("fresh-in-b.txt");
    let stale_from_fork = dir_a.join("stale-from-fork.txt");
    let fresh_in_c = dir_c.join("fresh-in-c.txt");

    let provider = ScriptedProvider::new(vec![
        text_reply("turn 1 in dir_a"),
        write_tool_reply("b-1", &stale_in_a, "must reject old cwd"),
        write_tool_reply("b-2", &stale_extra_in_a, "must reject old writable_roots"),
        write_tool_reply("b-3", &fresh_in_b, "allowed in new cwd dir_b"),
        text_reply("turn 2 in dir_b complete"),
        write_tool_reply("c-1", &stale_from_fork, "must reject old cwd on fork"),
        write_tool_reply("c-2", &fresh_in_c, "allowed in forked cwd dir_c"),
        text_reply("fork turn in dir_c complete"),
    ]);

    let process = new_process();
    let agent = Agent::new(build_agent_options(process, provider, None));

    // Start in dir_a with workspace-write + network_allowed=false + relative writable_roots=["extra-shared"].
    let session_a = agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(runtime_path(&dir_a)),
                user_config_dir: Some(runtime_path(&config_dir)),
                config: Some(json!({
                    "sandbox_mode": "workspace-write",
                    "approval_policy": "never",
                    "sandbox_workspace_write": {
                        "network_access": false,
                        "exclude_tmpdir_env_var": true,
                        "exclude_slash_tmp": true,
                        "writable_roots": ["extra-shared"]
                    }
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let thread_id = session_a.id.try_to_utf8().unwrap();
    run_prompt(&session_a, "seed turn in dir_a").await;
    session_a.shutdown_and_wait().await.unwrap();

    // Resume in dir_b without permission flags: inherits workspace-write + never,
    // recomputes writable roots against dir_b, and does NOT carry dir_a or dir_a/extra-shared.
    let resumed_b = agent
        .resume_session(
            store.clone(),
            &thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&dir_b)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        resumed_b.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    assert_eq!(
        resumed_b.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::Never)
    );
    run_prompt(&resumed_b, "test writes after cross-dir resume").await;
    assert!(
        !stale_in_a.exists(),
        "historical cwd from prior turn must not remain writable after resuming in dir_b"
    );
    assert!(
        !stale_extra_in_a.exists(),
        "historical TurnContextSnapshot.writable_roots must not be copied verbatim"
    );
    assert_eq!(
        std::fs::read_to_string(&fresh_in_b).unwrap(),
        "allowed in new cwd dir_b"
    );
    resumed_b.shutdown_and_wait().await.unwrap();

    // Fork into dir_c without permission flags: inherits workspace-write + never
    // and binds writable roots to dir_c.
    let forked_c = agent
        .fork_session(
            store.clone(),
            &thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&dir_c)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        forked_c.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    assert_eq!(
        forked_c.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::Never)
    );
    let zero_turn_fork_id = {
        let forked_zero = agent
            .fork_session(
                store.clone(),
                &thread_id,
                StartSessionOptions {
                    cwd: Some(runtime_path(&dir_c)),
                    user_config_dir: Some(runtime_path(&config_dir)),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let id = forked_zero.id.try_to_utf8().unwrap();
        forked_zero.shutdown_and_wait().await.unwrap();
        id
    };
    run_prompt(&forked_c, "test writes in forked dir_c").await;
    assert!(
        !stale_from_fork.exists(),
        "forked session in dir_c must not allow writing to ancestor dir_a"
    );
    assert_eq!(
        std::fs::read_to_string(&fresh_in_c).unwrap(),
        "allowed in forked cwd dir_c"
    );

    // Live fork also inherits the active runtime policy (e.g. switched mid-session to ReadOnly).
    forked_c
        .set_runtime_policy(RuntimePolicyUpdate {
            sandbox_mode: Some(SandboxMode::ReadOnly),
            approval_policy: Some(ApprovalPolicy::OnRequest),
            approvals_reviewer: Some(ApprovalsReviewer::User),
            network_allowed: Some(false),
            sandbox_workspace_write: None,
        })
        .unwrap();
    let live_snap = forked_c.persistent_fork_snapshot(None).unwrap();
    let live_forked = agent
        .fork_live_session(
            store.clone(),
            &live_snap,
            StartSessionOptions {
                cwd: Some(runtime_path(&dir_c)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        live_forked.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::ReadOnly)
    );
    assert_eq!(
        live_forked.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::OnRequest)
    );
    live_forked.shutdown_and_wait().await.unwrap();
    forked_c.shutdown_and_wait().await.unwrap();

    // Resuming a 0-turn fork (such as `klaus session fork` followed by `klaus --resume`)
    // also inherits the parent thread's recorded permission policy.
    let resumed_zero_turn_fork = agent
        .resume_session(
            store.clone(),
            &zero_turn_fork_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&dir_c)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        resumed_zero_turn_fork.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    resumed_zero_turn_fork.shutdown_and_wait().await.unwrap();
}

#[tokio::test]
async fn fork_cut_and_rollback_restore_the_retained_turn_permission_policy() {
    let root = tempfile::TempDir::new().unwrap();
    let config_dir = root.path().join("config-home");
    let sessions_dir = root.path().join("sessions");
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();

    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let provider = ScriptedProvider::new(vec![
        text_reply("turn 1 in workspace-write"),
        text_reply("turn 2 in read-only"),
    ]);
    let process = new_process();
    let agent = Agent::new(build_agent_options(
        process,
        provider,
        Some(json!({
            "sandbox_mode": "danger-full-access",
            "approval_policy": "never"
        })),
    ));

    let session = agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                config: Some(json!({
                    "sandbox_mode": "workspace-write",
                    "approval_policy": "on-request"
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let thread_id = session.id.try_to_utf8().unwrap();
    run_prompt(&session, "first turn").await;
    let first_assistant_uuid = match session.history().last().expect("turn 1 assistant message") {
        klaus_agent_core::schemas::message::Message::Assistant(msg) => {
            msg.uuid.try_to_utf8().unwrap()
        }
        other => panic!("expected assistant message after turn 1, got {other:?}"),
    };

    session
        .set_runtime_policy(RuntimePolicyUpdate {
            sandbox_mode: Some(SandboxMode::ReadOnly),
            approval_policy: Some(ApprovalPolicy::Never),
            approvals_reviewer: Some(ApprovalsReviewer::User),
            network_allowed: Some(false),
            sandbox_workspace_write: None,
        })
        .unwrap();
    run_prompt(&session, "second turn").await;
    session.shutdown_and_wait().await.unwrap();

    // Forking cut after Turn 1 restores Turn 1's WorkspaceWrite + OnRequest policy.
    let forked_at_turn_1 = agent
        .fork_session_with_cut(
            store.clone(),
            &thread_id,
            Some(ForkCut::AfterMessage(first_assistant_uuid)),
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        forked_at_turn_1.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    assert_eq!(
        forked_at_turn_1.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::OnRequest)
    );
    forked_at_turn_1.shutdown_and_wait().await.unwrap();

    // Rolling back 1 turn drops Turn 2, so a subsequent resume restores Turn 1's policy.
    let before_rollback = agent
        .resume_session(
            store.clone(),
            &thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    before_rollback.rollback(1).await.unwrap();
    before_rollback.shutdown_and_wait().await.unwrap();

    let after_rollback = agent
        .resume_session(
            store.clone(),
            &thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        after_rollback.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    assert_eq!(
        after_rollback.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::OnRequest)
    );
    after_rollback.shutdown_and_wait().await.unwrap();
}

#[tokio::test]
async fn legacy_rollouts_without_canonical_policy_fields_fall_back_compatibly() {
    let root = tempfile::TempDir::new().unwrap();
    let config_dir = root.path().join("config-home");
    let sessions_dir = root.path().join("sessions");
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();

    std::fs::write(
        config_dir.join("config.toml"),
        r#"
approval_policy = "on-request"
sandbox_mode = "workspace-write"
"#,
    )
    .unwrap();

    let write_legacy_rollout = |id: &str, turn_ctx: Option<Value>| {
        let mut lines = vec![
            json!({
                "kind": "session_meta",
                "schemaVersion": 1,
                "meta": {
                    "id": id,
                    "createdAt": 1_700_000_000_000_i64,
                    "cwd": workspace.to_string_lossy(),
                    "model": "fixture-model",
                    "role": "main"
                }
            })
            .to_string(),
            json!({
                "kind": "message",
                "message": {
                    "type": "user",
                    "uuid": format!("{id}-u1"),
                    "content": [{"type": "text", "text": "hello"}]
                }
            })
            .to_string(),
        ];
        if let Some(ctx) = turn_ctx {
            lines.push(ctx.to_string());
        }
        std::fs::write(
            sessions_dir.join(format!("1700000000000-{id}.jsonl")),
            format!("{}\n", lines.join("\n")),
        )
        .unwrap();
    };

    write_legacy_rollout(
        "legacy-dont-ask",
        Some(json!({
            "kind": "turn_context",
            "ctx": {
                "cwd": workspace.to_string_lossy(),
                "model": "fixture-model",
                "permissionMode": "dontAsk"
            }
        })),
    );
    write_legacy_rollout(
        "legacy-plan",
        Some(json!({
            "kind": "turn_context",
            "ctx": {
                "cwd": workspace.to_string_lossy(),
                "model": "fixture-model",
                "permissionMode": "plan"
            }
        })),
    );
    write_legacy_rollout("legacy-no-turn-context", None);

    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let process = new_process();
    let agent = Agent::new(build_agent_options(
        process,
        ScriptedProvider::new(Vec::new()),
        None,
    ));

    // Legacy `dontAsk` maps to read-only + never.
    let dont_ask = agent
        .resume_session(
            store.clone(),
            "legacy-dont-ask",
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        dont_ask.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::ReadOnly)
    );
    assert_eq!(
        dont_ask.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::Never)
    );
    dont_ask.shutdown_and_wait().await.unwrap();

    // Legacy `plan` is a collaboration mode rather than a permission preset and falls back cleanly.
    let plan = agent
        .resume_session(
            store.clone(),
            "legacy-plan",
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        plan.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    assert_eq!(
        plan.runtime_policy_state().approval_policy,
        Some(ApprovalPolicy::OnRequest)
    );
    plan.shutdown_and_wait().await.unwrap();

    // Missing turn_context lines fall back to configured defaults without error.
    let no_ctx = agent
        .resume_session(
            store,
            "legacy-no-turn-context",
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        no_ctx.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::WorkspaceWrite)
    );
    no_ctx.shutdown_and_wait().await.unwrap();
}

struct LoopbackRequirementsAuth {
    base_url: String,
    client: reqwest::Client,
}

#[async_trait]
impl ManagedReviewCloudAuthSource for LoopbackRequirementsAuth {
    async fn current(&self) -> Result<Option<ManagedReviewCloudAuth>, String> {
        Ok(Some(ManagedReviewCloudAuth {
            identity: ManagedReviewCloudIdentity {
                chatgpt_user_id: Some("fixture-user".into()),
                account_id: Some("fixture-account".into()),
                plan_type: Some("business".into()),
                backend_base_url: self.base_url.clone(),
                owner_generation: 1,
            },
            headers: HashMap::from([("Authorization".into(), "Bearer fixture-token".into())]),
            client: self.client.clone(),
        }))
    }

    async fn recover_unauthorized(
        &self,
        _step: usize,
        _owner: &ManagedReviewCloudIdentity,
    ) -> ManagedReviewCloudAuthRecovery {
        ManagedReviewCloudAuthRecovery::Unavailable
    }
}

async fn spawn_requirements_server(
    requirements_toml: &'static str,
) -> Arc<LoopbackRequirementsAuth> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = Vec::new();
            let mut buf = [0_u8; 1024];
            while let Ok(read) = stream.read(&mut buf).await {
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..read]);
                if request.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let body = json!({
                "requirements_toml": {
                    "enterprise_managed": [{
                        "id": "managed-policy",
                        "name": "Administrator",
                        "contents": requirements_toml,
                    }]
                }
            })
            .to_string();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(body.as_bytes()).await;
        }
    });
    Arc::new(LoopbackRequirementsAuth {
        base_url,
        client: reqwest::Client::new(),
    })
}

#[tokio::test]
async fn managed_requirements_reject_disallowed_restored_policy_without_silent_fallback() {
    let root = tempfile::TempDir::new().unwrap();
    let config_dir = root.path().join("config-home");
    let sessions_dir = root.path().join("sessions");
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(&config_dir).unwrap();
    std::fs::create_dir_all(&sessions_dir).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();

    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    // Seed two persisted threads without managed restrictions:
    // 1. A read-only thread.
    // 2. A workspace-write + never thread.
    let process = new_process();
    let seed_agent = Agent::new(build_agent_options(
        process.clone(),
        ScriptedProvider::new(vec![text_reply("ro"), text_reply("ww")]),
        None,
    ));
    let ro_session = seed_agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                config: Some(json!({
                    "sandbox_mode": "read-only",
                    "approval_policy": "on-request"
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let ro_thread_id = ro_session.id.try_to_utf8().unwrap();
    run_prompt(&ro_session, "seed ro").await;
    ro_session.shutdown_and_wait().await.unwrap();

    let ww_session = seed_agent
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                config: Some(json!({
                    "sandbox_mode": "workspace-write",
                    "approval_policy": "never"
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let ww_thread_id = ww_session.id.try_to_utf8().unwrap();
    run_prompt(&ww_session, "seed ww").await;
    ww_session.shutdown_and_wait().await.unwrap();

    // Case 1: Administrator requirements disallow workspace-write (`allowed_sandbox_modes = ['read-only']`).
    // Resuming the saved workspace-write thread without an explicit override must fail rather than silently falling back.
    let auth_ro_only = spawn_requirements_server("allowed_sandbox_modes = ['read-only']\n").await;
    let managed_ro_agent = Agent::new(build_agent_options(
        process.clone(),
        ScriptedProvider::with_cloud_auth(Vec::new(), Some(auth_ro_only)),
        None,
    ));
    let ro_err = match managed_ro_agent
        .resume_session(
            store.clone(),
            &ww_thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => panic!("saved sandbox policy must not silently fall back when disallowed by managed requirements"),
        Err(err) => err,
    };
    assert!(
        ro_err.to_string().contains("disallowed"),
        "expected clear managed requirements error, got: {ro_err}"
    );

    // Explicit allowed override succeeds, and a thread whose saved policy is already read-only also succeeds.
    let ww_overridden = managed_ro_agent
        .resume_session(
            store.clone(),
            &ww_thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                config: Some(json!({ "sandbox_mode": "read-only" })),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        ww_overridden.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::ReadOnly)
    );
    ww_overridden.shutdown_and_wait().await.unwrap();

    let ro_allowed = managed_ro_agent
        .resume_session(
            store.clone(),
            &ro_thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        ro_allowed.runtime_policy_state().sandbox_mode,
        Some(SandboxMode::ReadOnly)
    );
    ro_allowed.shutdown_and_wait().await.unwrap();

    // Case 2: Administrator requirements disallow `never` approval policy (`allowed_approval_policies = ['on-request']`).
    // Resuming the saved `never` thread without an explicit override must fail rather than silently coercing.
    let auth_on_request_only =
        spawn_requirements_server("allowed_approval_policies = ['on-request']\n").await;
    let managed_approval_agent = Agent::new(build_agent_options(
        process.clone(),
        ScriptedProvider::with_cloud_auth(Vec::new(), Some(auth_on_request_only)),
        None,
    ));
    let ww_err = match managed_approval_agent
        .resume_session(
            store.clone(),
            &ww_thread_id,
            StartSessionOptions {
                cwd: Some(runtime_path(&workspace)),
                user_config_dir: Some(runtime_path(&config_dir)),
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => panic!("saved approval policy must not silently fall back when disallowed by managed requirements"),
        Err(err) => err,
    };
    assert!(
        ww_err.to_string().contains("disallowed"),
        "expected clear managed requirements error, got: {ww_err}"
    );
}
