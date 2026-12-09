//! Defect: resuming or forking a session that previously used `REPL`, restarting
//! a crashed REPL runtime, Switching worktrees, or delegating to in-process
//! subagents either silently lost JS state without informing the model or
//! shared a single mutable REPL handle between parent and child scopes.
//! Root cause: `ReplTool` held a single process-lifetime session handle cloned
//! into child tool lists, worktree transitions only flipped `Session.cwd`, and
//! resume/fork/respawn paths emitted no tool-result notice on the first `REPL`
//! call in the fresh JS context.
//! Work item: 20261209 session-scoped REPL lifecycle controller, one-shot reset
//! notices, worktree state cleanup, subagent scope isolation, and updated tool
//! copy.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::code_mode::remote_session::ProcessOwnedCodeModeSessionProvider;
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::engine::BUILTIN_AGENTS;
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimeString;
use klaus_agent_core::schemas::content::OutputBlock;
use klaus_agent_core::schemas::message::{Message, Usage};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::tools::builtins::read::create_read_tool;
use klaus_agent_core::tools::builtins::repl::create_repl_tool;
use klaus_agent_core::tools::builtins::task::{create_task_tool, TaskToolOptions};
use klaus_agent_core::tools::builtins::worktree_tools::{
    create_enter_worktree_tool, create_exit_worktree_tool,
};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo, SystemPromptPart,
};
use klaus_agent_core::types::tool::Tool;
use serde_json::{json, Value};

const MODEL_ID: &str = "repl-lifecycle-regression-model";

#[derive(Clone)]
enum ScriptedStep {
    Tool {
        id: &'static str,
        name: &'static str,
        args: Value,
    },
    Text(&'static str),
}

struct ScriptedProvider {
    info: ProviderInfo,
    compacting: AtomicBool,
    parent_steps: Mutex<VecDeque<ScriptedStep>>,
    child_steps: Mutex<VecDeque<ScriptedStep>>,
    recorded_tool_results: Mutex<Vec<(bool, String, String)>>,
}

impl ScriptedProvider {
    fn new(parent_steps: Vec<ScriptedStep>, child_steps: Vec<ScriptedStep>) -> Arc<Self> {
        Arc::new(Self {
            info: ProviderInfo {
                name: MODEL_ID.into(),
                base_url: None,
                env_key: None,
                default_model: MODEL_ID.into(),
            },
            compacting: AtomicBool::new(false),
            parent_steps: Mutex::new(parent_steps.into()),
            child_steps: Mutex::new(child_steps.into()),
            recorded_tool_results: Mutex::new(Vec::new()),
        })
    }

    fn set_compacting(&self, active: bool) {
        self.compacting.store(active, Ordering::Release);
    }

    fn take_results(&self) -> Vec<(bool, String, String)> {
        std::mem::take(&mut *self.recorded_tool_results.lock().unwrap())
    }
}

fn latest_tool_result(messages: &[Message]) -> Option<(String, String)> {
    messages.iter().rev().find_map(|message| match message {
        Message::ToolResult(result) => {
            let text = result
                .content
                .iter()
                .filter_map(|block| match block {
                    OutputBlock::Text(t) => t.text.try_to_utf8().ok(),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            Some((result.tool_use_id.try_to_utf8().unwrap_or_default(), text))
        }
        _ => None,
    })
}

impl ModelProvider for ScriptedProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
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
        let is_child = request
            .system
            .iter()
            .any(|part| part.name == "agent:general-purpose");
        let compacting = self.compacting.load(Ordering::Acquire);
        if !compacting {
            if let Some((call_id, output)) = latest_tool_result(&request.messages) {
                self.recorded_tool_results
                    .lock()
                    .unwrap()
                    .push((is_child, call_id, output));
            }
        }

        let mut events = vec![ModelStreamEvent::MessageStart {
            model: MODEL_ID.into(),
        }];
        let stop_reason = if compacting {
            events.push(ModelStreamEvent::TextDelta {
                text: "<summary>Compacted earlier REPL work cleanly.</summary>".into(),
            });
            ModelStopReason::EndTurn
        } else {
            let step = if is_child {
                self.child_steps.lock().unwrap().pop_front()
            } else {
                self.parent_steps.lock().unwrap().pop_front()
            }
            .unwrap_or(ScriptedStep::Text("done"));

            match step {
                ScriptedStep::Tool { id, name, args } => {
                    events.extend([
                        ModelStreamEvent::ToolUseStart {
                            id: id.into(),
                            name: name.into(),
                            thought_signature: None,
                            tool_kind: None,
                            input_format: None,
                        },
                        ModelStreamEvent::ToolUseInputDelta {
                            id: id.into(),
                            partial_json: args.to_string().into(),
                        },
                        ModelStreamEvent::ToolUseStop { id: id.into() },
                    ]);
                    ModelStopReason::ToolUse
                }
                ScriptedStep::Text(text) => {
                    events.push(ModelStreamEvent::TextDelta { text: text.into() });
                    ModelStopReason::EndTurn
                }
            }
        };

        events.push(ModelStreamEvent::MessageStop {
            stop_reason,
            usage: Usage {
                input_tokens: 16,
                output_tokens: 4,
                cache_read_input_tokens: 0,
                cache_creation_input_tokens: 0,
                total_tokens: None,
            },
        });
        Box::pin(futures::stream::iter(events))
    }
}

fn store(root: &Path) -> Arc<JsonlSessionStore> {
    Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(root.join("sessions").to_string_lossy().into_owned()),
        archive_dir: None,
    }))
}

fn build_agent(
    process: RuntimeProcessContext,
    provider: Arc<ScriptedProvider>,
    cwd: &Path,
    tools: Vec<Arc<dyn Tool>>,
) -> Agent {
    let mut options =
        super::r7c876d49_spec_restores_latest_permission_policy::agent_options(process);
    options.provider = provider;
    options.cwd = Some(cwd.to_string_lossy().into_owned());
    options.system_prompt_provider = Some(Arc::new(|| {
        Box::pin(async {
            vec![SystemPromptPart {
                name: "fixture-base".into(),
                text: "Execute the requested REPL operations.".into(),
                cacheable: Some(true),
                cache_scope: None,
            }]
        })
    }));
    options
        .config
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .extend(
            json!({
                "model": MODEL_ID,
                "prewarm": false,
                "swarm": false,
                "autoMemory": false,
                "agentMemory": false,
                "memoryRecall": false,
                "goal": false,
                "forwardSubagentText": false
            })
            .as_object()
            .unwrap()
            .clone(),
        );
    options.tools = Some(tools);
    options.agents = Some(vec![BUILTIN_AGENTS
        .iter()
        .find(|agent| agent.name == "general-purpose")
        .unwrap()
        .clone()]);
    options.include_default_agents = Some(false);
    Agent::new(options)
}

fn session_opts(id: &str, cwd: &Path, cfg_dir: &Path) -> StartSessionOptions {
    StartSessionOptions {
        id: Some(id.into()),
        cwd: Some(cwd.to_string_lossy().into_owned().into()),
        user_config_dir: Some(cfg_dir.to_string_lossy().into_owned().into()),
        ..Default::default()
    }
}

fn result_for<'a>(results: &'a [(bool, String, String)], call_id: &str) -> &'a str {
    results
        .iter()
        .find_map(|(_, id, text)| (id == call_id).then_some(text.as_str()))
        .unwrap_or_else(|| panic!("missing recorded tool result for {call_id}: {results:?}"))
}

fn run_git(repo: &Path, args: &[&str]) {
    let output = Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .expect("git runs");
    assert!(
        output.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_session_emits_repl_reset_notice_once_including_after_compaction_while_fresh_and_unused_stay_quiet(
) {
    let root = tempfile::tempdir().unwrap();
    let sample_file = root.path().join("sample.txt");
    std::fs::write(&sample_file, "hello\n").unwrap();

    let supervisor = super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor();
    let process = RuntimeProcessContext::initialize(supervisor).unwrap();
    let disk = store(root.path());

    // 1. A session that never called REPL before resume must NOT emit a reset
    //    notice on its first post-resume REPL call.
    let provider_unused = ScriptedProvider::new(
        vec![
            ScriptedStep::Tool {
                id: "read-before-resume",
                name: "read",
                args: json!({ "path": sample_file.to_string_lossy() }),
            },
            ScriptedStep::Text("read done"),
            ScriptedStep::Tool {
                id: "repl-first-after-unused-resume",
                name: "REPL",
                args: json!({ "code": "const freshAfterResume = 19; freshAfterResume" }),
            },
            ScriptedStep::Text("repl done"),
        ],
        Vec::new(),
    );
    let agent_unused = build_agent(
        process.clone(),
        provider_unused.clone(),
        root.path(),
        vec![
            create_repl_tool(Arc::new(
                ProcessOwnedCodeModeSessionProvider::with_host_program(
                    process.clone(),
                    PathBuf::from("/nonexistent/klaus-code-mode-host"),
                ),
            )),
            create_read_tool(),
        ],
    );
    let s_unused = agent_unused
        .open_session(
            disk.clone(),
            session_opts("thread-unused", root.path(), root.path()),
        )
        .await
        .unwrap();
    assert!(s_unused
        .run(Input::Text("read file".into()), TurnOptions::default())
        .await
        .error
        .is_none());
    s_unused.shutdown_and_wait().await.unwrap();

    let s_unused_resumed = agent_unused
        .resume_session(
            disk.clone(),
            "thread-unused",
            StartSessionOptions {
                user_config_dir: Some(root.path().to_string_lossy().into_owned().into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(s_unused_resumed
        .run(Input::Text("use repl".into()), TurnOptions::default())
        .await
        .error
        .is_none());
    s_unused_resumed.shutdown_and_wait().await.unwrap();
    let unused_results = provider_unused.take_results();
    assert_eq!(
        result_for(&unused_results, "repl-first-after-unused-resume"),
        "19"
    );

    // 2. A session that used REPL in an earlier turn — even when later
    //    compacted so the post-boundary message slice no longer contains the
    //    original REPL blocks — emits the reset notice ONCE on its first
    //    post-resume REPL call and stays quiet on the second call.
    let provider_used = ScriptedProvider::new(
        vec![
            ScriptedStep::Tool {
                id: "repl-initial-fresh",
                name: "REPL",
                args: json!({ "code": "const savedAcrossTurns = 77; savedAcrossTurns" }),
            },
            ScriptedStep::Text("established"),
            ScriptedStep::Tool {
                id: "repl-after-resume-1",
                name: "REPL",
                args: json!({ "code": "typeof savedAcrossTurns" }),
            },
            ScriptedStep::Tool {
                id: "repl-after-resume-2",
                name: "REPL",
                args: json!({ "code": "const savedAcrossTurns = 88; savedAcrossTurns" }),
            },
            ScriptedStep::Text("verified"),
        ],
        Vec::new(),
    );
    let agent_used = build_agent(
        process.clone(),
        provider_used.clone(),
        root.path(),
        vec![create_repl_tool(Arc::new(
            ProcessOwnedCodeModeSessionProvider::with_host_program(
                process.clone(),
                PathBuf::from("/nonexistent/klaus-code-mode-host"),
            ),
        ))],
    );
    let s_used = agent_used
        .open_session(
            disk.clone(),
            session_opts("thread-used-compacted", root.path(), root.path()),
        )
        .await
        .unwrap();
    assert!(s_used
        .run(Input::Text("init repl".into()), TurnOptions::default())
        .await
        .error
        .is_none());
    provider_used.set_compacting(true);
    s_used
        .compact(None)
        .await
        .expect("manual compaction succeeds");
    provider_used.set_compacting(false);
    s_used.shutdown_and_wait().await.unwrap();

    let s_resumed = agent_used
        .resume_session(
            disk.clone(),
            "thread-used-compacted",
            StartSessionOptions {
                user_config_dir: Some(root.path().to_string_lossy().into_owned().into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(s_resumed
        .run(
            Input::Text("check repl after resume".into()),
            TurnOptions::default()
        )
        .await
        .error
        .is_none());
    s_resumed.shutdown_and_wait().await.unwrap();

    let used_results = provider_used.take_results();
    assert_eq!(
        result_for(&used_results, "repl-initial-fresh"),
        "77",
        "brand-new session first REPL call must not report a reset"
    );
    assert_eq!(
        result_for(&used_results, "repl-after-resume-1"),
        "[Note: The REPL environment was reset on session resume; in-memory variables from earlier turns were not preserved.]\n\nundefined"
    );
    assert_eq!(
        result_for(&used_results, "repl-after-resume-2"),
        "88",
        "second REPL call after resume must not repeat the reset notice"
    );

    process.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_and_side_task_from_repl_session_notify_once_without_disturbing_live_parent_repl() {
    let root = tempfile::tempdir().unwrap();
    let supervisor = super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor();
    let process = RuntimeProcessContext::initialize(supervisor).unwrap();
    let disk = store(root.path());

    let provider = ScriptedProvider::new(
        vec![
            ScriptedStep::Tool {
                id: "parent-init",
                name: "REPL",
                args: json!({ "code": "globalThis.parentCounter = 500; globalThis.parentCounter" }),
            },
            ScriptedStep::Text("parent initialized"),
            ScriptedStep::Tool {
                id: "live-fork-1",
                name: "REPL",
                args: json!({ "code": "typeof globalThis.parentCounter" }),
            },
            ScriptedStep::Tool {
                id: "live-fork-2",
                name: "REPL",
                args: json!({ "code": "globalThis.parentCounter = 1; globalThis.parentCounter" }),
            },
            ScriptedStep::Text("live fork done"),
            ScriptedStep::Tool {
                id: "disk-fork-1",
                name: "REPL",
                args: json!({ "code": "typeof globalThis.parentCounter" }),
            },
            ScriptedStep::Text("disk fork done"),
            ScriptedStep::Tool {
                id: "side-task-1",
                name: "REPL",
                args: json!({ "code": "typeof globalThis.parentCounter" }),
            },
            ScriptedStep::Text("side task done"),
            ScriptedStep::Tool {
                id: "parent-still-alive",
                name: "REPL",
                args: json!({ "code": "globalThis.parentCounter + 1" }),
            },
            ScriptedStep::Text("parent intact"),
        ],
        Vec::new(),
    );
    let agent = build_agent(
        process.clone(),
        provider.clone(),
        root.path(),
        vec![create_repl_tool(Arc::new(
            ProcessOwnedCodeModeSessionProvider::with_host_program(
                process.clone(),
                PathBuf::from("/nonexistent/klaus-code-mode-host"),
            ),
        ))],
    );
    let parent = agent
        .open_session(
            disk.clone(),
            session_opts("thread-parent", root.path(), root.path()),
        )
        .await
        .unwrap();
    assert!(parent
        .run(
            Input::Text("seed parent repl".into()),
            TurnOptions::default()
        )
        .await
        .error
        .is_none());

    let live_fork_snap = parent.persistent_fork_snapshot(None).unwrap();
    let side_snap = parent.side_task_snapshot().unwrap();

    let live_fork = agent
        .fork_live_session(
            disk.clone(),
            &live_fork_snap,
            session_opts("thread-live-fork", root.path(), root.path()),
        )
        .await
        .unwrap();
    assert!(live_fork
        .run(Input::Text("run live fork".into()), TurnOptions::default())
        .await
        .error
        .is_none());
    live_fork.shutdown_and_wait().await.unwrap();

    let disk_fork = agent
        .fork_session(
            disk.clone(),
            "thread-parent",
            session_opts("thread-disk-fork", root.path(), root.path()),
        )
        .await
        .unwrap();
    assert!(disk_fork
        .run(Input::Text("run disk fork".into()), TurnOptions::default())
        .await
        .error
        .is_none());
    disk_fork.shutdown_and_wait().await.unwrap();

    let side_task = agent
        .create_side_task_from_live(
            &side_snap,
            session_opts("thread-side-task", root.path(), root.path()),
            None,
        )
        .await
        .unwrap();
    assert!(side_task
        .run(Input::Text("run side task".into()), TurnOptions::default())
        .await
        .error
        .is_none());
    side_task.shutdown_and_wait().await.unwrap();

    assert!(parent
        .run(
            Input::Text("verify parent repl".into()),
            TurnOptions::default()
        )
        .await
        .error
        .is_none());
    parent.shutdown_and_wait().await.unwrap();

    let results = provider.take_results();
    let expected_fork_note = "[Note: The REPL environment starts fresh in this forked context; in-memory variables from earlier turns were not preserved, and the parent session's REPL state is unaffected.]\n\nundefined";
    assert_eq!(result_for(&results, "parent-init"), "500");
    assert_eq!(result_for(&results, "live-fork-1"), expected_fork_note);
    assert_eq!(result_for(&results, "live-fork-2"), "1");
    assert_eq!(result_for(&results, "disk-fork-1"), expected_fork_note);
    assert_eq!(result_for(&results, "side-task-1"), expected_fork_note);
    assert_eq!(
        result_for(&results, "parent-still-alive"),
        "501",
        "fork and side-task REPL calls must not mutate or reset the live parent session"
    );

    process.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn enter_and_exit_worktree_clear_persistent_repl_state_and_surface_stale_path_notices() {
    let scratch = tempfile::tempdir().unwrap();
    let repo = scratch.path().join("repo");
    let cfg = scratch.path().join("cfg");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::create_dir_all(&cfg).unwrap();
    std::fs::write(cfg.join("config.toml"), "worktree = true\n").unwrap();
    run_git(&repo, &["init", "-q"]);
    run_git(&repo, &["config", "user.email", "test@example.com"]);
    run_git(&repo, &["config", "user.name", "Test"]);
    std::fs::write(repo.join("note.txt"), "tracked-content\n").unwrap();
    run_git(&repo, &["add", "."]);
    run_git(&repo, &["commit", "-q", "-m", "initial"]);

    let supervisor = super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor();
    let process = RuntimeProcessContext::initialize(supervisor).unwrap();
    let provider = ScriptedProvider::new(
        vec![
            ScriptedStep::Tool {
                id: "repl-before-enter",
                name: "REPL",
                args: json!({ "code": "const mainPath = './note.txt'; mainPath" }),
            },
            ScriptedStep::Tool {
                id: "enter-wt",
                name: "EnterWorktree",
                args: json!({ "name": "repl-clean" }),
            },
            ScriptedStep::Tool {
                id: "repl-after-enter-1",
                name: "REPL",
                args: json!({ "code": "const txt = await read({ path: 'note.txt' }); typeof mainPath + '|' + String(txt).includes('tracked-content')" }),
            },
            ScriptedStep::Tool {
                id: "repl-after-enter-2",
                name: "REPL",
                args: json!({ "code": "const wtMemo = 'inside-wt'; wtMemo" }),
            },
            ScriptedStep::Tool {
                id: "exit-wt",
                name: "ExitWorktree",
                args: json!({ "action": "remove", "discard_changes": true }),
            },
            ScriptedStep::Tool {
                id: "repl-after-exit-1",
                name: "REPL",
                args: json!({ "code": "typeof wtMemo" }),
            },
            ScriptedStep::Tool {
                id: "repl-after-exit-2",
                name: "REPL",
                args: json!({ "code": "2 + 3" }),
            },
            ScriptedStep::Text("worktree transitions verified"),
        ],
        Vec::new(),
    );
    let agent = build_agent(
        process.clone(),
        provider.clone(),
        &repo,
        vec![
            create_repl_tool(Arc::new(
                ProcessOwnedCodeModeSessionProvider::with_host_program(
                    process.clone(),
                    PathBuf::from("/nonexistent/klaus-code-mode-host"),
                ),
            )),
            create_read_tool(),
            create_enter_worktree_tool(),
            create_exit_worktree_tool(),
        ],
    );
    let session = agent.start_session(session_opts("thread-wt", &repo, &cfg));
    let turn = session
        .run(
            Input::Text("switch worktree and verify repl".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn.error.is_none(), "{:?}", turn.error);
    session.shutdown_and_wait().await.unwrap();

    let results = provider.take_results();
    assert_eq!(result_for(&results, "repl-before-enter"), "./note.txt");

    let enter_msg = result_for(&results, "enter-wt");
    assert!(
        enter_msg.contains(
            "Persistent REPL state was cleared; previously cached relative or old-directory paths may be stale."
        ),
        "{enter_msg}"
    );

    let after_enter_1 = result_for(&results, "repl-after-enter-1");
    assert!(
        after_enter_1.starts_with("[Note: Working directory changed to "),
        "{after_enter_1}"
    );
    assert!(
        after_enter_1.contains(
            "persistent REPL state was cleared, and previously cached relative or old-directory paths may be stale.]\n\nundefined|true"
        ),
        "{after_enter_1}"
    );
    assert_eq!(result_for(&results, "repl-after-enter-2"), "inside-wt");

    let exit_msg = result_for(&results, "exit-wt");
    assert!(
        exit_msg.contains(
            "Persistent REPL state was cleared; previously cached relative or old-directory paths may be stale."
        ),
        "{exit_msg}"
    );

    let after_exit_1 = result_for(&results, "repl-after-exit-1");
    assert!(
        after_exit_1.starts_with("[Note: Working directory changed to "),
        "{after_exit_1}"
    );
    assert!(after_exit_1.ends_with("\n\nundefined"), "{after_exit_1}");
    assert_eq!(result_for(&results, "repl-after-exit-2"), "5");

    process.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_process_task_subagents_have_isolated_repl_scopes_and_forked_children_receive_one_shot_fork_notice(
) {
    let root = tempfile::tempdir().unwrap();
    let supervisor = super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor();
    let process = RuntimeProcessContext::initialize(supervisor).unwrap();

    let provider = ScriptedProvider::new(
        vec![
            ScriptedStep::Tool {
                id: "parent-seed",
                name: "REPL",
                args: json!({ "code": "globalThis.sharedSlot = 'parent-live'; globalThis.sharedSlot" }),
            },
            ScriptedStep::Tool {
                id: "spawn-fresh-child",
                name: "task",
                args: json!({
                    "model": "low",
                    "description": "Fresh child REPL check",
                    "prompt": "Run isolated REPL check",
                    "subagent_type": "general-purpose",
                    "fork_turns": "none",
                    "run_in_background": false
                }),
            },
            ScriptedStep::Tool {
                id: "spawn-forked-child",
                name: "task",
                args: json!({
                    "model": "low",
                    "description": "Forked child REPL check",
                    "prompt": "Run forked REPL check",
                    "subagent_type": "general-purpose",
                    "fork_turns": "all",
                    "run_in_background": false
                }),
            },
            ScriptedStep::Tool {
                id: "parent-verify",
                name: "REPL",
                args: json!({ "code": "globalThis.sharedSlot" }),
            },
            ScriptedStep::Text("all isolated"),
        ],
        vec![
            ScriptedStep::Tool {
                id: "fresh-child-repl",
                name: "REPL",
                args: json!({ "code": "const seen = typeof globalThis.sharedSlot; globalThis.sharedSlot = 'fresh-child'; seen + ':' + globalThis.sharedSlot" }),
            },
            ScriptedStep::Text("fresh child complete"),
            ScriptedStep::Tool {
                id: "forked-child-repl-1",
                name: "REPL",
                args: json!({ "code": "const seen = typeof globalThis.sharedSlot; globalThis.sharedSlot = 'forked-child'; seen + ':' + globalThis.sharedSlot" }),
            },
            ScriptedStep::Tool {
                id: "forked-child-repl-2",
                name: "REPL",
                args: json!({ "code": "globalThis.sharedSlot" }),
            },
            ScriptedStep::Text("forked child complete"),
        ],
    );

    let agent = build_agent(
        process.clone(),
        provider.clone(),
        root.path(),
        vec![
            create_repl_tool(Arc::new(
                ProcessOwnedCodeModeSessionProvider::with_host_program(
                    process.clone(),
                    PathBuf::from("/nonexistent/klaus-code-mode-host"),
                ),
            )),
            create_task_tool(TaskToolOptions::default()),
        ],
    );
    let session = agent.start_session(session_opts(
        "thread-subagent-iso",
        root.path(),
        root.path(),
    ));
    let turn = session
        .run(
            Input::Text("verify subagent repl isolation".into()),
            TurnOptions::default(),
        )
        .await;
    assert!(turn.error.is_none(), "{:?}", turn.error);
    session.shutdown_and_wait().await.unwrap();

    let results = provider.take_results();
    assert_eq!(result_for(&results, "parent-seed"), "parent-live");
    assert_eq!(
        result_for(&results, "fresh-child-repl"),
        "undefined:fresh-child",
        "a fresh subagent must get its own isolated REPL scope with no spurious reset notice"
    );
    assert_eq!(
        result_for(&results, "forked-child-repl-1"),
        "[Note: The REPL environment starts fresh in this forked context; in-memory variables from earlier turns were not preserved, and the parent session's REPL state is unaffected.]\n\nundefined:forked-child"
    );
    assert_eq!(result_for(&results, "forked-child-repl-2"), "forked-child");
    assert_eq!(
        result_for(&results, "parent-verify"),
        "parent-live",
        "subagent REPL executions must never overwrite or clear the parent session's REPL globals"
    );

    process.shutdown().await.unwrap();
}
