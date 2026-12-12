//! Defect: Orchestration-mode stages solving failing test suites took ~50 minutes
//! because two deterministic guardrails tripped prematurely during routine diagnosis:
//! 1. `MAX_CONSECUTIVE_EXECUTION_FAILURES = 2` locked the stage after just two
//!    non-zero test commands (for example running a suite then running a single
//!    failing test to inspect details) before the executor edited any file.
//! 2. `MAX_ORCHESTRATED_STAGE_STEPS = 30` counted every read-only inspection tool
//!    call equally against the stage checkpoint, forcing premature round-trips back
//!    to the planning model after reading source and test files.
//!
//! Root cause: `OrchestratedExecutionGuard` used an overly tight 2-failure breaker
//! and charged read-only inspection calls against the same 30-step budget as
//! workspace mutations and verification commands.
//! Fixed by: 2026-12-02 orchestration guardrail & stage compaction fix.

use std::sync::Arc;

use async_trait::async_trait;
use klaus_agent_core::command_runtime::background::BackgroundCommandRegistry;
use klaus_agent_core::runtime_process::{RuntimeEnv, RuntimeProcessContext};
use klaus_agent_core::runtime_values::{RuntimeJson, RuntimePath, RuntimeString};
use klaus_agent_core::testing::shared_test_process_supervisor;
use klaus_agent_core::tools::build_tool::text_result;
use klaus_agent_core::tools::builtins::orchestrate::{
    wrap_orchestrated_executor_tools, ExecutionStopReason, OrchestratedExecutionGuard,
    MAX_CONSECUTIVE_EXECUTION_FAILURES, MAX_ORCHESTRATED_STAGE_STEPS,
    MAX_ORCHESTRATED_STAGE_TOTAL_STEPS,
};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::ToolError;
use klaus_agent_core::types::file_state::{FileStateCache, FileStateEntry, RecordOptions};
use klaus_agent_core::types::json::{Json, JsonSchema};
use klaus_agent_core::types::permission::PermissionContext;
use klaus_agent_core::types::sandbox::{
    ExecRequest, SandboxBackend, SandboxKind, SandboxPolicy, SpawnSpec,
};
use klaus_agent_core::types::tool::{Tool, ToolContext, ToolProgress, ToolResult};
use serde_json::json;

struct NoopFileState;

impl FileStateCache for NoopFileState {
    fn get(&self, _path: &RuntimePath) -> Option<FileStateEntry> {
        None
    }
    fn record(&self, _path: &RuntimePath, _mtime_ms: f64, _opts: RecordOptions) {}
    fn has(&self, _path: &RuntimePath) -> bool {
        false
    }
    fn entries(&self) -> Vec<(RuntimePath, FileStateEntry)> {
        Vec::new()
    }
    fn delete(&self, _path: &RuntimePath) {}
    fn clear(&self) {}
    fn clone_box(&self) -> Box<dyn FileStateCache> {
        Box::new(NoopFileState)
    }
}

struct NoopSandbox;

impl SandboxBackend for NoopSandbox {
    fn kind(&self) -> SandboxKind {
        SandboxKind::Process
    }
    fn is_available(&self) -> bool {
        false
    }
    fn transform(&self, req: &ExecRequest, _policy: &SandboxPolicy) -> SpawnSpec {
        SpawnSpec {
            file: req.argv.first().cloned().unwrap_or_default(),
            args: req.argv.iter().skip(1).cloned().collect(),
            cwd: req.cwd.clone(),
            env: RuntimeEnv::new(),
        }
    }
}

struct MockTool {
    name: &'static str,
    read_only: bool,
    fail: bool,
    schema: JsonSchema,
}

impl MockTool {
    fn erased(name: &'static str, read_only: bool, fail: bool) -> Arc<dyn Tool> {
        Arc::new(Self {
            name,
            read_only,
            fail,
            schema: json!({"type": "object", "properties": {}, "additionalProperties": true})
                .as_object()
                .cloned()
                .unwrap(),
        })
    }
}

#[async_trait]
impl Tool for MockTool {
    fn static_name(&self) -> &str {
        self.name
    }
    fn static_description(&self) -> &str {
        "mock"
    }
    fn static_input_schema(&self) -> &JsonSchema {
        &self.schema
    }
    fn is_enabled(&self) -> bool {
        true
    }
    fn is_concurrency_safe(&self, _input: &Json) -> bool {
        self.read_only
    }
    fn is_read_only(&self, _input: &Json) -> bool {
        self.read_only
    }
    async fn call(
        &self,
        _input: Json,
        _ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        Ok(text_result(
            RuntimeJson::String(RuntimeString::from("ok")),
            "ok",
            self.fail,
        ))
    }
}

fn make_test_ctx() -> ToolContext {
    ToolContext {
        reply_gate: None,
        async_question: None,
        background_processes: Arc::new(BackgroundCommandRegistry::new()),
        process_context: RuntimeProcessContext::initialize(shared_test_process_supervisor())
            .expect("test process context"),
        cwd: RuntimePath::from("/tmp"),
        signal: AbortSignal::new(),
        file_state: Arc::new(NoopFileState),
        permission: PermissionContext {
            allow_rules: Vec::new(),
            deny_rules: Vec::new(),
            ask_rules: Vec::new(),
            additional_writable_roots: Vec::new(),
            internal_writable_roots: Vec::new(),
            pinned_memory_root: None,
            should_avoid_prompts: false,
        },
        sandbox: Arc::new(NoopSandbox),
        planning_read_only: false,
        approval_policy: None,
        sandbox_mode: None,
        approvals_reviewer: None,
        web_search_access: None,
        network_allowed: None,
        emit: Arc::new(|_| Box::pin(async {})),
        native_pdf: None,
        vision: None,
        shell_env: None,
        depth: None,
        forward_subagent_text: None,
        spawn_sub_agent: None,
        spawn_background_agent: None,
        spawn_workflow_agent: None,
        surface_tools: None,
        activate_skill_paths: None,
        tool_catalog: None,
        pending_namespaces: None,
        await_tool: None,
        elicit: None,
        plan_file: None,
        apply_skill_context: None,
        run_bash: None,
        mcp_clients: None,
        background_tasks: None,
        task_list_id: None,
        task_plan: None,
        worktree: None,
        workflow_journal: None,
        swarm: None,
        cron: None,
        goal: None,
        goal_generation: None,
        goal_owned_resources: None,
        lsp: None,
        browser: None,
        browser_tool_mapping: None,
        run_hook: None,
        invoke_tool: None,
        advisor: None,
        sandbox_retry_on_denial: None,
        request_approval: None,
        request_network_access: None,
        enqueue_background_notice: None,
        record_rollout_event: None,
    }
}

#[tokio::test]
async fn r20261202_orchestration_guard_allows_test_diagnosis_and_read_only_inspection() {
    const { assert!(MAX_ORCHESTRATED_STAGE_STEPS >= 60) };
    const { assert!(MAX_ORCHESTRATED_STAGE_TOTAL_STEPS >= 120) };
    const { assert!(MAX_CONSECUTIVE_EXECUTION_FAILURES >= 4) };

    let guard = OrchestratedExecutionGuard::new(Arc::new(|| false));
    let tools = wrap_orchestrated_executor_tools(
        vec![
            MockTool::erased("read", true, false),
            MockTool::erased("bash", false, true),
            MockTool::erased("edit", false, false),
        ],
        guard.clone(),
    );
    let read = &tools[0];
    let failing_test = &tools[1];
    let edit = &tools[2];
    let ctx = make_test_ctx();
    let empty = RuntimeJson::Object(Default::default());

    // Extensive read-only inspection (35 files) does not trip the old 30-step checkpoint.
    for _ in 0..35 {
        read.call(empty.clone(), &ctx, None).await.unwrap();
    }
    assert_eq!(guard.steps_used(), 35);
    assert_eq!(guard.action_steps_used(), 0);
    assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);

    // Running failing test suite + two targeted repros (3 failures) does not lock before editing.
    for _ in 0..3 {
        failing_test.call(empty.clone(), &ctx, None).await.unwrap();
    }
    assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);
    assert!(edit.parse_input(&empty).is_ok());

    // Applying a fix resets the failure streak.
    edit.call(empty.clone(), &ctx, None).await.unwrap();
    assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);

    // Four consecutive failures without recovery still trigger the circuit breaker.
    for _ in 0..3 {
        failing_test.call(empty.clone(), &ctx, None).await.unwrap();
        assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);
    }
    failing_test.call(empty.clone(), &ctx, None).await.unwrap();
    assert_eq!(
        guard.stop_reason(),
        ExecutionStopReason::VerificationFailedTwice
    );
    assert!(failing_test.parse_input(&empty).is_err());
}
