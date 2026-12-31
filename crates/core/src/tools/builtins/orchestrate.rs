//! Orchestration-mode execution handoff and deterministic tool guardrails.
//!
//! When orchestration mode is active on a root conversation, the main model
//! retains ownership of planning, ambiguity resolution, stage review, and final
//! acceptance while delegating workspace mutations and verification runs to the
//! configured execution model through `orchestrate_execution`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::future::BoxFuture;
use serde_json::json;

use crate::fs::node_path::{posix_rendered_runtime, resolve_runtime};
use crate::permission::bash::decision::{
    evaluate_bash_command, BashDecision, BashDecisionOptions, BashRuleSets,
};
use crate::permission::bash::match_rule::strip_safe_wrappers;
use crate::permission::bash::readonly::cwd_guard::is_cwd_bare_git_repo;
use crate::permission::bash::readonly::is_read_only_command;
use crate::permission::bash::split::extract_output_redirections;
use crate::runtime_values::{RuntimeJson, RuntimePath, RuntimeString};
use crate::sync_ext::MutexExt;
use crate::types::errors::ToolError;
use crate::types::json::{Json, JsonSchema};
use crate::types::permission::PermissionResult;
use crate::types::tool::{
    BrowserDependencyPersistence, PathTargets, PermissionPathKind, PlanningToolCapability, Tool,
    ToolContext, ToolExposure, ToolInputKind, ToolProgress, ToolResult, ValidationResult,
};

pub const ORCHESTRATE_EXECUTION_TOOL_NAME: &str = "orchestrate_execution";

/// Maximum non-read-only execution or verification tool invocations permitted
/// in a single execution stage before returning a checkpoint report to the main
/// model. Read-only inspection calls do not burn this budget up to
/// [`MAX_ORCHESTRATED_STAGE_TOTAL_STEPS`].
pub const MAX_ORCHESTRATED_STAGE_STEPS: usize = 60;

/// Hard upper bound on all tool invocations (including read-only inspection)
/// within a single execution stage.
pub const MAX_ORCHESTRATED_STAGE_TOTAL_STEPS: usize = 120;

/// Consecutive verification or mutation failures allowed before halting blind
/// retries and returning control to the main model.
pub const MAX_CONSECUTIVE_EXECUTION_FAILURES: usize = 4;

const PLANNER_GATED_EDIT_TOOLS: &[&str] = &[
    "write",
    "edit",
    "multi_edit",
    "apply_patch",
    "notebook_edit",
];

const EXECUTOR_EXCLUDED_TOOLS: &[&str] = &[
    "advisor",
    ORCHESTRATE_EXECUTION_TOOL_NAME,
    "task",
    "workflow",
    "create_thread",
    "fork_thread",
    "send_message_to_thread",
    "continue_thread",
];

const EXECUTOR_VERIFICATION_OR_EDIT_TOOLS: &[&str] = &[
    "bash",
    "write",
    "edit",
    "multi_edit",
    "apply_patch",
    "notebook_edit",
];

const PLANNER_EDIT_GATE_REFUSAL: &str = "Orchestration mode is active: dispatch workspace edits through orchestrate_execution using a concise intent-level plan. Pass resume with the returned agentId for short follow-up stages.";

#[derive(Debug, Clone)]
pub struct OrchestrateExecutionRequest {
    pub description: RuntimeString,
    pub plan: RuntimeString,
    pub resume: Option<RuntimeString>,
}

pub type OrchestrateExecuteFn = Arc<
    dyn for<'a> Fn(
            OrchestrateExecutionRequest,
            &'a ToolContext,
        ) -> BoxFuture<'a, Result<ToolResult, ToolError>>
        + Send
        + Sync,
>;

pub struct OrchestrateExecutionTool {
    schema: JsonSchema,
    execute: OrchestrateExecuteFn,
}

pub fn create_orchestrate_execution_tool(execute: OrchestrateExecuteFn) -> Arc<dyn Tool> {
    Arc::new(OrchestrateExecutionTool {
        schema: json!({
            "type": "object",
            "properties": {
                "description": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Short summary (3-8 words) of the implementation unit in the current interface language."
                },
                "plan": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Concise stage objective, target files or symbols, behavioral constraints, visual details in plain text, verification commands, and true stop conditions. Do not paste full rewrites or verbatim multi-hunk patches."
                },
                "resume": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Optional agentId returned by an earlier stage in this conversation. Reuse it to continue implementation, verification, or Git delivery with the same worker context."
                }
            },
            "required": ["description", "plan"],
            "additionalProperties": false
        })
        .as_object()
        .cloned()
        .expect("orchestrate_execution schema is an object"),
        execute,
    })
}

#[async_trait]
impl Tool for OrchestrateExecutionTool {
    fn static_name(&self) -> &str {
        ORCHESTRATE_EXECUTION_TOOL_NAME
    }

    fn static_description(&self) -> &str {
        "Dispatch a concise implementation, verification, or Git staging/commit/push delivery stage to the configured worker in this workspace. Do not call for standalone Q&A or read-only research; pass resume with its agentId for short follow-up stages using the same context."
    }

    fn static_input_schema(&self) -> &JsonSchema {
        &self.schema
    }

    fn input_schema_property_order(
        &self,
        object_path: &[String],
    ) -> Option<&'static [&'static str]> {
        if object_path.is_empty() {
            Some(&["description", "plan", "resume"])
        } else {
            None
        }
    }

    fn is_enabled(&self) -> bool {
        true
    }

    fn is_concurrency_safe(&self, _input: &Json) -> bool {
        false
    }

    fn is_read_only(&self, _input: &Json) -> bool {
        false
    }

    fn summarize(&self, input: &Json) -> Option<RuntimeString> {
        input
            .get("description")
            .and_then(Json::as_str)
            .filter(|text| !crate::engine::session::runtime_trim(text).is_empty())
            .cloned()
    }

    async fn call(
        &self,
        input: Json,
        ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        let description = input
            .get("description")
            .and_then(Json::as_str)
            .filter(|value| !crate::engine::session::runtime_trim(value).is_empty())
            .cloned()
            .ok_or_else(|| ToolError::new("description must be nonempty"))?;
        let plan = input
            .get("plan")
            .and_then(Json::as_str)
            .filter(|value| !crate::engine::session::runtime_trim(value).is_empty())
            .cloned()
            .ok_or_else(|| ToolError::new("plan must be nonempty"))?;
        let resume = input
            .get("resume")
            .and_then(Json::as_str)
            .filter(|value| !crate::engine::session::runtime_trim(value).is_empty())
            .cloned();
        (self.execute)(
            OrchestrateExecutionRequest {
                description,
                plan,
                resume,
            },
            ctx,
        )
        .await
    }
}

/// Gate direct workspace file-editing tools on the root session while
/// orchestration mode is active so edits flow through `orchestrate_execution`.
pub const ORCHESTRATE_INACTIVE_MODE_REFUSAL: &str =
    "orchestrate_execution is only active when Orchestration mode is enabled for the current turn. Execute the task directly with the available workspace tools, or switch to Orchestration mode for the next user message.";

/// Insert `orchestrate_execution` in sorted tool-name order so root sessions keep
/// one stable tool table regardless of which execution mode starts or runs.
pub fn insert_orchestrate_execution_tool(tools: &mut Vec<Arc<dyn Tool>>, tool: Arc<dyn Tool>) {
    let target = tool.name();
    if tools.iter().any(|existing| existing.name() == target) {
        return;
    }
    let idx = tools
        .iter()
        .position(|existing| existing.name() > target)
        .unwrap_or(tools.len());
    tools.insert(idx, tool);
}

pub fn wrap_orchestration_planner_tools(tools: &mut [Arc<dyn Tool>]) {
    for slot in tools.iter_mut() {
        let name = slot.name();
        if PLANNER_GATED_EDIT_TOOLS.iter().any(|gated| name == *gated) {
            *slot = Arc::new(OrchestrationPlannerGateTool {
                inner: slot.clone(),
            });
        }
    }
}

struct OrchestrationPlannerGateTool {
    inner: Arc<dyn Tool>,
}

#[async_trait]
impl Tool for OrchestrationPlannerGateTool {
    fn native_mcp_binding(&self) -> Option<crate::mcp::tool_wrapper::NativeMcpToolBinding> {
        self.inner.native_mcp_binding()
    }
    fn rebind_native_mcp(&self, replacement: Arc<dyn Tool>) -> Arc<dyn Tool> {
        Arc::new(Self {
            inner: self.inner.rebind_native_mcp(replacement),
        })
    }
    fn rebind_repl_scope(
        &self,
        runtime: Arc<crate::tools::builtins::repl::ReplRuntimeController>,
        scope: Option<RuntimeString>,
    ) -> Option<Arc<dyn Tool>> {
        self.inner
            .rebind_repl_scope(runtime, scope)
            .map(|inner| Arc::new(Self { inner }) as Arc<dyn Tool>)
    }
    fn browser_dependency_persistence(&self) -> Option<BrowserDependencyPersistence> {
        self.inner.browser_dependency_persistence()
    }
    fn browser_dependency_owners(&self) -> Vec<RuntimeString> {
        self.inner.browser_dependency_owners()
    }
    fn browser_dependency_authorization(
        &self,
        caller: Option<&RuntimeString>,
        input: &Json,
    ) -> Option<bool> {
        self.inner.browser_dependency_authorization(caller, input)
    }
    fn name(&self) -> RuntimeString {
        self.inner.name()
    }
    fn aliases(&self) -> Vec<RuntimeString> {
        self.inner.aliases()
    }
    fn description(&self) -> RuntimeString {
        self.inner.description()
    }
    fn input_schema(&self) -> Json {
        self.inner.input_schema()
    }
    fn input_kind(&self) -> ToolInputKind {
        self.inner.input_kind()
    }
    fn output_schema(&self) -> Option<Json> {
        self.inner.output_schema()
    }
    fn exposure(&self) -> ToolExposure {
        self.inner.exposure()
    }
    fn search_hint(&self) -> Option<RuntimeString> {
        self.inner.search_hint()
    }
    fn max_result_size_chars(&self) -> Option<u64> {
        self.inner.max_result_size_chars()
    }
    fn persistence_identity(&self) -> Option<RuntimeString> {
        self.inner.persistence_identity()
    }
    fn approval_metadata(&self) -> Option<crate::types::permission::ApprovalActionMetadata> {
        self.inner.approval_metadata()
    }
    fn mcp_server(&self) -> Option<RuntimeString> {
        self.inner.mcp_server()
    }
    fn wire_namespace(&self) -> Option<RuntimeString> {
        self.inner.wire_namespace()
    }
    fn task_scope_host_capability(&self) -> bool {
        self.inner.task_scope_host_capability()
    }
    fn is_enabled(&self) -> bool {
        self.inner.is_enabled()
    }
    fn is_concurrency_safe(&self, input: &Json) -> bool {
        self.inner.is_concurrency_safe(input)
    }
    fn is_read_only(&self, input: &Json) -> bool {
        self.inner.is_read_only(input)
    }
    fn is_goal_state_control(&self) -> bool {
        self.inner.is_goal_state_control()
    }
    fn planning_capability(&self, input: &Json) -> PlanningToolCapability {
        self.inner.planning_capability(input)
    }
    fn is_destructive(&self, input: &Json) -> Option<bool> {
        self.inner.is_destructive(input)
    }
    fn input_schema_property_order(
        &self,
        object_path: &[String],
    ) -> Option<&'static [&'static str]> {
        self.inner.input_schema_property_order(object_path)
    }
    fn preprocess_input(&self, input: &Json) -> Json {
        self.inner.preprocess_input(input)
    }
    fn parse_input(&self, input: &Json) -> Result<Json, ToolError> {
        let _ = self.inner.parse_input(input)?;
        Err(ToolError::new(PLANNER_EDIT_GATE_REFUSAL))
    }
    async fn call(
        &self,
        _input: Json,
        _ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::new(PLANNER_EDIT_GATE_REFUSAL))
    }
    fn summarize(&self, input: &Json) -> Option<RuntimeString> {
        self.inner.summarize(input)
    }
    fn to_command_string(&self, input: &Json) -> Option<RuntimeString> {
        self.inner.to_command_string(input)
    }
    fn get_path(&self, input: &Json) -> Option<PathTargets> {
        self.inner.get_path(input)
    }
    fn get_raw_path(&self, input: &Json) -> Option<Json> {
        self.inner.get_raw_path(input)
    }
    fn permission_path_kind(&self) -> Option<PermissionPathKind> {
        self.inner.permission_path_kind()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionStopReason {
    Completed,
    VerificationFailedTwice,
    StageCheckpointReached,
    InterruptedByUserMessage,
}

impl ExecutionStopReason {
    pub fn wire_name(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::VerificationFailedTwice => "verification_failed_twice",
            Self::StageCheckpointReached => "stage_checkpoint_reached",
            Self::InterruptedByUserMessage => "interrupted_by_user_message",
        }
    }
}

/// Shared runtime state tracking deterministic guardrails across one execution leg.
pub struct OrchestratedExecutionGuard {
    steps_used: AtomicUsize,
    action_steps_used: AtomicUsize,
    consecutive_failures: AtomicUsize,
    stop_reason: Mutex<Option<ExecutionStopReason>>,
    has_pending_user_input: Arc<dyn Fn() -> bool + Send + Sync>,
    max_steps: usize,
    max_total_steps: usize,
    max_consecutive_failures: usize,
}

impl OrchestratedExecutionGuard {
    pub fn new(has_pending_user_input: Arc<dyn Fn() -> bool + Send + Sync>) -> Arc<Self> {
        Self::with_step_limits(
            has_pending_user_input,
            MAX_ORCHESTRATED_STAGE_STEPS,
            MAX_ORCHESTRATED_STAGE_TOTAL_STEPS,
            MAX_CONSECUTIVE_EXECUTION_FAILURES,
        )
    }

    pub fn with_limits(
        has_pending_user_input: Arc<dyn Fn() -> bool + Send + Sync>,
        max_steps: usize,
        max_consecutive_failures: usize,
    ) -> Arc<Self> {
        let action_limit = max_steps.max(1);
        Self::with_step_limits(
            has_pending_user_input,
            action_limit,
            action_limit.saturating_mul(2),
            max_consecutive_failures,
        )
    }

    pub fn with_step_limits(
        has_pending_user_input: Arc<dyn Fn() -> bool + Send + Sync>,
        max_steps: usize,
        max_total_steps: usize,
        max_consecutive_failures: usize,
    ) -> Arc<Self> {
        let action_limit = max_steps.max(1);
        Arc::new(Self {
            steps_used: AtomicUsize::new(0),
            action_steps_used: AtomicUsize::new(0),
            consecutive_failures: AtomicUsize::new(0),
            stop_reason: Mutex::new(None),
            has_pending_user_input,
            max_steps: action_limit,
            max_total_steps: max_total_steps.max(action_limit),
            max_consecutive_failures: max_consecutive_failures.max(1),
        })
    }

    pub fn steps_used(&self) -> usize {
        self.steps_used.load(Ordering::Acquire)
    }

    pub fn action_steps_used(&self) -> usize {
        self.action_steps_used.load(Ordering::Acquire)
    }

    pub fn stop_reason(&self) -> ExecutionStopReason {
        self.stop_reason
            .lock_recover()
            .unwrap_or(ExecutionStopReason::Completed)
    }

    fn lock_message(&self, reason: ExecutionStopReason) -> String {
        match reason {
            ExecutionStopReason::Completed => String::new(),
            ExecutionStopReason::VerificationFailedTwice => format!(
                "{} consecutive verification or edit steps failed. Further tool calls are locked for this stage: stop attempting fixes and return a concise status report now (completed changes, exact failure details, and what requires re-planning).",
                self.max_consecutive_failures
            ),
            ExecutionStopReason::StageCheckpointReached => format!(
                "Stage checkpoint reached ({} execution steps / {} total tool invocations). Further tool calls are locked for this stage: return a concise status report now (completed steps, verification results, and remaining steps).",
                self.max_steps, self.max_total_steps
            ),
            ExecutionStopReason::InterruptedByUserMessage => {
                "A new user message arrived in the main conversation. Further tool calls are locked: stop immediately and return a concise status report of completed and remaining work so the main model can address the user's message."
                    .to_string()
            }
        }
    }

    fn check_before_call(&self) -> Result<(), ToolError> {
        if let Some(reason) = *self.stop_reason.lock_recover() {
            return Err(ToolError::new(self.lock_message(reason)));
        }
        if (self.has_pending_user_input)() {
            let mut guard = self.stop_reason.lock_recover();
            let reason = *guard.get_or_insert(ExecutionStopReason::InterruptedByUserMessage);
            return Err(ToolError::new(self.lock_message(reason)));
        }
        let action_steps = self.action_steps_used.load(Ordering::Acquire);
        let total_steps = self.steps_used.load(Ordering::Acquire);
        if action_steps >= self.max_steps || total_steps >= self.max_total_steps {
            let mut guard = self.stop_reason.lock_recover();
            let reason = *guard.get_or_insert(ExecutionStopReason::StageCheckpointReached);
            return Err(ToolError::new(self.lock_message(reason)));
        }
        Ok(())
    }

    fn record_outcome(
        &self,
        tool_name: &RuntimeString,
        failed: bool,
        read_only_tool: bool,
        read_only_inspection: bool,
    ) -> Option<String> {
        let total_steps = self.steps_used.fetch_add(1, Ordering::AcqRel) + 1;
        let is_read_only = read_only_tool || read_only_inspection;
        let action_steps = if is_read_only {
            self.action_steps_used.load(Ordering::Acquire)
        } else {
            self.action_steps_used.fetch_add(1, Ordering::AcqRel) + 1
        };
        let tracked = EXECUTOR_VERIFICATION_OR_EDIT_TOOLS
            .iter()
            .any(|candidate| tool_name == *candidate);
        if tracked && !is_read_only {
            if failed {
                let count = self.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
                if count >= self.max_consecutive_failures {
                    let mut guard = self.stop_reason.lock_recover();
                    if guard.is_none() {
                        *guard = Some(ExecutionStopReason::VerificationFailedTwice);
                    }
                    return Some(self.lock_message(ExecutionStopReason::VerificationFailedTwice));
                }
            } else {
                self.consecutive_failures.store(0, Ordering::Release);
            }
        }
        if action_steps >= self.max_steps || total_steps >= self.max_total_steps {
            let mut guard = self.stop_reason.lock_recover();
            if guard.is_none() {
                *guard = Some(ExecutionStopReason::StageCheckpointReached);
                return Some(self.lock_message(ExecutionStopReason::StageCheckpointReached));
            }
        }
        None
    }
}

fn is_read_only_inspection_bash_command(input: &Json, ctx: &ToolContext) -> bool {
    let Some(command) = input.get("command").and_then(RuntimeJson::as_str) else {
        return false;
    };
    let command = String::from_utf8_lossy(&command.to_node_utf8()).into_owned();
    if command.trim().is_empty() {
        return false;
    }
    let cwd = match input.get("cwd").and_then(RuntimeJson::as_str) {
        Some(path) if !path.is_empty() => {
            let Ok(cwd) =
                resolve_runtime(&ctx.cwd, &[RuntimePath::from_runtime_string(path.clone())])
            else {
                return false;
            };
            cwd
        }
        _ => ctx.cwd.clone(),
    };
    let cwd = String::from_utf8_lossy(
        &posix_rendered_runtime(&cwd)
            .as_runtime_string()
            .to_node_utf8(),
    )
    .into_owned();
    let redirects = extract_output_redirections(&command);
    redirects.redirections.is_empty()
        && !redirects.has_dangerous_redirection
        && matches!(
            evaluate_bash_command(
                &command,
                &BashRuleSets::default(),
                &BashDecisionOptions {
                    cwd: cwd.clone(),
                    writable_roots: Vec::new(),
                    home_dir: std::env::var("HOME").ok(),
                    is_read_only_subcommand: Some(Box::new(|sub| {
                        !matches!(
                            strip_safe_wrappers(sub).split_whitespace().next(),
                            Some("pyright" | "false")
                        ) && is_read_only_command(sub)
                    })),
                    is_cwd_bare_repo: Some(Box::new(move || is_cwd_bare_git_repo(&cwd))),
                }
            ),
            BashDecision::Allow { .. }
        )
}

pub fn wrap_orchestrated_executor_tools(
    tools: Vec<Arc<dyn Tool>>,
    guard: Arc<OrchestratedExecutionGuard>,
) -> Vec<Arc<dyn Tool>> {
    rebind_orchestrated_executor_tools(tools, guard)
}

pub fn rebind_orchestrated_executor_tools(
    tools: Vec<Arc<dyn Tool>>,
    guard: Arc<OrchestratedExecutionGuard>,
) -> Vec<Arc<dyn Tool>> {
    tools
        .into_iter()
        .filter(|tool| {
            let name = tool.name();
            let host_short_name = tool
                .mcp_server()
                .is_none()
                .then(|| crate::tools::pool::to_tool_spec(tool.as_ref()).wire_short_name());
            !EXECUTOR_EXCLUDED_TOOLS.iter().any(|excluded| {
                name == *excluded
                    || host_short_name
                        .as_ref()
                        .is_some_and(|short| short == *excluded)
            })
        })
        .map(|tool| {
            Arc::new(OrchestratedExecutorGuardTool {
                inner: tool.unwrap_orchestration_guard().unwrap_or(tool),
                guard: guard.clone(),
            }) as Arc<dyn Tool>
        })
        .collect()
}

struct OrchestratedExecutorGuardTool {
    inner: Arc<dyn Tool>,
    guard: Arc<OrchestratedExecutionGuard>,
}

impl OrchestratedExecutorGuardTool {
    fn append_notice(mut result: ToolResult, notice: &str) -> ToolResult {
        if notice.is_empty() {
            return result;
        }
        let suffix = RuntimeString::from("\n\n[Orchestration checkpoint] ")
            .concat(&RuntimeString::from(notice));
        result
            .serializable
            .model_content
            .push(crate::schemas::content::OutputBlock::Text(
                crate::schemas::content::TextBlock {
                    text: suffix.clone(),
                    citations: None,
                    harness_envelope: None,
                    message_id: None,
                    phase: None,
                },
            ));
        if let RuntimeJson::String(existing) = &result.serializable.output {
            result.serializable.output = RuntimeJson::String(existing.concat(&suffix));
        }
        result
    }
}

#[async_trait]
impl Tool for OrchestratedExecutorGuardTool {
    fn native_mcp_binding(&self) -> Option<crate::mcp::tool_wrapper::NativeMcpToolBinding> {
        self.inner.native_mcp_binding()
    }
    fn rebind_native_mcp(&self, replacement: Arc<dyn Tool>) -> Arc<dyn Tool> {
        Arc::new(Self {
            inner: self.inner.rebind_native_mcp(replacement),
            guard: self.guard.clone(),
        })
    }
    fn rebind_repl_scope(
        &self,
        runtime: Arc<crate::tools::builtins::repl::ReplRuntimeController>,
        scope: Option<RuntimeString>,
    ) -> Option<Arc<dyn Tool>> {
        self.inner.rebind_repl_scope(runtime, scope).map(|inner| {
            Arc::new(Self {
                inner,
                guard: self.guard.clone(),
            }) as Arc<dyn Tool>
        })
    }
    fn unwrap_orchestration_guard(&self) -> Option<Arc<dyn Tool>> {
        Some(self.inner.clone())
    }
    fn browser_dependency_persistence(&self) -> Option<BrowserDependencyPersistence> {
        self.inner.browser_dependency_persistence()
    }
    fn browser_dependency_owners(&self) -> Vec<RuntimeString> {
        self.inner.browser_dependency_owners()
    }
    fn browser_dependency_authorization(
        &self,
        caller: Option<&RuntimeString>,
        input: &Json,
    ) -> Option<bool> {
        self.inner.browser_dependency_authorization(caller, input)
    }
    fn name(&self) -> RuntimeString {
        self.inner.name()
    }
    fn aliases(&self) -> Vec<RuntimeString> {
        self.inner.aliases()
    }
    fn description(&self) -> RuntimeString {
        self.inner.description()
    }
    fn input_schema(&self) -> Json {
        self.inner.input_schema()
    }
    fn input_kind(&self) -> ToolInputKind {
        self.inner.input_kind()
    }
    fn output_schema(&self) -> Option<Json> {
        self.inner.output_schema()
    }
    fn exposure(&self) -> ToolExposure {
        self.inner.exposure()
    }
    fn search_hint(&self) -> Option<RuntimeString> {
        self.inner.search_hint()
    }
    fn max_result_size_chars(&self) -> Option<u64> {
        self.inner.max_result_size_chars()
    }
    fn persistence_identity(&self) -> Option<RuntimeString> {
        self.inner.persistence_identity()
    }
    fn approval_metadata(&self) -> Option<crate::types::permission::ApprovalActionMetadata> {
        self.inner.approval_metadata()
    }
    fn mcp_server(&self) -> Option<RuntimeString> {
        self.inner.mcp_server()
    }
    fn wire_namespace(&self) -> Option<RuntimeString> {
        self.inner.wire_namespace()
    }
    fn task_scope_host_capability(&self) -> bool {
        self.inner.task_scope_host_capability()
    }
    fn is_enabled(&self) -> bool {
        self.inner.is_enabled()
    }
    fn is_concurrency_safe(&self, input: &Json) -> bool {
        self.inner.is_concurrency_safe(input)
    }
    fn is_read_only(&self, input: &Json) -> bool {
        self.inner.is_read_only(input)
    }
    fn is_goal_state_control(&self) -> bool {
        self.inner.is_goal_state_control()
    }
    fn planning_capability(&self, input: &Json) -> PlanningToolCapability {
        self.inner.planning_capability(input)
    }
    fn is_destructive(&self, input: &Json) -> Option<bool> {
        self.inner.is_destructive(input)
    }
    fn input_schema_property_order(
        &self,
        object_path: &[String],
    ) -> Option<&'static [&'static str]> {
        self.inner.input_schema_property_order(object_path)
    }
    fn preprocess_input(&self, input: &Json) -> Json {
        self.inner.preprocess_input(input)
    }
    fn parse_input(&self, input: &Json) -> Result<Json, ToolError> {
        self.guard.check_before_call()?;
        self.inner.parse_input(input)
    }
    async fn validate_input(&self, input: &Json, ctx: &ToolContext) -> Option<ValidationResult> {
        if let Err(err) = self.guard.check_before_call() {
            return Some(ValidationResult::Err {
                message: String::from_utf8_lossy(&err.message.to_node_utf8()).into_owned(),
                error_code: None,
            });
        }
        self.inner.validate_input(input, ctx).await
    }
    async fn check_permissions(&self, input: &Json, ctx: &ToolContext) -> Option<PermissionResult> {
        self.inner.check_permissions(input, ctx).await
    }
    async fn call(
        &self,
        input: Json,
        ctx: &ToolContext,
        on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.guard.check_before_call()?;
        let tool_name = self.inner.name();
        let read_only_tool = self.inner.is_read_only(&input);
        let read_only_inspection =
            tool_name == "bash" && is_read_only_inspection_bash_command(&input, ctx);
        match self.inner.call(input, ctx, on_progress).await {
            Ok(result) => {
                let failed = result.serializable.is_error == Some(true);
                if let Some(notice) = self.guard.record_outcome(
                    &tool_name,
                    failed,
                    read_only_tool,
                    read_only_inspection,
                ) {
                    Ok(Self::append_notice(result, &notice))
                } else {
                    Ok(result)
                }
            }
            Err(error) => {
                if let Some(notice) = self.guard.record_outcome(
                    &tool_name,
                    true,
                    read_only_tool,
                    read_only_inspection,
                ) {
                    Err(ToolError::new(
                        error
                            .message
                            .concat(&RuntimeString::from("\n\n[Orchestration checkpoint] "))
                            .concat(&RuntimeString::from(notice)),
                    ))
                } else {
                    Err(error)
                }
            }
        }
    }
    async fn call_with_id(
        &self,
        call_id: &RuntimeString,
        input: Json,
        ctx: &ToolContext,
        on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.guard.check_before_call()?;
        let tool_name = self.inner.name();
        let read_only_tool = self.inner.is_read_only(&input);
        let read_only_inspection =
            tool_name == "bash" && is_read_only_inspection_bash_command(&input, ctx);
        match self
            .inner
            .call_with_id(call_id, input, ctx, on_progress)
            .await
        {
            Ok(result) => {
                let failed = result.serializable.is_error == Some(true);
                if let Some(notice) = self.guard.record_outcome(
                    &tool_name,
                    failed,
                    read_only_tool,
                    read_only_inspection,
                ) {
                    Ok(Self::append_notice(result, &notice))
                } else {
                    Ok(result)
                }
            }
            Err(error) => {
                if let Some(notice) = self.guard.record_outcome(
                    &tool_name,
                    true,
                    read_only_tool,
                    read_only_inspection,
                ) {
                    Err(ToolError::new(
                        error
                            .message
                            .concat(&RuntimeString::from("\n\n[Orchestration checkpoint] "))
                            .concat(&RuntimeString::from(notice)),
                    ))
                } else {
                    Err(error)
                }
            }
        }
    }
    fn summarize(&self, input: &Json) -> Option<RuntimeString> {
        self.inner.summarize(input)
    }
    fn to_command_string(&self, input: &Json) -> Option<RuntimeString> {
        self.inner.to_command_string(input)
    }
    fn get_path(&self, input: &Json) -> Option<PathTargets> {
        self.inner.get_path(input)
    }
    fn get_raw_path(&self, input: &Json) -> Option<Json> {
        self.inner.get_raw_path(input)
    }
    fn permission_path_kind(&self) -> Option<PermissionPathKind> {
        self.inner.permission_path_kind()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::build_tool::text_result;
    use crate::tools::builtins::test_ctx::make_ctx;

    struct DummyTool {
        name: &'static str,
        schema: JsonSchema,
        fail: bool,
    }

    impl DummyTool {
        fn erased(name: &'static str, fail: bool) -> Arc<dyn Tool> {
            Arc::new(Self {
                name,
                schema: json!({"type": "object", "properties": {}, "additionalProperties": true})
                    .as_object()
                    .cloned()
                    .unwrap(),
                fail,
            })
        }
    }

    #[async_trait]
    impl Tool for DummyTool {
        fn static_name(&self) -> &str {
            self.name
        }
        fn static_description(&self) -> &str {
            "dummy"
        }
        fn static_input_schema(&self) -> &JsonSchema {
            &self.schema
        }
        fn is_enabled(&self) -> bool {
            true
        }
        fn is_concurrency_safe(&self, _input: &Json) -> bool {
            false
        }
        fn is_read_only(&self, _input: &Json) -> bool {
            self.name == "read"
        }
        fn permission_path_kind(&self) -> Option<PermissionPathKind> {
            match self.name {
                "read" => Some(PermissionPathKind::Read),
                "write" | "edit" => Some(PermissionPathKind::Edit),
                _ => None,
            }
        }
        async fn call(
            &self,
            _input: Json,
            _ctx: &ToolContext,
            _on_progress: Option<ToolProgress>,
        ) -> Result<ToolResult, ToolError> {
            Ok(text_result(
                RuntimeJson::String("done".into()),
                "done",
                self.fail,
            ))
        }
    }

    #[test]
    fn wrappers_preserve_permission_path_kind() {
        let mut planner_tools = vec![
            DummyTool::erased("read", false),
            DummyTool::erased("write", false),
            DummyTool::erased("bash", false),
        ];
        wrap_orchestration_planner_tools(&mut planner_tools);
        assert_eq!(
            planner_tools[0].permission_path_kind(),
            Some(PermissionPathKind::Read)
        );
        assert_eq!(
            planner_tools[1].permission_path_kind(),
            Some(PermissionPathKind::Edit)
        );
        assert_eq!(planner_tools[2].permission_path_kind(), None);

        let guard = OrchestratedExecutionGuard::new(Arc::new(|| false));
        let executor_tools = wrap_orchestrated_executor_tools(
            vec![
                DummyTool::erased("read", false),
                DummyTool::erased("write", false),
                DummyTool::erased("bash", false),
            ],
            guard,
        );
        assert_eq!(
            executor_tools[0].permission_path_kind(),
            Some(PermissionPathKind::Read)
        );
        assert_eq!(
            executor_tools[1].permission_path_kind(),
            Some(PermissionPathKind::Edit)
        );
        assert_eq!(executor_tools[2].permission_path_kind(), None);
    }

    #[test]
    fn planner_gate_refuses_file_edits_while_allowing_read_tools() {
        let mut tools = vec![
            DummyTool::erased("read", false),
            DummyTool::erased("edit", false),
        ];
        wrap_orchestration_planner_tools(&mut tools);
        let empty = RuntimeJson::Object(Default::default());
        assert!(tools[0].parse_input(&empty).is_ok());
        let err = tools[1].parse_input(&empty).unwrap_err();
        assert!(
            String::from_utf8_lossy(&err.message.to_node_utf8()).contains("orchestrate_execution")
        );
    }

    #[tokio::test]
    async fn rebinding_resets_both_stage_locks_without_changing_tool_specs() {
        for (step_limit, fails, expected) in [
            (2, false, ExecutionStopReason::StageCheckpointReached),
            (30, true, ExecutionStopReason::VerificationFailedTwice),
        ] {
            let old = OrchestratedExecutionGuard::with_limits(Arc::new(|| false), step_limit, 2);
            let tools = wrap_orchestrated_executor_tools(
                vec![DummyTool::erased("bash", fails)],
                old.clone(),
            );
            let ctx = make_ctx("/tmp");
            let input = RuntimeJson::Object(Default::default());
            for _ in 0..2 {
                tools[0].call(input.clone(), &ctx, None).await.unwrap();
            }
            assert_eq!(old.stop_reason(), expected);
            assert!(tools[0].parse_input(&input).is_err());
            let specs = |tools: &[Arc<dyn Tool>]| {
                crate::runtime_values::runtime_codec::encode_text(
                    &crate::tools::pool::to_tool_specs(tools),
                )
                .unwrap()
            };
            let previous_specs = specs(&tools);
            let next = OrchestratedExecutionGuard::new(Arc::new(|| false));
            let tools = rebind_orchestrated_executor_tools(tools, next.clone());
            assert_eq!(specs(&tools), previous_specs);
            let parsed = tools[0].parse_input(&input).unwrap();
            tools[0].call(parsed, &ctx, None).await.unwrap();
            assert_eq!(next.steps_used(), 1);
            assert_eq!(next.stop_reason(), ExecutionStopReason::Completed);
            assert_eq!(old.steps_used(), 2);
        }
    }

    #[tokio::test]
    async fn inspection_outcomes_do_not_change_the_failure_streak() {
        let script = "node -e 'process.exit(1)'";
        for (commands, checkpoint) in [
            (
                [
                    (
                        "cd apps/desktop; sed -n '1,20p' main/app.ts; rg -n 'missing_symbol' main/",
                        true,
                    ),
                    (script, true),
                    (script, true),
                ],
                3,
            ),
            (
                [
                    (script, true),
                    ("sed -n '1,10p' Cargo.toml", false),
                    (script, true),
                ],
                3,
            ),
            (
                [("pyright src", true), ("pyright src", true), ("", false)],
                2,
            ),
            ([("false", true), ("false", true), ("", false)], 2),
        ] {
            let guard = OrchestratedExecutionGuard::with_limits(Arc::new(|| false), 30, 2);
            let tools = wrap_orchestrated_executor_tools(
                vec![
                    DummyTool::erased("bash", true),
                    DummyTool::erased("bash", false),
                ],
                guard.clone(),
            );
            let ctx = make_ctx("/tmp");
            for (index, (command, fails)) in commands.into_iter().take(checkpoint).enumerate() {
                let mut input = RuntimeJson::Object(Default::default());
                input
                    .as_object_mut()
                    .unwrap()
                    .insert("command", RuntimeJson::String(command.into()));
                let tool = &tools[usize::from(!fails)];
                if index % 2 == 0 {
                    tool.call(input, &ctx, None).await.unwrap();
                } else {
                    tool.call_with_id(&"call".into(), input, &ctx, None)
                        .await
                        .unwrap();
                }
                assert_eq!(guard.steps_used(), index + 1);
                assert_eq!(
                    guard.stop_reason(),
                    if index + 1 == checkpoint {
                        ExecutionStopReason::VerificationFailedTwice
                    } else {
                        ExecutionStopReason::Completed
                    },
                    "{command}"
                );
            }
        }
    }

    #[tokio::test]
    async fn executor_guard_locks_after_two_consecutive_failures() {
        let guard = OrchestratedExecutionGuard::with_limits(Arc::new(|| false), 30, 2);
        let wrapped =
            wrap_orchestrated_executor_tools(vec![DummyTool::erased("bash", true)], guard.clone());
        let bash = &wrapped[0];
        let ctx = make_ctx("/tmp");
        let empty = RuntimeJson::Object(Default::default());

        let first = bash.call(empty.clone(), &ctx, None).await.unwrap();
        assert_eq!(first.serializable.is_error, Some(true));
        assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);

        let second = bash.call(empty.clone(), &ctx, None).await.unwrap();
        assert_eq!(
            guard.stop_reason(),
            ExecutionStopReason::VerificationFailedTwice
        );
        assert!(second.serializable.model_content.len() >= 2);
        assert!(bash.parse_input(&empty).is_err());
    }

    #[tokio::test]
    async fn executor_guard_locks_on_stage_checkpoint_and_user_interruption() {
        let guard = OrchestratedExecutionGuard::with_limits(Arc::new(|| false), 2, 2);
        let wrapped = wrap_orchestrated_executor_tools(
            vec![
                DummyTool::erased("read", false),
                DummyTool::erased("edit", false),
            ],
            guard.clone(),
        );
        let read = &wrapped[0];
        let edit = &wrapped[1];
        let ctx = make_ctx("/tmp");
        let empty = RuntimeJson::Object(Default::default());

        // Read-only calls do not burn the action-step budget.
        read.call(empty.clone(), &ctx, None).await.unwrap();
        read.call(empty.clone(), &ctx, None).await.unwrap();
        assert_eq!(guard.steps_used(), 2);
        assert_eq!(guard.action_steps_used(), 0);
        assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);
        assert!(read.parse_input(&empty).is_ok());

        // Reaching the action-step limit locks the stage.
        edit.call(empty.clone(), &ctx, None).await.unwrap();
        edit.call(empty.clone(), &ctx, None).await.unwrap();
        assert_eq!(guard.steps_used(), 4);
        assert_eq!(guard.action_steps_used(), 2);
        assert_eq!(
            guard.stop_reason(),
            ExecutionStopReason::StageCheckpointReached
        );
        assert!(read.parse_input(&empty).is_err());

        // Pure read-only loops still stop at the hard total-step ceiling.
        let read_guard = OrchestratedExecutionGuard::with_step_limits(Arc::new(|| false), 2, 3, 2);
        let read_only = wrap_orchestrated_executor_tools(
            vec![DummyTool::erased("read", false)],
            read_guard.clone(),
        );
        for _ in 0..3 {
            read_only[0].call(empty.clone(), &ctx, None).await.unwrap();
        }
        assert_eq!(read_guard.action_steps_used(), 0);
        assert_eq!(read_guard.steps_used(), 3);
        assert_eq!(
            read_guard.stop_reason(),
            ExecutionStopReason::StageCheckpointReached
        );
        assert!(read_only[0].parse_input(&empty).is_err());

        let preempted = OrchestratedExecutionGuard::with_limits(Arc::new(|| true), 30, 2);
        let wrapped_preempt = wrap_orchestrated_executor_tools(
            vec![DummyTool::erased("read", false)],
            preempted.clone(),
        );
        assert!(wrapped_preempt[0].parse_input(&empty).is_err());
        assert_eq!(
            preempted.stop_reason(),
            ExecutionStopReason::InterruptedByUserMessage
        );
    }

    #[tokio::test]
    async fn default_guard_allows_diagnostic_test_runs_and_edit_reset_before_locking() {
        let guard = OrchestratedExecutionGuard::new(Arc::new(|| false));
        let wrapped = wrap_orchestrated_executor_tools(
            vec![
                DummyTool::erased("bash", true),
                DummyTool::erased("edit", false),
            ],
            guard.clone(),
        );
        let failing_bash = &wrapped[0];
        let ok_edit = &wrapped[1];
        let ctx = make_ctx("/tmp");
        let empty = RuntimeJson::Object(Default::default());

        // Three failing diagnostic test runs do not trip the default 4-failure breaker.
        for _ in 0..3 {
            failing_bash.call(empty.clone(), &ctx, None).await.unwrap();
            assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);
        }
        // A successful edit resets the failure streak.
        ok_edit.call(empty.clone(), &ctx, None).await.unwrap();
        assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);

        // Four consecutive failures without recovery still lock the stage.
        for _ in 0..3 {
            failing_bash.call(empty.clone(), &ctx, None).await.unwrap();
            assert_eq!(guard.stop_reason(), ExecutionStopReason::Completed);
        }
        failing_bash.call(empty.clone(), &ctx, None).await.unwrap();
        assert_eq!(
            guard.stop_reason(),
            ExecutionStopReason::VerificationFailedTwice
        );
        assert!(failing_bash.parse_input(&empty).is_err());
    }
}
