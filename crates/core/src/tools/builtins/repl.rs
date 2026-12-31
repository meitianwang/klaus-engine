//! `REPL` — execute JavaScript with programmatic tool access. State persists
//! across calls in one session-scoped context: top-level `await`,
//! `let`/`const` persistence, and last-expression results are provided by the
//! persistent in-process V8 runtime
//! ([`crate::engine::code_mode::runtime::repl_session`]). Every other tool is
//! exposed inside the context as an async function routed through the full
//! engine pipeline (`invoke_tool`), so permissions and hooks still apply to
//! nested calls.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use serde_json::json;

use crate::engine::code_mode::runtime::repl_session::{
    ReplExecOutcome, ReplExecRequest, ReplToolBinding, REPL_DEFAULT_TIMEOUT_MS, REPL_MAX_TIMEOUT_MS,
};
use crate::engine::code_mode::session::{CodeModeSessionProvider, ReplSessionHandle};
use crate::runtime_values::{RuntimeJson, RuntimeObject, RuntimePath, RuntimeString};
use crate::schemas::content::{ContentBlock, OutputBlock};
use crate::schemas::message::Message;
use crate::schemas::rollout::RolloutItem;
use crate::sync_ext::MutexExt;
use crate::tools::build_tool::text_result;
use crate::types::errors::ToolError;
use crate::types::json::{Json, JsonSchema};
use crate::types::permission::{PermissionReason, PermissionResult};
use crate::types::tool::{
    BoxFuture, InvokeToolFn, InvokeToolResult, Tool, ToolContext, ToolProgress, ToolResult,
};

/// A name → identifier-safe key for the `tools` bridge (most engine tool names
/// already are): every unit outside `[A-Za-z0-9_$]` becomes `_`.
fn normalize_tool_name(name: &RuntimeString) -> RuntimeString {
    RuntimeString::from_utf16(
        name.as_utf16()
            .iter()
            .map(|unit| {
                let ascii = u8::try_from(*unit).ok();
                if ascii.is_some_and(|value| {
                    value.is_ascii_alphanumeric() || value == b'_' || value == b'$'
                }) {
                    *unit
                } else {
                    u16::from(b'_')
                }
            })
            .collect::<Vec<_>>(),
    )
}

const REPL_DESCRIPTION: &str = "Execute JavaScript code with access to the session's tools.

REPL is your programming interface to the engine's tools. Use it to loop, branch, and compose tool calls with code.

## How to Use

Write JavaScript that calls the tools available in this session as async functions. Replace the example path with a relevant file:
```javascript
const path = 'src/example.ts'
const content = await read({ path })
if (String(content).includes('oldName')) {
  await edit({ path, oldString: 'oldName', newString: 'newName', replaceAll: true })
}
```

Nested tool calls return their text content. When that text is valid JSON, it is returned as a parsed value; otherwise it is a string.

Batch independent operations in one REPL call when useful. Keep dependent steps sequential, inspect their results, and adapt before continuing. A declared MCP namespace that is still connecting can be called as `mcp__server.tool(args)`; only that namespace's call waits for its real tool definition, at most one minute. Unknown or failed namespaces remain errors. Tools execute through the ordinary permission and hook pipeline.

Rejected nested tool calls include structured `error.kind` (`user-rejected`, `permission-denied`, `timeout`, `cancelled`, `mcp_business`) and `error.detail`. Never retry a call whose `error.kind === 'user-rejected'` — stop immediately and respect the user's decision. Only catch recoverable errors, and never treat a caught failure as a successful result.

## Available Tools

All tools work as async functions: `read`, `write`, `edit`, `glob`, `grep`, `bash`, etc. MCP tools are callable by their full name (e.g. `await mcp__slack__slack_send_message({...})`).

## Tips
- `import`/`require` don't work here — the context is sealed. For filesystem access use `read`/`write`/`glob`; for shell use `bash`.
- Use `Promise.all()` for parallel operations
- Variables persist across REPL calls within the same active session, and reset on session resume, runtime restart, or worktree switch
- Last expression is returned as the result
- `console.log` output is captured as stdout, `console.error` as stderr";

fn repl_input_schema() -> JsonSchema {
    json!({
        "type": "object",
        "properties": {
            "code": {
                "type": "string",
                "description": "JavaScript code to execute. Supports top-level await. State persists across calls within the same active session, and resets on session resume, runtime restart, or worktree switch."
            },
            "description": {
                "type": "string",
                "description": "Clear, concise description of what this script does in active voice (5-10 words). E.g. \"Trace upgrade message to its GrowthBook flag\""
            },
            "timeout": {
                "type": "number",
                "description": "Optional timeout in milliseconds (default 30000, max 600000)"
            }
        },
        "required": ["code"],
        "additionalProperties": false
    })
    .as_object()
    .cloned()
    .unwrap_or_default()
}

/// Assemble the model-visible text for one exec outcome, mirroring the
/// reference result mapping: a bare formatted result when it is the only
/// payload, else labeled sections joined by blank lines.
pub(crate) fn render_repl_text(outcome: &ReplExecOutcome) -> RuntimeString {
    if outcome.stdout.is_empty()
        && outcome.stderr.is_empty()
        && outcome.error.is_none()
        && outcome.result_defined
    {
        return outcome.result_text.clone();
    }
    let mut sections: Vec<RuntimeString> = Vec::new();
    if !outcome.stdout.is_empty() {
        sections.push(RuntimeString::from("stdout:\n").concat(&outcome.stdout));
    }
    if !outcome.stderr.is_empty() {
        sections.push(RuntimeString::from("stderr:\n").concat(&outcome.stderr));
    }
    if let Some(error) = &outcome.error {
        sections.push(RuntimeString::from("error: ").concat(error));
    }
    if outcome.result_defined {
        sections.push(RuntimeString::from("result: ").concat(&outcome.result_text));
    }
    let mut text = RuntimeString::default();
    for (index, section) in sections.iter().enumerate() {
        if index > 0 {
            text = text.concat(&RuntimeString::from("\n\n"));
        }
        text = text.concat(section);
    }
    text
}

/// The structured tool output: `{ code, result, stdout, stderr, error? }`.
fn repl_output(code: &RuntimeString, outcome: &ReplExecOutcome) -> Json {
    let mut output = RuntimeObject::new();
    output.insert("code", RuntimeJson::String(code.clone()));
    output.insert("result", outcome.result.clone());
    output.insert("stdout", RuntimeJson::String(outcome.stdout.clone()));
    output.insert("stderr", RuntimeJson::String(outcome.stderr.clone()));
    if let Some(error) = &outcome.error {
        output.insert("error", RuntimeJson::String(error.clone()));
    }
    RuntimeJson::Object(output)
}

/// First line of the code, bounded at 50 UTF-16 units with an ellipsis
/// (the tool-use summary).
fn code_summary(code: &RuntimeString) -> Option<RuntimeString> {
    let units = code.as_utf16();
    let line_end = units
        .iter()
        .position(|unit| *unit == u16::from(b'\n'))
        .unwrap_or(units.len());
    let mut start = 0;
    while start < line_end && units[start] == u16::from(b' ') {
        start += 1;
    }
    let first_line = code.slice_utf16(start..line_end);
    if first_line.is_empty() {
        return None;
    }
    if first_line.as_utf16().len() > 50 {
        return Some(
            first_line
                .slice_utf16(..49)
                .concat(&RuntimeString::from("\u{2026}")),
        );
    }
    Some(first_line)
}

/// The tool bindings exposed inside the context: every cataloged tool except
/// `REPL` itself, under identifier-safe global names.
fn tool_bindings(ctx: &ToolContext) -> Vec<ReplToolBinding> {
    let Some(catalog) = &ctx.tool_catalog else {
        return Vec::new();
    };
    catalog()
        .into_iter()
        .filter(|entry| entry.name != "REPL")
        .map(|entry| ReplToolBinding {
            key: normalize_tool_name(&entry.name),
            name: entry.name,
        })
        .collect()
}

/// One-shot model-facing explanation emitted on the first `REPL` call after
/// prior in-memory globals were discarded or could not carry over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ReplResetNotice {
    SessionResumed,
    ForkedContext,
    RuntimeRecreated,
    WorkdirChanged { new_cwd: RuntimePath },
}

impl ReplResetNotice {
    pub(crate) fn render(&self) -> RuntimeString {
        match self {
            Self::SessionResumed => RuntimeString::from(
                "[Note: The REPL environment was reset on session resume; in-memory variables from earlier turns were not preserved.]",
            ),
            Self::ForkedContext => RuntimeString::from(
                "[Note: The REPL environment starts fresh in this forked context; in-memory variables from earlier turns were not preserved, and the parent session's REPL state is unaffected.]",
            ),
            Self::RuntimeRecreated => RuntimeString::from(
                "[Note: The REPL runtime restarted and its environment was reset; in-memory variables from earlier calls were not preserved.]",
            ),
            Self::WorkdirChanged { new_cwd } => RuntimeString::from(
                "[Note: Working directory changed to ",
            )
            .concat(new_cwd.as_runtime_string())
            .concat(&RuntimeString::from(
                "; persistent REPL state was cleared, and previously cached relative or old-directory paths may be stale.]",
            )),
        }
    }
}

pub(crate) fn prepend_repl_notice(
    notice: Option<&ReplResetNotice>,
    body: RuntimeString,
) -> RuntimeString {
    let Some(notice) = notice else {
        return body;
    };
    let header = notice.render();
    if body.is_empty() {
        header
    } else {
        header.concat(&RuntimeString::from("\n\n")).concat(&body)
    }
}

pub(crate) fn message_used_repl(message: &Message) -> bool {
    match message {
        Message::Assistant(assistant) => assistant
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolUse(call) if call.name == "REPL")),
        _ => false,
    }
}

pub(crate) fn messages_used_repl(messages: &[Message]) -> bool {
    messages.iter().any(message_used_repl)
}

pub(crate) fn rollout_item_used_repl(item: &RolloutItem) -> bool {
    match item {
        RolloutItem::Message { message } => message_used_repl(message),
        RolloutItem::Compacted(compacted) => compacted
            .replacement_history
            .as_deref()
            .is_some_and(messages_used_repl),
        _ => false,
    }
}

pub(crate) fn rollout_used_repl(raw_items: &[RolloutItem], is_side_task: bool) -> bool {
    crate::engine::agent::fold_retained_rollout_items(raw_items, is_side_task)
        .into_iter()
        .any(|(_, item)| rollout_item_used_repl(item))
}

struct ReplScopeState {
    handle: Option<Arc<dyn ReplSessionHandle>>,
    create_lock: Arc<tokio::sync::Mutex<()>>,
    generation: u64,
    ever_used: bool,
    isolated_cwd: bool,
    pending_notice: Option<(u64, ReplResetNotice)>,
}

impl ReplScopeState {
    fn new(isolated_cwd: bool, initial_notice: Option<ReplResetNotice>) -> Self {
        let ever_used = initial_notice.is_some();
        Self {
            handle: None,
            create_lock: Arc::new(tokio::sync::Mutex::new(())),
            generation: 0,
            ever_used,
            isolated_cwd,
            pending_notice: initial_notice.map(|notice| (0, notice)),
        }
    }

    fn clear_for_workdir_change(&mut self, new_cwd: &RuntimePath) -> bool {
        let was_active_or_used = self.handle.is_some() || self.ever_used;
        self.handle = None;
        self.generation += 1;
        if was_active_or_used {
            self.pending_notice = Some((
                self.generation,
                ReplResetNotice::WorkdirChanged {
                    new_cwd: new_cwd.clone(),
                },
            ));
        }
        was_active_or_used
    }

    fn clear_handle(&mut self) {
        self.handle = None;
        self.generation += 1;
    }
}

struct ReplRuntimeState {
    root: ReplScopeState,
    subagents: HashMap<RuntimeString, ReplScopeState>,
}

/// Session-owned registry of persistent `REPL` execution scopes (one root scope
/// plus isolated per-subagent scopes) so parent/child evaluations never share a
/// JS global object and worktree switches can deterministically clear state.
#[doc(hidden)]
pub struct ReplRuntimeController {
    state: StdMutex<ReplRuntimeState>,
}

impl Default for ReplRuntimeController {
    fn default() -> Self {
        Self::new(None)
    }
}

impl ReplRuntimeController {
    pub(crate) fn new(initial_root_notice: Option<ReplResetNotice>) -> Self {
        Self {
            state: StdMutex::new(ReplRuntimeState {
                root: ReplScopeState::new(false, initial_root_notice),
                subagents: HashMap::new(),
            }),
        }
    }

    pub(crate) fn seed_root_notice(&self, notice: ReplResetNotice) {
        let mut state = self.state.lock_recover();
        let generation = state.root.generation;
        state.root.ever_used = true;
        state.root.pending_notice = Some((generation, notice));
    }

    pub(crate) fn ensure_subagent_scope(
        &self,
        scope: &RuntimeString,
        isolated_cwd: bool,
        initial_notice: Option<ReplResetNotice>,
    ) {
        let mut state = self.state.lock_recover();
        state
            .subagents
            .entry(scope.clone())
            .or_insert_with(|| ReplScopeState::new(isolated_cwd, initial_notice));
    }

    pub(crate) fn scope_ever_used(&self, scope: Option<&RuntimeString>) -> bool {
        let state = self.state.lock_recover();
        match scope {
            None => state.root.ever_used || state.root.handle.is_some(),
            Some(id) => state
                .subagents
                .get(id)
                .is_some_and(|entry| entry.ever_used || entry.handle.is_some()),
        }
    }

    /// Drop active REPL runtime handles for the session root and any non-isolated
    /// subagent scopes when the session working directory changes, arming a
    /// one-shot stale-path notice for scopes that had previously used `REPL`.
    /// Returns `true` when the root session had prior or active `REPL` state.
    pub(crate) fn on_workdir_changed(&self, new_cwd: &RuntimePath) -> bool {
        let mut state = self.state.lock_recover();
        let root_affected = state.root.clear_for_workdir_change(new_cwd);
        for subagent in state.subagents.values_mut() {
            if !subagent.isolated_cwd {
                subagent.clear_for_workdir_change(new_cwd);
            }
        }
        root_affected
    }

    pub(crate) fn clear_all(&self) {
        let mut state = self.state.lock_recover();
        state.root.clear_handle();
        for subagent in state.subagents.values_mut() {
            subagent.clear_handle();
        }
    }

    async fn acquire_handle(
        &self,
        scope: Option<&RuntimeString>,
        provider: &Arc<dyn CodeModeSessionProvider>,
    ) -> Result<(Arc<dyn ReplSessionHandle>, u64), String> {
        loop {
            let create_lock = {
                let mut state = self.state.lock_recover();
                let entry = Self::entry_mut(&mut state, scope);
                if let Some(handle) = entry.handle.as_ref() {
                    return Ok((handle.clone(), entry.generation));
                }
                entry.create_lock.clone()
            };
            let _guard = create_lock.lock().await;
            let start_generation = {
                let mut state = self.state.lock_recover();
                let entry = Self::entry_mut(&mut state, scope);
                if let Some(handle) = entry.handle.as_ref() {
                    return Ok((handle.clone(), entry.generation));
                }
                entry.generation
            };
            let created = provider
                .create_repl_session()
                .await
                .map_err(|error| String::from_utf8_lossy(&error.to_node_utf8()).into_owned())?;
            let mut state = self.state.lock_recover();
            let entry = Self::entry_mut(&mut state, scope);
            if entry.generation == start_generation {
                entry.handle = Some(created.clone());
                return Ok((created, start_generation));
            }
        }
    }

    fn finish_exec(
        &self,
        scope: Option<&RuntimeString>,
        exec_generation: u64,
        context_recreated: bool,
    ) -> Option<ReplResetNotice> {
        let mut state = self.state.lock_recover();
        let entry = Self::entry_mut(&mut state, scope);
        entry.ever_used = true;
        if entry
            .pending_notice
            .as_ref()
            .is_some_and(|(armed_generation, _)| *armed_generation <= exec_generation)
        {
            return entry.pending_notice.take().map(|(_, notice)| notice);
        }
        if context_recreated {
            return Some(ReplResetNotice::RuntimeRecreated);
        }
        None
    }

    fn entry_mut<'a>(
        state: &'a mut ReplRuntimeState,
        scope: Option<&RuntimeString>,
    ) -> &'a mut ReplScopeState {
        match scope {
            None => &mut state.root,
            Some(id) => state
                .subagents
                .entry(id.clone())
                .or_insert_with(|| ReplScopeState::new(false, None)),
        }
    }
}

pub(crate) fn rebind_tools_repl_scope(
    tools: &mut [Arc<dyn Tool>],
    runtime: &Arc<ReplRuntimeController>,
    scope: Option<RuntimeString>,
) {
    for slot in tools.iter_mut() {
        if let Some(rebound) = slot.rebind_repl_scope(runtime.clone(), scope.clone()) {
            *slot = rebound;
        }
    }
}

pub struct ReplTool {
    provider: Arc<dyn CodeModeSessionProvider>,
    runtime: Arc<ReplRuntimeController>,
    scope: Option<RuntimeString>,
    input_schema: JsonSchema,
}

/// Construct the `REPL` tool (one persistent JS context per tool instance,
/// or per session/subagent scope when rebound by a [`Session`]) on the carrier
/// the provider selects.
pub fn create_repl_tool(provider: Arc<dyn CodeModeSessionProvider>) -> Arc<dyn Tool> {
    Arc::new(ReplTool {
        provider,
        runtime: Arc::new(ReplRuntimeController::default()),
        scope: None,
        input_schema: repl_input_schema(),
    })
}

#[async_trait]
impl Tool for ReplTool {
    fn rebind_repl_scope(
        &self,
        runtime: Arc<ReplRuntimeController>,
        scope: Option<RuntimeString>,
    ) -> Option<Arc<dyn Tool>> {
        Some(Arc::new(ReplTool {
            provider: self.provider.clone(),
            runtime,
            scope,
            input_schema: self.input_schema.clone(),
        }))
    }

    fn static_name(&self) -> &str {
        "REPL"
    }

    fn static_description(&self) -> &str {
        REPL_DESCRIPTION
    }

    fn static_input_schema(&self) -> &JsonSchema {
        &self.input_schema
    }

    fn input_schema_property_order(
        &self,
        object_path: &[String],
    ) -> Option<&'static [&'static str]> {
        object_path
            .is_empty()
            .then_some(&["code", "description", "timeout"])
    }

    fn static_search_hint(&self) -> Option<&str> {
        Some("execute JavaScript with programmatic tool access")
    }

    fn max_result_size_chars(&self) -> Option<u64> {
        Some(100_000)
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

    fn is_destructive(&self, _input: &Json) -> Option<bool> {
        Some(false)
    }

    async fn check_permissions(
        &self,
        _input: &Json,
        _ctx: &ToolContext,
    ) -> Option<PermissionResult> {
        // The script itself is always allowed to run; every nested tool call
        // is permission-checked individually through `invoke_tool`.
        Some(PermissionResult::Allow {
            updated_input: None,
            reason: PermissionReason::ToolSelfCheck,
        })
    }

    fn summarize(&self, input: &Json) -> Option<RuntimeString> {
        let code = input.get("code").and_then(RuntimeJson::as_string)?;
        code_summary(code)
    }

    async fn call(
        &self,
        input: Json,
        ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        let Some(code) = input.get("code").and_then(RuntimeJson::as_string).cloned() else {
            return Ok(text_result(
                RuntimeJson::Object(RuntimeObject::new()),
                "code is required for REPL",
                true,
            ));
        };
        let timeout_ms = input
            .get("timeout")
            .and_then(RuntimeJson::as_f64)
            .map(|timeout| {
                if timeout.is_finite() && timeout > 0.0 {
                    (timeout as u64).min(REPL_MAX_TIMEOUT_MS)
                } else {
                    0
                }
            })
            .unwrap_or(REPL_DEFAULT_TIMEOUT_MS);
        let (handle, exec_generation) = self
            .runtime
            .acquire_handle(self.scope.as_ref(), &self.provider)
            .await
            .map_err(ToolError::new)?;
        let images: Arc<std::sync::Mutex<Vec<OutputBlock>>> = Arc::default();
        let invoke_tool = ctx.invoke_tool.clone().map(|inner| {
            let images = Arc::clone(&images);
            Arc::new(move |name: RuntimeString, arg: RuntimeJson| {
                let inner = Arc::clone(&inner);
                let images = Arc::clone(&images);
                let future: BoxFuture<'static, Result<InvokeToolResult, ToolError>> =
                    Box::pin(async move {
                        let (name, arg) = if name == "__pending_mcp" {
                            let values = arg
                                .as_array()
                                .ok_or_else(|| ToolError::new("Invalid pending MCP call"))?;
                            let name = values
                                .first()
                                .and_then(RuntimeJson::as_string)
                                .cloned()
                                .ok_or_else(|| {
                                    ToolError::new("Pending MCP tool name is missing")
                                })?;
                            (
                                name,
                                values
                                    .get(1)
                                    .cloned()
                                    .unwrap_or_else(|| RuntimeJson::Object(RuntimeObject::new())),
                            )
                        } else {
                            (name, arg)
                        };
                        let result = inner(name, arg).await?;
                        if !result.is_error {
                            let captured: Vec<OutputBlock> = result
                                .content
                                .iter()
                                .filter(|block| matches!(block, OutputBlock::Image(_)))
                                .cloned()
                                .collect();
                            if !captured.is_empty() {
                                if let Ok(mut guard) = images.lock() {
                                    guard.extend(captured);
                                }
                            }
                        }
                        Ok(result)
                    });
                future
            }) as InvokeToolFn
        });
        let namespaces = ctx
            .pending_namespaces
            .as_ref()
            .map(|list| list())
            .unwrap_or_default();
        let pending: Vec<String> = namespaces
            .iter()
            .filter(|entry| entry.pending || entry.failure.is_none())
            .filter_map(|entry| entry.name.try_to_utf8().ok())
            .collect();
        let bindings = tool_bindings(ctx);
        let known: Vec<String> = bindings
            .iter()
            .filter_map(|entry| entry.key.try_to_utf8().ok())
            .collect();
        let source = if pending.is_empty() {
            code.clone()
        } else {
            RuntimeString::from(format!(
                "__klausInstallPendingMcp({}, {});\n",
                serde_json::to_string(&pending)
                    .map_err(|error| ToolError::new(error.to_string()))?,
                serde_json::to_string(&known).map_err(|error| ToolError::new(error.to_string()))?
            ))
            .concat(&code)
        };
        let mut bindings = bindings;
        if !pending.is_empty() {
            bindings.push(ReplToolBinding {
                key: "__klausInvokePendingMcp".into(),
                name: "__pending_mcp".into(),
            });
        }
        let outcome = handle
            .execute(
                ReplExecRequest {
                    code: source,
                    timeout_ms,
                    tools: bindings,
                },
                invoke_tool,
                &ctx.signal,
            )
            .await
            .map_err(ToolError::new)?;
        let notice = self.runtime.finish_exec(
            self.scope.as_ref(),
            exec_generation,
            outcome.context_recreated,
        );
        let text = prepend_repl_notice(notice.as_ref(), render_repl_text(&outcome));
        let is_error = outcome.error.is_some();
        let mut result = text_result(repl_output(&code, &outcome), text, is_error);
        if let Ok(mut guard) = images.lock() {
            if !guard.is_empty() {
                result.serializable.model_content.extend(guard.drain(..));
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::runtime_json;
    use crate::tools::builtins::test_ctx::make_ctx;
    use crate::types::tool::{ToolCatalogEntry, ToolExposure};
    use std::sync::Mutex;

    macro_rules! rjson {
        ($($json:tt)+) => {{
            runtime_json::parse(&RuntimeString::from(stringify!($($json)+)))
                .expect("test JSON literal must parse as exact runtime JSON")
        }};
    }

    fn rs(value: &str) -> RuntimeString {
        RuntimeString::from(value)
    }

    fn text_of(res: &ToolResult) -> RuntimeString {
        match &res.serializable.model_content[0] {
            OutputBlock::Text(t) => t.text.clone(),
            _ => panic!("expected a text block"),
        }
    }

    fn outcome(
        result_defined: bool,
        result_text: &str,
        stdout: &str,
        stderr: &str,
        error: Option<&str>,
    ) -> ReplExecOutcome {
        ReplExecOutcome {
            result: RuntimeJson::Null,
            result_defined,
            result_text: rs(result_text),
            stdout: rs(stdout),
            stderr: rs(stderr),
            error: error.map(rs),
            context_recreated: false,
        }
    }

    fn recording_invoke(
        calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>>,
    ) -> InvokeToolFn {
        Arc::new(move |name: RuntimeString, arg: RuntimeJson| {
            let calls = calls.clone();
            Box::pin(async move {
                calls.lock().unwrap().push((name.clone(), arg.clone()));
                if name == "boom" {
                    return Ok(InvokeToolResult {
                        is_error: true,
                        failure_kind: None,
                        output: None,
                        content: vec![OutputBlock::Text(crate::schemas::content::TextBlock {
                            text: rs("nested tool exploded"),
                            citations: None,
                            harness_envelope: None,
                            message_id: None,
                            phase: None,
                        })],
                        extra_user_blocks: None,
                    });
                }
                let mut output = RuntimeObject::new();
                output.insert("tool", RuntimeJson::String(name));
                output.insert("arg", arg);
                Ok(InvokeToolResult {
                    is_error: false,
                    failure_kind: None,
                    output: None,
                    content: vec![OutputBlock::Text(crate::schemas::content::TextBlock {
                        text: runtime_json::stringify(&RuntimeJson::Object(output)),
                        citations: None,
                        harness_envelope: None,
                        message_id: None,
                        phase: None,
                    })],
                    extra_user_blocks: None,
                })
            }) as BoxFuture<'static, Result<InvokeToolResult, ToolError>>
        })
    }

    fn repl_ctx(calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>>) -> ToolContext {
        let mut ctx = make_ctx(".");
        ctx.invoke_tool = Some(recording_invoke(calls));
        ctx.tool_catalog = Some(Box::new(|| {
            ["read-file", "boom", "REPL"]
                .into_iter()
                .map(|name| ToolCatalogEntry {
                    name: rs(name),
                    description: rs("d"),
                    search_hint: None,
                    exposure: ToolExposure::Direct,
                    spec: None,
                })
                .collect()
        }));
        ctx
    }

    fn browser_ctx(calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>>) -> ToolContext {
        let mut ctx = make_ctx(".");
        ctx.invoke_tool = Some(recording_invoke(calls));
        ctx.tool_catalog = Some(Box::new(|| {
            [
                "mcp__klaus-browser__ax_state",
                "mcp__klaus-browser__ax_action",
                "mcp__klaus-browser__page_text",
                "REPL",
            ]
            .into_iter()
            .map(|name| ToolCatalogEntry {
                name: rs(name),
                description: rs("d"),
                search_hint: None,
                exposure: ToolExposure::Direct,
                spec: None,
            })
            .collect()
        }));
        ctx
    }

    #[tokio::test]
    async fn repl_projects_wrapped_mcp_results_and_routes_aliases() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let mut ctx = browser_ctx(Default::default());
        ctx.invoke_tool = Some(Arc::new(|name, input| {
            Box::pin(async move {
                let body = if name == "mcp__klaus-browser__ax_state" {
                    "- button: Continue"
                } else {
                    assert_eq!(name, "mcp__klaus-browser__ax_action");
                    assert_eq!(input.get("tab"), Some(&rjson!(1)));
                    r#"{"ok":true}"#
                };
                let block = |text| {
                    OutputBlock::Text(crate::schemas::content::TextBlock {
                        text: rs(text),
                        citations: None,
                        harness_envelope: None,
                        message_id: None,
                        phase: None,
                    })
                };
                let mut entry = RuntimeObject::new();
                entry.insert("type", rjson!("text"));
                entry.insert("text", RuntimeJson::String(rs(body)));
                let mut output = RuntimeObject::new();
                output.insert(
                    "content",
                    RuntimeJson::Array(vec![RuntimeJson::Object(entry)]),
                );
                output.insert("structuredContent", rjson!({"ignored": true}));
                Ok(InvokeToolResult {
                    is_error: false,
                    failure_kind: None,
                    output: Some(RuntimeJson::Object(output)),
                    content: vec![
                        block("Wall time: 0.0142 seconds\nOutput:"),
                        block(body),
                        block("Structured content:\n{\"ignored\":true}"),
                    ],
                    extra_user_blocks: None,
                })
            })
        }));
        let result = tool.call({ let mut input = RuntimeObject::new(); input.insert("code", RuntimeJson::String(rs(r#"
          const a = await globalThis["mcp__klaus-browser__ax_action"]({tab: 1});
          const b = await call_mcp_tool({name: "mcp__klaus-browser__ax_action", arguments: {tab: 1}});
          const state = await call_mcp_tool({server: "klaus-browser", name: "ax_state"});
          return [a.ok, b.ok, state];
        "#))); RuntimeJson::Object(input) }, &ctx, None).await.unwrap();
        assert_eq!(
            result.serializable.output.get("result"),
            Some(&rjson!([true, true, "- button: Continue"]))
        );
    }

    #[tokio::test]
    async fn repl_returns_early_and_persists_initialized_declarations() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = make_ctx(".");
        for (code, expected) in [
            ("return 2;", rjson!(2)),
            (
                "const base = await Promise.resolve(40); function inner() { return 2; } if (base) return base + inner(); 0;",
                rjson!(42),
            ),
            ("base + inner()", rjson!(42)),
        ] {
            let mut input = RuntimeObject::new();
            input.insert("code", RuntimeJson::String(rs(code)));
            let result = tool
                .call(RuntimeJson::Object(input), &ctx, None)
                .await
                .unwrap();
            assert_eq!(result.serializable.output.get("result"), Some(&expected));
        }
        let bare = tool
            .call(
                rjson!({"code": "return; throw new Error('unreachable');"}),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_ne!(bare.serializable.is_error, Some(true));
    }

    #[tokio::test]
    async fn repl_url_globals_resolve_mutate_and_keep_search_params_live() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let result = tool
            .call(
                {
                    let mut input = RuntimeObject::new();
                    input.insert(
                        "code",
                        RuntimeJson::String(rs(r#"
          const url = new URL('../a?b=2&b=3#old', 'https://bücher.example:443/x/y');
          const p = url.searchParams;
          const original = [url.origin, url.port, url.pathname, p.getAll('b')];
          url.search = '?z=x+y';
          p.append('a', '~'); p.set('z', 'two words'); p.sort();
          url.pathname = '/new path'; url.hash = 'new';
          const standalone = new URLSearchParams([['x', '1'], ['x', '2']]);
          standalone.delete('x', '1');
          const visited = [];
          standalone.forEach((v, k) => visited.push(k + v));
          return [original, String(url), p === url.searchParams, [...p],
            URL.canParse('../a', url), URL.canParse('../a'), standalone.size,
            standalone.has('x', '2'), standalone.get('x'), [...standalone.keys()],
            [...standalone.values()], visited, standalone.toString()];
        "#)),
                    );
                    RuntimeJson::Object(input)
                },
                &make_ctx("."),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            result.serializable.output.get("result"),
            Some(&rjson!([
                ["https://xn--bcher-kva.example", "", "/a", ["2", "3"]],
                "https://xn--bcher-kva.example/new%20path?a=%7E&z=two+words#new",
                true,
                [["a", "~"], ["z", "two words"]],
                true,
                false,
                1,
                true,
                "2",
                ["x"],
                ["2"],
                ["x2"],
                "x=2"
            ]))
        );
    }

    // ---- metadata + schema -----------------------------------------------------

    #[test]
    fn tool_exposes_expected_metadata_and_flags() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        assert_eq!(tool.name(), "REPL");
        assert_eq!(
            tool.search_hint(),
            Some(rs("execute JavaScript with programmatic tool access"))
        );
        assert_eq!(tool.max_result_size_chars(), Some(100_000));
        assert!(!tool.is_read_only(&rjson!({})));
        assert!(!tool.is_concurrency_safe(&rjson!({})));
        assert_eq!(tool.is_destructive(&rjson!({})), Some(false));
    }

    #[test]
    fn tool_bindings_bridge_host_mcp_tools_under_identifier_keys() {
        let mut ctx = make_ctx(".");
        ctx.tool_catalog = Some(Box::new(|| {
            [
                "mcp__computer-use__get_app_state",
                "mcp__computer-use__desktop_click",
                "REPL",
            ]
            .into_iter()
            .map(|name| ToolCatalogEntry {
                name: rs(name),
                description: rs("d"),
                search_hint: None,
                exposure: ToolExposure::Direct,
                spec: None,
            })
            .collect()
        }));
        let bindings = tool_bindings(&ctx);
        let keys: Vec<String> = bindings
            .iter()
            .map(|binding| String::from_utf8(binding.key.to_node_utf8()).unwrap())
            .collect();
        let names: Vec<String> = bindings
            .iter()
            .map(|binding| String::from_utf8(binding.name.to_node_utf8()).unwrap())
            .collect();
        assert_eq!(
            keys,
            vec![
                "mcp__computer_use__get_app_state".to_string(),
                "mcp__computer_use__desktop_click".to_string()
            ],
            "host MCP tools enter the REPL under identifier-safe keys"
        );
        assert_eq!(
            names,
            vec![
                "mcp__computer-use__get_app_state".to_string(),
                "mcp__computer-use__desktop_click".to_string()
            ],
            "the routed call keeps the catalog tool name"
        );
    }

    #[test]
    fn schema_matches_exactly() {
        let schema = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ))
        .input_schema();
        assert_eq!(
            schema,
            rjson!({
                "type": "object",
                "properties": {
                    "code": {
                        "type": "string",
                        "description": "JavaScript code to execute. Supports top-level await. State persists across calls within the same active session, and resets on session resume, runtime restart, or worktree switch."
                    },
                    "description": {
                        "type": "string",
                        "description": "Clear, concise description of what this script does in active voice (5-10 words). E.g. \"Trace upgrade message to its GrowthBook flag\""
                    },
                    "timeout": {
                        "type": "number",
                        "description": "Optional timeout in milliseconds (default 30000, max 600000)"
                    }
                },
                "required": ["code"],
                "additionalProperties": false
            })
        );
    }

    #[tokio::test]
    async fn permission_is_always_allow() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = make_ctx(".");
        assert_eq!(
            tool.check_permissions(&rjson!({ "code": "1" }), &ctx).await,
            Some(PermissionResult::Allow {
                updated_input: None,
                reason: PermissionReason::ToolSelfCheck,
            })
        );
    }

    #[test]
    fn summarize_takes_the_first_line_bounded_at_50_units() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        assert_eq!(
            tool.summarize(&rjson!({ "code": "const x = 1\nmore" })),
            Some(rs("const x = 1"))
        );
        let long = format!("{}\nrest", "x".repeat(60));
        let mut input = RuntimeObject::new();
        input.insert("code", RuntimeJson::String(rs(&long)));
        let summary = tool.summarize(&RuntimeJson::Object(input)).unwrap();
        assert_eq!(summary.as_utf16().len(), 50);
        assert_eq!(summary, rs(&format!("{}\u{2026}", "x".repeat(49))));
        assert_eq!(tool.summarize(&rjson!({ "code": "" })), None);
    }

    // ---- text mapping ------------------------------------------------------------

    #[test]
    fn bare_result_renders_without_sections() {
        assert_eq!(
            render_repl_text(&outcome(true, "42", "", "", None)),
            rs("42")
        );
    }

    #[test]
    fn sections_render_in_reference_order() {
        assert_eq!(
            render_repl_text(&outcome(true, "null", "out", "warn", Some("boom"))),
            rs("stdout:\nout\n\nstderr:\nwarn\n\nerror: boom\n\nresult: null")
        );
        assert_eq!(
            render_repl_text(&outcome(false, "", "hi", "", None)),
            rs("stdout:\nhi")
        );
        // Undefined result with no output at all renders as an empty string.
        assert_eq!(render_repl_text(&outcome(false, "", "", "", None)), rs(""));
    }

    // ---- execution (requires a Node interpreter) ---------------------------------

    #[tokio::test]
    async fn state_persists_and_last_expression_is_returned() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let first = tool
            .call(rjson!({ "code": "let counter = 41; counter" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(first.serializable.is_error, Some(false));
        assert_eq!(text_of(&first), "41");
        let second = tool
            .call(rjson!({ "code": "counter + 1" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(text_of(&second), "42");
        assert_eq!(
            second.serializable.output.get("result"),
            Some(&RuntimeJson::from(42.0))
        );
    }

    #[tokio::test]
    async fn top_level_await_and_console_capture_work() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let res = tool
            .call(
                rjson!({ "code": "console.log('working'); console.error('careful'); await Promise.resolve(7)" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            text_of(&res),
            "stdout:\nworking\n\nstderr:\ncareful\n\nresult: 7"
        );
        assert_eq!(res.serializable.is_error, Some(false));
    }

    #[tokio::test]
    async fn errors_are_reported_with_is_error() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let res = tool
            .call(rjson!({ "code": "throw new Error('kaboom')" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(true));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(text.contains("error: Error: kaboom"), "{text}");
        assert!(text.contains("result: null"), "{text}");
    }

    #[tokio::test]
    async fn tools_are_callable_and_route_through_invoke_tool() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(calls.clone());
        let res = tool
            .call(
                rjson!({ "code": "const r = await read_file({ path: 'x' }); r.tool" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(text_of(&res), "read-file");
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, rs("read-file"));
        assert_eq!(recorded[0].1, rjson!({ "path": "x" }));
    }

    // ---- browser prelude ---------------------------------------------------------

    #[tokio::test]
    async fn browser_prelude_routes_helpers_to_bound_host_tools() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = browser_ctx(calls.clone());
        let res = tool
            .call(
                rjson!({ "code": "const r = await browser.getState(); r.tool" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains("mcp__klaus-browser__ax_state"),
            "the helper routes to the bound host tool: {text}"
        );
        assert!(
            text.contains("browser.docs()"),
            "first use prints the API pointer: {text}"
        );
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, rs("mcp__klaus-browser__ax_state"));
        assert_eq!(recorded[0].1, rjson!({}));
    }

    #[tokio::test]
    async fn browser_tab_handles_inject_tab_id_and_map_ax_actions() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = browser_ctx(calls.clone());
        let res = tool
            .call(
                rjson!({ "code": "await browser.getTab(7).ax.click(3, { mouseButton: 'right' }); 'done'" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, rs("mcp__klaus-browser__ax_action"));
        assert_eq!(
            recorded[0].1,
            rjson!({ "action": "click", "elementIndex": 3, "mouseButton": "right", "tabId": 7 })
        );
    }

    #[tokio::test]
    async fn browser_helpers_refuse_clearly_when_host_tools_are_not_bound() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let res = tool
            .call(rjson!({ "code": "await browser.getState()" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(true));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains("not bound in this REPL session"),
            "the refusal names the recovery path: {text}"
        );
    }

    #[tokio::test]
    async fn browser_docs_cover_the_ax_workflow_and_the_note_prints_once() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = browser_ctx(Default::default());
        let docs = tool
            .call(rjson!({ "code": "browser.docs()" }), &ctx, None)
            .await
            .unwrap();
        let text = String::from_utf8(text_of(&docs).to_node_utf8()).unwrap();
        assert!(text.contains("tab.ax.click(index"), "{text}");
        assert!(
            text.contains("call getState() again"),
            "the docs teach index re-derivation: {text}"
        );
        let second = tool
            .call(
                rjson!({ "code": "await browser.getState(); await browser.getState(); 'ok'" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&second).to_node_utf8()).unwrap(),
            "ok",
            "the first-use note does not repeat on later execs"
        );
    }

    #[tokio::test]
    async fn browser_prelude_positional_ax_helpers_and_non_duplicating_write() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let mut ctx = browser_ctx(calls.clone());
        ctx.tool_catalog = Some(Box::new(|| {
            [
                "mcp__klaus-browser__ax_state",
                "mcp__klaus-browser__ax_action",
                "mcp__klaus-browser__navigate",
                "REPL",
            ]
            .into_iter()
            .map(|name| ToolCatalogEntry {
                name: rs(name),
                description: rs("d"),
                search_hint: None,
                exposure: ToolExposure::Direct,
                spec: None,
            })
            .collect()
        }));
        let script = [
            "const tab = browser.getTab(9);",
            "await tab.goto('https://example.invalid');",
            "await tab.ax.click([120, 240], { key: 'super', duration: 0.5 });",
            "await tab.ax.typeText(null, 'hello');",
            "await tab.ax.pressKey(4, 'Return', { duration: 0.5 });",
            "await tab.ax.paste(4, 'clip', { format: 'html' });",
            "await tab.ax.scroll([300, 400], 'down', 2);",
            "await tab.ax.performSecondaryAction(4, 'Expand');",
            "await tab.ax.get('screenshot');",
            "await tab.ax.write('state', { disableDiffing: true });",
        ]
        .join(" ");
        let arg = runtime_json::parse(&rs(&format!(r#"{{ "code": {:?} }}"#, script)))
            .expect("call arg parses");
        let res = tool.call(arg, &ctx, None).await.unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            !text.contains("result:"),
            "ax.write resolves to undefined so the state is not duplicated in result: {text}"
        );
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 9);
        assert_eq!(
            recorded[0],
            (
                rs("mcp__klaus-browser__navigate"),
                rjson!({ "url": "https://example.invalid", "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[1],
            (
                rs("mcp__klaus-browser__ax_action"),
                rjson!({ "action": "click", "point": [120, 240], "key": "super", "duration": 0.5, "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[2],
            (
                rs("mcp__klaus-browser__ax_action"),
                rjson!({ "action": "type_text", "text": "hello", "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[3],
            (
                rs("mcp__klaus-browser__ax_action"),
                rjson!({ "action": "press_key", "elementIndex": 4, "key": "Return", "duration": 0.5, "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[4],
            (
                rs("mcp__klaus-browser__ax_action"),
                rjson!({ "action": "paste", "elementIndex": 4, "text": "clip", "format": "html", "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[5],
            (
                rs("mcp__klaus-browser__ax_action"),
                rjson!({ "action": "scroll", "direction": "down", "point": [300, 400], "pages": 2, "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[6],
            (
                rs("mcp__klaus-browser__ax_action"),
                rjson!({ "action": "secondary_action", "elementIndex": 4, "name": "Expand", "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[7],
            (
                rs("mcp__klaus-browser__ax_state"),
                rjson!({ "mode": "screenshot", "emitImage": false, "tabId": 9 })
            )
        );
        assert_eq!(
            recorded[8],
            (
                rs("mcp__klaus-browser__ax_state"),
                rjson!({ "mode": "state", "disableDiffing": true, "tabId": 9 })
            )
        );
    }

    /// Browser catalog extended with the wait/locator/capability/management
    /// surfaces the navigation, evaluation and capability sugars route through.
    fn browser_ext_ctx(
        calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>>,
    ) -> ToolContext {
        let mut ctx = browser_ctx(calls);
        ctx.tool_catalog = Some(Box::new(|| {
            [
                "mcp__klaus-browser__ax_state",
                "mcp__klaus-browser__ax_action",
                "mcp__klaus-browser__page_text",
                "mcp__klaus-browser__wait_for",
                "mcp__klaus-browser__locator",
                "mcp__klaus-browser__capabilities",
                "mcp__klaus-browser__management",
                "mcp__klaus-browser__tabs",
                "REPL",
            ]
            .into_iter()
            .map(|name| ToolCatalogEntry {
                name: rs(name),
                description: rs("d"),
                search_hint: None,
                exposure: ToolExposure::Direct,
                spec: None,
            })
            .collect()
        }));
        ctx
    }

    #[tokio::test]
    async fn browser_prelude_expect_navigation_arms_the_wait_before_the_action() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = browser_ext_ctx(calls.clone());
        let script = "const first = await browser.expectNavigation(() => browser.action('click', { elementIndex: 3 }), { url: 'https://next*', waitUntil: 'domcontentloaded', timeoutMs: 4321 }); const second = await browser.expectNavigation(() => browser.action('press_key', { key: 'Return' })); first.tool + '|' + second.tool";
        let arg = runtime_json::parse(&rs(&format!(r#"{{ "code": {:?} }}"#, script)))
            .expect("call arg parses");
        let res = tool.call(arg, &ctx, None).await.unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains("mcp__klaus-browser__ax_action|mcp__klaus-browser__ax_action"),
            "expectNavigation resolves to the action result: {text}"
        );
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 4);
        assert_eq!(
            recorded[0],
            (
                rs("mcp__klaus-browser__wait_for"),
                rjson!({ "url": "https://next*", "loadState": "domcontentloaded", "timeoutMs": 4321 })
            )
        );
        assert_eq!(
            recorded[1],
            (
                rs("mcp__klaus-browser__ax_action"),
                rjson!({ "action": "click", "elementIndex": 3 })
            )
        );
        assert_eq!(
            recorded[2],
            (
                rs("mcp__klaus-browser__wait_for"),
                rjson!({ "loadState": "load" })
            )
        );
        assert_eq!(recorded[3].0, rs("mcp__klaus-browser__ax_action"));
    }

    #[tokio::test]
    async fn browser_prelude_locator_eval_sugar_serializes_function_and_arg() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = browser_ext_ctx(calls.clone());
        let script = "await browser.locatorEval({ role: 'button', name: 'Go' }, (el, arg) => el.id + arg, 7); await browser.locatorEvalAll('#rows .row', function (els, arg) { return els.length; }, 'x', { limit: 5 }); 'done'";
        let arg = runtime_json::parse(&rs(&format!(r#"{{ "code": {:?} }}"#, script)))
            .expect("call arg parses");
        let res = tool.call(arg, &ctx, None).await.unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(
            recorded[0],
            (
                rs("mcp__klaus-browser__locator"),
                rjson!({ "role": "button", "name": "Go", "action": "evaluate", "script": "(el, arg) => el.id + arg", "scriptKind": "function", "arg": 7 })
            )
        );
        assert_eq!(
            recorded[1],
            (
                rs("mcp__klaus-browser__locator"),
                rjson!({ "selector": "#rows .row", "action": "evaluate_all", "script": "function (els, arg) { return els.length; }", "scriptKind": "function", "arg": "x", "limit": 5 })
            )
        );
    }

    #[tokio::test]
    async fn browser_prelude_capabilities_management_namespaces_are_guarded_and_route() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = browser_ext_ctx(calls.clone());
        let script = "const cap = await browser.capabilities.get('management'); const ns = cap.tabs; const guarded = [ns.then, ns.toJSON, ns.toString, ns.hasOwnProperty, ns.constructor].every((v) => v === undefined); await ns.query({ windowId: 2 }); await cap.getAuditTrail(); await browser.capabilities.list(); const tabCap = await browser.getTab(4).capabilities.get('cdp'); const tabUrl = await browser.getTab(4).url(); guarded + ':' + typeof cap.documentation + ':' + tabCap.id + ':' + typeof tabCap.getAuditTrail + ':' + tabUrl";
        let arg = runtime_json::parse(&rs(&format!(r#"{{ "code": {:?} }}"#, script)))
            .expect("call arg parses");
        let res = tool.call(arg, &ctx, None).await.unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains("true:function:cdp:undefined:null"),
            "reserved keys stay inert and non-management capabilities carry no namespace: {text}"
        );
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 6);
        assert_eq!(
            recorded[0],
            (
                rs("mcp__klaus-browser__capabilities"),
                rjson!({ "action": "get", "id": "management" })
            )
        );
        assert_eq!(
            recorded[1],
            (
                rs("mcp__klaus-browser__management"),
                rjson!({ "action": "call", "namespace": "tabs", "method": "query", "args": [{ "windowId": 2 }] })
            )
        );
        assert_eq!(
            recorded[2],
            (
                rs("mcp__klaus-browser__management"),
                rjson!({ "action": "audit_trail" })
            )
        );
        assert_eq!(
            recorded[3],
            (
                rs("mcp__klaus-browser__capabilities"),
                rjson!({ "action": "list" })
            )
        );
        assert_eq!(
            recorded[4],
            (
                rs("mcp__klaus-browser__capabilities"),
                rjson!({ "action": "get", "id": "cdp", "tabId": 4 })
            )
        );
        assert_eq!(
            recorded[5],
            (
                rs("mcp__klaus-browser__tabs"),
                rjson!({ "action": "get", "tabId": 4 })
            )
        );
    }

    #[tokio::test]
    async fn nested_tool_image_blocks_propagate_to_repl_result() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let mut ctx = make_ctx(".");
        ctx.invoke_tool = Some(Arc::new(|_name: RuntimeString, _arg: RuntimeJson| {
            Box::pin(async move {
                Ok(InvokeToolResult {
                    is_error: false,
                    failure_kind: None,
                    output: None,
                    content: vec![
                        OutputBlock::Text(crate::schemas::content::TextBlock {
                            text: rs(
                                "Title: Demo\nURL: https://example.invalid/\n\n[0] button \"Go\"",
                            ),
                            citations: None,
                            harness_envelope: None,
                            message_id: None,
                            phase: None,
                        }),
                        OutputBlock::Image(crate::schemas::content::ImageBlock {
                            detail: None,
                            mime_type: rs("image/jpeg"),
                            base64: rs("aGVsbG8="),
                            source_path: None,
                        }),
                    ],
                    extra_user_blocks: None,
                })
            }) as BoxFuture<'static, Result<InvokeToolResult, ToolError>>
        }));
        ctx.tool_catalog = Some(Box::new(|| {
            ["mcp__klaus-browser__ax_state", "REPL"]
                .into_iter()
                .map(|name| ToolCatalogEntry {
                    name: rs(name),
                    description: rs("d"),
                    search_hint: None,
                    exposure: ToolExposure::Direct,
                    spec: None,
                })
                .collect()
        }));
        let res = tool
            .call(
                rjson!({ "code": "await browser.ax.write('both')" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        assert_eq!(
            res.serializable.model_content.len(),
            2,
            "the text block is followed by the nested tool's image block"
        );
        match &res.serializable.model_content[1] {
            OutputBlock::Image(image) => {
                assert_eq!(image.mime_type, rs("image/jpeg"));
                assert_eq!(image.base64, rs("aGVsbG8="));
            }
            other => panic!("expected an ImageBlock, got {other:?}"),
        }
    }

    // ---- computer prelude ------------------------------------------------------

    /// Like [`recording_invoke`], but tool names listed in `canned` answer with
    /// the given JSON text (parsed back into a value by the binding layer) so
    /// tests can drive prelude logic that reads host payloads.
    fn canned_invoke(
        calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>>,
        canned: &'static [(&'static str, &'static str)],
    ) -> InvokeToolFn {
        Arc::new(move |name: RuntimeString, arg: RuntimeJson| {
            let calls = calls.clone();
            Box::pin(async move {
                let key = String::from_utf8(name.to_node_utf8()).unwrap();
                calls.lock().unwrap().push((name.clone(), arg.clone()));
                let text = match canned.iter().find(|(tool, _)| *tool == key) {
                    Some((_, body)) => rs(body),
                    None => {
                        let mut output = RuntimeObject::new();
                        output.insert("tool", RuntimeJson::String(name));
                        output.insert("arg", arg);
                        runtime_json::stringify(&RuntimeJson::Object(output))
                    }
                };
                Ok(InvokeToolResult {
                    is_error: false,
                    failure_kind: None,
                    output: None,
                    content: vec![OutputBlock::Text(crate::schemas::content::TextBlock {
                        text,
                        citations: None,
                        harness_envelope: None,
                        message_id: None,
                        phase: None,
                    })],
                    extra_user_blocks: None,
                })
            }) as BoxFuture<'static, Result<InvokeToolResult, ToolError>>
        })
    }

    fn computer_ctx_with(
        calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>>,
        canned: &'static [(&'static str, &'static str)],
    ) -> ToolContext {
        let mut ctx = make_ctx(".");
        ctx.invoke_tool = Some(canned_invoke(calls, canned));
        ctx.tool_catalog = Some(Box::new(|| {
            [
                "mcp__computer-use__list_apps",
                "mcp__computer-use__get_app_state",
                "mcp__computer-use__click",
                "mcp__computer-use__desktop_click",
                "mcp__klaus-browser__list_connected_browsers",
                "mcp__klaus-browser__resolve_tab",
                "mcp__klaus-browser__ax_state",
                "mcp__klaus-browser__ax_action",
                "REPL",
            ]
            .into_iter()
            .map(|name| ToolCatalogEntry {
                name: rs(name),
                description: rs("d"),
                search_hint: None,
                exposure: ToolExposure::Direct,
                spec: None,
            })
            .collect()
        }));
        ctx
    }

    #[tokio::test]
    async fn computer_get_state_aggregates_apps_and_browsers() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = computer_ctx_with(calls.clone(), &[]);
        let res = tool
            .call(
                rjson!({ "code": "const s = await computer.getState(); JSON.stringify({ apps: s.apps, browsers: s.browsers, errors: s.errors ?? null })" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 2, "exactly one call per surface");
            assert_eq!(recorded[0].0, rs("mcp__computer-use__list_apps"));
            assert_eq!(recorded[0].1, rjson!({}));
            assert_eq!(
                recorded[1].0,
                rs("mcp__klaus-browser__list_connected_browsers")
            );
            assert_eq!(recorded[1].1, rjson!({ "tabs": true }));
        }
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains("mcp__computer-use__list_apps"),
            "the app surface result passes through into the inventory: {text}"
        );
        assert!(
            text.contains(r#""browsers":[]"#),
            "a browser payload without an inventory list yields an empty list: {text}"
        );
        assert!(
            text.contains("computer.docs()"),
            "first use prints the API pointer: {text}"
        );
    }

    #[tokio::test]
    async fn computer_get_state_isolates_an_unbound_surface() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let mut ctx = make_ctx(".");
        ctx.invoke_tool = Some(canned_invoke(calls.clone(), &[]));
        ctx.tool_catalog = Some(Box::new(|| {
            ["mcp__computer-use__list_apps", "REPL"]
                .into_iter()
                .map(|name| ToolCatalogEntry {
                    name: rs(name),
                    description: rs("d"),
                    search_hint: None,
                    exposure: ToolExposure::Direct,
                    spec: None,
                })
                .collect()
        }));
        let res = tool
            .call(
                rjson!({ "code": "const s = await computer.getState(); JSON.stringify({ hasApps: s.apps !== undefined, errors: s.errors ?? [] })" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(text.contains(r#""hasApps":true"#), "{text}");
        assert!(
            text.contains("Browsers:"),
            "the unbound browser surface lands in errors without dropping apps: {text}"
        );
        assert!(text.contains("not bound in this REPL session"), "{text}");
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, rs("mcp__computer-use__list_apps"));
    }

    #[tokio::test]
    async fn computer_get_tab_resolves_a_mention_to_a_scoped_handle() {
        const MENTION: &str = "plugin://browser@klaus-bundled?mention=tab-v1&source=extension&browserId=chrome:abc123&tabId=42&title=Example&url=https%3A%2F%2Fexample.invalid%2F";
        const CANNED: &[(&str, &str)] = &[(
            "mcp__klaus-browser__resolve_tab",
            r#"{"value":{"browserId":"chrome:abc123","tabId":42,"title":"Example","url":"https://example.invalid/"}}"#,
        )];
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = computer_ctx_with(calls.clone(), CANNED);
        let code = format!(
            "const t = await computer.getTab('{}'); await t.ax.click(3); JSON.stringify({{ browserId: t.browserId, tabId: t.id, title: t.title }})",
            MENTION
        );
        let arg = runtime_json::parse(&rs(&format!(r#"{{ "code": {:?} }}"#, code)))
            .expect("call arg parses");
        let res = tool.call(arg, &ctx, None).await.unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let expected_mention =
            runtime_json::parse(&rs(&format!(r#"{{ "mention": {:?} }}"#, MENTION)))
                .expect("expected arg parses");
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert_eq!(recorded[0].0, rs("mcp__klaus-browser__resolve_tab"));
            assert_eq!(recorded[0].1, expected_mention);
            assert_eq!(recorded[1].0, rs("mcp__klaus-browser__ax_action"));
            assert_eq!(
                recorded[1].1,
                rjson!({ "action": "click", "elementIndex": 3, "tabId": 42, "browserId": "chrome:abc123" })
            );
        }
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains(r#""browserId":"chrome:abc123""#),
            "the handle keeps the resolved browser scope: {text}"
        );
        assert!(text.contains(r#""tabId":42"#), "{text}");
    }

    #[tokio::test]
    async fn computer_get_tab_matches_a_url_against_the_inventory() {
        const CANNED: &[(&str, &str)] = &[(
            "mcp__klaus-browser__list_connected_browsers",
            r#"{"value":{"browsers":[{"id":"iab","browserId":"iab","name":"Built-in browser","type":"iab","available":true,"tabs":[{"id":5,"title":"A","url":"https://a.invalid/","active":true}]},{"id":"chrome:x1","browserId":"chrome:x1","name":"Chrome","type":"chrome","available":true,"tabs":[{"id":9,"title":"B","url":"https://b.invalid/"}]}],"selectedBrowserId":"iab"}}"#,
        )];
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = computer_ctx_with(calls.clone(), CANNED);
        let res = tool
            .call(
                rjson!({ "code": "const t = await computer.getTab({ url: 'https://b.invalid/' }); await t.ax.getState(); JSON.stringify({ browserId: t.browserId, tabId: t.id, title: t.title })" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        {
            let recorded = calls.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert_eq!(
                recorded[0].0,
                rs("mcp__klaus-browser__list_connected_browsers")
            );
            assert_eq!(recorded[0].1, rjson!({ "tabs": true }));
            assert_eq!(recorded[1].0, rs("mcp__klaus-browser__ax_state"));
            assert_eq!(
                recorded[1].1,
                rjson!({ "tabId": 9, "browserId": "chrome:x1" })
            );
        }
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(text.contains(r#""browserId":"chrome:x1""#), "{text}");
        assert!(text.contains(r#""title":"B""#), "{text}");

        let miss = tool
            .call(
                rjson!({ "code": "await computer.getTab({ url: 'https://miss.invalid/' }); 'unreachable'" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(miss.serializable.is_error, Some(true));
        let miss_text = String::from_utf8(text_of(&miss).to_node_utf8()).unwrap();
        assert!(
            miss_text.contains("No open tab matches"),
            "a URL miss fails with an actionable inventory pointer: {miss_text}"
        );
    }

    #[tokio::test]
    async fn computer_get_app_scopes_the_flat_native_tools() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = computer_ctx_with(calls.clone(), &[]);
        let res = tool
            .call(
                rjson!({ "code": "const app = computer.getApp('Safari'); await app.state({ disable_diff: true }); await app.click({ element_index: 3 }); 'done'" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].0, rs("mcp__computer-use__get_app_state"));
        assert_eq!(
            recorded[0].1,
            rjson!({ "app": "Safari", "disable_diff": true })
        );
        assert_eq!(recorded[1].0, rs("mcp__computer-use__click"));
        assert_eq!(
            recorded[1].1,
            rjson!({ "app": "Safari", "element_index": 3 })
        );
    }

    #[tokio::test]
    async fn computer_desktop_handle_routes_to_the_full_desktop_tools() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = computer_ctx_with(calls.clone(), &[]);
        let res = tool
            .call(
                rjson!({ "code": "await computer.desktop.click({ x: 1, y: 2 }); 'done'" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, rs("mcp__computer-use__desktop_click"));
        assert_eq!(recorded[0].1, rjson!({ "x": 1, "y": 2 }));
    }

    #[tokio::test]
    async fn browser_tab_handles_accept_a_browser_scope() {
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = browser_ctx(calls.clone());
        let res = tool
            .call(
                rjson!({ "code": "await browser.getTab(7, { browserId: 'chrome:x1' }).ax.click(3); 'done'" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, rs("mcp__klaus-browser__ax_action"));
        assert_eq!(
            recorded[0].1,
            rjson!({ "action": "click", "elementIndex": 3, "tabId": 7, "browserId": "chrome:x1" })
        );
    }

    #[tokio::test]
    async fn computer_docs_cover_the_inventory_and_tab_targeting() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = computer_ctx_with(Default::default(), &[]);
        let docs = tool
            .call(rjson!({ "code": "computer.docs()" }), &ctx, None)
            .await
            .unwrap();
        let text = String::from_utf8(text_of(&docs).to_node_utf8()).unwrap();
        assert!(text.contains("computer.getState()"), "{text}");
        assert!(text.contains("computer.getTab(target"), "{text}");
        assert!(
            text.contains("tab @-mention URI"),
            "the docs teach verbatim mention passing: {text}"
        );
        assert!(
            text.contains("never substitute another tab"),
            "the docs carry the no-substitution rule: {text}"
        );
    }

    #[tokio::test]
    async fn nested_tool_errors_are_aggregated_into_the_error_text() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let res = tool
            .call(rjson!({ "code": "await boom({})" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(true));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains("Inner tool errors (likely root cause):\n- boom: nested tool exploded"),
            "{text}"
        );
    }

    #[tokio::test]
    async fn pending_tool_calls_at_script_end_warn_on_stderr() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let res = tool
            .call(
                rjson!({ "code": "read_file({ path: 'x' }); 'done'" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains(
                "\u{26a0} 1 tool call(s) still pending at script end \u{2014} results discarded: read-file. Add 'await'."
            ),
            "{text}"
        );
    }

    #[tokio::test]
    async fn async_timeout_returns_the_script_time_message_and_keeps_the_session() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        // Seed state, then hit an unbounded await with a tiny budget.
        tool.call(rjson!({ "code": "let kept = 'alive'" }), &ctx, None)
            .await
            .unwrap();
        let res = tool
            .call(
                rjson!({ "code": "await new Promise(() => {})", "timeout": 200 }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(true));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains(
                "REPL execution timed out after 200ms of script time (inner tool calls excluded)."
            ),
            "{text}"
        );
        // The context survived the async timeout.
        let after = tool
            .call(rjson!({ "code": "kept" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(text_of(&after), "alive");
    }

    #[tokio::test]
    async fn script_budget_pauses_while_nested_tool_calls_are_in_flight() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let calls: std::sync::Arc<Mutex<Vec<(RuntimeString, RuntimeJson)>>> = Default::default();
        let mut ctx = repl_ctx(calls.clone());
        // The nested call (900ms) outlives the script budget (500ms): tool
        // time must not be charged against the budget, so the exec succeeds.
        let slow_calls = calls.clone();
        ctx.invoke_tool = Some(Arc::new(move |name: RuntimeString, arg: RuntimeJson| {
            let calls = slow_calls.clone();
            Box::pin(async move {
                calls.lock().unwrap().push((name.clone(), arg.clone()));
                tokio::time::sleep(std::time::Duration::from_millis(900)).await;
                let mut output = RuntimeObject::new();
                output.insert("tool", RuntimeJson::String(name));
                Ok(InvokeToolResult {
                    is_error: false,
                    failure_kind: None,
                    output: None,
                    content: vec![OutputBlock::Text(crate::schemas::content::TextBlock {
                        text: runtime_json::stringify(&RuntimeJson::Object(output)),
                        citations: None,
                        harness_envelope: None,
                        message_id: None,
                        phase: None,
                    })],
                    extra_user_blocks: None,
                })
            }) as BoxFuture<'static, Result<InvokeToolResult, ToolError>>
        }));
        let res = tool
            .call(
                rjson!({ "code": "const r = await read_file({ path: 'x' }); r.tool", "timeout": 500 }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        assert_eq!(text_of(&res), "read-file");
        let recorded = calls.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, rs("read-file"));
    }

    #[tokio::test]
    async fn sync_hang_is_interrupted_and_the_context_survives() {
        let tool = ReplTool {
            provider: Arc::new(crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider),
            runtime: Arc::new(ReplRuntimeController::default()),
            scope: None,
            input_schema: repl_input_schema(),
        };
        let ctx = repl_ctx(Default::default());
        let before = tool
            .call(rjson!({ "code": "const kept = 7; kept" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(text_of(&before), "7");
        let res = tool
            .call(rjson!({ "code": "for(;;) {}", "timeout": 200 }), &ctx, None)
            .await
            .unwrap();
        // The isolate watchdog interrupts the synchronous loop and the exec
        // surfaces the script-time budget message.
        assert_eq!(res.serializable.is_error, Some(true));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(
            text.contains("REPL execution timed out after 200ms of script time"),
            "{text}"
        );
        // The persistent context survives the watchdog: state declared before
        // the hang is still visible and later calls evaluate normally.
        let after = tool
            .call(rjson!({ "code": "kept + 1" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(text_of(&after), "8");
    }

    #[tokio::test]
    async fn abort_signal_interrupts_execution() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        ctx.signal.cancel();
        let res = tool
            .call(
                rjson!({ "code": "await new Promise(() => {})" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(true));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(text.contains("REPL execution interrupted"), "{text}");
    }

    #[tokio::test]
    async fn top_level_await_persists_declarations_and_returns_last_expression() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let first = tool
            .call(
                rjson!({ "code": "const base = await Promise.resolve(40); base + 2" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(text_of(&first), "42");
        let second = tool
            .call(rjson!({ "code": "base" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(text_of(&second), "40");
    }

    #[tokio::test]
    async fn console_capture_splits_stdout_and_stderr() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let res = tool
            .call(
                rjson!({ "code": "console.log('hi', 2); console.error('bad'); 1" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(text.contains("stdout:\nhi 2"), "{text}");
        assert!(text.contains("stderr:\nbad"), "{text}");
        assert!(text.contains("result: 1"), "{text}");
    }

    #[tokio::test]
    async fn result_formatting_matches_the_inspect_contract() {
        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let ctx = repl_ctx(Default::default());
        let nested = tool
            .call(rjson!({ "code": "({ a: { b: [1, 2] } })" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(text_of(&nested), "{ a: { b: [ 1, 2 ] } }");
        let plain = tool
            .call(rjson!({ "code": "({ only: 'strings' })" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(text_of(&plain), "only:\nstrings");
        let cycle = tool
            .call(
                rjson!({ "code": "const o = {}; o.self = o; o" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        let text = String::from_utf8(text_of(&cycle).to_node_utf8()).unwrap();
        assert!(text.contains("[Circular *1]"), "{text}");
    }

    fn repl_tool_with_runtime(runtime: &Arc<ReplRuntimeController>) -> Arc<dyn Tool> {
        let mut tools = vec![create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ))];
        rebind_tools_repl_scope(&mut tools, runtime, None);
        tools.pop().unwrap()
    }

    #[tokio::test]
    async fn fresh_session_first_and_subsequent_repl_calls_emit_no_reset_notice() {
        let runtime = Arc::new(ReplRuntimeController::default());
        let tool = repl_tool_with_runtime(&runtime);
        let ctx = repl_ctx(Default::default());
        let first = tool
            .call(rjson!({ "code": "const saved = 41; saved" }), &ctx, None)
            .await
            .unwrap();
        let first_text = String::from_utf8(text_of(&first).to_node_utf8()).unwrap();
        assert_eq!(first_text, "41");
        assert!(!first_text.contains("[Note:"), "{first_text}");

        let second = tool
            .call(rjson!({ "code": "saved + 1" }), &ctx, None)
            .await
            .unwrap();
        let second_text = String::from_utf8(text_of(&second).to_node_utf8()).unwrap();
        assert_eq!(second_text, "42");
        assert!(!second_text.contains("[Note:"), "{second_text}");
    }

    #[tokio::test]
    async fn resumed_and_forked_scopes_prepend_reset_notice_once_even_when_reference_error_occurs()
    {
        let resumed_runtime = Arc::new(ReplRuntimeController::default());
        resumed_runtime.seed_root_notice(ReplResetNotice::SessionResumed);
        let resumed_tool = repl_tool_with_runtime(&resumed_runtime);
        let ctx = repl_ctx(Default::default());
        let first_resumed = resumed_tool
            .call(rjson!({ "code": "saved" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(first_resumed.serializable.is_error, Some(true));
        let first_resumed_text = String::from_utf8(text_of(&first_resumed).to_node_utf8()).unwrap();
        assert!(
            first_resumed_text.starts_with(
                "[Note: The REPL environment was reset on session resume; in-memory variables from earlier turns were not preserved.]\n\n"
            ),
            "{first_resumed_text}"
        );
        assert!(
            first_resumed_text.contains("ReferenceError: saved is not defined"),
            "{first_resumed_text}"
        );

        let second_resumed = resumed_tool
            .call(rjson!({ "code": "const saved = 99; saved" }), &ctx, None)
            .await
            .unwrap();
        let second_resumed_text =
            String::from_utf8(text_of(&second_resumed).to_node_utf8()).unwrap();
        assert_eq!(second_resumed_text, "99");

        let forked_runtime = Arc::new(ReplRuntimeController::default());
        forked_runtime.seed_root_notice(ReplResetNotice::ForkedContext);
        let forked_tool = repl_tool_with_runtime(&forked_runtime);
        let first_forked = forked_tool
            .call(
                rjson!({ "code": "const branchVal = 7; branchVal" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        let first_forked_text = String::from_utf8(text_of(&first_forked).to_node_utf8()).unwrap();
        assert_eq!(
            first_forked_text,
            "[Note: The REPL environment starts fresh in this forked context; in-memory variables from earlier turns were not preserved, and the parent session's REPL state is unaffected.]\n\n7"
        );
        let second_forked = forked_tool
            .call(rjson!({ "code": "branchVal + 1" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&second_forked).to_node_utf8()).unwrap(),
            "8"
        );
    }

    #[tokio::test]
    async fn workdir_switch_clears_persistent_state_and_emits_stale_path_notice_once() {
        let unused_runtime = Arc::new(ReplRuntimeController::default());
        assert!(
            !unused_runtime
                .on_workdir_changed(&crate::runtime_values::RuntimePath::from("/repo/wt-unused")),
            "switching directories before REPL was ever used must not report cleared state"
        );
        let unused_tool = repl_tool_with_runtime(&unused_runtime);
        let ctx = repl_ctx(Default::default());
        let unused_first = unused_tool
            .call(rjson!({ "code": "1 + 2" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&unused_first).to_node_utf8()).unwrap(),
            "3"
        );

        let runtime = Arc::new(ReplRuntimeController::default());
        let tool = repl_tool_with_runtime(&runtime);
        let established = tool
            .call(
                rjson!({ "code": "const cachedPath = './src/old.ts'; cachedPath" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&established).to_node_utf8()).unwrap(),
            "./src/old.ts"
        );

        assert!(
            runtime.on_workdir_changed(&crate::runtime_values::RuntimePath::from(
                "/repo/wt-feature"
            ))
        );

        let after_switch = tool
            .call(rjson!({ "code": "typeof cachedPath" }), &ctx, None)
            .await
            .unwrap();
        let after_switch_text = String::from_utf8(text_of(&after_switch).to_node_utf8()).unwrap();
        assert_eq!(
            after_switch_text,
            "[Note: Working directory changed to /repo/wt-feature; persistent REPL state was cleared, and previously cached relative or old-directory paths may be stale.]\n\nundefined"
        );

        let follow_up = tool
            .call(rjson!({ "code": "10 + 5" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&follow_up).to_node_utf8()).unwrap(),
            "15"
        );
    }

    #[tokio::test]
    async fn unexpected_runtime_actor_exit_recreates_empty_context_and_notifies_once_unlike_timeout(
    ) {
        use crate::engine::code_mode::runtime::InProcessReplHandle;
        use crate::engine::code_mode::session::{
            CodeModeSession, CodeModeSessionDelegate, CodeModeSessionProviderFuture,
            CodeModeSessionResultFuture,
        };

        struct InspectableInProcessProvider {
            last_handle: Mutex<Option<Arc<InProcessReplHandle>>>,
        }

        impl CodeModeSessionProvider for InspectableInProcessProvider {
            fn create_session<'a>(
                &'a self,
                delegate: Arc<dyn CodeModeSessionDelegate>,
            ) -> CodeModeSessionProviderFuture<'a> {
                Box::pin(async move {
                    let session: Arc<dyn CodeModeSession> = Arc::new(
                        crate::engine::code_mode::runtime::InProcessCodeModeSession::with_delegate(
                            delegate,
                        ),
                    );
                    Ok(session)
                })
            }

            fn create_repl_session<'a>(
                &'a self,
            ) -> CodeModeSessionResultFuture<'a, Arc<dyn ReplSessionHandle>> {
                let handle = Arc::new(InProcessReplHandle::default());
                *self.last_handle.lock().unwrap() = Some(handle.clone());
                Box::pin(async move {
                    let out: Arc<dyn ReplSessionHandle> = handle;
                    Ok(out)
                })
            }
        }

        let provider = Arc::new(InspectableInProcessProvider {
            last_handle: Mutex::new(None),
        });
        let tool = create_repl_tool(provider.clone());
        let ctx = repl_ctx(Default::default());

        let first = tool
            .call(
                rjson!({ "code": "const token = 'alive'; token" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&first).to_node_utf8()).unwrap(),
            "alive"
        );

        let handle = provider
            .last_handle
            .lock()
            .unwrap()
            .clone()
            .expect("handle created");
        handle.drop_actor_for_test().await;

        let recreated = tool
            .call(rjson!({ "code": "typeof token" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&recreated).to_node_utf8()).unwrap(),
            "[Note: The REPL runtime restarted and its environment was reset; in-memory variables from earlier calls were not preserved.]\n\nundefined"
        );

        let rebuilt = tool
            .call(
                rjson!({ "code": "const token = 'rebuilt'; token" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&rebuilt).to_node_utf8()).unwrap(),
            "rebuilt"
        );

        // A script timeout interrupts only the running script; the existing JS
        // context survives and must not emit a false reset notice afterward.
        let timed_out = tool
            .call(rjson!({ "code": "for(;;) {}", "timeout": 120 }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(timed_out.serializable.is_error, Some(true));
        let after_timeout = tool
            .call(rjson!({ "code": "token" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&after_timeout).to_node_utf8()).unwrap(),
            "rebuilt"
        );
    }

    #[tokio::test]
    async fn rebound_subagent_scopes_isolate_globals_and_isolated_cwd_survives_parent_workdir_switch(
    ) {
        use crate::tools::builtins::tool_search::ExposureOverrideTool;
        use crate::types::tool::ToolExposure;

        let runtime = Arc::new(ReplRuntimeController::default());
        let base = ExposureOverrideTool::wrap(
            create_repl_tool(Arc::new(
                crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
            )),
            ToolExposure::Direct,
        );
        let mut root_tools = vec![base];
        rebind_tools_repl_scope(&mut root_tools, &runtime, None);
        let root_repl = root_tools[0].clone();

        runtime.ensure_subagent_scope(&rs("child-shared-cwd"), false, None);
        let mut child_shared_tools = root_tools.clone();
        rebind_tools_repl_scope(
            &mut child_shared_tools,
            &runtime,
            Some(rs("child-shared-cwd")),
        );
        let child_shared_repl = child_shared_tools[0].clone();

        runtime.ensure_subagent_scope(
            &rs("child-worktree"),
            true,
            Some(ReplResetNotice::ForkedContext),
        );
        let mut child_isolated_tools = root_tools.clone();
        rebind_tools_repl_scope(
            &mut child_isolated_tools,
            &runtime,
            Some(rs("child-worktree")),
        );
        let child_isolated_repl = child_isolated_tools[0].clone();

        let ctx = repl_ctx(Default::default());
        let r1 = root_repl
            .call(
                rjson!({ "code": "globalThis.scopeOwner = 'root'; globalThis.scopeOwner" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&r1).to_node_utf8()).unwrap(),
            "root"
        );

        let c1 = child_shared_repl
            .call(
                rjson!({ "code": "const seen = typeof globalThis.scopeOwner; globalThis.scopeOwner = 'child-shared'; seen + ':' + globalThis.scopeOwner" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&c1).to_node_utf8()).unwrap(),
            "undefined:child-shared"
        );

        let c2 = child_isolated_repl
            .call(
                rjson!({ "code": "const seen = typeof globalThis.scopeOwner; globalThis.scopeOwner = 'child-worktree'; seen + ':' + globalThis.scopeOwner" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&c2).to_node_utf8()).unwrap(),
            "[Note: The REPL environment starts fresh in this forked context; in-memory variables from earlier turns were not preserved, and the parent session's REPL state is unaffected.]\n\nundefined:child-worktree"
        );

        // Parent globals stay untouched by both children.
        let r_check = root_repl
            .call(rjson!({ "code": "globalThis.scopeOwner" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&r_check).to_node_utf8()).unwrap(),
            "root"
        );

        // Switching parent workdir clears root and non-isolated child, but
        // leaves the isolated-worktree child's persistent state untouched.
        assert!(runtime
            .on_workdir_changed(&crate::runtime_values::RuntimePath::from("/repo/wt-parent")));

        let r_after = root_repl
            .call(
                rjson!({ "code": "typeof globalThis.scopeOwner" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert!(String::from_utf8(text_of(&r_after).to_node_utf8())
            .unwrap()
            .ends_with("\n\nundefined"));

        let c_shared_after = child_shared_repl
            .call(
                rjson!({ "code": "typeof globalThis.scopeOwner" }),
                &ctx,
                None,
            )
            .await
            .unwrap();
        assert!(String::from_utf8(text_of(&c_shared_after).to_node_utf8())
            .unwrap()
            .ends_with("\n\nundefined"));

        let c_isolated_after = child_isolated_repl
            .call(rjson!({ "code": "globalThis.scopeOwner" }), &ctx, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(text_of(&c_isolated_after).to_node_utf8()).unwrap(),
            "child-worktree"
        );
    }

    #[tokio::test]
    async fn repl_preserves_structured_rejection_kinds_and_details() {
        use crate::types::errors::ToolFailureKind;

        let tool = create_repl_tool(Arc::new(
            crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
        ));
        let desc = tool.description();
        assert!(desc.contains("user-rejected"));
        assert!(desc.contains("Never retry"));
        assert!(desc.contains("never treat a caught failure as a successful result"));

        let mut ctx = repl_ctx(Default::default());
        ctx.tool_catalog = Some(Box::new(|| {
            vec![
                crate::types::tool::ToolCatalogEntry {
                    name: rs("deny_me"),
                    description: rs("requires approval"),
                    exposure: crate::types::tool::ToolExposure::Direct,
                    search_hint: None,
                    spec: None,
                },
                crate::types::tool::ToolCatalogEntry {
                    name: rs("timeout_me"),
                    description: rs("times out"),
                    exposure: crate::types::tool::ToolExposure::Direct,
                    search_hint: None,
                    spec: None,
                },
                crate::types::tool::ToolCatalogEntry {
                    name: rs("cancel_me"),
                    description: rs("cancelled"),
                    exposure: crate::types::tool::ToolExposure::Direct,
                    search_hint: None,
                    spec: None,
                },
                crate::types::tool::ToolCatalogEntry {
                    name: rs("mcp__demo__create_issue"),
                    description: rs("mcp tool"),
                    exposure: crate::types::tool::ToolExposure::Direct,
                    search_hint: None,
                    spec: None,
                },
            ]
        }));
        ctx.invoke_tool = Some(Arc::new(move |name: RuntimeString, _arg: RuntimeJson| {
            Box::pin(async move {
                let (kind, msg) = if name == "deny_me" {
                    (Some(ToolFailureKind::UserRejected), "Denied by user.")
                } else if name == "timeout_me" {
                    (
                        Some(ToolFailureKind::Timeout),
                        "Approval timed out; denied.",
                    )
                } else if name == "cancel_me" {
                    (Some(ToolFailureKind::Cancelled), "Approval was cancelled.")
                } else if name == "mcp__demo__create_issue" {
                    (
                        Some(ToolFailureKind::McpBusiness),
                        "quota exceeded on remote",
                    )
                } else {
                    (None, "plain failure")
                };
                Ok(InvokeToolResult {
                    is_error: true,
                    failure_kind: kind,
                    output: None,
                    content: vec![OutputBlock::Text(crate::schemas::content::TextBlock {
                        text: rs(msg),
                        citations: None,
                        harness_envelope: None,
                        message_id: None,
                        phase: None,
                    })],
                    extra_user_blocks: None,
                })
            }) as BoxFuture<'static, Result<InvokeToolResult, ToolError>>
        }));

        let code = r#"
async function probe(fn) {
  try {
    await fn();
    return null;
  } catch (e) {
    return { name: e.name, kind: e.kind ?? null, detail: e.detail ?? null, message: e.message };
  }
}
({
  userRejected: await probe(() => deny_me({})),
  timeout: await probe(() => timeout_me({})),
  cancelled: await probe(() => cancel_me({})),
  mcp: await probe(() => mcp__demo__create_issue({})),
})
"#;
        let mut input_obj = crate::runtime_values::RuntimeObject::new();
        input_obj.insert("code", RuntimeJson::String(rs(code)));
        let res = tool
            .call(RuntimeJson::Object(input_obj), &ctx, None)
            .await
            .unwrap();
        assert_eq!(res.serializable.is_error, Some(false));
        let text = String::from_utf8(text_of(&res).to_node_utf8()).unwrap();
        assert!(text.contains("UserRejectedError"), "{text}");
        assert!(text.contains("user-rejected"), "{text}");
        assert!(text.contains("Denied by user."), "{text}");
        assert!(text.contains("TimeoutError"), "{text}");
        assert!(text.contains("timeout"), "{text}");
        assert!(text.contains("CancelledError"), "{text}");
        assert!(text.contains("cancelled"), "{text}");
        assert!(text.contains("McpToolError"), "{text}");
        assert!(text.contains("mcp_business"), "{text}");
        assert!(text.contains("quota exceeded on remote"), "{text}");
    }
}
