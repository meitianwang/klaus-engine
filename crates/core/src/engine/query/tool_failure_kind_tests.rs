//! Regression tests verifying that `tool_dispatch` preserves structured
//! `ToolFailureKind` values across nested `invoke_tool` calls and never
//! misclassifies timeouts, cancellations, missing approval handlers, or policy
//! denials as `UserRejected`.

use super::*;
use crate::permission::engine::PermissionDecision;
use crate::types::errors::ToolFailureKind;
use crate::types::permission::{PermissionReason, PermissionResult};
use crate::types::tool::{Tool, ToolContext, ToolProgress, ToolResult};
use async_trait::async_trait;

fn empty_object() -> RuntimeJson {
    RuntimeJson::Object(RuntimeObject::new())
}

struct ProbeParentTool {
    target_tool: &'static str,
    observed: Arc<Mutex<Option<Option<ToolFailureKind>>>>,
    schema: JsonSchema,
}

#[async_trait]
impl Tool for ProbeParentTool {
    fn static_name(&self) -> &str {
        "probe_parent"
    }
    fn static_description(&self) -> &str {
        "invokes a nested tool and records its failure_kind"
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
        true
    }
    async fn call(
        &self,
        _input: Json,
        ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        let invoke = ctx.invoke_tool.as_ref().expect("invoke_tool callback");
        let res = invoke(self.target_tool.into(), empty_object()).await?;
        assert!(res.is_error, "expected nested call to fail");
        *self.observed.lock().unwrap() = Some(res.failure_kind);
        Ok(text_result(Json::Null, "probed", false))
    }
}

struct GuardedTargetTool {
    name: &'static str,
    decision: PermissionDecision,
    mcp_server: Option<&'static str>,
    is_error_result: bool,
    schema: JsonSchema,
}

#[async_trait]
impl Tool for GuardedTargetTool {
    fn static_name(&self) -> &str {
        self.name
    }
    fn static_description(&self) -> &str {
        "guarded target tool"
    }
    fn static_input_schema(&self) -> &JsonSchema {
        &self.schema
    }
    fn mcp_server(&self) -> Option<RuntimeString> {
        self.mcp_server.map(RuntimeString::from)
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
    async fn check_permissions(
        &self,
        _input: &Json,
        _ctx: &ToolContext,
    ) -> Option<PermissionResult> {
        Some(match &self.decision {
            PermissionDecision::Allow { input, reason } => PermissionResult::Allow {
                updated_input: Some(input.clone()),
                reason: reason.clone(),
            },
            PermissionDecision::Ask {
                message,
                input,
                reason,
                suggestions,
            } => PermissionResult::Ask {
                message: message.clone().into(),
                updated_input: Some(input.clone()),
                reason: reason.clone(),
                suggestions: suggestions.clone(),
            },
            PermissionDecision::Deny { message, reason } => PermissionResult::Deny {
                message: message.clone().into(),
                reason: reason.clone(),
            },
            PermissionDecision::Fatal { .. } => unreachable!(),
        })
    }
    async fn call(
        &self,
        _input: Json,
        _ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        Ok(text_result(
            Json::Null,
            if self.is_error_result {
                "remote service rejected request"
            } else {
                "ok"
            },
            self.is_error_result,
        ))
    }
}

struct HangingApproval;

#[async_trait]
impl ApprovalHandler for HangingApproval {
    async fn approve(&self, _request: ApprovalRequest, _signal: AbortSignal) -> ApprovalResponse {
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        ApprovalResponse::Deny { message: None }
    }
}

struct CancellingApproval {
    signal: AbortSignal,
}

#[async_trait]
impl ApprovalHandler for CancellingApproval {
    async fn approve(&self, _request: ApprovalRequest, _signal: AbortSignal) -> ApprovalResponse {
        self.signal.cancel();
        ApprovalResponse::Deny { message: None }
    }
}

fn stream_tool_call(id: &str, name: &str, json_args: &str) -> Vec<ModelStreamEvent> {
    let parsed = crate::runtime_values::runtime_json::parse(&RuntimeString::from(json_args))
        .expect("valid test tool input json");
    ev::tool_use(id, name, &parsed)
}

async fn run_nested_probe(
    target: Arc<dyn Tool>,
    approval_handler: Option<Arc<dyn ApprovalHandler>>,
    approval_timeout_ms: Option<u64>,
    signal: AbortSignal,
) -> Option<ToolFailureKind> {
    let observed = Arc::new(Mutex::new(None));
    let parent: Arc<dyn Tool> = Arc::new(ProbeParentTool {
        target_tool: Box::leak(target.static_name().to_string().into_boxed_str()),
        observed: Arc::clone(&observed),
        schema: JsonSchema::new(),
    });
    let mut first = vec![ev::message_start(None)];
    first.extend(stream_tool_call("tu-parent", "probe_parent", "{}"));
    first.push(ev::stop(Some(ModelStopReason::ToolUse), None));
    let second = vec![
        ev::message_start(None),
        ev::text("done"),
        ev::stop(None, None),
    ];
    let mut params = mk_params(vec![user_msg("run probe")], vec![parent, target]);
    params.permission_engine = Arc::new(crate::permission::engine::StaticPermissionEngine::new(
        &params.config,
    ));
    params.signal = signal;
    params.approval_handler = approval_handler;
    params.config.approval_timeout_ms = approval_timeout_ms;
    let _events = query(params, deps_with(scripted_call_model(vec![first, second])))
        .collect::<Vec<_>>()
        .await;
    let result = observed
        .lock()
        .unwrap()
        .expect("probe_parent should have observed nested failure_kind");
    result
}

#[tokio::test]
async fn nested_tool_dispatch_classifies_user_rejection_timeout_cancel_policy_and_mcp() {
    let ask_tool = || -> Arc<dyn Tool> {
        Arc::new(GuardedTargetTool {
            name: "guarded_op",
            decision: PermissionDecision::Ask {
                message: "Confirm guarded_op?".into(),
                input: empty_object(),
                reason: PermissionReason::SafetyCheck,
                suggestions: None,
            },
            mcp_server: None,
            is_error_result: false,
            schema: JsonSchema::new(),
        })
    };

    // 1. Explicit user deny -> UserRejected.
    let deny_kind = run_nested_probe(
        ask_tool(),
        Some(Arc::new(StaticApproval {
            requests: Arc::new(Mutex::new(Vec::new())),
            response: ApprovalResponse::Deny {
                message: Some("no thanks".into()),
            },
        })),
        None,
        AbortSignal::new(),
    )
    .await;
    assert_eq!(deny_kind, Some(ToolFailureKind::UserRejected));

    // 2. Approval timeout -> Timeout (never UserRejected).
    let timeout_kind = run_nested_probe(
        ask_tool(),
        Some(Arc::new(HangingApproval)),
        Some(20),
        AbortSignal::new(),
    )
    .await;
    assert_eq!(timeout_kind, Some(ToolFailureKind::Timeout));

    // 3. Approval cancelled -> Cancelled (never UserRejected).
    let cancel_signal = AbortSignal::new();
    let cancel_kind = run_nested_probe(
        ask_tool(),
        Some(Arc::new(CancellingApproval {
            signal: cancel_signal.clone(),
        })),
        None,
        cancel_signal,
    )
    .await;
    assert_eq!(cancel_kind, Some(ToolFailureKind::Cancelled));

    // 4. Missing approval handler -> None (never UserRejected).
    let no_handler_kind = run_nested_probe(ask_tool(), None, None, AbortSignal::new()).await;
    assert_eq!(no_handler_kind, None);

    // 5. Static permission deny -> PermissionDenied (never UserRejected).
    let policy_deny_tool: Arc<dyn Tool> = Arc::new(GuardedTargetTool {
        name: "blocked_op",
        decision: PermissionDecision::Deny {
            message: "Blocked by rule".into(),
            reason: PermissionReason::SafetyCheck,
        },
        mcp_server: None,
        is_error_result: false,
        schema: JsonSchema::new(),
    });
    let policy_kind = run_nested_probe(policy_deny_tool, None, None, AbortSignal::new()).await;
    assert_eq!(policy_kind, Some(ToolFailureKind::PermissionDenied));

    // 6. MCP tool returning isError: true -> McpBusiness.
    let mcp_tool: Arc<dyn Tool> = Arc::new(GuardedTargetTool {
        name: "mcp__demo__fail_op",
        decision: PermissionDecision::Allow {
            input: empty_object(),
            reason: PermissionReason::Default,
        },
        mcp_server: Some("demo"),
        is_error_result: true,
        schema: JsonSchema::new(),
    });
    let mcp_kind = run_nested_probe(mcp_tool, None, None, AbortSignal::new()).await;
    assert_eq!(mcp_kind, Some(ToolFailureKind::McpBusiness));
}
