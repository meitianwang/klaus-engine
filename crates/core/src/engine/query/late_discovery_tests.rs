use super::*;

struct LateTool(&'static str);
#[async_trait::async_trait]
impl Tool for LateTool {
    fn static_name(&self) -> &str {
        self.0
    }
    fn static_description(&self) -> &str {
        "Late registered tool"
    }
    fn input_schema(&self) -> RuntimeJson {
        runtime_json!({"type":"object"})
    }
    fn is_enabled(&self) -> bool {
        true
    }
    fn is_concurrency_safe(&self, _: &RuntimeJson) -> bool {
        true
    }
    fn is_read_only(&self, _: &RuntimeJson) -> bool {
        true
    }
    async fn call(
        &self,
        _: RuntimeJson,
        _: &ToolContext,
        _: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        Ok(text_result(RuntimeJson::Null, self.0, false))
    }
}

#[tokio::test]
async fn late_namespace_alias_is_canonical_before_permission_and_execution() {
    let tool: Arc<dyn Tool> = Arc::new(LateTool("mcp__docs__read"));
    let mut params = mk_params(vec![user_msg("read documents")], vec![]);
    params.tool_context_base = Arc::new(move || {
        let mut ctx = make_test_ctx("/tmp");
        let tool = tool.clone();
        ctx.await_tool = Some(Arc::new(move |_| {
            let tool = tool.clone();
            Box::pin(async move { Ok(vec![tool]) })
        }));
        ctx
    });
    let mut first = ev::tool_use("late", "MCP.Docs.Read", &runtime_json!({}));
    first.push(ev::stop(Some(ModelStopReason::ToolUse), None));
    let events = query(
        params,
        deps_with(scripted_call_model(vec![
            first,
            vec![ev::text("done"), ev::stop(None, None)],
        ])),
    )
    .collect::<Vec<_>>()
    .await;
    assert!(events.iter().any(|event| matches!(event, EngineEvent::ItemCompleted { item: ThreadItem::ToolCall { tool_name, error: None, status: ItemStatus::Completed, .. }, .. }
        if tool_name == "mcp__docs__read")), "{events:?}");
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EngineEvent::TurnFailed { .. })),
        "{events:?}"
    );
}
