//! Pending MCP bindings use the ordinary nested invocation bridge and retain script scope.
use crate::mcp::pending::PendingMcpNamespace;
use crate::runtime_values::RuntimeJson;
use crate::tools::builtins::test_ctx::make_ctx;
use crate::types::errors::ToolError;
use crate::types::tool::InvokeToolResult;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn pending_namespace_nested_spelling_routes_under_the_declared_server() {
    let mut ctx = make_ctx("/tmp");
    ctx.pending_namespaces = Some(Box::new(|| {
        vec![PendingMcpNamespace {
            name: "mcp__docs__archive".into(),
            pending: true,
            failure: None,
        }]
    }));
    let called = Arc::new(Mutex::new(Vec::new()));
    let recorded = called.clone();
    ctx.invoke_tool = Some(Arc::new(move |name, _args| {
        let recorded = recorded.clone();
        Box::pin(async move {
            recorded.lock().unwrap().push(name);
            Ok(InvokeToolResult {
                output: Some(RuntimeJson::String("ready".into())),
                ..Default::default()
            })
        })
    }));
    let tool = crate::tools::builtins::repl::create_repl_tool(Arc::new(
        crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
    ));
    let input = crate::runtime_values::runtime_json::parse(
        &"{\"code\":\"await mcp.Docs.Archive.Search({query: 'x'})\"}".into(),
    )
    .unwrap();
    let result = tool.call(input, &ctx, None).await.unwrap();
    assert_ne!(
        result.serializable.is_error,
        Some(true),
        "{:?}",
        result.serializable.model_content
    );
    assert_eq!(
        called.lock().unwrap().as_slice(),
        &[crate::runtime_values::RuntimeString::from(
            "mcp__docs__archive__Search"
        )]
    );
}

#[tokio::test]
async fn failed_pending_call_remains_an_error_and_does_not_report_success() {
    let mut ctx = make_ctx("/tmp");
    ctx.pending_namespaces = Some(Box::new(|| {
        vec![PendingMcpNamespace {
            name: "mcp__docs".into(),
            pending: true,
            failure: None,
        }]
    }));
    ctx.invoke_tool = Some(Arc::new(|_, _| {
        Box::pin(async { Err(ToolError::new("MCP server failed")) })
    }));
    let tool = crate::tools::builtins::repl::create_repl_tool(Arc::new(
        crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
    ));
    let input = crate::runtime_values::runtime_json::parse(
        &"{\"code\":\"await mcp__docs.search({})\"}".into(),
    )
    .unwrap();
    let result = tool.call(input, &ctx, None).await.unwrap();
    assert_eq!(result.serializable.is_error, Some(true));
}

#[tokio::test]
async fn ambiguous_pending_server_alias_never_invokes_a_neighbor() {
    let mut ctx = make_ctx("/tmp");
    ctx.pending_namespaces = Some(Box::new(|| {
        ["mcp__foo-bar", "mcp__foo_bar"]
            .map(|name| PendingMcpNamespace {
                name: name.into(),
                pending: true,
                failure: None,
            })
            .to_vec()
    }));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let invoked = calls.clone();
    ctx.invoke_tool = Some(Arc::new(move |_, _| {
        invoked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(InvokeToolResult::default()) })
    }));
    let tool = crate::tools::builtins::repl::create_repl_tool(Arc::new(
        crate::engine::code_mode::runtime::InProcessCodeModeSessionProvider,
    ));
    let input = crate::runtime_values::runtime_json::parse(
        &"{\"code\":\"await mcp.Foo_Bar.Read({})\"}".into(),
    )
    .unwrap();
    let result = tool.call(input, &ctx, None).await.unwrap();
    assert_eq!(result.serializable.is_error, Some(true));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}
