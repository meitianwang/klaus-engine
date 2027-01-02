//! Blocking question tools (`ask_user` and `request_user_input`) pause the
//! turn for user input and must prevent any later sibling tool calls in the
//! same assistant response from prestarting during streaming or running during
//! dispatch, while non-blocking `ask_user_async` keeps sibling execution intact.
use super::*;
use crate::engine::query::tool_dispatch::SKIPPED_AFTER_USER_INPUT_MESSAGE;
use crate::types::tool::{
    ElicitHandler, ElicitRequest, ElicitResponse, Tool, ToolContext, ToolProgress, ToolResult,
};
use async_trait::async_trait;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

fn empty_schema() -> JsonSchema {
    JsonSchema::new()
}

struct CountingTool {
    name: &'static str,
    schema: JsonSchema,
    read_only: bool,
    concurrency_safe: bool,
    calls: Arc<AtomicUsize>,
    started_during_stream: Option<(Arc<AtomicBool>, Arc<AtomicBool>)>,
    completes_wait: Option<Arc<AtomicBool>>,
}

impl CountingTool {
    fn read_only(name: &'static str, calls: Arc<AtomicUsize>) -> Arc<dyn Tool> {
        Arc::new(Self {
            name,
            schema: empty_schema(),
            read_only: true,
            concurrency_safe: true,
            calls,
            started_during_stream: None,
            completes_wait: None,
        })
    }

    fn read_only_observing_stream(
        name: &'static str,
        calls: Arc<AtomicUsize>,
        stream_finished: Arc<AtomicBool>,
        prestarted_flag: Arc<AtomicBool>,
    ) -> Arc<dyn Tool> {
        Arc::new(Self {
            name,
            schema: empty_schema(),
            read_only: true,
            concurrency_safe: true,
            calls,
            started_during_stream: Some((stream_finished, prestarted_flag)),
            completes_wait: None,
        })
    }

    fn mutating(name: &'static str, calls: Arc<AtomicUsize>) -> Arc<dyn Tool> {
        Arc::new(Self {
            name,
            schema: empty_schema(),
            read_only: false,
            concurrency_safe: false,
            calls,
            started_during_stream: None,
            completes_wait: None,
        })
    }
}

#[async_trait]
impl Tool for CountingTool {
    fn static_name(&self) -> &str {
        self.name
    }

    fn static_description(&self) -> &str {
        "test counting tool"
    }

    fn static_input_schema(&self) -> &JsonSchema {
        &self.schema
    }

    fn is_enabled(&self) -> bool {
        true
    }

    fn is_read_only(&self, _input: &Json) -> bool {
        self.read_only
    }

    fn is_concurrency_safe(&self, _input: &Json) -> bool {
        self.concurrency_safe
    }

    async fn call(
        &self,
        input: Json,
        _ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(finished) = &self.completes_wait {
            tokio::time::sleep(Duration::from_millis(30)).await;
            finished.store(true, Ordering::SeqCst);
        }
        if let Some((stream_finished, prestarted_flag)) = &self.started_during_stream {
            if !stream_finished.load(Ordering::SeqCst) {
                prestarted_flag.store(true, Ordering::SeqCst);
            }
        }
        Ok(text_result(input, format!("{}:ok", self.name), false))
    }
}

struct ScriptedQuestionTool {
    name: &'static str,
    schema: JsonSchema,
    calls: Arc<AtomicUsize>,
    reply_text: &'static str,
}

impl ScriptedQuestionTool {
    fn into_tool(
        name: &'static str,
        calls: Arc<AtomicUsize>,
        reply_text: &'static str,
    ) -> Arc<dyn Tool> {
        Arc::new(Self {
            name,
            schema: empty_schema(),
            calls,
            reply_text,
        })
    }
}

#[async_trait]
impl Tool for ScriptedQuestionTool {
    fn static_name(&self) -> &str {
        self.name
    }

    fn static_description(&self) -> &str {
        "scripted question tool"
    }

    fn static_input_schema(&self) -> &JsonSchema {
        &self.schema
    }

    fn is_enabled(&self) -> bool {
        true
    }

    fn is_read_only(&self, _input: &Json) -> bool {
        false
    }

    fn is_concurrency_safe(&self, _input: &Json) -> bool {
        false
    }

    async fn call(
        &self,
        _input: Json,
        ctx: &ToolContext,
        _on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(elicit) = &ctx.elicit {
            let response = elicit
                .elicit(
                    ElicitRequest {
                        prompt: "Choose".into(),
                        options: None,
                        multi_select: None,
                        questions: None,
                        attachments_supported: None,
                        metadata: None,
                    },
                    ctx.signal.clone(),
                )
                .await;
            let text = match response {
                ElicitResponse::Accept { values }
                | ElicitResponse::AcceptAttributed { values, .. } => {
                    let joined = values
                        .iter()
                        .map(|v| v.try_to_utf8().unwrap_or_default())
                        .collect::<Vec<_>>()
                        .join(",");
                    format!("answered:{joined}")
                }
                ElicitResponse::Decline { .. } => "declined".to_string(),
                ElicitResponse::Answers { .. } | ElicitResponse::AnswersAttributed { .. } => {
                    "answered:multi".to_string()
                }
                ElicitResponse::UserInput { status, .. }
                | ElicitResponse::UserInputAttributed { status, .. } => {
                    format!("status:{}", status.try_to_utf8().unwrap_or_default())
                }
            };
            let mut out = RuntimeObject::new();
            out.insert("status", RuntimeJson::String(text.clone().into()));
            return Ok(text_result(RuntimeJson::Object(out), text, false));
        }
        let mut out = RuntimeObject::new();
        out.insert("status", RuntimeJson::String(self.reply_text.into()));
        Ok(text_result(
            RuntimeJson::Object(out),
            self.reply_text.to_string(),
            false,
        ))
    }
}

struct FixedElicit(ElicitResponse);

#[async_trait]
impl ElicitHandler for FixedElicit {
    async fn elicit(&self, _req: ElicitRequest, _signal: AbortSignal) -> ElicitResponse {
        self.0.clone()
    }
}

fn tool_result_text(result: &ToolResultMessage) -> String {
    result
        .content
        .iter()
        .filter_map(|block| match block {
            crate::schemas::content::OutputBlock::Text(t) => Some(t.text.try_to_utf8().unwrap()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn stream_tool_call(id: &str, name: &str, input: &str) -> Vec<ModelStreamEvent> {
    let parsed = crate::runtime_values::runtime_json::parse(&RuntimeString::from(input))
        .expect("valid test tool input json");
    ev::tool_use(id, name, &parsed)
}

#[tokio::test]
async fn blocking_ask_user_skips_trailing_siblings_and_runs_leading_tools() {
    let read_before_calls = Arc::new(AtomicUsize::new(0));
    let ask_calls = Arc::new(AtomicUsize::new(0));
    let edit_after_calls = Arc::new(AtomicUsize::new(0));
    let read_after_calls = Arc::new(AtomicUsize::new(0));

    let tools: Vec<Arc<dyn Tool>> = vec![
        CountingTool::read_only("read_before", read_before_calls.clone()),
        ScriptedQuestionTool::into_tool("ask_user", ask_calls.clone(), "answered"),
        CountingTool::mutating("edit_after", edit_after_calls.clone()),
        CountingTool::read_only("read_after", read_after_calls.clone()),
    ];

    let step = Arc::new(AtomicUsize::new(0));
    let captured_requests = Arc::new(Mutex::new(Vec::<ModelRequest>::new()));
    let step_c = step.clone();
    let reqs_c = captured_requests.clone();
    let deps = deps_with(Box::new(move |req: ModelRequest, _signal: AbortSignal| {
        reqs_c.lock().unwrap().push(req);
        let n = step_c.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            let mut events = vec![ev::message_start(None)];
            events.extend(stream_tool_call("c1", "read_before", r#"{"path":"a"}"#));
            events.extend(stream_tool_call("c2", "ask_user", r#"{"question":"ok?"}"#));
            events.extend(stream_tool_call("c3", "edit_after", r#"{"path":"b"}"#));
            events.extend(stream_tool_call("c4", "read_after", r#"{"path":"c"}"#));
            events.push(ev::stop(Some(ModelStopReason::ToolUse), None));
            Box::pin(futures::stream::iter(events))
        } else {
            Box::pin(futures::stream::iter(vec![
                ev::message_start(None),
                ev::text("Resumed with your answer."),
                ev::stop(None, None),
            ]))
        }
    }));

    let persisted = Arc::new(Mutex::new(Vec::<Message>::new()));
    let persisted_c = persisted.clone();
    let mut params = mk_params(vec![user_msg("proceed")], tools);
    params.on_message = Some(immediate_message_observer(move |m| {
        persisted_c.lock().unwrap().push(m);
    }));
    let base = params.tool_context_base;
    params.tool_context_base = Arc::new(move || {
        let mut ctx = base();
        ctx.elicit = Some(Arc::new(FixedElicit(ElicitResponse::Accept {
            values: vec!["Option B".into()],
        })));
        ctx
    });

    let events: Vec<EngineEvent> = query(params, deps).collect().await;

    assert_eq!(read_before_calls.load(Ordering::SeqCst), 1);
    assert_eq!(ask_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        edit_after_calls.load(Ordering::SeqCst),
        0,
        "trailing mutating sibling must not run after ask_user"
    );
    assert_eq!(
        read_after_calls.load(Ordering::SeqCst),
        0,
        "trailing read-only sibling must not run after ask_user"
    );

    // Persisted tool results must pair with all 4 calls in order.
    let saved = persisted.lock().unwrap();
    let results: Vec<&ToolResultMessage> = saved
        .iter()
        .filter_map(|m| match m {
            Message::ToolResult(r) => Some(r),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 4);
    assert_eq!(results[0].tool_use_id, "c1");
    assert!(!results[0].is_error && !results[0].skipped);
    assert_eq!(results[1].tool_use_id, "c2");
    assert!(!results[1].is_error && !results[1].skipped);
    assert!(tool_result_text(results[1]).contains("Option B"));

    for (idx, expected_id) in [(2, "c3"), (3, "c4")] {
        assert_eq!(results[idx].tool_use_id, expected_id);
        assert!(
            !results[idx].is_error,
            "skipped sibling result must be neutral (is_error: false)"
        );
        assert!(
            results[idx].skipped,
            "skipped sibling result must set skipped: true"
        );
        assert_eq!(
            tool_result_text(results[idx]),
            SKIPPED_AFTER_USER_INPUT_MESSAGE
        );
    }

    // Skipped siblings must never emit ItemStarted, and must emit ItemCompleted
    // with status Completed, error None, and result.skipped == true.
    for skipped_id in ["c3", "c4"] {
        assert!(!events.iter().any(|e| matches!(
            e,
            EngineEvent::ItemStarted {
                item: ThreadItem::ToolCall { id, .. },
                ..
            } if id == skipped_id
        )));
        assert!(events.iter().any(|e| matches!(
            e,
            EngineEvent::ItemCompleted {
                item: ThreadItem::ToolCall {
                    id,
                    status: ItemStatus::Completed,
                    error: None,
                    result: Some(res),
                    ..
                },
                ..
            } if id == skipped_id && res.get("skipped") == Some(&RuntimeJson::Bool(true))
        )));
    }

    // Second model step sees all 4 paired tool results.
    let reqs = captured_requests.lock().unwrap();
    assert_eq!(reqs.len(), 2);
}

#[tokio::test]
async fn blocking_ask_user_declined_still_skips_trailing_siblings() {
    let ask_calls = Arc::new(AtomicUsize::new(0));
    let edit_after_calls = Arc::new(AtomicUsize::new(0));

    let tools: Vec<Arc<dyn Tool>> = vec![
        ScriptedQuestionTool::into_tool("ask_user", ask_calls.clone(), "declined"),
        CountingTool::mutating("edit_after", edit_after_calls.clone()),
    ];

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = step.clone();
    let deps = deps_with(Box::new(move |_req: ModelRequest, _signal: AbortSignal| {
        let n = step_c.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            let mut events = vec![ev::message_start(None)];
            events.extend(stream_tool_call("q1", "ask_user", r#"{"question":"ok?"}"#));
            events.extend(stream_tool_call("e1", "edit_after", r#"{"path":"b"}"#));
            events.push(ev::stop(Some(ModelStopReason::ToolUse), None));
            Box::pin(futures::stream::iter(events))
        } else {
            Box::pin(futures::stream::iter(vec![
                ev::message_start(None),
                ev::text("Noted."),
                ev::stop(None, None),
            ]))
        }
    }));

    let persisted = Arc::new(Mutex::new(Vec::<Message>::new()));
    let persisted_c = persisted.clone();
    let mut params = mk_params(vec![user_msg("proceed")], tools);
    params.on_message = Some(immediate_message_observer(move |m| {
        persisted_c.lock().unwrap().push(m);
    }));
    let base = params.tool_context_base;
    params.tool_context_base = Arc::new(move || {
        let mut ctx = base();
        ctx.elicit = Some(Arc::new(FixedElicit(ElicitResponse::Decline {
            reason: None,
        })));
        ctx
    });

    let _events: Vec<EngineEvent> = query(params, deps).collect().await;

    assert_eq!(ask_calls.load(Ordering::SeqCst), 1);
    assert_eq!(edit_after_calls.load(Ordering::SeqCst), 0);
    let saved = persisted.lock().unwrap();
    let edit_res = saved
        .iter()
        .find_map(|m| match m {
            Message::ToolResult(r) if r.tool_use_id == "e1" => Some(r),
            _ => None,
        })
        .expect("paired tool result for e1");
    assert!(!edit_res.is_error);
    assert!(edit_res.skipped);
}

#[tokio::test]
async fn blocking_request_user_input_blocks_streaming_prestart_and_skips_siblings() {
    let stream_finished = Arc::new(AtomicBool::new(false));
    let read_before_prestarted = Arc::new(AtomicBool::new(false));
    let read_after_prestarted = Arc::new(AtomicBool::new(false));

    let read_before_calls = Arc::new(AtomicUsize::new(0));
    let req_input_calls = Arc::new(AtomicUsize::new(0));
    let read_after_calls = Arc::new(AtomicUsize::new(0));
    let edit_after_calls = Arc::new(AtomicUsize::new(0));

    let tools: Vec<Arc<dyn Tool>> = vec![
        CountingTool::read_only_observing_stream(
            "read_before",
            read_before_calls.clone(),
            stream_finished.clone(),
            read_before_prestarted.clone(),
        ),
        ScriptedQuestionTool::into_tool("request_user_input", req_input_calls.clone(), "answered"),
        CountingTool::read_only_observing_stream(
            "read_after",
            read_after_calls.clone(),
            stream_finished.clone(),
            read_after_prestarted.clone(),
        ),
        CountingTool::mutating("edit_after", edit_after_calls.clone()),
    ];

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = step.clone();
    let stream_finished_c = stream_finished.clone();
    let deps = deps_with(Box::new(move |_req: ModelRequest, _signal: AbortSignal| {
        let n = step_c.fetch_add(1, Ordering::SeqCst);
        let finished = stream_finished_c.clone();
        if n == 0 {
            Box::pin(async_stream::stream! {
                yield ev::message_start(None);
                for event in stream_tool_call("c1", "read_before", r#"{"path":"a"}"#) {
                    yield event;
                }
                // Give prestart a chance to run before the blocking question arrives.
                tokio::time::sleep(Duration::from_millis(25)).await;
                for event in stream_tool_call("c2", "request_user_input", r#"{"questions":[]}"#) {
                    yield event;
                }
                for event in stream_tool_call("c3", "read_after", r#"{"path":"c"}"#) {
                    yield event;
                }
                for event in stream_tool_call("c4", "edit_after", r#"{"path":"d"}"#) {
                    yield event;
                }
                // Pause before MessageStop: if streaming prestart were NOT gated,
                // read_after would execute during this window.
                tokio::time::sleep(Duration::from_millis(40)).await;
                finished.store(true, Ordering::SeqCst);
                yield ev::stop(Some(ModelStopReason::ToolUse), None);
            })
        } else {
            Box::pin(futures::stream::iter(vec![
                ev::message_start(None),
                ev::text("Done."),
                ev::stop(None, None),
            ]))
        }
    }));

    let persisted = Arc::new(Mutex::new(Vec::<Message>::new()));
    let persisted_c = persisted.clone();
    let mut params = mk_params(vec![user_msg("plan")], tools);
    params.on_message = Some(immediate_message_observer(move |m| {
        persisted_c.lock().unwrap().push(m);
    }));

    let _events: Vec<EngineEvent> = query(params, deps).collect().await;

    assert!(
        read_before_prestarted.load(Ordering::SeqCst),
        "read-only tool BEFORE request_user_input should still prestart during streaming"
    );
    assert_eq!(read_before_calls.load(Ordering::SeqCst), 1);
    assert_eq!(req_input_calls.load(Ordering::SeqCst), 1);
    assert!(
        !read_after_prestarted.load(Ordering::SeqCst),
        "read-only tool AFTER request_user_input must not prestart during streaming"
    );
    assert_eq!(
        read_after_calls.load(Ordering::SeqCst),
        0,
        "read-only tool AFTER request_user_input must not run"
    );
    assert_eq!(edit_after_calls.load(Ordering::SeqCst), 0);

    let saved = persisted.lock().unwrap();
    for skipped_id in ["c3", "c4"] {
        let res = saved
            .iter()
            .find_map(|m| match m {
                Message::ToolResult(r) if r.tool_use_id == skipped_id => Some(r),
                _ => None,
            })
            .expect("paired tool result");
        assert!(!res.is_error);
        assert!(res.skipped);
    }
}

#[tokio::test]
async fn deep_tool_input_is_paired_but_never_executed() {
    let read_count = Arc::new(AtomicUsize::new(0));
    let write_count = Arc::new(AtomicUsize::new(0));
    let tools = vec![
        CountingTool::read_only("inspect", read_count.clone()),
        CountingTool::mutating("change", write_count.clone()),
    ];
    let step = AtomicUsize::new(0);
    let deps = deps_with(Box::new(move |_, _| {
        let mut events = vec![ev::message_start(None)];
        if step.fetch_add(1, Ordering::SeqCst) == 0 {
            for (id, name, depth) in [
                ("valid", "inspect", 63),
                ("early", "inspect", 64),
                ("late", "change", 137),
            ] {
                let input = format!(r#"{{"items":{}1{}}}"#, "[".repeat(depth), "]".repeat(depth));
                events.extend(stream_tool_call(id, name, &input));
            }
            events.push(ev::stop(Some(ModelStopReason::ToolUse), None));
        } else {
            events.extend([ev::text("Done"), ev::stop(None, None)]);
        }
        Box::pin(futures::stream::iter(events))
    }));
    let persisted = Arc::new(Mutex::new(Vec::new()));
    let saved = persisted.clone();
    let mut params = mk_params(vec![user_msg("inspect")], tools);
    params.on_message = Some(immediate_message_observer(move |m| {
        saved.lock().unwrap().push(m)
    }));
    let _: Vec<_> = query(params, deps).collect().await;
    assert_eq!(read_count.load(Ordering::SeqCst), 1);
    assert_eq!(write_count.load(Ordering::SeqCst), 0);
    let history = persisted.lock().unwrap();
    for id in ["early", "late"] {
        let results: Vec<_> = history
            .iter()
            .filter_map(|m| match m {
                Message::ToolResult(r) if r.tool_use_id == id => Some(r),
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 1);
        assert!(results[0].is_error && tool_result_text(results[0]).contains("nesting"));
    }
}

#[tokio::test]
async fn waits_hold_later_reads_without_skipping_them() {
    for wait in [
        "sleep",
        "mcp__example__browser_wait_for",
        "mcp__example__job_wait",
    ] {
        let finished = Arc::new(AtomicBool::new(false));
        let early = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let tools = vec![
            Arc::new(CountingTool {
                name: wait,
                schema: empty_schema(),
                read_only: true,
                concurrency_safe: true,
                calls: Arc::default(),
                started_during_stream: None,
                completes_wait: Some(finished.clone()),
            }) as Arc<dyn Tool>,
            CountingTool::read_only_observing_stream(
                "read_after",
                calls.clone(),
                finished.clone(),
                early.clone(),
            ),
        ];
        let step = AtomicUsize::new(0);
        let deps = deps_with(Box::new(move |_, _| {
            if step.fetch_add(1, Ordering::SeqCst) != 0 {
                return Box::pin(futures::stream::iter(vec![
                    ev::message_start(None),
                    ev::text("Done"),
                    ev::stop(None, None),
                ]));
            }
            Box::pin(async_stream::stream! {
                yield ev::message_start(None);
                for event in stream_tool_call("a", wait, "{}") {yield event;}
                for event in stream_tool_call("b", "read_after", "{}") {yield event;}
                tokio::time::sleep(Duration::from_millis(30)).await;
                yield ev::stop(Some(ModelStopReason::ToolUse),None);
            })
        }));
        let params = mk_params(vec![user_msg("wait then read")], tools);
        let _: Vec<_> = query(params, deps).collect().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{wait}");
        assert!(!early.load(Ordering::SeqCst), "{wait}");
    }
}

#[tokio::test]
async fn non_blocking_ask_user_async_keeps_streaming_prestart_and_sibling_execution() {
    let stream_finished = Arc::new(AtomicBool::new(false));
    let read_after_prestarted = Arc::new(AtomicBool::new(false));

    let read_before_calls = Arc::new(AtomicUsize::new(0));
    let async_ask_calls = Arc::new(AtomicUsize::new(0));
    let read_after_calls = Arc::new(AtomicUsize::new(0));
    let edit_after_calls = Arc::new(AtomicUsize::new(0));

    let tools: Vec<Arc<dyn Tool>> = vec![
        CountingTool::read_only("read_before", read_before_calls.clone()),
        ScriptedQuestionTool::into_tool("ask_user_async", async_ask_calls.clone(), "queued"),
        CountingTool::read_only_observing_stream(
            "read_after",
            read_after_calls.clone(),
            stream_finished.clone(),
            read_after_prestarted.clone(),
        ),
        CountingTool::mutating("edit_after", edit_after_calls.clone()),
    ];

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = step.clone();
    let stream_finished_c = stream_finished.clone();
    let deps = deps_with(Box::new(move |_req: ModelRequest, _signal: AbortSignal| {
        let n = step_c.fetch_add(1, Ordering::SeqCst);
        let finished = stream_finished_c.clone();
        if n == 0 {
            Box::pin(async_stream::stream! {
                yield ev::message_start(None);
                for event in stream_tool_call("c1", "read_before", r#"{"path":"a"}"#) {
                    yield event;
                }
                for event in stream_tool_call("c2", "ask_user_async", r#"{"question":"opt?"}"#) {
                    yield event;
                }
                for event in stream_tool_call("c3", "read_after", r#"{"path":"c"}"#) {
                    yield event;
                }
                for event in stream_tool_call("c4", "edit_after", r#"{"path":"d"}"#) {
                    yield event;
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
                finished.store(true, Ordering::SeqCst);
                yield ev::stop(Some(ModelStopReason::ToolUse), None);
            })
        } else {
            Box::pin(futures::stream::iter(vec![
                ev::message_start(None),
                ev::text("All siblings ran."),
                ev::stop(None, None),
            ]))
        }
    }));

    let persisted = Arc::new(Mutex::new(Vec::<Message>::new()));
    let persisted_c = persisted.clone();
    let mut params = mk_params(vec![user_msg("continue")], tools);
    params.on_message = Some(immediate_message_observer(move |m| {
        persisted_c.lock().unwrap().push(m);
    }));

    let _events: Vec<EngineEvent> = query(params, deps).collect().await;

    assert_eq!(read_before_calls.load(Ordering::SeqCst), 1);
    assert_eq!(async_ask_calls.load(Ordering::SeqCst), 1);
    assert!(
        read_after_prestarted.load(Ordering::SeqCst),
        "ask_user_async must not block streaming prestart of read-only siblings"
    );
    assert_eq!(read_after_calls.load(Ordering::SeqCst), 1);
    assert_eq!(edit_after_calls.load(Ordering::SeqCst), 1);

    let saved = persisted.lock().unwrap();
    let results: Vec<&ToolResultMessage> = saved
        .iter()
        .filter_map(|m| match m {
            Message::ToolResult(r) => Some(r),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 4);
    assert!(results.iter().all(|r| !r.is_error && !r.skipped));
}
