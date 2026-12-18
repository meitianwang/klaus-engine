//! Work item 20261218-3: complete tool arguments were lost when only the
//! block start carried input. Each stream index owns its own fallback.

use super::*;

#[tokio::test]
async fn interleaved_tool_blocks_prefer_streamed_arguments_and_keep_complete_inputs() {
    let protocol = Protocol::Anthropic;
    let mut body = protocol.prefix();
    for (index, id, input) in [
        (0, "whole", json!({"path":"one", "lines":[1,2]})),
        (1, "split", json!({})),
        (2, "both", json!({"path":"stale"})),
        (3, "empty", json!({})),
        (4, "placeholder", json!({"number":4})),
    ] {
        body += &event(json!({"type":"content_block_start", "index":index,
            "content_block":{"type":"tool_use","name":"read","id":id,"input":input}}));
    }
    for (index, part) in [
        (1, "{\"path\":"),
        (4, ""),
        (2, r#"{"path":"new"}"#),
        (1, "\"two\"}"),
    ] {
        body += &event(json!({"type":"content_block_delta", "index":index,
            "delta":{"type":"input_json_delta","partial_json":part}}));
    }
    for index in [2, 0, 3, 1, 4] {
        body += &event(json!({"type":"content_block_stop", "index":index}));
    }
    let mut fixture = HttpFixture::new(body, Some(protocol.suffix()), false).await;
    let provider = protocol.provider(fixture.base_url.clone());
    let mut stream = provider.stream(request(), AbortSignal::new());
    let mut inputs = std::collections::HashMap::new();
    let mut completed = Vec::new();
    while let Some(item) = stream.next().await {
        match item {
            ModelStreamEvent::ToolUseStart { id, .. } => {
                assert!(inputs.insert(id, String::new()).is_none())
            }
            ModelStreamEvent::ToolUseInputDelta { id, partial_json } => {
                inputs
                    .get_mut(&id)
                    .unwrap()
                    .push_str(&partial_json.try_to_utf8().unwrap());
            }
            ModelStreamEvent::ToolUseStop { id } => {
                let raw = inputs.remove(&id).unwrap();
                let input = if raw.is_empty() {
                    json!({})
                } else {
                    serde_json::from_str(&raw).unwrap()
                };
                completed.push((id.try_to_utf8().unwrap(), input));
            }
            _ => {}
        }
    }
    fixture.finish().await;
    assert!(inputs.is_empty());
    assert_eq!(
        completed,
        vec![
            ("both".into(), json!({"path":"new"})),
            ("whole".into(), json!({"path":"one", "lines":[1,2]})),
            ("empty".into(), json!({})),
            ("split".into(), json!({"path":"two"})),
            ("placeholder".into(), json!({"number":4})),
        ]
    );
}
