//! Repair tool-call pairing without replaying side effects on resume.

use crate::schemas::content::{ContentBlock, OutputBlock, TextBlock};
use crate::schemas::message::{Message, ToolResultMessage};
use std::collections::HashSet;

/// Build a provider-only history view. Missing executions are explicitly aborted;
/// real results and the source transcript are never rewritten or re-executed.
pub fn normalize_tool_history(messages: &[Message]) -> Vec<Message> {
    normalize_tool_history_owned(messages.to_vec())
}

pub(crate) fn normalize_tool_history_owned(messages: Vec<Message>) -> Vec<Message> {
    pair_tool_history(messages, false)
}

pub(crate) fn recover_tool_history(messages: Vec<Message>) -> Vec<Message> {
    pair_tool_history(messages, true)
}

fn pair_tool_history(messages: Vec<Message>, recovering: bool) -> Vec<Message> {
    // Embedded user tool-result blocks are typed input attachments, such as
    // mention expansion. Preserve their body, order and authority verbatim;
    // executable call outputs use standalone ToolResult messages.
    let expanded = messages;
    let calls: HashSet<_> = expanded
        .iter()
        .filter_map(|message| match message {
            Message::Assistant(assistant) => Some(&assistant.content),
            _ => None,
        })
        .flatten()
        .filter_map(|block| match block {
            ContentBlock::ToolUse(call) => Some(call.id.clone()),
            _ => None,
        })
        .collect();
    let results: HashSet<_> = expanded
        .iter()
        .filter_map(|message| match message {
            Message::ToolResult(result) => Some(result.tool_use_id.clone()),
            _ => None,
        })
        .collect();
    let mut out = Vec::with_capacity(expanded.len());
    for message in expanded {
        match &message {
            Message::ToolResult(result) if !recovering && !calls.contains(&result.tool_use_id) => {
                continue
            }
            Message::Assistant(assistant) => {
                let mut missing = Vec::new();
                for block in &assistant.content {
                    let ContentBlock::ToolUse(call) = block else {
                        continue;
                    };
                    if results.contains(&call.id) {
                        continue;
                    }
                    missing.push(Message::ToolResult(ToolResultMessage {
                        uuid: assistant
                            .uuid
                            .concat(&if recovering { "::missing-tool-receipt:" } else { "::aborted-tool-result:" }.into())
                            .concat(&call.id),
                        tool_use_id: call.id.clone(),
                        content: vec![OutputBlock::Text(TextBlock {
                            // The error flag describes the missing receipt only.
                            text: if recovering {
                                "No tool result was recorded before interruption. Execution is unknown: the operation may have partially or fully executed. Check actual effects before retrying. Do not blindly repeat side effects."
                            } else {
                                "aborted"
                            }.into(),
                            citations: None,
                            harness_envelope: None,
                            message_id: None,
                            phase: None,
                        })],
                        is_error: true,
                        skipped: false,
                        tool_kind: call.tool_kind,
                        native_tool_output: None,
                        output: None,
                        extra_user_blocks: None,
                    }));
                }
                out.push(message);
                out.extend(missing);
                continue;
            }
            _ => {}
        }
        out.push(message);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::{RuntimeJson, RuntimeObject};
    use crate::schemas::content::{OutputBlock, TextBlock, ToolUseBlock};
    use crate::schemas::message::{AssistantMessage, ToolResultMessage, UserMessage};

    fn user(id: &str) -> Message {
        Message::User(UserMessage {
            question_answer: None,
            uuid: id.into(),
            content: vec![text_block(id)],
            is_meta: None,
        })
    }

    fn text_block(t: &str) -> ContentBlock {
        ContentBlock::Text(TextBlock {
            text: t.into(),
            citations: None,
            harness_envelope: None,
            message_id: None,
            phase: None,
        })
    }

    fn tool_use_block(id: &str) -> ContentBlock {
        ContentBlock::ToolUse(ToolUseBlock {
            id: id.into(),
            name: "bash".into(),
            input: RuntimeJson::Object(RuntimeObject::new()),
            tool_kind: None,
            thought_signature: None,
        })
    }

    fn assistant(uuid: &str, content: Vec<ContentBlock>) -> Message {
        Message::Assistant(AssistantMessage {
            uuid: uuid.into(),
            content,
            model: "m".into(),
            usage: None,
        })
    }

    fn tool_result(tool_use_id: &str) -> Message {
        Message::ToolResult(ToolResultMessage {
            uuid: "tr".into(),
            tool_use_id: tool_use_id.into(),
            content: vec![OutputBlock::Text(TextBlock {
                text: "ok".into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            is_error: false,
            skipped: false,
            tool_kind: None,
            native_tool_output: None,
            output: None,
            extra_user_blocks: None,
        })
    }

    #[test]
    fn recovery_closes_an_unknown_execution_once() {
        let msgs = vec![user("u1"), assistant("a1", vec![tool_use_block("t1")])];
        let out = recover_tool_history(msgs.clone());
        assert_eq!(&out[..2], msgs);
        let Message::ToolResult(result) = &out[2] else {
            panic!("missing receipt")
        };
        assert_eq!(result.tool_use_id, "t1");
        assert!(
            matches!(&result.content[0], OutputBlock::Text(t) if t.text.contains("Execution is unknown") && t.text.contains("Check actual effects"))
        );
        assert_eq!(recover_tool_history(out.clone()), out);
        assert_eq!(normalize_tool_history(&out), out);
    }

    #[test]
    fn keeps_a_resolved_tool_use_and_its_result_unchanged() {
        let msgs = vec![
            assistant("a1", vec![tool_use_block("t1")]),
            tool_result("t1"),
        ];
        let out = recover_tool_history(msgs.clone());
        assert_eq!(out.len(), 2);
        assert_eq!(out, msgs);
    }

    #[test]
    fn recovery_keeps_completed_siblings_and_pairs_missing_calls() {
        let source = vec![
            assistant(
                "a1",
                vec![
                    text_block("analysis"),
                    tool_use_block("t1"),
                    tool_use_block("t2"),
                ],
            ),
            tool_result("t1"),
        ];
        let out = recover_tool_history(source.clone());
        assert_eq!(out[0], source[0]);
        assert!(matches!(&out[1], Message::ToolResult(r) if r.tool_use_id == "t2"));
        assert_eq!(out[2], source[1]);
        assert_eq!(recover_tool_history(out.clone()), out);
    }

    #[test]
    fn preserves_non_assistant_messages_verbatim() {
        // Preserve historical standalone results until request projection.
        let msgs = vec![user("u1"), tool_result("never-matched"), user("u2")];
        let out = recover_tool_history(msgs.clone());
        assert_eq!(out, msgs);
    }

    #[test]
    fn request_history_closes_missing_calls_without_changing_real_outputs() {
        let source = vec![
            assistant(
                "parent-response",
                vec![tool_use_block("pending"), tool_use_block("complete")],
            ),
            tool_result("complete"),
            user("runtime-guidance"),
            tool_result("orphan"),
        ];
        let before = source.clone();
        let projected = normalize_tool_history(&source);
        assert_eq!(source, before);
        assert_eq!(projected[0], source[0]);
        let Message::ToolResult(aborted) = &projected[1] else {
            panic!("missing call must receive an explicit result");
        };
        assert_eq!(aborted.tool_use_id, "pending");
        assert!(aborted.is_error);
        assert!(matches!(&aborted.content[0], OutputBlock::Text(text) if text.text == "aborted"));
        assert_eq!(projected[2], source[1]);
        assert_eq!(projected[3], source[2]);
        assert_eq!(projected.len(), 4);
        assert_eq!(normalize_tool_history(&source), projected);
        assert_eq!(normalize_tool_history(&projected), projected);
    }

    #[test]
    fn request_history_preserves_embedded_results_and_surrounding_user_text() {
        let source = vec![
            assistant("a", vec![tool_use_block("t")]),
            Message::User(UserMessage {
                question_answer: None,
                uuid: "u".into(),
                content: vec![
                    text_block("before"),
                    ContentBlock::ToolResult(crate::schemas::content::ToolResultBlock {
                        tool_use_id: "embedded-reader".into(),
                        content: vec![OutputBlock::Text(TextBlock {
                            text: "actual result".into(),
                            citations: None,
                            harness_envelope: None,
                            message_id: None,
                            phase: None,
                        })],
                        is_error: Some(false),
                    }),
                    text_block("after"),
                ],
                is_meta: Some(true),
            }),
        ];
        let projected = normalize_tool_history(&source);
        assert_eq!(projected.len(), 3);
        assert_eq!(projected[0], source[0]);
        assert!(
            matches!(&projected[1], Message::ToolResult(result) if result.tool_use_id == "t" && result.is_error)
        );
        assert_eq!(projected[2], source[1]);
        assert_eq!(normalize_tool_history(&projected), projected);
    }
}
