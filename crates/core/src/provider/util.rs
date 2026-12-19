//! Small helpers shared verbatim by the provider adapters.

use crate::provider::classify::{classify_error, RawProviderError};
use crate::provider::retry::RetryError;
use crate::runtime_values::{RuntimeJson, RuntimeObject, RuntimeString};
use crate::schemas::content::{ContentBlock, OutputBlock};
use crate::schemas::message::ToolResultMessage;
use crate::types::errors::ProviderError;
use crate::types::provider::ToolSpec;

/// Project output images before existing attachments for text-only tool wires.
/// Keep the stored result intact for adapters that support images inside results.
pub(crate) fn tool_result_user_blocks(result: &ToolResultMessage) -> Vec<ContentBlock> {
    result
        .content
        .iter()
        .filter_map(|block| match block {
            OutputBlock::Image(image) => Some(ContentBlock::Image(image.clone())),
            OutputBlock::Text(_) => None,
        })
        .chain(result.extra_user_blocks.iter().flatten().cloned())
        .collect()
}

/// Injective ASCII rendering used only for scalar diagnostics: every code
/// point renders as itself, and a lone surrogate renders as `\uXXXX`.
pub(crate) fn diagnostic_string(value: &RuntimeString) -> String {
    let mut output = String::new();
    for point in value.code_points() {
        if let Some(character) = char::from_u32(point) {
            output.push(character);
        } else {
            use std::fmt::Write as _;
            write!(&mut output, "\\u{point:04x}").expect("writing to a String cannot fail");
        }
    }
    output
}

/// ASCII-only lowercasing over the exact UTF-16 carrier (non-ASCII units pass
/// through untouched), for provider/model classification keys.
pub(crate) fn ascii_lowercase(value: &RuntimeString) -> RuntimeString {
    RuntimeString::from_utf16(
        value
            .as_utf16()
            .iter()
            .copied()
            .map(|unit| {
                if (u16::from(b'A')..=u16::from(b'Z')).contains(&unit) {
                    unit + u16::from(b'a' - b'A')
                } else {
                    unit
                }
            })
            .collect::<Vec<_>>(),
    )
}

/// Fold an auth-source failure back into raw signals so the retry classifier
/// re-reads it as any other establishment failure (only its status and message
/// are load-bearing signals; the classifier re-derives the rest).
pub(crate) fn raw_from_provider_error(err: ProviderError) -> RawProviderError {
    RawProviderError {
        status: err.status,
        message: diagnostic_string(&err.message),
        ..Default::default()
    }
}

/// Collapse the retry outcome onto a single classified error. An abort never
/// reaches a surfaced error event (the caller checks the signal first), so it
/// maps to a benign placeholder.
pub(crate) fn retry_err_to_provider(err: RetryError) -> ProviderError {
    match err {
        RetryError::Provider(pe) => pe,
        RetryError::Aborted => classify_error(&RawProviderError {
            message: "aborted".to_string(),
            ..Default::default()
        }),
    }
}

/// Count JSON containers, including the argument object. Limit the walk itself
/// so even deeply nested history cannot exhaust the native stack.
pub(crate) fn tool_input_too_deep(input: &RuntimeJson) -> bool {
    fn exceeds(value: &RuntimeJson, remaining: usize) -> bool {
        match value {
            RuntimeJson::Array(items) => {
                remaining == 0 || items.iter().any(|item| exceeds(item, remaining - 1))
            }
            RuntimeJson::Object(fields) => {
                remaining == 0 || fields.values().any(|item| exceeds(item, remaining - 1))
            }
            _ => false,
        }
    }
    // A non-object replay acquires a wrapper object on object-only wires.
    exceeds(input, if input.is_object() { 64 } else { 63 })
}

/// Make a replayed tool-call input acceptable to a wire that requires an object.
///
/// Freeform tools (apply_patch and friends) carry their input as a raw TEXT
/// string, which is exactly right on the Responses wire where it rides a
/// `custom_tool_call.input` field. On object-shaped wires (Chat Completions
/// `function.arguments`, Anthropic `tool_use.input`) the same history replays
/// as a quoted string literal, and strict gateways reject the whole request
/// with a "function.arguments must be JSON" style 400 — so a session that ran
/// a freeform call under one wire dies on every later turn under another.
///
/// The repair wraps the raw text into the single string property the tool's
/// own declared schema requires (apply_patch declares `patch`), so the object
/// both parses and validates. Objects pass through untouched, and a schema
/// without exactly one required string property falls back to `value`.
pub(crate) fn objectified_tool_input(input: &RuntimeJson, tools: &[ToolSpec]) -> RuntimeJson {
    if input.is_object() {
        return input.clone();
    }
    let mut object = RuntimeObject::new();
    object.insert(single_string_property(tools), input.clone());
    RuntimeJson::Object(object)
}

fn single_string_property(tools: &[ToolSpec]) -> RuntimeString {
    let mut candidate: Option<RuntimeString> = None;
    for tool in tools {
        let Some(properties) = tool
            .input_schema
            .get("properties")
            .and_then(|v| v.as_object())
        else {
            continue;
        };
        let mut strings = properties.entries().filter_map(|(key, schema)| {
            schema
                .get("type")
                .and_then(|t| t.as_str())
                .filter(|t| *t == "string")
                .map(|_| key)
        });
        let Some(first) = strings.next() else {
            continue;
        };
        if strings.next().is_some() {
            continue;
        }
        candidate = Some(first);
        break;
    }
    candidate.unwrap_or_else(|| RuntimeString::from("value"))
}

/// Maximum bytes read from a non-2xx HTTP error response body so a gateway that
/// echoes multi-megabyte request payloads (such as base64 media) cannot exhaust
/// memory or stall regex classification.
pub const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
const ERROR_BODY_TRUNCATED_SUFFIX: &str = " …[error body truncated]";

/// Drain at most `limit` bytes from a byte chunk stream, stopping immediately
/// once `limit` is crossed so the remaining network body is dropped unread.
pub async fn read_bounded_body_stream<S, E>(mut stream: S, limit: usize) -> String
where
    S: futures::Stream<Item = Result<bytes::Bytes, E>> + Unpin,
{
    use futures::StreamExt as _;
    let mut buf = Vec::new();
    let mut truncated = false;
    while let Some(chunk) = stream.next().await {
        let Ok(chunk) = chunk else {
            break;
        };
        let remaining = limit.saturating_sub(buf.len());
        if chunk.len() > remaining {
            buf.extend_from_slice(&chunk[..remaining]);
            truncated = true;
            break;
        }
        buf.extend_from_slice(&chunk);
        if buf.len() == limit {
            if let Some(Ok(next)) = stream.next().await {
                if !next.is_empty() {
                    truncated = true;
                }
            }
            break;
        }
    }
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if truncated {
        text.push_str(ERROR_BODY_TRUNCATED_SUFFIX);
    }
    text
}

/// Read a non-2xx HTTP response body up to [`MAX_ERROR_BODY_BYTES`].
pub(crate) async fn read_bounded_error_body(resp: reqwest::Response) -> String {
    read_bounded_body_stream(resp.bytes_stream(), MAX_ERROR_BODY_BYTES).await
}

fn extract_details_error_code(details: &RuntimeJson) -> Option<&RuntimeString> {
    if let Some(code) = details
        .get("error_code")
        .or_else(|| details.get("errorCode"))
        .or_else(|| details.get("code"))
        .and_then(RuntimeJson::as_str)
        .filter(|s| !s.is_empty())
    {
        return Some(code);
    }
    if let RuntimeJson::Array(items) = details {
        for item in items {
            if let Some(code) = item
                .get("error_code")
                .or_else(|| item.get("errorCode"))
                .or_else(|| item.get("code"))
                .or_else(|| item.get("reason"))
                .and_then(RuntimeJson::as_str)
                .filter(|s| !s.is_empty())
            {
                return Some(code);
            }
        }
    }
    None
}

/// Extract a machine-readable error code from `error.code`, nested
/// `error.details.error_code` / `error.details[*].error_code`, or top-level `code`.
pub fn extract_nested_error_code(root: &RuntimeJson) -> Option<String> {
    let err = root.get("error");
    err.and_then(|e| e.get("code"))
        .and_then(RuntimeJson::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            err.and_then(|e| e.get("details"))
                .and_then(extract_details_error_code)
        })
        .or_else(|| root.get("details").and_then(extract_details_error_code))
        .or_else(|| {
            root.get("code")
                .and_then(RuntimeJson::as_str)
                .filter(|s| !s.is_empty())
        })
        .map(diagnostic_string)
}
