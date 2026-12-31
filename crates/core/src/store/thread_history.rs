//! Provider-free transcript replay. Prompt compaction must not erase saved UI history.

use crate::engine::session::TurnIndex;
use crate::runtime_values::{
    runtime_codec, runtime_json, RuntimeCodecError, RuntimeEncode, RuntimeEncoder, RuntimeJson,
    RuntimeObject, RuntimeString,
};
use crate::schemas::message::{CompactBoundaryMessage, Message};
use crate::schemas::rollout::{RolloutItem, SessionRole};
use crate::store::media_pool;
use std::collections::HashMap;
use std::path::Path;

/// Maximum serialized byte size kept inline for an ordinary `tool_use.input`
/// in paged display projections.
pub const MAX_DISPLAY_TOOL_INPUT_BYTES: usize = 256 * 1024;
/// Higher threshold for code-editing tools whose inputs drive inline diff cards.
pub const MAX_DISPLAY_EDIT_TOOL_INPUT_BYTES: usize = 1024 * 1024;
/// Maximum UTF-8 prefix bytes preserved in a truncated payload preview.
pub const MAX_DISPLAY_TOOL_INPUT_PREVIEW_BYTES: usize = 4 * 1024;
/// Maximum UTF-8 byte size kept inline for `tool_result` error text blocks.
pub const MAX_DISPLAY_TOOL_ERROR_BYTES: usize = 64 * 1024;
/// Maximum UTF-8 byte size kept inline for string fields inside `tool_result.output`.
pub const MAX_DISPLAY_TOOL_OUTPUT_TEXT_BYTES: usize = 64 * 1024;
/// Inline base64 images larger than this threshold are pooled to local media files
/// in paged display projections; tiny inline fixtures stay untouched without disk churn.
pub const MIN_POOLED_INLINE_IMAGE_BASE64_BYTES: usize = 64 * 1024;
const MAX_OUTPUT_WALK_DEPTH: usize = 64;

/// Rollout event marking the end of a side task's inherited parent context prefix.
pub const SIDE_TASK_BOUNDARY_EVENT: &str = "side_task_boundary";

/// Return the rollout index where a side task's own visible history begins.
/// Ordinary and forked main threads return `0` so inherited branch history stays visible.
pub fn side_task_visible_start_index(items: &[RolloutItem]) -> usize {
    let is_side_task = items.iter().find_map(|item| match item {
        RolloutItem::SessionMeta { meta, .. } => Some(meta.role == Some(SessionRole::SideTask)),
        _ => None,
    });
    if is_side_task != Some(true) {
        return 0;
    }
    for (index, item) in items.iter().enumerate() {
        match item {
            RolloutItem::SessionMeta { .. } => continue,
            RolloutItem::Event(event)
                if event.event == SIDE_TASK_BOUNDARY_EVENT
                    || event.event == "approval_parent_history" =>
            {
                return index + 1;
            }
            RolloutItem::Checkpoint(_) | RolloutItem::TurnContext { .. } => return index,
            RolloutItem::Event(event)
                if event.event == "prediction_source" || event.event == "turn_goal_metadata" =>
            {
                return index;
            }
            _ => continue,
        }
    }
    items.len()
}

/// Collect message UUIDs belonging to a side task's hidden inherited parent prefix.
pub fn side_task_hidden_message_ids(items: &[RolloutItem]) -> Vec<RuntimeString> {
    let end = side_task_visible_start_index(items);
    items[..end]
        .iter()
        .filter_map(|item| match item {
            RolloutItem::Message { message } => Some(match message {
                Message::User(m) => m.uuid.clone(),
                Message::Assistant(m) => m.uuid.clone(),
                Message::ToolResult(m) => m.uuid.clone(),
                Message::System(m) => m.uuid.clone(),
                Message::CompactBoundary(m) => m.uuid.clone(),
            }),
            _ => None,
        })
        .collect()
}

#[derive(Debug)]
pub(crate) struct SavedPathReference {
    pub path: String,
    pub exact: bool,
}

/// Read the file declarations a capture tool writes beside its returned image
/// bytes. Older records did not stamp `sourcePath` on the image block itself,
/// but their `Saved:` line carries the same durable identity.
pub(crate) fn saved_path_references(text: &str) -> Vec<SavedPathReference> {
    let mut references = Vec::new();
    for line in text.lines() {
        let Some((_, declaration)) = line.split_once("Saved: ") else {
            continue;
        };
        let declaration = declaration.trim();
        if declaration.starts_with('"') || declaration.starts_with('[') {
            let Ok(value) = serde_json::from_str::<serde_json::Value>(declaration) else {
                continue;
            };
            let values = match value {
                serde_json::Value::Array(values) => values,
                value => vec![value],
            };
            for value in values {
                if let serde_json::Value::String(path) = value {
                    if !path.chars().any(|ch| ch.is_control()) {
                        references.push(SavedPathReference { path, exact: true });
                    }
                }
            }
        } else {
            references.extend(
                declaration
                    .split(',')
                    .map(str::trim)
                    .filter(|path| !path.is_empty())
                    .map(|path| SavedPathReference {
                        path: path.to_string(),
                        exact: false,
                    }),
            );
        }
    }
    references
}

/// Display-only image substitution shared by saved page readers and the facade.
/// A missing or non-scalar path keeps the complete inline image.
pub fn substitute_image_sources(row: &mut RuntimeJson) {
    let Some(content) = row.get_mut("content").and_then(RuntimeJson::as_array_mut) else {
        return;
    };
    let saved = content
        .iter()
        .filter(|block| {
            block
                .get("type")
                .and_then(RuntimeJson::as_string)
                .is_some_and(|kind| kind == "text")
        })
        .filter_map(|block| block.get("text").and_then(RuntimeJson::as_string))
        .filter_map(|text| text.try_to_utf8().ok())
        .flat_map(|text| saved_path_references(&text))
        .collect::<Vec<_>>();
    let mut saved_index = 0;
    for block in content {
        let kind = block
            .get("type")
            .and_then(RuntimeJson::as_string)
            .and_then(|kind| kind.try_to_utf8().ok());
        let Some(kind) = kind.as_deref() else {
            continue;
        };
        if !matches!(kind, "image" | "document" | "media") {
            continue;
        }
        if kind == "image" && block.get("sourcePath").is_none() {
            while saved_index < saved.len() {
                let candidate = &saved[saved_index];
                saved_index += 1;
                let exists = std::path::Path::new(&candidate.path).is_file();
                if exists || candidate.exact || saved.len() == 1 {
                    if let Some(fields) = block.as_object_mut() {
                        fields.insert(
                            "sourcePath",
                            RuntimeJson::String(candidate.path.clone().into()),
                        );
                    }
                    break;
                }
            }
        }
        let Some(path) = block
            .get("sourcePath")
            .and_then(RuntimeJson::as_string)
            .and_then(|path| path.try_to_utf8().ok())
        else {
            continue;
        };
        if !std::path::Path::new(&path).is_file() {
            continue;
        }
        let mut reference = crate::runtime_values::RuntimeObject::new();
        reference.insert("type", RuntimeJson::String(kind.into()));
        reference.insert("path", RuntimeJson::String(path.into()));
        if let Some(mime) = block.get("mimeType").filter(|mime| !mime.is_null()) {
            reference.insert("mimeType", mime.clone());
        }
        if matches!(kind, "document" | "media") {
            if let Some(filename) = block.get("filename").filter(|name| !name.is_null()) {
                reference.insert("filename", filename.clone());
            }
        }
        *block = RuntimeJson::Object(reference);
    }
    if let Some(extra) = row
        .get_mut("extraUserBlocks")
        .and_then(RuntimeJson::as_array_mut)
    {
        for block in extra {
            let kind = block
                .get("type")
                .and_then(RuntimeJson::as_string)
                .and_then(|kind| kind.try_to_utf8().ok());
            let Some(kind) = kind.as_deref() else {
                continue;
            };
            if !matches!(kind, "image" | "document" | "media") {
                continue;
            }
            let Some(path) = block
                .get("sourcePath")
                .and_then(RuntimeJson::as_string)
                .and_then(|path| path.try_to_utf8().ok())
            else {
                continue;
            };
            if !std::path::Path::new(&path).is_file() {
                continue;
            }
            let mut reference = crate::runtime_values::RuntimeObject::new();
            reference.insert("type", RuntimeJson::String(kind.into()));
            reference.insert("path", RuntimeJson::String(path.into()));
            if let Some(mime) = block.get("mimeType").filter(|mime| !mime.is_null()) {
                reference.insert("mimeType", mime.clone());
            }
            if matches!(kind, "document" | "media") {
                if let Some(filename) = block.get("filename").filter(|name| !name.is_null()) {
                    reference.insert("filename", filename.clone());
                }
            }
            *block = RuntimeJson::Object(reference);
        }
    }
}

/// Display-only bounding for paged history rows before IPC page-size guards.
///
/// Never mutates on-disk rollout files or model-resume state. Replaces
/// surviving `sourcePath` images first, pools remaining inline base64 images
/// into the shared content-addressed media directory, compacts oversized
/// `tool_use.input` payloads, and truncates oversized `tool_result` error and
/// structured output text on UTF-8 character boundaries.
pub fn bound_history_row_for_display(row: &mut RuntimeJson) {
    let media_dir = crate::fs::paths::media_pool_dir();
    bound_history_row_for_display_in(row, Path::new(&media_dir));
}

/// Display-only bounding with an explicit shared media pool directory.
pub fn bound_history_row_for_display_in(row: &mut RuntimeJson, media_dir: &Path) {
    substitute_image_sources(row);
    pool_content_inline_images(row, media_dir);

    let row_type = row
        .get("type")
        .and_then(RuntimeJson::as_string)
        .and_then(|kind| kind.try_to_utf8().ok());
    match row_type.as_deref() {
        Some("assistant") => bound_assistant_tool_inputs(row),
        Some("tool_result") => bound_tool_result_display(row, media_dir),
        _ => {}
    }
}

/// Bound a standalone `tool_result_output` JSON payload before writing it into
/// `thread_index` chunks or returning it for display.
pub fn bound_tool_output_for_display(output: &mut RuntimeJson) {
    let media_dir = crate::fs::paths::media_pool_dir();
    bound_tool_output_for_display_in(output, Path::new(&media_dir));
}

/// Bound a standalone `tool_result_output` JSON payload using an explicit media pool directory.
pub fn bound_tool_output_for_display_in(output: &mut RuntimeJson, media_dir: &Path) {
    pool_tool_output_images(output, media_dir);
    truncate_oversized_output_strings(output, 0);
    bound_orchestrated_stage_items(output);
    bound_oversized_tool_output(output);
}

/// Build a compact truncated placeholder for a streaming `tool_result_output`
/// payload that exceeded the in-memory materialization cap.
pub fn truncated_output_placeholder(preview_utf8: &str, original_bytes: usize) -> RuntimeJson {
    let preview_end = floor_char_boundary_idx(preview_utf8, MAX_DISPLAY_TOOL_INPUT_PREVIEW_BYTES);
    let mut obj = RuntimeObject::new();
    obj.insert("_truncated", RuntimeJson::Bool(true));
    obj.insert("_originalBytes", RuntimeJson::from(original_bytes as u64));
    obj.insert(
        "preview",
        RuntimeJson::String(preview_utf8[..preview_end].into()),
    );
    RuntimeJson::Object(obj)
}

/// Bound a serialized `Message` JSON row before chunking it into `thread_index`
/// (`history_item_chunks`), keeping the row schema-compatible with `Message`
/// decoding (`base64: ""` + `sourcePath`) and Schema v10 readers.
pub fn bound_message_for_index_storage(row: &mut RuntimeJson) {
    let media_dir = crate::fs::paths::media_pool_dir();
    bound_message_for_index_storage_in(row, Path::new(&media_dir));
}

/// Bound a serialized `Message` JSON row for `thread_index` chunk storage using
/// an explicit media pool directory.
pub fn bound_message_for_index_storage_in(row: &mut RuntimeJson, media_dir: &Path) {
    pool_message_media_preserving_wire_shape(row, media_dir);

    let row_type = row
        .get("type")
        .and_then(RuntimeJson::as_string)
        .and_then(|kind| kind.try_to_utf8().ok());
    match row_type.as_deref() {
        Some("assistant") => bound_assistant_tool_inputs(row),
        Some("tool_result") => {
            bound_tool_result_display(row, media_dir);
            bound_tool_result_content_text_for_index(row);
        }
        _ => {}
    }
}

fn pool_message_media_preserving_wire_shape(row: &mut RuntimeJson, media_dir: &Path) {
    if let Some(content) = row.get_mut("content").and_then(RuntimeJson::as_array_mut) {
        let saved = content
            .iter()
            .filter(|block| {
                block
                    .get("type")
                    .and_then(RuntimeJson::as_string)
                    .is_some_and(|kind| kind == "text")
            })
            .filter_map(|block| block.get("text").and_then(RuntimeJson::as_string))
            .filter_map(|text| text.try_to_utf8().ok())
            .flat_map(|text| saved_path_references(&text))
            .collect::<Vec<_>>();
        let mut saved_index = 0;
        for block in content.iter_mut() {
            let is_image = block
                .get("type")
                .and_then(RuntimeJson::as_string)
                .is_some_and(|kind| kind == "image");
            if is_image && block.get("sourcePath").is_none() {
                while saved_index < saved.len() {
                    let candidate = &saved[saved_index];
                    saved_index += 1;
                    let exists = Path::new(&candidate.path).is_file();
                    if exists || candidate.exact || saved.len() == 1 {
                        if let Some(fields) = block.as_object_mut() {
                            fields.insert(
                                "sourcePath",
                                RuntimeJson::String(candidate.path.clone().into()),
                            );
                        }
                        break;
                    }
                }
            }
        }
        pool_media_blocks_preserving_wire_shape(content, media_dir);
    }
    if let Some(extra) = row
        .get_mut("extraUserBlocks")
        .and_then(RuntimeJson::as_array_mut)
    {
        pool_media_blocks_preserving_wire_shape(extra, media_dir);
    }
}

fn pool_media_blocks_preserving_wire_shape(blocks: &mut [RuntimeJson], media_dir: &Path) {
    for block in blocks {
        let kind = block
            .get("type")
            .and_then(RuntimeJson::as_string)
            .and_then(|value| value.try_to_utf8().ok());
        let Some(kind) = kind.as_deref() else {
            continue;
        };
        if !matches!(kind, "image" | "document" | "media") {
            continue;
        }
        let has_surviving_source = block
            .get("sourcePath")
            .and_then(RuntimeJson::as_string)
            .and_then(|path| path.try_to_utf8().ok())
            .filter(|path| !path.is_empty())
            .is_some_and(|path| Path::new(&path).is_file());
        if has_surviving_source {
            if let Some(fields) = block.as_object_mut() {
                if fields
                    .get("base64")
                    .and_then(RuntimeJson::as_string)
                    .is_some_and(|b64| !b64.is_empty())
                {
                    fields.insert("base64", RuntimeJson::String(RuntimeString::default()));
                }
            }
            continue;
        }
        let Some(base64) = block
            .get("base64")
            .and_then(RuntimeJson::as_string)
            .and_then(|encoded| encoded.try_to_utf8().ok())
        else {
            continue;
        };
        if base64.len() <= MIN_POOLED_INLINE_IMAGE_BASE64_BYTES {
            continue;
        }
        let declared_mime = block
            .get("mimeType")
            .or_else(|| block.get("mime_type"))
            .and_then(RuntimeJson::as_string)
            .and_then(|mime| mime.try_to_utf8().ok());
        let pooled: Option<(String, String)> = match kind {
            "image" => {
                media_pool::pool_base64_image_in(media_dir, &base64, declared_mime.as_deref())
                    .map(|p| (p.path, p.mime_type.to_string()))
            }
            "document" => {
                media_pool::pool_base64_document_in(media_dir, &base64, declared_mime.as_deref())
                    .map(|p| (p.path, p.mime_type.to_string()))
            }
            "media" => media_pool::pool_base64_native_media_in(
                media_dir,
                &base64,
                declared_mime.as_deref(),
            )
            .map(|p| (p.path, p.mime_type.to_string())),
            _ => None,
        };
        let Some((pooled_path, pooled_mime)) = pooled else {
            continue;
        };
        if let Some(fields) = block.as_object_mut() {
            fields.insert("sourcePath", RuntimeJson::String(pooled_path.into()));
            fields.insert("base64", RuntimeJson::String(RuntimeString::default()));
            fields.insert("mimeType", RuntimeJson::String(pooled_mime.into()));
        }
    }
}

fn bound_tool_result_content_text_for_index(row: &mut RuntimeJson) {
    let Some(content) = row.get_mut("content") else {
        return;
    };
    match content {
        RuntimeJson::String(text) => {
            let utf8 = runtime_string_utf8_lossy(text);
            if let Some(truncated) = truncate_utf8_head_tail(&utf8, MAX_DISPLAY_TOOL_INPUT_BYTES) {
                *text = truncated.into();
            }
        }
        RuntimeJson::Array(blocks) => {
            for block in blocks {
                if block
                    .get("type")
                    .and_then(RuntimeJson::as_string)
                    .is_some_and(|kind| kind == "text")
                {
                    if let Some(RuntimeJson::String(text)) = block.get_mut("text") {
                        let utf8 = runtime_string_utf8_lossy(text);
                        if let Some(truncated) =
                            truncate_utf8_head_tail(&utf8, MAX_DISPLAY_TOOL_INPUT_BYTES)
                        {
                            *text = truncated.into();
                        }
                    }
                }
            }
        }
        _ => {}
    }
}

fn floor_char_boundary_idx(text: &str, max_bytes: usize) -> usize {
    if max_bytes >= text.len() {
        return text.len();
    }
    let mut idx = max_bytes;
    while idx > 0 && !text.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

fn ceil_char_boundary_idx(text: &str, min_bytes: usize) -> usize {
    if min_bytes >= text.len() {
        return text.len();
    }
    let mut idx = min_bytes;
    while idx < text.len() && !text.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

/// UTF-8 safe head-and-tail truncation preserving both the start and end of
/// an oversized string with an omitted-byte marker in the middle.
pub fn truncate_utf8_head_tail(text: &str, max_bytes: usize) -> Option<String> {
    if text.len() <= max_bytes {
        return None;
    }
    let max_marker_len = format!("\n[... truncated {} bytes ...]\n", text.len()).len();
    if max_bytes <= max_marker_len {
        let cut = floor_char_boundary_idx(text, max_bytes);
        return Some(text[..cut].to_string());
    }
    let budget = max_bytes - max_marker_len;
    let head_budget = budget / 2;
    let tail_budget = budget - head_budget;
    let head_end = floor_char_boundary_idx(text, head_budget);
    let raw_tail_start = text.len().saturating_sub(tail_budget);
    let tail_start = ceil_char_boundary_idx(text, raw_tail_start).max(head_end);
    let omitted = tail_start.saturating_sub(head_end);
    if omitted == 0 {
        return None;
    }
    let mut out = String::with_capacity(max_bytes);
    out.push_str(&text[..head_end]);
    out.push_str(&format!("\n[... truncated {omitted} bytes ...]\n"));
    out.push_str(&text[tail_start..]);
    Some(out)
}

fn utf8_prefix(text: &str, max_bytes: usize) -> String {
    let end = floor_char_boundary_idx(text, max_bytes);
    text[..end].to_string()
}

fn runtime_string_utf8_lossy(value: &RuntimeString) -> String {
    value
        .try_to_utf8()
        .unwrap_or_else(|_| String::from_utf16_lossy(value.as_utf16()))
}

fn serialized_json_utf8(value: &RuntimeJson) -> String {
    runtime_string_utf8_lossy(&runtime_json::stringify(value))
}

fn truncated_placeholder(serialized: &str, preserve_from: Option<&RuntimeObject>) -> RuntimeJson {
    let mut placeholder = RuntimeObject::new();
    placeholder.insert("_truncated", RuntimeJson::Bool(true));
    placeholder.insert(
        "_originalBytes",
        RuntimeJson::Number((serialized.len() as u64).into()),
    );
    if let Some(source) = preserve_from {
        for key in ["file_path", "path", "notebook_path"] {
            if let Some(val) = source.get(key).and_then(RuntimeJson::as_string) {
                let text = runtime_string_utf8_lossy(val);
                if text.len() <= 4096 {
                    placeholder.insert(key, RuntimeJson::String(val.clone()));
                }
            }
        }
    }
    placeholder.insert(
        "preview",
        RuntimeJson::String(utf8_prefix(serialized, MAX_DISPLAY_TOOL_INPUT_PREVIEW_BYTES).into()),
    );
    RuntimeJson::Object(placeholder)
}

fn is_edit_tool_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "edit"
            | "write"
            | "multi_edit"
            | "multiedit"
            | "apply_patch"
            | "applypatch"
            | "notebook_edit"
            | "notebookedit"
    )
}

fn pool_content_inline_images(row: &mut RuntimeJson, media_dir: &Path) {
    if let Some(content) = row.get_mut("content").and_then(RuntimeJson::as_array_mut) {
        pool_inline_media_blocks_in_slice(content, media_dir);
    }
    if let Some(extra) = row
        .get_mut("extraUserBlocks")
        .and_then(RuntimeJson::as_array_mut)
    {
        pool_inline_media_blocks_in_slice(extra, media_dir);
    }
}

fn pool_inline_media_blocks_in_slice(blocks: &mut [RuntimeJson], media_dir: &Path) {
    for block in blocks {
        let kind = block
            .get("type")
            .and_then(RuntimeJson::as_string)
            .and_then(|value| value.try_to_utf8().ok());
        let Some(kind) = kind.as_deref() else {
            continue;
        };
        if !matches!(kind, "image" | "document" | "media") {
            continue;
        }
        if block
            .get("path")
            .and_then(RuntimeJson::as_string)
            .and_then(|path| path.try_to_utf8().ok())
            .is_some_and(|path| Path::new(&path).is_file())
        {
            continue;
        }
        let Some(base64) = block
            .get("base64")
            .and_then(RuntimeJson::as_string)
            .and_then(|encoded| encoded.try_to_utf8().ok())
        else {
            continue;
        };
        if base64.len() <= MIN_POOLED_INLINE_IMAGE_BASE64_BYTES {
            continue;
        }
        let declared_mime = block
            .get("mimeType")
            .or_else(|| block.get("mime_type"))
            .and_then(RuntimeJson::as_string)
            .and_then(|mime| mime.try_to_utf8().ok());
        match kind {
            "image" => {
                let Some(pooled) =
                    media_pool::pool_base64_image_in(media_dir, &base64, declared_mime.as_deref())
                else {
                    continue;
                };
                let mut reference = RuntimeObject::new();
                reference.insert("type", RuntimeJson::String("image".into()));
                reference.insert("path", RuntimeJson::String(pooled.path.into()));
                reference.insert("mimeType", RuntimeJson::String(pooled.mime_type.into()));
                *block = RuntimeJson::Object(reference);
            }
            "document" => {
                let Some(pooled) = media_pool::pool_base64_document_in(
                    media_dir,
                    &base64,
                    declared_mime.as_deref(),
                ) else {
                    continue;
                };
                let filename = block.get("filename").filter(|v| !v.is_null()).cloned();
                let mut reference = RuntimeObject::new();
                reference.insert("type", RuntimeJson::String("document".into()));
                reference.insert("path", RuntimeJson::String(pooled.path.into()));
                reference.insert("mimeType", RuntimeJson::String(pooled.mime_type.into()));
                if let Some(filename) = filename {
                    reference.insert("filename", filename);
                }
                *block = RuntimeJson::Object(reference);
            }
            "media" => {
                let Some(pooled) = media_pool::pool_base64_native_media_in(
                    media_dir,
                    &base64,
                    declared_mime.as_deref(),
                ) else {
                    continue;
                };
                let filename = block.get("filename").filter(|v| !v.is_null()).cloned();
                let mut reference = RuntimeObject::new();
                reference.insert("type", RuntimeJson::String("media".into()));
                reference.insert("path", RuntimeJson::String(pooled.path.into()));
                reference.insert("mimeType", RuntimeJson::String(pooled.mime_type.into()));
                if let Some(filename) = filename {
                    reference.insert("filename", filename);
                }
                *block = RuntimeJson::Object(reference);
            }
            _ => {}
        }
    }
}

fn bound_assistant_tool_inputs(row: &mut RuntimeJson) {
    let Some(content) = row.get_mut("content").and_then(RuntimeJson::as_array_mut) else {
        return;
    };
    for block in content {
        if block
            .get("type")
            .and_then(RuntimeJson::as_string)
            .is_none_or(|kind| kind != "tool_use")
        {
            continue;
        }
        let tool_name = block
            .get("name")
            .and_then(RuntimeJson::as_string)
            .map(runtime_string_utf8_lossy)
            .unwrap_or_default();
        let edit_tool = is_edit_tool_name(&tool_name);
        let threshold = if edit_tool {
            MAX_DISPLAY_EDIT_TOOL_INPUT_BYTES
        } else {
            MAX_DISPLAY_TOOL_INPUT_BYTES
        };
        let Some(input) = block.get_mut("input") else {
            continue;
        };
        let serialized = serialized_json_utf8(input);
        if serialized.len() > threshold {
            let preserve = if edit_tool { input.as_object() } else { None };
            *input = truncated_placeholder(&serialized, preserve);
        }
    }
}

fn bound_tool_result_display(row: &mut RuntimeJson, media_dir: &Path) {
    let is_error = row
        .get("isError")
        .and_then(RuntimeJson::as_bool)
        .unwrap_or(false);
    if is_error {
        if let Some(content) = row.get_mut("content") {
            match content {
                RuntimeJson::String(text) => {
                    let utf8 = runtime_string_utf8_lossy(text);
                    if let Some(truncated) =
                        truncate_utf8_head_tail(&utf8, MAX_DISPLAY_TOOL_ERROR_BYTES)
                    {
                        *text = truncated.into();
                    }
                }
                RuntimeJson::Array(blocks) => {
                    for block in blocks {
                        if block
                            .get("type")
                            .and_then(RuntimeJson::as_string)
                            .is_some_and(|kind| kind == "text")
                        {
                            if let Some(RuntimeJson::String(text)) = block.get_mut("text") {
                                let utf8 = runtime_string_utf8_lossy(text);
                                if let Some(truncated) =
                                    truncate_utf8_head_tail(&utf8, MAX_DISPLAY_TOOL_ERROR_BYTES)
                                {
                                    *text = truncated.into();
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    if let Some(output) = row.get_mut("output") {
        bound_tool_output_for_display_in(output, media_dir);
    }
}

fn pool_tool_output_images(output: &mut RuntimeJson, media_dir: &Path) {
    let Some(obj) = output.as_object_mut() else {
        return;
    };

    // Shape 1: dynamic / structured `contentItems` with `input_image` / `inputImage`.
    if let Some(items) = obj
        .get_mut("contentItems")
        .and_then(RuntimeJson::as_array_mut)
    {
        for item in items {
            let Some(block) = item.as_object_mut() else {
                continue;
            };
            let kind = block
                .get("type")
                .and_then(RuntimeJson::as_string)
                .and_then(|s| s.try_to_utf8().ok());
            if !matches!(kind.as_deref(), Some("input_image" | "inputImage")) {
                continue;
            }
            let url = block
                .get("image_url")
                .or_else(|| block.get("imageUrl"))
                .and_then(RuntimeJson::as_string)
                .and_then(|s| s.try_to_utf8().ok());
            let Some(url) = url else {
                continue;
            };
            if url.len() <= MIN_POOLED_INLINE_IMAGE_BASE64_BYTES {
                continue;
            }
            let Some(pooled) = media_pool::pool_data_url_image_in(media_dir, &url) else {
                continue;
            };
            block.remove("image_url");
            block.remove("imageUrl");
            block.insert("path", RuntimeJson::String(pooled.path.into()));
            block.insert("mimeType", RuntimeJson::String(pooled.mime_type.into()));
        }
    }

    // Shape 2: MCP `content` array with `{ type: "image", data, mimeType }`.
    if let Some(items) = obj.get_mut("content").and_then(RuntimeJson::as_array_mut) {
        for item in items {
            let Some(block) = item.as_object_mut() else {
                continue;
            };
            if block
                .get("type")
                .and_then(RuntimeJson::as_string)
                .is_none_or(|kind| kind != "image")
            {
                continue;
            }
            let Some(encoded) = block
                .get("data")
                .and_then(RuntimeJson::as_string)
                .and_then(|s| s.try_to_utf8().ok())
            else {
                continue;
            };
            if encoded.len() <= MIN_POOLED_INLINE_IMAGE_BASE64_BYTES {
                continue;
            }
            let declared_mime = block
                .get("mimeType")
                .and_then(RuntimeJson::as_string)
                .and_then(|s| s.try_to_utf8().ok());
            let Some(pooled) =
                media_pool::pool_base64_image_in(media_dir, &encoded, declared_mime.as_deref())
            else {
                continue;
            };
            block.remove("data");
            block.insert("path", RuntimeJson::String(pooled.path.into()));
            block.insert("mimeType", RuntimeJson::String(pooled.mime_type.into()));
        }
    }

    // Shape 3: browser capture result `{ ok: true, operation: "browser_*", response: { value: { dataUrl } } }`.
    let is_browser_ok = obj.get("ok").and_then(RuntimeJson::as_bool) == Some(true)
        && obj
            .get("operation")
            .and_then(RuntimeJson::as_string)
            .and_then(|op| op.try_to_utf8().ok())
            .is_some_and(|op| op.starts_with("browser_"));
    if is_browser_ok {
        if let Some(value) = obj
            .get_mut("response")
            .and_then(RuntimeJson::as_object_mut)
            .and_then(|resp| resp.get_mut("value"))
            .and_then(RuntimeJson::as_object_mut)
        {
            let data_url = value
                .get("dataUrl")
                .and_then(RuntimeJson::as_string)
                .and_then(|s| s.try_to_utf8().ok())
                .filter(|s| {
                    s.starts_with("data:image/") && s.len() > MIN_POOLED_INLINE_IMAGE_BASE64_BYTES
                });
            if let Some(url) = data_url {
                if let Some(pooled) = media_pool::pool_data_url_image_in(media_dir, &url) {
                    value.remove("dataUrl");
                    value.remove("data");
                    value.insert("pooledImagePath", RuntimeJson::String(pooled.path.into()));
                }
            }
        }
    }
}

fn truncate_oversized_output_strings(value: &mut RuntimeJson, depth: usize) {
    if depth >= MAX_OUTPUT_WALK_DEPTH {
        return;
    }
    match value {
        RuntimeJson::String(text) => {
            let utf8 = runtime_string_utf8_lossy(text);
            if let Some(truncated) =
                truncate_utf8_head_tail(&utf8, MAX_DISPLAY_TOOL_OUTPUT_TEXT_BYTES)
            {
                *text = truncated.into();
            }
        }
        RuntimeJson::Array(items) => {
            for item in items {
                truncate_oversized_output_strings(item, depth + 1);
            }
        }
        RuntimeJson::Object(obj) => {
            let keys: Vec<_> = obj.keys().collect();
            for key in keys {
                if let Some(entry) = obj.get_mut(key) {
                    truncate_oversized_output_strings(entry, depth + 1);
                }
            }
        }
        _ => {}
    }
}

fn bound_orchestrated_stage_items(output: &mut RuntimeJson) {
    let Some(obj) = output.as_object_mut() else {
        return;
    };
    if obj
        .get("kind")
        .and_then(RuntimeJson::as_string)
        .is_none_or(|kind| kind != "orchestrated_stage")
    {
        return;
    }
    let Some(items) = obj.get_mut("items").and_then(RuntimeJson::as_array_mut) else {
        return;
    };
    for item in items {
        let Some(args) = item.get_mut("arguments") else {
            continue;
        };
        let serialized = serialized_json_utf8(args);
        if serialized.len() > MAX_DISPLAY_TOOL_INPUT_BYTES {
            *args = truncated_placeholder(&serialized, None);
        }
    }
}

fn is_structural_output_key(key: &str) -> bool {
    matches!(
        key,
        "ok" | "found"
            | "kind"
            | "path"
            | "operation"
            | "artifactPaths"
            | "task_type"
            | "task_id"
            | "command"
            | "status"
            | "delivery"
            | "resumed"
            | "goal"
            | "skipped"
            | "message"
            | "contentItems"
            | "content"
            | "response"
    )
}

fn bound_oversized_tool_output(output: &mut RuntimeJson) {
    if output
        .get("kind")
        .and_then(RuntimeJson::as_string)
        .is_some_and(|kind| kind == "orchestrated_stage")
    {
        return;
    }
    let serialized = serialized_json_utf8(output);
    if serialized.len() <= MAX_DISPLAY_TOOL_INPUT_BYTES {
        return;
    }
    let Some(obj) = output.as_object_mut() else {
        *output = truncated_placeholder(&serialized, None);
        return;
    };
    let keys: Vec<_> = obj.keys().collect();
    for key in keys {
        let key_utf8 = runtime_string_utf8_lossy(&key);
        let Some(entry) = obj.get_mut(key.clone()) else {
            continue;
        };
        let entry_serialized = serialized_json_utf8(entry);
        if entry_serialized.len() > MAX_DISPLAY_TOOL_INPUT_BYTES
            || (!is_structural_output_key(&key_utf8)
                && entry_serialized.len() > MAX_DISPLAY_TOOL_OUTPUT_TEXT_BYTES)
        {
            *entry = truncated_placeholder(&entry_serialized, None);
        }
    }
    let after = serialized_json_utf8(output);
    if after.len() > MAX_DISPLAY_TOOL_INPUT_BYTES {
        let mut compact = RuntimeObject::new();
        if let Some(obj) = output.as_object() {
            for key in [
                "ok",
                "found",
                "kind",
                "path",
                "operation",
                "artifactPaths",
                "task_type",
                "task_id",
                "command",
                "status",
                "delivery",
                "resumed",
                "goal",
                "skipped",
                "message",
            ] {
                if let Some(val) = obj.get(key) {
                    if serialized_json_utf8(val).len() <= MAX_DISPLAY_TOOL_OUTPUT_TEXT_BYTES {
                        compact.insert(key, val.clone());
                    }
                }
            }
        }
        compact.insert("_truncated", RuntimeJson::Bool(true));
        compact.insert(
            "_originalBytes",
            RuntimeJson::Number((serialized.len() as u64).into()),
        );
        compact.insert(
            "preview",
            RuntimeJson::String(
                utf8_prefix(&serialized, MAX_DISPLAY_TOOL_INPUT_PREVIEW_BYTES).into(),
            ),
        );
        *output = RuntimeJson::Object(compact);
    }
}

/// Original messages and the same durable turn metadata used by a live history reply.
#[derive(Debug, Clone, PartialEq)]
pub struct ThreadHistory {
    pub history: Vec<Message>,
    pub turn_index: TurnIndex,
    /// Result-message UUID -> structured output persisted in a separate event.
    pub tool_outputs: HashMap<RuntimeString, RuntimeJson>,
    pub goal_completions: Vec<crate::goal::retained_context::GoalCompletion>,
}

impl RuntimeEncode for ThreadHistory {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut history = Vec::with_capacity(self.history.len());
        for message in &self.history {
            let mut encoded = runtime_codec::encode_value(message)?;
            if let Message::ToolResult(result) = message {
                if let (Some(output), RuntimeJson::Object(fields)) =
                    (self.tool_outputs.get(&result.uuid), &mut encoded)
                {
                    fields.insert("output", output.clone());
                }
            }
            history.push(encoded);
        }
        let mut encoded = runtime_codec::encode_value(&self.turn_index)?;
        let RuntimeJson::Object(result) = &mut encoded else {
            unreachable!("TurnIndex always encodes as an object");
        };
        result.insert("history", RuntimeJson::Array(history));
        result.insert(
            "goalCompletions",
            runtime_codec::encode_value(&self.goal_completions)?,
        );
        result.insert(
            "agentNotifications",
            runtime_codec::encode_value(&self.turn_index.agent_notifications)?,
        );
        out.emit(encoded)
    }
}

/// Fold the complete saved conversation, applying only actual conversation rewinds.
/// The input is a fixed file snapshot; this performs no I/O or provider initialization.
pub fn project_thread_history(items: Vec<RolloutItem>) -> ThreadHistory {
    let visible_start = side_task_visible_start_index(&items);
    let visible_items = &items[visible_start..];
    let goal_completions = crate::goal::retained_context::completions_from_rollout(visible_items);
    let mut retained = Vec::new();
    let mut tracker = super::history_rewind::RolloutTurnBoundaryTracker::new();
    for item in items.into_iter().skip(visible_start) {
        if matches!(item, RolloutItem::Rollback(_)) {
            if let Some(cut) = tracker.observe(&item, retained.len()) {
                retained.truncate(cut);
            }
            continue;
        }
        tracker.observe(&item, retained.len());
        retained.push(item);
    }

    let mut turn_index = super::jsonl_store::rollout_metadata(&retained).2;
    let mut history = Vec::new();
    let mut tool_outputs = HashMap::new();
    let mut result_messages = HashMap::new();
    let mut current_turn = None;
    for (position, item) in retained.into_iter().enumerate() {
        match item {
            RolloutItem::TurnContext { ctx } => current_turn = ctx.turn_id,
            RolloutItem::Message { message } => {
                if let Message::ToolResult(result) = &message {
                    result_messages.insert(
                        (current_turn.clone(), result.tool_use_id.clone()),
                        result.uuid.clone(),
                    );
                }
                // Compaction summaries are provider prompt context kept
                // inspectable in the rollout. A transcript replay must not
                // serve them as ordinary assistant replies; the summary a
                // client shows rides the compact boundary record below.
                if crate::context::compact::full_compact::is_compaction_output(&message) {
                    continue;
                }
                history.push(message);
            }
            RolloutItem::Compacted(compacted) if !compacted.is_history_repair() => {
                let uuid: RuntimeString = format!("history-compaction-{position}").into();
                if let Some(turn_id) = &current_turn {
                    turn_index
                        .message_turn
                        .insert(uuid.clone(), turn_id.clone());
                }
                history.push(Message::CompactBoundary(CompactBoundaryMessage {
                    native_compaction: None,
                    uuid,
                    summary: compacted.summary,
                }));
            }
            RolloutItem::Event(event) if event.event == "tool_result_output" => {
                if let Some(payload) = event.payload.as_ref().and_then(RuntimeJson::as_object) {
                    if let (Some(id), Some(output)) = (
                        payload.get("toolUseId").and_then(RuntimeJson::as_str),
                        payload.get("output"),
                    ) {
                        let turn_id = event.turn_id.clone().or_else(|| current_turn.clone());
                        let message_id = result_messages
                            .get(&(turn_id, id.clone()))
                            .or_else(|| result_messages.get(&(None, id.clone())));
                        if let Some(message_id) = message_id {
                            tool_outputs.insert(message_id.clone(), output.clone());
                        }
                    }
                }
            }
            _ => {}
        }
    }
    ThreadHistory {
        goal_completions,
        history,
        turn_index,
        tool_outputs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schemas::content::{ContentBlock, HarnessEnvelope, TextBlock};
    use crate::schemas::message::{AssistantMessage, UserMessage};
    use crate::schemas::rollout::CompactedItem;

    fn user(id: &str) -> Message {
        Message::User(UserMessage {
            question_answer: None,
            uuid: id.into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: "x".into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            is_meta: None,
        })
    }

    fn compaction_output_message(id: &str, text: &str) -> Message {
        Message::Assistant(AssistantMessage {
            uuid: id.into(),
            model: "m".into(),
            usage: None,
            content: vec![ContentBlock::Text(TextBlock {
                text: text.into(),
                citations: None,
                harness_envelope: Some(HarnessEnvelope::CompactionOutput),
                message_id: None,
                phase: None,
            })],
        })
    }

    fn item(message: Message) -> RolloutItem {
        RolloutItem::Message { message }
    }

    #[test]
    fn compaction_output_stays_out_of_the_replayed_transcript() {
        let history = project_thread_history(vec![
            item(user("u1")),
            item(compaction_output_message(
                "summary-1",
                "# Context checkpoint",
            )),
            RolloutItem::Compacted(CompactedItem {
                approval_parent_history: None,
                summary: "# Context checkpoint".into(),
                replaced_range: (0, 1),
                source_message_ids: None,
                replacement_history: None,
            }),
            item(user("u2")),
        ]);
        let uuids: Vec<_> = history
            .history
            .iter()
            .map(|message| match message {
                Message::User(user) => user.uuid.clone(),
                Message::Assistant(assistant) => assistant.uuid.clone(),
                Message::CompactBoundary(boundary) => boundary.uuid.clone(),
                other => panic!("unexpected replayed message {other:?}"),
            })
            .collect();
        assert_eq!(
            uuids,
            vec![
                RuntimeString::from("u1"),
                RuntimeString::from("history-compaction-2"),
                RuntimeString::from("u2"),
            ]
        );
        let Message::CompactBoundary(boundary) = &history.history[1] else {
            panic!("expected the boundary to carry the summary");
        };
        assert_eq!(boundary.summary, "# Context checkpoint");
    }

    #[test]
    fn saved_declaration_restores_a_legacy_inline_image_reference() {
        let dir = tempfile::tempdir().unwrap();
        let image = dir.path().join("capture.png");
        std::fs::write(&image, b"image bytes").unwrap();
        let source = serde_json::json!({
            "type":"tool_result",
            "uuid":"capture",
            "content":[
                {"type":"text","text":format!("Saved: {}", serde_json::json!(image.to_string_lossy()))},
                {"type":"image","mimeType":"image/png","base64":"aGVsbG8="}
            ]
        })
        .to_string();
        let mut row = crate::runtime_values::runtime_json::parse(&source.into()).unwrap();
        substitute_image_sources(&mut row);
        let content = row["content"].as_array().unwrap();
        assert_eq!(content[1]["type"].as_string().unwrap(), "image");
        assert_eq!(
            content[1]["path"].as_string().unwrap(),
            image.to_string_lossy().as_ref()
        );
        assert!(content[1].get("base64").is_none());
    }

    #[test]
    fn display_bounding_compacts_oversized_mcp_tool_inputs_and_preserves_edit_diffs() {
        let dir = tempfile::tempdir().unwrap();
        let large_mcp_arg = "x".repeat(300 * 1024);
        let medium_edit = "y".repeat(300 * 1024);
        let giant_edit = "z".repeat(MAX_DISPLAY_EDIT_TOOL_INPUT_BYTES + 1024);
        let source = serde_json::json!({
            "type": "assistant",
            "uuid": "a1",
            "content": [
                {
                    "type": "tool_use",
                    "id": "call-small",
                    "name": "mcp__docs__fetch",
                    "input": { "query": "hello" }
                },
                {
                    "type": "tool_use",
                    "id": "call-mcp",
                    "name": "mcp__design__upload",
                    "input": { "payload": large_mcp_arg }
                },
                {
                    "type": "tool_use",
                    "id": "call-edit-medium",
                    "name": "Write",
                    "input": { "file_path": "/tmp/app.ts", "content": medium_edit }
                },
                {
                    "type": "tool_use",
                    "id": "call-edit-giant",
                    "name": "Write",
                    "input": { "file_path": "/tmp/huge.ts", "content": giant_edit }
                }
            ]
        })
        .to_string();
        let mut row = runtime_json::parse(&source.into()).unwrap();
        bound_history_row_for_display_in(&mut row, dir.path());
        let content = row["content"].as_array().unwrap();

        assert_eq!(content[0]["input"]["query"].as_string().unwrap(), "hello");

        assert_eq!(content[1]["input"]["_truncated"].as_bool(), Some(true));
        assert!(content[1]["input"]["_originalBytes"].as_f64().unwrap() > 300_000.0);
        let preview = content[1]["input"]["preview"]
            .as_string()
            .unwrap()
            .try_to_utf8()
            .unwrap();
        assert!(preview.len() <= MAX_DISPLAY_TOOL_INPUT_PREVIEW_BYTES);
        assert!(preview.starts_with("{\"payload\":\""));

        assert_eq!(
            content[2]["input"]["file_path"].as_string().unwrap(),
            "/tmp/app.ts"
        );
        assert!(content[2]["input"].get("_truncated").is_none());

        assert_eq!(content[3]["input"]["_truncated"].as_bool(), Some(true));
        assert_eq!(
            content[3]["input"]["file_path"].as_string().unwrap(),
            "/tmp/huge.ts"
        );
    }

    #[test]
    fn display_bounding_truncates_utf8_tool_error_text_preserving_head_and_tail() {
        let dir = tempfile::tempdir().unwrap();
        let head = "错误开头🚀".repeat(8_000);
        let tail = "结尾标记✅".repeat(8_000);
        let combined = format!("{head}{tail}");
        assert!(combined.len() > MAX_DISPLAY_TOOL_ERROR_BYTES);
        let source = serde_json::json!({
            "type": "tool_result",
            "uuid": "r-err",
            "toolUseId": "c1",
            "isError": true,
            "content": [{ "type": "text", "text": combined }]
        })
        .to_string();
        let mut row = runtime_json::parse(&source.into()).unwrap();
        bound_history_row_for_display_in(&mut row, dir.path());
        let text = row["content"][0]["text"]
            .as_string()
            .unwrap()
            .try_to_utf8()
            .unwrap();
        assert!(text.len() <= MAX_DISPLAY_TOOL_ERROR_BYTES);
        assert!(text.starts_with("错误开头🚀"));
        assert!(text.ends_with("结尾标记✅"));
        assert!(text.contains("[... truncated "));
    }

    #[test]
    fn display_bounding_pools_sourceless_and_tool_output_base64_images_with_dedup() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let mut raw_png = Vec::with_capacity(64 * 1024);
        raw_png.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
        raw_png.resize(64 * 1024, 0x42);
        let large_png = base64::engine::general_purpose::STANDARD.encode(&raw_png);
        assert!(large_png.len() > MIN_POOLED_INLINE_IMAGE_BASE64_BYTES);
        let data_url = format!("data:image/png;base64,{large_png}");

        // Tiny inline images stay inline without disk churn.
        let tiny_source = serde_json::json!({
            "type": "user",
            "uuid": "u-tiny",
            "content": [{ "type": "image", "mimeType": "image/png", "base64": "aGVsbG8=" }]
        })
        .to_string();
        let mut tiny_row = runtime_json::parse(&tiny_source.into()).unwrap();
        bound_history_row_for_display_in(&mut tiny_row, dir.path());
        assert_eq!(
            tiny_row["content"][0]["base64"].as_string().unwrap(),
            "aGVsbG8="
        );
        assert!(tiny_row["content"][0].get("path").is_none());

        let user_source = serde_json::json!({
            "type": "user",
            "uuid": "u-img",
            "content": [{ "type": "image", "mimeType": "image/png", "base64": large_png }]
        })
        .to_string();
        let mut user_row = runtime_json::parse(&user_source.into()).unwrap();
        bound_history_row_for_display_in(&mut user_row, dir.path());
        let user_path = user_row["content"][0]["path"]
            .as_string()
            .unwrap()
            .try_to_utf8()
            .unwrap();
        assert!(Path::new(&user_path).is_file());
        assert!(user_row["content"][0].get("base64").is_none());

        let result_source = serde_json::json!({
            "type": "tool_result",
            "uuid": "r-img",
            "toolUseId": "c2",
            "isError": false,
            "content": [{ "type": "image", "mimeType": "image/png", "base64": large_png }],
            "output": {
                "ok": true,
                "operation": "browser_screenshot",
                "contentItems": [{ "type": "input_image", "image_url": data_url }],
                "content": [{ "type": "image", "mimeType": "image/png", "data": large_png }],
                "response": { "value": { "dataUrl": data_url, "saved": false } }
            }
        })
        .to_string();
        let mut result_row = runtime_json::parse(&result_source.into()).unwrap();
        bound_history_row_for_display_in(&mut result_row, dir.path());

        assert_eq!(
            result_row["content"][0]["path"].as_string().unwrap(),
            user_path.as_str()
        );
        assert_eq!(
            result_row["output"]["contentItems"][0]["path"]
                .as_string()
                .unwrap(),
            user_path.as_str()
        );
        assert!(result_row["output"]["contentItems"][0]
            .get("image_url")
            .is_none());
        assert_eq!(
            result_row["output"]["content"][0]["path"]
                .as_string()
                .unwrap(),
            user_path.as_str()
        );
        assert!(result_row["output"]["content"][0].get("data").is_none());
        assert_eq!(
            result_row["output"]["response"]["value"]["pooledImagePath"]
                .as_string()
                .unwrap(),
            user_path.as_str()
        );
        assert!(result_row["output"]["response"]["value"]
            .get("dataUrl")
            .is_none());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn display_bounding_pools_large_documents_native_media_and_extra_user_blocks() {
        use base64::Engine as _;

        let dir = tempfile::tempdir().unwrap();
        let mut raw_mp4 = Vec::with_capacity(64 * 1024);
        raw_mp4.extend_from_slice(b"\x00\x00\x00\x18ftypmp42");
        raw_mp4.resize(64 * 1024, 0x33);
        let large_mp4 = base64::engine::general_purpose::STANDARD.encode(&raw_mp4);

        let mut raw_pdf = Vec::with_capacity(64 * 1024);
        raw_pdf.extend_from_slice(b"%PDF-1.7\n");
        raw_pdf.resize(64 * 1024, 0x25);
        let large_pdf = base64::engine::general_purpose::STANDARD.encode(&raw_pdf);

        let user_source = serde_json::json!({
            "type": "user",
            "uuid": "u-media",
            "content": [
                { "type": "text", "text": "Review clip" },
                { "type": "media", "mimeType": "video/mp4", "filename": "clip.mp4", "base64": large_mp4 },
                { "type": "document", "mimeType": "application/pdf", "filename": "spec.pdf", "base64": large_pdf }
            ]
        })
        .to_string();
        let mut user_row = runtime_json::parse(&user_source.into()).unwrap();
        bound_history_row_for_display_in(&mut user_row, dir.path());

        let media_block = &user_row["content"][1];
        let media_path = media_block["path"]
            .as_string()
            .unwrap()
            .try_to_utf8()
            .unwrap();
        assert!(media_path.ends_with(".mp4"));
        assert!(Path::new(&media_path).is_file());
        assert_eq!(media_block["mimeType"].as_string().unwrap(), "video/mp4");
        assert_eq!(media_block["filename"].as_string().unwrap(), "clip.mp4");
        assert!(media_block.get("base64").is_none());

        let doc_block = &user_row["content"][2];
        let doc_path = doc_block["path"]
            .as_string()
            .unwrap()
            .try_to_utf8()
            .unwrap();
        assert!(doc_path.ends_with(".pdf"));
        assert!(Path::new(&doc_path).is_file());
        assert_eq!(
            doc_block["mimeType"].as_string().unwrap(),
            "application/pdf"
        );
        assert_eq!(doc_block["filename"].as_string().unwrap(), "spec.pdf");
        assert!(doc_block.get("base64").is_none());

        let tool_pdf_source = serde_json::json!({
            "type": "tool_result",
            "uuid": "r-pdf",
            "toolUseId": "c-read",
            "isError": false,
            "content": [{ "type": "text", "text": "Read PDF" }],
            "extraUserBlocks": [
                { "type": "document", "mimeType": "application/pdf", "filename": "spec.pdf", "base64": large_pdf }
            ]
        })
        .to_string();
        let mut tool_pdf_row = runtime_json::parse(&tool_pdf_source.into()).unwrap();
        bound_history_row_for_display_in(&mut tool_pdf_row, dir.path());
        assert_eq!(
            tool_pdf_row["extraUserBlocks"][0]["path"]
                .as_string()
                .unwrap(),
            doc_path.as_str()
        );
        assert_eq!(
            tool_pdf_row["extraUserBlocks"][0]["filename"]
                .as_string()
                .unwrap(),
            "spec.pdf"
        );
        assert!(tool_pdf_row["extraUserBlocks"][0].get("base64").is_none());
    }
}
