// Copyright 2025 OpenAI. Licensed under the Apache License, Version 2.0.
// SPDX-License-Identifier: Apache-2.0
// Modified: integrated host-owned evidence and model adapters for this runtime.

//! Bounded, chronological review evidence independent of the parent's compaction.
//!
//! User messages and other entries have separate limits and keep their original order.
//! Hosts append original envelopes, restore bounded checkpoints, and trim rolled-back turns.
//! Compaction output is excluded, and acceptance order survives parent compaction and resume.
//! Clones share immutable payloads; eviction changes the generation so readers cannot
//! reuse an offset into a different retained prefix. Prompt selection remains caller-owned.
//! Non-user overflow drops the oldest half, leaving room for appends without more evictions.
//! User messages retain as much history as their separate limits allow.

use std::collections::VecDeque;
use std::io;
use std::io::Write;
use std::sync::Arc;

use crate::engine::approval_context::model::ContentItem;
use crate::engine::approval_context::model::FunctionCallOutputContentItem;
use crate::engine::approval_context::model::ImageReference;
use crate::engine::approval_context::model::ResponseItem;
use crate::engine::approval_context::model::ToolOutputBody;

use crate::engine::approval_context::history_types::ResponseItemEnvelope;
use crate::engine::approval_context::history_types::RetainedInputSource;
use crate::engine::approval_context::history_types::ReviewHistoryCheckpoint;
use crate::engine::approval_context::SectionHistory;

const MAX_ITEMS_PER_KIND: usize = 128;
// Encoded payloads (including omitted reasoning) plus the fixed ResponseItem size.
// Each kind gets half the storage budget; tool traffic cannot evict user messages.
const MAX_BYTES_PER_KIND: usize = 4 * 1024 * 1024;
// Never store large inline base64 data URLs inside review history checkpoints.
const MAX_INLINE_IMAGE_URL_BYTES: usize =
    crate::store::thread_history::MIN_POOLED_INLINE_IMAGE_BASE64_BYTES;

fn compact_inline_image(image: &mut ImageReference) {
    if let ImageReference::Inline { image_url } = image {
        if image_url.len() > MAX_INLINE_IMAGE_URL_BYTES {
            let len = image_url.len();
            *image = ImageReference::File {
                file_id: format!("image:omitted-{len}b"),
            };
        }
    }
}

fn has_oversized_inline_image_in_body(body: &ToolOutputBody) -> bool {
    match body {
        ToolOutputBody::Text(_) => false,
        ToolOutputBody::Content(items) => items.iter().any(|item| {
            matches!(
                item,
                FunctionCallOutputContentItem::InputImage {
                    image: ImageReference::Inline { image_url },
                    ..
                } if image_url.len() > MAX_INLINE_IMAGE_URL_BYTES
            )
        }),
        ToolOutputBody::Native { body, .. } => has_oversized_inline_image_in_body(body),
    }
}

fn compact_oversized_inline_images_in_body(body: &mut ToolOutputBody) {
    match body {
        ToolOutputBody::Text(_) => {}
        ToolOutputBody::Content(items) => {
            for item in items {
                if let FunctionCallOutputContentItem::InputImage { image, .. } = item {
                    compact_inline_image(image);
                }
            }
        }
        ToolOutputBody::Native { body, .. } => compact_oversized_inline_images_in_body(body),
    }
}

fn compact_oversized_inline_images(
    envelope: &ResponseItemEnvelope,
) -> Option<ResponseItemEnvelope> {
    let needs_compaction = match &envelope.item {
        ResponseItem::Message { content, .. } => content.iter().any(|item| {
            matches!(
                item,
                ContentItem::InputImage {
                    image: ImageReference::Inline { image_url },
                    ..
                } if image_url.len() > MAX_INLINE_IMAGE_URL_BYTES
            )
        }),
        ResponseItem::FunctionCallOutput { output, .. }
        | ResponseItem::CustomToolCallOutput { output, .. } => {
            has_oversized_inline_image_in_body(&output.body)
        }
        _ => false,
    };
    if !needs_compaction {
        return None;
    }
    let mut compacted = envelope.clone();
    match &mut compacted.item {
        ResponseItem::Message { content, .. } => {
            for item in content {
                if let ContentItem::InputImage { image, .. } = item {
                    compact_inline_image(image);
                }
            }
        }
        ResponseItem::FunctionCallOutput { output, .. }
        | ResponseItem::CustomToolCallOutput { output, .. } => {
            compact_oversized_inline_images_in_body(&mut output.body);
        }
        _ => {}
    }
    Some(compacted)
}

/// Thread-owned review history with shared payloads and bounded storage.
#[derive(Clone, Default)]
pub struct TranscriptHistory {
    items: VecDeque<(Arc<ResponseItemEnvelope>, usize)>,
    generation: u64,
}

impl std::fmt::Debug for TranscriptHistory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TranscriptHistory")
            .field("items", &self.items.len())
            .field("generation", &self.generation)
            .finish()
    }
}

impl TranscriptHistory {
    /// Starts retention in a generation newer than the host's previous review snapshot.
    pub fn new(generation: u64) -> Self {
        Self {
            generation,
            ..Self::default()
        }
    }

    /// Appends one original item, evicting only older entries of the same kind.
    /// Non-user overflow removes at least half the existing entries; byte limits may need more.
    /// Oversized user images fall back to bounded text; other oversized items are skipped.
    pub fn record(&mut self, envelope: &ResponseItemEnvelope) {
        let compacted = compact_oversized_inline_images(envelope);
        let envelope = compacted.as_ref().unwrap_or(envelope);
        let item = &envelope.item;
        if envelope
            .metadata
            .as_ref()
            .is_some_and(|metadata| metadata.compaction_output)
            || matches!(
                item,
                ResponseItem::Compaction { .. }
                    | ResponseItem::ContextCompaction { .. }
                    | ResponseItem::CompactionTrigger { .. }
            )
            || matches!(item, ResponseItem::Message { internal_chat_message_metadata_passthrough: Some(metadata), .. }
                if metadata.content_item_kinds.as_ref().is_some_and(|kinds|
                    kinds.iter().any(|kind| kind.0 == "compaction.summary")))
        {
            return;
        }
        let mut size = BoundedSize {
            bytes: std::mem::size_of::<ResponseItemEnvelope>(),
            max_bytes: MAX_BYTES_PER_KIND,
        };
        let measured = serde_json::to_writer(&mut size, item).and_then(|()| {
            serde_json::to_writer(&mut size, &envelope.metadata)?;
            // ResponseItem serialization can omit reasoning content that cloning retains.
            // Charge it separately, conservatively counting serialized reasoning twice.
            if let ResponseItem::Reasoning { content, .. } = item {
                serde_json::to_writer(&mut size, content)?;
            }
            Ok(())
        });
        if measured.is_err() {
            if let ResponseItem::Message {
                id,
                role,
                content,
                phase,
                internal_chat_message_metadata_passthrough,
                ..
            } = item
            {
                if role == "user"
                    && content
                        .iter()
                        .any(|item| matches!(item, ContentItem::InputImage { .. }))
                {
                    // Measure text and metadata before cloning, without copying image data.
                    size.bytes = std::mem::size_of::<ResponseItemEnvelope>();
                    if serde_json::to_writer(
                        &mut size,
                        &(id, role, phase, internal_chat_message_metadata_passthrough),
                    )
                    .is_err()
                    {
                        return;
                    }
                    let mut text = Vec::new();
                    for item in content.iter().filter(|item| {
                        matches!(
                            item,
                            ContentItem::InputText { .. } | ContentItem::OutputText { .. }
                        )
                    }) {
                        if serde_json::to_writer(&mut size, item).is_err() {
                            return;
                        }
                        text.push(item.clone());
                    }
                    if !text.is_empty() {
                        self.record(&ResponseItemEnvelope {
                            item: ResponseItem::Message {
                                status: None,
                                encrypted_content: None,
                                id: id.clone(),
                                role: role.clone(),
                                content: text,
                                phase: *phase,
                                internal_chat_message_metadata_passthrough:
                                    internal_chat_message_metadata_passthrough.clone(),
                            },
                            metadata: envelope.metadata.clone(),
                        });
                    }
                }
            }
            return;
        }
        let is_user = item.is_user_message();
        let (mut count, mut bytes) = self
            .items
            .iter()
            .filter(|(item, _)| item.is_user_message() == is_user)
            .fold((0, size.bytes), |(count, bytes), (_, size)| {
                (count + 1, bytes + size)
            });
        if count >= MAX_ITEMS_PER_KIND || bytes > MAX_BYTES_PER_KIND {
            let retained_count = if is_user {
                MAX_ITEMS_PER_KIND - 1
            } else {
                count / 2
            };
            self.items.retain(|(item, size)| {
                if item.is_user_message() == is_user
                    && (count > retained_count || bytes > MAX_BYTES_PER_KIND)
                {
                    count -= 1;
                    bytes -= size;
                    false
                } else {
                    true
                }
            });
            self.generation = self.generation.saturating_add(1);
        }
        self.items
            .push_back((Arc::new(envelope.clone()), size.bytes));
    }

    /// Replaces evidence after a host history reset; compaction must not call this.
    pub fn reset<'a>(&mut self, items: impl IntoIterator<Item = &'a ResponseItemEnvelope>) {
        self.items.clear();
        self.generation = self.generation.saturating_add(1);
        for item in items {
            self.record(item);
        }
    }

    /// Removes a rolled-back boundary and everything after it. If retention already
    /// evicted the boundary, discard the remaining evidence rather than keep later grants.
    pub fn truncate_before(&mut self, boundary: &ResponseItemEnvelope) {
        let index = self.items.iter().position(|(item, _)| {
            item.id()
                .zip(boundary.id())
                .is_some_and(|(item_id, boundary_id)| item_id == boundary_id)
                || item.item == boundary.item
        });
        self.items.truncate(index.unwrap_or(0));
        if let Some(boundary_order) =
            RetainedInputSource::from(boundary.metadata.as_ref()).acceptance_order()
        {
            self.items.retain(|(entry, _)| {
                match RetainedInputSource::from(entry.metadata.as_ref()) {
                    RetainedInputSource::Local(Some(order)) => order < boundary_order,
                    // Old backups may lack delivery ordering. Do not keep ambiguous assistant
                    // sources ahead of a queued input; retained facts preserve earlier evidence.
                    RetainedInputSource::Local(None) => {
                        !matches!(&entry.item, ResponseItem::Message { role, .. } if role == "assistant")
                            && !matches!(&entry.item, ResponseItem::FunctionCall { .. })
                    }
                    RetainedInputSource::Inherited => true,
                }
            });
        }
        self.generation = self.generation.saturating_add(1);
    }

    /// Saves the same bounded items and provenance used by live rollback.
    pub fn checkpoint(&self) -> ReviewHistoryCheckpoint {
        ReviewHistoryCheckpoint(
            self.items
                .iter()
                .map(|(item, _)| item.as_ref().clone())
                .collect(),
        )
    }

    /// Generation of the retained prefix, independent of parent compaction.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Borrows original bounded envelopes, including host-only provenance and inherited entries.
    pub fn envelopes(&self) -> impl DoubleEndedIterator<Item = &ResponseItemEnvelope> {
        self.items.iter().map(|(item, _)| item.as_ref())
    }
}

impl SectionHistory for TranscriptHistory {
    fn items(&self) -> Box<dyn Iterator<Item = &ResponseItem> + Send + '_> {
        Box::new(
            self.items
                .iter()
                .filter(|(item, _)| {
                    !crate::engine::approval_context::is_inherited_manual_approval(item)
                })
                .map(|(item, _)| &item.item),
        )
    }
}

// Count without allocating a serialized copy, and stop before cloning an oversized item.
struct BoundedSize {
    bytes: usize,
    max_bytes: usize,
}

impl Write for BoundedSize {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.max_bytes.saturating_sub(self.bytes) {
            return Err(io::Error::other(
                "review history item exceeds storage budget",
            ));
        }
        self.bytes += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
