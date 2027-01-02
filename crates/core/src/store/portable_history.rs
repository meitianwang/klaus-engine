//! Recover portable context from the source of surviving native checkpoints.

use std::collections::{HashMap, HashSet};

use crate::runtime_values::RuntimeString;
use crate::schemas::content::{ContentBlock, OutputBlock, TextBlock};
use crate::schemas::message::{CompactBoundaryMessage, Message};
use crate::schemas::rollout::RolloutItem;
use crate::store::projection::project_for_prompt;

const MAX_NATIVE_DEPTH: usize = 128;

/// Expand only native boundaries in the effective history supplied by the caller.
/// Snapshots contain complete raw rollouts, current first and then bounded ancestors.
/// Ancestors resolve referenced checkpoints; their latest suffix is never appended.
/// Ordinary text summaries remain summaries, and the caller's effective projection
/// remains authoritative for rollback and messages admitted after compaction.
///
/// A native display summary is not its source. Missing or cyclic source evidence
/// fails explicitly instead of silently passing an incomplete transcript onward.
/// Tool pairing is deliberately left to the ordinary request normalization path.
pub fn recover_portable_history(
    messages: &[Message],
    snapshots: &[Vec<RolloutItem>],
) -> Result<Vec<Message>, RuntimeString> {
    let mut recovery = Recovery {
        snapshots,
        visiting: HashSet::new(),
        recovered: HashMap::new(),
    };
    let expanded = recovery.expand(messages)?;
    let mut portable = Vec::with_capacity(expanded.len());
    for mut message in expanded {
        crate::store::media_pool::hydrate_message_media(&mut message);
        verify_no_broken_media_refs(&message)?;
        if sanitize_message(&mut message) {
            portable.push(message);
        }
    }
    if !messages.is_empty() && portable.is_empty() {
        return Err("The stored context contains only opaque provider state; portable source messages are unavailable.".into());
    }
    Ok(portable)
}

fn verify_no_broken_media_refs(message: &Message) -> Result<(), RuntimeString> {
    let check_blocks = |blocks: &[ContentBlock]| -> Result<(), RuntimeString> {
        for block in blocks {
            match block {
                ContentBlock::Image(img) if img.base64.is_empty() && img.source_path.is_some() => {
                    return Err(
                        "Portable history references a missing externalized image asset.".into(),
                    );
                }
                ContentBlock::Document(doc)
                    if doc.base64.is_empty() && doc.source_path.is_some() =>
                {
                    return Err(
                        "Portable history references a missing externalized document asset.".into(),
                    );
                }
                ContentBlock::Media(media)
                    if media.base64.is_empty() && media.source_path.is_some() =>
                {
                    return Err(
                        "Portable history references a missing externalized media asset.".into(),
                    );
                }
                ContentBlock::ToolResult(tr) => {
                    for out in &tr.content {
                        if let OutputBlock::Image(img) = out {
                            if img.base64.is_empty() && img.source_path.is_some() {
                                return Err(
                                    "Portable history references a missing externalized tool image asset."
                                        .into(),
                                );
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    };
    match message {
        Message::User(u) => check_blocks(&u.content),
        Message::Assistant(a) => check_blocks(&a.content),
        Message::ToolResult(tr) => {
            for out in &tr.content {
                if let OutputBlock::Image(img) = out {
                    if img.base64.is_empty() && img.source_path.is_some() {
                        return Err(
                            "Portable history references a missing externalized tool result image."
                                .into(),
                        );
                    }
                }
            }
            if let Some(extra) = &tr.extra_user_blocks {
                check_blocks(extra)?;
            }
            Ok(())
        }
        Message::System(_) | Message::CompactBoundary(_) => Ok(()),
    }
}

struct Recovery<'a> {
    snapshots: &'a [Vec<RolloutItem>],
    visiting: HashSet<RuntimeString>,
    recovered: HashMap<RuntimeString, Vec<Message>>,
}

impl Recovery<'_> {
    fn expand(&mut self, messages: &[Message]) -> Result<Vec<Message>, RuntimeString> {
        let mut replacements = HashMap::new();
        let mut restored = HashSet::new();
        for (index, message) in messages.iter().enumerate() {
            let Message::CompactBoundary(boundary) = message else {
                continue;
            };
            if boundary.native_compaction.is_none() {
                continue;
            }
            let source = self.boundary_source(boundary)?;
            for original in &source {
                restored.insert(identity(original));
            }
            replacements.insert(index, source);
        }

        let mut result = Vec::new();
        let mut emitted = HashSet::new();
        for (index, message) in messages.iter().enumerate() {
            if let Some(source) = replacements.remove(&index) {
                for original in source {
                    if emitted.insert(identity(&original)) {
                        result.push(original);
                    }
                }
            } else if !restored.contains(&identity(message)) {
                // Retained user copies can precede the boundary and can contain
                // truncated text. Restore the originals at the boundary, in source
                // order, rather than keeping the first copy encountered here.
                result.push(message.clone());
            }
        }
        Ok(result)
    }

    fn boundary_source(
        &mut self,
        boundary: &CompactBoundaryMessage,
    ) -> Result<Vec<Message>, RuntimeString> {
        if self.visiting.contains(&boundary.uuid) {
            return Err(
                "Native checkpoint recovery found a cycle in the stored source history.".into(),
            );
        }
        if let Some(messages) = self.recovered.get(&boundary.uuid) {
            return Ok(messages.clone());
        }
        if self.visiting.len() >= MAX_NATIVE_DEPTH {
            return Err(
                "Native checkpoint source history exceeds the portable recovery depth limit."
                    .into(),
            );
        }
        self.visiting.insert(boundary.uuid.clone());
        let result = self
            .source_before_record(boundary)
            .and_then(|source| self.expand(&source));
        self.visiting.remove(&boundary.uuid);
        if let Ok(messages) = &result {
            self.recovered
                .insert(boundary.uuid.clone(), messages.clone());
        }
        result
    }

    fn source_before_record(
        &self,
        boundary: &CompactBoundaryMessage,
    ) -> Result<Vec<Message>, RuntimeString> {
        let mut best_legacy_fallback: Option<(usize, Vec<Message>)> = None;
        for snapshot in self.snapshots {
            for (index, item) in snapshot.iter().enumerate() {
                let RolloutItem::Compacted(compacted) = item else {
                    continue;
                };
                let Some(replacement) = &compacted.replacement_history else {
                    continue;
                };
                if !replacement.iter().any(|message| {
                    matches!(message, Message::CompactBoundary(candidate) if candidate == boundary)
                }) {
                    continue;
                }
                let Some(source_ids) = &compacted.source_message_ids else {
                    continue;
                };
                if source_ids.contains(&boundary.uuid) {
                    // Later repair snapshots may retain this same checkpoint.
                    // They are not the record which created its source boundary.
                    continue;
                }
                if source_ids.is_empty() {
                    continue;
                }
                let source: HashSet<_> = source_ids.iter().cloned().collect();
                let previous = project_for_prompt(&snapshot[..index]);
                let selected: Vec<_> = previous
                    .into_iter()
                    .filter(|message| source.contains(message_uuid(message)))
                    .collect();
                let found: HashSet<_> = selected.iter().map(message_uuid).cloned().collect();
                let missing_non_ephemeral: Vec<&RuntimeString> = source_ids
                    .iter()
                    .filter(|id| !found.contains(*id) && !is_known_ephemeral_source_id(id))
                    .collect();
                if missing_non_ephemeral.is_empty() && !selected.is_empty() {
                    return Ok(selected);
                }
                // Historical rollouts may contain a small number of unprefixed
                // ephemeral request-only messages (such as setup context,
                // ordinary-turn goal reminders, or wrap-up steering notices)
                // that were never written as rollout rows. Keep the best
                // structurally intact fallback in case no ancestor snapshot
                // supplies an exact match.
                if is_legacy_ephemeral_only_gap(
                    &snapshot[..index],
                    source_ids,
                    &selected,
                    &found,
                    &missing_non_ephemeral,
                ) {
                    let missing_count = missing_non_ephemeral.len();
                    let replace = match &best_legacy_fallback {
                        None => true,
                        Some((best_missing, best_selected)) => {
                            missing_count < *best_missing
                                || (missing_count == *best_missing
                                    && selected.len() > best_selected.len())
                        }
                    };
                    if replace {
                        best_legacy_fallback = Some((missing_count, selected));
                    }
                }
                // An inherited checkpoint may appear in a child's snapshot
                // without its original prefix. Only a complete originating
                // record in an ancestor can supply that missing evidence.
            }
        }
        if let Some((_, selected)) = best_legacy_fallback {
            return Ok(selected);
        }
        Err("The native checkpoint's complete source messages are unavailable in the stored rollout history; its display summary cannot be used as portable context.".into())
    }
}

const MAX_LEGACY_EPHEMERAL_MISSING: usize = 4;

/// Synthetic or request-only message IDs that are never written as standalone
/// `RolloutItem::Message` records and therefore must not fail portable
/// checkpoint recovery when absent from a rollout prefix.
pub(crate) fn is_known_ephemeral_source_id(id: &RuntimeString) -> bool {
    let Ok(text) = id.try_to_utf8() else {
        return false;
    };
    text.contains("::aborted-tool-result:")
        || text.contains("::missing-tool-receipt:")
        || text.starts_with("deferred-catalog-")
        || text.starts_with("planning-context-")
        || text.starts_with("request-workspace-instructions-")
}

/// Checks whether a small set of missing source IDs in a historical rollout
/// matches legacy unprefixed ephemeral request-only messages rather than a
/// damaged or truncated rollout prefix.
fn is_legacy_ephemeral_only_gap(
    prefix: &[RolloutItem],
    source_ids: &[RuntimeString],
    selected: &[Message],
    found: &HashSet<RuntimeString>,
    missing: &[&RuntimeString],
) -> bool {
    if selected.is_empty() || missing.is_empty() || missing.len() > MAX_LEGACY_EPHEMERAL_MISSING {
        return false;
    }
    if !missing.iter().all(|id| {
        id.try_to_utf8()
            .is_ok_and(|text| uuid::Uuid::parse_str(&text).is_ok())
    }) {
        return false;
    }
    let missing_set: HashSet<&RuntimeString> = missing.iter().copied().collect();
    // A rolled-back or overwritten persisted message appeared in the rollout
    // prefix; an ephemeral request-only message was never persisted.
    for item in prefix {
        match item {
            RolloutItem::Message { message } if missing_set.contains(message_uuid(message)) => {
                return false;
            }
            RolloutItem::Compacted(compacted) => {
                if let Some(history) = &compacted.replacement_history {
                    if history
                        .iter()
                        .any(|message| missing_set.contains(message_uuid(message)))
                    {
                        return false;
                    }
                }
            }
            _ => {}
        }
    }
    // If a missing ID immediately precedes a ToolResult whose tool_use_id is
    // absent from `selected`, that missing ID was a lost assistant tool-call
    // turn rather than an ephemeral user meta notice.
    let tool_use_ids: HashSet<&RuntimeString> = selected
        .iter()
        .filter_map(|message| match message {
            Message::Assistant(assistant) => Some(assistant.content.iter()),
            _ => None,
        })
        .flatten()
        .filter_map(|block| match block {
            ContentBlock::ToolUse(tool_use) => Some(&tool_use.id),
            _ => None,
        })
        .collect();
    let by_id: std::collections::HashMap<&RuntimeString, &Message> = selected
        .iter()
        .map(|message| (message_uuid(message), message))
        .collect();
    for (idx, id) in source_ids.iter().enumerate() {
        if !missing_set.contains(id) {
            continue;
        }
        if let Some(next_id) = source_ids[idx + 1..]
            .iter()
            .find(|candidate| found.contains(*candidate))
        {
            if let Some(Message::ToolResult(result)) = by_id.get(next_id) {
                if !tool_use_ids.contains(&result.tool_use_id) {
                    return false;
                }
            }
        }
    }
    true
}

fn message_uuid(message: &Message) -> &RuntimeString {
    match message {
        Message::User(message) => &message.uuid,
        Message::Assistant(message) => &message.uuid,
        Message::ToolResult(message) => &message.uuid,
        Message::System(message) => &message.uuid,
        Message::CompactBoundary(message) => &message.uuid,
    }
}

// User display records intentionally share a UUID with their user message.
fn identity(message: &Message) -> (u8, RuntimeString) {
    let kind = match message {
        Message::User(_) => 0,
        Message::Assistant(_) => 1,
        Message::ToolResult(_) => 2,
        Message::System(_) => 3,
        Message::CompactBoundary(_) => 4,
    };
    (kind, message_uuid(message).clone())
}

fn sanitize_message(message: &mut Message) -> bool {
    match message {
        Message::User(user) => {
            sanitize_blocks(&mut user.content);
            !user.content.is_empty() || user.question_answer.is_some()
        }
        Message::Assistant(assistant) => {
            sanitize_blocks(&mut assistant.content);
            !assistant.content.is_empty()
        }
        Message::ToolResult(result) => {
            sanitize_output(&mut result.content);
            result.native_tool_output = None;
            result.tool_kind = None;
            if let Some(blocks) = &mut result.extra_user_blocks {
                sanitize_blocks(blocks);
            }
            true
        }
        Message::System(_) | Message::CompactBoundary(_) => true,
    }
}

fn sanitize_blocks(blocks: &mut Vec<ContentBlock>) {
    blocks.retain_mut(|block| match block {
        ContentBlock::Text(text) => {
            sanitize_text(text);
            true
        }
        ContentBlock::Thinking(thinking) => {
            if thinking.text.is_empty() {
                return false;
            }
            *block = ContentBlock::Text(TextBlock {
                text: thinking.text.clone(),
                citations: None,
                harness_envelope: None,
                message_id: thinking.message_id.clone(),
                phase: None,
            });
            true
        }
        ContentBlock::RedactedThinking(_) => false,
        ContentBlock::ToolUse(call) => {
            call.thought_signature = None;
            call.tool_kind = None;
            true
        }
        ContentBlock::ToolResult(result) => {
            sanitize_output(&mut result.content);
            true
        }
        ContentBlock::WebSearchCall(search) => {
            let mut text = RuntimeString::from("Web search: ").concat(&search.query);
            for result in &search.results {
                text = text
                    .concat(&RuntimeString::from("\n"))
                    .concat(&result.title)
                    .concat(&RuntimeString::from(" — "))
                    .concat(&result.url);
            }
            if let Some(error) = &search.error {
                text = text.concat(&RuntimeString::from("\n")).concat(error);
            }
            *block = ContentBlock::Text(TextBlock {
                text,
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            });
            true
        }
        ContentBlock::Image(_) | ContentBlock::Document(_) | ContentBlock::Media(_) => true,
    });
}

fn sanitize_text(text: &mut TextBlock) {
    if let Some(citations) = &mut text.citations {
        for citation in citations {
            citation.encrypted_index = None;
        }
    }
}

fn sanitize_output(blocks: &mut [OutputBlock]) {
    for block in blocks {
        if let OutputBlock::Text(text) = block {
            sanitize_text(text);
        }
    }
}

/// Current self-contained portable session bundle format version.
pub const PORTABLE_BUNDLE_VERSION: u32 = 1;

/// Bundle manifest file written at `<bundle_dir>/bundle-manifest.json`.
pub const PORTABLE_BUNDLE_MANIFEST_FILE: &str = "bundle-manifest.json";

/// One externalized media or CAS file packaged under `<bundle_dir>/assets/`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PortableBundleAssetEntry {
    pub relative_path: String,
    pub byte_len: u64,
    pub sha256: String,
}

/// Authoritative manifest for a self-contained portable session bundle
/// encompassing the hot rollout, archived `.segments/<threadId>/` files, and
/// every referenced media pool / CAS object.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PortableBundleManifest {
    pub version: u32,
    pub thread_id: String,
    pub rollout_file_name: String,
    pub rollout_byte_len: u64,
    pub rollout_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segments_manifest_sha256: Option<String>,
    pub segment_count: u32,
    pub assets: Vec<PortableBundleAssetEntry>,
}

fn validate_bundle_asset_rel_path(rel: &str) -> std::io::Result<()> {
    let valid_prefix = rel.starts_with("media/") && !rel.contains("..") && !rel.contains('\\');
    if !valid_prefix {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unsafe portable bundle asset path: {rel}"),
        ));
    }
    let components: Vec<_> = std::path::Path::new(rel).components().collect();
    if components.len() != 2 && components.len() != 3 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unexpected portable bundle asset depth: {rel}"),
        ));
    }
    if components.len() == 3 && !rel.starts_with("media/cas/") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unexpected nested asset directory in bundle: {rel}"),
        ));
    }
    Ok(())
}

fn rewrite_cold_anchor_manifest_sha(
    hot_bytes: &[u8],
    new_manifest_sha: &str,
) -> std::io::Result<Vec<u8>> {
    use std::io::BufRead;
    let mut reader = std::io::Cursor::new(hot_bytes);
    let mut out = Vec::with_capacity(hot_bytes.len() + 64);
    let mut line = Vec::new();
    let mut line_idx = 0usize;
    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        if line_idx == 1 {
            let trimmed = line.trim_ascii_end();
            if let Ok(mut val) = serde_json::from_slice::<serde_json::Value>(trimmed) {
                if val.get("kind").and_then(serde_json::Value::as_str) == Some("event")
                    && val.get("event").and_then(serde_json::Value::as_str)
                        == Some(crate::store::rollout_segments::COLD_ANCHOR_EVENT)
                {
                    if let Some(payload) = val
                        .get_mut("payload")
                        .and_then(serde_json::Value::as_object_mut)
                    {
                        payload.insert(
                            "manifestSha256".to_string(),
                            serde_json::Value::String(new_manifest_sha.to_string()),
                        );
                        let encoded = serde_json::to_vec(&val).map_err(|err| {
                            std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string())
                        })?;
                        out.extend_from_slice(&encoded);
                        out.push(b'\n');
                        line_idx += 1;
                        continue;
                    }
                }
            }
        }
        out.extend_from_slice(&line);
        line_idx += 1;
    }
    Ok(out)
}

fn rewrite_and_repack_segments(
    source_segments_dir: &std::path::Path,
    source_manifest: &crate::store::rollout_segments::ColdSegmentsManifest,
    source_config_root: &std::path::Path,
    target_config_root: &std::path::Path,
    dest_segments_dir: &std::path::Path,
    collected_refs: &mut std::collections::BTreeSet<String>,
) -> std::io::Result<(crate::store::rollout_segments::ColdSegmentsManifest, String)> {
    use crate::store::cas_pool::{
        collect_line_asset_refs, rewrite_line_asset_paths_to_root, sha256_hex,
    };
    use crate::store::rollout_segments::{
        stream_verified_segment, verify_manifest_segments, ColdSegmentEntry, ColdSegmentsManifest,
        COLD_MANIFEST_FILE, COLD_MANIFEST_VERSION,
    };
    use sha2::{Digest, Sha256};
    use std::io::{BufRead, Write};
    use std::sync::atomic::AtomicBool;

    let never_cancel = AtomicBool::new(false);
    verify_manifest_segments(source_segments_dir, source_manifest, &never_cancel)?;
    crate::fs::private_permissions::create_private_dir_all(dest_segments_dir)?;

    let mut read_prefix_hasher = Sha256::new();
    let mut write_prefix_hasher = Sha256::new();
    let mut new_entries = Vec::with_capacity(source_manifest.segments.len());
    let mut logical_offset = 0_u64;
    let mut total_lines = 0_u64;
    let mut total_stored_bytes = 0_u64;

    for entry in &source_manifest.segments {
        let mut raw_decompressed = Vec::with_capacity(entry.logical_byte_len as usize);
        stream_verified_segment(
            source_segments_dir,
            entry,
            &mut read_prefix_hasher,
            &mut raw_decompressed,
            &never_cancel,
        )?;

        let mut rewritten_plain = Vec::with_capacity(raw_decompressed.len());
        let mut seg_refs = std::collections::BTreeSet::new();
        let mut line_count = 0_u64;
        let mut cursor = std::io::Cursor::new(&raw_decompressed);
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = cursor.read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if line.trim_ascii().is_empty() {
                continue;
            }
            for r in collect_line_asset_refs(&line, source_config_root)? {
                seg_refs.insert(r.clone());
                collected_refs.insert(r);
            }
            let rewritten_line = rewrite_line_asset_paths_to_root(&line, target_config_root)?;
            rewritten_plain.extend_from_slice(&rewritten_line);
            line_count += 1;
        }

        let content_sha256 = sha256_hex(&rewritten_plain);
        write_prefix_hasher.update(&rewritten_plain);
        let prefix_sha256: String = write_prefix_hasher
            .clone()
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let file_name = format!("seg-{:06}-{}.jsonl.zst", entry.seq, &content_sha256[..16]);
        let seg_dest = dest_segments_dir.join(&file_name);
        {
            let file = crate::fs::private_permissions::private_std_open_options()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&seg_dest)?;
            let mut encoder = zstd::stream::write::Encoder::new(file, 3)?;
            encoder.write_all(&rewritten_plain)?;
            let finished = encoder.finish()?;
            finished.sync_all()?;
        }
        let stored_bytes = std::fs::metadata(&seg_dest)?.len();
        let logical_byte_len = rewritten_plain.len() as u64;

        new_entries.push(ColdSegmentEntry {
            seq: entry.seq,
            file_name,
            codec: "zstd".to_string(),
            first_ordinal: entry.first_ordinal,
            line_count,
            logical_byte_offset: logical_offset,
            logical_byte_len,
            prefix_sha256,
            content_sha256,
            stored_bytes,
            cas_refs: seg_refs.into_iter().collect(),
        });
        logical_offset += logical_byte_len;
        total_lines += line_count;
        total_stored_bytes += stored_bytes;
    }

    let cumulative_sha256: String = write_prefix_hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    let new_manifest = ColdSegmentsManifest {
        version: COLD_MANIFEST_VERSION,
        thread_id: source_manifest.thread_id.clone(),
        cursor_epoch: cumulative_sha256[..16].to_string(),
        total_lines,
        total_logical_bytes: logical_offset,
        total_stored_bytes,
        cumulative_sha256,
        segments: new_entries,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&new_manifest)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
    let manifest_sha = sha256_hex(&manifest_bytes);
    let manifest_dest = dest_segments_dir.join(COLD_MANIFEST_FILE);
    {
        let mut f = crate::fs::private_permissions::private_std_open_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&manifest_dest)?;
        f.write_all(&manifest_bytes)?;
        f.sync_all()?;
    }
    verify_manifest_segments(dest_segments_dir, &new_manifest, &never_cancel)?;
    Ok((new_manifest, manifest_sha))
}

/// Export a rollout (including any `sessions/.segments/<threadId>/` cold segments
/// and all referenced `<config_root>/media/` and `<config_root>/media/cas/`
/// assets) into a self-contained, SHA-256-verified directory bundle.
///
/// Fails with `NotFound` or `InvalidData` if any referenced cold segment, pooled
/// media file, or CAS object (including transitive `.blob.zst` blobs) is missing
/// or corrupted so broken links can never be exported silently.
pub fn export_portable_session_bundle(
    rollout_path: &std::path::Path,
    bundle_dir: &std::path::Path,
) -> std::io::Result<PortableBundleManifest> {
    use crate::store::cas_pool::{
        collect_line_asset_refs, config_root_for_rollout, rewrite_line_asset_paths_to_root,
        sha256_hex,
    };
    use crate::store::compression;
    use crate::store::rollout_segments::{read_manifest_for_rollout, thread_id_from_rollout_path};
    use std::io::{BufRead, Write};

    let resolved = compression::resolve(rollout_path)?;
    let plain_path = compression::plain_path(&resolved);
    let rollout_file_name = plain_path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid rollout filename")
        })?
        .to_string();
    let thread_id = thread_id_from_rollout_path(&plain_path).ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("cannot resolve thread id for {}", plain_path.display()),
        )
    })?;
    let source_config_root = config_root_for_rollout(&plain_path);

    if bundle_dir.exists() {
        std::fs::remove_dir_all(bundle_dir)?;
    }
    let assets_root = bundle_dir.join("assets");
    crate::fs::private_permissions::create_private_dir_all(&assets_root)?;

    let mut asset_refs = std::collections::BTreeSet::new();
    let hot_raw = {
        let never_cancel = std::sync::atomic::AtomicBool::new(false);
        let mut f = compression::open_seekable_cancelled(&resolved, &never_cancel)?;
        let mut buf = Vec::new();
        std::io::Read::read_to_end(&mut f, &mut buf)?;
        buf
    };
    let mut rewritten_hot = Vec::with_capacity(hot_raw.len());
    {
        let mut cursor = std::io::Cursor::new(&hot_raw);
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = cursor.read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if line.trim_ascii().is_empty() {
                continue;
            }
            for r in collect_line_asset_refs(&line, &source_config_root)? {
                asset_refs.insert(r);
            }
            let rewritten = rewrite_line_asset_paths_to_root(&line, &assets_root)?;
            rewritten_hot.extend_from_slice(&rewritten);
        }
    }

    let (segments_manifest_sha256, segment_count) =
        if let Some((src_seg_dir, src_manifest, _)) = read_manifest_for_rollout(&plain_path)? {
            let bundle_seg_dir = bundle_dir.join("segments");
            let (new_manifest, manifest_sha) = rewrite_and_repack_segments(
                &src_seg_dir,
                &src_manifest,
                &source_config_root,
                &assets_root,
                &bundle_seg_dir,
                &mut asset_refs,
            )?;
            rewritten_hot = rewrite_cold_anchor_manifest_sha(&rewritten_hot, &manifest_sha)?;
            (Some(manifest_sha), new_manifest.segments.len() as u32)
        } else {
            (None, 0)
        };

    let mut packaged_assets = Vec::with_capacity(asset_refs.len());
    for rel in &asset_refs {
        validate_bundle_asset_rel_path(rel)?;
        let src_asset = source_config_root.join(rel);
        let bytes = std::fs::read(&src_asset).map_err(|err| {
            std::io::Error::new(
                err.kind(),
                format!(
                    "missing externalized asset {} required by portable bundle: {err}",
                    src_asset.display()
                ),
            )
        })?;
        let sha256 = sha256_hex(&bytes);
        let dst_asset = assets_root.join(rel);
        if let Some(parent) = dst_asset.parent() {
            crate::fs::private_permissions::create_private_dir_all(parent)?;
        }
        let mut f = crate::fs::private_permissions::private_std_open_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&dst_asset)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        packaged_assets.push(PortableBundleAssetEntry {
            relative_path: rel.clone(),
            byte_len: bytes.len() as u64,
            sha256,
        });
    }

    let rollout_dest = bundle_dir.join("rollout.jsonl");
    {
        let mut f = crate::fs::private_permissions::private_std_open_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&rollout_dest)?;
        f.write_all(&rewritten_hot)?;
        f.sync_all()?;
    }
    let rollout_sha256 = sha256_hex(&rewritten_hot);
    let bundle_manifest = PortableBundleManifest {
        version: PORTABLE_BUNDLE_VERSION,
        thread_id,
        rollout_file_name,
        rollout_byte_len: rewritten_hot.len() as u64,
        rollout_sha256,
        segments_manifest_sha256,
        segment_count,
        assets: packaged_assets,
    };
    let manifest_json = serde_json::to_vec_pretty(&bundle_manifest)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
    {
        let mut f = crate::fs::private_permissions::private_std_open_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(bundle_dir.join(PORTABLE_BUNDLE_MANIFEST_FILE))?;
        f.write_all(&manifest_json)?;
        f.sync_all()?;
    }

    verify_portable_session_bundle(bundle_dir)
}

/// Verify that a portable session bundle has intact SHA-256 checksums across
/// `rollout.jsonl`, `segments/`, and `assets/`, and zero broken externalized
/// media or CAS links.
pub fn verify_portable_session_bundle(
    bundle_dir: &std::path::Path,
) -> std::io::Result<PortableBundleManifest> {
    use crate::store::cas_pool::{collect_line_asset_refs, sha256_hex};
    use crate::store::rollout_segments::{
        is_safe_segment_thread_id, read_manifest, stream_verified_segment,
        verify_manifest_segments, COLD_MANIFEST_FILE,
    };
    use sha2::{Digest, Sha256};
    use std::io::BufRead;
    use std::sync::atomic::AtomicBool;

    let raw_manifest = std::fs::read(bundle_dir.join(PORTABLE_BUNDLE_MANIFEST_FILE))?;
    let manifest: PortableBundleManifest =
        serde_json::from_slice(&raw_manifest).map_err(|err| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid portable bundle manifest: {err}"),
            )
        })?;
    if manifest.version != PORTABLE_BUNDLE_VERSION {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            format!("unsupported portable bundle version {}", manifest.version),
        ));
    }
    if !is_safe_segment_thread_id(&manifest.thread_id) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("unsafe threadId in portable bundle: {}", manifest.thread_id),
        ));
    }
    if std::path::Path::new(&manifest.rollout_file_name)
        .components()
        .count()
        != 1
        || !manifest.rollout_file_name.ends_with(".jsonl")
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "unsafe rolloutFileName in portable bundle: {}",
                manifest.rollout_file_name
            ),
        ));
    }

    let hot_bytes = std::fs::read(bundle_dir.join("rollout.jsonl"))?;
    if hot_bytes.len() as u64 != manifest.rollout_byte_len {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "portable bundle rollout.jsonl byte length mismatch",
        ));
    }
    if sha256_hex(&hot_bytes) != manifest.rollout_sha256 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "portable bundle rollout.jsonl sha256 mismatch",
        ));
    }

    let assets_root = bundle_dir.join("assets");
    let mut verified_asset_set = std::collections::BTreeSet::new();
    for entry in &manifest.assets {
        validate_bundle_asset_rel_path(&entry.relative_path)?;
        let bytes = std::fs::read(assets_root.join(&entry.relative_path)).map_err(|err| {
            std::io::Error::new(
                err.kind(),
                format!("missing bundled asset {}: {err}", entry.relative_path),
            )
        })?;
        if bytes.len() as u64 != entry.byte_len {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("bundled asset {} byte length mismatch", entry.relative_path),
            ));
        }
        if sha256_hex(&bytes) != entry.sha256 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("bundled asset {} sha256 mismatch", entry.relative_path),
            ));
        }
        verified_asset_set.insert(entry.relative_path.clone());
    }

    let mut referenced_assets = std::collections::BTreeSet::new();
    {
        let mut cursor = std::io::Cursor::new(&hot_bytes);
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = cursor.read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if line.trim_ascii().is_empty() {
                continue;
            }
            for r in collect_line_asset_refs(&line, &assets_root)? {
                referenced_assets.insert(r);
            }
        }
    }

    if let Some(expected_seg_sha) = &manifest.segments_manifest_sha256 {
        let seg_dir = bundle_dir.join("segments");
        let seg_manifest_bytes = std::fs::read(seg_dir.join(COLD_MANIFEST_FILE))?;
        if &sha256_hex(&seg_manifest_bytes) != expected_seg_sha {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "portable bundle segments/manifest.json sha256 mismatch",
            ));
        }
        let seg_manifest = read_manifest(&seg_dir)?.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "portable bundle missing segments/manifest.json",
            )
        })?;
        if seg_manifest.segments.len() as u32 != manifest.segment_count {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "portable bundle segment count mismatch",
            ));
        }
        let never_cancel = AtomicBool::new(false);
        verify_manifest_segments(&seg_dir, &seg_manifest, &never_cancel)?;
        let mut rolling = Sha256::new();
        for seg in &seg_manifest.segments {
            let mut plain = Vec::with_capacity(seg.logical_byte_len as usize);
            stream_verified_segment(&seg_dir, seg, &mut rolling, &mut plain, &never_cancel)?;
            let mut cursor = std::io::Cursor::new(&plain);
            let mut line = Vec::new();
            loop {
                line.clear();
                let n = cursor.read_until(b'\n', &mut line)?;
                if n == 0 {
                    break;
                }
                if line.trim_ascii().is_empty() {
                    continue;
                }
                for r in collect_line_asset_refs(&line, &assets_root)? {
                    referenced_assets.insert(r);
                }
            }
        }
    } else if manifest.segment_count != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "portable bundle reports non-zero segmentCount without segmentsManifestSha256",
        ));
    }

    for required in &referenced_assets {
        if !verified_asset_set.contains(required) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("portable bundle has dangling asset reference: {required}"),
            ));
        }
    }

    Ok(manifest)
}

/// Import a verified portable session bundle into `dest_config_root`,
/// atomically restoring all media pool & CAS objects under
/// `<dest_config_root>/media/`, rewriting all `sourcePath` and `casPath`
/// references in both cold segments and the hot rollout to `dest_config_root`,
/// and publishing `<dest_config_root>/sessions/.segments/<threadId>/` plus the
/// hot rollout file.
pub fn import_portable_session_bundle(
    bundle_dir: &std::path::Path,
    dest_config_root: &std::path::Path,
    archived: bool,
) -> std::io::Result<std::path::PathBuf> {
    use crate::store::cas_pool::{rewrite_line_asset_paths_to_root, sha256_hex};
    use crate::store::rollout_segments::{read_manifest, thread_segments_dir};
    use std::io::{BufRead, Write};

    let bundle_manifest = verify_portable_session_bundle(bundle_dir)?;
    let sessions_root = dest_config_root.join("sessions");
    let target_sessions_dir = if archived {
        sessions_root.join("archived")
    } else {
        sessions_root.clone()
    };
    crate::fs::private_permissions::create_private_dir_all(&target_sessions_dir)?;

    let dest_rollout = target_sessions_dir.join(&bundle_manifest.rollout_file_name);
    if dest_rollout.exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "destination rollout {} already exists",
                dest_rollout.display()
            ),
        ));
    }

    // 1. Copy and verify every content-addressed asset into `<dest_config_root>/media/...`.
    let bundle_assets_root = bundle_dir.join("assets");
    for asset in &bundle_manifest.assets {
        let src_bytes = std::fs::read(bundle_assets_root.join(&asset.relative_path))?;
        let dst_path = dest_config_root.join(&asset.relative_path);
        if dst_path.exists() {
            let existing = std::fs::read(&dst_path)?;
            if sha256_hex(&existing) == asset.sha256 {
                continue;
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "destination asset {} exists with conflicting sha256",
                    dst_path.display()
                ),
            ));
        }
        if let Some(parent) = dst_path.parent() {
            crate::fs::private_permissions::create_private_dir_all(parent)?;
        }
        let tmp_asset = dst_path.with_extension(format!("import-{}.tmp", std::process::id()));
        {
            let mut f = crate::fs::private_permissions::private_std_open_options()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_asset)?;
            f.write_all(&src_bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp_asset, &dst_path)?;
    }

    // 2. Rewrite hot rollout asset paths to `dest_config_root`.
    let hot_bundle_bytes = std::fs::read(bundle_dir.join("rollout.jsonl"))?;
    let mut rewritten_hot = Vec::with_capacity(hot_bundle_bytes.len());
    {
        let mut cursor = std::io::Cursor::new(&hot_bundle_bytes);
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = cursor.read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            if line.trim_ascii().is_empty() {
                continue;
            }
            let rewritten = rewrite_line_asset_paths_to_root(&line, dest_config_root)?;
            rewritten_hot.extend_from_slice(&rewritten);
        }
    }

    // 3. Rewrite and stage `.segments/<threadId>/` if present.
    let mut staged_segments: Option<(std::path::PathBuf, std::path::PathBuf)> = None;
    if bundle_manifest.segments_manifest_sha256.is_some() {
        let bundle_seg_dir = bundle_dir.join("segments");
        let src_seg_manifest = read_manifest(&bundle_seg_dir)?.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "bundle missing segments/manifest.json",
            )
        })?;
        let final_seg_dir = thread_segments_dir(&sessions_root, &bundle_manifest.thread_id)
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid threadId")
            })?;
        if final_seg_dir.exists() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!(
                    "destination cold segment directory {} already exists",
                    final_seg_dir.display()
                ),
            ));
        }
        let staging_seg_dir = sessions_root
            .join(crate::store::rollout_segments::COLD_SEGMENTS_DIR_NAME)
            .join(format!(
                ".import-{}-{}",
                bundle_manifest.thread_id,
                std::process::id()
            ));
        if staging_seg_dir.exists() {
            std::fs::remove_dir_all(&staging_seg_dir)?;
        }
        let mut unused_refs = std::collections::BTreeSet::new();
        let (_, new_manifest_sha) = rewrite_and_repack_segments(
            &bundle_seg_dir,
            &src_seg_manifest,
            &bundle_assets_root,
            dest_config_root,
            &staging_seg_dir,
            &mut unused_refs,
        )?;
        rewritten_hot = rewrite_cold_anchor_manifest_sha(&rewritten_hot, &new_manifest_sha)?;
        staged_segments = Some((staging_seg_dir, final_seg_dir));
    }

    // 4. Atomically publish cold segments (if any) and the hot rollout file.
    let tmp_rollout = dest_rollout.with_extension(format!("import-{}.tmp", std::process::id()));
    {
        let mut f = crate::fs::private_permissions::private_std_open_options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_rollout)?;
        f.write_all(&rewritten_hot)?;
        f.sync_all()?;
    }

    if let Some((staging_seg_dir, final_seg_dir)) = staged_segments {
        if let Err(err) = std::fs::rename(&staging_seg_dir, &final_seg_dir) {
            let _ = std::fs::remove_dir_all(&staging_seg_dir);
            let _ = std::fs::remove_file(&tmp_rollout);
            return Err(err);
        }
        if let Err(err) = std::fs::rename(&tmp_rollout, &dest_rollout) {
            let _ = std::fs::remove_file(&tmp_rollout);
            let _ = std::fs::remove_dir_all(&final_seg_dir);
            return Err(err);
        }
    } else if let Err(err) = std::fs::rename(&tmp_rollout, &dest_rollout) {
        let _ = std::fs::remove_file(&tmp_rollout);
        return Err(err);
    }

    Ok(dest_rollout)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::questions::QuestionAnswer;
    use crate::runtime_values::{RuntimeJson, RuntimeMap};
    use crate::schemas::content::{
        Citation, NativeSearchResult, RedactedThinkingBlock, ThinkingBlock, ToolResultBlock,
        ToolUseBlock, WebSearchCallBlock,
    };
    use crate::schemas::message::{
        AssistantMessage, NativeCompactionCheckpoint, SystemMessage, SystemSubtype,
        ToolResultMessage, UserMessage,
    };
    use crate::schemas::rollout::{CompactedItem, RollbackItem};

    fn text(value: &str) -> TextBlock {
        TextBlock {
            text: value.into(),
            citations: None,
            harness_envelope: None,
            message_id: None,
            phase: None,
        }
    }

    fn user(id: &str) -> Message {
        Message::User(UserMessage {
            uuid: id.into(),
            question_answer: None,
            content: vec![ContentBlock::Text(text(id))],
            is_meta: None,
        })
    }

    fn assistant(id: &str) -> Message {
        Message::Assistant(AssistantMessage {
            uuid: id.into(),
            content: vec![ContentBlock::Text(text(id))],
            model: "test-model".into(),
            usage: None,
        })
    }

    fn native(id: &str) -> Message {
        Message::CompactBoundary(CompactBoundaryMessage {
            uuid: id.into(),
            summary: "Display label, not a complete source transcript".into(),
            native_compaction: Some(NativeCompactionCheckpoint {
                source: "test-source".into(),
                auth_scope: "test-scope".into(),
                model: "test-model".into(),
                comp_hash: None,
                response_id: id.into(),
                encrypted_content: "opaque-checkpoint".into(),
                retained_input: Vec::new(),
                retained_input_metadata: Vec::new(),
            }),
        })
    }

    fn row(message: Message) -> RolloutItem {
        RolloutItem::Message { message }
    }

    fn compact(source: &[Message], replacement: Vec<Message>) -> RolloutItem {
        RolloutItem::Compacted(CompactedItem {
            summary: "Display summary".into(),
            replaced_range: (0, source.len() as u64),
            replacement_history: Some(replacement),
            source_message_ids: Some(source.iter().map(message_uuid).cloned().collect()),
            approval_parent_history: None,
        })
    }

    fn ids(messages: &[Message]) -> Vec<RuntimeString> {
        messages.iter().map(message_uuid).cloned().collect()
    }

    fn answer(id: &str) -> Message {
        let Message::User(mut message) = user(id) else {
            unreachable!()
        };
        message.question_answer = Some(Box::new(QuestionAnswer {
            request_id: "question".into(),
            turn_id: "turn".into(),
            tool_call_id: "question-call".into(),
            client_response_id: "response".into(),
            questions: Vec::new(),
            answers: RuntimeMap::default(),
            answered_by: None,
        }));
        Message::User(message)
    }

    #[test]
    fn recursively_recovers_nested_native_sources_in_original_order() {
        let first = vec![user("u1"), assistant("a1")];
        let n1 = native("n1");
        let second = vec![n1.clone(), user("u2"), assistant("a2")];
        let n2 = native("n2");
        let snapshot = vec![
            row(first[0].clone()),
            row(first[1].clone()),
            compact(&first, vec![n1]),
            row(second[1].clone()),
            row(second[2].clone()),
            compact(&second, vec![n2]),
            row(user("fresh")),
        ];
        let effective = project_for_prompt(&snapshot);
        let actual = recover_portable_history(&effective, &[snapshot]).unwrap();
        assert_eq!(
            ids(&actual),
            ["u1", "a1", "u2", "a2", "fresh"].map(RuntimeString::from)
        );
    }

    #[test]
    fn ordinary_text_compaction_remains_a_summary_inside_native_source() {
        let summary = Message::CompactBoundary(CompactBoundaryMessage {
            uuid: "text-boundary".into(),
            summary: "Earlier work was summarized here.".into(),
            native_compaction: None,
        });
        let source = vec![summary.clone(), user("u2"), assistant("a2")];
        let snapshot = vec![
            row(user("retired")),
            compact(&[user("retired")], vec![summary]),
            row(source[1].clone()),
            row(source[2].clone()),
            compact(&source, vec![native("native")]),
        ];
        assert_eq!(
            recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap(),
            source
        );
    }

    #[test]
    fn rollback_before_source_capture_and_after_checkpoint_keeps_deletions() {
        let source = vec![user("kept"), assistant("kept-reply")];
        let snapshot = vec![
            row(source[0].clone()),
            row(source[1].clone()),
            row(user("deleted-before")),
            row(assistant("deleted-before-reply")),
            RolloutItem::Rollback(RollbackItem { num_turns: 1 }),
            compact(&source, vec![native("native")]),
            row(user("deleted-after")),
            row(assistant("deleted-after-reply")),
            RolloutItem::Rollback(RollbackItem { num_turns: 1 }),
            row(user("fresh")),
        ];
        let actual = recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap();
        assert_eq!(
            ids(&actual),
            ["kept", "kept-reply", "fresh"].map(RuntimeString::from)
        );
    }

    #[test]
    fn removed_native_boundary_is_not_recovered_from_raw_records() {
        let source = vec![user("retired")];
        let snapshot = vec![
            row(source[0].clone()),
            compact(&source, vec![user("retired"), native("native")]),
            RolloutItem::Rollback(RollbackItem { num_turns: 1 }),
            row(user("fresh")),
        ];
        let effective = project_for_prompt(&snapshot);
        assert_eq!(effective, vec![user("fresh")]);
        assert_eq!(
            recover_portable_history(&effective, &[snapshot]).unwrap(),
            effective
        );
    }

    #[test]
    fn retained_user_copies_do_not_duplicate_or_reorder_recovered_turns() {
        let source = vec![user("u1"), assistant("a1"), user("u2"), assistant("a2")];
        let Message::User(mut truncated) = user("u1") else {
            unreachable!()
        };
        truncated.content = vec![ContentBlock::Text(text("truncated copy"))];
        let snapshot = vec![
            row(source[0].clone()),
            row(source[1].clone()),
            row(source[2].clone()),
            row(source[3].clone()),
            compact(
                &source,
                vec![Message::User(truncated), user("u2"), native("native")],
            ),
            row(user("fresh")),
        ];
        let actual = recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap();
        let mut expected = source;
        expected.push(user("fresh"));
        assert_eq!(actual, expected);
    }

    #[test]
    fn fresh_typed_answer_outside_source_survives_exactly_once() {
        let source = vec![user("u1"), assistant("a1")];
        let fresh_answer = answer("answer");
        let snapshot = vec![
            row(source[0].clone()),
            row(source[1].clone()),
            row(fresh_answer.clone()),
            compact(&source, vec![native("native")]),
            row(user("fresh")),
        ];
        let actual = recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap();
        assert_eq!(
            actual,
            vec![
                source[0].clone(),
                source[1].clone(),
                fresh_answer,
                user("fresh")
            ]
        );
    }

    #[test]
    fn ancestor_resolves_inherited_boundary_without_appending_its_latest_suffix() {
        let source = vec![user("parent-input"), assistant("parent-reply")];
        let boundary = native("parent-checkpoint");
        let parent = vec![
            row(source[0].clone()),
            row(source[1].clone()),
            compact(&source, vec![boundary.clone()]),
            row(user("parent-later-input")),
            row(assistant("parent-later-reply")),
        ];
        let child = vec![row(boundary), row(user("child-input"))];
        let actual =
            recover_portable_history(&project_for_prompt(&child), &[child, parent]).unwrap();
        assert_eq!(
            ids(&actual),
            ["parent-input", "parent-reply", "child-input"].map(RuntimeString::from)
        );
    }

    #[test]
    fn later_repair_record_does_not_replace_checkpoint_origin() {
        let source = vec![user("u1"), assistant("a1")];
        let boundary = native("native");
        let snapshot = vec![
            row(source[0].clone()),
            row(source[1].clone()),
            compact(&source, vec![boundary.clone()]),
            compact(std::slice::from_ref(&boundary), vec![boundary.clone()]),
        ];
        assert_eq!(
            recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap(),
            source
        );
    }

    #[test]
    fn missing_source_id_and_opaque_only_import_fail_explicitly() {
        let boundary = native("native");
        let missing = vec![compact(&[user("missing")], vec![boundary.clone()])];
        assert!(recover_portable_history(std::slice::from_ref(&boundary), &[missing]).is_err());
        assert!(recover_portable_history(
            std::slice::from_ref(&boundary),
            &[vec![row(boundary.clone())]]
        )
        .is_err());
    }

    #[test]
    fn missing_watermark_does_not_substitute_display_summary() {
        let boundary = native("native");
        let snapshot = vec![
            row(user("original")),
            RolloutItem::Compacted(CompactedItem {
                summary: "Display label".into(),
                replaced_range: (0, 1),
                replacement_history: Some(vec![boundary.clone()]),
                source_message_ids: None,
                approval_parent_history: None,
            }),
        ];
        assert!(recover_portable_history(&[boundary], &[snapshot]).is_err());
    }

    #[test]
    fn cyclic_checkpoint_dependencies_fail_explicitly() {
        let a = native("a");
        let b = native("b");
        let snapshot = vec![
            row(b.clone()),
            compact(std::slice::from_ref(&b), vec![a.clone()]),
            compact(std::slice::from_ref(&a), vec![b.clone()]),
        ];
        let error = recover_portable_history(&[a], &[snapshot]).unwrap_err();
        assert!(error.try_to_utf8().unwrap().contains("cycle"));
    }

    #[test]
    fn user_display_record_sharing_uuid_is_not_deduplicated_with_user() {
        let source = vec![
            Message::System(SystemMessage {
                uuid: "u1".into(),
                text: "Display input".into(),
                subtype: SystemSubtype::UserDisplay,
            }),
            user("u1"),
            assistant("a1"),
        ];
        let snapshot = vec![
            row(source[0].clone()),
            row(source[1].clone()),
            row(source[2].clone()),
            compact(&source, vec![native("native")]),
        ];
        assert_eq!(
            recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap(),
            source
        );
    }

    fn cited_text() -> TextBlock {
        let mut block = text("Readable finding");
        block.citations = Some(vec![Citation {
            url: "https://example.test/source".into(),
            title: Some("Source title".into()),
            cited_text: Some("Source excerpt".into()),
            start_index: Some(0),
            end_index: Some(8),
            encrypted_index: Some("opaque-citation".into()),
        }]);
        block
    }

    #[test]
    fn sanitizes_opaque_tokens_and_preserves_readable_content_and_tool_ids() {
        let mut blocks = vec![
            ContentBlock::Thinking(ThinkingBlock {
                text: "Readable reasoning".into(),
                message_id: Some("thinking-item".into()),
                signature: Some("opaque-signature".into()),
                encrypted_content: Some("opaque-reasoning".into()),
            }),
            ContentBlock::RedactedThinking(RedactedThinkingBlock {
                data: "opaque".into(),
            }),
            ContentBlock::ToolUse(ToolUseBlock {
                id: "call-id".into(),
                name: "read".into(),
                input: RuntimeJson::Null,
                tool_kind: None,
                thought_signature: Some("opaque-tool-signature".into()),
            }),
            ContentBlock::WebSearchCall(WebSearchCallBlock {
                id: "search-id".into(),
                query: "query".into(),
                action: None,
                results: vec![NativeSearchResult {
                    title: "Readable hit".into(),
                    url: "https://example.test/source".into(),
                    encrypted_token: Some("opaque-search".into()),
                    page_age: Some("today".into()),
                }],
                error: None,
            }),
            ContentBlock::Text(cited_text()),
            ContentBlock::ToolResult(ToolResultBlock {
                tool_use_id: "nested-id".into(),
                content: vec![OutputBlock::Text(cited_text())],
                is_error: None,
            }),
        ];
        let original = Message::Assistant(AssistantMessage {
            uuid: "assistant".into(),
            content: blocks.clone(),
            model: "test-model".into(),
            usage: None,
        });
        blocks.remove(1);
        let mut reasoning = text("Readable reasoning");
        reasoning.message_id = Some("thinking-item".into());
        blocks[0] = ContentBlock::Text(reasoning);
        let ContentBlock::ToolUse(call) = &mut blocks[1] else {
            unreachable!()
        };
        call.thought_signature = None;
        blocks[2] = ContentBlock::Text(text(
            "Web search: query\nReadable hit — https://example.test/source",
        ));
        let ContentBlock::Text(text) = &mut blocks[3] else {
            unreachable!()
        };
        text.citations.as_mut().unwrap()[0].encrypted_index = None;
        let ContentBlock::ToolResult(nested) = &mut blocks[4] else {
            unreachable!()
        };
        let OutputBlock::Text(text) = &mut nested.content[0] else {
            unreachable!()
        };
        text.citations.as_mut().unwrap()[0].encrypted_index = None;
        let result = Message::ToolResult(ToolResultMessage {
            uuid: "result-id".into(),
            tool_use_id: "call-id".into(),
            content: vec![OutputBlock::Text(cited_text())],
            is_error: false,
            skipped: false,
            tool_kind: None,
            native_tool_output: Some(RuntimeJson::String("opaque-output".into())),
            output: None,
            extra_user_blocks: Some(vec![ContentBlock::Text(cited_text())]),
        });
        let portable = recover_portable_history(&[original, result], &[]).unwrap();
        let Message::Assistant(actual) = &portable[0] else {
            unreachable!()
        };
        assert_eq!(actual.content, blocks);
        let Message::ToolResult(actual) = &portable[1] else {
            unreachable!()
        };
        assert_eq!(actual.uuid, "result-id");
        assert_eq!(actual.tool_use_id, "call-id");
        assert!(actual.native_tool_output.is_none());
        let OutputBlock::Text(output) = &actual.content[0] else {
            unreachable!()
        };
        assert_eq!(output.text, "Readable finding");
        assert!(output.citations.as_ref().unwrap()[0]
            .encrypted_index
            .is_none());
        let ContentBlock::Text(extra) = &actual.extra_user_blocks.as_ref().unwrap()[0] else {
            unreachable!()
        };
        assert!(extra.citations.as_ref().unwrap()[0]
            .encrypted_index
            .is_none());
    }

    #[test]
    fn opaque_only_reasoning_does_not_become_portable_text() {
        let message = Message::Assistant(AssistantMessage {
            uuid: "opaque".into(),
            model: "test-model".into(),
            usage: None,
            content: vec![
                ContentBlock::Thinking(ThinkingBlock {
                    text: RuntimeString::default(),
                    message_id: None,
                    signature: None,
                    encrypted_content: Some("opaque-reasoning".into()),
                }),
                ContentBlock::RedactedThinking(RedactedThinkingBlock {
                    data: "opaque".into(),
                }),
            ],
        });
        assert!(recover_portable_history(&[message], &[]).is_err());
        assert!(recover_portable_history(&[], &[]).unwrap().is_empty());
    }

    #[test]
    fn known_ephemeral_source_ids_do_not_block_checkpoint_recovery() {
        let persisted = vec![user("u1"), assistant("a1"), user("u2")];
        let boundary = native("native");
        let source_ids = vec![
            "request-workspace-instructions-0".into(),
            "u1".into(),
            "a1".into(),
            "a1::missing-tool-receipt:call_1".into(),
            "a1::aborted-tool-result:call_2".into(),
            "deferred-catalog-09eb0d7b5d408d7a".into(),
            "planning-context-plan1-1".into(),
            "u2".into(),
        ];
        let snapshot = vec![
            row(persisted[0].clone()),
            row(persisted[1].clone()),
            row(persisted[2].clone()),
            RolloutItem::Compacted(CompactedItem {
                summary: "Display label".into(),
                replaced_range: (0, source_ids.len() as u64),
                replacement_history: Some(vec![boundary]),
                source_message_ids: Some(source_ids),
                approval_parent_history: None,
            }),
        ];
        assert_eq!(
            recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap(),
            persisted
        );
    }

    #[test]
    fn legacy_unprefixed_ephemeral_uuid_recovers_without_weakening_damage_guards() {
        let u1 = user("6dfea50b-aba6-4c26-ab58-d84d0f545321");
        let a1 = assistant("08ef1535-5134-4304-b863-672064228223");
        let boundary = native("d7c9ce85-2b4f-4091-b4e9-1fe8374541fe");
        let legacy_goal_reminder: RuntimeString = "f47fd581-f8a2-4f3d-908e-a94eba307a95".into();
        let source_ids = vec![
            "6dfea50b-aba6-4c26-ab58-d84d0f545321".into(),
            legacy_goal_reminder.clone(),
            "08ef1535-5134-4304-b863-672064228223".into(),
        ];
        let snapshot = vec![
            row(u1.clone()),
            row(a1.clone()),
            RolloutItem::Compacted(CompactedItem {
                summary: "Display label".into(),
                replaced_range: (0, source_ids.len() as u64),
                replacement_history: Some(vec![boundary.clone()]),
                source_message_ids: Some(source_ids),
                approval_parent_history: None,
            }),
        ];
        assert_eq!(
            recover_portable_history(&project_for_prompt(&snapshot), &[snapshot]).unwrap(),
            vec![u1.clone(), a1.clone()]
        );

        // A missing assistant turn that orphans a following ToolResult must still fail.
        let orphaned_result = Message::ToolResult(ToolResultMessage {
            uuid: "11111111-1111-4111-8111-111111111111".into(),
            tool_use_id: "call_lost".into(),
            content: vec![OutputBlock::Text(text("result"))],
            is_error: false,
            skipped: false,
            tool_kind: None,
            native_tool_output: None,
            output: None,
            extra_user_blocks: None,
        });
        let damaged_tool_snapshot = vec![
            row(u1.clone()),
            row(orphaned_result),
            RolloutItem::Compacted(CompactedItem {
                summary: "Display label".into(),
                replaced_range: (0, 3),
                replacement_history: Some(vec![boundary.clone()]),
                source_message_ids: Some(vec![
                    "6dfea50b-aba6-4c26-ab58-d84d0f545321".into(),
                    "22222222-2222-4222-8222-222222222222".into(),
                    "11111111-1111-4111-8111-111111111111".into(),
                ]),
                approval_parent_history: None,
            }),
        ];
        assert!(recover_portable_history(
            &project_for_prompt(&damaged_tool_snapshot),
            &[damaged_tool_snapshot]
        )
        .is_err());

        // Bulk missing UUIDs beyond the ephemeral bound must still fail.
        let bulk_missing_snapshot = vec![
            row(u1),
            RolloutItem::Compacted(CompactedItem {
                summary: "Display label".into(),
                replaced_range: (0, 6),
                replacement_history: Some(vec![boundary.clone()]),
                source_message_ids: Some(vec![
                    "6dfea50b-aba6-4c26-ab58-d84d0f545321".into(),
                    "33333333-3333-4333-8333-333333333331".into(),
                    "33333333-3333-4333-8333-333333333332".into(),
                    "33333333-3333-4333-8333-333333333333".into(),
                    "33333333-3333-4333-8333-333333333334".into(),
                    "33333333-3333-4333-8333-333333333335".into(),
                ]),
                approval_parent_history: None,
            }),
        ];
        assert!(recover_portable_history(
            &project_for_prompt(&bulk_missing_snapshot),
            &[bulk_missing_snapshot]
        )
        .is_err());

        // An ancestor snapshot with an exact match always beats a partial child.
        let missing_real = user("44444444-4444-4444-8444-444444444444");
        let parent_source = vec![a1.clone(), missing_real.clone()];
        let parent = vec![
            row(a1.clone()),
            row(missing_real),
            compact(&parent_source, vec![boundary.clone()]),
        ];
        let child = vec![row(a1), compact(&parent_source, vec![boundary])];
        assert_eq!(
            recover_portable_history(&project_for_prompt(&child), &[child, parent]).unwrap(),
            parent_source
        );
    }
}
