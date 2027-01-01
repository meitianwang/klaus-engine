//! Explicit, revision-guarded normalization, CAS externalization, and cold-segment
//! archiving of indexed JSONL rollouts (`rollout_migration` v2).
//!
//! Planning never mutates stored rollouts, CAS files, or cold segments. Publishing
//! requires an inactive writer lease; the store owns lifecycle admission and
//! refreshes derived indexes before acknowledgement.

use crate::engine::approval_capture::ReviewParentCheckpoint;
use crate::engine::approval_context::history_types::ResponseItemEnvelope;
use crate::engine::approval_context::model::ResponseItem;
use crate::schemas::message::Message;
use crate::schemas::rollout::RolloutItem;
use crate::store::cas_pool::{
    config_root_for_rollout, externalize_rollout_line_in, hydrate_cas_serde_value,
    is_cas_envelope_value, sha256_hex, CasThresholds,
};
use crate::store::rollout_segments::{
    read_manifest, segments_dir_for_rollout, stream_verified_segment, thread_id_from_rollout_path,
    verify_manifest_segments, ArchivedStubKind, ColdAnchorEntry, ColdSegmentAnchorPayload,
    ColdSegmentEntry, ColdSegmentsManifest, COLD_ANCHOR_EVENT, COLD_MANIFEST_FILE,
    COLD_MANIFEST_VERSION,
};
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::UNIX_EPOCH;

/// Current rollout normalization format version.
pub const VERSION: u32 = 2;

/// Default minimum archivable cold-prefix byte size (`64 KiB`) before splitting
/// pre-compaction history into `sessions/.segments/<threadId>/`.
pub const DEFAULT_MIN_COLD_SEGMENT_BYTES: u64 = 64 * 1024;

const MAX_ROW_BYTES: usize = 64 * 1024 * 1024;
const MARKER: &str = "rollout_migration";
const ZSTD_COLD_SEGMENT_LEVEL: i32 = 3;

/// Tunable thresholds for rollout normalization v2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationOptions {
    /// Minimum cold pre-anchor byte volume required to emit a cold `.jsonl.zst`
    /// segment under `sessions/.segments/<threadId>/`. Set `u64::MAX` to disable
    /// cold segment splitting while still applying CAS externalization.
    pub min_cold_segment_bytes: u64,
    /// Thresholds governing CAS and media-pool externalization.
    pub cas_thresholds: CasThresholds,
}

impl Default for MigrationOptions {
    fn default() -> Self {
        Self {
            min_cold_segment_bytes: DEFAULT_MIN_COLD_SEGMENT_BYTES,
            cas_thresholds: CasThresholds::migration(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MigrationKind {
    Main,
    Subagent,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceRevision {
    pub length: u64,
    pub modified_nanos: String,
    pub identity: String,
    pub sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MigrationStatus {
    Preview,
    Applied,
    Unchanged,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationReport {
    pub status: MigrationStatus,
    pub source_revision: SourceRevision,
    pub target_version: u32,
    pub cursor_epoch: String,
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub removed_approval_snapshots: u64,
    pub removed_rollback_records: u64,
    pub removed_records: u64,
    pub truncated_audit: bool,
    pub fully_normalized: bool,
    pub retained_reasons: Vec<String>,
    pub needs_index_refresh: bool,
    #[serde(default)]
    pub archived_cold_records: u64,
    #[serde(default)]
    pub cold_segment_count: u32,
    #[serde(default)]
    pub cold_segment_raw_bytes: u64,
    #[serde(default)]
    pub cold_segment_stored_bytes: u64,
    #[serde(default)]
    pub cas_externalized_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct MigrationPlan {
    pub report: MigrationReport,
    path: PathBuf,
    rows: Vec<Row>,
    retained: Vec<bool>,
    zero_rollbacks: HashSet<usize>,
    cold_archive_until: Option<usize>,
    needs_cas_externalization: bool,
    seen_users: BTreeSet<String>,
    options: MigrationOptions,
    proof: Proof,
    kind: MigrationKind,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct MessageRoute {
    #[serde(rename = "type")]
    kind: String,
    uuid: Option<String>,
    #[serde(rename = "isMeta", default)]
    is_meta: Option<bool>,
    #[serde(rename = "questionAnswer", default)]
    answer: Option<IgnoredAny>,
    #[serde(default)]
    usage: Option<IgnoredAny>,
}
impl MessageRoute {
    fn human(&self) -> bool {
        self.kind == "user" && self.is_meta != Some(true)
    }
    fn typed(&self) -> bool {
        self.human() && self.answer.is_some()
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
struct MetaRoute {
    id: Option<String>,
    #[serde(rename = "forkedFromId")]
    forked_from: Option<String>,
}
#[derive(Debug, Clone, Default, Deserialize)]
struct Route {
    kind: String,
    event: Option<String>,
    message: Option<MessageRoute>,
    meta: Option<MetaRoute>,
    #[serde(rename = "numTurns")]
    turns: Option<u32>,
    #[serde(rename = "replacementHistory")]
    replacement: Option<Vec<MessageRoute>>,
    #[serde(rename = "sourceMessageIds")]
    source_ids: Option<Vec<String>>,
    #[serde(rename = "replacedRange")]
    replaced_range: Option<(u64, u64)>,
    #[serde(rename = "approvalParentHistory")]
    approval: Option<IgnoredAny>,
    #[serde(rename = "assistantMessageId")]
    assistant_id: Option<String>,
}
#[derive(Debug, Clone)]
struct Row {
    offset: u64,
    len: u64,
    digest: String,
    route: Route,
    seen_user_message_ids: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarkerPayload {
    version: u32,
    cursor_epoch: String,
    #[serde(default)]
    audit_truncated: bool,
    // Delivery deduplication only. These IDs never reconstruct authorization,
    // original messages, or evidence omitted by a conversation rollback.
    #[serde(default)]
    seen_user_message_ids: Option<Vec<String>>,
}
#[derive(Deserialize)]
struct MarkerRow {
    payload: MarkerPayload,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}
fn conflict(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, message.into())
}
fn check(cancelled: &AtomicBool) -> io::Result<()> {
    if cancelled.load(Ordering::Acquire) {
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "rollout migration cancelled before publication",
        ))
    } else {
        Ok(())
    }
}
fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes
        .as_ref()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn digest(bytes: &[u8]) -> String {
    hex(Sha256::digest(bytes))
}
fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}
fn parent(path: &Path) -> io::Result<&Path> {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "rollout path requires a parent directory",
            )
        })
}
fn identity(metadata: &fs::Metadata) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("{}:{}", metadata.dev(), metadata.ino())
    }
    #[cfg(not(unix))]
    {
        format!("{:?}", metadata.created().ok())
    }
}
fn revision(path: &Path, cancelled: &AtomicBool) -> io::Result<SourceRevision> {
    check(cancelled)?;
    if fs::symlink_metadata(path)?.file_type().is_symlink() {
        return Err(invalid("migration source must not be a symbolic link"));
    }
    let mut file = File::open(path)?;
    let before = file.metadata()?;
    if !before.is_file() {
        return Err(invalid("migration source is not a regular file"));
    }
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        check(cancelled)?;
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    let after = fs::metadata(path)?;
    if identity(&before) != identity(&after)
        || before.len() != after.len()
        || before.modified()? != after.modified()?
    {
        return Err(conflict("rollout changed during migration scan"));
    }
    Ok(SourceRevision {
        length: after.len(),
        modified_nanos: after
            .modified()?
            .duration_since(UNIX_EPOCH)
            .map_err(|_| invalid("rollout modification time precedes epoch"))?
            .as_nanos()
            .to_string(),
        identity: identity(&after),
        sha256: hex(hasher.finalize()),
    })
}

fn scan(file: File, cancelled: &AtomicBool) -> io::Result<Vec<Row>> {
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut rows = Vec::new();
    let mut bytes = Vec::new();
    let mut offset = 0;
    loop {
        check(cancelled)?;
        bytes.clear();
        loop {
            check(cancelled)?;
            let available = reader.fill_buf()?;
            if available.is_empty() {
                break;
            }
            let count = available
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(available.len(), |at| at + 1);
            if bytes.len().saturating_add(count) > MAX_ROW_BYTES {
                return Err(invalid(format!(
                    "rollout row at {offset} exceeds migration decoding limit; source retained"
                )));
            }
            let ended = available[count - 1] == b'\n';
            bytes.extend_from_slice(&available[..count]);
            reader.consume(count);
            if ended {
                break;
            }
        }
        if bytes.is_empty() {
            break;
        }
        let route: Route = serde_json::from_slice(&bytes).map_err(|error| {
            invalid(format!(
                "invalid rollout row at {offset}: {error}; source retained"
            ))
        })?;
        if route.kind.is_empty() {
            return Err(invalid(format!(
                "rollout row at {offset} has no kind; source retained"
            )));
        }
        let seen_user_message_ids =
            if route.kind == "event" && route.event.as_deref() == Some(MARKER) {
                let marker: MarkerRow = serde_json::from_slice(&bytes)
                    .map_err(|error| invalid(format!("invalid migration marker: {error}")))?;
                marker.payload.seen_user_message_ids.unwrap_or_default()
            } else {
                Vec::new()
            };
        rows.push(Row {
            offset,
            len: bytes.len() as u64,
            digest: digest(bytes.trim_ascii_end()),
            route,
            seen_user_message_ids,
        });
        offset += bytes.len() as u64;
    }
    Ok(rows)
}

fn read_row(file: &mut File, row: &Row, cancelled: &AtomicBool) -> io::Result<Vec<u8>> {
    check(cancelled)?;
    file.seek(SeekFrom::Start(row.offset))?;
    let mut bytes = vec![0; row.len as usize];
    for chunk in bytes.chunks_mut(64 * 1024) {
        check(cancelled)?;
        file.read_exact(chunk)?;
    }
    Ok(bytes)
}

fn known(kind: &str) -> bool {
    matches!(
        kind,
        "session_meta"
            | "turn_context"
            | "message"
            | "compacted"
            | "event"
            | "rollback"
            | "checkpoint"
            | "usage_ledger"
            | "subagent_lifecycle"
            | "background_process_lifecycle"
    )
}

fn snapshot(row: &Row) -> bool {
    row.route.event.as_deref() == Some("approval_parent_history")
        || row.route.kind == "compacted" && row.route.approval.is_some()
}

#[derive(Deserialize)]
struct SnapshotRow {
    payload: Option<ReviewParentCheckpoint>,
    #[serde(rename = "approvalParentHistory")]
    approval: Option<ReviewParentCheckpoint>,
}
#[derive(Deserialize)]
struct OriginalId {
    message_id: String,
}
#[derive(Deserialize)]
struct AuditCheckpoint {
    transcript: Vec<ResponseItemEnvelope>,
    originals: Vec<OriginalId>,
}
#[derive(Deserialize)]
struct AuditRow {
    payload: Option<AuditCheckpoint>,
    #[serde(rename = "approvalParentHistory")]
    approval: Option<AuditCheckpoint>,
}

fn checkpoint_audit(bytes: &[u8], config_root: &Path) -> io::Result<AuditCheckpoint> {
    if bytes.windows(9).any(|w| w == b"$klausCas") {
        let mut val: serde_json::Value = serde_json::from_slice(bytes).map_err(|error| {
            invalid(format!(
                "invalid approval checkpoint JSON: {error}; source retained"
            ))
        })?;
        if let Some(obj) = val.as_object_mut() {
            for field in ["payload", "approvalParentHistory"] {
                if obj.get(field).is_some_and(is_cas_envelope_value) {
                    let hydrated = hydrate_cas_serde_value(&obj[field], Some(config_root))
                        .map_err(|err| {
                            invalid(format!(
                                "cannot hydrate CAS approval checkpoint: {err}; source retained"
                            ))
                        })?;
                    obj.insert(field.to_string(), hydrated);
                }
            }
        }
        let decoded: SnapshotRow = serde_json::from_value(val.clone()).map_err(|error| {
            invalid(format!(
                "invalid approval checkpoint: {error}; source retained"
            ))
        })?;
        if decoded.payload.or(decoded.approval).is_none() {
            return Err(invalid(
                "approval checkpoint has no evidence; source retained",
            ));
        }
        let audit: AuditRow =
            serde_json::from_value(val).map_err(|error| invalid(error.to_string()))?;
        return audit
            .payload
            .or(audit.approval)
            .ok_or_else(|| invalid("missing approval audit"));
    }

    let decoded: SnapshotRow = serde_json::from_slice(bytes).map_err(|error| {
        invalid(format!(
            "invalid approval checkpoint: {error}; source retained"
        ))
    })?;
    if decoded.payload.or(decoded.approval).is_none() {
        return Err(invalid(
            "approval checkpoint has no evidence; source retained",
        ));
    }
    let audit: AuditRow =
        serde_json::from_slice(bytes).map_err(|error| invalid(error.to_string()))?;
    audit
        .payload
        .or(audit.approval)
        .ok_or_else(|| invalid("missing approval audit"))
}

fn manual_keys(audit: &AuditCheckpoint) -> io::Result<HashSet<String>> {
    audit
        .transcript
        .iter()
        .filter(|envelope| {
            matches!(&envelope.item,
        ResponseItem::Message { role, .. } if role == "developer")
        })
        .map(|envelope| {
            serde_json::to_vec(envelope)
                .map(|value| digest(&value))
                .map_err(|error| invalid(error.to_string()))
        })
        .collect()
}

/// Pure in-memory probe checking whether `bytes` contains un-externalized inline
/// media or oversized inline approval checkpoints without writing to disk.
fn row_needs_cas_externalization(bytes: &[u8], thresholds: CasThresholds) -> bool {
    let trimmed = bytes.trim_ascii_end();
    if trimmed.len() < thresholds.min_line_bytes {
        return false;
    }
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(trimmed) else {
        return false;
    };
    let Some(obj) = val.as_object() else {
        return false;
    };
    let kind = obj.get("kind").and_then(|v| v.as_str()).unwrap_or_default();
    match kind {
        "message" => {
            if let Some(msg_val) = obj.get("message") {
                if serde_value_contains_unpooled_media(msg_val) {
                    return true;
                }
            }
        }
        "compacted" => {
            if let Some(repl) = obj.get("replacementHistory").and_then(|v| v.as_array()) {
                if repl.iter().any(serde_value_contains_unpooled_media) {
                    return true;
                }
            }
            if let Some(checkpoint) = obj.get("approvalParentHistory") {
                if !checkpoint.is_null() && !is_cas_envelope_value(checkpoint) {
                    if let Ok(raw) = serde_json::to_vec(checkpoint) {
                        if raw.len() >= thresholds.min_checkpoint_bytes {
                            return true;
                        }
                    }
                }
            }
        }
        "event" if obj.get("event").and_then(|v| v.as_str()) == Some("approval_parent_history") => {
            if let Some(checkpoint) = obj.get("payload") {
                if !checkpoint.is_null() && !is_cas_envelope_value(checkpoint) {
                    if let Ok(raw) = serde_json::to_vec(checkpoint) {
                        if raw.len() >= thresholds.min_checkpoint_bytes {
                            return true;
                        }
                    }
                }
            }
        }
        _ => {}
    }
    false
}

fn serde_value_contains_unpooled_media(msg_val: &serde_json::Value) -> bool {
    let Some(content) = msg_val.get("content").and_then(|v| v.as_array()) else {
        return false;
    };
    for block in content {
        let Some(b_obj) = block.as_object() else {
            continue;
        };
        let b_type = b_obj
            .get("type")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        if matches!(b_type, "image" | "audio" | "video" | "document")
            && b_obj.get("sourcePath").and_then(|v| v.as_str()).is_none()
            && b_obj
                .get("data")
                .and_then(|v| v.as_str())
                .is_some_and(|d| !d.is_empty())
        {
            return true;
        }
        if b_type == "tool_result" {
            if let Some(inner) = b_obj.get("content").and_then(|v| v.as_array()) {
                for item in inner {
                    if let Some(i_obj) = item.as_object() {
                        let i_type = i_obj
                            .get("type")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default();
                        if matches!(i_type, "image" | "audio" | "video" | "document")
                            && i_obj.get("sourcePath").and_then(|v| v.as_str()).is_none()
                            && i_obj
                                .get("data")
                                .and_then(|v| v.as_str())
                                .is_some_and(|d| !d.is_empty())
                        {
                            return true;
                        }
                    }
                }
            }
        }
    }
    false
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Slot {
    id: Option<String>,
    human: bool,
    typed: bool,
    token: String,
}
fn slot(message: &MessageRoute, token: String) -> Slot {
    Slot {
        id: message.uuid.clone(),
        human: message.human(),
        typed: message.typed(),
        token,
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
struct Proof {
    prompt: Vec<Slot>,
    visible: Vec<String>,
    users: Vec<String>,
    usage: Vec<String>,
    lifetime: Vec<String>,
    queue: Vec<String>,
    approval: Vec<String>,
    last_context: Option<String>,
    checkpoints: Vec<String>,
    seen_users: BTreeSet<String>,
}

fn proof(
    rows: &[Row],
    retained: &[bool],
    zero_rollbacks: &HashSet<usize>,
    additional_seen_users: &BTreeSet<String>,
) -> Proof {
    let typed_usage: HashSet<_> = rows
        .iter()
        .filter(|row| row.route.kind == "usage_ledger")
        .filter_map(|row| row.route.assistant_id.as_deref())
        .collect();
    let approval_start = rows
        .iter()
        .enumerate()
        .rev()
        .find(|(index, row)| retained[*index] && snapshot(row))
        .map(|(index, _)| index);
    let mut prompt: Vec<Slot> = Vec::new();
    let mut visible_rows: Vec<usize> = Vec::new();
    let mut boundaries = Vec::new();
    let mut pending_context = None;
    let mut usage = Vec::new();
    let mut lifetime = Vec::new();
    let mut queue = Vec::new();
    let mut approval = Vec::new();
    let mut last_context = None;
    let mut checkpoints = Vec::new();
    let mut seen_users = additional_seen_users.clone();
    for (index, row) in rows.iter().enumerate() {
        if !retained[index] {
            continue;
        }
        let route = &row.route;
        if route.event.as_deref() == Some(COLD_ANCHOR_EVENT) {
            continue;
        }
        seen_users.extend(row.seen_user_message_ids.iter().cloned());
        if let Some(message) = route
            .message
            .as_ref()
            .filter(|message| message.kind == "user")
        {
            seen_users.extend(message.uuid.iter().cloned());
        }
        if route.kind == "turn_context" {
            last_context = Some(row.digest.clone());
        }
        if route.kind == "checkpoint" {
            checkpoints.push(row.digest.clone());
        }
        if route.kind == "rollback" && !zero_rollbacks.contains(&index) {
            checkpoints.truncate(
                checkpoints
                    .len()
                    .saturating_sub(route.turns.unwrap_or(0) as usize),
            );
        }
        if route.kind == "usage_ledger"
            || route.message.as_ref().is_some_and(|message| {
                message.kind == "assistant"
                    && message.usage.is_some()
                    && !message
                        .uuid
                        .as_deref()
                        .is_some_and(|id| typed_usage.contains(id))
            })
        {
            usage.push(row.digest.clone());
        }
        // Turn clocks remain lifetime statistics after conversation rewind.
        if matches!(
            route.kind.as_str(),
            "subagent_lifecycle" | "background_process_lifecycle"
        ) || route.kind == "event"
            && !matches!(
                route.event.as_deref(),
                Some(
                    "approval_parent_history"
                        | "approval_message_admitted"
                        | "approval_manual_action"
                        | "approval_review"
                        | "tool_lifecycle"
                        | "tool_result_output"
                )
            )
            && route.event.as_deref() != Some(MARKER)
            && route.event.as_deref() != Some(COLD_ANCHOR_EVENT)
        {
            lifetime.push(row.digest.clone());
        }
        if route.event.as_deref() == Some("queue_state") {
            queue.push(row.digest.clone());
        }
        if approval_start.is_some_and(|start| index >= start)
            && route.event.as_deref() != Some(MARKER)
            && route.event.as_deref() != Some(COLD_ANCHOR_EVENT)
            && (snapshot(row)
                || matches!(
                    route.event.as_deref(),
                    Some("approval_message_admitted" | "approval_manual_action")
                )
                || route.kind == "message"
                || route.kind == "rollback")
        {
            approval.push(row.digest.clone());
        }
        match route.kind.as_str() {
            "turn_context" => {
                pending_context = Some(visible_rows.len());
                visible_rows.push(index);
            }
            "message" => {
                if let Some(message) = &route.message {
                    prompt.push(slot(message, row.digest.clone()));
                    if message.human() {
                        boundaries.push(pending_context.take().unwrap_or(visible_rows.len()));
                    }
                }
                visible_rows.push(index);
            }
            "compacted" => {
                if let Some(replacement) = &route.replacement {
                    let mut next: Vec<_> = replacement
                        .iter()
                        .enumerate()
                        .map(|(at, message)| slot(message, format!("{}:{at}", row.digest)))
                        .collect();
                    if let Some(source_ids) = &route.source_ids {
                        let sources: HashSet<_> = source_ids.iter().map(String::as_str).collect();
                        let mut ids: HashSet<_> = next
                            .iter()
                            .filter_map(|message| message.id.clone())
                            .collect();
                        next.extend(prompt.into_iter().filter(|message| {
                            message.typed
                                && message.id.as_ref().is_some_and(|id| {
                                    !sources.contains(id.as_str()) && ids.insert(id.clone())
                                })
                        }));
                    }
                    prompt = next;
                } else {
                    let (start, end) = route.replaced_range.unwrap_or((0, 0));
                    let start = (start as usize).min(prompt.len());
                    let end = (end as usize).clamp(start, prompt.len());
                    prompt.splice(
                        start..end,
                        [Slot {
                            id: None,
                            human: false,
                            typed: false,
                            token: row.digest.clone(),
                        }],
                    );
                }
                visible_rows.push(index);
            }
            "rollback" if !zero_rollbacks.contains(&index) => {
                let count = route.turns.unwrap_or(0) as usize;
                let users: Vec<_> = prompt
                    .iter()
                    .enumerate()
                    .filter(|(_, message)| message.human)
                    .map(|(at, _)| at)
                    .collect();
                if count > 0 && !users.is_empty() {
                    prompt.truncate(users[users.len().saturating_sub(count)]);
                }
                if count > 0 && !boundaries.is_empty() {
                    let keep = boundaries.len().saturating_sub(count);
                    visible_rows.truncate(boundaries[keep]);
                    boundaries.truncate(keep);
                    pending_context = None;
                }
            }
            _ => visible_rows.push(index),
        }
    }
    let visible = visible_rows
        .iter()
        .filter(|index| matches!(rows[**index].route.kind.as_str(), "message" | "compacted"))
        .map(|index| rows[*index].digest.clone())
        .collect();
    let users = visible_rows
        .iter()
        .filter_map(|index| rows[*index].route.message.as_ref())
        .filter(|message| message.human())
        .filter_map(|message| message.uuid.clone())
        .collect();
    Proof {
        prompt,
        visible,
        users,
        usage,
        lifetime,
        queue,
        approval,
        last_context,
        checkpoints,
        seen_users,
    }
}

fn prune_rollbacks(
    rows: &[Row],
    retained: &mut [bool],
    latest_checkpoint: Option<usize>,
    admission_ids: &HashMap<usize, String>,
    reasons: &mut Vec<String>,
) -> HashSet<usize> {
    let mut boundaries: Vec<usize> = Vec::new();
    let mut pending_context = None;
    let mut zero = HashSet::new();
    let typed_usage: HashSet<_> = rows
        .iter()
        .filter(|row| row.route.kind == "usage_ledger")
        .filter_map(|row| row.route.assistant_id.as_deref())
        .collect();
    let forked = rows.iter().any(|row| {
        row.route
            .meta
            .as_ref()
            .is_some_and(|meta| meta.forked_from.is_some())
    });
    for (index, row) in rows.iter().enumerate() {
        match row.route.kind.as_str() {
            "turn_context" => pending_context = Some(index),
            "message" if row.route.message.as_ref().is_some_and(MessageRoute::human) => {
                boundaries.push(pending_context.take().unwrap_or(index));
            }
            "rollback" => {
                let count = row.route.turns.unwrap_or(0) as usize;
                if count == 0 {
                    continue;
                }
                if boundaries.is_empty() {
                    reasons.push("retained_complex_rollback".into());
                    continue;
                }
                let keep = boundaries.len().saturating_sub(count);
                let start = boundaries[keep];
                let removed_ids: HashSet<_> = rows[start..index]
                    .iter()
                    .filter_map(|candidate| {
                        candidate
                            .route
                            .message
                            .as_ref()
                            .and_then(|message| message.uuid.as_deref())
                    })
                    .collect();
                let early_admission = admission_ids.iter().any(|(at, id)| {
                    (*at < start || *at >= index) && removed_ids.contains(id.as_str())
                });
                let safe = !forked
                    && latest_checkpoint.is_some_and(|checkpoint| checkpoint > index)
                    && !early_admission
                    && rows[index + 1..]
                        .iter()
                        .any(|candidate| candidate.route.kind == "turn_context")
                    && rows[start..index].iter().all(|candidate| {
                        match candidate.route.kind.as_str() {
                            "message" => candidate.route.message.as_ref().is_some_and(|message| {
                                !message.typed()
                                    && (message.kind != "assistant"
                                        || message.usage.is_none()
                                        || message
                                            .uuid
                                            .as_deref()
                                            .is_some_and(|id| typed_usage.contains(id)))
                            }),
                            "turn_context" | "checkpoint" | "usage_ledger" => true,
                            "event" => matches!(
                                candidate.route.event.as_deref(),
                                Some(
                                    "tool_lifecycle"
                                        | "tool_result_output"
                                        | "approval_message_admitted"
                                        | "approval_manual_action"
                                        | "approval_review"
                                )
                            ),
                            _ => false,
                        }
                    });
                if safe {
                    for at in start..index {
                        if rows[at].route.kind != "usage_ledger" {
                            retained[at] = false;
                        }
                    }
                    zero.insert(index);
                } else {
                    reasons.push("retained_complex_rollback".into());
                }
                boundaries.truncate(keep);
                pending_context = None;
            }
            _ => {}
        }
    }
    zero
}

/// Inspect a stable source without publishing indexes, locks, journals, or files.
pub fn preview(
    path: &Path,
    kind: MigrationKind,
    cancelled: &AtomicBool,
) -> io::Result<MigrationPlan> {
    preview_with_options(path, kind, MigrationOptions::default(), cancelled)
}

/// Inspect a stable source with explicit cold-segment and CAS size thresholds.
pub fn preview_with_options(
    path: &Path,
    kind: MigrationKind,
    options: MigrationOptions,
    cancelled: &AtomicBool,
) -> io::Result<MigrationPlan> {
    let source = revision(path, cancelled)?;
    let config_root = config_root_for_rollout(path);
    let decoded = crate::store::compression::open_seekable(path)?;
    let rows = scan(decoded.try_clone()?, cancelled)?;
    if kind == MigrationKind::Main
        && !rows.first().is_some_and(|row| {
            row.route.kind == "session_meta"
                && row
                    .route
                    .meta
                    .as_ref()
                    .is_some_and(|meta| meta.id.is_some())
        })
    {
        return Err(invalid(
            "main rollout has no identified session header; source retained",
        ));
    }
    let mut retained = vec![true; rows.len()];
    let mut reasons = Vec::new();
    if rows.iter().any(|row| !known(&row.route.kind)) {
        reasons.push("retained_unknown_record_kind".into());
    }
    let mut reader = decoded;
    let mut admission_ids = HashMap::new();
    for (index, row) in rows
        .iter()
        .enumerate()
        .filter(|(_, row)| row.route.event.as_deref() == Some("approval_message_admitted"))
    {
        #[derive(Deserialize)]
        struct AdmissionPayload {
            message_id: String,
        }
        #[derive(Deserialize)]
        struct AdmissionRow {
            payload: AdmissionPayload,
        }
        let admission: AdmissionRow =
            serde_json::from_slice(&read_row(&mut reader, row, cancelled)?)
                .map_err(|error| invalid(format!("invalid admission metadata: {error}")))?;
        admission_ids.insert(index, admission.payload.message_id);
    }
    let mut covered_manual = HashSet::new();
    let raw_ids: HashSet<_> = rows
        .iter()
        .filter_map(|row| {
            row.route
                .message
                .as_ref()
                .and_then(|message| message.uuid.as_deref())
        })
        .collect();
    let mut newest = None;
    let mut complete = None;
    let mut removed_snapshots = 0;
    for (index, row) in rows
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, row)| snapshot(row))
    {
        let bytes = read_row(&mut reader, row, cancelled)?;
        let audit = checkpoint_audit(&bytes, &config_root)?;
        if row.route.kind == "compacted"
            && crate::store::rollout::parse_rollout_line(
                std::str::from_utf8(&bytes).map_err(|_| invalid("invalid UTF-8 compaction"))?,
            )
            .is_none()
        {
            return Err(invalid(
                "invalid complete compaction record; source retained",
            ));
        }
        let manuals = manual_keys(&audit)?;
        if newest.is_none() {
            newest = Some(index);
        }
        if complete.is_none() && row.route.kind == "compacted" && row.route.replacement.is_some() {
            complete = Some(index);
        }
        if row.route.event.as_deref() == Some("approval_parent_history")
            && newest != Some(index)
            && audit
                .originals
                .iter()
                .all(|original| raw_ids.contains(original.message_id.as_str()))
            && manuals.is_subset(&covered_manual)
        {
            retained[index] = false;
            removed_snapshots += 1;
        } else {
            if newest != Some(index)
                && row.route.event.as_deref() == Some("approval_parent_history")
            {
                reasons.push("retained_approval_audit_anchor".into());
            }
            covered_manual.extend(manuals);
        }
    }
    let zero_rollbacks =
        prune_rollbacks(&rows, &mut retained, newest, &admission_ids, &mut reasons);
    let mut truncated_audit = false;
    if kind == MigrationKind::Subagent {
        if let Some(checkpoint) = complete.filter(|checkpoint| {
            !rows[*checkpoint + 1..]
                .iter()
                .any(|row| row.route.kind == "rollback" || !known(&row.route.kind))
        }) {
            let needed: HashSet<_> = admission_ids
                .iter()
                .filter(|(index, _)| **index > checkpoint)
                .map(|(_, id)| id.as_str())
                .collect();
            for (index, row) in rows[..checkpoint].iter().enumerate() {
                if row.route.kind == "compacted"
                    || row.route.message.as_ref().is_some_and(|message| {
                        !(message.human()
                            || message
                                .uuid
                                .as_deref()
                                .is_some_and(|id| needed.contains(id))
                            || message.kind == "assistant" && message.usage.is_some())
                    })
                {
                    retained[index] = false;
                    truncated_audit = true;
                }
            }
        } else {
            reasons.push("retained_subagent_without_complete_checkpoint".into());
        }
    }
    let original = proof(
        &rows,
        &vec![true; rows.len()],
        &HashSet::new(),
        &BTreeSet::new(),
    );
    let proposed = proof(&rows, &retained, &zero_rollbacks, &original.seen_users);
    let equivalent = original.prompt == proposed.prompt
        && original.users == proposed.users
        && original.usage == proposed.usage
        && original.lifetime == proposed.lifetime
        && original.queue == proposed.queue
        && original.approval == proposed.approval
        && original.last_context == proposed.last_context
        && original.checkpoints == proposed.checkpoints
        && original.seen_users == proposed.seen_users
        && (truncated_audit || original.visible == proposed.visible);
    if !equivalent {
        // An unfamiliar cross-boundary interaction remains readable and can be
        // retried after a later normalization implementation understands it.
        retained.fill(true);
        removed_snapshots = 0;
        truncated_audit = false;
        reasons.push("retained_unproven_projection_equivalence".into());
    }
    let zero_rollbacks = if equivalent {
        zero_rollbacks
    } else {
        HashSet::new()
    };
    for (index, row) in rows.iter().enumerate().filter(|(index, row)| {
        !retained[*index] && row.route.event.as_deref() != Some("approval_parent_history")
    }) {
        let bytes = read_row(&mut reader, row, cancelled)?;
        if crate::store::rollout::parse_rollout_line(
            std::str::from_utf8(&bytes).map_err(|_| invalid("invalid UTF-8 in removed record"))?,
        )
        .is_none()
        {
            return Err(invalid(format!(
                "invalid record at {} cannot be physically removed; source retained",
                rows[index].offset
            )));
        }
    }
    let verified = proof(&rows, &retained, &zero_rollbacks, &original.seen_users);

    // Pure read-only inspection for CAS externalization candidates among retained rows.
    let mut needs_cas_externalization = false;
    for (index, row) in rows.iter().enumerate() {
        check(cancelled)?;
        if !retained[index] {
            continue;
        }
        if row.len as usize >= options.cas_thresholds.min_line_bytes {
            let bytes = read_row(&mut reader, row, cancelled)?;
            if row_needs_cas_externalization(&bytes, options.cas_thresholds) {
                needs_cas_externalization = true;
                break;
            }
        }
    }

    // Pure read-only cold-segment split selection for Main conversations.
    let mut cold_archive_until = None;
    let mut cold_segment_raw_bytes = 0_u64;
    let mut archived_cold_records = 0_u64;
    if kind == MigrationKind::Main
        && options.min_cold_segment_bytes < u64::MAX
        && segments_dir_for_rollout(path).is_some()
    {
        let latest_retained_snapshot = rows
            .iter()
            .enumerate()
            .rev()
            .find(|(idx, r)| retained[*idx] && snapshot(r))
            .map(|(idx, _)| idx);
        let any_prior_approval_events = |anchor: usize| {
            rows[..anchor].iter().enumerate().any(|(idx, r)| {
                retained[idx]
                    && (snapshot(r)
                        || matches!(
                            r.route.event.as_deref(),
                            Some(
                                "approval_message_admitted"
                                    | "approval_manual_action"
                                    | "approval_review"
                            )
                        ))
            })
        };

        let candidate_anchor = rows
            .iter()
            .enumerate()
            .rev()
            .find(|(idx, r)| {
                *idx > 1
                    && retained[*idx]
                    && r.route.kind == "compacted"
                    && r.route.replacement.is_some()
                    && (latest_retained_snapshot.is_some_and(|snap| snap >= *idx)
                        || !any_prior_approval_events(*idx))
                    && !rows[*idx + 1..].iter().enumerate().any(|(rel, after)| {
                        let abs = *idx + 1 + rel;
                        retained[abs]
                            && ((after.route.kind == "rollback" && !zero_rollbacks.contains(&abs))
                                || !known(&after.route.kind))
                    })
            })
            .map(|(idx, _)| idx);

        if let Some(anchor_idx) = candidate_anchor {
            // Ensure every post-anchor admission references a post-anchor message.
            let post_anchor_msg_ids: HashSet<&str> = rows[anchor_idx..]
                .iter()
                .enumerate()
                .filter(|(rel, _)| retained[anchor_idx + *rel])
                .filter_map(|(_, r)| r.route.message.as_ref()?.uuid.as_deref())
                .collect();
            let post_admissions_self_contained = admission_ids
                .iter()
                .filter(|(at, _)| **at > anchor_idx && retained[**at])
                .all(|(_, id)| post_anchor_msg_ids.contains(id.as_str()));

            if post_admissions_self_contained {
                let mut raw_bytes = 0_u64;
                let mut count = 0_u64;
                for (idx, r) in rows[1..anchor_idx].iter().enumerate() {
                    let abs = idx + 1;
                    if !retained[abs] {
                        continue;
                    }
                    if matches!(
                        r.route.event.as_deref(),
                        Some(MARKER) | Some(COLD_ANCHOR_EVENT)
                    ) {
                        continue;
                    }
                    // Validate every row before planning cold-segment movement so
                    // unknown/malformed pre-anchor payloads can never break splitting.
                    let row_bytes = read_row(&mut reader, r, cancelled)?;
                    let row_str = std::str::from_utf8(&row_bytes)
                        .map_err(|_| invalid("invalid UTF-8 in pre-anchor record"))?;
                    if crate::store::rollout::parse_rollout_line(row_str).is_none() {
                        return Err(invalid(format!(
                            "unparseable pre-anchor record at {}; source retained",
                            r.offset
                        )));
                    }
                    raw_bytes += r.len;
                    count += 1;
                }
                if count > 0 && raw_bytes >= options.min_cold_segment_bytes {
                    cold_archive_until = Some(anchor_idx);
                    cold_segment_raw_bytes = raw_bytes;
                    archived_cold_records = count;
                }
            }
        }
    }

    reasons.sort();
    reasons.dedup();
    let mut existing_epoch = None;
    let mut marker_needs_seen_users = false;
    if let Some(row) = rows
        .iter()
        .rev()
        .find(|row| row.route.event.as_deref() == Some(MARKER))
    {
        let marker: MarkerRow = serde_json::from_slice(&read_row(&mut reader, row, cancelled)?)
            .map_err(|error| invalid(format!("invalid migration marker: {error}")))?;
        if marker.payload.version > VERSION {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rollout uses a newer normalization version",
            ));
        }
        if marker.payload.version == VERSION {
            existing_epoch = Some(marker.payload.cursor_epoch);
        }
        marker_needs_seen_users = marker.payload.seen_user_message_ids.is_none();
        truncated_audit |= marker.payload.audit_truncated;
    }
    let existing_marker = existing_epoch.is_some();
    let changed = retained.iter().any(|keep| !keep)
        || !zero_rollbacks.is_empty()
        || !existing_marker
        || marker_needs_seen_users
        || needs_cas_externalization
        || cold_archive_until.is_some();
    let epoch = if changed {
        uuid::Uuid::new_v4().to_string()
    } else {
        existing_epoch.unwrap_or_default()
    };
    let fully_normalized = reasons
        .iter()
        .all(|reason| reason == "retained_approval_audit_anchor");

    let approx_marker_len = if changed {
        serde_json::to_vec(&serde_json::json!({
            "kind": "event",
            "event": MARKER,
            "payload": {
                "version": VERSION,
                "cursorEpoch": &epoch,
                "auditTruncated": truncated_audit,
                "fullyNormalized": fully_normalized,
                "retainedReasons": &reasons,
                "sourceRevision": &source,
                "seenUserMessageIds": &original.seen_users,
            }
        }))
        .map(|b| b.len() as u64 + 1)
        .unwrap_or(256)
    } else {
        0
    };

    let hot_start = cold_archive_until.unwrap_or(1);
    let before_bytes = source.length;
    let after_bytes = if changed {
        let header_len = rows.first().filter(|_| retained[0]).map_or(0, |r| r.len);
        let tail_len = rows
            .iter()
            .enumerate()
            .skip(hot_start)
            .filter(|(index, row)| {
                retained[*index]
                    && !matches!(
                        row.route.event.as_deref(),
                        Some(MARKER) | Some(COLD_ANCHOR_EVENT)
                    )
            })
            .map(|(index, row)| {
                if zero_rollbacks.contains(&index) {
                    b"{\"kind\":\"rollback\",\"numTurns\":0}\n".len() as u64
                } else {
                    row.len
                }
            })
            .sum::<u64>();
        header_len + tail_len + approx_marker_len
    } else {
        before_bytes
    };

    if revision(path, cancelled)? != source {
        return Err(conflict("rollout changed while migration was planned"));
    }
    let removed_records = retained.iter().filter(|keep| !**keep).count() as u64;
    let existing_segments = segments_dir_for_rollout(path)
        .and_then(|dir| read_manifest(&dir).ok().flatten())
        .map_or(0, |m| m.segments.len() as u32);
    let planned_segment_count = existing_segments + u32::from(cold_archive_until.is_some());

    Ok(MigrationPlan {
        report: MigrationReport {
            status: if changed {
                MigrationStatus::Preview
            } else {
                MigrationStatus::Unchanged
            },
            source_revision: source,
            target_version: VERSION,
            cursor_epoch: epoch,
            before_bytes,
            after_bytes,
            removed_approval_snapshots: removed_snapshots,
            removed_rollback_records: zero_rollbacks.len() as u64,
            removed_records,
            truncated_audit,
            fully_normalized,
            retained_reasons: reasons,
            needs_index_refresh: pending(path)?,
            archived_cold_records,
            cold_segment_count: planned_segment_count,
            cold_segment_raw_bytes,
            cold_segment_stored_bytes: 0,
            cas_externalized_bytes: 0,
        },
        path: path.to_path_buf(),
        rows,
        retained,
        zero_rollbacks,
        cold_archive_until,
        needs_cas_externalization,
        seen_users: original.seen_users.clone(),
        options,
        proof: verified,
        kind,
    })
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Journal {
    version: u32,
    source: SourceRevision,
    output_sha256: String,
    output_length: u64,
    temporary_file: String,
    cursor_epoch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    staged_segment_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    staged_manifest_tmp: Option<String>,
}

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = fs::remove_file(&self.0);
        }
    }
}
impl Scratch {
    fn keep(mut self) {
        self.0.clear();
    }
}

/// Guard cleaning up staged cold-segment artifacts if migration aborts prior to
/// atomic hot rollout rename.
struct StagedColdSegmentGuard {
    segments_dir: PathBuf,
    created_thread_dir: bool,
    created_root_segments_dir: bool,
    segment_file_path: PathBuf,
    manifest_tmp_path: PathBuf,
    committed: bool,
}

impl Drop for StagedColdSegmentGuard {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let _ = fs::remove_file(&self.manifest_tmp_path);
        let _ = fs::remove_file(&self.segment_file_path);
        if self.created_thread_dir {
            let _ = fs::remove_dir(&self.segments_dir);
        }
        if self.created_root_segments_dir {
            if let Some(root_seg) = self.segments_dir.parent() {
                let _ = fs::remove_dir(root_seg);
            }
        }
    }
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(windows)]
    let file = {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
        };
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?
    };
    #[cfg(not(windows))]
    let file = File::open(path)?;
    file.sync_all()
}

fn load_journal(path: &Path) -> io::Result<Option<Journal>> {
    match File::open(sidecar(path, ".migration.pending")) {
        Ok(file) => {
            let journal: Journal = serde_json::from_reader(file.take(1024 * 1024))
                .map_err(|error| invalid(format!("invalid migration journal: {error}")))?;
            if !matches!(journal.version, 1..=VERSION) {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "migration journal has an unsupported version",
                ));
            }
            Ok(Some(journal))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// A pending published transaction requires index refresh; a prepared transaction
/// whose source is unchanged can be abandoned under the maintenance lease.
pub fn pending(path: &Path) -> io::Result<bool> {
    Ok(load_journal(path)?.is_some())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryState {
    None,
    PreparedAbandoned,
    NeedsIndexRefresh,
}

/// Reconcile an interrupted publication while the caller holds the maintenance
/// and inactive writer leases. Published bytes are never rolled back.
pub fn recover(path: &Path, cancelled: &AtomicBool) -> io::Result<RecoveryState> {
    let Some(journal) = load_journal(path)? else {
        return Ok(RecoveryState::None);
    };
    let current = revision(path, cancelled)?;
    if current.sha256 == journal.output_sha256 && current.length == journal.output_length {
        return Ok(RecoveryState::NeedsIndexRefresh);
    }
    recover_prepared(path, cancelled)?;
    Ok(RecoveryState::PreparedAbandoned)
}

/// Complete the derived-index half of a published migration. The store calls
/// this only after rebuilding header, turn, and profile indexes for the new epoch.
pub fn acknowledge(path: &Path) -> io::Result<()> {
    let Some(journal) = load_journal(path)? else {
        return Ok(());
    };
    let current = revision(path, &AtomicBool::new(false))?;
    if current.sha256 != journal.output_sha256 || current.length != journal.output_length {
        return Err(conflict(
            "migration journal does not describe the published rollout",
        ));
    }
    fs::remove_file(sidecar(path, ".migration.pending"))?;
    sync_directory(parent(path)?)
}

fn recover_prepared(path: &Path, cancelled: &AtomicBool) -> io::Result<()> {
    let Some(journal) = load_journal(path)? else {
        return Ok(());
    };
    let current = revision(path, cancelled)?;
    if current.sha256 == journal.output_sha256 && current.length == journal.output_length {
        return Err(conflict(
            "migration was published; refresh indexes and acknowledge before another migration",
        ));
    }
    if current != journal.source {
        return Err(conflict(
            "migration journal source revision no longer matches",
        ));
    }
    let temporary = Path::new(&journal.temporary_file);
    if temporary.components().count() != 1
        || !journal.temporary_file.starts_with(".rollout-migration-")
    {
        return Err(invalid(
            "migration journal temporary file is outside its transaction directory",
        ));
    }
    match fs::remove_file(parent(path)?.join(temporary)) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    if let Some(seg_dir) = segments_dir_for_rollout(path) {
        if let Some(seg_name) = &journal.staged_segment_file {
            if Path::new(seg_name).components().count() == 1 {
                let _ = fs::remove_file(seg_dir.join(seg_name));
            }
        }
        if let Some(manifest_tmp) = &journal.staged_manifest_tmp {
            if Path::new(manifest_tmp).components().count() == 1 {
                let _ = fs::remove_file(seg_dir.join(manifest_tmp));
            }
        }
        let _ = fs::remove_dir(&seg_dir);
        if let Some(root_seg) = seg_dir.parent() {
            let _ = fs::remove_dir(root_seg);
        }
    }
    fs::remove_file(sidecar(path, ".migration.pending"))?;
    sync_directory(parent(path)?)
}

fn append_cold_anchor_entry(
    line_bytes: &[u8],
    typed_usage_ids: &HashSet<&str>,
    repl_used: &mut bool,
    entries: &mut Vec<ColdAnchorEntry>,
) -> io::Result<()> {
    let line_str = std::str::from_utf8(line_bytes)
        .map_err(|_| invalid("non-UTF-8 row in cold segment staging"))?
        .trim_end_matches(['\r', '\n']);
    let Some(item) = crate::store::rollout::parse_rollout_line(line_str) else {
        return Err(invalid("unparseable rollout row in cold segment staging"));
    };
    if !*repl_used && crate::tools::builtins::repl::rollout_item_used_repl(&item) {
        *repl_used = true;
    }
    match &item {
        RolloutItem::Compacted(compacted) => {
            let source_ids = compacted.source_message_ids.as_ref().map(|ids| {
                ids.iter()
                    .map(|s| String::from_utf16_lossy(s.as_utf16()))
                    .collect()
            });
            let has_qa_in_repl = compacted.replacement_history.as_ref().is_some_and(|msgs| {
                msgs.iter()
                    .any(|m| matches!(m, Message::User(u) if u.question_answer.is_some()))
            });
            if has_qa_in_repl {
                // Retain stripped control compaction without approvalParentHistory
                // when replacementHistory itself holds a typed questionAnswer.
                let mut slim = compacted.clone();
                slim.approval_parent_history = None;
                let line =
                    crate::store::rollout::serialize_rollout_item(&RolloutItem::Compacted(slim));
                entries.push(ColdAnchorEntry::Control { line });
            } else {
                let replacement_ids = compacted.replacement_history.as_ref().map(|msgs| {
                    msgs.iter()
                        .map(|m| match m {
                            Message::User(u) => String::from_utf16_lossy(u.uuid.as_utf16()),
                            Message::Assistant(a) => String::from_utf16_lossy(a.uuid.as_utf16()),
                            Message::ToolResult(t) => String::from_utf16_lossy(t.uuid.as_utf16()),
                            Message::System(s) => String::from_utf16_lossy(s.uuid.as_utf16()),
                            Message::CompactBoundary(c) => {
                                String::from_utf16_lossy(c.uuid.as_utf16())
                            }
                        })
                        .collect()
                });
                entries.push(ColdAnchorEntry::Compacted {
                    replaced_range: Some(compacted.replaced_range),
                    source_ids,
                    replacement_ids,
                });
            }
        }
        RolloutItem::Message { message } => match message {
            Message::User(user) if user.question_answer.is_some() => {
                entries.push(ColdAnchorEntry::Control {
                    line: line_str.to_string(),
                });
            }
            Message::User(user) => {
                use crate::store::history_rewind::{
                    has_legacy_steer_marker, is_additional_context_only_user_message,
                };
                let meta =
                    user.is_meta == Some(true) || is_additional_context_only_user_message(user);
                let steer = has_legacy_steer_marker(user);
                entries.push(ColdAnchorEntry::Message {
                    id: String::from_utf16_lossy(user.uuid.as_utf16()),
                    kind: ArchivedStubKind::User,
                    meta,
                    steer,
                });
            }
            Message::ToolResult(tr) => {
                entries.push(ColdAnchorEntry::Message {
                    id: String::from_utf16_lossy(tr.uuid.as_utf16()),
                    kind: ArchivedStubKind::ToolResult,
                    meta: false,
                    steer: false,
                });
            }
            Message::CompactBoundary(cb) => {
                entries.push(ColdAnchorEntry::Message {
                    id: String::from_utf16_lossy(cb.uuid.as_utf16()),
                    kind: ArchivedStubKind::Separator,
                    meta: false,
                    steer: false,
                });
            }
            Message::System(sys)
                if sys.subtype == crate::schemas::message::SystemSubtype::UserDisplay =>
            {
                entries.push(ColdAnchorEntry::Control {
                    line: line_str.to_string(),
                });
            }
            Message::System(sys) => {
                entries.push(ColdAnchorEntry::Message {
                    id: String::from_utf16_lossy(sys.uuid.as_utf16()),
                    kind: ArchivedStubKind::Separator,
                    meta: false,
                    steer: false,
                });
            }
            Message::Assistant(asst) => {
                let id_utf8 = String::from_utf16_lossy(asst.uuid.as_utf16());
                if asst.usage.is_some() && !typed_usage_ids.contains(id_utf8.as_str()) {
                    let mut stub = asst.clone();
                    stub.content.clear();
                    let line =
                        crate::store::rollout::serialize_rollout_item(&RolloutItem::Message {
                            message: Message::Assistant(stub),
                        });
                    entries.push(ColdAnchorEntry::Control { line });
                } else {
                    entries.push(ColdAnchorEntry::Message {
                        id: id_utf8,
                        kind: ArchivedStubKind::ToolResult,
                        meta: false,
                        steer: false,
                    });
                }
            }
        },
        RolloutItem::Rollback(_) => {}
        RolloutItem::Event(ev)
            if matches!(
                ev.event.try_to_utf8().ok().as_deref(),
                Some(
                    "approval_parent_history"
                        | "approval_message_admitted"
                        | "approval_manual_action"
                        | "approval_review"
                        | "tool_lifecycle"
                        | "tool_result_output"
                        | MARKER
                        | COLD_ANCHOR_EVENT
                )
            ) => {}
        _ => {
            entries.push(ColdAnchorEntry::Control {
                line: line_str.to_string(),
            });
        }
    }
    Ok(())
}

/// Publish a plan while the store holds maintenance, parent lifecycle, and writer
/// leases. Cancellation is observed until rename; after publication durability is drained.
pub(crate) fn apply_under_lease(
    path: &Path,
    plan: &MigrationPlan,
    cancelled: &AtomicBool,
) -> io::Result<MigrationReport> {
    apply_with_commit_guard(path, plan, cancelled, || Ok(()))
}

/// Test hook exposing `before_commit` failure/cancellation injection right after
/// staging cold segments, CAS blobs, temporary rollout, and `.migration.pending`.
pub fn apply_with_commit_guard_for_test(
    path: &Path,
    plan: &MigrationPlan,
    cancelled: &AtomicBool,
    before_commit: impl FnOnce() -> io::Result<()>,
) -> io::Result<MigrationReport> {
    apply_with_commit_guard(path, plan, cancelled, before_commit)
}

fn apply_with_commit_guard(
    path: &Path,
    plan: &MigrationPlan,
    cancelled: &AtomicBool,
    before_commit: impl FnOnce() -> io::Result<()>,
) -> io::Result<MigrationReport> {
    if path != plan.path {
        return Err(invalid("migration plan belongs to another path"));
    }
    if path.extension().is_some_and(|extension| extension == "zst") {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "materialize the compressed rollout under its writer lease before migration",
        ));
    }
    recover_prepared(path, cancelled)?;
    if revision(path, cancelled)? != plan.report.source_revision {
        return Err(conflict("migration source revision changed; preview again"));
    }
    if plan.report.status == MigrationStatus::Unchanged {
        return Ok(plan.report.clone());
    }

    let config_root = config_root_for_rollout(path);
    let directory = parent(path)?;
    let mut input = File::open(path)?;
    let input_modified = input.metadata()?.modified()?;
    let input_permissions = fs::metadata(path)?.permissions();

    let typed_usage_ids: HashSet<&str> = plan
        .rows
        .iter()
        .filter(|row| row.route.kind == "usage_ledger")
        .filter_map(|row| row.route.assistant_id.as_deref())
        .collect();

    let mut cas_externalized_bytes = 0_u64;
    let mut did_cas_rewrite = false;
    let mut all_cas_refs = BTreeSet::new();

    // Preserve any existing `cold_segment_anchor` if we are not creating a new
    // cold segment on this pass (or merge its entries if appending a new segment).
    let mut prior_anchor_payload: Option<ColdSegmentAnchorPayload> = None;
    for (idx, r) in plan.rows.iter().enumerate() {
        if plan.retained[idx] && r.route.event.as_deref() == Some(COLD_ANCHOR_EVENT) {
            let bytes = read_row(&mut input, r, cancelled)?;
            if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if let Some(payload) = val.get("payload") {
                    if let Ok(parsed) =
                        serde_json::from_value::<ColdSegmentAnchorPayload>(payload.clone())
                    {
                        prior_anchor_payload = Some(parsed);
                    }
                }
            }
        }
    }

    // Helper reading a row and applying CAS externalization if eligible.
    let mut read_and_externalize = |index: usize,
                                    row: &Row|
     -> io::Result<(Vec<u8>, BTreeSet<String>)> {
        check(cancelled)?;
        if plan.zero_rollbacks.contains(&index) {
            return Ok((
                b"{\"kind\":\"rollback\",\"numTurns\":0}\n".to_vec(),
                BTreeSet::new(),
            ));
        }
        let mut raw = read_row(&mut input, row, cancelled)?;
        if !raw.ends_with(b"\n") {
            raw.push(b'\n');
        }
        if plan.needs_cas_externalization && raw.len() >= plan.options.cas_thresholds.min_line_bytes
        {
            let ext = externalize_rollout_line_in(&raw, &config_root, plan.options.cas_thresholds)?;
            if let Some(rewritten) = ext.rewritten {
                did_cas_rewrite = true;
                cas_externalized_bytes += ext.externalized_raw_bytes;
                all_cas_refs.extend(ext.asset_refs.iter().cloned());
                return Ok((rewritten, ext.asset_refs));
            }
            all_cas_refs.extend(ext.asset_refs.iter().cloned());
            return Ok((raw, ext.asset_refs));
        }
        Ok((raw, BTreeSet::new()))
    };

    // 1. Stage optional cold segment under `sessions/.segments/<threadId>/`
    //    WITHOUT overwriting an existing `manifest.json` until commit barrier passes.
    let mut staged_cold_guard: Option<StagedColdSegmentGuard> = None;
    let mut staged_manifest: Option<ColdSegmentsManifest> = None;
    let mut cold_anchor_line: Option<Vec<u8>> = None;
    let mut archived_cold_records = 0_u64;
    let mut cold_segment_raw_bytes = 0_u64;
    let mut cold_segment_stored_bytes = 0_u64;

    if let Some(anchor_idx) = plan.cold_archive_until {
        let seg_dir = segments_dir_for_rollout(path)
            .ok_or_else(|| invalid("cannot resolve cold segment directory for main rollout"))?;
        let thread_id = thread_id_from_rollout_path(path)
            .ok_or_else(|| invalid("cannot resolve threadId for cold segment"))?;
        let root_seg_dir = seg_dir
            .parent()
            .ok_or_else(|| invalid("missing .segments parent directory"))?;
        let created_root = !root_seg_dir.exists();
        let created_thread = !seg_dir.exists();
        crate::fs::private_permissions::create_private_dir_all(&seg_dir)?;

        let existing_manifest = read_manifest(&seg_dir)?;
        let mut prefix_hasher = Sha256::new();
        if let Some(existing) = &existing_manifest {
            let mut sink = io::sink();
            for entry in &existing.segments {
                stream_verified_segment(&seg_dir, entry, &mut prefix_hasher, &mut sink, cancelled)?;
            }
        }

        let mut seg_plain = Vec::new();
        let mut seg_cas_refs = BTreeSet::new();
        let mut anchor_repl_used = prior_anchor_payload.as_ref().is_some_and(|p| p.repl_used);
        let mut anchor_entries = prior_anchor_payload
            .as_ref()
            .map_or_else(Vec::new, |p| p.entries.clone());

        for idx in 1..anchor_idx {
            if !plan.retained[idx] {
                continue;
            }
            let row = &plan.rows[idx];
            if matches!(
                row.route.event.as_deref(),
                Some(MARKER) | Some(COLD_ANCHOR_EVENT)
            ) {
                continue;
            }
            let (row_bytes, refs) = read_and_externalize(idx, row)?;
            append_cold_anchor_entry(
                &row_bytes,
                &typed_usage_ids,
                &mut anchor_repl_used,
                &mut anchor_entries,
            )?;
            seg_plain.extend_from_slice(&row_bytes);
            seg_cas_refs.extend(refs);
            archived_cold_records += 1;
        }

        cold_segment_raw_bytes = seg_plain.len() as u64;
        let content_sha256 = sha256_hex(&seg_plain);
        let mut next_prefix_hasher = prefix_hasher.clone();
        next_prefix_hasher.update(&seg_plain);
        let prefix_sha256 = hex(next_prefix_hasher.finalize());

        let prev_segments = existing_manifest
            .as_ref()
            .map_or_else(Vec::new, |m| m.segments.clone());
        let next_seq = prev_segments.last().map_or(1, |s| s.seq + 1);
        let first_ordinal = existing_manifest.as_ref().map_or(1, |m| m.total_lines + 1);
        let logical_byte_offset = existing_manifest
            .as_ref()
            .map_or(0, |m| m.total_logical_bytes);

        let seg_file_name = format!("seg-{next_seq:06}-{}.jsonl.zst", &content_sha256[..16]);
        let seg_final_path = seg_dir.join(&seg_file_name);
        let seg_tmp_path = seg_dir.join(format!(".{seg_file_name}.tmp.{}", uuid::Uuid::new_v4()));
        let manifest_tmp_name = format!(".manifest-{}.tmp", uuid::Uuid::new_v4());
        let manifest_tmp_path = seg_dir.join(&manifest_tmp_name);

        // Register rollback guard BEFORE creating final segment file.
        let guard = StagedColdSegmentGuard {
            segments_dir: seg_dir.clone(),
            created_thread_dir: created_thread,
            created_root_segments_dir: created_root,
            segment_file_path: seg_final_path.clone(),
            manifest_tmp_path: manifest_tmp_path.clone(),
            committed: false,
        };
        staged_cold_guard = Some(guard);

        let compressed = zstd::stream::encode_all(&seg_plain[..], ZSTD_COLD_SEGMENT_LEVEL)?;
        cold_segment_stored_bytes = compressed.len() as u64;
        {
            let mut seg_tmp = crate::fs::private_permissions::private_std_open_options()
                .write(true)
                .create_new(true)
                .open(&seg_tmp_path)?;
            seg_tmp.write_all(&compressed)?;
            seg_tmp.sync_all()?;
        }
        fs::rename(&seg_tmp_path, &seg_final_path)?;

        let new_entry = ColdSegmentEntry {
            seq: next_seq,
            file_name: seg_file_name,
            codec: "zstd".to_string(),
            first_ordinal,
            line_count: archived_cold_records,
            logical_byte_offset,
            logical_byte_len: cold_segment_raw_bytes,
            prefix_sha256: prefix_sha256.clone(),
            content_sha256,
            stored_bytes: cold_segment_stored_bytes,
            cas_refs: seg_cas_refs.into_iter().collect(),
        };

        // Immediately re-read and verify the written zstd segment before continuing.
        let mut verify_hasher = prefix_hasher;
        let mut sink = io::sink();
        stream_verified_segment(
            &seg_dir,
            &new_entry,
            &mut verify_hasher,
            &mut sink,
            cancelled,
        )?;

        let mut segments = prev_segments;
        segments.push(new_entry);
        let total_lines: u64 = segments.iter().map(|s| s.line_count).sum();
        let total_logical_bytes: u64 = segments.iter().map(|s| s.logical_byte_len).sum();
        let total_stored_bytes: u64 = segments.iter().map(|s| s.stored_bytes).sum();

        let manifest = ColdSegmentsManifest {
            version: COLD_MANIFEST_VERSION,
            thread_id: thread_id.clone(),
            cursor_epoch: plan.report.cursor_epoch.clone(),
            total_lines,
            total_logical_bytes,
            total_stored_bytes,
            cumulative_sha256: prefix_sha256,
            segments,
        };
        verify_manifest_segments(&seg_dir, &manifest, cancelled)?;

        let mut manifest_bytes =
            serde_json::to_vec_pretty(&manifest).map_err(|e| invalid(e.to_string()))?;
        manifest_bytes.push(b'\n');
        let manifest_sha256 = sha256_hex(&manifest_bytes);
        {
            let mut mf = crate::fs::private_permissions::private_std_open_options()
                .write(true)
                .create_new(true)
                .open(&manifest_tmp_path)?;
            mf.write_all(&manifest_bytes)?;
            mf.sync_all()?;
        }

        let anchor_payload = ColdSegmentAnchorPayload {
            version: COLD_MANIFEST_VERSION,
            thread_id,
            manifest_sha256,
            segment_count: manifest.segments.len() as u32,
            archived_records: manifest.total_lines,
            total_logical_bytes: manifest.total_logical_bytes,
            repl_used: anchor_repl_used,
            entries: anchor_entries,
        };
        let mut anchor_bytes = serde_json::to_vec(&serde_json::json!({
            "kind": "event",
            "event": COLD_ANCHOR_EVENT,
            "payload": anchor_payload,
        }))
        .map_err(|e| invalid(e.to_string()))?;
        anchor_bytes.push(b'\n');

        staged_manifest = Some(manifest);
        cold_anchor_line = Some(anchor_bytes);
    } else if let Some(prior) = prior_anchor_payload {
        let mut anchor_bytes = serde_json::to_vec(&serde_json::json!({
            "kind": "event",
            "event": COLD_ANCHOR_EVENT,
            "payload": prior,
        }))
        .map_err(|e| invalid(e.to_string()))?;
        anchor_bytes.push(b'\n');
        cold_anchor_line = Some(anchor_bytes);
    }

    // 2. Stage the hot rollout file `.rollout-migration-<uuid>.tmp`.
    let temporary_name = format!(".rollout-migration-{}.tmp", uuid::Uuid::new_v4());
    let temporary = Scratch(directory.join(&temporary_name));
    let mut output = crate::fs::private_permissions::private_std_open_options()
        .write(true)
        .create_new(true)
        .open(&temporary.0)?;
    output.set_permissions(input_permissions)?;

    let mut output_hash = Sha256::new();
    let mut output_length = 0_u64;
    let mut write_chunk = |out: &mut File, bytes: &[u8]| -> io::Result<()> {
        out.write_all(bytes)?;
        output_hash.update(bytes);
        output_length += bytes.len() as u64;
        Ok(())
    };

    // Write Line 0 (`session_meta` for Main, or row 0 for Subagent when not archiving).
    if let Some(first_row) = plan.rows.first() {
        if plan.retained[0] {
            let (first_bytes, _) = read_and_externalize(0, first_row)?;
            write_chunk(&mut output, &first_bytes)?;
        }
    }

    // Write Line 1 (`cold_segment_anchor`) if cold segments exist.
    if let Some(anchor_bytes) = &cold_anchor_line {
        write_chunk(&mut output, anchor_bytes)?;
    }

    // Write hot retained rows (`anchor_idx..end`, or `1..end` if not splitting cold segments).
    let hot_start = plan.cold_archive_until.unwrap_or(1);
    for index in hot_start..plan.rows.len() {
        check(cancelled)?;
        if !plan.retained[index] {
            continue;
        }
        let row = &plan.rows[index];
        if matches!(
            row.route.event.as_deref(),
            Some(MARKER) | Some(COLD_ANCHOR_EVENT)
        ) {
            // Superseded by the fresh `cold_segment_anchor` and trailing v2 `MARKER`.
            continue;
        }
        let (row_bytes, _) = read_and_externalize(index, row)?;
        write_chunk(&mut output, &row_bytes)?;
    }

    let final_segment_count = staged_manifest
        .as_ref()
        .map(|m| m.segments.len() as u32)
        .unwrap_or(plan.report.cold_segment_count);
    let mut marker_bytes = serde_json::to_vec(&serde_json::json!({
        "kind": "event",
        "event": MARKER,
        "payload": {
            "version": VERSION,
            "cursorEpoch": &plan.report.cursor_epoch,
            "auditTruncated": plan.report.truncated_audit,
            "fullyNormalized": plan.report.fully_normalized,
            "retainedReasons": &plan.report.retained_reasons,
            "sourceRevision": &plan.report.source_revision,
            "seenUserMessageIds": &plan.seen_users,
            "coldSegmentCount": final_segment_count,
            "archivedColdRecords": archived_cold_records,
            "casExternalizedBytes": cas_externalized_bytes,
            "casRefCount": all_cas_refs.len(),
        }
    }))
    .map_err(|error| invalid(error.to_string()))?;
    marker_bytes.push(b'\n');
    write_chunk(&mut output, &marker_bytes)?;

    output.set_times(fs::FileTimes::new().set_modified(input_modified))?;
    output.sync_all()?;

    // 3. Pre-commit structural & projection equivalence verification.
    let staged_hot_rows = scan(File::open(&temporary.0)?, cancelled)?;
    if !did_cas_rewrite && staged_manifest.is_none() && cold_anchor_line.is_none() {
        let staged_proof = proof(
            &staged_hot_rows,
            &vec![true; staged_hot_rows.len()],
            &HashSet::new(),
            &BTreeSet::new(),
        );
        if staged_proof != plan.proof {
            return Err(invalid(
                "staged migration failed projection equivalence validation; source retained",
            ));
        }
    } else {
        // Build a seekable logical concatenation `[Staged Hot Line 0] + [Staged Cold Segments] + [Staged Hot Tail]`
        // and verify structural & conversational equivalence before publishing.
        let mut combined = tempfile::tempfile()?;
        let mut hot_reader = BufReader::new(File::open(&temporary.0)?);
        let mut first_line = Vec::new();
        hot_reader.read_until(b'\n', &mut first_line)?;
        combined.write_all(&first_line)?;

        if let (Some(guard), Some(manifest)) = (&staged_cold_guard, &staged_manifest) {
            let mut prefix_hasher = Sha256::new();
            for entry in &manifest.segments {
                stream_verified_segment(
                    &guard.segments_dir,
                    entry,
                    &mut prefix_hasher,
                    &mut combined,
                    cancelled,
                )?;
            }
        } else if let Some(seg_dir) = segments_dir_for_rollout(path) {
            if let Some(manifest) = read_manifest(&seg_dir)? {
                let mut prefix_hasher = Sha256::new();
                for entry in &manifest.segments {
                    stream_verified_segment(
                        &seg_dir,
                        entry,
                        &mut prefix_hasher,
                        &mut combined,
                        cancelled,
                    )?;
                }
            }
        }
        io::copy(&mut hot_reader, &mut combined)?;
        combined.seek(SeekFrom::Start(0))?;

        let logical_rows = scan(combined, cancelled)?;
        let logical_proof = proof(
            &logical_rows,
            &vec![true; logical_rows.len()],
            &HashSet::new(),
            &BTreeSet::new(),
        );
        let slots_match = logical_proof.prompt.len() == plan.proof.prompt.len()
            && logical_proof
                .prompt
                .iter()
                .zip(plan.proof.prompt.iter())
                .all(|(a, b)| a.id == b.id && a.human == b.human && a.typed == b.typed);
        let structurally_equivalent = slots_match
            && logical_proof.visible.len() == plan.proof.visible.len()
            && logical_proof.users == plan.proof.users
            && logical_proof.seen_users == plan.proof.seen_users
            && logical_proof.usage == plan.proof.usage
            && logical_proof.lifetime == plan.proof.lifetime
            && logical_proof.queue == plan.proof.queue
            && logical_proof.last_context == plan.proof.last_context
            && logical_proof.checkpoints == plan.proof.checkpoints;
        if !structurally_equivalent {
            return Err(invalid(
                "staged v2 migration failed logical projection equivalence validation; source retained",
            ));
        }
    }

    // 4. Write crash-recovery `.migration.pending` journal and run `before_commit`.
    let staged_segment_file = staged_cold_guard.as_ref().and_then(|g| {
        g.segment_file_path
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::to_string)
    });
    let staged_manifest_tmp = staged_cold_guard.as_ref().and_then(|g| {
        g.manifest_tmp_path
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::to_string)
    });

    let journal = Journal {
        version: VERSION,
        source: plan.report.source_revision.clone(),
        output_sha256: hex(output_hash.finalize()),
        output_length,
        temporary_file: temporary_name,
        cursor_epoch: plan.report.cursor_epoch.clone(),
        staged_segment_file,
        staged_manifest_tmp,
    };
    let pending_path = sidecar(path, ".migration.pending");
    let journal_candidate = Scratch(directory.join(format!(
        ".rollout-migration-{}.journal",
        uuid::Uuid::new_v4()
    )));
    let mut pending_file = crate::fs::private_permissions::private_std_open_options()
        .write(true)
        .create_new(true)
        .open(&journal_candidate.0)?;
    serde_json::to_writer(&mut pending_file, &journal)
        .map_err(|error| invalid(error.to_string()))?;
    pending_file.write_all(b"\n")?;
    pending_file.sync_all()?;
    fs::hard_link(&journal_candidate.0, &pending_path)?;
    let pending_guard = Scratch(pending_path);
    sync_directory(directory)?;

    before_commit()?;
    check(cancelled)?;
    if revision(path, cancelled)? != plan.report.source_revision {
        return Err(conflict(
            "migration source changed before publication; source retained",
        ));
    }
    check(cancelled)?;

    // 5. Publish `manifest.json` (with backup rollback if hot rename fails) and
    //    atomically rename `.rollout-migration-*.tmp` -> `path`.
    let mut prev_manifest_backup: Option<(PathBuf, Vec<u8>)> = None;
    if let Some(guard) = &mut staged_cold_guard {
        let final_manifest_path = guard.segments_dir.join(COLD_MANIFEST_FILE);
        if final_manifest_path.exists() {
            prev_manifest_backup =
                Some((final_manifest_path.clone(), fs::read(&final_manifest_path)?));
        }
        fs::rename(&guard.manifest_tmp_path, &final_manifest_path)?;
        sync_directory(&guard.segments_dir)?;
    }

    if let Err(rename_err) = fs::rename(&temporary.0, path) {
        if let Some((mf_path, old_bytes)) = prev_manifest_backup {
            let _ = fs::write(&mf_path, old_bytes);
        } else if let Some(guard) = &staged_cold_guard {
            let _ = fs::remove_file(guard.segments_dir.join(COLD_MANIFEST_FILE));
        }
        return Err(rename_err);
    }

    if let Some(mut guard) = staged_cold_guard {
        guard.committed = true;
    }
    // Once rename succeeds the journal must survive every later error, including
    // directory-sync failure, so a restarted store can rebuild its derived indexes.
    pending_guard.keep();
    sync_directory(directory)?;

    let mut report = plan.report.clone();
    report.status = MigrationStatus::Applied;
    report.after_bytes = output_length;
    report.needs_index_refresh = true;
    report.archived_cold_records = archived_cold_records;
    report.cold_segment_count = final_segment_count;
    report.cold_segment_raw_bytes = cold_segment_raw_bytes;
    report.cold_segment_stored_bytes = cold_segment_stored_bytes;
    report.cas_externalized_bytes = cas_externalized_bytes;
    Ok(report)
}

/// Standalone apply acquires the same atomically stamped writer sidecar used by
/// session writers. Sub-agent owners must instead use the store's parent lease.
pub fn apply(
    path: &Path,
    plan: &MigrationPlan,
    cancelled: &AtomicBool,
) -> io::Result<MigrationReport> {
    check(cancelled)?;
    if plan.kind == MigrationKind::Subagent {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "sub-agent migration requires the store's inactive parent writer lease",
        ));
    }
    let lock_path = sidecar(path, ".lock");
    let candidate = Scratch(sidecar(
        path,
        &format!(".migration-lock-{}", uuid::Uuid::new_v4()),
    ));
    let mut stamped = crate::fs::private_permissions::private_std_open_options()
        .write(true)
        .create_new(true)
        .open(&candidate.0)?;
    writeln!(stamped, "{}", std::process::id())?;
    stamped.sync_all()?;
    fs::hard_link(&candidate.0, &lock_path).map_err(|error| {
        if error.kind() == io::ErrorKind::AlreadyExists {
            conflict("rollout has an active writer or an unreconciled writer lease")
        } else {
            error
        }
    })?;
    let _lease = Scratch(lock_path);
    apply_under_lease(path, plan, cancelled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_or_cancellation_after_staging_and_journal_publication_retains_original() {
        let directory =
            std::env::temp_dir().join(format!("migration-publish-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&directory).unwrap();
        let source = directory.join("source.jsonl");
        let bytes = b"{\"kind\":\"session_meta\",\"schemaVersion\":3,\"meta\":{\"id\":\"source\",\"createdAt\":1,\"cwd\":\"/tmp\",\"model\":\"fixture\"}}\n";
        fs::write(&source, bytes).unwrap();
        let cancelled = AtomicBool::new(false);
        let plan = preview(&source, MigrationKind::Main, &cancelled).unwrap();
        let error = apply_with_commit_guard(&source, &plan, &cancelled, || {
            assert!(pending(&source)?);
            Err(io::Error::other("injected commit barrier failure"))
        })
        .unwrap_err();
        assert!(error.to_string().contains("injected commit barrier"));
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert!(!pending(&source).unwrap());
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 1);
        let error = apply_with_commit_guard(&source, &plan, &cancelled, || {
            assert!(pending(&source)?);
            cancelled.store(true, Ordering::Release);
            Ok(())
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert!(!pending(&source).unwrap());
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 1);
        fs::remove_dir_all(directory).unwrap();
    }
}
