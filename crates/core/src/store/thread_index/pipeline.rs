//! Complete-record projection batches with bounded producer backpressure.
use super::*;
use crate::runtime_values::{runtime_codec, runtime_json, RuntimeJson};
use sha2::Digest as _;
use std::io::Write;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::SyncSender,
    Arc,
};

pub(super) const BATCH_SOURCE_BYTES: u64 = 1024 * 1024;
pub(super) const BATCH_STEPS: usize = 256;
pub(super) const QUEUED_BATCHES: usize = 2;

pub(super) struct Step {
    pub offset: u64,
    pub len: u64,
    pub ordinal: i64,
    pub header: Option<scan::Header>,
    pub payload: Option<Payload>,
    pub summary: Option<RuntimeString>,
    pub control: Option<RuntimeJson>,
    /// A message record whose decoded form has no display item. The byte range
    /// still advances the checkpoint so one unprojectable record cannot wedge
    /// the whole history behind it.
    pub skip_item: bool,
    /// Whether this message is a real user-turn boundary candidate (excludes
    /// meta rows, question answers, additional-context-only rows, and legacy
    /// steered rows).
    pub boundary_candidate: bool,
    /// When a `user_display` system record carries explicit versioned
    /// `inputPresentation`, `(message_uuid, is_steer)` lets the index clear a
    /// provisionally marked boundary on a steered row.
    pub steer_attribution: Option<(String, bool)>,
    /// SHA-256 of this record's raw rollout line bytes (the complete durable
    /// line, before any display projection). History content is append-only and
    /// lines are newline-delimited, so the raw bytes identify the stored item
    /// exactly: an equal-length in-place rewrite changes this digest while a
    /// size/mtime watermark cannot see it. Records with no persisted bytes
    /// (undecodable, skipped) carry none and leave the revision unchanged.
    pub source_digest: Option<[u8; 32]>,
}

pub(super) enum Payload {
    Inline(io::Cursor<Vec<u8>>),
    Staged(std::fs::File),
}
impl Read for Payload {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Inline(reader) => reader.read(out),
            Self::Staged(reader) => reader.read(out),
        }
    }
}
impl Seek for Payload {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        match self {
            Self::Inline(reader) => reader.seek(position),
            Self::Staged(reader) => reader.seek(position),
        }
    }
}
pub(super) struct Batch {
    pub start: u64,
    pub end: u64,
    pub next_ordinal: i64,
    pub steps: Vec<Step>,
    pub source_read_us: u64,
    pub normalize_us: u64,
}
pub(super) enum ProjectionMessage {
    Batch(Batch),
    Complete(u64),
    Failed(io::Error),
}

struct CancelReader<R> {
    reader: R,
    cancelled: Arc<AtomicBool>,
}
impl<R: Read> Read for CancelReader<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "history projection cancelled",
            ));
        }
        self.reader.read(out)
    }
}

fn temp_bytes(bytes: &[u8]) -> io::Result<Payload> {
    if bytes.len() <= 64 * 1024 {
        return Ok(Payload::Inline(io::Cursor::new(bytes.to_vec())));
    }
    let mut file = tempfile::tempfile()?;
    file.write_all(bytes)?;
    file.rewind()?;
    Ok(Payload::Staged(file))
}
fn field(
    source: &mut std::fs::File,
    offset: u64,
    len: u64,
    path: &[&str],
    cancelled: &Arc<AtomicBool>,
) -> io::Result<Payload> {
    source.seek(SeekFrom::Start(offset))?;
    let reader = CancelReader {
        reader: Read::by_ref(source).take(len),
        cancelled: cancelled.clone(),
    };
    let (start, count) = scan::field_range(&mut BufReader::with_capacity(64 * 1024, reader), path)?;
    source.seek(SeekFrom::Start(offset + start))?;
    if count <= 64 * 1024 {
        let mut bytes = Vec::with_capacity(count as usize);
        CancelReader {
            reader: Read::by_ref(source).take(count),
            cancelled: cancelled.clone(),
        }
        .read_to_end(&mut bytes)?;
        return Ok(Payload::Inline(io::Cursor::new(bytes)));
    }
    let mut file = tempfile::tempfile()?;
    io::copy(
        &mut CancelReader {
            reader: Read::by_ref(source).take(count),
            cancelled: cancelled.clone(),
        },
        &mut file,
    )?;
    file.rewind()?;
    Ok(Payload::Staged(file))
}
pub(super) fn is_side_task_prefix_end_before(header: &scan::Header) -> bool {
    matches!(header.kind.as_str(), "checkpoint" | "turn_context")
        || matches!(
            header.event.as_deref(),
            Some("prediction_source" | "turn_goal_metadata")
        )
}

pub(super) fn is_side_task_prefix_end_inclusive(header: &scan::Header) -> bool {
    matches!(
        header.event.as_deref(),
        Some("side_task_boundary" | "approval_parent_history")
    )
}

fn prepare(
    source: &mut std::fs::File,
    offset: u64,
    len: u64,
    ordinal: i64,
    header: Option<scan::Header>,
    skip_prefix: &mut bool,
    cancelled: &Arc<AtomicBool>,
) -> io::Result<Step> {
    let mut step = Step {
        offset,
        len,
        ordinal,
        header,
        payload: None,
        summary: None,
        control: None,
        skip_item: false,
        boundary_candidate: false,
        steer_attribution: None,
        source_digest: None,
    };
    let Some(header) = step.header.as_ref() else {
        return Ok(step);
    };
    // The durable line is the identity of one history record. Hashing the raw
    // bytes here is O(line) with no JSON decode, and it is what makes a rewrite
    // that preserves file size visible to the revision token.
    source.seek(SeekFrom::Start(offset))?;
    let mut hasher = sha2::Sha256::new();
    let mut remaining = Read::by_ref(source).take(len);
    let mut buffer = [0u8; 64 * 1024];
    let mut read = 0u64;
    loop {
        let count = remaining.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
        read += count as u64;
    }
    if read != len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "rollout shrank during projection",
        ));
    }
    step.source_digest = Some(hasher.finalize().into());
    if header.kind == "session_meta" {
        *skip_prefix =
            header.meta.as_ref().and_then(|meta| meta.role.as_deref()) == Some("side_task");
        return Ok(step);
    }
    if *skip_prefix {
        if is_side_task_prefix_end_inclusive(header) {
            *skip_prefix = false;
            return Ok(step);
        }
        if is_side_task_prefix_end_before(header) {
            *skip_prefix = false;
        } else {
            step.skip_item = true;
            return Ok(step);
        }
    }
    if header.kind == "message"
        && header
            .message
            .as_ref()
            .and_then(|message| message.uuid.as_ref())
            .is_some()
    {
        step.payload = Some(if len > MAX_ITEMS_PAGE_BYTES {
            step.boundary_candidate = header.message.as_ref().is_some_and(|message| {
                message.kind.as_deref() == Some("user")
                    && message.is_meta != Some(true)
                    && message.question_answer.is_none()
            });
            let extracted = field(source, offset, len, &["message"], cancelled)?;
            maybe_bound_large_message_file(
                extracted,
                header.message.as_ref().and_then(|m| m.kind.as_deref()),
            )?
        } else {
            match load::record_raw(source, offset, len) {
                Ok(bytes) => {
                    let Some(item) = std::str::from_utf8(&bytes)
                        .ok()
                        .and_then(parse_rollout_line)
                    else {
                        // A record the canonical decoder does not recognize is
                        // skipped, never fatal: the byte range still advances.
                        tracing::warn!(offset, "skipping rollout message that does not decode");
                        step.skip_item = true;
                        return Ok(step);
                    };
                    let projected = project_thread_history(vec![item]);
                    let Some(message) = projected.history.first() else {
                        let uuid = header
                            .message
                            .as_ref()
                            .and_then(|m| m.uuid.as_deref())
                            .unwrap_or("?");
                        tracing::warn!(
                            offset,
                            uuid,
                            "skipping rollout message without a display projection"
                        );
                        step.skip_item = true;
                        return Ok(step);
                    };
                    match message {
                        crate::schemas::message::Message::User(user) => {
                            step.boundary_candidate =
                                crate::store::history_rewind::is_real_user_turn_candidate(
                                    user, None,
                                );
                        }
                        crate::schemas::message::Message::System(system) => {
                            if let Some((uuid, true, kind)) =
                                crate::store::history_rewind::parse_user_display_presentation(
                                    system,
                                )
                            {
                                if let Ok(uuid_utf8) = uuid.try_to_utf8() {
                                    step.steer_attribution = Some((
                                        uuid_utf8,
                                        kind == Some(
                                            crate::store::history_rewind::InputPresentationKind::Steer,
                                        ),
                                    ));
                                }
                            }
                        }
                        _ => {}
                    }
                    let mut json =
                        runtime_codec::encode_value(message).map_err(io::Error::other)?;
                    crate::store::thread_history::bound_message_for_index_storage(&mut json);
                    temp_bytes(
                        runtime_json::stringify(&json)
                            .try_to_utf8()
                            .map_err(io::Error::other)?
                            .as_bytes(),
                    )?
                }
                Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                    step.boundary_candidate = header.message.as_ref().is_some_and(|message| {
                        message.kind.as_deref() == Some("user")
                            && message.is_meta != Some(true)
                            && message.question_answer.is_none()
                    });
                    let extracted = field(source, offset, len, &["message"], cancelled)?;
                    maybe_bound_large_message_file(
                        extracted,
                        header.message.as_ref().and_then(|m| m.kind.as_deref()),
                    )?
                }
                Err(error) => return Err(error),
            }
        });
    } else if header.kind == "compacted" {
        source.seek(SeekFrom::Start(offset))?;
        let reader = CancelReader {
            reader: Read::by_ref(source).take(len),
            cancelled: cancelled.clone(),
        };
        match scan::compaction_info(&mut BufReader::with_capacity(64 * 1024, reader)) {
            Ok((summary, is_repair)) => {
                if is_repair {
                    step.skip_item = true;
                } else {
                    step.summary = Some(summary);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => return Err(error),
            Err(_) => {
                let bytes = load::record_raw(source, offset, len)?;
                let parsed = std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(parse_rollout_line);
                if let Some(RolloutItem::Compacted(compacted)) = parsed {
                    if compacted.is_history_repair() {
                        step.skip_item = true;
                    } else {
                        step.summary = Some(compacted.summary);
                    }
                } else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid rollout JSON",
                    ));
                }
            }
        }
    } else if header.event.as_deref() == Some("tool_result_output") {
        let extracted = field(source, offset, len, &["payload", "output"], cancelled)?;
        step.payload = Some(bound_tool_output_file(extracted)?);
    } else if header.kind == "turn_context"
        || matches!(
            header.event.as_deref(),
            Some(
                "turn_lifecycle"
                    | "turn_goal_metadata"
                    | "goal_submission_bound"
                    | "assistant_cwd"
                    | "agent_notification"
                    | "goal_completed"
                    | "file_change"
            )
        )
        || (header.event.as_deref() == Some("tool_lifecycle")
            && header
                .payload
                .as_ref()
                .and_then(|payload| payload.phase.as_deref())
                == Some("cancelled"))
    {
        let bytes = load::record_raw(source, offset, len)?;
        let item = std::str::from_utf8(&bytes)
            .ok()
            .and_then(parse_rollout_line)
            .ok_or_else(|| io::Error::other("invalid rollout metadata during projection"))?;
        step.control = Some(super::projection::normalize_control(item)?);
    }
    Ok(step)
}

fn produce(
    source: &mut std::fs::File,
    from: u64,
    end: u64,
    initial_ordinal: i64,
    mut skip_prefix: bool,
    sender: &SyncSender<ProjectionMessage>,
    cancelled: &Arc<AtomicBool>,
) -> io::Result<()> {
    let mut offset = from;
    let mut ordinal = initial_ordinal;
    let mut batch = Batch {
        start: from,
        end: from,
        next_ordinal: ordinal,
        steps: Vec::new(),
        source_read_us: 0,
        normalize_us: 0,
    };
    while offset < end {
        if cancelled.load(Ordering::Acquire) {
            return Ok(());
        }
        let read_started = std::time::Instant::now();
        source.seek(SeekFrom::Start(offset))?;
        let reader = CancelReader {
            reader: Read::by_ref(source).take(end - offset),
            cancelled: cancelled.clone(),
        };
        let mut reader = BufReader::with_capacity(64 * 1024, reader);
        let mut line = scan::Line::new(&mut reader);
        let header = scan::header(&mut line)?;
        line.finish()?;
        let len = line.len;
        let newline = line.newline;
        drop(reader);
        // A trailing partial record belongs to the next durable write boundary.
        if !newline {
            break;
        }
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "rollout shrank during projection",
            ));
        }
        batch.source_read_us += read_started.elapsed().as_micros() as u64;
        let normalize_started = std::time::Instant::now();
        let step = prepare(
            source,
            offset,
            len,
            ordinal,
            header,
            &mut skip_prefix,
            cancelled,
        )?;
        batch.normalize_us += normalize_started.elapsed().as_micros() as u64;
        offset = offset
            .checked_add(len)
            .ok_or_else(|| io::Error::other("history byte offset overflow"))?;
        ordinal += 1;
        batch.end = offset;
        batch.next_ordinal = ordinal;
        batch.steps.push(step);
        // The source-byte target is a batch target; a single record remains intact.
        if batch.end - batch.start >= BATCH_SOURCE_BYTES || batch.steps.len() >= BATCH_STEPS {
            sender.send(ProjectionMessage::Batch(batch)).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::Interrupted,
                    "history projection consumer closed",
                )
            })?;
            batch = Batch {
                start: offset,
                end: offset,
                next_ordinal: ordinal,
                steps: Vec::new(),
                source_read_us: 0,
                normalize_us: 0,
            };
        }
    }
    if !batch.steps.is_empty() {
        sender.send(ProjectionMessage::Batch(batch)).map_err(|_| {
            io::Error::new(
                io::ErrorKind::Interrupted,
                "history projection consumer closed",
            )
        })?;
    }
    sender
        .send(ProjectionMessage::Complete(offset))
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::Interrupted,
                "history projection consumer closed",
            )
        })?;
    Ok(())
}

pub(super) fn producer(
    mut source: std::fs::File,
    from: u64,
    end: u64,
    initial_ordinal: i64,
    initial_skip_prefix: bool,
    sender: SyncSender<ProjectionMessage>,
    cancelled: Arc<AtomicBool>,
) {
    if let Err(error) = produce(
        &mut source,
        from,
        end,
        initial_ordinal,
        initial_skip_prefix,
        &sender,
        &cancelled,
    ) {
        if !cancelled.load(Ordering::Acquire) {
            let _ = sender.send(ProjectionMessage::Failed(error));
        }
    }
}

/// Cap on in-memory materialization while bounding oversized rollout records
/// prior to SQLite chunking.
const INDEX_BOUND_MATERIALIZATION_BYTES: u64 = 24 * 1024 * 1024;
/// Tool outputs below this threshold cannot exceed display text or media pooling
/// limits, so they skip redundant JSON round-tripping.
const TOOL_OUTPUT_BOUND_FAST_SKIP_BYTES: u64 = 16 * 1024;

fn payload_len(payload: &Payload) -> io::Result<u64> {
    match payload {
        Payload::Inline(cursor) => Ok(cursor.get_ref().len() as u64),
        Payload::Staged(file) => Ok(file.metadata()?.len()),
    }
}

fn payload_contains_needle(payload: &mut Payload, needle: &[u8]) -> io::Result<bool> {
    if needle.is_empty() {
        return Ok(true);
    }
    if let Payload::Inline(cursor) = payload {
        return Ok(cursor.get_ref().windows(needle.len()).any(|w| w == needle));
    }
    payload.seek(SeekFrom::Start(0))?;
    let mut buf = vec![0u8; 64 * 1024];
    let overlap = needle.len().saturating_sub(1);
    let mut carry: Vec<u8> = Vec::with_capacity(overlap);
    loop {
        let read = payload.read(&mut buf)?;
        if read == 0 {
            break;
        }
        let chunk = &buf[..read];
        if carry.is_empty() {
            if chunk.windows(needle.len()).any(|w| w == needle) {
                payload.seek(SeekFrom::Start(0))?;
                return Ok(true);
            }
        } else {
            let mut combined = Vec::with_capacity(carry.len() + chunk.len());
            combined.extend_from_slice(&carry);
            combined.extend_from_slice(chunk);
            if combined.windows(needle.len()).any(|w| w == needle) {
                payload.seek(SeekFrom::Start(0))?;
                return Ok(true);
            }
        }
        carry.clear();
        if overlap > 0 {
            let tail_start = chunk.len().saturating_sub(overlap);
            carry.extend_from_slice(&chunk[tail_start..]);
        }
    }
    payload.seek(SeekFrom::Start(0))?;
    Ok(false)
}

fn maybe_bound_large_message_file(
    mut payload: Payload,
    message_kind: Option<&str>,
) -> io::Result<Payload> {
    let len = payload_len(&payload)?;
    if len > INDEX_BOUND_MATERIALIZATION_BYTES {
        payload.seek(SeekFrom::Start(0))?;
        return Ok(payload);
    }
    let needs_bound = matches!(message_kind, Some("assistant" | "tool_result"))
        || payload_contains_needle(&mut payload, b"\"base64\"")?;
    if !needs_bound {
        payload.seek(SeekFrom::Start(0))?;
        return Ok(payload);
    }
    payload.seek(SeekFrom::Start(0))?;
    let mut bytes = Vec::with_capacity(len as usize);
    payload.read_to_end(&mut bytes)?;
    let Ok(text) = std::str::from_utf8(&bytes) else {
        payload.seek(SeekFrom::Start(0))?;
        return Ok(payload);
    };
    let Ok(mut json) = runtime_json::parse(&text.into()) else {
        payload.seek(SeekFrom::Start(0))?;
        return Ok(payload);
    };
    crate::store::thread_history::bound_message_for_index_storage(&mut json);
    let encoded = runtime_json::stringify(&json)
        .try_to_utf8()
        .map_err(io::Error::other)?;
    temp_bytes(encoded.as_bytes())
}

fn bound_tool_output_file(mut payload: Payload) -> io::Result<Payload> {
    let len = payload_len(&payload)?;
    if len <= TOOL_OUTPUT_BOUND_FAST_SKIP_BYTES {
        payload.seek(SeekFrom::Start(0))?;
        return Ok(payload);
    }
    if len > INDEX_BOUND_MATERIALIZATION_BYTES {
        payload.seek(SeekFrom::Start(0))?;
        let mut head =
            vec![0u8; crate::store::thread_history::MAX_DISPLAY_TOOL_INPUT_PREVIEW_BYTES];
        let mut filled = 0usize;
        while filled < head.len() {
            let n = payload.read(&mut head[filled..])?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        head.truncate(filled);
        let preview = String::from_utf8_lossy(&head);
        let placeholder = crate::store::thread_history::truncated_output_placeholder(
            &preview,
            len.min(usize::MAX as u64) as usize,
        );
        let encoded = runtime_json::stringify(&placeholder)
            .try_to_utf8()
            .map_err(io::Error::other)?;
        return temp_bytes(encoded.as_bytes());
    }
    payload.seek(SeekFrom::Start(0))?;
    let mut bytes = Vec::with_capacity(len as usize);
    payload.read_to_end(&mut bytes)?;
    let Ok(text) = std::str::from_utf8(&bytes) else {
        payload.seek(SeekFrom::Start(0))?;
        return Ok(payload);
    };
    let Ok(mut json) = runtime_json::parse(&text.into()) else {
        payload.seek(SeekFrom::Start(0))?;
        return Ok(payload);
    };
    crate::store::thread_history::bound_tool_output_for_display(&mut json);
    let encoded = runtime_json::stringify(&json)
        .try_to_utf8()
        .map_err(io::Error::other)?;
    temp_bytes(encoded.as_bytes())
}
