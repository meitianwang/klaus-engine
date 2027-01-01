//! Continuation-only recovery. Original audit and fork reads retain their full contract.

use crate::runtime_values::{NodeBufferUtf8, RuntimeJson, RuntimeString};
use crate::schemas::message::{Message, Usage};
use crate::schemas::rollout::{RolloutItem, SessionMeta, UsageLedgerItem};
use crate::store::jsonl_store::RolloutMetadataAccumulator;
use crate::store::projection::project_for_prompt;
use crate::store::rollout::parse_rollout_line;
use crate::store::session_store::RuntimeResumeResult;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Only top-level original assistant rows contribute legacy billing. Replacement
/// history is deliberately absent from this type, preventing duplicate charges.
#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeUsage {
    Typed(UsageLedgerItem),
    Legacy {
        assistant_message_id: RuntimeString,
        model: RuntimeString,
        usage: Option<Usage>,
    },
}

pub(crate) fn history_metadata(
    meta: &SessionMeta,
    items: &[RolloutItem],
) -> (HashSet<RuntimeString>, Vec<RuntimeUsage>) {
    let mut users = HashSet::new();
    let mut usage = Vec::new();
    let mut billable = meta.forked_from_id.is_none()
        && meta.role != Some(crate::schemas::rollout::SessionRole::SideTask);
    for item in items {
        collect_history_metadata(item, &mut billable, &mut users, &mut usage);
    }
    (users, usage)
}

fn collect_history_metadata(
    item: &RolloutItem,
    billable: &mut bool,
    users: &mut HashSet<RuntimeString>,
    usage: &mut Vec<RuntimeUsage>,
) {
    match item {
        RolloutItem::TurnContext { .. } => *billable = true,
        RolloutItem::Message {
            message: Message::User(user),
        } => {
            users.insert(user.uuid.clone());
        }
        RolloutItem::Message {
            message: Message::Assistant(assistant),
        } if *billable => {
            usage.push(RuntimeUsage::Legacy {
                assistant_message_id: assistant.uuid.clone(),
                model: assistant.model.clone(),
                usage: assistant.usage.clone(),
            });
        }
        RolloutItem::UsageLedger(record) if *billable => {
            usage.push(RuntimeUsage::Typed(record.clone()))
        }
        RolloutItem::Event(event) if event.event == "rollout_migration" => {
            if let Some(ids) = event
                .payload
                .as_ref()
                .and_then(|payload| payload.get("seenUserMessageIds"))
                .and_then(RuntimeJson::as_array)
            {
                users.extend(ids.iter().filter_map(RuntimeJson::as_string).cloned());
            }
        }
        _ => {}
    }
}

/// Dropping the awaiting future cancels the blocking scanner at its next bounded
/// read. The worker retains its writer lease until it has observed cancellation.
pub(crate) struct ReadCancellation(pub Arc<AtomicBool>);
impl ReadCancellation {
    pub(crate) fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }
}
impl Drop for ReadCancellation {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}
fn check(cancelled: &AtomicBool) -> io::Result<()> {
    if cancelled.load(Ordering::Acquire) {
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "runtime resume cancelled",
        ))
    } else {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SkimmedMessageKind {
    User,
    Assistant,
    ToolResult,
    System,
    CompactBoundary,
    Other,
}

#[derive(Debug)]
struct Row {
    boundary: BoundaryHint,
    offset: u64,
    len: u64,
    kind: String,
    event: Option<String>,
    cancelled_tool: bool,
    replacement: bool,
    approval: bool,
    message_id: Option<RuntimeString>,
    msg_kind: Option<SkimmedMessageKind>,
    has_question_answer: bool,
}

/// A bounded line reader prevents malformed JSON from consuming a following row.
/// Ignored JSON values are scanned in chunks without allocating their strings.
struct Line<'a> {
    reader: &'a mut BufReader<File>,
    cancelled: &'a AtomicBool,
    ended: bool,
    available: usize,
    len: u64,
}
impl Read for Line<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let bytes = self.fill_buf()?;
        let len = bytes.len().min(out.len());
        out[..len].copy_from_slice(&bytes[..len]);
        self.consume(len);
        Ok(len)
    }
}
impl BufRead for Line<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        check(self.cancelled)?;
        if self.ended {
            return Ok(&[]);
        }
        let bytes = self.reader.fill_buf()?;
        if self.available == 0 {
            self.available = bytes
                .iter()
                .position(|b| *b == b'\n')
                .map_or(bytes.len(), |n| n + 1);
        }
        Ok(&bytes[..self.available])
    }
    fn consume(&mut self, len: usize) {
        if len > 0
            && self
                .reader
                .fill_buf()
                .is_ok_and(|bytes| bytes[len - 1] == b'\n')
        {
            self.ended = true;
        }
        self.reader.consume(len);
        self.available -= len;
        self.len += len as u64;
    }
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid rollout JSON")
}
fn peek(reader: &mut impl BufRead) -> io::Result<u8> {
    loop {
        let bytes = reader.fill_buf()?;
        let Some(&byte) = bytes.first() else {
            return Err(invalid());
        };
        if !byte.is_ascii_whitespace() {
            return Ok(byte);
        }
        reader.consume(1);
    }
}
fn expect(reader: &mut impl BufRead, expected: u8) -> io::Result<()> {
    if peek(reader)? != expected {
        return Err(invalid());
    }
    reader.consume(1);
    Ok(())
}
fn string(reader: &mut impl BufRead, out: Option<&mut Vec<u8>>) -> io::Result<()> {
    scan_string(reader, out, usize::MAX)
}
fn scan_string(
    reader: &mut impl BufRead,
    mut out: Option<&mut Vec<u8>>,
    limit: usize,
) -> io::Result<()> {
    expect(reader, b'"')?;
    if let Some(out) = &mut out {
        out.push(b'"');
    }
    loop {
        let bytes = reader.fill_buf()?;
        if bytes.is_empty() {
            return Err(invalid());
        }
        let at = bytes
            .iter()
            .position(|b| matches!(*b, b'"' | b'\\' | b'\n' | b'\r'));
        let len = at.map_or(bytes.len(), |at| at + 1);
        if let Some(buffer) = &mut out {
            if len > limit.saturating_sub(buffer.len()) {
                buffer.clear();
                out = None;
            } else {
                buffer.extend_from_slice(&bytes[..len]);
            }
        }
        let last = bytes[len - 1];
        reader.consume(len);
        match (at, last) {
            (Some(_), b'"') => return Ok(()),
            (Some(_), b'\\') => {
                let bytes = reader.fill_buf()?;
                let byte = *bytes.first().ok_or_else(invalid)?;
                if matches!(byte, b'\n' | b'\r') {
                    return Err(invalid());
                }
                if let Some(out) = &mut out {
                    out.push(byte);
                }
                reader.consume(1);
            }
            (Some(_), _) => return Err(invalid()),
            _ => {}
        }
    }
}
fn skip(reader: &mut impl BufRead, depth: usize) -> io::Result<()> {
    if depth > 128 {
        return Err(invalid());
    }
    match peek(reader)? {
        b'"' => string(reader, None),
        b'{' | b'[' => {
            let open = peek(reader)?;
            let close = if open == b'{' { b'}' } else { b']' };
            reader.consume(1);
            if peek(reader)? == close {
                reader.consume(1);
                return Ok(());
            }
            loop {
                if open == b'{' {
                    string(reader, None)?;
                    expect(reader, b':')?;
                }
                skip(reader, depth + 1)?;
                let byte = peek(reader)?;
                reader.consume(1);
                if byte == close {
                    return Ok(());
                }
                if byte != b',' {
                    return Err(invalid());
                }
            }
        }
        _ => {
            let mut found = false;
            loop {
                let bytes = reader.fill_buf()?;
                let len = bytes
                    .iter()
                    .position(|b| b.is_ascii_whitespace() || matches!(*b, b',' | b'}' | b']'))
                    .unwrap_or(bytes.len());
                if len == 0 {
                    return if found { Ok(()) } else { Err(invalid()) };
                }
                reader.consume(len);
                found = true;
            }
        }
    }
}
struct Header {
    kind: String,
    event: Option<String>,
    cancelled_tool: bool,
    replacement: bool,
    approval: bool,
    message_id: Option<RuntimeString>,
    msg_kind: Option<SkimmedMessageKind>,
    has_question_answer: bool,
}
fn runtime_string_literal(reader: &mut impl BufRead) -> io::Result<RuntimeString> {
    let mut value = Vec::new();
    string(reader, Some(&mut value))?;
    let source = NodeBufferUtf8::decode(&value);
    crate::runtime_values::runtime_json::parse(&source)
        .ok()
        .and_then(|parsed| parsed.as_string().cloned())
        .ok_or_else(invalid)
}
// Match only the bounded first-block marker. Long prompt text and media
// payloads must not be allocated while recovering a file checkpoint.
fn is_legacy_marker(reader: &mut impl BufRead) -> io::Result<bool> {
    use crate::store::history_rewind::LEGACY_STEER_HISTORY_MARKER;
    let mut raw = Vec::new();
    let limit = 2 + 6 * LEGACY_STEER_HISTORY_MARKER.len();
    scan_string(reader, Some(&mut raw), limit)?;
    Ok(serde_json::from_slice::<String>(&raw).is_ok_and(|s| s == LEGACY_STEER_HISTORY_MARKER))
}

#[derive(Debug, Default)]
struct BoundaryHint {
    meta: bool,
    reminders_only: bool,
    legacy_steer: bool,
    user_display: bool,
}

impl BoundaryHint {
    fn content(&mut self, reader: &mut impl BufRead) -> io::Result<()> {
        expect(reader, b'[')?;
        let mut count = 0;
        let mut reminders = 0;
        let mut leading_marker = false;
        while peek(reader)? != b']' {
            if count > 0 {
                expect(reader, b',')?;
            }
            expect(reader, b'{')?;
            let mut text = false;
            let mut reminder = false;
            while peek(reader)? != b'}' {
                let mut key = Vec::new();
                string(reader, Some(&mut key))?;
                let key: String = serde_json::from_slice(&key).map_err(|_| invalid())?;
                expect(reader, b':')?;
                match key.as_str() {
                    "type" => text = runtime_string_literal(reader)? == "text",
                    "harnessEnvelope" if peek(reader)? == b'"' => {
                        reminder = runtime_string_literal(reader)? == "system-reminder"
                    }
                    "text" if count == 0 && peek(reader)? == b'"' => {
                        leading_marker = is_legacy_marker(reader)?
                    }
                    _ => skip(reader, 0)?,
                }
                if peek(reader)? != b'}' {
                    expect(reader, b',')?;
                }
            }
            reader.consume(1);
            if count == 0 {
                leading_marker &= text;
            }
            count += 1;
            if text && reminder {
                reminders += 1;
            }
        }
        reader.consume(1);
        self.reminders_only = count > 0 && reminders == count;
        self.legacy_steer = count > 1 && leading_marker;
        Ok(())
    }
}

fn message_meta(
    reader: &mut impl BufRead,
    mut boundary: Option<&mut BoundaryHint>,
) -> io::Result<(Option<RuntimeString>, Option<SkimmedMessageKind>, bool)> {
    if peek(reader)? != b'{' {
        skip(reader, 0)?;
        return Ok((None, None, false));
    }
    expect(reader, b'{')?;
    if peek(reader)? == b'}' {
        reader.consume(1);
        return Ok((None, None, false));
    }
    let mut id = None;
    let mut msg_kind = None;
    let mut has_question_answer = false;
    loop {
        let mut key = Vec::new();
        string(reader, Some(&mut key))?;
        let key: String = serde_json::from_slice(&key).map_err(|_| invalid())?;
        expect(reader, b':')?;
        if key == "uuid" && peek(reader)? == b'"' {
            id = Some(runtime_string_literal(reader)?);
        } else if key == "type" && peek(reader)? == b'"' {
            let mut raw_type = Vec::new();
            string(reader, Some(&mut raw_type))?;
            let parsed_type: String = serde_json::from_slice(&raw_type).map_err(|_| invalid())?;
            msg_kind = Some(match parsed_type.as_str() {
                "user" => SkimmedMessageKind::User,
                "assistant" => SkimmedMessageKind::Assistant,
                "tool_result" => SkimmedMessageKind::ToolResult,
                "system" => SkimmedMessageKind::System,
                "compact_boundary" => SkimmedMessageKind::CompactBoundary,
                _ => SkimmedMessageKind::Other,
            });
        } else if let Some(hint) = boundary
            .as_deref_mut()
            .filter(|_| matches!(key.as_str(), "isMeta" | "subtype" | "content"))
        {
            match key.as_str() {
                "isMeta" => {
                    hint.meta = peek(reader)? == b't';
                    skip(reader, 0)?;
                }
                "subtype" if peek(reader)? == b'"' => {
                    hint.user_display = runtime_string_literal(reader)? == "user_display"
                }
                "content"
                    if matches!(msg_kind, None | Some(SkimmedMessageKind::User))
                        && peek(reader)? == b'[' =>
                {
                    hint.content(reader)?
                }
                _ => skip(reader, 0)?,
            }
        } else if key == "questionAnswer" {
            if peek(reader)? != b'n' {
                has_question_answer = true;
            }
            skip(reader, 0)?;
        } else {
            skip(reader, 0)?;
        }
        let byte = peek(reader)?;
        reader.consume(1);
        if byte == b'}' {
            return Ok((id, msg_kind, has_question_answer));
        }
        if byte != b',' {
            return Err(invalid());
        }
    }
}
fn payload_is_cancelled(reader: &mut impl BufRead) -> io::Result<bool> {
    if peek(reader)? != b'{' {
        skip(reader, 0)?;
        return Ok(false);
    }
    expect(reader, b'{')?;
    if peek(reader)? == b'}' {
        reader.consume(1);
        return Ok(false);
    }
    let mut cancelled = false;
    loop {
        let mut key = Vec::new();
        string(reader, Some(&mut key))?;
        expect(reader, b':')?;
        if key.as_slice() == b"\"phase\"" && peek(reader)? == b'"' {
            let mut value = Vec::new();
            string(reader, Some(&mut value))?;
            cancelled = value.as_slice() == b"\"cancelled\"";
        } else {
            skip(reader, 0)?;
        }
        let byte = peek(reader)?;
        reader.consume(1);
        if byte == b'}' {
            return Ok(cancelled);
        }
        if byte != b',' {
            return Err(invalid());
        }
    }
}
fn header(reader: &mut impl BufRead, boundary: &mut BoundaryHint) -> io::Result<Header> {
    expect(reader, b'{')?;
    let mut kind = String::new();
    let mut event = None;
    let mut cancelled_tool = false;
    let mut replacement = false;
    let mut approval = false;
    let mut uuid = None;
    let mut msg_kind = None;
    let mut has_question_answer = false;
    if peek(reader)? == b'}' {
        reader.consume(1);
        return Ok(Header {
            kind,
            event,
            cancelled_tool,
            replacement,
            approval,
            message_id: uuid,
            msg_kind,
            has_question_answer,
        });
    }
    loop {
        let mut key = Vec::new();
        string(reader, Some(&mut key))?;
        let key: String = serde_json::from_slice(&key).map_err(|_| invalid())?;
        expect(reader, b':')?;
        if key == "kind" || key == "event" {
            if peek(reader)? == b'"' {
                let mut value = Vec::new();
                string(reader, Some(&mut value))?;
                let value: String = serde_json::from_slice(&value).map_err(|_| invalid())?;
                if key == "kind" {
                    kind = value;
                } else {
                    event = Some(value);
                }
            } else {
                skip(reader, 0)?;
            }
        } else if key == "message" {
            let (parsed_id, parsed_kind, parsed_qa) = message_meta(reader, Some(boundary))?;
            uuid = parsed_id;
            msg_kind = parsed_kind;
            has_question_answer = parsed_qa;
        } else if key == "payload" {
            cancelled_tool = payload_is_cancelled(reader)?;
        } else {
            if key == "replacementHistory" {
                replacement = peek(reader)? != b'n';
            }
            if key == "approvalParentHistory" {
                approval = peek(reader)? != b'n';
            }
            skip(reader, 0)?;
        }
        let byte = peek(reader)?;
        reader.consume(1);
        if byte == b'}' {
            break;
        }
        if byte != b',' {
            return Err(invalid());
        }
    }
    Ok(Header {
        kind,
        event,
        cancelled_tool,
        replacement,
        approval,
        message_id: uuid,
        msg_kind,
        has_question_answer,
    })
}

fn rows(source: &File, cancelled: &AtomicBool) -> io::Result<Vec<Row>> {
    let mut reader = BufReader::with_capacity(64 * 1024, source.try_clone()?);
    let mut rows = Vec::new();
    let mut offset = 0;
    loop {
        check(cancelled)?;
        if reader.fill_buf()?.is_empty() {
            break;
        }
        let mut line = Line {
            reader: &mut reader,
            cancelled,
            ended: false,
            available: 0,
            len: 0,
        };
        let mut boundary = BoundaryHint::default();
        let header = header(&mut line, &mut boundary);
        // Fully drain even corrupt rows, checking cancellation per buffer.
        io::copy(&mut line, &mut io::sink())?;
        let Header {
            kind,
            event,
            cancelled_tool,
            replacement,
            approval,
            message_id,
            msg_kind,
            has_question_answer,
        } = header.unwrap_or(Header {
            kind: String::new(),
            event: None,
            cancelled_tool: false,
            replacement: false,
            approval: false,
            message_id: None,
            msg_kind: None,
            has_question_answer: false,
        });
        // Unknown routing must reach the original tolerant decoder. A valid
        // complex row must never disappear solely because the skimmer refused it.
        rows.push(Row {
            boundary,
            offset,
            len: line.len,
            kind,
            event,
            cancelled_tool,
            replacement,
            approval,
            message_id,
            msg_kind,
            has_question_answer,
        });
        offset += line.len;
    }
    Ok(rows)
}

fn read_row(file: &mut File, row: &Row, cancelled: &AtomicBool) -> io::Result<Option<RolloutItem>> {
    check(cancelled)?;
    file.seek(SeekFrom::Start(row.offset))?;
    let capacity = usize::try_from(row.len)
        .map_err(|_| io::Error::other("rollout row exceeds address space"))?;
    let mut bytes = Vec::with_capacity(capacity);
    let mut remaining = row.len;
    let mut buffer = [0_u8; 64 * 1024];
    while remaining > 0 {
        check(cancelled)?;
        let wanted = remaining.min(buffer.len() as u64) as usize;
        let count = file.read(&mut buffer[..wanted])?;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "rollout changed during resume",
            ));
        }
        bytes.extend_from_slice(&buffer[..count]);
        remaining -= count as u64;
    }
    check(cancelled)?;
    let text = NodeBufferUtf8::decode(&bytes)
        .try_to_utf8()
        .expect("Node UTF-8 decoding is scalar");
    Ok(parse_rollout_line(&text))
}

struct CancelTake<'a, R> {
    reader: io::Take<R>,
    cancelled: &'a AtomicBool,
}
impl<R: Read> Read for CancelTake<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        check(self.cancelled)?;
        self.reader.read(out)
    }
}

fn read_u64_scalar(reader: &mut impl BufRead) -> io::Result<u64> {
    let mut digits = Vec::new();
    let first = peek(reader)?;
    if !first.is_ascii_digit() {
        return Err(invalid());
    }
    loop {
        let bytes = reader.fill_buf()?;
        let take_len = bytes
            .iter()
            .position(|b| !b.is_ascii_digit())
            .unwrap_or(bytes.len());
        if take_len == 0 {
            break;
        }
        digits.extend_from_slice(&bytes[..take_len]);
        reader.consume(take_len);
    }
    std::str::from_utf8(&digits)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(invalid)
}

fn skim_obsolete_compacted(
    file: &mut File,
    row: &Row,
    cancelled: &AtomicBool,
    slots: &mut Vec<QuestionSlot>,
) -> io::Result<bool> {
    check(cancelled)?;
    file.seek(SeekFrom::Start(row.offset))?;
    let bounded = CancelTake {
        reader: Read::by_ref(file).take(row.len),
        cancelled,
    };
    let mut reader = BufReader::with_capacity(64 * 1024, bounded);
    struct SkimmedCompacted {
        replaced_range: (u64, u64),
        replacement_ids: Option<Vec<RuntimeString>>,
        source_ids: Option<HashSet<RuntimeString>>,
    }
    let result = (|| -> io::Result<Option<SkimmedCompacted>> {
        expect(&mut reader, b'{')?;
        let mut is_compacted = false;
        let mut has_summary = false;
        let mut replaced_range = None;
        let mut replacement_ids: Option<Vec<RuntimeString>> = None;
        let mut source_ids: Option<HashSet<RuntimeString>> = None;
        if peek(&mut reader)? == b'}' {
            return Ok(None);
        }
        loop {
            let mut key_bytes = Vec::new();
            string(&mut reader, Some(&mut key_bytes))?;
            let field: String = serde_json::from_slice(&key_bytes).map_err(|_| invalid())?;
            expect(&mut reader, b':')?;
            match field.as_str() {
                "kind" if peek(&mut reader)? == b'"' => {
                    let mut val = Vec::new();
                    string(&mut reader, Some(&mut val))?;
                    let kind: String = serde_json::from_slice(&val).map_err(|_| invalid())?;
                    is_compacted = kind == "compacted";
                }
                "summary" if peek(&mut reader)? == b'"' => {
                    string(&mut reader, None)?;
                    has_summary = true;
                }
                "replacedRange" if peek(&mut reader)? == b'[' => {
                    expect(&mut reader, b'[')?;
                    let start = read_u64_scalar(&mut reader)?;
                    expect(&mut reader, b',')?;
                    let end = read_u64_scalar(&mut reader)?;
                    expect(&mut reader, b']')?;
                    replaced_range = Some((start, end));
                }
                "sourceMessageIds" if peek(&mut reader)? == b'[' => {
                    expect(&mut reader, b'[')?;
                    let mut set = HashSet::new();
                    if peek(&mut reader)? == b']' {
                        reader.consume(1);
                    } else {
                        loop {
                            set.insert(runtime_string_literal(&mut reader)?);
                            let sep = peek(&mut reader)?;
                            reader.consume(1);
                            if sep == b']' {
                                break;
                            }
                            if sep != b',' {
                                return Err(invalid());
                            }
                        }
                    }
                    source_ids = Some(set);
                }
                "replacementHistory" if peek(&mut reader)? == b'[' => {
                    expect(&mut reader, b'[')?;
                    let mut ids = Vec::new();
                    if peek(&mut reader)? == b']' {
                        reader.consume(1);
                    } else {
                        loop {
                            let (msg_id, msg_kind, has_qa) = message_meta(&mut reader, None)?;
                            if has_qa {
                                // Fall back to full decode so questionAnswer messages are retained.
                                return Ok(None);
                            }
                            let (Some(msg_id), Some(kind)) = (msg_id, msg_kind) else {
                                return Ok(None);
                            };
                            if kind == SkimmedMessageKind::Other {
                                return Ok(None);
                            }
                            ids.push(msg_id);
                            let sep = peek(&mut reader)?;
                            reader.consume(1);
                            if sep == b']' {
                                break;
                            }
                            if sep != b',' {
                                return Err(invalid());
                            }
                        }
                    }
                    replacement_ids = Some(ids);
                }
                _ => skip(&mut reader, 0)?,
            }
            let sep = peek(&mut reader)?;
            reader.consume(1);
            if sep == b'}' {
                break;
            }
            if sep != b',' {
                return Err(invalid());
            }
        }
        let Some(range) = replaced_range else {
            return Ok(None);
        };
        if !is_compacted || !has_summary {
            return Ok(None);
        }
        Ok(Some(SkimmedCompacted {
            replaced_range: range,
            replacement_ids,
            source_ids,
        }))
    })();
    match result {
        Ok(Some(SkimmedCompacted {
            replaced_range,
            replacement_ids,
            source_ids,
        })) => {
            if let Some(ids) = replacement_ids {
                let mut next: Vec<QuestionSlot> = ids
                    .into_iter()
                    .map(|id| QuestionSlot { id, answer: None })
                    .collect();
                if let Some(source) = source_ids {
                    let mut retained: HashSet<RuntimeString> =
                        next.iter().map(|slot| slot.id.clone()).collect();
                    for slot in slots.drain(..) {
                        if slot.answer.is_some()
                            && !source.contains(&slot.id)
                            && retained.insert(slot.id.clone())
                        {
                            next.push(slot);
                        }
                    }
                }
                *slots = next;
            } else {
                let start = usize::try_from(replaced_range.0)
                    .unwrap_or(usize::MAX)
                    .min(slots.len());
                let end = usize::try_from(replaced_range.1)
                    .unwrap_or(usize::MAX)
                    .clamp(start, slots.len());
                slots.splice(
                    start..end,
                    [QuestionSlot {
                        id: format!("compact-{}-{}", replaced_range.0, replaced_range.1).into(),
                        answer: None,
                    }],
                );
            }
            Ok(true)
        }
        Ok(None) => Ok(false),
        Err(error) if error.kind() == io::ErrorKind::Interrupted => Err(error),
        Err(_) => Ok(false),
    }
}

/// A sparse resume can discard the opening user and the first output before
/// the review watermark. Replay just their boundary evidence separately so it
/// cannot enter the prompt, approval history, or billing stream. Rollbacks
/// already use full replay. Each compaction seals all preceding real turns.
#[derive(Default)]
struct CheckpointPrefix {
    records: Vec<RolloutItem>,
    suffix: usize,
}

impl CheckpointPrefix {
    fn seal(&mut self) {
        self.records.push(RolloutItem::Compacted(
            crate::schemas::rollout::CompactedItem {
                summary: "".into(),
                replaced_range: (0, 0),
                replacement_history: Some(Vec::new()),
                source_message_ids: None,
                approval_parent_history: None,
            },
        ));
    }

    fn observe(&mut self, item: &RolloutItem) {
        match item {
            RolloutItem::Checkpoint(_) | RolloutItem::TurnContext { .. } => {
                self.records.push(item.clone())
            }
            RolloutItem::Compacted(_) => self.seal(),
            RolloutItem::Message { message } => {
                use crate::schemas::message::SystemSubtype;
                use crate::store::history_rewind::{
                    has_legacy_steer_marker, is_additional_context_only_user_message,
                };
                let id = crate::engine::session::message_uuid(message);
                match message {
                    Message::User(user) => self.user(
                        id,
                        user.is_meta == Some(true)
                            || user.question_answer.is_some()
                            || is_additional_context_only_user_message(user),
                        has_legacy_steer_marker(user),
                    ),
                    Message::Assistant(_) | Message::ToolResult(_) => self.output(id),
                    Message::System(system) if system.subtype == SystemSubtype::UserDisplay => {
                        self.records.push(item.clone())
                    }
                    _ => self.separator(id),
                }
            }
            _ => {}
        }
    }

    // Keep only the identity and shape consumed by history_rewind. Never
    // hydrate a discarded attachment just to distinguish a steer from a turn.
    fn user(&mut self, id: &RuntimeString, excluded: bool, legacy_steer: bool) {
        use crate::schemas::content::{ContentBlock, TextBlock};
        use crate::store::history_rewind::LEGACY_STEER_HISTORY_MARKER;
        let mut content = Vec::new();
        if legacy_steer {
            for text in [LEGACY_STEER_HISTORY_MARKER, ""] {
                content.push(ContentBlock::Text(TextBlock {
                    text: text.into(),
                    citations: None,
                    harness_envelope: None,
                    message_id: None,
                    phase: None,
                }));
            }
        }
        self.records.push(RolloutItem::Message {
            message: Message::User(crate::schemas::message::UserMessage {
                uuid: id.clone(),
                content,
                is_meta: Some(excluded),
                question_answer: None,
            }),
        });
    }

    // Any intervening message disqualifies a legacy pre-context association.
    fn separator(&mut self, id: &RuntimeString) {
        use crate::schemas::message::{SystemMessage, SystemSubtype};
        self.records.push(RolloutItem::Message {
            message: Message::System(SystemMessage {
                uuid: id.clone(),
                text: "".into(),
                subtype: SystemSubtype::Info,
            }),
        });
    }

    fn output(&mut self, id: &RuntimeString) {
        self.records.push(RolloutItem::Message {
            message: Message::Assistant(crate::schemas::message::AssistantMessage {
                uuid: id.clone(),
                content: Vec::new(),
                model: "".into(),
                usage: None,
            }),
        });
    }
}

/// Reconstruct all lifetime state while decoding at most one obsolete snapshot:
/// the newest authoritative review checkpoint. Rollbacks retain complete real
/// model input so review boundary resolution never receives a sparse prefix.
pub(crate) fn load(
    file: &str,
    thread_id: &str,
    cancelled: &AtomicBool,
) -> io::Result<RuntimeResumeResult> {
    let (result, _model_start, _evidence_start) = load_with_anchors(file, thread_id, cancelled)?;
    Ok(result)
}

/// Return `(RuntimeResumeResult, model_start, evidence_start)` so tests can
/// assert the exact fast-forward anchor row selected during runtime resume.
pub fn load_with_anchors_for_test(
    file: &str,
    thread_id: &str,
    cancelled: &AtomicBool,
) -> io::Result<(RuntimeResumeResult, usize, usize)> {
    load_with_anchors(file, thread_id, cancelled)
}

fn load_with_anchors(
    file: &str,
    thread_id: &str,
    cancelled: &AtomicBool,
) -> io::Result<(RuntimeResumeResult, usize, usize)> {
    let rollout_path = std::path::Path::new(file);
    let config_root = crate::store::cas_pool::config_root_for_rollout(rollout_path);
    let mut source = crate::store::compression::open_seekable_cancelled(rollout_path, cancelled)?;
    let mut rows = rows(&source, cancelled)?;
    let mut has_rollback = rows
        .iter()
        .any(|row| row.kind == "rollback" || row.kind.is_empty());
    let mut expanded_cold_segments_for_rollback = false;
    if has_rollback
        && rows.iter().any(|row| {
            row.event.as_deref() == Some(crate::store::rollout_segments::COLD_ANCHOR_EVENT)
        })
    {
        source = crate::store::rollout_segments::open_logical_seekable_cancelled(
            rollout_path,
            cancelled,
        )?;
        rows = self::rows(&source, cancelled)?;
        has_rollback = rows
            .iter()
            .any(|row| row.kind == "rollback" || row.kind.is_empty());
        expanded_cold_segments_for_rollback = true;
    }
    let has_approval_events = rows.iter().any(|row| {
        matches!(
            row.event.as_deref(),
            Some("approval_message_admitted" | "approval_manual_action" | "approval_review")
        )
    });
    let mut approval_start = None;
    let mut model_start = None;
    let mut cached_rows: HashMap<usize, Option<RolloutItem>> = HashMap::new();
    for (index, row) in rows.iter().enumerate().rev() {
        check(cancelled)?;
        if approval_start.is_none()
            && (row.event.as_deref() == Some("approval_parent_history")
                || (row.kind == "compacted" && row.approval))
        {
            if let std::collections::hash_map::Entry::Vacant(entry) = cached_rows.entry(index) {
                let decoded = read_row(&mut source, row, cancelled)?;
                entry.insert(decoded);
            }
            if cached_rows.get(&index).and_then(Option::as_ref).is_some() {
                approval_start = Some(index);
            }
        }
        if model_start.is_none() && row.kind == "compacted" && row.replacement {
            if let std::collections::hash_map::Entry::Vacant(entry) = cached_rows.entry(index) {
                let decoded = read_row(&mut source, row, cancelled)?;
                entry.insert(decoded);
            }
            if let Some(RolloutItem::Compacted(compacted)) =
                cached_rows.get(&index).and_then(Option::as_ref)
            {
                if compacted.replacement_history.is_some() {
                    if let Some(checkpoint) = &compacted.approval_parent_history {
                        crate::engine::approval_capture::ReviewParentCheckpoint::from_runtime_value_in(
                            checkpoint,
                            Some(&config_root),
                        )
                        .map_err(|error| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                String::from_utf16_lossy(error.as_utf16()),
                            )
                        })?;
                    }
                    model_start = Some(index);
                }
            }
        }
        if approval_start.is_some() && model_start.is_some() {
            break;
        }
    }
    if has_rollback {
        model_start = None;
    }
    // An approval rollback resolves against the complete pre-rollback model
    // projection, even when the newest checkpoint is much later in the file.
    // When no approval checkpoint or approval evidence events exist, align the
    // evidence anchor with the latest compacted replacement so pre-anchor rows
    // can still be fast-skimmed.
    let evidence_start = if has_rollback {
        0
    } else if let Some(start) = approval_start {
        start
    } else if !has_approval_events {
        model_start.unwrap_or(0)
    } else {
        0
    };
    let model_start = model_start.unwrap_or(0);
    let mut state = RolloutMetadataAccumulator::default();
    let mut prefix = CheckpointPrefix::default();
    let collect_prefix = evidence_start > 0;
    let mut recovery_items = Vec::new();
    let mut model_items = Vec::new();
    let mut users = HashSet::new();
    let mut usage = Vec::new();
    let mut billable = true;
    let mut billing_meta_seen = false;
    let mut question_slots = Vec::new();
    let mut pre_window_repl_used = false;
    for (index, row) in rows.iter().enumerate() {
        check(cancelled)?;
        if index == evidence_start {
            prefix.suffix = recovery_items.len();
        }
        if row.event.as_deref() == Some("approval_parent_history") && Some(index) != approval_start
        {
            continue;
        }
        if row.kind == "event"
            && (row.event.as_deref() == Some("tool_result_output")
                || (row.event.as_deref() == Some("tool_lifecycle") && !row.cancelled_tool))
        {
            continue;
        }
        if index < model_start && index < evidence_start {
            if row.kind == "message" {
                if let (Some(id), Some(msg_kind)) = (&row.message_id, row.msg_kind) {
                    let skippable = matches!(
                        msg_kind,
                        SkimmedMessageKind::ToolResult
                            | SkimmedMessageKind::System
                            | SkimmedMessageKind::CompactBoundary
                    ) || (msg_kind == SkimmedMessageKind::User
                        && !row.has_question_answer);
                    if skippable {
                        if collect_prefix {
                            match msg_kind {
                                SkimmedMessageKind::ToolResult => prefix.output(id),
                                SkimmedMessageKind::User => prefix.user(
                                    id,
                                    row.boundary.meta || row.boundary.reminders_only,
                                    row.boundary.legacy_steer,
                                ),
                                SkimmedMessageKind::System if row.boundary.user_display => {
                                    if let Some(item) = read_row(&mut source, row, cancelled)? {
                                        prefix.observe(&item);
                                    }
                                }
                                _ => prefix.separator(id),
                            }
                        }
                        state.push_message_id(id);
                        if msg_kind == SkimmedMessageKind::User {
                            users.insert(id.clone());
                        }
                        question_slots.push(QuestionSlot {
                            id: id.clone(),
                            answer: None,
                        });
                        continue;
                    }
                }
            } else if row.kind == "compacted"
                && skim_obsolete_compacted(&mut source, row, cancelled, &mut question_slots)?
            {
                if collect_prefix {
                    prefix.seal();
                }
                continue;
            }
        }
        let decoded = match cached_rows.remove(&index) {
            Some(cached) => cached,
            None => read_row(&mut source, row, cancelled)?,
        };
        let Some(item) = decoded else {
            continue;
        };
        if let RolloutItem::Event(event) = &item {
            if event.event == crate::store::rollout_segments::COLD_ANCHOR_EVENT {
                if !expanded_cold_segments_for_rollback {
                    if let Some(payload_val) = &event.payload {
                        if let Ok(payload_str) =
                            crate::runtime_values::runtime_json::stringify(payload_val)
                                .try_to_utf8()
                        {
                            if let Ok(anchor) = serde_json::from_str::<
                                crate::store::rollout_segments::ColdSegmentAnchorPayload,
                            >(&payload_str)
                            {
                                if anchor.repl_used {
                                    pre_window_repl_used = true;
                                }
                                for entry in anchor.entries {
                                    match entry {
                                        crate::store::rollout_segments::ColdAnchorEntry::Control {
                                            line,
                                        } => {
                                            let Some(ctrl_item) = parse_rollout_line(&line) else {
                                                continue;
                                            };
                                            if collect_prefix && index < evidence_start {
                                                prefix.observe(&ctrl_item);
                                            }
                                            state.push(&ctrl_item);
                                            collect_history_metadata(
                                                &ctrl_item,
                                                &mut billable,
                                                &mut users,
                                                &mut usage,
                                            );
                                            if index < model_start {
                                                update_question_slots(
                                                    &mut question_slots,
                                                    &ctrl_item,
                                                );
                                            }
                                            match &ctrl_item {
                                                RolloutItem::Message {
                                                    message: Message::User(user),
                                                } if user.question_answer.is_some() => {
                                                    recovery_items.push(ctrl_item);
                                                }
                                                RolloutItem::Message { .. }
                                                | RolloutItem::Compacted(_)
                                                | RolloutItem::Rollback(_) => {}
                                                _ => {
                                                    model_items.push(ctrl_item.clone());
                                                    recovery_items.push(ctrl_item);
                                                }
                                            }
                                        }
                                        crate::store::rollout_segments::ColdAnchorEntry::Message {
                                            id,
                                            kind,
                                            meta,
                                            steer,
                                        } => {
                                            let rid = RuntimeString::from(id);
                                            if collect_prefix && index < evidence_start {
                                                match kind {
                                                    crate::store::rollout_segments::ArchivedStubKind::ToolResult => {
                                                        prefix.output(&rid);
                                                    }
                                                    crate::store::rollout_segments::ArchivedStubKind::User => {
                                                        prefix.user(&rid, meta, steer);
                                                    }
                                                    crate::store::rollout_segments::ArchivedStubKind::Separator => {
                                                        prefix.separator(&rid);
                                                    }
                                                }
                                            }
                                            state.push_message_id(&rid);
                                            if kind
                                                == crate::store::rollout_segments::ArchivedStubKind::User
                                            {
                                                users.insert(rid.clone());
                                            }
                                            question_slots.push(QuestionSlot {
                                                id: rid,
                                                answer: None,
                                            });
                                        }
                                        crate::store::rollout_segments::ColdAnchorEntry::Compacted {
                                            replaced_range,
                                            source_ids,
                                            replacement_ids,
                                        } => {
                                            if collect_prefix && index < evidence_start {
                                                prefix.seal();
                                            }
                                            if index < model_start {
                                                if let Some(ids) = replacement_ids {
                                                    let mut next: Vec<QuestionSlot> = ids
                                                        .into_iter()
                                                        .map(|id| QuestionSlot {
                                                            id: id.into(),
                                                            answer: None,
                                                        })
                                                        .collect();
                                                    if let Some(srcs) = source_ids {
                                                        let source_set: HashSet<RuntimeString> =
                                                            srcs.into_iter()
                                                                .map(RuntimeString::from)
                                                                .collect();
                                                        let mut retained: HashSet<RuntimeString> =
                                                            next.iter()
                                                                .map(|s| s.id.clone())
                                                                .collect();
                                                        for slot in question_slots.drain(..) {
                                                            if slot.answer.is_some()
                                                                && !source_set.contains(&slot.id)
                                                                && retained.insert(slot.id.clone())
                                                            {
                                                                next.push(slot);
                                                            }
                                                        }
                                                    }
                                                    question_slots = next;
                                                } else if let Some((r0, r1)) = replaced_range {
                                                    let start = usize::try_from(r0)
                                                        .unwrap_or(usize::MAX)
                                                        .min(question_slots.len());
                                                    let end = usize::try_from(r1)
                                                        .unwrap_or(usize::MAX)
                                                        .clamp(start, question_slots.len());
                                                    question_slots.splice(
                                                        start..end,
                                                        [QuestionSlot {
                                                            id: format!("compact-{r0}-{r1}").into(),
                                                            answer: None,
                                                        }],
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                continue;
            }
        }
        if !billing_meta_seen {
            if let RolloutItem::SessionMeta { meta, .. } = &item {
                billable = meta.forked_from_id.is_none()
                    && meta.role != Some(crate::schemas::rollout::SessionRole::SideTask);
                billing_meta_seen = true;
            }
        }
        if collect_prefix && index < evidence_start {
            prefix.observe(&item);
        }
        state.push(&item);
        collect_history_metadata(&item, &mut billable, &mut users, &mut usage);
        if !has_rollback
            && index < evidence_start
            && !pre_window_repl_used
            && crate::tools::builtins::repl::rollout_item_used_repl(&item)
        {
            pre_window_repl_used = true;
        }
        if index == model_start && model_start > 0 {
            // These are the original typed answers still present immediately
            // before replacement, in their actual projection order.
            model_items.extend(
                question_slots
                    .iter()
                    .filter_map(|slot: &QuestionSlot| slot.answer.clone())
                    .map(|message| RolloutItem::Message { message }),
            );
        }
        if index < model_start {
            update_question_slots(&mut question_slots, &item);
        }
        match &item {
            RolloutItem::Message { .. } | RolloutItem::Compacted(_) | RolloutItem::Rollback(_) => {
                let keep_model = index >= model_start;
                let original_answer = matches!(&item, RolloutItem::Message { message: Message::User(user) } if user.question_answer.is_some());
                let keep_recovery = index >= evidence_start || original_answer;
                match (keep_model, keep_recovery) {
                    (true, true) => {
                        model_items.push(item.clone());
                        recovery_items.push(item);
                    }
                    (true, false) => model_items.push(item),
                    (false, true) => recovery_items.push(item),
                    (false, false) => {}
                }
            }
            RolloutItem::Event(event)
                if matches!(
                    event.event.try_to_utf8().ok().as_deref(),
                    Some("tool_lifecycle" | "tool_result_output")
                ) => {}
            _ => {
                // All small runtime state remains chronological. The model
                // projection also needs retained goal-instruction events.
                model_items.push(item.clone());
                recovery_items.push(item);
            }
        }
    }
    let (meta, last_turn_context, turn_index, file_changes) = state.finish();
    let meta = meta.ok_or_else(|| {
        io::Error::other(format!("session {thread_id} has no session_meta header"))
    })?;
    if meta.id != *thread_id {
        return Err(io::Error::other(format!(
            "session {thread_id} rollout header names a different session: {}",
            String::from_utf16_lossy(meta.id.as_utf16())
        )));
    }
    check(cancelled)?;
    let mut hidden_context_message_ids = Vec::new();
    if meta.role == Some(crate::schemas::rollout::SessionRole::SideTask) {
        for row in &rows {
            if row.kind == "session_meta" {
                continue;
            }
            if matches!(
                row.event.as_deref(),
                Some("side_task_boundary" | "approval_parent_history")
            ) || matches!(row.kind.as_str(), "checkpoint" | "turn_context")
                || matches!(
                    row.event.as_deref(),
                    Some("prediction_source" | "turn_goal_metadata")
                )
            {
                break;
            }
            if row.kind == "message" {
                if let Some(id) = &row.message_id {
                    hidden_context_message_ids.push(id.clone());
                }
            }
        }
    }
    let mut messages = project_for_prompt(&model_items);
    crate::store::media_pool::hydrate_messages_media(&mut messages);
    let is_side_task = meta.role == Some(crate::schemas::rollout::SessionRole::SideTask);
    let repl_used = pre_window_repl_used
        || crate::tools::builtins::repl::rollout_used_repl(&recovery_items, is_side_task)
        || crate::tools::builtins::repl::messages_used_repl(&messages);
    check(cancelled)?;
    let checkpoint_entries = crate::store::projection::replay_checkpoint_entries(
        prefix
            .records
            .iter()
            .chain(&recovery_items[prefix.suffix..]),
    );
    let hidden_set: HashSet<&RuntimeString> = hidden_context_message_ids.iter().collect();
    let user_turn_boundaries = crate::store::projection::replay_user_turn_boundaries(
        prefix
            .records
            .iter()
            .chain(&recovery_items[prefix.suffix..]),
        0,
    )
    .into_iter()
    .filter(|boundary| !hidden_set.contains(&boundary.user_uuid))
    .enumerate()
    .map(|(idx, mut boundary)| {
        boundary.message_index = idx;
        boundary
    })
    .collect();
    Ok((
        RuntimeResumeResult {
            checkpoint_entries,
            user_turn_boundaries,
            meta,
            messages,
            recovery_items,
            last_turn_context,
            turn_index,
            file_changes,
            persisted_user_uuids: users,
            hidden_context_message_ids,
            usage,
            repl_used,
        },
        model_start,
        evidence_start,
    ))
}

struct QuestionSlot {
    id: RuntimeString,
    answer: Option<Message>,
}
fn question_slot(message: &Message) -> QuestionSlot {
    let id = match message {
        Message::User(message) => &message.uuid,
        Message::Assistant(message) => &message.uuid,
        Message::ToolResult(message) => &message.uuid,
        Message::System(message) => &message.uuid,
        Message::CompactBoundary(message) => &message.uuid,
    }
    .clone();
    QuestionSlot {
        id,
        answer: matches!(message, Message::User(user) if user.question_answer.is_some())
            .then(|| message.clone()),
    }
}
/// Maintain range positions without retaining unrelated historical bodies.
/// Rollback traces take the complete replay path before this helper is used.
fn update_question_slots(slots: &mut Vec<QuestionSlot>, item: &RolloutItem) {
    match item {
        RolloutItem::Message { message } => slots.push(question_slot(message)),
        RolloutItem::Compacted(compacted) => {
            if let Some(replacement) = &compacted.replacement_history {
                let mut next = replacement.iter().map(question_slot).collect::<Vec<_>>();
                if let Some(source) = &compacted.source_message_ids {
                    let source = source.iter().collect::<HashSet<_>>();
                    let mut retained = next
                        .iter()
                        .map(|slot| slot.id.clone())
                        .collect::<HashSet<_>>();
                    for slot in slots.drain(..) {
                        if slot.answer.is_some()
                            && !source.contains(&slot.id)
                            && retained.insert(slot.id.clone())
                        {
                            next.push(slot);
                        }
                    }
                }
                *slots = next;
            } else {
                let start = usize::try_from(compacted.replaced_range.0)
                    .unwrap_or(usize::MAX)
                    .min(slots.len());
                let end = usize::try_from(compacted.replaced_range.1)
                    .unwrap_or(usize::MAX)
                    .clamp(start, slots.len());
                slots.splice(
                    start..end,
                    [QuestionSlot {
                        id: format!(
                            "compact-{}-{}",
                            compacted.replaced_range.0, compacted.replaced_range.1
                        )
                        .into(),
                        answer: None,
                    }],
                );
            }
        }
        _ => {}
    }
}

pub(crate) fn message_uuid(message: &Message) -> &RuntimeString {
    match message {
        Message::User(message) => &message.uuid,
        Message::Assistant(message) => &message.uuid,
        Message::ToolResult(message) => &message.uuid,
        Message::System(message) => &message.uuid,
        Message::CompactBoundary(message) => &message.uuid,
    }
}

pub(crate) fn select_messages(items: &[RolloutItem], ids: &[RuntimeString]) -> Vec<Message> {
    let requested = ids.iter().collect::<HashSet<_>>();
    let mut found = HashMap::new();
    for item in items {
        if let RolloutItem::Message { message } = item {
            let id = message_uuid(message);
            if requested.contains(id) {
                found.entry(id.clone()).or_insert_with(|| message.clone());
            }
        }
    }
    ids.iter().filter_map(|id| found.get(id).cloned()).collect()
}

pub(crate) fn read_messages(
    file: &str,
    thread_id: &str,
    ids: &[RuntimeString],
    cancelled: &AtomicBool,
) -> io::Result<Vec<Message>> {
    let mut source =
        crate::store::compression::open_seekable_cancelled(std::path::Path::new(file), cancelled)?;
    let rows = rows(&source, cancelled)?;
    let mut validated_header = false;
    let requested = ids.iter().collect::<HashSet<_>>();
    let mut found = HashMap::new();
    for row in rows {
        check(cancelled)?;
        if (row.kind == "session_meta" || row.kind.is_empty()) && !validated_header {
            if let Some(RolloutItem::SessionMeta { meta, .. }) =
                read_row(&mut source, &row, cancelled)?
            {
                if meta.id != *thread_id {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "parent rollout header names a different session",
                    ));
                }
                validated_header = true;
            }
        }
        let uncertain = row.kind.is_empty();
        if !uncertain
            && (row.kind != "message"
                || !row
                    .message_id
                    .as_ref()
                    .is_some_and(|id| requested.contains(id) && !found.contains_key(id)))
        {
            continue;
        }
        if let Some(RolloutItem::Message { message }) = read_row(&mut source, &row, cancelled)? {
            let id = message_uuid(&message);
            if requested.contains(id) {
                found.entry(id.clone()).or_insert(message);
            }
        }
    }
    if !validated_header {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "parent rollout has no session_meta header",
        ));
    }
    if found.len() < requested.len()
        && crate::store::rollout_segments::read_manifest_for_rollout(std::path::Path::new(file))?
            .is_some()
    {
        let mut logical = crate::store::rollout_segments::open_logical_seekable_cancelled(
            std::path::Path::new(file),
            cancelled,
        )?;
        let logical_rows = self::rows(&logical, cancelled)?;
        for row in logical_rows {
            check(cancelled)?;
            let uncertain = row.kind.is_empty();
            if !uncertain
                && (row.kind != "message"
                    || !row
                        .message_id
                        .as_ref()
                        .is_some_and(|id| requested.contains(id) && !found.contains_key(id)))
            {
                continue;
            }
            if let Some(RolloutItem::Message { message }) = read_row(&mut logical, &row, cancelled)?
            {
                let id = message_uuid(&message);
                if requested.contains(id) {
                    found.entry(id.clone()).or_insert(message);
                    if found.len() == requested.len() {
                        break;
                    }
                }
            }
        }
    }
    let mut resolved: Vec<Message> = ids.iter().filter_map(|id| found.get(id).cloned()).collect();
    crate::store::media_pool::hydrate_messages_media(&mut resolved);
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Scratch(std::path::PathBuf);
    impl Scratch {
        fn new(bytes: &[u8]) -> Self {
            let path = std::env::temp_dir().join(format!(
                "klaus-runtime-resume-{}.jsonl",
                uuid::Uuid::new_v4()
            ));
            std::fs::write(&path, bytes).unwrap();
            Self(path)
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn skimmer_preserves_offsets_and_non_scalar_message_ids_without_retaining_bodies() {
        let input = b"{\"kind\":\"event\",\"payload\":{\"source\":\"\\ud800\"},\"event\":\"approval_parent_history\"}\n{\"kind\":\"message\",\"message\":{\"content\":[],\"uuid\":\"\\ud800\",\"type\":\"user\"}}\n";
        let scratch = Scratch::new(input);
        let rows = rows(&File::open(&scratch.0).unwrap(), &AtomicBool::new(false)).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].event.as_deref(), Some("approval_parent_history"));
        assert_eq!(rows[1].offset, rows[0].len);
        assert_eq!(rows[0].len + rows[1].len, input.len() as u64);
        assert_eq!(
            rows[1].message_id,
            Some(RuntimeString::from_utf16(vec![0xd800]))
        );
    }

    #[test]
    fn cancellation_is_observed_while_a_large_record_is_still_being_skipped() {
        let scratch = Scratch::new(&vec![b'x'; 128 * 1024]);
        let mut reader = BufReader::with_capacity(1024, File::open(&scratch.0).unwrap());
        let flag = Arc::new(AtomicBool::new(false));
        let owner = ReadCancellation(flag.clone());
        let mut line = Line {
            reader: &mut reader,
            cancelled: &flag,
            ended: false,
            available: 0,
            len: 0,
        };
        let mut buffer = [0_u8; 1024];
        assert_eq!(line.read(&mut buffer).unwrap(), 1024);
        drop(owner);
        assert_eq!(
            line.read(&mut buffer).unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
        assert_eq!(line.len, 1024);
    }
}
