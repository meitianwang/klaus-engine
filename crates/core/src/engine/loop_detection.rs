//! Streamed-text repetition detector with markdown / code-block carve-outs,
//! plus a per-stream tail-window guard for short-period repetition during pure
//! reasoning before any visible output or tool calls arrive.
//!
//! Run-scoped: observe tool boundaries and feed text deltas. The first detection is a
//! "strike 1" the caller recovers from via [`LoopDetector::clear_detection`]
//! (clears the latch, keeps the count) so the next detection reports `count == 2`.

use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

use crate::runtime_values::{RuntimeJson, RuntimeString};
use crate::schemas::content::OutputBlock;
use crate::schemas::message::ToolResultMessage;

/// The detector's verdict after a feed.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LoopCheck {
    /// 0 = no loop; 1 = first detection (recoverable); ≥2 = repeat (halt).
    pub count: u64,
    /// Human-readable detail for the recovery nudge / halt message.
    pub detail: Option<RuntimeString>,
}

const CONTENT_LOOP_THRESHOLD: usize = 10;
const CONTENT_CHUNK_SIZE: usize = 50;
const MAX_HISTORY_LENGTH: usize = 5000;
const TOOL_CALL_LOOP_THRESHOLD: usize = 5;
const POLLING_TOOL_CALL_LOOP_THRESHOLD: usize = 16;

/// Sliding tail window (in UTF-16 code units) inspected for degenerate
/// short-period repetition while a stream has produced only reasoning.
pub(crate) const THINKING_TAIL_WINDOW: usize = 512;
/// Minimum consecutive repeated suffix span (in UTF-16 code units) required
/// before halting an empty reasoning stream.
pub(crate) const THINKING_LOOP_MIN_MATCH_LEN: usize = 192;
/// Minimum consecutive copies of the repeating unit required.
pub(crate) const THINKING_LOOP_MIN_REPEATS: usize = 8;
/// Maximum period length (in UTF-16 code units) inspected at the tail.
pub(crate) const THINKING_LOOP_MAX_PERIOD: usize = 48;
/// Stable error code attached to streams halted by the thinking-loop guard so
/// retry policies treat this termination as strictly non-retryable.
pub(crate) const THINKING_LOOP_ERROR_CODE: &str = "thinking_repetition_loop";

/// Diagnostic details captured when a pure-thinking stream enters a
/// short-period repetition loop before any visible text or tool calls arrive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThinkingLoopDetection {
    /// Repeating unit length in UTF-16 code units (`1..=THINKING_LOOP_MAX_PERIOD`).
    pub period: usize,
    /// Consecutive trailing occurrences of the unit (`>= THINKING_LOOP_MIN_REPEATS`).
    pub repeats: usize,
    /// Total trailing span covered by the loop (`period * repeats >= THINKING_LOOP_MIN_MATCH_LEN`).
    pub matched_units: usize,
    /// The repeating unit captured from the tail window.
    pub sample: RuntimeString,
}

impl ThinkingLoopDetection {
    /// Format a single-line human-readable excerpt for the loop-halt error.
    pub fn format_detail(&self) -> RuntimeString {
        let collapsed: Vec<u16> = self
            .sample
            .as_utf16()
            .iter()
            .map(|&unit| {
                if unit == u16::from(b'\r') || unit == u16::from(b'\n') {
                    u16::from(b' ')
                } else {
                    unit
                }
            })
            .collect();
        let trimmed = trim_ecmascript(&RuntimeString::from_utf16(collapsed));
        if trimmed.is_empty() {
            RuntimeString::from("repeating whitespace in thinking")
        } else {
            RuntimeString::from("repeating thinking: \"")
                .concat(&trimmed)
                .concat(&RuntimeString::from("…\""))
        }
    }
}

/// Per-stream tail-window detector for short-period repetition while the model
/// has not yet emitted any visible text or tool calls.
#[derive(Debug, Default, Clone)]
pub struct ThinkingLoopDetector {
    tail: Vec<u16>,
    triggered: Option<ThinkingLoopDetection>,
}

impl ThinkingLoopDetector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Append one reasoning delta to the bounded tail window and inspect for a
    /// short-period repetition loop.
    pub fn push(&mut self, delta: &RuntimeString) -> Option<&ThinkingLoopDetection> {
        if self.triggered.is_some() {
            return self.triggered.as_ref();
        }
        let units = delta.as_utf16();
        if units.is_empty() {
            return None;
        }
        if units.len() >= THINKING_TAIL_WINDOW {
            self.tail.clear();
            self.tail
                .extend_from_slice(&units[units.len() - THINKING_TAIL_WINDOW..]);
        } else {
            self.tail.extend_from_slice(units);
            if self.tail.len() > THINKING_TAIL_WINDOW {
                let drop = self.tail.len() - THINKING_TAIL_WINDOW;
                self.tail.drain(..drop);
            }
        }
        if let Some(found) = detect_thinking_repetition(&self.tail) {
            self.triggered = Some(found);
            return self.triggered.as_ref();
        }
        None
    }

    /// Return the latched detection verdict, if any.
    #[cfg(test)]
    pub fn result(&self) -> Option<&ThinkingLoopDetection> {
        self.triggered.as_ref()
    }
}

/// Inspect the trailing window for `>= THINKING_LOOP_MIN_REPEATS` consecutive
/// copies of any period in `1..=THINKING_LOOP_MAX_PERIOD` covering at least
/// `THINKING_LOOP_MIN_MATCH_LEN` code units.
pub(crate) fn detect_thinking_repetition(tail: &[u16]) -> Option<ThinkingLoopDetection> {
    if tail.len() < THINKING_LOOP_MIN_MATCH_LEN {
        return None;
    }
    let window = if tail.len() > THINKING_TAIL_WINDOW {
        &tail[tail.len() - THINKING_TAIL_WINDOW..]
    } else {
        tail
    };
    let max_period = THINKING_LOOP_MAX_PERIOD.min(window.len() / THINKING_LOOP_MIN_REPEATS);
    for period in 1..=max_period {
        let unit = &window[window.len() - period..];
        let mut repeats = 1usize;
        let mut end = window.len() - period;
        while end >= period && &window[end - period..end] == unit {
            repeats += 1;
            end -= period;
        }
        if repeats >= THINKING_LOOP_MIN_REPEATS && repeats * period >= THINKING_LOOP_MIN_MATCH_LEN {
            return Some(ThinkingLoopDetection {
                period,
                repeats,
                matched_units: repeats * period,
                sample: RuntimeString::from_utf16(unit.to_vec()),
            });
        }
    }
    None
}

fn sha256_runtime(s: &RuntimeString) -> String {
    let mut h = Sha256::new();
    // Node's string hash ingress performs the same V8 UTF-8 projection for
    // unpaired surrogates as every other string-to-bytes boundary.
    h.update(s.to_node_utf8());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Clone, PartialEq, Eq)]
struct ToolCallSignature {
    tool_name: RuntimeString,
    canonical_key: Vec<u8>,
    digest: String,
    polling: bool,
}

#[derive(Default)]
pub struct LoopDetector {
    // Content chanting.
    stream_content_history: Vec<u16>,
    content_stats: HashMap<String, Vec<usize>>,
    last_content_index: usize,
    in_code_block: bool,

    // Consecutive identical tool-call tracking.
    last_tool_call: Option<ToolCallSignature>,
    consecutive_tool_calls: usize,
    last_tool_result_digest: Option<String>,
    latched_polling_tool_strike: bool,

    // Detection latch (cumulative across the run).
    loop_detected: bool,
    detected_count: u64,
    last_detail: Option<RuntimeString>,
}

impl LoopDetector {
    pub fn new() -> Self {
        LoopDetector::default()
    }

    fn latched(&self) -> LoopCheck {
        LoopCheck {
            count: self.detected_count,
            detail: self.last_detail.clone(),
        }
    }

    fn trip(&mut self, detail: RuntimeString) -> LoopCheck {
        self.loop_detected = true;
        self.detected_count += 1;
        self.last_detail = Some(detail);
        self.latched()
    }

    /// Current verdict without feeding anything new.
    pub fn result(&self) -> LoopCheck {
        if self.loop_detected {
            self.latched()
        } else {
            LoopCheck::default()
        }
    }

    /// A tool boundary separates streamed text passages without classifying the action.
    #[cfg(test)]
    pub fn observe_tool_call(&mut self) {
        self.reset_content_tracking();
    }

    /// Observe a resolved tool call `(tool_name, args)` using canonicalized JSON arguments
    /// so key-order differences compare equal.
    pub fn observe_tool_call_with_args(
        &mut self,
        tool_name: &RuntimeString,
        args: &RuntimeJson,
    ) -> LoopCheck {
        self.reset_content_tracking();
        if self.loop_detected {
            return self.latched();
        }
        let signature = build_tool_call_signature(tool_name, args);
        let threshold = if signature.polling {
            POLLING_TOOL_CALL_LOOP_THRESHOLD
        } else {
            TOOL_CALL_LOOP_THRESHOLD
        };
        if self
            .last_tool_call
            .as_ref()
            .is_some_and(|prev| prev == &signature)
        {
            self.consecutive_tool_calls += 1;
        } else {
            self.last_tool_call = Some(signature);
            self.consecutive_tool_calls = 1;
            self.last_tool_result_digest = None;
        }
        if self.consecutive_tool_calls >= threshold {
            let is_polling = self.last_tool_call.as_ref().is_some_and(|sig| sig.polling);
            let count = self.consecutive_tool_calls;
            let detail = RuntimeString::from("repeating tool call: \"")
                .concat(tool_name)
                .concat(&RuntimeString::from(format!(
                    "\" ({count} identical calls)"
                )));
            self.latched_polling_tool_strike = is_polling;
            return self.trip(detail);
        }
        LoopCheck::default()
    }

    /// Observe tool execution results at the end of a turn step. When a legitimate
    /// polling/wait tool makes observable non-error progress (its output changes),
    /// reset the consecutive streak so active polling is not interrupted.
    pub fn observe_tool_results(&mut self, results: &[ToolResultMessage]) {
        let Some(current) = self.last_tool_call.as_ref() else {
            return;
        };
        if !current.polling || results.is_empty() {
            return;
        }
        let any_error = results.iter().any(|r| r.is_error || r.skipped);
        let digest = hash_tool_results(results);
        let progressed = !any_error
            && self
                .last_tool_result_digest
                .as_ref()
                .is_some_and(|prev| prev != &digest);
        self.last_tool_result_digest = Some(digest);
        if progressed {
            self.consecutive_tool_calls = 1;
            if self.latched_polling_tool_strike && self.loop_detected {
                self.loop_detected = false;
                self.detected_count = self.detected_count.saturating_sub(1);
                self.last_detail = None;
                self.latched_polling_tool_strike = false;
            }
        }
    }

    /// Feed one streamed text delta.
    pub fn add_text(&mut self, content: &RuntimeString) -> LoopCheck {
        if self.loop_detected {
            return self.latched();
        }
        if self.check_content_loop(content) {
            let start = self.last_content_index.saturating_sub(20);
            let end = (self.last_content_index + CONTENT_CHUNK_SIZE)
                .min(self.stream_content_history.len());
            let around = trim_ecmascript(&RuntimeString::from_utf16(
                self.stream_content_history[start..end].to_vec(),
            ));
            self.latched_polling_tool_strike = false;
            return self.trip(
                RuntimeString::from("repeating content: \"")
                    .concat(&around)
                    .concat(&RuntimeString::from("…\"")),
            );
        }
        LoopCheck::default()
    }

    /// Clear the detection latch and text history while keeping the strike count.
    pub fn clear_detection(&mut self) {
        self.loop_detected = false;
        self.latched_polling_tool_strike = false;
        self.reset_content_tracking();
        self.reset_tool_call_tracking();
    }

    /// Full reset (start of a new run). Production builds a fresh detector
    /// per run instead; only tests reuse an instance across runs.
    #[cfg(test)]
    pub fn reset(&mut self) {
        self.reset_content_tracking();
        self.reset_tool_call_tracking();
        self.loop_detected = false;
        self.latched_polling_tool_strike = false;
        self.detected_count = 0;
        self.last_detail = None;
    }

    fn reset_content_tracking(&mut self) {
        self.stream_content_history.clear();
        self.content_stats.clear();
        self.last_content_index = 0;
    }

    fn reset_tool_call_tracking(&mut self) {
        self.last_tool_call = None;
        self.consecutive_tool_calls = 0;
        self.last_tool_result_digest = None;
    }

    // --- content tracking ---

    fn check_content_loop(&mut self, content: &RuntimeString) -> bool {
        let units = content.as_utf16();
        let num_fences = count_ascii_sequence(units, b"```");
        let structures = markdown_structures(units);
        let has_table = structures.has_table;
        let has_list_item = structures.has_list_item;
        let has_heading = structures.has_heading;
        let has_blockquote = structures.has_blockquote;
        let is_divider = is_divider(units);
        if num_fences > 0
            || has_table
            || has_list_item
            || has_heading
            || has_blockquote
            || is_divider
        {
            self.reset_content_tracking();
        }
        let was_in_code_block = self.in_code_block;
        if !num_fences.is_multiple_of(2) {
            self.in_code_block = !self.in_code_block;
        }
        if was_in_code_block || self.in_code_block || is_divider {
            return false;
        }

        self.stream_content_history.extend_from_slice(units);
        self.truncate_and_update();
        self.analyze_content_chunks_for_loop()
    }

    fn truncate_and_update(&mut self) {
        if self.stream_content_history.len() <= MAX_HISTORY_LENGTH {
            return;
        }
        let cut = self.stream_content_history.len() - MAX_HISTORY_LENGTH;
        self.stream_content_history.drain(0..cut);
        self.last_content_index = self.last_content_index.saturating_sub(cut);
        // Keep the existing buckets and occurrence buffers while sliding the window.
        // Rebuilding the hash table on every small delta repeatedly hashes all keys.
        self.content_stats.retain(|_, indices| {
            indices.retain_mut(|index| {
                if *index < cut {
                    false
                } else {
                    *index -= cut;
                    true
                }
            });
            !indices.is_empty()
        });
    }

    fn analyze_content_chunks_for_loop(&mut self) -> bool {
        while self.last_content_index + CONTENT_CHUNK_SIZE <= self.stream_content_history.len() {
            let idx = self.last_content_index;
            let chunk = RuntimeString::from_utf16(
                self.stream_content_history[idx..idx + CONTENT_CHUNK_SIZE].to_vec(),
            );
            let hash = sha256_runtime(&chunk);
            if is_loop_detected_for_chunk(
                &mut self.content_stats,
                &self.stream_content_history,
                idx,
                &chunk,
                hash,
            ) {
                return true;
            }
            self.last_content_index += 1;
        }
        false
    }
}

fn is_polling_or_wait_tool(tool_name: &RuntimeString) -> bool {
    if crate::tools::is_wait_tool(tool_name) {
        return true;
    }
    let lower = String::from_utf8_lossy(&tool_name.to_node_utf8())
        .trim()
        .to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "yield"
            | "taskoutput"
            | "wait_threads"
            | "waitforteammates"
            | "listpeers"
            | "tasklist"
            | "taskget"
            | "cronlist"
    )
}

fn write_len_prefixed_utf16(value: &RuntimeString, out: &mut Vec<u8>) {
    let units = value.as_utf16();
    out.extend_from_slice(&(units.len() as u64).to_le_bytes());
    for &unit in units {
        out.extend_from_slice(&unit.to_le_bytes());
    }
}

fn canonicalize_runtime_json(value: &RuntimeJson, out: &mut Vec<u8>) {
    match value {
        RuntimeJson::Null => out.push(b'u'),
        RuntimeJson::Bool(flag) => {
            out.push(b'b');
            out.push(u8::from(*flag));
        }
        RuntimeJson::Number(number) => {
            out.push(b'n');
            let bits = if number.as_f64() == 0.0 {
                0.0_f64.to_bits()
            } else {
                number.to_bits()
            };
            out.extend_from_slice(&bits.to_le_bytes());
        }
        RuntimeJson::String(text) => {
            out.push(b's');
            write_len_prefixed_utf16(text, out);
        }
        RuntimeJson::Array(items) => {
            out.push(b'a');
            out.extend_from_slice(&(items.len() as u64).to_le_bytes());
            for item in items {
                canonicalize_runtime_json(item, out);
            }
        }
        RuntimeJson::Object(object) => {
            out.push(b'o');
            let mut entries: Vec<(RuntimeString, &RuntimeJson)> = object.entries().collect();
            entries.sort_by(|(left, _), (right, _)| left.as_utf16().cmp(right.as_utf16()));
            out.extend_from_slice(&(entries.len() as u64).to_le_bytes());
            for (key, val) in entries {
                write_len_prefixed_utf16(&key, out);
                canonicalize_runtime_json(val, out);
            }
        }
    }
}

fn build_tool_call_signature(tool_name: &RuntimeString, args: &RuntimeJson) -> ToolCallSignature {
    let mut canonical_key = Vec::with_capacity(64);
    write_len_prefixed_utf16(tool_name, &mut canonical_key);
    canonicalize_runtime_json(args, &mut canonical_key);
    let mut hasher = Sha256::new();
    hasher.update(&canonical_key);
    let digest = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    ToolCallSignature {
        tool_name: tool_name.clone(),
        canonical_key,
        digest,
        polling: is_polling_or_wait_tool(tool_name),
    }
}

fn hash_tool_results(results: &[ToolResultMessage]) -> String {
    let mut hasher = Sha256::new();
    for result in results {
        hasher.update([u8::from(result.is_error), u8::from(result.skipped)]);
        for block in &result.content {
            match block {
                OutputBlock::Text(text) => {
                    hasher.update(b"t");
                    hasher.update(text.text.to_node_utf8());
                }
                OutputBlock::Image(image) => {
                    hasher.update(b"i");
                    hasher.update(image.base64.to_node_utf8());
                }
            }
        }
        if let Some(native) = &result.native_tool_output {
            let mut canonical = Vec::new();
            canonicalize_runtime_json(native, &mut canonical);
            hasher.update(b"n");
            hasher.update(&canonical);
        }
    }
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn is_loop_detected_for_chunk(
    stats: &mut HashMap<String, Vec<usize>>,
    history: &[u16],
    idx: usize,
    chunk: &RuntimeString,
    hash: String,
) -> bool {
    let existing = match stats.get_mut(&hash) {
        None => {
            stats.insert(hash, vec![idx]);
            return false;
        }
        Some(e) => e,
    };
    // Guard against hash collisions with an exact content compare.
    let first = existing[0];
    let original = RuntimeString::from_utf16(
        history[first..(first + CONTENT_CHUNK_SIZE).min(history.len())].to_vec(),
    );
    if &original != chunk {
        return false;
    }

    existing.push(idx);
    if existing.len() < CONTENT_LOOP_THRESHOLD {
        return false;
    }

    // The recent occurrences must be clustered (small average distance)…
    let recent = &existing[existing.len() - CONTENT_LOOP_THRESHOLD..];
    let avg = (recent[recent.len() - 1] - recent[0]) as f64 / (CONTENT_LOOP_THRESHOLD - 1) as f64;
    if avg > (CONTENT_CHUNK_SIZE * 5) as f64 {
        return false;
    }

    // …AND the periods between occurrences must be mostly identical.
    let mut periods: HashSet<RuntimeString> = HashSet::new();
    for i in 0..recent.len() - 1 {
        periods.insert(RuntimeString::from_utf16(
            history[recent[i]..recent[i + 1]].to_vec(),
        ));
    }
    if periods.len() > CONTENT_LOOP_THRESHOLD / 2 {
        return false;
    }
    true
}

#[derive(Default)]
struct MarkdownStructures {
    has_table: bool,
    has_list_item: bool,
    has_heading: bool,
    has_blockquote: bool,
}

fn markdown_structures(content: &[u16]) -> MarkdownStructures {
    let mut result = MarkdownStructures::default();
    for line in content.split(|unit| *unit == u16::from(b'\n')) {
        let trimmed = line
            .iter()
            .position(|unit| !is_ecmascript_whitespace(*unit))
            .map_or(&[][..], |start| &line[start..]);

        result.has_table |= (trimmed.len() >= 2
            && trimmed.first() == Some(&u16::from(b'|'))
            && trimmed.last() == Some(&u16::from(b'|')))
            || (trimmed.len() >= 3
                && trimmed.iter().all(|unit| {
                    *unit == u16::from(b'|') || *unit == u16::from(b'+') || *unit == u16::from(b'-')
                }));

        result.has_list_item |= trimmed.first().is_some_and(|unit| {
            *unit == u16::from(b'*') || *unit == u16::from(b'-') || *unit == u16::from(b'+')
        }) && trimmed
            .get(1)
            .is_some_and(|unit| is_ecmascript_whitespace(*unit));

        let digit_end = trimmed
            .iter()
            .position(|unit| !(u16::from(b'0')..=u16::from(b'9')).contains(unit))
            .unwrap_or(trimmed.len());
        result.has_list_item |= digit_end > 0
            && trimmed.get(digit_end) == Some(&u16::from(b'.'))
            && trimmed
                .get(digit_end + 1)
                .is_some_and(|unit| is_ecmascript_whitespace(*unit));

        let heading_end = line
            .iter()
            .position(|unit| *unit != u16::from(b'#'))
            .unwrap_or(line.len());
        result.has_heading |= heading_end > 0
            && line
                .get(heading_end)
                .is_some_and(|unit| is_ecmascript_whitespace(*unit));
        result.has_blockquote |= line.first() == Some(&u16::from(b'>'))
            && line
                .get(1)
                .is_some_and(|unit| is_ecmascript_whitespace(*unit));
    }
    result
}

fn is_divider(content: &[u16]) -> bool {
    !content.is_empty()
        && content.iter().all(|unit| {
            *unit == u16::from(b'+')
                || *unit == u16::from(b'-')
                || *unit == u16::from(b'_')
                || *unit == u16::from(b'=')
                || *unit == u16::from(b'*')
                || (0x2500..=0x257f).contains(unit)
        })
}

fn count_ascii_sequence(content: &[u16], needle: &[u8]) -> usize {
    let needle = needle.iter().copied().map(u16::from).collect::<Vec<_>>();
    if needle.is_empty() {
        return 0;
    }
    let mut count = 0;
    let mut offset = 0;
    while offset + needle.len() <= content.len() {
        if content[offset..].starts_with(&needle) {
            count += 1;
            offset += needle.len();
        } else {
            offset += 1;
        }
    }
    count
}

fn is_ecmascript_whitespace(unit: u16) -> bool {
    matches!(
        unit,
        0x0009..=0x000d
            | 0x0020
            | 0x00a0
            | 0x1680
            | 0x2000..=0x200a
            | 0x2028
            | 0x2029
            | 0x202f
            | 0x205f
            | 0x3000
            | 0xfeff
    )
}

fn trim_ecmascript(value: &RuntimeString) -> RuntimeString {
    let units = value.as_utf16();
    let start = units
        .iter()
        .position(|unit| !is_ecmascript_whitespace(*unit))
        .unwrap_or(units.len());
    let end = units
        .iter()
        .rposition(|unit| !is_ecmascript_whitespace(*unit))
        .map_or(start, |index| index + 1);
    value.slice_utf16(start..end)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn add_text(detector: &mut LoopDetector, text: &str) -> LoopCheck {
        detector.add_text(&RuntimeString::from(text))
    }

    #[test]
    fn repeated_tool_boundaries_do_not_create_a_verdict() {
        let mut detector = LoopDetector::new();
        for _ in 0..100 {
            detector.observe_tool_call();
            assert_eq!(detector.result().count, 0);
        }
    }

    #[test]
    fn tool_boundaries_preserve_a_latched_content_verdict_and_strikes() {
        let mut detector = LoopDetector::new();
        assert_eq!(add_text(&mut detector, &"loopy ".repeat(30)).count, 1);
        detector.observe_tool_call();
        assert_eq!(detector.result().count, 1);
        detector.clear_detection();
        detector.observe_tool_call();
        assert_eq!(add_text(&mut detector, &"loopy ".repeat(30)).count, 2);
    }

    #[test]
    fn content_recovery_resets_tracking() {
        let mut d = LoopDetector::new();
        assert_eq!(add_text(&mut d, &"loopy ".repeat(30)).count, 1);
        d.clear_detection();
        assert_eq!(
            add_text(
                &mut d,
                "Now I will take a completely different approach and inspect the config file.",
            )
            .count,
            0
        );
        assert_eq!(d.result().count, 0);
    }

    #[test]
    fn content_continued_chant_strikes_two() {
        let mut d = LoopDetector::new();
        assert_eq!(add_text(&mut d, &"loopy ".repeat(30)).count, 1);
        d.clear_detection();
        assert_eq!(add_text(&mut d, &"loopy ".repeat(30)).count, 2);
    }

    #[test]
    fn tier2_trips_on_chant() {
        let mut d = LoopDetector::new();
        let r = add_text(&mut d, &"loopy ".repeat(30));
        assert_eq!(r.count, 1);
    }

    #[test]
    fn tier2_counts_exact_utf16_units_without_replacing_surrogates() {
        let mut detector = LoopDetector::new();
        let mut units = Vec::new();
        for _ in 0..80 {
            units.extend_from_slice(&[0xd800, u16::from(b'x')]);
        }
        let result = detector.add_text(&RuntimeString::from_utf16(units));
        assert_eq!(result.count, 1);
    }

    #[test]
    fn tier2_no_trip_on_prose() {
        let mut d = LoopDetector::new();
        let prose = "The quick brown fox jumps over the lazy dog while the engine streams a varied, non-repetitive explanation of what it is doing and why, with distinct sentences throughout.";
        assert_eq!(add_text(&mut d, prose).count, 0);
    }

    #[test]
    fn tier2_retains_detection_after_the_content_window_slides() {
        let mut detector = LoopDetector::new();
        let varied = (0..1000)
            .map(|index| format!("unique passage {index:08} contains varied text. "))
            .collect::<String>();
        for chunk in varied.as_bytes().chunks(16) {
            assert_eq!(
                add_text(&mut detector, std::str::from_utf8(chunk).unwrap()).count,
                0
            );
        }
        let verdict = add_text(&mut detector, &"loopy ".repeat(30));
        assert_eq!(verdict.count, 1);
        detector.clear_detection();
        assert_eq!(add_text(&mut detector, &"loopy ".repeat(30)).count, 2);
    }

    #[test]
    fn tier2_no_trip_on_list() {
        let mut d = LoopDetector::new();
        let list: String = (0..30)
            .map(|i| format!("- item number {i} with its own text\n"))
            .collect();
        assert_eq!(add_text(&mut d, &list).count, 0);
    }

    #[test]
    fn tool_call_resets_content_tracking() {
        let mut d = LoopDetector::new();
        add_text(&mut d, &"loopy ".repeat(5));
        d.observe_tool_call();
        assert_eq!(add_text(&mut d, &"loopy ".repeat(5)).count, 0);
    }

    #[test]
    fn reset_clears_content_and_strikes() {
        let mut detector = LoopDetector::new();
        assert_eq!(add_text(&mut detector, &"loopy ".repeat(30)).count, 1);
        detector.reset();
        assert_eq!(detector.result().count, 0);
        assert_eq!(add_text(&mut detector, &"loopy ".repeat(30)).count, 1);
    }

    fn parse_args(raw: &str) -> RuntimeJson {
        crate::json_wire::parse(raw).expect("valid json fixture")
    }

    fn tool_result_text(text: &str, is_error: bool) -> ToolResultMessage {
        ToolResultMessage {
            uuid: "u".into(),
            tool_use_id: "call-1".into(),
            content: vec![OutputBlock::Text(crate::schemas::content::TextBlock {
                text: text.into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            is_error,
            skipped: false,
            tool_kind: None,
            native_tool_output: None,
            output: None,
            extra_user_blocks: None,
        }
    }

    #[test]
    fn identical_tool_calls_with_reordered_keys_trip_two_strike_latch() {
        let mut detector = LoopDetector::new();
        let tool = RuntimeString::from("read");
        let variants = [
            r#"{"path":"src/main.rs","opts":{"limit":50,"offset":1}}"#,
            r#"{"opts":{"offset":1,"limit":50},"path":"src/main.rs"}"#,
        ];
        for step in 0..(TOOL_CALL_LOOP_THRESHOLD - 1) {
            let verdict =
                detector.observe_tool_call_with_args(&tool, &parse_args(variants[step % 2]));
            assert_eq!(verdict.count, 0, "step {step} should not trip yet");
        }
        let strike1 = detector.observe_tool_call_with_args(&tool, &parse_args(variants[1]));
        assert_eq!(strike1.count, 1);
        assert!(
            strike1
                .detail
                .as_ref()
                .is_some_and(|d| String::from_utf8_lossy(&d.to_node_utf8()).contains("read")),
            "detail should name the repeated tool: {:?}",
            strike1.detail
        );

        detector.clear_detection();
        assert_eq!(detector.result().count, 0);

        for step in 0..(TOOL_CALL_LOOP_THRESHOLD - 1) {
            let verdict =
                detector.observe_tool_call_with_args(&tool, &parse_args(variants[step % 2]));
            assert_eq!(
                verdict.count, 0,
                "after clear_detection, step {step} must require a full repeat streak"
            );
        }
        let strike2 = detector.observe_tool_call_with_args(&tool, &parse_args(variants[0]));
        assert_eq!(strike2.count, 2);
    }

    #[test]
    fn paginated_reads_and_reordered_arrays_do_not_false_trigger() {
        let mut detector = LoopDetector::new();
        let read_tool = RuntimeString::from("read");
        for page in 0..30 {
            let args = parse_args(&format!(
                r#"{{"path":"src/large.rs","offset":{},"limit":100}}"#,
                page * 100 + 1
            ));
            assert_eq!(
                detector
                    .observe_tool_call_with_args(&read_tool, &args)
                    .count,
                0
            );
        }

        let list_tool = RuntimeString::from("batch");
        for step in 0..12 {
            let args = if step % 2 == 0 {
                parse_args(r#"{"items":[1,2,3]}"#)
            } else {
                parse_args(r#"{"items":[1,3,2]}"#)
            };
            assert_eq!(
                detector
                    .observe_tool_call_with_args(&list_tool, &args)
                    .count,
                0
            );
        }
    }

    #[test]
    fn polling_tools_use_higher_threshold_and_allow_progressing_output() {
        let mut detector = LoopDetector::new();
        let poll_tool = RuntimeString::from("TaskOutput");
        let args = parse_args(r#"{"task_id":"bg-1"}"#);

        // Progressing status output never trips even beyond the polling threshold.
        for step in 0..(POLLING_TOOL_CALL_LOOP_THRESHOLD + 10) {
            let verdict = detector.observe_tool_call_with_args(&poll_tool, &args);
            assert_eq!(verdict.count, 0, "progressing poll step {step} must pass");
            detector.observe_tool_results(&[tool_result_text(&format!("progress {step}%"), false)]);
        }

        // Stalled identical polling output passes the ordinary threshold (5) and trips at 16.
        let mut stalled = LoopDetector::new();
        for step in 0..(POLLING_TOOL_CALL_LOOP_THRESHOLD - 1) {
            let verdict = stalled.observe_tool_call_with_args(&poll_tool, &args);
            assert_eq!(
                verdict.count, 0,
                "polling tool step {step} should not trip before polling threshold"
            );
            stalled.observe_tool_results(&[tool_result_text("still running", false)]);
        }
        let strike1 = stalled.observe_tool_call_with_args(&poll_tool, &args);
        assert_eq!(strike1.count, 1);
        // If that 16th call actually produced fresh output, the polling strike unwinds.
        stalled.observe_tool_results(&[tool_result_text("finished: exit 0", false)]);
        assert_eq!(stalled.result().count, 0);
    }

    fn push_thinking(
        detector: &mut ThinkingLoopDetector,
        text: &str,
    ) -> Option<ThinkingLoopDetection> {
        detector.push(&RuntimeString::from(text)).cloned()
    }

    #[test]
    fn thinking_loop_single_char_threshold_boundary() {
        let mut below = ThinkingLoopDetector::new();
        assert!(push_thinking(&mut below, &".".repeat(THINKING_LOOP_MIN_MATCH_LEN - 1)).is_none());

        let mut exact = ThinkingLoopDetector::new();
        let hit = push_thinking(&mut exact, &".".repeat(THINKING_LOOP_MIN_MATCH_LEN))
            .expect("exact 192-unit single-char repetition must trigger");
        assert_eq!(hit.period, 1);
        assert_eq!(hit.repeats, THINKING_LOOP_MIN_MATCH_LEN);
        assert_eq!(hit.matched_units, THINKING_LOOP_MIN_MATCH_LEN);
    }

    #[test]
    fn thinking_loop_phrase_min_match_len_and_min_repeats_boundaries() {
        // Period 24: 7 repeats = 168 units (< 192 and < 8 repeats) -> no trigger.
        // 8 repeats = 192 units (exact boundary for both repeats and span) -> trigger.
        let phrase_24 = "Check the next branch.. ";
        assert_eq!(phrase_24.len(), 24);
        let mut detector = ThinkingLoopDetector::new();
        assert!(push_thinking(&mut detector, &phrase_24.repeat(7)).is_none());
        let hit = push_thinking(&mut detector, phrase_24)
            .expect("8th consecutive copy of 24-unit phrase must trigger");
        assert_eq!(hit.period, 24);
        assert_eq!(hit.repeats, 8);
        assert_eq!(hit.matched_units, 192);

        // Period 20: 9 repeats = 180 units (< 192 even though repeats >= 8) -> no trigger.
        // 10 repeats = 200 units (>= 192 and >= 8) -> trigger.
        let phrase_20 = "Wait, let me check. ";
        assert_eq!(phrase_20.len(), 20);
        let mut short_detector = ThinkingLoopDetector::new();
        assert!(push_thinking(&mut short_detector, &phrase_20.repeat(9)).is_none());
        let short_hit = push_thinking(&mut short_detector, phrase_20)
            .expect("10th copy crosses 192-unit span threshold");
        assert_eq!(short_hit.period, 20);
        assert_eq!(short_hit.repeats, 10);
        assert_eq!(short_hit.matched_units, 200);
    }

    #[test]
    fn thinking_loop_max_period_boundary() {
        // Exact max period (48): 7 copies = 336 (< 8 repeats) does not trigger;
        // 8 copies = 384 (<= 512 tail window) triggers.
        let phrase_48 = "Inspecting module state and verifying edge case ";
        assert_eq!(phrase_48.len(), THINKING_LOOP_MAX_PERIOD);
        let mut at_max = ThinkingLoopDetector::new();
        assert!(push_thinking(&mut at_max, &phrase_48.repeat(7)).is_none());
        let hit =
            push_thinking(&mut at_max, phrase_48).expect("8 copies at max period 48 must trigger");
        assert_eq!(hit.period, THINKING_LOOP_MAX_PERIOD);
        assert_eq!(hit.repeats, THINKING_LOOP_MIN_REPEATS);
        assert_eq!(hit.matched_units, 384);

        // Exceeds max period (49) with no smaller period: must not trigger.
        let phrase_49 = "Inspecting module state and verifying edge case! ";
        assert_eq!(phrase_49.len(), THINKING_LOOP_MAX_PERIOD + 1);
        let mut over_max = ThinkingLoopDetector::new();
        assert!(push_thinking(&mut over_max, &phrase_49.repeat(12)).is_none());
    }

    #[test]
    fn thinking_loop_does_not_false_trigger_on_long_varied_or_low_frequency_reasoning() {
        let mut varied = ThinkingLoopDetector::new();
        for step in 0..160 {
            let chunk = format!(
                "Step {step:03}: compare candidate branch {step} against constraint {}, then refine plan.\n",
                step * 7 + 3
            );
            assert!(
                push_thinking(&mut varied, &chunk).is_none(),
                "varied long reasoning must never trigger at step {step}"
            );
        }

        // Low-frequency repetition (7 copies of a 30-char phrase = 210 units, < 8 copies).
        let phrase_30 = "Rechecking the invariant now. ";
        assert_eq!(phrase_30.len(), 30);
        let mut low_freq = ThinkingLoopDetector::new();
        assert!(push_thinking(&mut low_freq, &phrase_30.repeat(7)).is_none());

        // Non-consecutive repetition broken up by varied reasoning must not trigger.
        let mut interleaved = ThinkingLoopDetector::new();
        for round in 0..15 {
            assert!(push_thinking(&mut interleaved, &phrase_30.repeat(3)).is_none());
            assert!(push_thinking(
                &mut interleaved,
                &format!("New observation {round}: narrowing down root cause.\n")
            )
            .is_none());
        }
    }

    #[test]
    fn thinking_loop_triggers_after_long_normal_prefix_across_unaligned_chunks() {
        let mut detector = ThinkingLoopDetector::new();
        for step in 0..60 {
            let prefix = format!("Analyzing path {step:02} with distinct details and checks. ");
            assert!(push_thinking(&mut detector, &prefix).is_none());
        }
        // Now stream a 16-char chant in unaligned 7-char chunks.
        let chant = "Wait a second.. ".repeat(14); // 224 chars
        let mut triggered = None;
        for chunk in chant.as_bytes().chunks(7) {
            if let Some(hit) = push_thinking(&mut detector, std::str::from_utf8(chunk).unwrap()) {
                triggered = Some(hit);
                break;
            }
        }
        let hit = triggered.expect("sliding tail window must catch chant after long normal prefix");
        assert_eq!(hit.period, 16);
        assert!(hit.repeats >= 12);
        assert!(hit.matched_units >= THINKING_LOOP_MIN_MATCH_LEN);
        assert!(detector.result().is_some());
    }

    #[test]
    fn thinking_loop_handles_cjk_and_whitespace_chants() {
        // 6-char CJK phrase: 31 copies = 186 units (< 192) no trigger; 32 copies = 192 triggers.
        let cjk = "继续核对细节";
        assert_eq!(cjk.encode_utf16().count(), 6);
        let mut cjk_detector = ThinkingLoopDetector::new();
        assert!(push_thinking(&mut cjk_detector, &cjk.repeat(31)).is_none());
        let hit = push_thinking(&mut cjk_detector, cjk).expect("32nd CJK copy reaches 192 units");
        assert_eq!(hit.period, 6);
        assert_eq!(hit.repeats, 32);
        assert_eq!(
            hit.format_detail(),
            RuntimeString::from("repeating thinking: \"继续核对细节…\"")
        );

        let mut ws_detector = ThinkingLoopDetector::new();
        let ws_hit = push_thinking(&mut ws_detector, &"\n".repeat(THINKING_LOOP_MIN_MATCH_LEN))
            .expect("192 newlines in pure thinking must trigger");
        assert_eq!(
            ws_hit.format_detail(),
            RuntimeString::from("repeating whitespace in thinking")
        );
    }
}
