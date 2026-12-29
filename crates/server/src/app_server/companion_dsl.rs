//! Compact single-line action DSL parser and incremental stream dispatcher
//! for Screen Companion realtime sessions.
//!
//! Streaming model text deltas are buffered per response and parsed as soon as
//! each complete newline-terminated instruction arrives, allowing safe desktop
//! actions to dispatch asynchronously well before `response.completed` while
//! preserving strict deduplication, confirmation gates, and emergency cancellation.

use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

const MAX_RESPONSE_BUFFER_BYTES: usize = 64 * 1024;
const MAX_LINE_BYTES: usize = 4096;
const MAX_WAIT_MS: u64 = 5000;
const MAX_CONFIRM_MS: u64 = 30_000;
const MAX_TEXT_CHARS: usize = 2000;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct CompactDslAction {
    pub kind: String,
    pub payload: Value,
    pub requires_confirmation: bool,
    pub raw_line: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct CompactDslDispatch {
    pub response_id: String,
    pub action_id: String,
    pub seq: u64,
    pub dispatched_at_ms: u64,
    pub action: CompactDslAction,
}

impl CompactDslDispatch {
    pub(super) fn to_event_json(&self) -> Value {
        json!({
            "type": "companion.dsl.action",
            "responseId": self.response_id,
            "actionId": self.action_id,
            "seq": self.seq,
            "dispatchedAtMs": self.dispatched_at_ms,
            "requiresConfirmation": self.action.requires_confirmation,
            "action": {
                "kind": self.action.kind,
                "payload": self.action.payload,
                "requiresConfirmation": self.action.requires_confirmation,
                "rawLine": self.action.raw_line,
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct CompactDslCompletion {
    pub response_id: String,
    pub trailing_dispatches: Vec<CompactDslDispatch>,
    pub completed_at_ms: u64,
    pub total_actions: u64,
    pub deduped_count: usize,
    pub cancelled: bool,
}

impl CompactDslCompletion {
    pub(super) fn to_event_json(&self) -> Value {
        json!({
            "type": "companion.dsl.completed",
            "responseId": self.response_id,
            "completedAtMs": self.completed_at_ms,
            "totalActions": self.total_actions,
            "dedupedCount": self.deduped_count,
            "cancelled": self.cancelled,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct CompactDslCancellation {
    pub response_ids: Vec<String>,
    pub cancelled_at_ms: u64,
    pub reason: String,
}

impl CompactDslCancellation {
    pub(super) fn to_event_json(&self) -> Value {
        json!({
            "type": "companion.dsl.cancelled",
            "responseIds": self.response_ids,
            "cancelledAtMs": self.cancelled_at_ms,
            "reason": self.reason,
        })
    }
}

fn parse_point(token: &str) -> Option<(f64, f64)> {
    let (xs, ys) = token.split_once(',')?;
    let x: f64 = xs.trim().parse().ok()?;
    let y: f64 = ys.trim().parse().ok()?;
    if !x.is_finite() || !y.is_finite() {
        return None;
    }
    if !(-16384.0..=32768.0).contains(&x) || !(-16384.0..=32768.0).contains(&y) {
        return None;
    }
    Some((x, y))
}

fn parse_two_coords(rest: &str) -> Option<(f64, f64, &str)> {
    let trimmed = rest.trim_start();
    if trimmed.is_empty() {
        return None;
    }
    let first_end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
    let first = &trimmed[..first_end];
    if let Some((x, y)) = parse_point(first) {
        return Some((x, y, trimmed[first_end..].trim_start()));
    }
    let x: f64 = first.parse().ok()?;
    let after_first = trimmed[first_end..].trim_start();
    let second_end = after_first
        .find(char::is_whitespace)
        .unwrap_or(after_first.len());
    let second = &after_first[..second_end];
    let y: f64 = second.parse().ok()?;
    if !x.is_finite() || !y.is_finite() {
        return None;
    }
    Some((x, y, after_first[second_end..].trim_start()))
}

fn unescape_dsl_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('r') => out.push('\r'),
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn is_high_risk_key_combo(combo: &str) -> bool {
    let normalized = combo.trim().to_ascii_lowercase().replace(' ', "");
    matches!(
        normalized.as_str(),
        "cmd+q"
            | "command+q"
            | "meta+q"
            | "cmd+w"
            | "command+w"
            | "meta+w"
            | "alt+f4"
            | "cmd+backspace"
            | "cmd+delete"
            | "command+backspace"
            | "command+delete"
            | "cmd+shift+backspace"
            | "cmd+shift+delete"
    )
}

/// Parses a single compact-line Screen Companion DSL command.
/// Returns `None` for blank lines, comments, prose, or invalid syntax.
pub(super) fn parse_compact_dsl_line(line: &str) -> Option<CompactDslAction> {
    let raw = line.trim();
    if raw.is_empty()
        || raw.len() > MAX_LINE_BYTES
        || raw.starts_with('#')
        || raw.starts_with("//")
        || raw.starts_with("```")
    {
        return None;
    }
    let normalized_raw = raw
        .strip_prefix("dsl:")
        .or_else(|| raw.strip_prefix("DSL:"))
        .map(str::trim_start)
        .unwrap_or(raw);
    let mut parts = normalized_raw.splitn(2, char::is_whitespace);
    let verb = parts.next()?.to_ascii_lowercase();
    let rest = parts.next().unwrap_or("").trim();

    match verb.as_str() {
        "move" => {
            let (x, y, tail) = parse_two_coords(rest)?;
            if !tail.is_empty() {
                return None;
            }
            Some(CompactDslAction {
                kind: "move".into(),
                payload: json!({ "x": x, "y": y }),
                requires_confirmation: false,
                raw_line: normalized_raw.into(),
            })
        }
        "click" => {
            if rest.is_empty() {
                return Some(CompactDslAction {
                    kind: "click".into(),
                    payload: json!({ "button": "left", "clickCount": 1 }),
                    requires_confirmation: false,
                    raw_line: normalized_raw.into(),
                });
            }
            let (coords, tail) = match parse_two_coords(rest) {
                Some((x, y, remaining)) => (Some((x, y)), remaining),
                None => (None, rest),
            };
            let mut button = "left";
            let mut click_count = 1u64;
            let mut confirm = false;
            for token in tail.split_whitespace() {
                match token.to_ascii_lowercase().as_str() {
                    "left" => button = "left",
                    "right" => button = "right",
                    "double" => click_count = 2,
                    "triple" => click_count = 3,
                    "confirm" => confirm = true,
                    _ => return None,
                }
            }
            let mut payload = json!({
                "button": button,
                "clickCount": click_count,
            });
            if let Some((x, y)) = coords {
                payload["x"] = json!(x);
                payload["y"] = json!(y);
            }
            Some(CompactDslAction {
                kind: "click".into(),
                payload,
                requires_confirmation: confirm,
                raw_line: normalized_raw.into(),
            })
        }
        "drag" => {
            let (x1, y1, after_first) = parse_two_coords(rest)?;
            let (x2, y2, tail) = parse_two_coords(after_first)?;
            if !tail.is_empty() {
                return None;
            }
            Some(CompactDslAction {
                kind: "drag".into(),
                payload: json!({ "fromX": x1, "fromY": y1, "toX": x2, "toY": y2 }),
                requires_confirmation: false,
                raw_line: normalized_raw.into(),
            })
        }
        "scroll" => {
            let (x, y, after_first) = parse_two_coords(rest)?;
            let (dx, dy, tail) = parse_two_coords(after_first)?;
            if !tail.is_empty() {
                return None;
            }
            Some(CompactDslAction {
                kind: "scroll".into(),
                payload: json!({ "x": x, "y": y, "deltaX": dx, "deltaY": dy }),
                requires_confirmation: false,
                raw_line: normalized_raw.into(),
            })
        }
        "type" => {
            if rest.is_empty() {
                return None;
            }
            let text = unescape_dsl_text(rest);
            if text.chars().count() > MAX_TEXT_CHARS {
                return None;
            }
            Some(CompactDslAction {
                kind: "type".into(),
                payload: json!({ "text": text }),
                requires_confirmation: false,
                raw_line: normalized_raw.into(),
            })
        }
        "key" => {
            if rest.is_empty() || rest.len() > 64 {
                return None;
            }
            let combo = rest.to_string();
            let high_risk = is_high_risk_key_combo(&combo);
            Some(CompactDslAction {
                kind: "key".into(),
                payload: json!({ "combo": combo }),
                requires_confirmation: high_risk,
                raw_line: normalized_raw.into(),
            })
        }
        "wait" => {
            let ms: u64 = rest.trim_end_matches("ms").trim().parse().ok()?;
            if ms == 0 || ms > MAX_WAIT_MS {
                return None;
            }
            Some(CompactDslAction {
                kind: "wait".into(),
                payload: json!({ "durationMs": ms }),
                requires_confirmation: false,
                raw_line: normalized_raw.into(),
            })
        }
        "open" => {
            if rest.is_empty() {
                return None;
            }
            if rest.starts_with("http://") || rest.starts_with("https://") {
                return Some(CompactDslAction {
                    kind: "open_url".into(),
                    payload: json!({ "url": rest }),
                    requires_confirmation: false,
                    raw_line: normalized_raw.into(),
                });
            }
            if let Some(app_name) = rest
                .strip_prefix("app ")
                .or_else(|| rest.strip_prefix("APP "))
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(CompactDslAction {
                    kind: "open_app".into(),
                    payload: json!({ "app": app_name }),
                    requires_confirmation: false,
                    raw_line: normalized_raw.into(),
                });
            }
            None
        }
        "confirm" => {
            let mut confirm_parts = rest.splitn(2, char::is_whitespace);
            let timeout_ms: u64 = confirm_parts.next()?.trim_end_matches("ms").parse().ok()?;
            if timeout_ms == 0 || timeout_ms > MAX_CONFIRM_MS {
                return None;
            }
            let after_timeout = confirm_parts.next()?.trim_start();
            let (x, y, label) = parse_two_coords(after_timeout)?;
            let label = if label.is_empty() {
                "Confirm action"
            } else {
                label
            };
            Some(CompactDslAction {
                kind: "confirm".into(),
                payload: json!({
                    "timeoutMs": timeout_ms,
                    "x": x,
                    "y": y,
                    "label": label,
                }),
                requires_confirmation: true,
                raw_line: normalized_raw.into(),
            })
        }
        "guide" => {
            if rest.eq_ignore_ascii_case("clear") {
                return Some(CompactDslAction {
                    kind: "guide".into(),
                    payload: json!({ "clear": true }),
                    requires_confirmation: false,
                    raw_line: normalized_raw.into(),
                });
            }
            let mut gparts = rest.splitn(2, char::is_whitespace);
            let shape = gparts.next()?.to_ascii_lowercase();
            let grest = gparts.next().unwrap_or("").trim();
            match shape.as_str() {
                "ring" => {
                    let (x, y, tail) = parse_two_coords(grest)?;
                    let mut tparts = tail.splitn(2, char::is_whitespace);
                    let radius: f64 = tparts.next().and_then(|s| s.parse().ok()).unwrap_or(36.0);
                    let label = tparts.next().unwrap_or("").trim();
                    Some(CompactDslAction {
                        kind: "guide".into(),
                        payload: json!({
                            "shape": "ring",
                            "x": x,
                            "y": y,
                            "radius": radius.clamp(8.0, 400.0),
                            "label": label,
                        }),
                        requires_confirmation: false,
                        raw_line: normalized_raw.into(),
                    })
                }
                "box" => {
                    let (x, y, after_xy) = parse_two_coords(grest)?;
                    let (w, h, label) = parse_two_coords(after_xy)?;
                    Some(CompactDslAction {
                        kind: "guide".into(),
                        payload: json!({
                            "shape": "box",
                            "x": x,
                            "y": y,
                            "width": w.clamp(8.0, 4096.0),
                            "height": h.clamp(8.0, 4096.0),
                            "label": label.trim(),
                        }),
                        requires_confirmation: false,
                        raw_line: normalized_raw.into(),
                    })
                }
                _ => None,
            }
        }
        _ => None,
    }
}

#[derive(Default)]
struct ResponseDslBuffer {
    buffer: String,
    next_seq: u64,
    emitted_raw_lines: Vec<String>,
    emitted_ids: HashSet<String>,
    deduped_count: usize,
    cancelled: bool,
    completed: bool,
}

impl ResponseDslBuffer {
    fn emit_line(&mut self, response_id: &str, raw_line: &str) -> Option<CompactDslDispatch> {
        if self.cancelled {
            return None;
        }
        let action = parse_compact_dsl_line(raw_line)?;
        let seq = self.next_seq + 1;
        let action_id = format!("{response_id}:{seq}");
        if !self.emitted_ids.insert(action_id.clone()) {
            self.deduped_count += 1;
            return None;
        }
        self.next_seq = seq;
        self.emitted_raw_lines.push(action.raw_line.clone());
        Some(CompactDslDispatch {
            response_id: response_id.to_string(),
            action_id,
            seq,
            dispatched_at_ms: now_ms(),
            action,
        })
    }
}

#[derive(Default)]
pub(super) struct CompactDslStreamState {
    responses: HashMap<String, ResponseDslBuffer>,
    active_order: Vec<String>,
}

impl CompactDslStreamState {
    pub(super) fn new() -> Self {
        Self::default()
    }

    fn entry_mut(&mut self, response_id: &str) -> &mut ResponseDslBuffer {
        if !self.responses.contains_key(response_id) {
            self.active_order.push(response_id.to_string());
            if self.active_order.len() > 32 {
                let oldest = self.active_order.remove(0);
                self.responses.remove(&oldest);
            }
        }
        self.responses.entry(response_id.to_string()).or_default()
    }

    /// Feeds an incremental text delta for `response_id` and returns every
    /// newly completed valid DSL action line immediately.
    pub(super) fn push_delta(&mut self, response_id: &str, delta: &str) -> Vec<CompactDslDispatch> {
        if delta.is_empty() {
            return Vec::new();
        }
        let entry = self.entry_mut(response_id);
        if entry.cancelled || entry.completed {
            return Vec::new();
        }
        if entry.buffer.len() + delta.len() > MAX_RESPONSE_BUFFER_BYTES {
            entry.buffer.clear();
            return Vec::new();
        }
        entry.buffer.push_str(delta);

        let mut dispatches = Vec::new();
        while let Some(newline_idx) = entry.buffer.find('\n') {
            let line = entry.buffer[..newline_idx]
                .trim_end_matches('\r')
                .to_string();
            entry.buffer.drain(..=newline_idx);
            if let Some(dispatch) = entry.emit_line(response_id, &line) {
                dispatches.push(dispatch);
            }
        }
        dispatches
    }

    /// Flushes any trailing unterminated line and deduplicates against any
    /// final full text snapshot emitted on `response.output_text.done` / `response.completed`.
    pub(super) fn finish_response(
        &mut self,
        response_id: &str,
        full_text: Option<&str>,
    ) -> Option<CompactDslCompletion> {
        let entry = self.responses.get_mut(response_id)?;
        if entry.completed {
            return None;
        }
        entry.completed = true;
        if entry.cancelled {
            entry.buffer.clear();
            return Some(CompactDslCompletion {
                response_id: response_id.to_string(),
                trailing_dispatches: Vec::new(),
                completed_at_ms: now_ms(),
                total_actions: entry.next_seq,
                deduped_count: entry.deduped_count,
                cancelled: true,
            });
        }

        let mut trailing_dispatches = Vec::new();
        if !entry.buffer.trim().is_empty() {
            let tail = std::mem::take(&mut entry.buffer);
            if let Some(dispatch) = entry.emit_line(response_id, &tail) {
                trailing_dispatches.push(dispatch);
            }
        } else {
            entry.buffer.clear();
        }

        if let Some(full) = full_text {
            let parsed_lines: Vec<String> = full
                .lines()
                .filter_map(|line| parse_compact_dsl_line(line).map(|a| a.raw_line))
                .collect();
            let already = entry.emitted_raw_lines.len();
            if parsed_lines.len() <= already {
                entry.deduped_count += parsed_lines.len();
            } else {
                // Count already-emitted prefix as deduped and emit only any missing suffix.
                let prefix_matches = parsed_lines
                    .iter()
                    .zip(entry.emitted_raw_lines.iter())
                    .take_while(|(a, b)| a == b)
                    .count();
                entry.deduped_count += prefix_matches;
                for line in parsed_lines.into_iter().skip(prefix_matches.max(already)) {
                    if let Some(dispatch) = entry.emit_line(response_id, &line) {
                        trailing_dispatches.push(dispatch);
                    }
                }
            }
        }

        Some(CompactDslCompletion {
            response_id: response_id.to_string(),
            trailing_dispatches,
            completed_at_ms: now_ms(),
            total_actions: entry.next_seq,
            deduped_count: entry.deduped_count,
            cancelled: false,
        })
    }

    /// Cancels a single response (or all active non-completed responses when
    /// `response_id` is `None`), clearing partial buffers so zero further lines leak.
    pub(super) fn cancel(
        &mut self,
        response_id: Option<&str>,
        reason: &str,
    ) -> Option<CompactDslCancellation> {
        let mut cancelled_ids = Vec::new();
        if let Some(id) = response_id {
            let entry = self.entry_mut(id);
            if !entry.cancelled {
                entry.cancelled = true;
                entry.buffer.clear();
                cancelled_ids.push(id.to_string());
            }
        } else {
            for (id, entry) in self.responses.iter_mut() {
                if !entry.cancelled && !entry.completed {
                    entry.cancelled = true;
                    entry.buffer.clear();
                    cancelled_ids.push(id.clone());
                }
            }
        }
        if cancelled_ids.is_empty() {
            return None;
        }
        cancelled_ids.sort();
        Some(CompactDslCancellation {
            response_ids: cancelled_ids,
            cancelled_at_ms: now_ms(),
            reason: reason.to_string(),
        })
    }

    /// Processes a realtime provider event JSON and returns the ordered list of
    /// `companion.dsl.*` events to publish immediately.
    pub(super) fn process_realtime_event(&mut self, event: &Value) -> Vec<Value> {
        let kind = event["type"].as_str().unwrap_or("");
        let response_id = event["response_id"]
            .as_str()
            .or_else(|| event.pointer("/response/id").and_then(Value::as_str))
            .or_else(|| event["item_id"].as_str())
            .unwrap_or("default");

        match kind {
            "response.output_text.delta"
            | "response.text.delta"
            | "response.companion_dsl.delta" => {
                let Some(delta) = event["delta"].as_str() else {
                    return Vec::new();
                };
                self.push_delta(response_id, delta)
                    .into_iter()
                    .map(|d| d.to_event_json())
                    .collect()
            }
            "response.output_text.done" | "response.text.done" => {
                let full_text = event["text"].as_str();
                let mut out = Vec::new();
                if let Some(completion) = self.finish_response(response_id, full_text) {
                    for d in &completion.trailing_dispatches {
                        out.push(d.to_event_json());
                    }
                    out.push(completion.to_event_json());
                }
                out
            }
            "response.done" | "response.completed" => {
                let status = event
                    .pointer("/response/status")
                    .and_then(Value::as_str)
                    .unwrap_or("completed");
                if status == "cancelled" {
                    return self
                        .cancel(Some(response_id), "response_cancelled")
                        .map(|c| vec![c.to_event_json()])
                        .unwrap_or_default();
                }
                let mut out = Vec::new();
                if let Some(completion) = self.finish_response(response_id, None) {
                    for d in &completion.trailing_dispatches {
                        out.push(d.to_event_json());
                    }
                    out.push(completion.to_event_json());
                }
                out
            }
            "response.cancelled" => self
                .cancel(Some(response_id), "response_cancelled")
                .map(|c| vec![c.to_event_json()])
                .unwrap_or_default(),
            "input_audio_buffer.speech_started" => self
                .cancel(None, "speech_interrupt")
                .map(|c| vec![c.to_event_json()])
                .unwrap_or_default(),
            _ => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_compact_dsl_actions_and_tags_high_risk_confirm() {
        let mv = parse_compact_dsl_line("move 420,310").expect("move");
        assert_eq!(mv.kind, "move");
        assert!(!mv.requires_confirmation);
        assert_eq!(mv.payload, json!({"x": 420.0, "y": 310.0}));

        let clk = parse_compact_dsl_line("click 420,310 double").expect("click");
        assert_eq!(clk.kind, "click");
        assert_eq!(clk.payload["clickCount"], 2);
        assert!(!clk.requires_confirmation);

        let risky_key = parse_compact_dsl_line("key Cmd+Q").expect("key");
        assert_eq!(risky_key.kind, "key");
        assert!(risky_key.requires_confirmation);

        let confirm = parse_compact_dsl_line("confirm 1500 500,340 Send message").expect("confirm");
        assert_eq!(confirm.kind, "confirm");
        assert!(confirm.requires_confirmation);
        assert_eq!(confirm.payload["timeoutMs"], 1500);
        assert_eq!(confirm.payload["label"], "Send message");

        assert!(parse_compact_dsl_line("# comment line").is_none());
        assert!(parse_compact_dsl_line("Sure, I will click that now.").is_none());
        assert!(parse_compact_dsl_line("wait 999999").is_none());
    }

    #[test]
    fn streaming_parser_splits_chunks_dedupes_done_replay_and_blocks_post_cancel() {
        let mut parser = CompactDslStreamState::new();
        let d1 = parser.push_delta("resp-1", "move 100,");
        assert!(d1.is_empty());
        let d2 = parser.push_delta("resp-1", "200\nclick 100,200\ntyp");
        assert_eq!(d2.len(), 2);
        assert_eq!(d2[0].action_id, "resp-1:1");
        assert_eq!(d2[1].action_id, "resp-1:2");

        let d3 = parser.push_delta("resp-1", "e hello world\n");
        assert_eq!(d3.len(), 1);
        assert_eq!(d3[0].action_id, "resp-1:3");
        assert_eq!(d3[0].action.payload["text"], "hello world");

        // Replaying the full text on output_text.done must emit zero duplicates.
        let completion = parser
            .finish_response(
                "resp-1",
                Some("move 100,200\nclick 100,200\ntype hello world\n"),
            )
            .expect("completion");
        assert!(completion.trailing_dispatches.is_empty());
        assert_eq!(completion.total_actions, 3);
        assert_eq!(completion.deduped_count, 3);

        // Emergency cancel must block all subsequent deltas for that response.
        let c1 = parser.push_delta("resp-2", "move 10,20\n");
        assert_eq!(c1.len(), 1);
        let cancel = parser
            .cancel(Some("resp-2"), "escape_stop")
            .expect("cancelled");
        assert_eq!(cancel.response_ids, vec!["resp-2".to_string()]);
        let leaked = parser.push_delta("resp-2", "click 10,20\nkey Return\n");
        assert!(leaked.is_empty());
    }
}
