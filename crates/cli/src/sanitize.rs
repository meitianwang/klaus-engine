//! Visible escaping of control, zero-width, and bidirectional format characters
//! in interactive approval and elicitation prompts.
//!
//! Untrusted tool arguments and server prompts can carry carriage returns,
//! terminal escape sequences, backspaces, C1 controls, isolated zero-width
//! characters, or bidirectional overrides that make the displayed text diverge
//! from the bytes that would actually execute. Rendering those code points as
//! explicit ASCII escape sequences keeps terminal prompts honest while leaving
//! wire payloads, normal CJK text, newlines, and valid Emoji ZWJ sequences
//! intact.

use std::fmt::Write as _;

use klaus_agent_core::runtime_values::{RuntimeJson, RuntimeString};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SanitizedText {
    pub text: String,
    pub escaped: bool,
}

fn decode_utf16_code_points(units: &[u16]) -> Vec<u32> {
    let mut out = Vec::with_capacity(units.len());
    let mut index = 0;
    while index < units.len() {
        let unit = units[index];
        if (0xD800..=0xDBFF).contains(&unit)
            && units
                .get(index + 1)
                .is_some_and(|&low| (0xDC00..=0xDFFF).contains(&low))
        {
            let low = units[index + 1];
            let high_bits = u32::from(unit - 0xD800) << 10;
            let low_bits = u32::from(low - 0xDC00);
            out.push(0x10000 + high_bits + low_bits);
            index += 2;
            continue;
        }
        out.push(u32::from(unit));
        index += 1;
    }
    out
}

fn is_emoji_zwj_modifier(cp: u32) -> bool {
    cp == 0xFE0E || cp == 0xFE0F || (0x1F3FB..=0x1F3FF).contains(&cp)
}

fn is_emoji_zwj_pictograph(cp: u32) -> bool {
    (0x2600..=0x27BF).contains(&cp)
        || (0x2B00..=0x2BFF).contains(&cp)
        || ((0x1F000..=0x1FAFF).contains(&cp) && !(0x1F3FB..=0x1F3FF).contains(&cp))
}

fn is_valid_emoji_zwj_at(cps: &[u32], index: usize) -> bool {
    if cps.get(index) != Some(&0x200D) {
        return false;
    }
    let Some(&right) = cps.get(index + 1) else {
        return false;
    };
    if !is_emoji_zwj_pictograph(right) || index == 0 {
        return false;
    }
    let mut left = index - 1;
    let mut skipped = 0;
    while skipped < 2 && is_emoji_zwj_modifier(cps[left]) {
        if left == 0 {
            return false;
        }
        left -= 1;
        skipped += 1;
    }
    is_emoji_zwj_pictograph(cps[left])
}

fn is_bmp_invisible_or_bidi_hazard(cp: u32) -> bool {
    (0x0080..=0x009F).contains(&cp)
        || cp == 0x061C
        || matches!(cp, 0x200B | 0x200C | 0x200E | 0x200F)
        || (0x2028..=0x202E).contains(&cp)
        || (0x2060..=0x206F).contains(&cp)
        || (0xD800..=0xDFFF).contains(&cp)
        || cp == 0xFEFF
        || (0xFFF9..=0xFFFB).contains(&cp)
        || cp == 0xFFFD
}

fn escape_code_points_visible(cps: &[u32], single_line: bool) -> SanitizedText {
    let mut out = String::with_capacity(cps.len());
    let mut escaped = false;
    for (index, &cp) in cps.iter().enumerate() {
        match cp {
            0x000A => {
                out.push(if single_line { ' ' } else { '\n' });
            }
            0x0009 => {
                out.push_str("\\t");
                escaped = true;
            }
            0x000D => {
                out.push_str("\\r");
                escaped = true;
            }
            0x0000..=0x0008 | 0x000B..=0x000C | 0x000E..=0x001F | 0x007F => {
                let _ = write!(out, "\\x{cp:02x}");
                escaped = true;
            }
            0x200D => {
                if is_valid_emoji_zwj_at(cps, index) {
                    out.push('\u{200d}');
                } else {
                    out.push_str("\\u200d");
                    escaped = true;
                }
            }
            cp if is_bmp_invisible_or_bidi_hazard(cp) => {
                let _ = write!(out, "\\u{cp:04x}");
                escaped = true;
            }
            0xE0000..=0xE007F => {
                let _ = write!(out, "\\u{{{cp:x}}}");
                escaped = true;
            }
            cp => {
                if let Some(ch) = char::from_u32(cp) {
                    out.push(ch);
                }
            }
        }
    }
    SanitizedText { text: out, escaped }
}

/// Render plain text with control, zero-width, and bidirectional spoofing
/// characters revealed as explicit escape sequences.
pub fn escape_visible_text(text: &str, single_line: bool) -> SanitizedText {
    let cps: Vec<u32> = text.chars().map(u32::from).collect();
    escape_code_points_visible(&cps, single_line)
}

/// Render a wire [`RuntimeString`] without losing unpaired UTF-16 surrogates to
/// `U+FFFD` before escaping.
pub fn escape_runtime_string(value: &RuntimeString, single_line: bool) -> SanitizedText {
    let cps = decode_utf16_code_points(value.as_utf16());
    escape_code_points_visible(&cps, single_line)
}

/// Reveal DEL, C1 controls, isolated zero-width characters, bidirectional
/// controls, BOM, replacement characters, and Unicode Tags inside an already
/// serialized JSON preview using RFC 8259 `\uXXXX` escapes.
pub fn escape_json_controls(json_text: &str) -> SanitizedText {
    let cps: Vec<u32> = json_text.chars().map(u32::from).collect();
    let mut out = String::with_capacity(json_text.len());
    let mut escaped = false;
    for (index, &cp) in cps.iter().enumerate() {
        match cp {
            0x000A => out.push('\n'),
            0x0008 => {
                out.push_str("\\b");
                escaped = true;
            }
            0x0009 => {
                out.push_str("\\t");
                escaped = true;
            }
            0x000C => {
                out.push_str("\\f");
                escaped = true;
            }
            0x000D => {
                out.push_str("\\r");
                escaped = true;
            }
            0x0000..=0x0007 | 0x000B | 0x000E..=0x001F | 0x007F => {
                let _ = write!(out, "\\u{cp:04x}");
                escaped = true;
            }
            0x200D => {
                if is_valid_emoji_zwj_at(&cps, index) {
                    out.push('\u{200d}');
                } else {
                    out.push_str("\\u200d");
                    escaped = true;
                }
            }
            cp if is_bmp_invisible_or_bidi_hazard(cp) => {
                let _ = write!(out, "\\u{cp:04x}");
                escaped = true;
            }
            0xE0000..=0xE007F => {
                let adjusted = cp - 0x10000;
                let hi = 0xD800 + (adjusted >> 10);
                let lo = 0xDC00 + (adjusted & 0x3FF);
                let _ = write!(out, "\\u{hi:04x}\\u{lo:04x}");
                escaped = true;
            }
            cp => {
                if let Some(ch) = char::from_u32(cp) {
                    out.push(ch);
                }
            }
        }
    }
    SanitizedText { text: out, escaped }
}

/// Inspect a [`RuntimeJson`] tree before serialization so control characters
/// that `JSON.stringify` escapes (such as `\r`, `\t`, `\x08`, or `\x1b`) are
/// still recognized as spoofing hazards on the approval prompt.
pub fn runtime_json_has_hazards(value: &RuntimeJson) -> bool {
    match value {
        RuntimeJson::Null | RuntimeJson::Bool(_) | RuntimeJson::Number(_) => false,
        RuntimeJson::String(s) => escape_runtime_string(s, false).escaped,
        RuntimeJson::Array(items) => items.iter().any(runtime_json_has_hazards),
        RuntimeJson::Object(entries) => entries.entries().any(|(key, val)| {
            escape_runtime_string(&key, false).escaped || runtime_json_has_hazards(val)
        }),
    }
}

/// Strip invisible/bidirectional format characters and collapse control/line
/// separators into single spaces for single-line notification labels.
pub fn strip_notification_label(text: &str) -> String {
    let cps: Vec<u32> = text.chars().map(u32::from).collect();
    let mut out = String::with_capacity(text.len());
    let mut last_was_space = true;
    let push_space = |buf: &mut String, prev_space: &mut bool| {
        if !*prev_space {
            buf.push(' ');
            *prev_space = true;
        }
    };
    for (index, &cp) in cps.iter().enumerate() {
        match cp {
            0x0000..=0x001F | 0x007F | 0x0080..=0x009F | 0x2028..=0x2029 => {
                push_space(&mut out, &mut last_was_space);
            }
            0x200D => {
                if is_valid_emoji_zwj_at(&cps, index) {
                    out.push('\u{200d}');
                    last_was_space = false;
                }
            }
            0x061C
            | 0x200B
            | 0x200C
            | 0x200E
            | 0x200F
            | 0x202A..=0x202E
            | 0x2060..=0x206F
            | 0xD800..=0xDFFF
            | 0xFEFF
            | 0xFFF9..=0xFFFB
            | 0xE0000..=0xE007F => {}
            cp => {
                if let Some(ch) = char::from_u32(cp) {
                    if ch.is_whitespace() {
                        push_space(&mut out, &mut last_was_space);
                    } else {
                        out.push(ch);
                        last_was_space = false;
                    }
                }
            }
        }
    }
    if out.ends_with(' ') {
        out.pop();
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::text;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct VectorSuite {
        cases: Vec<VectorCase>,
        approval_cards: Vec<ApprovalCardVector>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct VectorCase {
        name: String,
        input: String,
        visible_multiline: String,
        visible_single_line: String,
        json_encoded: String,
        notification_label: String,
        escaped: bool,
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct ApprovalCardVector {
        name: String,
        tool_name: String,
        message: String,
        command: String,
        raw_command_preserved: String,
        mobile_summary_display: String,
        message_display: String,
        escaped: bool,
    }

    #[test]
    fn shared_escape_vectors_match_all_modes() {
        let raw = include_str!("../tests/fixtures/approval-display-escape-vectors.json");
        let suite: VectorSuite = serde_json::from_str(raw).expect("valid shared escape vectors");
        assert!(!suite.cases.is_empty());

        for case in &suite.cases {
            let multiline = escape_visible_text(&case.input, false);
            assert_eq!(
                multiline.text, case.visible_multiline,
                "visibleMultiline mismatch in case {}",
                case.name
            );
            assert_eq!(
                multiline.escaped, case.escaped,
                "escaped flag mismatch in case {}",
                case.name
            );

            let runtime_multiline =
                escape_runtime_string(&RuntimeString::from(case.input.as_str()), false);
            assert_eq!(
                runtime_multiline, multiline,
                "RuntimeString multiline mismatch in case {}",
                case.name
            );

            let single_line = escape_visible_text(&case.input, true);
            assert_eq!(
                single_line.text, case.visible_single_line,
                "visibleSingleLine mismatch in case {}",
                case.name
            );
            assert_eq!(
                single_line.escaped, case.escaped,
                "single-line escaped flag mismatch in case {}",
                case.name
            );

            let wire_json = RuntimeJson::String(RuntimeString::from(case.input.as_str()));
            let encoded = escape_json_controls(&text::json_line(&wire_json));
            assert_eq!(
                encoded.text, case.json_encoded,
                "jsonEncoded mismatch in case {}",
                case.name
            );
            assert_eq!(
                runtime_json_has_hazards(&wire_json),
                case.escaped,
                "runtime_json_has_hazards mismatch in case {}",
                case.name
            );

            let notif = strip_notification_label(&case.input);
            assert_eq!(
                notif, case.notification_label,
                "notificationLabel mismatch in case {}",
                case.name
            );
        }

        for card in &suite.approval_cards {
            let raw_input = text::object(vec![(
                "command",
                RuntimeJson::String(RuntimeString::from(card.command.as_str())),
            )]);
            assert_eq!(card.command, card.raw_command_preserved);
            assert_eq!(
                escape_visible_text(&card.command, true).text,
                card.mobile_summary_display,
                "summary mismatch in card {}",
                card.name
            );
            assert_eq!(
                escape_visible_text(&card.message, false).text,
                card.message_display,
                "messageDisplay mismatch in card {}",
                card.name
            );
            let detected = escape_visible_text(&card.tool_name, true).escaped
                || escape_visible_text(&card.message, false).escaped
                || runtime_json_has_hazards(&raw_input);
            assert_eq!(
                detected, card.escaped,
                "hazard detection mismatch in card {}",
                card.name
            );
        }
    }

    #[test]
    fn unpaired_utf16_surrogate_is_revealed_distinctly_from_replacement_char() {
        let unpaired = RuntimeString::from_utf16(vec![0x0061, 0xD800, 0x0062]);
        let rendered = escape_runtime_string(&unpaired, false);
        assert_eq!(rendered.text, "a\\ud800b");
        assert!(rendered.escaped);
    }
}
