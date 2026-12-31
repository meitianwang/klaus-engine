//! Full-text search across persisted session rollouts.
//!
//! Two-phase design: an optional ripgrep pass (the bundled binary, spawned
//! through the supervised runtime) narrows the candidate files fast, then a
//! precise Rust pass decodes each candidate's rollout lines and matches ONLY
//! human-visible conversation text — user/assistant text blocks, tool-result
//! text, compaction summaries, and authoritative titles — so JSON keys, ids,
//! system reminders, meta re-prompts, or encoded blobs never produce false hits.
//! Without an accelerator every indexed rollout is scanned directly; results are
//! identical, just slower.

use std::collections::HashSet;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;

use fancy_regex::Regex;

use crate::fs::ripgrep::{run_ripgrep, RipgrepError};
use crate::runtime_process::RuntimeProcessContext;
use crate::runtime_values::{
    runtime_codec, runtime_json, RuntimeCodecError, RuntimeDecode, RuntimeEncode, RuntimeEncoder,
    RuntimeJson, RuntimeObjectEncoder, RuntimePath, RuntimeString,
};
use crate::schemas::content::{ContentBlock, HarnessEnvelope, OutputBlock};
use crate::schemas::message::Message;
use crate::schemas::rollout::{RolloutItem, SessionRole};
use crate::secrets::sanitizer::sanitize_secrets;
use crate::store::history_rewind::RolloutTurnBoundaryTracker;
use crate::store::rollout::parse_rollout_line;
use crate::store::session_store::ThreadSummary;
use crate::types::abort::AbortSignal;

/// Default cap on returned sessions when the caller does not pass a limit.
pub const DEFAULT_SEARCH_LIMIT: usize = 20;
/// Hard ceiling on returned sessions for a single search request.
pub const MAX_SEARCH_LIMIT: usize = 50;
/// Hard ceiling on query length in Unicode scalar values.
pub const MAX_SEARCH_QUERY_CHARS: usize = 512;
/// Default single-query time budget in milliseconds.
pub const DEFAULT_SEARCH_BUDGET_MS: u64 = 1500;
/// Hard ceiling on single-query time budget in milliseconds.
pub const MAX_SEARCH_BUDGET_MS: u64 = 5000;
/// Default hits returned per matching session.
pub const DEFAULT_MAX_HITS_PER_SESSION: usize = 1;
/// Hard ceiling on hits returned per matching session.
pub const MAX_HITS_PER_SESSION: usize = 3;
/// Characters of context kept on each side of the first match in a snippet.
const SNIPPET_CONTEXT_CHARS: usize = 80;
/// Hard ceiling on displayed snippet length in characters.
const MAX_SNIPPET_CHARS: usize = 240;
/// Skip JSON parsing of individual rollout lines larger than 2 MiB (e.g. massive base64 payloads).
pub(crate) const MAX_SEARCH_LINE_BYTES: usize = 2 * 1024 * 1024;
/// Maximum byte length indexed per `tool_use` argument summary (4 KiB).
const MAX_TOOL_USE_SEARCH_BYTES: usize = 4096;

static EXTRA_SECRET_PATTERNS: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| {
    vec![
        // PEM private key blocks (complete or truncated tail).
        (
            Regex::new(
                r"(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)",
            )
            .unwrap(),
            "[REDACTED]",
        ),
        // GitHub fine-grained personal access tokens.
        (
            Regex::new(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b").unwrap(),
            "[REDACTED]",
        ),
        // Google / Gemini API keys.
        (
            Regex::new(r"\bAIza[0-9A-Za-z_-]{20,}\b").unwrap(),
            "[REDACTED]",
        ),
        // Broad sk- prefix tokens (Anthropic sk-ant-..., OpenAI sk-..., etc.).
        (
            Regex::new(r"\bsk-[A-Za-z0-9_-]{16,}\b").unwrap(),
            "[REDACTED]",
        ),
        // Inline URL userinfo credentials (userinfo before @host -> [REDACTED]@host).
        (
            Regex::new(r"\b([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]{1,128}):([^/\s@]{1,256})@")
                .unwrap(),
            "${1}[REDACTED]@",
        ),
    ]
});

/// Redact credentials and private keys before text enters the search index or snippets.
pub(crate) fn redact_search_text(raw: &str) -> String {
    let mut out = sanitize_secrets(raw);
    for (pattern, replacement) in EXTRA_SECRET_PATTERNS.iter() {
        out = pattern.replace_all(&out, *replacement).into_owned();
    }
    out
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn format_tool_use_summary(name: &str, input: &RuntimeJson) -> String {
    let args_str = runtime_json::stringify(input)
        .try_to_utf8()
        .unwrap_or_default();
    let combined = if args_str.is_empty() || args_str == "{}" || args_str == "null" {
        name.to_string()
    } else {
        format!("{name}: {args_str}")
    };
    let redacted = redact_search_text(&combined);
    let cleaned = sanitize_visible_text(&redacted);
    truncate_utf8_bytes(&cleaned, MAX_TOOL_USE_SEARCH_BYTES).to_string()
}

/// Default searchable content roles when the caller does not specify `roles`.
pub const DEFAULT_SEARCH_ROLES: &[&str] = &["title", "user", "assistant", "tool_result", "summary"];
/// Complete set of recognized search content roles across all rollout phases.
pub const ALL_SEARCH_ROLES: &[&str] = &[
    "title",
    "user",
    "assistant",
    "tool_result",
    "summary",
    "thinking",
    "tool_use",
    "subagent",
];

/// Normalize an incoming role token to its canonical wire name, or `None` when unknown.
pub fn normalize_search_role(raw: &str) -> Option<&'static str> {
    match raw.trim() {
        "title" => Some("title"),
        "user" => Some("user"),
        "assistant" => Some("assistant"),
        "tool_result" | "tool" => Some("tool_result"),
        "summary" => Some("summary"),
        "thinking" => Some("thinking"),
        "tool_use" => Some("tool_use"),
        "subagent" => Some("subagent"),
        _ => None,
    }
}

/// Resolve caller-requested roles into the canonical enabled set.
pub(crate) fn resolve_enabled_roles(
    roles: Option<&[RuntimeString]>,
) -> io::Result<HashSet<&'static str>> {
    let Some(list) = roles else {
        return Ok(DEFAULT_SEARCH_ROLES.iter().copied().collect());
    };
    if list.is_empty() {
        return Ok(DEFAULT_SEARCH_ROLES.iter().copied().collect());
    }
    let mut resolved = HashSet::with_capacity(list.len());
    for entry in list {
        let raw = entry.try_to_utf8().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "search role must be valid UTF-8",
            )
        })?;
        let Some(canonical) = normalize_search_role(&raw) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unknown search role: {raw}"),
            ));
        };
        resolved.insert(canonical);
    }
    Ok(resolved)
}

/// UTF-16 code unit span inside a hit's `snippet` string for direct highlighting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HighlightSpan {
    pub start: usize,
    pub end: usize,
}

impl RuntimeEncode for HighlightSpan {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("start", &self.start)?;
        object.field("end", &self.end)?;
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for HighlightSpan {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                start: object.required("start", &[])?,
                end: object.required("end", &[])?,
            })
        })
    }
}

/// Options for a session full-text search.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SessionSearchOptions {
    /// Literal text to look for (ASCII case-insensitive; never a regex).
    pub query: RuntimeString,
    /// Max sessions to return. Missing means [`DEFAULT_SEARCH_LIMIT`]; `0`
    /// returns an empty page.
    pub limit: Option<usize>,
    /// Opaque pagination cursor from a previous [`SessionSearchPage::next_cursor`].
    pub cursor: Option<RuntimeString>,
    /// Include archived sessions (default: false).
    pub include_archived: Option<bool>,
    /// Restrict results to archived sessions only (default: false).
    pub archived_only: Option<bool>,
    /// Restrict results to sessions whose recorded `cwd` equals or lies inside this directory.
    pub cwd: Option<RuntimePath>,
    /// Restrict results to sessions whose recorded `cwd` equals or lies inside any of these directories.
    pub cwds: Option<Vec<RuntimePath>>,
    /// Content roles to search (defaults to [`DEFAULT_SEARCH_ROLES`]).
    pub roles: Option<Vec<RuntimeString>>,
    /// Inclusive lower bound (UTC epoch ms) on hit timestamp (fallback `thread.updated_at`).
    pub since_ms: Option<i64>,
    /// Inclusive upper bound (UTC epoch ms) on hit timestamp (fallback `thread.updated_at`).
    pub until_ms: Option<i64>,
    /// Maximum hits returned per session (default 1, max 3).
    pub max_hits_per_session: Option<usize>,
    /// Soft time budget in ms (default 1500, max 5000).
    pub budget_ms: Option<u64>,
    /// Session role to search. Missing defaults to [`SessionRole::Main`].
    pub role: Option<SessionRole>,
}

impl RuntimeEncode for SessionSearchOptions {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("query", &self.query)?;
        if let Some(value) = &self.limit {
            object.field("limit", value)?;
        }
        if let Some(value) = &self.cursor {
            object.field("cursor", value)?;
        }
        if let Some(value) = &self.include_archived {
            object.field("includeArchived", value)?;
        }
        if let Some(value) = &self.archived_only {
            object.field("archivedOnly", value)?;
        }
        if let Some(value) = &self.cwd {
            object.field("cwd", value)?;
        }
        if let Some(value) = &self.cwds {
            object.field("cwds", value)?;
        }
        if let Some(value) = &self.roles {
            object.field("roles", value)?;
        }
        if let Some(value) = &self.since_ms {
            object.field("sinceMs", value)?;
        }
        if let Some(value) = &self.until_ms {
            object.field("untilMs", value)?;
        }
        if let Some(value) = &self.max_hits_per_session {
            object.field("maxHitsPerSession", value)?;
        }
        if let Some(value) = &self.budget_ms {
            object.field("budgetMs", value)?;
        }
        if let Some(value) = &self.role {
            object.field("role", value)?;
        }
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for SessionSearchOptions {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                query: object.required("query", &[])?,
                limit: object.optional("limit", &[])?,
                cursor: object.optional("cursor", &[])?,
                include_archived: object.optional("includeArchived", &[])?,
                archived_only: object.optional("archivedOnly", &[])?,
                cwd: object.optional("cwd", &["workdir"])?,
                cwds: object.optional("cwds", &["workspacePaths"])?,
                roles: object.optional("roles", &[])?,
                since_ms: object.optional("sinceMs", &[])?,
                until_ms: object.optional("untilMs", &[])?,
                max_hits_per_session: object.optional("maxHitsPerSession", &[])?,
                budget_ms: object.optional("budgetMs", &[])?,
                role: object.optional("role", &[])?,
            })
        })
    }
}

/// One matching session hit: its authoritative header plus the matched snippet and location.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionSearchHit {
    pub thread: ThreadSummary,
    /// Whether this session currently lives in the archived namespace.
    pub is_archived: bool,
    /// Which record kind produced this match: `title`, `user`, `assistant`,
    /// `tool_result`, `summary`, `thinking`, `tool_use`, or `subagent`.
    pub role: RuntimeString,
    /// Single-line display excerpt around the first match, ellipsized.
    pub snippet: RuntimeString,
    /// UTF-16 code unit ranges within `snippet` matching the query.
    pub highlight_spans: Vec<HighlightSpan>,
    /// Number of conversation records in this session that matched.
    pub matches: u64,
    /// Turn identifier containing the matched record, when available.
    pub turn_id: Option<RuntimeString>,
    /// UUID of the matching conversation message, when available.
    pub message_uuid: Option<RuntimeString>,
    /// Timestamp (UTC epoch ms) of the matched record, falling back to `thread.updated_at`.
    pub matched_at: Option<i64>,
    /// Child subagent identifier when the match originated in a subagent rollout.
    pub subagent_id: Option<RuntimeString>,
    /// Child subagent display title when available.
    pub subagent_title: Option<RuntimeString>,
}

impl RuntimeEncode for SessionSearchHit {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("thread", &self.thread)?;
        object.field("isArchived", &self.is_archived)?;
        object.field("role", &self.role)?;
        object.field("snippet", &self.snippet)?;
        object.field("highlightSpans", &self.highlight_spans)?;
        object.field("matches", &self.matches)?;
        if let Some(value) = &self.turn_id {
            object.field("turnId", value)?;
        }
        if let Some(value) = &self.message_uuid {
            object.field("messageUuid", value)?;
        }
        if let Some(value) = &self.matched_at {
            object.field("matchedAt", value)?;
        }
        if let Some(value) = &self.subagent_id {
            object.field("subagentId", value)?;
        }
        if let Some(value) = &self.subagent_title {
            object.field("subagentTitle", value)?;
        }
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for SessionSearchHit {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                thread: object.required("thread", &[])?,
                is_archived: object.optional("isArchived", &[])?.unwrap_or(false),
                role: object.required("role", &[])?,
                snippet: object.required("snippet", &[])?,
                highlight_spans: object.optional("highlightSpans", &[])?.unwrap_or_default(),
                matches: object.required("matches", &[])?,
                turn_id: object.optional("turnId", &[])?,
                message_uuid: object.optional("messageUuid", &[])?,
                matched_at: object.optional("matchedAt", &[])?,
                subagent_id: object.optional("subagentId", &[])?,
                subagent_title: object.optional("subagentTitle", &[])?,
            })
        })
    }
}

/// A page of search hits, newest matched session first.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionSearchPage {
    pub items: Vec<SessionSearchHit>,
    /// Opaque pagination cursor to fetch the next page, when `has_more` is true.
    pub next_cursor: Option<RuntimeString>,
    /// True when more matching sessions exist beyond `limit`.
    pub has_more: bool,
    /// False when the search stopped early due to `budget_ms` or partial index coverage.
    pub complete: bool,
    /// Execution backend that served this page: `scan`, `fts5`, or `hybrid`.
    pub backend: RuntimeString,
    /// Current state of the search index: `none`, `idle`, `building`, `ready`, or `rebuilding`.
    pub index_state: RuntimeString,
    /// Server-side wall time spent executing this query in milliseconds.
    pub elapsed_ms: u64,
}

impl Default for SessionSearchPage {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            next_cursor: None,
            has_more: false,
            complete: true,
            backend: RuntimeString::from("scan"),
            index_state: RuntimeString::from("none"),
            elapsed_ms: 0,
        }
    }
}

impl RuntimeEncode for SessionSearchPage {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("items", &self.items)?;
        if let Some(value) = &self.next_cursor {
            object.field("nextCursor", value)?;
        }
        object.field("hasMore", &self.has_more)?;
        object.field("complete", &self.complete)?;
        object.field("backend", &self.backend)?;
        object.field("indexState", &self.index_state)?;
        object.field("elapsedMs", &self.elapsed_ms)?;
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for SessionSearchPage {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                items: object.required("items", &[])?,
                next_cursor: object.optional("nextCursor", &[])?,
                has_more: object.optional("hasMore", &[])?.unwrap_or(false),
                complete: object.optional("complete", &[])?.unwrap_or(true),
                backend: object
                    .optional("backend", &[])?
                    .unwrap_or_else(|| RuntimeString::from("scan")),
                index_state: object
                    .optional("indexState", &[])?
                    .unwrap_or_else(|| RuntimeString::from("none")),
                elapsed_ms: object.optional("elapsedMs", &[])?.unwrap_or(0),
            })
        })
    }
}

/// Read-only status snapshot of the local session search index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSearchIndexStatus {
    /// Active backend: `scan` when no persistent index exists, or `fts5`.
    pub backend: RuntimeString,
    /// Index lifecycle state: `none`, `idle`, `building`, `ready`, or `rebuilding`.
    pub state: RuntimeString,
    pub indexed_sessions: u64,
    pub total_sessions: u64,
    pub pending_dirty: u64,
    pub last_updated_at: Option<i64>,
}

impl SessionSearchIndexStatus {
    pub fn scan_default() -> Self {
        Self {
            backend: RuntimeString::from("scan"),
            state: RuntimeString::from("none"),
            indexed_sessions: 0,
            total_sessions: 0,
            pending_dirty: 0,
            last_updated_at: None,
        }
    }
}

impl Default for SessionSearchIndexStatus {
    fn default() -> Self {
        Self::scan_default()
    }
}

/// One extracted, sanitized text segment from a rollout file, reusable across
/// both direct scan and persistent FTS5 indexing.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ExtractedSegment {
    pub role: &'static str,
    pub turn_id: Option<String>,
    pub message_uuid: Option<String>,
    pub matched_at: Option<i64>,
    pub text: String,
}

/// One matched record within a rollout file.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MatchedRecord {
    pub role: &'static str,
    pub snippet: String,
    pub highlight_spans: Vec<HighlightSpan>,
    pub turn_id: Option<String>,
    pub message_uuid: Option<String>,
    pub matched_at: Option<i64>,
}

/// Aggregated search outcome for a single rollout file.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct FileMatches {
    pub hits: Vec<MatchedRecord>,
    pub matches: u64,
}

/// Encode an opaque keyset pagination cursor `(sort_ts, thread_id)`.
pub(crate) fn encode_search_cursor(sort_ts: i64, thread_id: &str) -> String {
    format!("v1:{sort_ts}:{thread_id}")
}

/// Decode an opaque keyset pagination cursor `(sort_ts, thread_id)`.
pub(crate) fn decode_search_cursor(cursor: &str) -> io::Result<(i64, String)> {
    let rest = cursor.strip_prefix("v1:").ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "invalid search cursor format")
    })?;
    let Some((ts_part, id_part)) = rest.split_once(':') else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid search cursor format",
        ));
    };
    let ts: i64 = ts_part.parse().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid search cursor timestamp",
        )
    })?;
    if id_part.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid search cursor session id",
        ));
    }
    Ok((ts, id_part.to_string()))
}

/// Locate `needle` in `haystack`: exact match first, then an ASCII
/// case-insensitive scan (non-ASCII characters must match exactly). Returns
/// the byte offset in the ORIGINAL haystack, which keeps snippet slicing on
/// valid char boundaries.
pub(crate) fn find_ci(haystack: &str, needle: &str) -> Option<usize> {
    if needle.is_empty() {
        return None;
    }
    if let Some(index) = haystack.find(needle) {
        return Some(index);
    }
    if !needle.bytes().any(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    for (index, _) in haystack.char_indices() {
        let Some(window) = haystack.get(index..index + needle.len()) else {
            continue;
        };
        if window.eq_ignore_ascii_case(needle) {
            return Some(index);
        }
    }
    None
}

/// Parsed query terms split into trigram-eligible (`>= 3` Unicode chars) and
/// short (`1..=2` Unicode chars) buckets for deterministic query routing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedSearchQuery {
    pub raw: String,
    pub all_terms: Vec<String>,
    pub long_terms: Vec<String>,
    pub short_terms: Vec<String>,
}

pub(crate) fn parse_search_query(raw: &str) -> ParsedSearchQuery {
    let trimmed = raw.trim();
    let mut all_terms: Vec<String> = Vec::new();
    // Preserve quoted multi-word phrases as a single term while keeping
    // single-token literals like `"bar"` intact so quote characters match literally.
    if trimmed.len() >= 2
        && trimmed.starts_with('"')
        && trimmed.ends_with('"')
        && trimmed[1..trimmed.len() - 1]
            .chars()
            .any(char::is_whitespace)
    {
        let inner = trimmed[1..trimmed.len() - 1].trim();
        if !inner.is_empty() {
            all_terms.push(inner.to_string());
        }
    } else {
        for part in trimmed.split_whitespace() {
            if !part.is_empty() && !all_terms.iter().any(|t| t == part) {
                all_terms.push(part.to_string());
            }
        }
    }
    let mut long_terms = Vec::new();
    let mut short_terms = Vec::new();
    for term in &all_terms {
        if term.chars().count() >= 3 {
            long_terms.push(term.clone());
        } else {
            short_terms.push(term.clone());
        }
    }
    ParsedSearchQuery {
        raw: trimmed.to_string(),
        all_terms,
        long_terms,
        short_terms,
    }
}

/// Compute sorted, merged UTF-16 highlight spans across one or more query terms.
pub(crate) fn compute_multi_term_highlight_spans(
    snippet: &str,
    terms: &[String],
) -> Vec<HighlightSpan> {
    if snippet.is_empty() || terms.is_empty() {
        return Vec::new();
    }
    if terms.len() == 1 {
        return compute_highlight_spans(snippet, &terms[0]);
    }
    let mut spans = Vec::new();
    for term in terms {
        spans.extend(compute_highlight_spans(snippet, term));
    }
    spans.sort_by_key(|s| (s.start, s.end));
    let mut merged: Vec<HighlightSpan> = Vec::with_capacity(spans.len());
    for span in spans {
        if let Some(last) = merged.last_mut() {
            if span.start <= last.end {
                last.end = last.end.max(span.end);
                continue;
            }
        }
        merged.push(span);
    }
    merged
}

/// Verify that all terms match `text` (case-insensitively) and build a snippet
/// with UTF-16 highlight spans across all matched terms.
pub(crate) fn snippet_with_terms_spans(
    text: &str,
    terms: &[String],
) -> Option<(String, Vec<HighlightSpan>)> {
    if terms.is_empty() {
        return None;
    }
    let mut first_hit: Option<(usize, usize)> = None;
    for term in terms {
        let pos = find_ci(text, term)?;
        match first_hit {
            None => first_hit = Some((pos, term.len())),
            Some((prev_pos, _)) if pos < prev_pos => first_hit = Some((pos, term.len())),
            _ => {}
        }
    }
    let (start, len) = first_hit?;
    let snippet = snippet_around(text, start, len);
    let spans = compute_multi_term_highlight_spans(&snippet, terms);
    Some((snippet, spans))
}

/// Compute all non-overlapping UTF-16 code unit highlight spans for `needle` in `snippet`.
pub(crate) fn compute_highlight_spans(snippet: &str, needle: &str) -> Vec<HighlightSpan> {
    if snippet.is_empty() || needle.is_empty() {
        return Vec::new();
    }
    let mut spans = Vec::new();
    let mut byte_cursor = 0usize;
    let mut utf16_cursor = 0usize;
    while byte_cursor < snippet.len() {
        let Some(rel) = find_ci(&snippet[byte_cursor..], needle) else {
            break;
        };
        let match_start_byte = byte_cursor + rel;
        let match_end_byte = (match_start_byte + needle.len()).min(snippet.len());
        if !snippet.is_char_boundary(match_end_byte) {
            break;
        }
        utf16_cursor += snippet[byte_cursor..match_start_byte]
            .encode_utf16()
            .count();
        let match_utf16_len = snippet[match_start_byte..match_end_byte]
            .encode_utf16()
            .count();
        if match_utf16_len > 0 {
            spans.push(HighlightSpan {
                start: utf16_cursor,
                end: utf16_cursor + match_utf16_len,
            });
        }
        utf16_cursor += match_utf16_len;
        byte_cursor = match_end_byte;
    }
    spans
}

/// A single-line excerpt of up to [`SNIPPET_CONTEXT_CHARS`] characters around
/// the match, ellipsized on clipped ends; newlines collapse to spaces and total
/// length is bounded by [`MAX_SNIPPET_CHARS`].
pub(crate) fn snippet_around(text: &str, match_start: usize, match_len: usize) -> String {
    let match_end = (match_start + match_len).min(text.len());
    let match_chars = text[match_start..match_end].chars().count();
    let max_body = MAX_SNIPPET_CHARS.saturating_sub(2);
    let side_budget = if match_chars >= max_body {
        0
    } else {
        SNIPPET_CONTEXT_CHARS.min((max_body - match_chars) / 2)
    };

    let mut start = match_start;
    for _ in 0..side_budget {
        let Some(prev) = text[..start].chars().next_back() else {
            break;
        };
        start -= prev.len_utf8();
    }

    let mut end = match_end;
    if match_chars > max_body {
        end = match_start;
        for (taken, ch) in text[match_start..match_end].chars().enumerate() {
            if taken == max_body {
                break;
            }
            end += ch.len_utf8();
        }
    } else {
        for (taken, ch) in text[end..].chars().enumerate() {
            if taken == side_budget {
                break;
            }
            end += ch.len_utf8();
        }
    }

    let mut snippet = String::new();
    if start > 0 {
        snippet.push('…');
    }
    for ch in text[start..end].chars() {
        snippet.push(if ch == '\n' || ch == '\r' || ch == '\t' {
            ' '
        } else {
            ch
        });
    }
    if end < text.len() {
        snippet.push('…');
    }
    snippet
}

/// Produce both a bounded single-line snippet and its UTF-16 highlight spans.
pub(crate) fn snippet_with_spans(text: &str, query: &str) -> Option<(String, Vec<HighlightSpan>)> {
    let start = find_ci(text, query)?;
    let snippet = snippet_around(text, start, query.len());
    let spans = compute_highlight_spans(&snippet, query);
    Some((snippet, spans))
}

/// Strip harness-injected `<system-reminder>...</system-reminder>` blocks,
/// unwrap delegation envelopes, and redact obvious credentials so only safe,
/// human-visible conversation text enters the search index or returned snippets.
pub(crate) fn sanitize_visible_text(raw: &str) -> String {
    let without_reminders = strip_tagged_block_ci(raw, "<system-reminder>", "</system-reminder>");
    let unwrapped = unwrap_delegation_envelopes(&without_reminders);
    redact_search_text(unwrapped.trim())
}

fn strip_tagged_block_ci(input: &str, open_tag: &str, close_tag: &str) -> String {
    if find_ci(input, open_tag).is_none() {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(open_pos) = find_ci(rest, open_tag) {
        out.push_str(&rest[..open_pos]);
        let after_open = &rest[open_pos + open_tag.len()..];
        if let Some(close_pos) = find_ci(after_open, close_tag) {
            rest = &after_open[close_pos + close_tag.len()..];
        } else {
            rest = "";
            break;
        }
    }
    out.push_str(rest);
    out
}

fn unwrap_delegation_envelopes(input: &str) -> String {
    let text = unwrap_single_envelope(input, "<klaus-delegation>", "</klaus-delegation>");
    unwrap_single_envelope(&text, "<klaus-delegation>", "</klaus-delegation>")
}

fn unwrap_single_envelope(input: &str, open_tag: &str, close_tag: &str) -> String {
    if find_ci(input, open_tag).is_none() {
        return input.to_string();
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(open_pos) = find_ci(rest, open_tag) {
        out.push_str(&rest[..open_pos]);
        let after_open = &rest[open_pos + open_tag.len()..];
        let Some(close_pos) = find_ci(after_open, close_tag) else {
            out.push_str(&rest[open_pos..]);
            return out;
        };
        let inner = &after_open[..close_pos];
        if let Some(input_open) = find_ci(inner, "<input>") {
            let after_input = &inner[input_open + "<input>".len()..];
            if let Some(input_close) = find_ci(after_input, "</input>") {
                let body = after_input[..input_close].trim();
                if !body.is_empty() {
                    if !out.is_empty() && !out.ends_with(char::is_whitespace) {
                        out.push(' ');
                    }
                    out.push_str(body);
                }
            }
        }
        rest = &after_open[close_pos + close_tag.len()..];
    }
    if !rest.is_empty() {
        if !out.is_empty()
            && !out.ends_with(char::is_whitespace)
            && !rest.starts_with(char::is_whitespace)
        {
            out.push(' ');
        }
        out.push_str(rest);
    }
    out
}

/// Extract searchable text segments from one rollout item, respecting noise
/// filters (`is_meta`, `HarnessEnvelope::SystemReminder`, legacy `<system-reminder>`,
/// delegation envelopes) and tagging each segment with its active turn context.
pub(crate) fn extract_item_segments(
    item: &RolloutItem,
    turn_id: Option<&str>,
    turn_started_at: Option<i64>,
    allowed_roles: &HashSet<&str>,
) -> Vec<ExtractedSegment> {
    let mut segments = Vec::new();
    let mut push = |role: &'static str, uuid: Option<&RuntimeString>, raw_text: &RuntimeString| {
        if !allowed_roles.contains(role) {
            return;
        }
        if let Ok(utf8) = raw_text.try_to_utf8() {
            let cleaned = sanitize_visible_text(&utf8);
            if !cleaned.is_empty() {
                let message_uuid = uuid
                    .and_then(|value| value.try_to_utf8().ok())
                    .filter(|value| !value.is_empty());
                segments.push(ExtractedSegment {
                    role,
                    turn_id: turn_id.map(str::to_string),
                    message_uuid,
                    matched_at: turn_started_at,
                    text: cleaned,
                });
            }
        }
    };
    match item {
        RolloutItem::Message { message } => match message {
            Message::User(user) => {
                if user.is_meta == Some(true) {
                    return segments;
                }
                for block in &user.content {
                    if let ContentBlock::Text(text) = block {
                        if text.harness_envelope == Some(HarnessEnvelope::SystemReminder) {
                            continue;
                        }
                        push("user", Some(&user.uuid), &text.text);
                    }
                }
            }
            Message::Assistant(assistant) => {
                for block in &assistant.content {
                    match block {
                        ContentBlock::Text(text) => {
                            if text.harness_envelope == Some(HarnessEnvelope::SystemReminder) {
                                continue;
                            }
                            push("assistant", Some(&assistant.uuid), &text.text);
                        }
                        ContentBlock::Thinking(thinking) => {
                            push("thinking", Some(&assistant.uuid), &thinking.text);
                        }
                        ContentBlock::RedactedThinking(_) => {
                            // Never index opaque encrypted safety-filtered thinking payloads.
                        }
                        ContentBlock::ToolUse(tool_use) => {
                            if allowed_roles.contains("tool_use") {
                                if let Ok(tool_name) = tool_use.name.try_to_utf8() {
                                    let summary =
                                        format_tool_use_summary(&tool_name, &tool_use.input);
                                    if !summary.is_empty() {
                                        let summary_rs = RuntimeString::from(summary);
                                        push("tool_use", Some(&assistant.uuid), &summary_rs);
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            Message::ToolResult(result) => {
                for block in &result.content {
                    if let OutputBlock::Text(text) = block {
                        push("tool_result", Some(&result.uuid), &text.text);
                    }
                }
            }
            Message::CompactBoundary(boundary) => {
                push("summary", Some(&boundary.uuid), &boundary.summary)
            }
            Message::System(_) => {}
        },
        RolloutItem::Compacted(compacted) => push("summary", None, &compacted.summary),
        _ => {}
    }
    segments
}

/// Incremental state machine for extracting post-rollback searchable segments
/// from rollout lines in a single streaming pass.
pub(crate) struct RolloutSegmentAccumulator {
    tracker: RolloutTurnBoundaryTracker,
    retained: Vec<Vec<ExtractedSegment>>,
    current_turn_id: Option<String>,
    current_turn_started_at: Option<i64>,
}

impl RolloutSegmentAccumulator {
    pub(crate) fn new() -> Self {
        Self {
            tracker: RolloutTurnBoundaryTracker::new(),
            retained: Vec::new(),
            current_turn_id: None,
            current_turn_started_at: None,
        }
    }

    pub(crate) fn push_item(&mut self, item: &RolloutItem, allowed_roles: &HashSet<&str>) {
        if let Some(cut) = self.tracker.observe(item, self.retained.len()) {
            self.retained.truncate(cut);
            self.current_turn_id = self
                .retained
                .iter()
                .rev()
                .flatten()
                .find_map(|seg| seg.turn_id.clone());
            self.current_turn_started_at = self
                .retained
                .iter()
                .rev()
                .flatten()
                .find_map(|seg| seg.matched_at);
            return;
        }
        if let RolloutItem::TurnContext { ctx } = item {
            self.current_turn_id = ctx
                .turn_id
                .as_ref()
                .and_then(|v| v.try_to_utf8().ok())
                .filter(|v| !v.is_empty());
            self.current_turn_started_at = ctx.started_at_ms;
            self.retained.push(Vec::new());
            return;
        }
        let segs = extract_item_segments(
            item,
            self.current_turn_id.as_deref(),
            self.current_turn_started_at,
            allowed_roles,
        );
        self.retained.push(segs);
    }

    pub(crate) fn finish(self) -> Vec<ExtractedSegment> {
        self.retained.into_iter().flatten().collect()
    }
}

/// Parse a rollout string into retained (post-rollback) searchable segments.
pub(crate) fn extract_rollout_segments_from_str(
    content: &str,
    allowed_roles: &HashSet<&str>,
) -> Vec<ExtractedSegment> {
    let mut acc = RolloutSegmentAccumulator::new();
    for line in content.split('\n') {
        if line.is_empty() || line.len() > MAX_SEARCH_LINE_BYTES {
            continue;
        }
        let Some(item) = parse_rollout_line(line) else {
            continue;
        };
        acc.push_item(&item, allowed_roles);
    }
    acc.finish()
}

/// Whether a raw-content prefilter is sound for this query: JSONL string
/// escaping only rewrites `"`, `\`, control characters, and (for some writers)
/// non-ASCII text, so a query free of those always appears verbatim in the
/// raw file whenever it appears in a decoded text.
fn raw_prefilter_is_sound(query: &str) -> bool {
    query
        .chars()
        .all(|ch| ch.is_ascii() && !ch.is_ascii_control() && ch != '"' && ch != '\\')
}

/// Whether the ripgrep candidate pass is safe for this query over UTF-8 JSONL
/// rollouts written by this store: skip raw-byte prefiltering when the query
/// contains characters that JSON serialization always escapes (`"`, `\`, or
/// ASCII control characters).
pub(crate) fn ripgrep_prefilter_is_sound(query: &str) -> bool {
    !query
        .chars()
        .any(|ch| ch.is_ascii_control() || ch == '"' || ch == '\\')
}

/// Match a session's recorded workdir against one or more requested root prefixes.
/// Supports both local filesystem paths and `ssh://` remote workspace URIs.
pub(crate) fn workdir_matches_roots(entry_cwd: &str, roots: &[String]) -> bool {
    if roots.is_empty() {
        return true;
    }
    let entry_trimmed = entry_cwd.trim();
    if entry_trimmed.is_empty() {
        return false;
    }
    roots
        .iter()
        .any(|root| workdir_matches_single_root(entry_trimmed, root.trim()))
}

fn workdir_matches_single_root(entry_cwd: &str, root: &str) -> bool {
    if root.is_empty() {
        return false;
    }
    let entry_is_ssh = is_ssh_uri(entry_cwd);
    let root_is_ssh = is_ssh_uri(root);
    if entry_is_ssh || root_is_ssh {
        if !entry_is_ssh || !root_is_ssh {
            return false;
        }
        let entry_norm = normalize_ssh_uri(entry_cwd);
        let root_norm = normalize_ssh_uri(root);
        return entry_norm == root_norm
            || entry_norm
                .strip_prefix(&root_norm)
                .is_some_and(|tail| tail.starts_with('/'));
    }
    let entry_path = resolve_lexical_path(entry_cwd);
    let root_path = resolve_lexical_path(root);
    entry_path == root_path || entry_path.starts_with(&root_path)
}

fn is_ssh_uri(value: &str) -> bool {
    value.len() >= 6 && value[..6].eq_ignore_ascii_case("ssh://")
}

fn normalize_ssh_uri(value: &str) -> String {
    let trimmed = value.trim_end_matches('/');
    if trimmed.len() <= 6 {
        value.to_string()
    } else {
        trimmed.to_string()
    }
}

fn resolve_lexical_path(path: &str) -> PathBuf {
    let path = Path::new(path);
    let absolute: PathBuf = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    let mut out = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    out
}

/// Scan one rollout file for the query. Returns `None` when nothing visible
/// matches. Corrupt, oversized, or mid-write lines are skipped, mirroring resume.
pub(crate) async fn scan_rollout_file(
    path: &str,
    query: &str,
    allowed_roles: &HashSet<&str>,
    since_ms: Option<i64>,
    until_ms: Option<i64>,
    fallback_ts: i64,
    max_hits: usize,
) -> io::Result<Option<FileMatches>> {
    let bytes = crate::store::compression::read(path).await?;
    let Ok(content) = String::from_utf8(bytes) else {
        return Ok(None);
    };
    if raw_prefilter_is_sound(query) && find_ci(&content, query).is_none() {
        return Ok(None);
    }
    let segments = extract_rollout_segments_from_str(&content, allowed_roles);
    let mut hits = Vec::new();
    let mut matches = 0_u64;
    let cap = max_hits.clamp(1, MAX_HITS_PER_SESSION);
    for seg in segments {
        let Some((snippet, highlight_spans)) = snippet_with_spans(&seg.text, query) else {
            continue;
        };
        let effective_ts = seg.matched_at.unwrap_or(fallback_ts);
        if let Some(since) = since_ms {
            if effective_ts < since {
                continue;
            }
        }
        if let Some(until) = until_ms {
            if effective_ts > until {
                continue;
            }
        }
        matches += 1;
        if hits.len() < cap {
            hits.push(MatchedRecord {
                role: seg.role,
                snippet,
                highlight_spans,
                turn_id: seg.turn_id,
                message_uuid: seg.message_uuid,
                matched_at: seg.matched_at,
            });
        }
    }
    if matches == 0 {
        return Ok(None);
    }
    Ok(Some(FileMatches { hits, matches }))
}

/// Ripgrep pass over one root: the FILE NAMES of rollouts containing the query
/// anywhere in their raw bytes (a superset of the visible-text matches the
/// precise pass then confirms). `None` means the accelerator is unusable here
/// (missing or unspawnable binary) and the caller must scan every file;
/// a timeout is a real failure and propagates.
pub(crate) async fn ripgrep_candidate_names(
    process_context: &RuntimeProcessContext,
    root: &str,
    query: &str,
    signal: &AbortSignal,
) -> io::Result<Option<HashSet<String>>> {
    let args: Vec<RuntimeString> = [
        "--files-with-matches",
        "--fixed-strings",
        "--ignore-case",
        "--no-messages",
        "--glob",
        "*.jsonl",
        "--",
        query,
    ]
    .into_iter()
    .map(RuntimeString::from)
    .collect();
    let target = RuntimePath::from(RuntimeString::from(root));
    match run_ripgrep(
        process_context,
        &args,
        std::slice::from_ref(&target),
        signal,
    )
    .await
    {
        Ok(lines) => Ok(Some(
            lines
                .iter()
                .filter_map(|line| {
                    let path = line.try_to_utf8().ok()?;
                    let name = path.rsplit(['/', '\\']).next()?.to_string();
                    (!name.is_empty()).then_some(name)
                })
                .collect(),
        )),
        // No accelerator — the caller degrades to scanning every file.
        Err(RipgrepError::Unavailable(_)) | Err(RipgrepError::Spawn(_)) => Ok(None),
        Err(error @ RipgrepError::Timeout { .. }) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("session search: ripgrep candidate pass timed out: {error}"),
        )),
    }
}

/// File name of a path (the segment after the last separator).
pub(crate) fn file_name_of(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schemas::content::TextBlock;
    use crate::schemas::message::UserMessage;
    use crate::schemas::rollout::{RollbackItem, TurnContextSnapshot};
    use crate::store::rollout::serialize_rollout_item;
    use crate::types::permission::ExternalPermissionMode;

    #[test]
    fn find_ci_prefers_exact_then_ascii_case_insensitive() {
        assert_eq!(find_ci("Deadlock in store", "Deadlock"), Some(0));
        assert_eq!(find_ci("saw a DEADLOCK today", "deadlock"), Some(6));
        assert_eq!(find_ci("修复了死锁问题", "死锁"), Some(9));
        assert_eq!(find_ci("no such thing", "deadlock"), None);
        assert_eq!(find_ci("anything", ""), None);
        assert_eq!(find_ci("😀ABC😀", "abc"), Some(4));
    }

    #[test]
    fn snippets_are_single_line_and_ellipsized() {
        let text = format!("{}needle{}", "a".repeat(200), "b\nc".repeat(100));
        let start = find_ci(&text, "needle").unwrap();
        let snippet = snippet_around(&text, start, "needle".len());
        assert!(snippet.starts_with('…'));
        assert!(snippet.ends_with('…'));
        assert!(snippet.contains("needle"));
        assert!(!snippet.contains('\n'));

        let short = "tiny";
        assert_eq!(snippet_around(short, 0, 4), "tiny");
    }

    #[test]
    fn snippet_highlight_spans_utf16_handles_cjk_and_emoji() {
        let text = "😀修复死锁与DEADLOCK重试";
        let (snippet, spans) = snippet_with_spans(text, "死锁").expect("cjk hit");
        assert_eq!(snippet, text);
        assert_eq!(spans, vec![HighlightSpan { start: 4, end: 6 }]);

        let (_, spans_ascii) = snippet_with_spans(text, "deadlock").expect("ascii hit");
        assert_eq!(spans_ascii, vec![HighlightSpan { start: 7, end: 15 }]);
    }

    #[test]
    fn raw_prefilter_soundness_reflects_json_escaping() {
        assert!(raw_prefilter_is_sound("plain ascii query"));
        assert!(!raw_prefilter_is_sound("with \"quote"));
        assert!(!raw_prefilter_is_sound("back\\slash"));
        assert!(!raw_prefilter_is_sound("死锁"));
        assert!(!raw_prefilter_is_sound("tab\there"));
        assert!(ripgrep_prefilter_is_sound("plain ascii query"));
        assert!(ripgrep_prefilter_is_sound("死锁"));
        assert!(!ripgrep_prefilter_is_sound("with \"quote"));
        assert!(!ripgrep_prefilter_is_sound("back\\slash"));
        assert!(!ripgrep_prefilter_is_sound("tab\there"));
    }

    #[test]
    fn sanitize_strips_system_reminders_and_unwraps_delegation() {
        let noisy = "Visible prefix <system-reminder>SECRET_REMINDER_TOKEN</system-reminder> visible suffix";
        assert_eq!(
            sanitize_visible_text(noisy),
            "Visible prefix  visible suffix"
        );

        let delegated = "<klaus-delegation><source-thread-id>abc-123</source-thread-id><input>Inspect deadlock fix</input></klaus-delegation><system-reminder>INTERNAL_TAG</system-reminder>";
        let cleaned = sanitize_visible_text(delegated);
        assert!(cleaned.contains("Inspect deadlock fix"));
        assert!(!cleaned.contains("abc-123"));
        assert!(!cleaned.contains("INTERNAL_TAG"));
    }

    #[test]
    fn extract_skips_is_meta_system_reminder_and_rolled_back_turns() {
        let turn1 = RolloutItem::TurnContext {
            ctx: TurnContextSnapshot {
                cwd: RuntimeString::from("/repo"),
                model: RuntimeString::from("m"),
                permission_mode: ExternalPermissionMode::Default,
                turn_id: Some(RuntimeString::from("turn-1")),
                started_at_ms: Some(1_000),
                approval_policy: None,
                sandbox_mode: None,
                approvals_reviewer: None,
                network_allowed: None,
                writable_roots: None,
            },
        };
        let user1 = RolloutItem::Message {
            message: Message::User(UserMessage {
                uuid: RuntimeString::from("u1"),
                question_answer: None,
                is_meta: None,
                content: vec![
                    ContentBlock::Text(TextBlock {
                        text: RuntimeString::from("REAL_VISIBLE_KEEP"),
                        citations: None,
                        harness_envelope: None,
                        message_id: None,
                        phase: None,
                    }),
                    ContentBlock::Text(TextBlock {
                        text: RuntimeString::from("HIDDEN_HARNESS_REMINDER"),
                        citations: None,
                        harness_envelope: Some(HarnessEnvelope::SystemReminder),
                        message_id: None,
                        phase: None,
                    }),
                ],
            }),
        };
        let meta_user = RolloutItem::Message {
            message: Message::User(UserMessage {
                uuid: RuntimeString::from("u-meta"),
                question_answer: None,
                is_meta: Some(true),
                content: vec![ContentBlock::Text(TextBlock {
                    text: RuntimeString::from("HIDDEN_META_NUDGE"),
                    citations: None,
                    harness_envelope: None,
                    message_id: None,
                    phase: None,
                })],
            }),
        };
        let turn2 = RolloutItem::TurnContext {
            ctx: TurnContextSnapshot {
                cwd: RuntimeString::from("/repo"),
                model: RuntimeString::from("m"),
                permission_mode: ExternalPermissionMode::Default,
                turn_id: Some(RuntimeString::from("turn-2")),
                started_at_ms: Some(2_000),
                approval_policy: None,
                sandbox_mode: None,
                approvals_reviewer: None,
                network_allowed: None,
                writable_roots: None,
            },
        };
        let user2 = RolloutItem::Message {
            message: Message::User(UserMessage {
                uuid: RuntimeString::from("u2"),
                question_answer: None,
                is_meta: None,
                content: vec![ContentBlock::Text(TextBlock {
                    text: RuntimeString::from("ROLLED_BACK_TOKEN"),
                    citations: None,
                    harness_envelope: None,
                    message_id: None,
                    phase: None,
                })],
            }),
        };
        let rollback = RolloutItem::Rollback(RollbackItem { num_turns: 1 });

        let content = [turn1, user1, meta_user, turn2, user2, rollback]
            .iter()
            .map(serialize_rollout_item)
            .collect::<Vec<_>>()
            .join("\n");

        let roles: HashSet<&str> = DEFAULT_SEARCH_ROLES.iter().copied().collect();
        let segs = extract_rollout_segments_from_str(&content, &roles);
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].text, "REAL_VISIBLE_KEEP");
        assert_eq!(segs[0].turn_id.as_deref(), Some("turn-1"));
        assert_eq!(segs[0].message_uuid.as_deref(), Some("u1"));
        assert_eq!(segs[0].matched_at, Some(1_000));
    }

    #[test]
    fn workdir_matches_local_and_ssh_prefixes() {
        assert!(workdir_matches_roots(
            "/Users/dev/project/sub",
            &["/Users/dev/project".into()]
        ));
        assert!(!workdir_matches_roots(
            "/Users/dev/project-other",
            &["/Users/dev/project".into()]
        ));
        assert!(workdir_matches_roots(
            "ssh://prod-box/srv/app/worker",
            &["ssh://prod-box/srv/app".into()]
        ));
        assert!(!workdir_matches_roots(
            "ssh://prod-box/srv/app-v2",
            &["ssh://prod-box/srv/app".into()]
        ));
        assert!(!workdir_matches_roots(
            "ssh://prod-box/srv/app",
            &["/srv/app".into()]
        ));
    }

    #[test]
    fn snippets_cap_total_length_for_long_queries() {
        let long_needle = "x".repeat(300);
        let text = format!("prefix {} suffix", long_needle);
        let start = find_ci(&text, &long_needle).unwrap();
        let snippet = snippet_around(&text, start, long_needle.len());
        assert!(snippet.chars().count() <= MAX_SNIPPET_CHARS);
        assert!(snippet.starts_with('…'));
        assert!(snippet.ends_with('…'));
    }

    #[test]
    fn fts5_trigram_bundled_sqlite_smoke() {
        let conn = rusqlite::Connection::open_in_memory().expect("open in-memory sqlite");
        conn.execute_batch(
            "CREATE VIRTUAL TABLE smoke_fts USING fts5(
                title,
                content,
                tokenize='trigram case_sensitive 0'
            );
            INSERT INTO smoke_fts(title, content) VALUES
                ('Deadlock investigation', 'Found a mutex deadlock in worker pool'),
                ('中文检索验证', '定位了数据库连接池超时问题并修复');",
        )
        .expect("create and populate fts5 trigram table");

        let en_hits: Vec<(String, f64)> = {
            let mut stmt = conn
                .prepare("SELECT title, bm25(smoke_fts) FROM smoke_fts WHERE smoke_fts MATCH ?1 ORDER BY bm25(smoke_fts)")
                .expect("prepare en query");
            stmt.query_map(["\"deadlock\""], |row| Ok((row.get(0)?, row.get(1)?)))
                .expect("query en")
                .collect::<Result<Vec<_>, _>>()
                .expect("collect en")
        };
        assert_eq!(en_hits.len(), 1);
        assert_eq!(en_hits[0].0, "Deadlock investigation");

        let zh_hits: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT title FROM smoke_fts WHERE smoke_fts MATCH ?1")
                .expect("prepare zh query");
            stmt.query_map(["\"连接池\""], |row| row.get(0))
                .expect("query zh")
                .collect::<Result<Vec<_>, _>>()
                .expect("collect zh")
        };
        assert_eq!(zh_hits, vec!["中文检索验证".to_string()]);
    }
}
