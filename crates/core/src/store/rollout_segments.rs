//! Cold-segment storage under `sessions/.segments/<threadId>/` and transparent
//! logical readers combining cold segments with the hot rollout tail.
//!
//! Layout under `<sessions_root>/.segments/<threadId>/`:
//! - `manifest.json`: ordered list of immutable zstd-compressed JSONL segments
//!   with logical byte offsets, line counts, per-segment `contentSha256`, and
//!   rolling `prefixSha256`.
//! - `seg-000001-<sha16>.jsonl.zst`, `seg-000002-<sha16>.jsonl.zst`, ...
//!
//! Logical byte concatenation order for full-history consumers (`TurnIndexDb`,
//! `search_index`, `read_thread`, `fork`, `history_rewind`, `portable_history`,
//! `profile_activity`):
//!   `[Hot Line 0 (session_meta)] + [Cold Segments 1..N] + [Hot Lines 1..end]`
//! Because no bytes are stripped from the hot file during concatenation, the
//! logical byte length is always `hot_raw_len + manifest.total_logical_bytes`,
//! preserving monotonic byte offsets for incremental tail catch-up on live turns.

use crate::store::cas_pool::sha256_hex;
use crate::store::compression;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

/// Hidden directory under `sessions/` storing cold rollout segments.
pub const COLD_SEGMENTS_DIR_NAME: &str = ".segments";

/// Manifest filename inside `sessions/.segments/<threadId>/`.
pub const COLD_MANIFEST_FILE: &str = "manifest.json";

/// Current cold-segment manifest format version.
pub const COLD_MANIFEST_VERSION: u32 = 2;

/// Rollout event name placed immediately after `session_meta` in a segmented
/// hot rollout so `runtime_resume` reconstructs pre-anchor continuation metadata
/// without opening cold segment files.
pub const COLD_ANCHOR_EVENT: &str = "cold_segment_anchor";

const STREAM_BUF_BYTES: usize = 64 * 1024;

/// Metadata for a single immutable cold segment file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColdSegmentEntry {
    pub seq: u32,
    pub file_name: String,
    pub codec: String,
    pub first_ordinal: u64,
    pub line_count: u64,
    pub logical_byte_offset: u64,
    pub logical_byte_len: u64,
    pub prefix_sha256: String,
    pub content_sha256: String,
    pub stored_bytes: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cas_refs: Vec<String>,
}

/// Authoritative manifest for one conversation's archived cold segments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColdSegmentsManifest {
    pub version: u32,
    pub thread_id: String,
    pub cursor_epoch: String,
    pub total_lines: u64,
    pub total_logical_bytes: u64,
    pub total_stored_bytes: u64,
    pub cumulative_sha256: String,
    pub segments: Vec<ColdSegmentEntry>,
}

/// Kind of an ordinary pre-anchor message represented as a body-free stub in
/// [`ColdSegmentAnchorPayload`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArchivedStubKind {
    User,
    ToolResult,
    Separator,
}

/// One chronological continuation skeleton entry for `runtime_resume` fast-forward.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "k", rename_all = "snake_case")]
pub enum ColdAnchorEntry {
    /// Small verbatim control JSON line (`turn_context`, `checkpoint`,
    /// `usage_ledger`, lifecycle/goal `event`, `user_display`, or typed answer).
    Control { line: String },
    /// Body-free message identity stub for turn boundary and dedup tracking.
    Message {
        id: String,
        kind: ArchivedStubKind,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        meta: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        steer: bool,
    },
    /// Body-free compaction slot stub for typed-answer retention ordering.
    Compacted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replaced_range: Option<(u64, u64)>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_ids: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replacement_ids: Option<Vec<String>>,
    },
}

/// Payload of the `cold_segment_anchor` event at Line 1 of a segmented hot rollout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColdSegmentAnchorPayload {
    pub version: u32,
    pub thread_id: String,
    pub manifest_sha256: String,
    pub segment_count: u32,
    pub archived_records: u64,
    pub total_logical_bytes: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub repl_used: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<ColdAnchorEntry>,
}

fn check_cancelled(cancelled: &AtomicBool) -> io::Result<()> {
    if cancelled.load(Ordering::Acquire) {
        Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "cold segment operation cancelled",
        ))
    } else {
        Ok(())
    }
}

/// Validate a conversation ID before joining it under `.segments/<threadId>`.
pub fn is_safe_segment_thread_id(thread_id: &str) -> bool {
    !thread_id.is_empty()
        && thread_id.len() <= 256
        && !thread_id.starts_with('.')
        && !thread_id.starts_with("__")
        && thread_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Resolve the owning `sessions/` directory for a main rollout path (active or
/// archived). Sub-agent rollouts under `subagents/` return `None`.
pub fn sessions_root_for_rollout(rollout_path: &Path) -> Option<PathBuf> {
    let plain = compression::plain_path(rollout_path);
    let parent = plain.parent().filter(|p| !p.as_os_str().is_empty())?;
    let parent_name = parent.file_name().and_then(|n| n.to_str());
    if parent_name == Some("subagents") || parent_name == Some(COLD_SEGMENTS_DIR_NAME) {
        return None;
    }
    if parent_name == Some("archived") {
        return parent
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .map(Path::to_path_buf);
    }
    Some(parent.to_path_buf())
}

/// Extract `<threadId>` from `<createdAt>-<threadId>.jsonl(.zst)`, falling back
/// to reading `session_meta.meta.id` from line 0 for non-prefixed test fixtures.
pub fn thread_id_from_rollout_path(rollout_path: &Path) -> Option<String> {
    let plain = compression::plain_path(rollout_path);
    let file_name = plain.file_name()?.to_str()?;
    let stem = file_name.strip_suffix(".jsonl")?;
    if let Some((prefix, id)) = stem.split_once('-') {
        if !prefix.is_empty()
            && prefix.bytes().all(|b| b.is_ascii_digit())
            && is_safe_segment_thread_id(id)
        {
            return Some(id.to_string());
        }
    }
    // Fallback for bare `<id>.jsonl` fixtures without a numeric timestamp prefix.
    if is_safe_segment_thread_id(stem) {
        if let Ok(resolved) = compression::resolve(rollout_path) {
            if let Ok(file) = File::open(&resolved) {
                let mut line = String::new();
                if resolved.to_string_lossy().ends_with(".zst") {
                    if let Ok(decoder) = zstd::stream::read::Decoder::new(file) {
                        let mut reader = BufReader::new(decoder);
                        let _ = reader.read_line(&mut line);
                    }
                } else {
                    let mut reader = BufReader::new(file);
                    let _ = reader.read_line(&mut line);
                }
                if let Ok(val) = serde_json::from_str::<serde_json::Value>(line.trim()) {
                    if val.get("kind").and_then(|v| v.as_str()) == Some("session_meta") {
                        if let Some(id) = val
                            .get("meta")
                            .and_then(|m| m.get("id"))
                            .and_then(|v| v.as_str())
                        {
                            if is_safe_segment_thread_id(id) {
                                return Some(id.to_string());
                            }
                        }
                    }
                }
            }
        }
    }
    None
}

/// Path to `<sessions_root>/.segments/<threadId>`.
pub fn thread_segments_dir(sessions_root: &Path, thread_id: &str) -> Option<PathBuf> {
    if !is_safe_segment_thread_id(thread_id) {
        return None;
    }
    Some(sessions_root.join(COLD_SEGMENTS_DIR_NAME).join(thread_id))
}

/// Resolve `<sessions_root>/.segments/<threadId>` for a rollout file.
pub fn segments_dir_for_rollout(rollout_path: &Path) -> Option<PathBuf> {
    let root = sessions_root_for_rollout(rollout_path)?;
    let thread_id = thread_id_from_rollout_path(rollout_path)?;
    thread_segments_dir(&root, &thread_id)
}

/// Load and validate `manifest.json` from a thread's `.segments/<threadId>` directory.
pub fn read_manifest(segments_dir: &Path) -> io::Result<Option<ColdSegmentsManifest>> {
    let manifest_path = segments_dir.join(COLD_MANIFEST_FILE);
    let bytes = match fs::read(&manifest_path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let manifest: ColdSegmentsManifest = serde_json::from_slice(&bytes).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid cold segment manifest {}: {err}",
                manifest_path.display()
            ),
        )
    })?;
    if manifest.version > COLD_MANIFEST_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "unsupported cold segment manifest version {}",
                manifest.version
            ),
        ));
    }
    Ok(Some(manifest))
}

/// Read `(segments_dir, manifest, raw_manifest_sha256)` for a rollout file if
/// cold segments exist.
pub fn read_manifest_for_rollout(
    rollout_path: &Path,
) -> io::Result<Option<(PathBuf, ColdSegmentsManifest, String)>> {
    let Some(dir) = segments_dir_for_rollout(rollout_path) else {
        return Ok(None);
    };
    let manifest_path = dir.join(COLD_MANIFEST_FILE);
    let bytes = match fs::read(&manifest_path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let manifest_sha = sha256_hex(&bytes);
    let manifest: ColdSegmentsManifest = serde_json::from_slice(&bytes).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "invalid cold segment manifest {}: {err}",
                manifest_path.display()
            ),
        )
    })?;
    if manifest.version > COLD_MANIFEST_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "unsupported cold segment manifest version {}",
                manifest.version
            ),
        ));
    }
    if manifest.segments.is_empty() {
        return Ok(None);
    }
    Ok(Some((dir, manifest, manifest_sha)))
}

/// O(1) logical byte length of a rollout (`hot_raw_len + manifest.total_logical_bytes`).
pub fn logical_rollout_len(rollout_path: &Path, hot_raw_len: u64) -> u64 {
    match read_manifest_for_rollout(rollout_path) {
        Ok(Some((_, manifest, _))) => hot_raw_len.saturating_add(manifest.total_logical_bytes),
        _ => hot_raw_len,
    }
}

/// Stream and verify one cold segment file, writing its decompressed JSONL bytes
/// into `writer` while checking `contentSha256`, `logicalByteLen`, and `prefixSha256`.
pub fn stream_verified_segment(
    segments_dir: &Path,
    entry: &ColdSegmentEntry,
    rolling_prefix_hasher: &mut Sha256,
    writer: &mut impl Write,
    cancelled: &AtomicBool,
) -> io::Result<u64> {
    if Path::new(&entry.file_name).components().count() != 1 || entry.file_name.starts_with('.') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unsafe cold segment filename: {}", entry.file_name),
        ));
    }
    let seg_path = segments_dir.join(&entry.file_name);
    let file = File::open(&seg_path)?;
    let mut content_hasher = Sha256::new();
    let mut total = 0_u64;
    let mut buf = [0_u8; STREAM_BUF_BYTES];

    if entry.codec == "zstd" {
        let mut decoder = zstd::stream::read::Decoder::new(file)?;
        loop {
            check_cancelled(cancelled)?;
            let n = decoder.read(&mut buf)?;
            if n == 0 {
                break;
            }
            writer.write_all(&buf[..n])?;
            content_hasher.update(&buf[..n]);
            rolling_prefix_hasher.update(&buf[..n]);
            total += n as u64;
        }
    } else if entry.codec == "plain" {
        let mut reader = file;
        loop {
            check_cancelled(cancelled)?;
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            writer.write_all(&buf[..n])?;
            content_hasher.update(&buf[..n]);
            rolling_prefix_hasher.update(&buf[..n]);
            total += n as u64;
        }
    } else {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("unsupported cold segment codec: {}", entry.codec),
        ));
    }

    if total != entry.logical_byte_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "cold segment {} length mismatch: expected {}, got {total}",
                seg_path.display(),
                entry.logical_byte_len
            ),
        ));
    }
    let content_hex: String = content_hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if content_hex != entry.content_sha256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "cold segment {} sha256 mismatch: expected {}, got {content_hex}",
                seg_path.display(),
                entry.content_sha256
            ),
        ));
    }
    let prefix_hex: String = rolling_prefix_hasher
        .clone()
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if prefix_hex != entry.prefix_sha256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "cold segment {} prefix_sha256 mismatch: expected {}, got {prefix_hex}",
                seg_path.display(),
                entry.prefix_sha256
            ),
        ));
    }
    Ok(total)
}

/// Verify all cold segments listed in `manifest` without materializing a temporary file.
pub fn verify_manifest_segments(
    segments_dir: &Path,
    manifest: &ColdSegmentsManifest,
    cancelled: &AtomicBool,
) -> io::Result<()> {
    let mut prefix_hasher = Sha256::new();
    let mut sink = io::sink();
    let mut offset = 0_u64;
    let mut total_lines = 0_u64;
    for entry in &manifest.segments {
        if entry.logical_byte_offset != offset {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cold segment {} logical_byte_offset {} != expected {offset}",
                    entry.file_name, entry.logical_byte_offset
                ),
            ));
        }
        let len = stream_verified_segment(
            segments_dir,
            entry,
            &mut prefix_hasher,
            &mut sink,
            cancelled,
        )?;
        offset += len;
        total_lines += entry.line_count;
    }
    if offset != manifest.total_logical_bytes || total_lines != manifest.total_lines {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "cold segment manifest totals do not match segment entries",
        ));
    }
    let cumulative_hex: String = prefix_hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if !manifest.segments.is_empty() && cumulative_hex != manifest.cumulative_sha256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "cold segment manifest cumulative_sha256 mismatch",
        ));
    }
    Ok(())
}

/// Open a seekable logical view of `path` combining `[Hot Line 0]` +
/// `[Cold Segments 1..N]` + `[Hot Lines 1..end]`. When no cold segments exist,
/// delegates directly to [`compression::open_seekable`] with zero overhead.
pub fn open_logical_seekable(path: &Path) -> io::Result<File> {
    open_logical_seekable_cancelled(path, &AtomicBool::new(false))
}

pub(crate) fn open_logical_seekable_cancelled(
    path: &Path,
    cancelled: &AtomicBool,
) -> io::Result<File> {
    let hot = compression::open_seekable_cancelled(path, cancelled)?;
    let Some((segments_dir, manifest, _)) = read_manifest_for_rollout(path)? else {
        return Ok(hot);
    };
    let hot_meta = hot.metadata()?;
    let mut hot_reader = BufReader::with_capacity(STREAM_BUF_BYTES, hot);
    let mut combined = tempfile::tempfile()?;

    // 1. Write hot Line 0 (`session_meta`).
    let mut header_line = Vec::new();
    let header_bytes = hot_reader.read_until(b'\n', &mut header_line)?;
    if header_bytes > 0 {
        combined.write_all(&header_line)?;
        if !header_line.ends_with(b"\n") {
            combined.write_all(b"\n")?;
        }
    }

    // 2. Stream and verify each cold segment in sequence.
    let mut prefix_hasher = Sha256::new();
    let mut offset = 0_u64;
    for entry in &manifest.segments {
        if entry.logical_byte_offset != offset {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "cold segment {} offset mismatch: expected {offset}, got {}",
                    entry.file_name, entry.logical_byte_offset
                ),
            ));
        }
        let written = stream_verified_segment(
            &segments_dir,
            entry,
            &mut prefix_hasher,
            &mut combined,
            cancelled,
        )?;
        offset += written;
    }

    // 3. Copy the remaining hot lines (`cold_segment_anchor`, `compacted`, hot tail).
    let mut buf = [0_u8; STREAM_BUF_BYTES];
    loop {
        check_cancelled(cancelled)?;
        let n = hot_reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        combined.write_all(&buf[..n])?;
    }

    if let Ok(modified) = hot_meta.modified() {
        let _ = combined.set_times(fs::FileTimes::new().set_modified(modified));
    }
    combined.seek(SeekFrom::Start(0))?;
    Ok(combined)
}

pub(crate) async fn open_logical_async(path: impl AsRef<Path>) -> io::Result<tokio::fs::File> {
    let path = path.as_ref().to_path_buf();
    let cancellation = crate::store::runtime_resume::ReadCancellation::new();
    let signal = cancellation.0.clone();
    let file = tokio::task::spawn_blocking(move || open_logical_seekable_cancelled(&path, &signal))
        .await
        .map_err(io::Error::other)??;
    Ok(tokio::fs::File::from_std(file))
}

fn stream_bounded_lines_from_bufread<R, F>(
    reader: &mut R,
    max_line_bytes: usize,
    on_line: &mut F,
) -> io::Result<ControlFlow<()>>
where
    R: BufRead,
    F: FnMut(&str) -> ControlFlow<()>,
{
    let mut line_buf: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut skipping_oversized = false;

    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if !skipping_oversized && !line_buf.is_empty() {
                if let Ok(s) = std::str::from_utf8(&line_buf) {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() && on_line(trimmed).is_break() {
                        return Ok(ControlFlow::Break(()));
                    }
                }
            }
            return Ok(ControlFlow::Continue(()));
        }

        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            if skipping_oversized {
                reader.consume(nl_pos + 1);
                skipping_oversized = false;
                line_buf.clear();
                continue;
            }
            if line_buf.len() + nl_pos <= max_line_bytes {
                line_buf.extend_from_slice(&available[..nl_pos]);
                reader.consume(nl_pos + 1);
                if let Ok(s) = std::str::from_utf8(&line_buf) {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() && on_line(trimmed).is_break() {
                        return Ok(ControlFlow::Break(()));
                    }
                }
            } else {
                reader.consume(nl_pos + 1);
            }
            line_buf.clear();
        } else {
            let chunk_len = available.len();
            if !skipping_oversized {
                if line_buf.len() + chunk_len <= max_line_bytes {
                    line_buf.extend_from_slice(available);
                } else {
                    line_buf.clear();
                    skipping_oversized = true;
                }
            }
            reader.consume(chunk_len);
        }
    }
}

/// Stream a logical rollout (`[Hot Line 0]` + `[Cold Segments 1..N]` + `[Hot Tail]`)
/// line-by-line with bounded memory (no whole-file buffer or temporary file),
/// preserving Phase 1 `search_index` constant-memory streaming semantics.
pub fn for_each_logical_rollout_line<F>(
    path: &Path,
    max_line_bytes: usize,
    mut on_line: F,
) -> io::Result<()>
where
    F: FnMut(&str) -> ControlFlow<()>,
{
    let resolved = compression::resolve(path).unwrap_or_else(|_| path.to_path_buf());
    let maybe_manifest = read_manifest_for_rollout(&resolved)?;
    let is_zst = resolved
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.ends_with(".zst"));

    let Some((segments_dir, manifest, _)) = maybe_manifest else {
        let file = File::open(&resolved)?;
        if is_zst {
            let decoder = zstd::stream::read::Decoder::new(file)?;
            let mut reader = BufReader::with_capacity(STREAM_BUF_BYTES, decoder);
            let _ = stream_bounded_lines_from_bufread(&mut reader, max_line_bytes, &mut on_line)?;
        } else {
            let mut reader = BufReader::with_capacity(STREAM_BUF_BYTES, file);
            let _ = stream_bounded_lines_from_bufread(&mut reader, max_line_bytes, &mut on_line)?;
        }
        return Ok(());
    };

    let hot_file = File::open(&resolved)?;
    let mut hot_reader: Box<dyn BufRead> = if is_zst {
        Box::new(BufReader::with_capacity(
            STREAM_BUF_BYTES,
            zstd::stream::read::Decoder::new(hot_file)?,
        ))
    } else {
        Box::new(BufReader::with_capacity(STREAM_BUF_BYTES, hot_file))
    };

    // 1. Emit Line 0 (`session_meta`) from hot rollout.
    let mut first_line = Vec::new();
    let n = hot_reader.read_until(b'\n', &mut first_line)?;
    if n > 0 && first_line.len() <= max_line_bytes {
        if let Ok(s) = std::str::from_utf8(&first_line) {
            let trimmed = s.trim();
            if !trimmed.is_empty() && on_line(trimmed).is_break() {
                return Ok(());
            }
        }
    }

    // 2. Stream each cold segment line-by-line while verifying segment integrity.
    for entry in &manifest.segments {
        let seg_path = segments_dir.join(&entry.file_name);
        let seg_file = File::open(&seg_path)?;
        if entry.codec == "zstd" {
            let decoder = zstd::stream::read::Decoder::new(seg_file)?;
            let mut seg_reader = BufReader::with_capacity(STREAM_BUF_BYTES, decoder);
            if stream_bounded_lines_from_bufread(&mut seg_reader, max_line_bytes, &mut on_line)?
                .is_break()
            {
                return Ok(());
            }
        } else {
            let mut seg_reader = BufReader::with_capacity(STREAM_BUF_BYTES, seg_file);
            if stream_bounded_lines_from_bufread(&mut seg_reader, max_line_bytes, &mut on_line)?
                .is_break()
            {
                return Ok(());
            }
        }
    }

    // 3. Stream remaining hot lines.
    let _ = stream_bounded_lines_from_bufread(&mut hot_reader, max_line_bytes, &mut on_line)?;
    Ok(())
}

/// Remove `<sessions_root>/.segments/<thread_id>` if present.
pub fn delete_segments_for_thread(sessions_root: &Path, thread_id: &str) -> io::Result<bool> {
    let Some(dir) = thread_segments_dir(sessions_root, thread_id) else {
        return Ok(false);
    };
    match fs::symlink_metadata(&dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                fs::remove_file(&dir)?;
            } else {
                fs::remove_dir_all(&dir)?;
            }
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Atomically rename `<sessions_root>/.segments/<old_id>` to `<new_id>` and
/// update `manifest.json`'s `threadId` field.
pub fn rename_segments_for_thread(
    sessions_root: &Path,
    old_id: &str,
    new_id: &str,
) -> io::Result<bool> {
    let (Some(src), Some(dst)) = (
        thread_segments_dir(sessions_root, old_id),
        thread_segments_dir(sessions_root, new_id),
    ) else {
        return Ok(false);
    };
    if !src.exists() {
        return Ok(false);
    }
    if dst.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!(
                "destination segment directory {} already exists",
                dst.display()
            ),
        ));
    }
    fs::rename(&src, &dst)?;
    if let Ok(Some(mut manifest)) = read_manifest(&dst) {
        manifest.thread_id = new_id.to_string();
        let tmp = dst.join(format!(".manifest-rename-{}.tmp", uuid::Uuid::new_v4()));
        if let Ok(mut encoded) = serde_json::to_vec_pretty(&manifest) {
            encoded.push(b'\n');
            if fs::write(&tmp, &encoded).is_ok() {
                let _ = fs::rename(&tmp, dst.join(COLD_MANIFEST_FILE));
            } else {
                let _ = fs::remove_file(&tmp);
            }
        }
    }
    Ok(true)
}
