//! Content-addressed shared media pool for display-time history projection.
//!
//! Inline base64 image, document, audio, and video payloads without a surviving
//! file on disk are stored once under `<config_home>/media/<sha256-16hex>.<ext>`
//! so paged history reads pass compact file references instead of repeating
//! multi-megabyte base64 strings across IPC frames.

use crate::runtime_values::RuntimeString;
use crate::schemas::content::{ContentBlock, DocumentBlock, ImageBlock, MediaBlock, OutputBlock};
use crate::schemas::message::Message;
use crate::schemas::rollout::RolloutItem;
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

/// Minimum inline base64 payload size (64 KiB) before write-time media pooling
/// extracts the decoded bytes into `<config_home>/media/<sha256-16hex>.<ext>`.
pub const WRITE_POOL_MIN_BASE64_BYTES: usize = 64 * 1024;

/// A pooled image file stored in the shared content-addressed media directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PooledImage {
    pub path: String,
    pub mime_type: &'static str,
}

/// A pooled document, audio, or video file stored in the shared media directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PooledMedia {
    pub path: String,
    pub mime_type: String,
}

/// Map a declared image MIME type to its canonical extension and normalized MIME.
pub fn image_mime_and_ext(mime: &str) -> Option<(&'static str, &'static str)> {
    match mime.trim().to_ascii_lowercase().as_str() {
        "image/png" => Some(("image/png", "png")),
        "image/jpeg" => Some(("image/jpeg", "jpg")),
        "image/gif" => Some(("image/gif", "gif")),
        "image/webp" => Some(("image/webp", "webp")),
        "image/bmp" => Some(("image/bmp", "bmp")),
        "image/avif" => Some(("image/avif", "avif")),
        "image/x-icon" => Some(("image/x-icon", "ico")),
        "image/svg+xml" => Some(("image/svg+xml", "svg")),
        _ => None,
    }
}

/// Sniff common image formats from leading magic bytes.
pub fn sniff_image_mime(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.len() >= 8 && bytes[..8] == [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a] {
        return Some(("image/png", "png"));
    }
    if bytes.len() >= 3 && bytes[..3] == [0xff, 0xd8, 0xff] {
        return Some(("image/jpeg", "jpg"));
    }
    if bytes.len() > 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some(("image/webp", "webp"));
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some(("image/gif", "gif"));
    }
    None
}

/// Resolve the MIME type and extension from an optional declared type or byte sniffing.
pub fn resolve_image_mime_and_ext(
    declared_mime: Option<&str>,
    bytes: &[u8],
) -> Option<(&'static str, &'static str)> {
    declared_mime
        .and_then(image_mime_and_ext)
        .or_else(|| sniff_image_mime(bytes))
}

/// Map a declared document MIME type to its canonical MIME and extension.
pub fn document_mime_and_ext(mime: &str) -> Option<(&'static str, &'static str)> {
    match mime.trim().to_ascii_lowercase().as_str() {
        "application/pdf" => Some(("application/pdf", "pdf")),
        _ => None,
    }
}

/// Sniff supported document formats from leading magic bytes.
pub fn sniff_document_mime(bytes: &[u8]) -> Option<(&'static str, &'static str)> {
    if bytes.starts_with(b"%PDF-") {
        return Some(("application/pdf", "pdf"));
    }
    None
}

/// Resolve a document's canonical MIME and extension from declared type or magic bytes.
pub fn resolve_document_mime_and_ext(
    declared_mime: Option<&str>,
    bytes: &[u8],
) -> Option<(&'static str, &'static str)> {
    declared_mime
        .and_then(document_mime_and_ext)
        .or_else(|| sniff_document_mime(bytes))
}

fn canonical_audio_video_ext(lowered_mime: &str) -> Option<&'static str> {
    match lowered_mime {
        "video/mp4" => Some("mp4"),
        "video/webm" => Some("webm"),
        "video/quicktime" => Some("mov"),
        "video/x-m4v" => Some("m4v"),
        "audio/mpeg" => Some("mp3"),
        "audio/wav" => Some("wav"),
        "audio/mp4" => Some("m4a"),
        "audio/aac" => Some("aac"),
        "audio/flac" => Some("flac"),
        "audio/ogg" => Some("ogg"),
        "audio/opus" => Some("opus"),
        _ => None,
    }
}

fn is_valid_native_media_mime(lowered_mime: &str) -> bool {
    if matches!(
        lowered_mime,
        "video/audio/s16le"
            | "video/audio/wav"
            | "video/videoframe/jpeg2000"
            | "video/text/timestamp"
    ) {
        return true;
    }
    let rest = lowered_mime
        .strip_prefix("audio/")
        .or_else(|| lowered_mime.strip_prefix("video/"));
    let Some(rest) = rest else {
        return false;
    };
    let (subtype, params) = match rest.split_once(';') {
        Some((sub, tail)) => (sub, Some(tail)),
        None => (rest, None),
    };
    if subtype.is_empty()
        || !subtype.bytes().all(|b| {
            b.is_ascii_lowercase()
                || b.is_ascii_digit()
                || matches!(
                    b,
                    b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
                )
        })
    {
        return false;
    }
    params.is_none_or(|tail| !tail.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0')))
}

/// Resolve the pooled file extension for a declared native audio or video MIME
/// while preserving the caller's exact MIME string (including codec parameters).
pub fn resolve_native_media_mime_and_ext(declared_mime: &str) -> Option<(String, &'static str)> {
    let trimmed = declared_mime.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lowered = trimmed.to_ascii_lowercase();
    if let Some(ext) = canonical_audio_video_ext(&lowered) {
        return Some((trimmed.to_owned(), ext));
    }
    if !is_valid_native_media_mime(&lowered) {
        return None;
    }
    let base = lowered.split(';').next().unwrap_or(lowered.as_str());
    let ext = canonical_audio_video_ext(base)
        .or(match base {
            "audio/webm" => Some("webm"),
            "audio/mp3" => Some("mp3"),
            "audio/m4a" => Some("m4a"),
            "audio/wave" | "audio/x-wav" | "audio/vnd.wave" => Some("wav"),
            _ => None,
        })
        .unwrap_or("bin");
    Some((trimmed.to_owned(), ext))
}

/// Parse a `data:[<mime>];base64,<payload>` URL into its optional MIME and base64 body.
pub fn parse_base64_data_url(url: &str) -> Option<(Option<&str>, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (metadata, payload) = rest.split_once(',')?;
    let mime = metadata.strip_suffix(";base64")?;
    let mime = mime.trim();
    let declared = (!mime.is_empty()).then_some(mime);
    Some((declared, payload))
}

/// Decode a standard base64 payload, ignoring embedded ASCII whitespace.
pub fn decode_base64_payload(encoded: &str) -> Option<Vec<u8>> {
    let bytes = if encoded.bytes().any(|b| b.is_ascii_whitespace()) {
        let compact: String = encoded
            .chars()
            .filter(|ch| !ch.is_ascii_whitespace())
            .collect();
        if compact.is_empty() {
            return None;
        }
        STANDARD.decode(compact.as_bytes()).ok()?
    } else {
        if encoded.is_empty() {
            return None;
        }
        STANDARD.decode(encoded.as_bytes()).ok()?
    };
    if bytes.is_empty() {
        return None;
    }
    Some(bytes)
}

/// Store decoded image bytes in the default shared media pool (`<config_home>/media`).
pub fn pool_base64_image(encoded: &str, declared_mime: Option<&str>) -> Option<PooledImage> {
    let dir = crate::fs::paths::media_pool_dir();
    pool_base64_image_in(Path::new(&dir), encoded, declared_mime)
}

/// Store a base64 image in an explicit media pool directory.
pub fn pool_base64_image_in(
    dir: &Path,
    encoded: &str,
    declared_mime: Option<&str>,
) -> Option<PooledImage> {
    let bytes = decode_base64_payload(encoded)?;
    pool_bytes_in(dir, &bytes, declared_mime)
}

/// Store a `data:<mime>;base64,...` image URL in an explicit media pool directory.
pub fn pool_data_url_image_in(dir: &Path, data_url: &str) -> Option<PooledImage> {
    let (declared, payload) = parse_base64_data_url(data_url)?;
    pool_base64_image_in(dir, payload, declared)
}

/// Store a base64 document (such as a native PDF) in an explicit media pool directory.
pub fn pool_base64_document_in(
    dir: &Path,
    encoded: &str,
    declared_mime: Option<&str>,
) -> Option<PooledMedia> {
    let bytes = decode_base64_payload(encoded)?;
    let (canonical_mime, ext) = resolve_document_mime_and_ext(declared_mime, &bytes)?;
    let mime_type = declared_mime
        .map(str::trim)
        .filter(|m| !m.is_empty() && document_mime_and_ext(m).is_some())
        .unwrap_or(canonical_mime)
        .to_owned();
    let path = write_pooled_bytes_in(dir, &bytes, ext)?;
    Some(PooledMedia { path, mime_type })
}

/// Store a base64 native audio or video payload in an explicit media pool directory.
pub fn pool_base64_native_media_in(
    dir: &Path,
    encoded: &str,
    declared_mime: Option<&str>,
) -> Option<PooledMedia> {
    let (mime_type, ext) = resolve_native_media_mime_and_ext(declared_mime?)?;
    let bytes = decode_base64_payload(encoded)?;
    let path = write_pooled_bytes_in(dir, &bytes, ext)?;
    Some(PooledMedia { path, mime_type })
}

/// Atomically store image bytes under `<dir>/<sha256-16hex>.<ext>` and return the path.
/// Existing files at the content-addressed destination are reused without rewriting.
pub fn pool_bytes_in(dir: &Path, bytes: &[u8], declared_mime: Option<&str>) -> Option<PooledImage> {
    if bytes.is_empty() {
        return None;
    }
    let (mime_type, ext) = resolve_image_mime_and_ext(declared_mime, bytes)?;
    let path = write_pooled_bytes_in(dir, bytes, ext)?;
    Some(PooledImage { path, mime_type })
}

fn write_pooled_bytes_in(dir: &Path, bytes: &[u8], ext: &str) -> Option<String> {
    if bytes.is_empty() {
        return None;
    }
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    let target = dir.join(format!("{hex}.{ext}"));
    if target.is_file() {
        return Some(target.to_string_lossy().into_owned());
    }
    ensure_pool_dir(dir).ok()?;
    let tmp_name = format!(".{}.tmp", uuid::Uuid::new_v4());
    let tmp_path = dir.join(tmp_name);
    let write_result = (|| -> std::io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&tmp_path);
        return None;
    }
    if fs::rename(&tmp_path, &target).is_err() {
        let _ = fs::remove_file(&tmp_path);
        if !target.is_file() {
            return None;
        }
    }
    Some(target.to_string_lossy().into_owned())
}

fn ensure_pool_dir(dir: &Path) -> std::io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)
}

fn surviving_source_path(source_path: &Option<RuntimeString>) -> bool {
    source_path
        .as_ref()
        .and_then(|path| path.try_to_utf8().ok())
        .filter(|path| !path.is_empty())
        .is_some_and(|path| Path::new(&path).is_file())
}

fn pool_image_block_in(block: &mut ImageBlock, pool_dir: &Path) -> bool {
    if block.base64.len_utf16() <= WRITE_POOL_MIN_BASE64_BYTES {
        return false;
    }
    if surviving_source_path(&block.source_path) {
        block.base64 = RuntimeString::default();
        return true;
    }
    let Ok(encoded) = block.base64.try_to_utf8() else {
        return false;
    };
    let mime = block.mime_type.try_to_utf8().ok();
    let Some(pooled) = pool_base64_image_in(pool_dir, &encoded, mime.as_deref()) else {
        return false;
    };
    block.source_path = Some(pooled.path.into());
    block.base64 = RuntimeString::default();
    true
}

fn pool_document_block_in(block: &mut DocumentBlock, pool_dir: &Path) -> bool {
    if block.base64.len_utf16() <= WRITE_POOL_MIN_BASE64_BYTES {
        return false;
    }
    if surviving_source_path(&block.source_path) {
        block.base64 = RuntimeString::default();
        return true;
    }
    let Ok(encoded) = block.base64.try_to_utf8() else {
        return false;
    };
    let mime = block.mime_type.try_to_utf8().ok();
    let Some(pooled) = pool_base64_document_in(pool_dir, &encoded, mime.as_deref()) else {
        return false;
    };
    block.source_path = Some(pooled.path.into());
    block.base64 = RuntimeString::default();
    true
}

fn pool_media_block_in(block: &mut MediaBlock, pool_dir: &Path) -> bool {
    if block.base64.len_utf16() <= WRITE_POOL_MIN_BASE64_BYTES {
        return false;
    }
    if surviving_source_path(&block.source_path) {
        block.base64 = RuntimeString::default();
        return true;
    }
    let Ok(encoded) = block.base64.try_to_utf8() else {
        return false;
    };
    let mime = block.mime_type.try_to_utf8().ok();
    let Some(pooled) = pool_base64_native_media_in(pool_dir, &encoded, mime.as_deref()) else {
        return false;
    };
    block.source_path = Some(pooled.path.into());
    block.base64 = RuntimeString::default();
    true
}

fn content_blocks_have_poolable_media(blocks: &[ContentBlock]) -> bool {
    blocks.iter().any(|block| match block {
        ContentBlock::Image(img) => img.base64.len_utf16() > WRITE_POOL_MIN_BASE64_BYTES,
        ContentBlock::Document(doc) => doc.base64.len_utf16() > WRITE_POOL_MIN_BASE64_BYTES,
        ContentBlock::Media(media) => media.base64.len_utf16() > WRITE_POOL_MIN_BASE64_BYTES,
        _ => false,
    })
}

fn output_blocks_have_poolable_media(blocks: &[OutputBlock]) -> bool {
    blocks.iter().any(|block| match block {
        OutputBlock::Image(img) => img.base64.len_utf16() > WRITE_POOL_MIN_BASE64_BYTES,
        _ => false,
    })
}

fn message_has_poolable_media(message: &Message) -> bool {
    match message {
        Message::User(user) => content_blocks_have_poolable_media(&user.content),
        Message::Assistant(assistant) => content_blocks_have_poolable_media(&assistant.content),
        Message::ToolResult(result) => {
            output_blocks_have_poolable_media(&result.content)
                || result
                    .extra_user_blocks
                    .as_deref()
                    .is_some_and(content_blocks_have_poolable_media)
        }
        Message::System(_) | Message::CompactBoundary(_) => false,
    }
}

fn pool_content_blocks_in(blocks: &mut [ContentBlock], pool_dir: &Path) -> bool {
    let mut changed = false;
    for block in blocks {
        changed |= match block {
            ContentBlock::Image(img) => pool_image_block_in(img, pool_dir),
            ContentBlock::Document(doc) => pool_document_block_in(doc, pool_dir),
            ContentBlock::Media(media) => pool_media_block_in(media, pool_dir),
            _ => false,
        };
    }
    changed
}

fn pool_output_blocks_in(blocks: &mut [OutputBlock], pool_dir: &Path) -> bool {
    let mut changed = false;
    for block in blocks {
        if let OutputBlock::Image(img) = block {
            changed |= pool_image_block_in(img, pool_dir);
        }
    }
    changed
}

/// Extract oversized inline media blocks (`> 64 KiB` base64) in `message` into
/// `pool_dir`, replacing inline `base64` with a surviving `source_path`.
pub fn pool_message_media_in(message: &mut Message, pool_dir: &Path) -> bool {
    match message {
        Message::User(user) => pool_content_blocks_in(&mut user.content, pool_dir),
        Message::Assistant(assistant) => pool_content_blocks_in(&mut assistant.content, pool_dir),
        Message::ToolResult(result) => {
            let mut changed = pool_output_blocks_in(&mut result.content, pool_dir);
            if let Some(extra) = result.extra_user_blocks.as_deref_mut() {
                changed |= pool_content_blocks_in(extra, pool_dir);
            }
            changed
        }
        Message::System(_) | Message::CompactBoundary(_) => false,
    }
}

/// Pool oversized inline media across a slice of messages in the default media pool.
pub fn pool_messages_media(messages: &mut [Message]) -> bool {
    if !messages.iter().any(message_has_poolable_media) {
        return false;
    }
    let dir = crate::fs::paths::media_pool_dir();
    let pool_dir = Path::new(&dir);
    let mut changed = false;
    for message in messages {
        changed |= pool_message_media_in(message, pool_dir);
    }
    changed
}

/// Clone and pool oversized inline media inside rollout `Message` or
/// `Compacted.replacement_history` records prior to persistence. Returns `None`
/// when nothing needs pooling so normal records incur zero allocations.
pub fn pool_rollout_item_if_needed(item: &RolloutItem) -> Option<RolloutItem> {
    let needs_pool = match item {
        RolloutItem::Message { message } => message_has_poolable_media(message),
        RolloutItem::Compacted(compacted) => compacted
            .replacement_history
            .as_deref()
            .is_some_and(|history| history.iter().any(message_has_poolable_media)),
        _ => false,
    };
    if !needs_pool {
        return None;
    }
    let mut cloned = item.clone();
    let dir = crate::fs::paths::media_pool_dir();
    let pool_dir = Path::new(&dir);
    let changed = match &mut cloned {
        RolloutItem::Message { message } => pool_message_media_in(message, pool_dir),
        RolloutItem::Compacted(compacted) => {
            let mut any = false;
            if let Some(history) = compacted.replacement_history.as_deref_mut() {
                for message in history {
                    any |= pool_message_media_in(message, pool_dir);
                }
            }
            any
        }
        _ => false,
    };
    changed.then_some(cloned)
}

fn read_source_path_as_base64(source_path: &Option<RuntimeString>) -> Option<RuntimeString> {
    let path = source_path
        .as_ref()
        .and_then(|p| p.try_to_utf8().ok())
        .filter(|p| !p.is_empty())?;
    let bytes = fs::read(Path::new(&path)).ok()?;
    if bytes.is_empty() {
        return None;
    }
    Some(STANDARD.encode(&bytes).into())
}

fn hydrate_content_blocks(blocks: &mut [ContentBlock]) -> bool {
    let mut changed = false;
    for block in blocks {
        match block {
            ContentBlock::Image(img) if img.base64.is_empty() => {
                if let Some(encoded) = read_source_path_as_base64(&img.source_path) {
                    img.base64 = encoded;
                    changed = true;
                }
            }
            ContentBlock::Document(doc) if doc.base64.is_empty() => {
                if let Some(encoded) = read_source_path_as_base64(&doc.source_path) {
                    doc.base64 = encoded;
                    changed = true;
                }
            }
            ContentBlock::Media(media) if media.base64.is_empty() => {
                if let Some(encoded) = read_source_path_as_base64(&media.source_path) {
                    media.base64 = encoded;
                    changed = true;
                }
            }
            _ => {}
        }
    }
    changed
}

fn hydrate_output_blocks(blocks: &mut [OutputBlock]) -> bool {
    let mut changed = false;
    for block in blocks {
        if let OutputBlock::Image(img) = block {
            if img.base64.is_empty() {
                if let Some(encoded) = read_source_path_as_base64(&img.source_path) {
                    img.base64 = encoded;
                    changed = true;
                }
            }
        }
    }
    changed
}

/// Whether `message` contains any media block whose inline `base64` was pooled
/// out to a `source_path` file reference.
pub fn message_has_pooled_media(message: &Message) -> bool {
    let has_content = |blocks: &[ContentBlock]| {
        blocks.iter().any(|block| match block {
            ContentBlock::Image(img) => img.base64.is_empty() && img.source_path.is_some(),
            ContentBlock::Document(doc) => doc.base64.is_empty() && doc.source_path.is_some(),
            ContentBlock::Media(media) => media.base64.is_empty() && media.source_path.is_some(),
            _ => false,
        })
    };
    let has_output = |blocks: &[OutputBlock]| {
        blocks.iter().any(|block| match block {
            OutputBlock::Image(img) => img.base64.is_empty() && img.source_path.is_some(),
            _ => false,
        })
    };
    match message {
        Message::User(user) => has_content(&user.content),
        Message::Assistant(assistant) => has_content(&assistant.content),
        Message::ToolResult(result) => {
            has_output(&result.content)
                || result.extra_user_blocks.as_deref().is_some_and(has_content)
        }
        Message::System(_) | Message::CompactBoundary(_) => false,
    }
}

/// Re-hydrate pooled media blocks (`base64 == ""` with `source_path`) from disk
/// before constructing model requests or replaying original fingerprints.
pub fn hydrate_message_media(message: &mut Message) -> bool {
    match message {
        Message::User(user) => hydrate_content_blocks(&mut user.content),
        Message::Assistant(assistant) => hydrate_content_blocks(&mut assistant.content),
        Message::ToolResult(result) => {
            let mut changed = hydrate_output_blocks(&mut result.content);
            if let Some(extra) = result.extra_user_blocks.as_deref_mut() {
                changed |= hydrate_content_blocks(extra);
            }
            changed
        }
        Message::System(_) | Message::CompactBoundary(_) => false,
    }
}

/// Re-hydrate pooled media blocks across a slice of messages.
pub fn hydrate_messages_media(messages: &mut [Message]) -> bool {
    let mut changed = false;
    for message in messages {
        if message_has_pooled_media(message) {
            changed |= hydrate_message_media(message);
        }
    }
    changed
}

/// Clear `source_path` on media blocks (used only as a replay fallback to match
/// pre-pooling fingerprints computed before write-time media pooling assigned a
/// pool path).
pub fn clear_media_source_paths(message: &mut Message) {
    let clear_content = |blocks: &mut [ContentBlock]| {
        for block in blocks {
            match block {
                ContentBlock::Image(img) => img.source_path = None,
                ContentBlock::Document(doc) => doc.source_path = None,
                ContentBlock::Media(media) => media.source_path = None,
                _ => {}
            }
        }
    };
    let clear_output = |blocks: &mut [OutputBlock]| {
        for block in blocks {
            if let OutputBlock::Image(img) = block {
                img.source_path = None;
            }
        }
    };
    match message {
        Message::User(user) => clear_content(&mut user.content),
        Message::Assistant(assistant) => clear_content(&mut assistant.content),
        Message::ToolResult(result) => {
            clear_output(&mut result.content);
            if let Some(extra) = result.extra_user_blocks.as_deref_mut() {
                clear_content(extra);
            }
        }
        Message::System(_) | Message::CompactBoundary(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TINY_PNG_B64: &str =
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8b8AAAAASUVORK5CYII=";

    #[test]
    fn pools_and_deduplicates_by_content_hash() {
        let dir = tempfile::tempdir().unwrap();
        let first = pool_base64_image_in(dir.path(), TINY_PNG_B64, Some("image/png")).unwrap();
        let second = pool_base64_image_in(dir.path(), TINY_PNG_B64, None).unwrap();
        assert_eq!(first.path, second.path);
        assert_eq!(first.mime_type, "image/png");
        let name = Path::new(&first.path)
            .file_name()
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(name.len(), 16 + 1 + 3);
        assert!(name.ends_with(".png"));
        let decoded = STANDARD.decode(TINY_PNG_B64).unwrap();
        assert_eq!(fs::read(&first.path).unwrap(), decoded);
        let entries: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(
            entries.len(),
            1,
            "deduplicated into one file without leftover tmp"
        );
    }

    #[test]
    fn rejects_invalid_base64_and_unknown_unrecognized_mime() {
        let dir = tempfile::tempdir().unwrap();
        assert!(pool_base64_image_in(dir.path(), "!!!not-base64!!!", Some("image/png")).is_none());
        assert!(pool_base64_image_in(dir.path(), "", Some("image/png")).is_none());
        let text_b64 = STANDARD.encode(b"plain text, not an image");
        assert!(pool_base64_image_in(dir.path(), &text_b64, Some("text/plain")).is_none());
        assert!(pool_base64_image_in(dir.path(), &text_b64, None).is_none());
    }

    #[test]
    fn pools_data_url_images_and_maps_jpeg_to_jpg() {
        let dir = tempfile::tempdir().unwrap();
        let jpeg_bytes = vec![0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10];
        let url = format!("data:image/jpeg;base64,{}", STANDARD.encode(&jpeg_bytes));
        let pooled = pool_data_url_image_in(dir.path(), &url).unwrap();
        assert_eq!(pooled.mime_type, "image/jpeg");
        assert!(pooled.path.ends_with(".jpg"));
        assert_eq!(fs::read(&pooled.path).unwrap(), jpeg_bytes);
    }

    #[test]
    fn pools_documents_and_native_audio_video_with_exact_mime_preservation() {
        let dir = tempfile::tempdir().unwrap();

        let pdf_bytes = b"%PDF-1.7\nsynthetic document payload";
        let pdf_b64 = STANDARD.encode(pdf_bytes);
        let doc = pool_base64_document_in(dir.path(), &pdf_b64, Some("application/pdf")).unwrap();
        assert_eq!(doc.mime_type, "application/pdf");
        assert!(doc.path.ends_with(".pdf"));
        assert_eq!(fs::read(&doc.path).unwrap(), pdf_bytes);
        let sniffed_doc = pool_base64_document_in(dir.path(), &pdf_b64, None).unwrap();
        assert_eq!(sniffed_doc.path, doc.path);

        let mp4_bytes = b"\x00\x00\x00\x18ftypmp42synthetic video";
        let mp4_b64 = STANDARD.encode(mp4_bytes);
        let video = pool_base64_native_media_in(dir.path(), &mp4_b64, Some("video/mp4")).unwrap();
        assert_eq!(video.mime_type, "video/mp4");
        assert!(video.path.ends_with(".mp4"));
        assert_eq!(fs::read(&video.path).unwrap(), mp4_bytes);

        let codec_audio = pool_base64_native_media_in(
            dir.path(),
            &STANDARD.encode(b"opus-webm-stream"),
            Some("audio/webm;codecs=opus"),
        )
        .unwrap();
        assert_eq!(codec_audio.mime_type, "audio/webm;codecs=opus");
        assert!(codec_audio.path.ends_with(".webm"));

        let opaque_media = pool_base64_native_media_in(
            dir.path(),
            &STANDARD.encode(b"pcm16le-frames"),
            Some("video/audio/s16le"),
        )
        .unwrap();
        assert_eq!(opaque_media.mime_type, "video/audio/s16le");
        assert!(opaque_media.path.ends_with(".bin"));

        assert!(pool_base64_native_media_in(dir.path(), &mp4_b64, Some("audio/*")).is_none());
        assert!(pool_base64_native_media_in(dir.path(), &mp4_b64, Some("text/plain")).is_none());
        assert!(pool_base64_native_media_in(dir.path(), &mp4_b64, None).is_none());
    }
}
