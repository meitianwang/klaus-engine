//! Content-addressed shared media pool for display-time history projection.
//!
//! Inline base64 image, document, audio, and video payloads without a surviving
//! file on disk are stored once under `<config_home>/media/<sha256-16hex>.<ext>`
//! so paged history reads pass compact file references instead of repeating
//! multi-megabyte base64 strings across IPC frames.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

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
