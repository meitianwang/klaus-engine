//! Content-addressed external storage (CAS) for oversized rollout payloads,
//! nested compaction media, and review checkpoints.
//!
//! Two content-addressed tiers live under `<config_root>/media/`:
//! - `<config_root>/media/<sha256-16hex>.<ext>`: shared decoded media files
//!   referenced by `Message` content blocks via `sourcePath` (compatible with
//!   [`crate::store::media_pool`]).
//! - `<config_root>/media/cas/<sha256-64hex>.{cas,blob}.zst`: zstd-compressed,
//!   SHA-256-verified CAS objects for oversized structured checkpoints
//!   (`approvalParentHistory`) and large inline `data:<mime>;base64,...` blobs
//!   embedded inside review transcripts.
//!
//! Storing a non-null `$klausCas` envelope object in place of an inline
//! `approvalParentHistory` payload preserves fast-forward anchor detection in
//! [`crate::store::runtime_resume`] (`first_byte != b'n'`) while reducing multi-
//! megabyte repeated checkpoints to ~200 bytes and deduplicating shared binary
//! blobs across compaction rounds and conversations.

use crate::runtime_values::{runtime_json, RuntimeJson, RuntimeString};
use crate::schemas::rollout::RolloutItem;
use crate::store::media_pool::{
    decode_base64_payload, parse_base64_data_url, pool_message_media_in,
};
use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

/// Current CAS envelope schema tag stored under `"$klausCas"`.
pub const CAS_SCHEMA_VERSION: &str = "v1";

/// URI scheme used inside CAS-compressed JSON checkpoints to reference a
/// deduplicated binary data-URL payload stored as `<sha256>.blob.zst`.
pub const CAS_BLOB_URI_PREFIX: &str = "klaus-cas-blob://v1/";

/// Default line byte size threshold below which migration skips CAS JSON parsing.
pub const DEFAULT_MIN_CAS_LINE_BYTES: usize = 16 * 1024;

/// Default inline base64 blob byte threshold for deduplicated `.blob.zst` extraction.
pub const DEFAULT_MIN_CAS_BLOB_BYTES: usize = 16 * 1024;

/// Default serialized JSON byte threshold for externalizing a checkpoint object.
pub const DEFAULT_MIN_CAS_CHECKPOINT_BYTES: usize = 16 * 1024;

/// Live-write threshold for externalizing a checkpoint object (`32 KiB`).
pub const WRITE_MIN_CAS_CHECKPOINT_BYTES: usize = 32 * 1024;

/// Size thresholds controlling CAS externalization during writes or migrations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CasThresholds {
    pub min_line_bytes: usize,
    pub min_inline_blob_bytes: usize,
    pub min_checkpoint_bytes: usize,
}

impl Default for CasThresholds {
    fn default() -> Self {
        Self::migration()
    }
}

impl CasThresholds {
    /// Thresholds used by `rollout_migration` v2 when slimming stored rollouts.
    pub const fn migration() -> Self {
        Self {
            min_line_bytes: DEFAULT_MIN_CAS_LINE_BYTES,
            min_inline_blob_bytes: DEFAULT_MIN_CAS_BLOB_BYTES,
            min_checkpoint_bytes: DEFAULT_MIN_CAS_CHECKPOINT_BYTES,
        }
    }

    /// Thresholds used on live rollout appends so multi-megabyte checkpoints
    /// never bloat hot JSONL files between maintenance passes.
    pub const fn live_write() -> Self {
        Self {
            min_line_bytes: WRITE_MIN_CAS_CHECKPOINT_BYTES,
            min_inline_blob_bytes: DEFAULT_MIN_CAS_BLOB_BYTES,
            min_checkpoint_bytes: WRITE_MIN_CAS_CHECKPOINT_BYTES,
        }
    }
}

/// Compact non-null JSON envelope stored in rollout rows in place of an
/// externalized structured payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CasEnvelope {
    #[serde(rename = "$klausCas")]
    pub schema: String,
    pub kind: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cas_path: Option<String>,
    pub raw_bytes: u64,
    pub stored_bytes: u64,
}

/// Result of inspecting and externalizing a single JSONL rollout line.
#[derive(Debug, Clone)]
pub struct ExternalizedLine {
    /// Transformed JSONL bytes (always `\n`-terminated when `changed` is true),
    /// or empty when unchanged.
    pub rewritten: Option<Vec<u8>>,
    /// Relative paths under `<config_root>/` (`media/...` or `media/cas/...`)
    /// referenced by this line after externalization.
    pub asset_refs: BTreeSet<String>,
    /// Raw payload bytes moved out of inline JSON into CAS/media pool on this pass.
    pub externalized_raw_bytes: u64,
}

/// Derive the self-contained `<config_root>` owning a rollout file so isolated
/// test directories and custom stores keep their `media/` and `media/cas/`
/// trees strictly inside their own root rather than touching global `HOME`.
pub fn config_root_for_rollout(rollout_path: &Path) -> PathBuf {
    let mut cursor = rollout_path.parent();
    while let Some(dir) = cursor {
        if dir.file_name().and_then(|n| n.to_str()) == Some("sessions") {
            if let Some(root) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
                return root.to_path_buf();
            }
        }
        cursor = dir.parent();
    }
    rollout_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from(crate::fs::paths::config_home()))
}

/// Shared media pool directory (`<config_root>/media`).
pub fn media_dir_for_config_root(config_root: &Path) -> PathBuf {
    config_root.join("media")
}

/// Content-addressed compressed object pool (`<config_root>/media/cas`).
pub fn cas_dir_for_config_root(config_root: &Path) -> PathBuf {
    config_root.join("media").join("cas")
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn is_valid_sha256_hex(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Atomically write compressed bytes to `<cas_dir>/<sha256>.<ext>.zst` if not
/// already present, returning `(target_path, stored_bytes)`.
pub fn store_cas_object_in(
    cas_dir: &Path,
    raw_bytes: &[u8],
    suffix: &str,
) -> io::Result<(PathBuf, String, u64)> {
    let hash = sha256_hex(raw_bytes);
    let file_name = format!("{hash}.{suffix}.zst");
    let target = cas_dir.join(&file_name);
    if let Ok(meta) = fs::metadata(&target) {
        if meta.is_file() && meta.len() > 0 {
            return Ok((target, hash, meta.len()));
        }
    }
    crate::fs::private_permissions::create_private_dir_all(cas_dir)?;
    let compressed = zstd::stream::encode_all(raw_bytes, 3)?;
    let stored_len = compressed.len() as u64;
    let tmp_path = cas_dir.join(format!(
        ".cas-{}-{}.tmp",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let write_res = (|| -> io::Result<()> {
        let mut file = crate::fs::private_permissions::private_std_open_options()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(&compressed)?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    match fs::rename(&tmp_path, &target) {
        Ok(()) => Ok((target, hash, stored_len)),
        Err(err) => {
            let _ = fs::remove_file(&tmp_path);
            if let Ok(meta) = fs::metadata(&target) {
                if meta.is_file() && meta.len() > 0 {
                    return Ok((target, hash, meta.len()));
                }
            }
            Err(err)
        }
    }
}

/// Read, zstd-decompress, and SHA-256-verify a CAS object file.
pub fn read_verified_cas_file(path: &Path, expected_sha256: &str) -> io::Result<Vec<u8>> {
    if !is_valid_sha256_hex(expected_sha256) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid CAS sha256 digest: {expected_sha256}"),
        ));
    }
    let file = File::open(path)?;
    let mut decoder = zstd::stream::read::Decoder::new(file)?;
    let mut decoded = Vec::new();
    decoder.read_to_end(&mut decoded)?;
    let actual = sha256_hex(&decoded);
    if actual != expected_sha256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "CAS object integrity mismatch for {}: expected {expected_sha256}, got {actual}",
                path.display()
            ),
        ));
    }
    Ok(decoded)
}

fn encode_blob_uri(sha256: &str, declared_mime: Option<&str>) -> String {
    match declared_mime {
        Some(mime) if !mime.is_empty() => format!("{CAS_BLOB_URI_PREFIX}{sha256}?mime={mime}"),
        _ => format!("{CAS_BLOB_URI_PREFIX}{sha256}"),
    }
}

fn parse_blob_uri(text: &str) -> Option<(&str, Option<&str>)> {
    let rest = text.strip_prefix(CAS_BLOB_URI_PREFIX)?;
    match rest.split_once("?mime=") {
        Some((hash, mime)) if is_valid_sha256_hex(hash) => {
            Some((hash, (!mime.is_empty()).then_some(mime)))
        }
        None if is_valid_sha256_hex(rest) => Some((rest, None)),
        _ => None,
    }
}

const EMBEDDED_BLOB_OPEN: &str = "<<klaus-cas-blob://v1/";
const EMBEDDED_BLOB_CLOSE: &str = ">>";

fn is_base64_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'+' || b == b'/' || b == b'='
}

fn extract_embedded_data_urls(
    input: &str,
    cas_dir: &Path,
    min_blob_bytes: usize,
    refs: &mut BTreeSet<String>,
    saved_raw_bytes: &mut u64,
) -> io::Result<Option<String>> {
    let mut out = String::new();
    let mut cursor = 0usize;
    let mut any_replaced = false;
    let bytes = input.as_bytes();

    while let Some(rel_pos) = input[cursor..].find("data:") {
        let start = cursor + rel_pos;
        let after_data = start + 5;
        let max_header_end = (after_data + 128).min(bytes.len());
        let Some(semi_rel) = input[after_data..max_header_end].find(";base64,") else {
            cursor = after_data;
            continue;
        };
        let mime = &input[after_data..after_data + semi_rel];
        if !mime
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'+' | b'-' | b'.'))
        {
            cursor = after_data;
            continue;
        }
        let b64_start = after_data + semi_rel + ";base64,".len();
        let mut b64_end = b64_start;
        while b64_end < bytes.len() && is_base64_byte(bytes[b64_end]) {
            b64_end += 1;
        }
        let b64_payload = &input[b64_start..b64_end];
        if b64_payload.len() >= min_blob_bytes {
            if let Ok(decoded) = STANDARD.decode(b64_payload) {
                // Guarantee lossless byte-for-byte restoration for cryptographic message fingerprints.
                if STANDARD.encode(&decoded) == b64_payload {
                    if !any_replaced {
                        out.reserve(input.len().saturating_sub(b64_payload.len()) + 256);
                    }
                    out.push_str(&input[cursor..start]);
                    let (_, hash, _) = store_cas_object_in(cas_dir, &decoded, "blob")?;
                    refs.insert(format!("media/cas/{hash}.blob.zst"));
                    let token = format!(
                        "<<{}>>",
                        encode_blob_uri(&hash, (!mime.is_empty()).then_some(mime))
                    );
                    let span_len = (b64_end - start) as u64;
                    *saved_raw_bytes += span_len.saturating_sub(token.len() as u64);
                    out.push_str(&token);
                    any_replaced = true;
                    cursor = b64_end;
                    continue;
                }
            }
        }
        cursor = b64_end.max(after_data);
    }

    if any_replaced {
        out.push_str(&input[cursor..]);
        Ok(Some(out))
    } else {
        Ok(None)
    }
}

fn collect_embedded_blob_uris(input: &str, refs: &mut BTreeSet<String>) {
    let mut cursor = 0usize;
    while let Some(rel) = input[cursor..].find(EMBEDDED_BLOB_OPEN) {
        let token_start = cursor + rel + 2; // skip "<<"
        let Some(close_rel) = input[token_start..].find(EMBEDDED_BLOB_CLOSE) else {
            break;
        };
        let uri = &input[token_start..token_start + close_rel];
        if let Some((hash, _)) = parse_blob_uri(uri) {
            refs.insert(format!("media/cas/{hash}.blob.zst"));
        }
        cursor = token_start + close_rel + EMBEDDED_BLOB_CLOSE.len();
    }
}

fn hydrate_embedded_blob_uris(input: &str, cas_dir: &Path) -> io::Result<Option<String>> {
    if !input.contains(EMBEDDED_BLOB_OPEN) {
        return Ok(None);
    }
    let mut out = String::new();
    let mut cursor = 0usize;
    let mut any_hydrated = false;
    while let Some(rel) = input[cursor..].find(EMBEDDED_BLOB_OPEN) {
        let open_pos = cursor + rel;
        let uri_start = open_pos + 2;
        let Some(close_rel) = input[uri_start..].find(EMBEDDED_BLOB_CLOSE) else {
            break;
        };
        let uri_end = uri_start + close_rel;
        let uri = &input[uri_start..uri_end];
        if let Some((hash, declared_mime)) = parse_blob_uri(uri) {
            let blob_path = cas_dir.join(format!("{hash}.blob.zst"));
            let raw = read_verified_cas_file(&blob_path, hash)?;
            let encoded = STANDARD.encode(&raw);
            out.push_str(&input[cursor..open_pos]);
            match declared_mime {
                Some(mime) => out.push_str(&format!("data:{mime};base64,{encoded}")),
                None => out.push_str(&format!("data:;base64,{encoded}")),
            }
            any_hydrated = true;
            cursor = uri_end + EMBEDDED_BLOB_CLOSE.len();
        } else {
            cursor = uri_end + EMBEDDED_BLOB_CLOSE.len();
        }
    }
    if any_hydrated {
        out.push_str(&input[cursor..]);
        Ok(Some(out))
    } else {
        Ok(None)
    }
}

fn extract_inline_blobs_from_value(
    value: &mut Value,
    cas_dir: &Path,
    min_blob_bytes: usize,
    refs: &mut BTreeSet<String>,
    saved_raw_bytes: &mut u64,
) -> io::Result<bool> {
    let mut changed = false;
    match value {
        Value::String(s) => {
            if let Some((hash, _)) = parse_blob_uri(s) {
                refs.insert(format!("media/cas/{hash}.blob.zst"));
                return Ok(false);
            }
            collect_embedded_blob_uris(s, refs);
            if s.len() >= min_blob_bytes && s.starts_with("data:") {
                if let Some((declared_mime, b64_payload)) = parse_base64_data_url(s) {
                    if b64_payload.len() >= min_blob_bytes {
                        if let Some(decoded) = decode_base64_payload(b64_payload) {
                            if STANDARD.encode(&decoded) == b64_payload {
                                let original_len = s.len() as u64;
                                let (_, hash, _) = store_cas_object_in(cas_dir, &decoded, "blob")?;
                                refs.insert(format!("media/cas/{hash}.blob.zst"));
                                *s = encode_blob_uri(&hash, declared_mime);
                                *saved_raw_bytes += original_len.saturating_sub(s.len() as u64);
                                return Ok(true);
                            }
                        }
                    }
                }
            }
            if s.len() >= min_blob_bytes {
                if let Some(rewritten) =
                    extract_embedded_data_urls(s, cas_dir, min_blob_bytes, refs, saved_raw_bytes)?
                {
                    *s = rewritten;
                    return Ok(true);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                changed |= extract_inline_blobs_from_value(
                    item,
                    cas_dir,
                    min_blob_bytes,
                    refs,
                    saved_raw_bytes,
                )?;
            }
        }
        Value::Object(map) => {
            for child in map.values_mut() {
                changed |= extract_inline_blobs_from_value(
                    child,
                    cas_dir,
                    min_blob_bytes,
                    refs,
                    saved_raw_bytes,
                )?;
            }
        }
        _ => {}
    }
    Ok(changed)
}

fn hydrate_inline_blobs_in_value(value: &mut Value, cas_dir: &Path) -> io::Result<()> {
    match value {
        Value::String(s) => {
            if let Some((hash, declared_mime)) = parse_blob_uri(s) {
                let blob_path = cas_dir.join(format!("{hash}.blob.zst"));
                let raw = read_verified_cas_file(&blob_path, hash)?;
                let encoded = STANDARD.encode(&raw);
                *s = match declared_mime {
                    Some(mime) => format!("data:{mime};base64,{encoded}"),
                    None => format!("data:;base64,{encoded}"),
                };
            } else if let Some(restored) = hydrate_embedded_blob_uris(s, cas_dir)? {
                *s = restored;
            }
        }
        Value::Array(items) => {
            for item in items {
                hydrate_inline_blobs_in_value(item, cas_dir)?;
            }
        }
        Value::Object(map) => {
            for child in map.values_mut() {
                hydrate_inline_blobs_in_value(child, cas_dir)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Check whether `value` is a `$klausCas` envelope object.
pub fn is_cas_envelope_value(value: &Value) -> bool {
    value
        .as_object()
        .and_then(|obj| obj.get("$klausCas"))
        .and_then(Value::as_str)
        .is_some()
}

fn externalize_checkpoint_field(
    field_value: &mut Value,
    kind: &str,
    config_root: &Path,
    thresholds: CasThresholds,
    refs: &mut BTreeSet<String>,
    externalized_raw_bytes: &mut u64,
) -> io::Result<bool> {
    if field_value.is_null() {
        return Ok(false);
    }
    if is_cas_envelope_value(field_value) {
        let env: CasEnvelope = serde_json::from_value(field_value.clone())
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
        refs.insert(format!("media/cas/{}.cas.zst", env.sha256));
        collect_nested_blob_refs_from_cas(&env, config_root, refs)?;
        return Ok(false);
    }

    let raw_before = serde_json::to_vec(field_value)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    if raw_before.len() < thresholds.min_checkpoint_bytes {
        return Ok(false);
    }

    let cas_dir = cas_dir_for_config_root(config_root);
    let mut working = field_value.clone();
    let mut blob_saved = 0_u64;
    extract_inline_blobs_from_value(
        &mut working,
        &cas_dir,
        thresholds.min_inline_blob_bytes,
        refs,
        &mut blob_saved,
    )?;
    let normalized_bytes = serde_json::to_vec(&working)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let (target, sha256, stored_bytes) = store_cas_object_in(&cas_dir, &normalized_bytes, "cas")?;
    refs.insert(format!("media/cas/{sha256}.cas.zst"));
    let envelope = CasEnvelope {
        schema: CAS_SCHEMA_VERSION.to_string(),
        kind: kind.to_string(),
        sha256,
        cas_path: Some(target.to_string_lossy().into_owned()),
        raw_bytes: raw_before.len() as u64,
        stored_bytes,
    };
    let env_value = serde_json::to_value(&envelope)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let env_len = serde_json::to_vec(&env_value)
        .map(|v| v.len() as u64)
        .unwrap_or(200);
    *field_value = env_value;
    *externalized_raw_bytes += (raw_before.len() as u64)
        .saturating_sub(env_len)
        .max(blob_saved);
    Ok(true)
}

fn resolve_cas_file_for_envelope(
    envelope: &CasEnvelope,
    fallback_config_root: Option<&Path>,
) -> io::Result<(PathBuf, PathBuf)> {
    let file_name = format!("{}.cas.zst", envelope.sha256);
    if let Some(explicit) = &envelope.cas_path {
        let path = PathBuf::from(explicit);
        if path.is_file() {
            let cas_dir = path
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from("."));
            return Ok((path, cas_dir));
        }
    }
    if let Some(root) = fallback_config_root {
        let cas_dir = cas_dir_for_config_root(root);
        let candidate = cas_dir.join(&file_name);
        if candidate.is_file() {
            return Ok((candidate, cas_dir));
        }
    }
    let default_root = PathBuf::from(crate::fs::paths::config_home());
    let default_cas_dir = cas_dir_for_config_root(&default_root);
    let default_candidate = default_cas_dir.join(&file_name);
    if default_candidate.is_file() {
        return Ok((default_candidate, default_cas_dir));
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!("missing CAS checkpoint object {file_name}"),
    ))
}

fn collect_nested_blob_refs_from_cas(
    envelope: &CasEnvelope,
    config_root: &Path,
    refs: &mut BTreeSet<String>,
) -> io::Result<()> {
    let (cas_file, _) = resolve_cas_file_for_envelope(envelope, Some(config_root))?;
    let bytes = read_verified_cas_file(&cas_file, &envelope.sha256)?;
    let parsed: Value = serde_json::from_slice(&bytes)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    collect_blob_uris_in_value(&parsed, refs);
    Ok(())
}

fn collect_blob_uris_in_value(value: &Value, refs: &mut BTreeSet<String>) {
    match value {
        Value::String(s) => {
            if let Some((hash, _)) = parse_blob_uri(s) {
                refs.insert(format!("media/cas/{hash}.blob.zst"));
            } else {
                collect_embedded_blob_uris(s, refs);
            }
        }
        Value::Array(arr) => {
            for v in arr {
                collect_blob_uris_in_value(v, refs);
            }
        }
        Value::Object(map) => {
            for v in map.values() {
                collect_blob_uris_in_value(v, refs);
            }
        }
        _ => {}
    }
}

/// Hydrate a `serde_json::Value` if it is a `$klausCas` envelope; returns a
/// clone of `value` unchanged when it is already inline JSON.
pub fn hydrate_cas_serde_value(
    value: &Value,
    fallback_config_root: Option<&Path>,
) -> io::Result<Value> {
    if !is_cas_envelope_value(value) {
        return Ok(value.clone());
    }
    let envelope: CasEnvelope = serde_json::from_value(value.clone())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    if envelope.schema != CAS_SCHEMA_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("unsupported CAS schema version: {}", envelope.schema),
        ));
    }
    let (cas_file, cas_dir) = resolve_cas_file_for_envelope(&envelope, fallback_config_root)?;
    let decoded = read_verified_cas_file(&cas_file, &envelope.sha256)?;
    let mut restored: Value = serde_json::from_slice(&decoded)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    hydrate_inline_blobs_in_value(&mut restored, &cas_dir)?;
    Ok(restored)
}

/// Hydrate a `RuntimeJson` checkpoint value if it carries a `$klausCas` envelope,
/// returning `Ok(Some(hydrated_json_text))` when externalized or `Ok(None)` in
/// O(1) when `value` is an inline JSON checkpoint.
pub fn hydrate_cas_runtime_json(
    value: &RuntimeJson,
    fallback_config_root: Option<&Path>,
) -> Result<Option<String>, RuntimeString> {
    let is_cas = value
        .as_object()
        .is_some_and(|obj| obj.get("$klausCas").is_some());
    if !is_cas {
        return Ok(None);
    }
    let text = runtime_json::stringify(value)
        .try_to_utf8()
        .map_err(|_| RuntimeString::from("Invalid CAS checkpoint envelope encoding."))?;
    let raw: Value = serde_json::from_str(&text)
        .map_err(|err| RuntimeString::from(format!("Invalid CAS checkpoint envelope: {err}")))?;
    let restored = hydrate_cas_serde_value(&raw, fallback_config_root)
        .map_err(|err| RuntimeString::from(format!("Cannot hydrate CAS checkpoint: {err}")))?;
    serde_json::to_string(&restored)
        .map(Some)
        .map_err(|err| RuntimeString::from(format!("Cannot serialize hydrated checkpoint: {err}")))
}

fn collect_media_source_paths_in_value(
    value: &Value,
    media_dir: &Path,
    config_root: &Path,
    refs: &mut BTreeSet<String>,
) -> io::Result<()> {
    match value {
        Value::Object(map) => {
            if is_cas_object_map(map) {
                let env: CasEnvelope = serde_json::from_value(Value::Object(map.clone()))
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
                refs.insert(format!("media/cas/{}.cas.zst", env.sha256));
                collect_nested_blob_refs_from_cas(&env, config_root, refs)?;
            }
            if let Some(sp) = map.get("sourcePath").and_then(Value::as_str) {
                let path = Path::new(sp);
                if let Ok(rel) = path.strip_prefix(media_dir) {
                    if let Some(name) = rel.file_name().and_then(|n| n.to_str()) {
                        refs.insert(format!("media/{name}"));
                    }
                }
            }
            if map.get("k").and_then(Value::as_str) == Some("control") {
                if let Some(inner_line) = map.get("line").and_then(Value::as_str) {
                    if inner_line.contains("sourcePath") || inner_line.contains("$klausCas") {
                        if let Ok(inner_val) = serde_json::from_str::<Value>(inner_line) {
                            collect_media_source_paths_in_value(
                                &inner_val,
                                media_dir,
                                config_root,
                                refs,
                            )?;
                        }
                    }
                }
            }
            for child in map.values() {
                collect_media_source_paths_in_value(child, media_dir, config_root, refs)?;
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_media_source_paths_in_value(item, media_dir, config_root, refs)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Collect all `media/<file>` and `media/cas/<file>` asset paths referenced by
/// a single serialized JSONL line under `config_root`.
pub fn collect_line_asset_refs(
    raw_line: &[u8],
    config_root: &Path,
) -> io::Result<BTreeSet<String>> {
    let trimmed = raw_line.trim_ascii();
    if trimmed.is_empty()
        || (!trimmed.windows(10).any(|w| w == b"sourcePath")
            && !trimmed.windows(9).any(|w| w == b"$klausCas"))
    {
        return Ok(BTreeSet::new());
    }
    let parsed: Value = serde_json::from_slice(trimmed)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let mut refs = BTreeSet::new();
    let media_dir = media_dir_for_config_root(config_root);
    collect_media_source_paths_in_value(&parsed, &media_dir, config_root, &mut refs)?;
    Ok(refs)
}

/// Rewrite absolute `sourcePath` and `casPath` fields inside a rollout JSONL
/// line so they point at `target_config_root/media/...`.
pub fn rewrite_line_asset_paths_to_root(
    raw_line: &[u8],
    target_config_root: &Path,
) -> io::Result<Vec<u8>> {
    let trimmed = raw_line.trim_ascii_end();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if !trimmed.windows(10).any(|w| w == b"sourcePath")
        && !trimmed.windows(9).any(|w| w == b"$klausCas")
    {
        let mut out = trimmed.to_vec();
        out.push(b'\n');
        return Ok(out);
    }
    let mut value: Value = serde_json::from_slice(trimmed)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let target_media = media_dir_for_config_root(target_config_root);
    let target_cas = cas_dir_for_config_root(target_config_root);
    rewrite_asset_paths_recursive(&mut value, &target_media, &target_cas);
    let mut out = serde_json::to_vec(&value)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    out.push(b'\n');
    Ok(out)
}

fn rewrite_asset_paths_recursive(value: &mut Value, target_media: &Path, target_cas: &Path) {
    match value {
        Value::Object(map) => {
            if is_cas_object_map(map) {
                if let Some(sha) = map.get("sha256").and_then(Value::as_str).map(str::to_owned) {
                    let new_cas = target_cas.join(format!("{sha}.cas.zst"));
                    map.insert(
                        "casPath".to_string(),
                        Value::String(new_cas.to_string_lossy().into_owned()),
                    );
                }
            }
            if let Some(sp) = map
                .get("sourcePath")
                .and_then(Value::as_str)
                .map(str::to_owned)
            {
                let p = Path::new(&sp);
                if p.parent()
                    .and_then(|parent| parent.file_name())
                    .and_then(|n| n.to_str())
                    == Some("media")
                {
                    if let Some(name) = p.file_name() {
                        let rewritten = target_media.join(name);
                        map.insert(
                            "sourcePath".to_string(),
                            Value::String(rewritten.to_string_lossy().into_owned()),
                        );
                    }
                }
            }
            if map.get("k").and_then(Value::as_str) == Some("control") {
                if let Some(inner_line) = map.get("line").and_then(Value::as_str).map(str::to_owned)
                {
                    if inner_line.contains("sourcePath") || inner_line.contains("$klausCas") {
                        if let Ok(mut inner_val) = serde_json::from_str::<Value>(&inner_line) {
                            rewrite_asset_paths_recursive(&mut inner_val, target_media, target_cas);
                            if let Ok(rewritten_inner) = serde_json::to_string(&inner_val) {
                                map.insert("line".to_string(), Value::String(rewritten_inner));
                            }
                        }
                    }
                }
            }
            for child in map.values_mut() {
                rewrite_asset_paths_recursive(child, target_media, target_cas);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                rewrite_asset_paths_recursive(item, target_media, target_cas);
            }
        }
        _ => {}
    }
}

fn is_cas_object_map(map: &Map<String, Value>) -> bool {
    map.get("$klausCas").and_then(Value::as_str).is_some()
}

/// Externalize oversized media and review checkpoints in one raw JSONL line.
///
/// Covers:
/// - Top-level `RolloutItem::Message` oversized base64 images/documents/media;
/// - `RolloutItem::Compacted` nested `replacementHistory` media AND
///   `approvalParentHistory` review checkpoints (including nested base64 blobs);
/// - `RolloutItem::Event` with `event == "approval_parent_history"`.
pub fn externalize_rollout_line_in(
    raw_line: &[u8],
    config_root: &Path,
    thresholds: CasThresholds,
) -> io::Result<ExternalizedLine> {
    let trimmed = raw_line.trim_ascii_end();
    if trimmed.len() < thresholds.min_line_bytes {
        let refs = collect_line_asset_refs(trimmed, config_root).unwrap_or_default();
        return Ok(ExternalizedLine {
            rewritten: None,
            asset_refs: refs,
            externalized_raw_bytes: 0,
        });
    }

    let text = std::str::from_utf8(trimmed)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF8 rollout line"))?;
    let media_dir = media_dir_for_config_root(config_root);
    let mut changed = false;
    let mut externalized_raw_bytes = 0_u64;
    let mut refs = BTreeSet::new();

    // Step 1: Pool typed Message / Compacted.replacementHistory media via media_pool.
    let mut working_json: Value =
        if let Some(mut item) = crate::store::rollout::parse_rollout_line(text) {
            let pooled = match &mut item {
                RolloutItem::Message { message } => pool_message_media_in(message, &media_dir),
                RolloutItem::Compacted(compacted) => {
                    let mut any = false;
                    if let Some(history) = compacted.replacement_history.as_deref_mut() {
                        for message in history {
                            any |= pool_message_media_in(message, &media_dir);
                        }
                    }
                    any
                }
                _ => false,
            };
            if pooled {
                changed = true;
                let serialized = crate::store::rollout::serialize_rollout_item(&item);
                externalized_raw_bytes +=
                    (trimmed.len() as u64).saturating_sub(serialized.len() as u64);
                serde_json::from_str(&serialized)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?
            } else {
                serde_json::from_slice(trimmed)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?
            }
        } else {
            serde_json::from_slice(trimmed)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?
        };

    // Step 2: Externalize oversized review checkpoints (`compacted.approvalParentHistory`
    // and `event == "approval_parent_history".payload`) into `<config_root>/media/cas/`.
    if let Some(obj) = working_json.as_object_mut() {
        let kind = obj.get("kind").and_then(Value::as_str).unwrap_or("");
        if kind == "compacted" {
            if let Some(approval) = obj.get_mut("approvalParentHistory") {
                if externalize_checkpoint_field(
                    approval,
                    "review_parent_checkpoint",
                    config_root,
                    thresholds,
                    &mut refs,
                    &mut externalized_raw_bytes,
                )? {
                    changed = true;
                }
            }
        } else if kind == "event"
            && obj.get("event").and_then(Value::as_str) == Some("approval_parent_history")
        {
            if let Some(payload) = obj.get_mut("payload") {
                if externalize_checkpoint_field(
                    payload,
                    "review_parent_checkpoint",
                    config_root,
                    thresholds,
                    &mut refs,
                    &mut externalized_raw_bytes,
                )? {
                    changed = true;
                }
            }
        }
    }

    collect_media_source_paths_in_value(&working_json, &media_dir, config_root, &mut refs)?;

    if !changed {
        return Ok(ExternalizedLine {
            rewritten: None,
            asset_refs: refs,
            externalized_raw_bytes: 0,
        });
    }

    let mut out = serde_json::to_vec(&working_json)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    out.push(b'\n');
    Ok(ExternalizedLine {
        rewritten: Some(out),
        asset_refs: refs,
        externalized_raw_bytes,
    })
}

/// Externalize oversized media and review checkpoints on a live `RolloutItem`
/// prior to persistence under `config_root`. Returns `None` when no payload
/// exceeds `CasThresholds::live_write()` so ordinary writes incur zero cloning.
pub fn externalize_rollout_item_for_write_in(
    item: &RolloutItem,
    config_root: &Path,
) -> Option<String> {
    let may_need_externalization = match item {
        RolloutItem::Message { .. } => true,
        RolloutItem::Compacted(_) => true,
        RolloutItem::Event(ev) => ev.event == "approval_parent_history",
        _ => false,
    };
    if !may_need_externalization {
        return None;
    }
    let serialized = crate::store::rollout::serialize_rollout_item(item);
    if serialized.len() < WRITE_MIN_CAS_CHECKPOINT_BYTES {
        return None;
    }
    let ext = externalize_rollout_line_in(
        serialized.as_bytes(),
        config_root,
        CasThresholds::live_write(),
    )
    .ok()?;
    let bytes = ext.rewritten?;
    String::from_utf8(bytes).ok().map(|mut s| {
        if s.ends_with('\n') {
            s.pop();
        }
        s
    })
}
