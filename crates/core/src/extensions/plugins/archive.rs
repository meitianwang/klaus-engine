//! Safe plugin bundle extraction.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use flate2::read::GzDecoder;
use tar::{Archive, EntryType};

pub const MAX_PLUGIN_BUNDLE_EXTRACT_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_PLUGIN_BUNDLE_ENTRIES: usize = 20_000;

#[derive(Debug, thiserror::Error)]
pub enum PluginArchiveError {
    #[error("plugin bundle extracted size would be {bytes} bytes, exceeding maximum of {max_bytes} bytes")]
    ExtractedBundleTooLarge { bytes: u64, max_bytes: u64 },

    #[error("plugin bundle entry count exceeds maximum of {max_entries} entries")]
    TooManyEntries { max_entries: usize },

    #[error("plugin bundle contains duplicate or case-conflicting entry `{path}`")]
    DuplicateEntry { path: String },

    #[error("plugin bundle entry `{path}` escapes extraction root")]
    PathEscapesRoot { path: String },

    #[error("plugin bundle entry has an empty path")]
    EmptyPath,

    #[error("plugin bundle entry `{path}` is a link")]
    LinkEntry { path: String },

    #[error("plugin bundle entry `{path}` has unsupported type {entry_type:?}")]
    UnsupportedEntryType { path: String, entry_type: EntryType },

    #[error("{context}: {source}")]
    Io {
        context: &'static str,
        #[source]
        source: io::Error,
    },
}

impl PluginArchiveError {
    fn io(context: &'static str, source: io::Error) -> Self {
        Self::Io { context, source }
    }
}

impl From<PluginArchiveError> for io::Error {
    fn from(value: PluginArchiveError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, value)
    }
}

pub async fn unpack_tar_gz_file(
    path: impl AsRef<Path>,
    destination: impl AsRef<Path>,
    max_total_bytes: u64,
) -> io::Result<()> {
    let path = path.as_ref().to_path_buf();
    let destination = destination.as_ref().to_path_buf();
    tokio::task::spawn_blocking(move || {
        unpack_tar_gz_file_blocking(&path, &destination, max_total_bytes)
    })
    .await
    .map_err(|err| io::Error::other(format!("plugin bundle extraction task failed: {err}")))?
    .map_err(io::Error::from)
}

fn unpack_tar_gz_file_blocking(
    path: &Path,
    destination: &Path,
    max_total_bytes: u64,
) -> Result<(), PluginArchiveError> {
    fs::create_dir_all(destination).map_err(|source| {
        PluginArchiveError::io(
            "failed to create plugin bundle extraction directory",
            source,
        )
    })?;
    let file = fs::File::open(path)
        .map_err(|source| PluginArchiveError::io("failed to open plugin bundle", source))?;
    let decoder = GzDecoder::new(file);
    let mut archive = Archive::new(decoder);
    unpack_tar(&mut archive, destination, max_total_bytes)
}

fn unpack_tar<R: io::Read>(
    archive: &mut Archive<R>,
    destination: &Path,
    max_total_bytes: u64,
) -> Result<(), PluginArchiveError> {
    unpack_tar_with_limits(
        archive,
        destination,
        max_total_bytes,
        MAX_PLUGIN_BUNDLE_ENTRIES,
    )
}

fn unpack_tar_with_limits<R: io::Read>(
    archive: &mut Archive<R>,
    destination: &Path,
    max_total_bytes: u64,
    max_entries: usize,
) -> Result<(), PluginArchiveError> {
    let mut extracted_bytes = 0u64;
    let mut entry_count = 0usize;
    let mut seen_paths = HashMap::<String, bool>::new();
    let entries = archive
        .entries()
        .map_err(|source| PluginArchiveError::io("failed to read plugin bundle", source))?;
    for entry in entries {
        let mut entry = entry.map_err(|source| {
            PluginArchiveError::io("failed to read plugin bundle entry", source)
        })?;
        entry_count = entry_count.saturating_add(1);
        if entry_count > max_entries {
            return Err(PluginArchiveError::TooManyEntries { max_entries });
        }
        let entry_type = entry.header().entry_type();
        let entry_size = entry.size();
        let entry_path_bytes = entry.path_bytes().into_owned();

        if entry_type.is_dir() && is_archive_root_dir_entry(&entry_path_bytes) {
            continue;
        }

        let (output_path, normalized_relative) =
            checked_output_path_and_relative_bytes(destination, &entry_path_bytes, true)?;

        if entry_type.is_dir() {
            register_archive_entry_path(&mut seen_paths, &normalized_relative, true)?;
            fs::create_dir_all(&output_path).map_err(|source| {
                PluginArchiveError::io("failed to create plugin bundle directory", source)
            })?;
            continue;
        }

        if entry_type.is_file() {
            register_archive_entry_path(&mut seen_paths, &normalized_relative, false)?;
            add_extracted_size(entry_size, &mut extracted_bytes, max_total_bytes)?;
            let parent = output_path.parent().ok_or(PluginArchiveError::EmptyPath)?;
            fs::create_dir_all(parent).map_err(|source| {
                PluginArchiveError::io("failed to create plugin bundle directory", source)
            })?;
            entry.unpack(&output_path).map_err(|source| {
                PluginArchiveError::io("failed to unpack plugin bundle entry", source)
            })?;
            continue;
        }

        let path = String::from_utf8_lossy(&entry_path_bytes).into_owned();
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            return Err(PluginArchiveError::LinkEntry { path });
        }
        return Err(PluginArchiveError::UnsupportedEntryType { path, entry_type });
    }
    Ok(())
}

fn is_archive_root_dir_entry(raw_path: &[u8]) -> bool {
    if raw_path.is_empty() {
        return false;
    }
    let Ok(mut current) = std::str::from_utf8(raw_path) else {
        return false;
    };
    while let Some(rest) = current.strip_prefix("./") {
        current = rest;
    }
    current.is_empty() || current == "."
}

fn register_archive_entry_path(
    seen_paths: &mut HashMap<String, bool>,
    normalized_relative: &str,
    is_dir: bool,
) -> Result<(), PluginArchiveError> {
    let lowered = normalized_relative.to_lowercase();
    let mut search_start = 0;
    while let Some(slash_offset) = lowered[search_start..].find('/') {
        let prefix_end = search_start + slash_offset;
        let ancestor = &lowered[..prefix_end];
        match seen_paths.get(ancestor).copied() {
            Some(true) => {}
            Some(false) => {
                return Err(PluginArchiveError::DuplicateEntry {
                    path: normalized_relative.to_string(),
                });
            }
            None => {
                seen_paths.insert(ancestor.to_string(), true);
            }
        }
        search_start = prefix_end + 1;
    }

    match seen_paths.get(&lowered).copied() {
        Some(true) if is_dir => Ok(()),
        Some(_) => Err(PluginArchiveError::DuplicateEntry {
            path: normalized_relative.to_string(),
        }),
        None => {
            seen_paths.insert(lowered, is_dir);
            Ok(())
        }
    }
}

pub fn checked_output_path(
    destination: &Path,
    entry_path: &Path,
) -> Result<PathBuf, PluginArchiveError> {
    checked_output_path_for_platform(destination, entry_path, true)
}

pub fn checked_output_path_for_platform(
    destination: &Path,
    entry_path: &Path,
    windows_semantics: bool,
) -> Result<PathBuf, PluginArchiveError> {
    checked_output_path_and_relative_bytes(
        destination,
        entry_path.as_os_str().as_encoded_bytes(),
        windows_semantics,
    )
    .map(|(output, _)| output)
}

fn checked_output_path_and_relative_bytes(
    destination: &Path,
    raw_path: &[u8],
    windows_semantics: bool,
) -> Result<(PathBuf, String), PluginArchiveError> {
    if raw_path.is_empty() {
        return Err(PluginArchiveError::EmptyPath);
    }
    let escapes_root = || PluginArchiveError::PathEscapesRoot {
        path: String::from_utf8_lossy(raw_path).into_owned(),
    };
    let Ok(raw) = std::str::from_utf8(raw_path) else {
        return Err(escapes_root());
    };
    if raw.starts_with('/')
        || raw.bytes().any(|byte| {
            byte <= 0x1f || byte == 0x7f || (windows_semantics && (byte == b'\\' || byte == b':'))
        })
        || raw.chars().any(char::is_control)
    {
        return Err(escapes_root());
    }
    let mut stripped = raw;
    while let Some(rest) = stripped.strip_prefix("./") {
        stripped = rest;
    }
    if stripped.is_empty() || stripped == "." {
        return Err(PluginArchiveError::EmptyPath);
    }
    let trimmed = stripped.strip_suffix('/').unwrap_or(stripped);
    if trimmed.is_empty() {
        return Err(escapes_root());
    }
    let mut output = destination.to_path_buf();
    let mut normalized_parts = Vec::new();
    for part in trimmed.split('/') {
        if is_unsafe_archive_component(part, windows_semantics) {
            return Err(escapes_root());
        }
        output.push(part);
        normalized_parts.push(part);
    }
    Ok((output, normalized_parts.join("/")))
}

fn is_unsafe_archive_component(part: &str, windows_semantics: bool) -> bool {
    // On Windows, Win32 path canonicalization strips trailing dots and ASCII
    // spaces (turning `".. "` into `".."`), reparses `\` / `:` / UNC prefixes,
    // and maps reserved DOS device names (with or without extensions) onto
    // character devices.
    part.is_empty()
        || part == "."
        || part == ".."
        || (windows_semantics
            && (part.ends_with('.')
                || part.ends_with(' ')
                || is_windows_reserved_device_name(part)))
}

fn is_windows_reserved_device_name(segment: &str) -> bool {
    let stem = segment
        .split('.')
        .next()
        .unwrap_or(segment)
        .trim_end_matches(' ');
    if stem.eq_ignore_ascii_case("CON")
        || stem.eq_ignore_ascii_case("PRN")
        || stem.eq_ignore_ascii_case("AUX")
        || stem.eq_ignore_ascii_case("NUL")
        || stem.eq_ignore_ascii_case("CONIN$")
        || stem.eq_ignore_ascii_case("CONOUT$")
        || stem.eq_ignore_ascii_case("CLOCK$")
    {
        return true;
    }
    let bytes = stem.as_bytes();
    if bytes.len() > 3
        && (bytes[..3].eq_ignore_ascii_case(b"COM") || bytes[..3].eq_ignore_ascii_case(b"LPT"))
    {
        return matches!(
            stem.get(3..),
            Some("0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³")
        );
    }
    false
}

fn add_extracted_size(
    entry_size: u64,
    extracted_bytes: &mut u64,
    max_total_bytes: u64,
) -> Result<(), PluginArchiveError> {
    let next = extracted_bytes.checked_add(entry_size).ok_or(
        PluginArchiveError::ExtractedBundleTooLarge {
            bytes: u64::MAX,
            max_bytes: max_total_bytes,
        },
    )?;
    if next > max_total_bytes {
        return Err(PluginArchiveError::ExtractedBundleTooLarge {
            bytes: next,
            max_bytes: max_total_bytes,
        });
    }
    *extracted_bytes = next;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tar::{Builder, Header};

    fn temp_dir() -> PathBuf {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "ae-plugin-archive-{}-{}-{:016x}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed),
            rand::random::<u64>()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_archive(path: &Path, entries: Vec<(&str, EntryType, Vec<u8>)>) {
        let file = std::fs::File::create(path).unwrap();
        let encoder = GzEncoder::new(file, Compression::default());
        let mut archive = Builder::new(encoder);
        for (name, entry_type, body) in entries {
            let mut header = Header::new_gnu();
            header.set_entry_type(entry_type);
            header.set_size(if entry_type.is_file() {
                body.len() as u64
            } else {
                0
            });
            header.set_mode(0o644);
            header.set_cksum();
            archive
                .append_data(&mut header, name, body.as_slice())
                .unwrap();
        }
        let encoder = archive.into_inner().unwrap();
        encoder.finish().unwrap();
    }

    fn write_raw_archive(path: &Path, name: &str, entry_type: u8, body: &[u8]) {
        let file = std::fs::File::create(path).unwrap();
        let mut encoder = GzEncoder::new(file, Compression::default());
        let mut header = [0u8; 512];
        header[0..name.len()].copy_from_slice(name.as_bytes());
        write_octal(&mut header[100..108], 0o644);
        write_octal(&mut header[108..116], 0);
        write_octal(&mut header[116..124], 0);
        write_octal(&mut header[124..136], body.len() as u64);
        write_octal(&mut header[136..148], 0);
        for byte in &mut header[148..156] {
            *byte = b' ';
        }
        header[156] = entry_type;
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");
        let checksum: u32 = header.iter().map(|byte| u32::from(*byte)).sum();
        write_checksum(&mut header[148..156], checksum);
        encoder.write_all(&header).unwrap();
        encoder.write_all(body).unwrap();
        let padding = (512 - (body.len() % 512)) % 512;
        if padding > 0 {
            encoder.write_all(&vec![0u8; padding]).unwrap();
        }
        encoder.write_all(&[0u8; 1024]).unwrap();
        encoder.finish().unwrap();
    }

    fn write_octal(dst: &mut [u8], value: u64) {
        let encoded = format!("{value:0width$o}\0", width = dst.len() - 1);
        dst.copy_from_slice(encoded.as_bytes());
    }

    fn write_checksum(dst: &mut [u8], value: u32) {
        let encoded = format!("{value:06o}\0 ",);
        dst.copy_from_slice(encoded.as_bytes());
    }

    #[tokio::test]
    async fn extracts_regular_plugin_bundle_entries() {
        let base = temp_dir();
        let archive = base.join("plugin.tgz");
        write_archive(
            &archive,
            vec![
                (
                    "pkg/plugin.json",
                    EntryType::Regular,
                    br#"{"name":"pkg"}"#.to_vec(),
                ),
                ("pkg/commands/hi.md", EntryType::Regular, b"hello".to_vec()),
            ],
        );
        let out = base.join("out");

        unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
            .await
            .unwrap();

        assert!(out.join("pkg/plugin.json").exists());
        assert_eq!(
            std::fs::read_to_string(out.join("pkg/commands/hi.md")).unwrap(),
            "hello"
        );
    }

    #[tokio::test]
    async fn rejects_paths_that_escape_the_destination() {
        let base = temp_dir();
        let archive = base.join("bad.tgz");
        write_raw_archive(&archive, "../evil", b'0', b"nope");
        let out = base.join("out");

        assert!(
            unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
                .await
                .is_err()
        );
        assert!(!base.join("evil").exists());
    }

    #[tokio::test]
    async fn rejects_link_entries() {
        let base = temp_dir();
        let archive = base.join("link.tgz");
        write_archive(&archive, vec![("link", EntryType::Symlink, Vec::new())]);
        let out = base.join("out");

        assert!(
            unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn rejects_archives_over_the_extracted_size_limit() {
        let base = temp_dir();
        let archive = base.join("large.tgz");
        write_archive(
            &archive,
            vec![("big.bin", EntryType::Regular, vec![b'x'; 16])],
        );
        let out = base.join("out");

        assert!(unpack_tar_gz_file(&archive, &out, 8).await.is_err());
    }

    #[test]
    fn windows_path_validation_rejects_colon_containing_components() {
        let out = Path::new("/tmp/plugin-staging");
        for path in [
            "package/C:../evil",
            r"package\d:\evil",
            "package/readme.md:zone",
        ] {
            assert!(
                matches!(
                    checked_output_path_for_platform(out, Path::new(path), true),
                    Err(PluginArchiveError::PathEscapesRoot { .. })
                ),
                "expected `{path}` to be rejected under Windows semantics"
            );
        }
        assert!(
            checked_output_path_for_platform(out, Path::new("package/plugin.json"), true).is_ok()
        );
    }

    fn write_gnu_longname_archive(
        path: &Path,
        raw_entry_path: &[u8],
        entry_type: EntryType,
        body: &[u8],
    ) {
        let file = std::fs::File::create(path).unwrap();
        let encoder = GzEncoder::new(file, Compression::default());
        let mut archive = Builder::new(encoder);

        let mut long_path = Vec::with_capacity(raw_entry_path.len() + 1);
        long_path.extend_from_slice(raw_entry_path);
        long_path.push(0);

        let mut long_header = Header::new_gnu();
        long_header.set_entry_type(EntryType::GNULongName);
        long_header.set_size(long_path.len() as u64);
        long_header.set_mode(0o644);
        long_header.set_path("././@LongLink").unwrap();
        long_header.set_cksum();
        archive.append(&long_header, long_path.as_slice()).unwrap();

        let mut header = Header::new_gnu();
        header.set_entry_type(entry_type);
        header.set_size(if entry_type.is_file() {
            body.len() as u64
        } else {
            0
        });
        header.set_mode(0o644);
        header.set_path("placeholder").unwrap();
        header.set_cksum();
        archive.append(&header, body).unwrap();
        let encoder = archive.into_inner().unwrap();
        encoder.finish().unwrap();
    }

    #[test]
    fn portable_path_validation_rejects_windows_and_degenerate_segments() {
        let out = Path::new("/tmp/plugin-staging");
        for empty_or_root in ["", ".", "./", "./.", "././"] {
            assert!(
                matches!(
                    checked_output_path_for_platform(out, Path::new(empty_or_root), true),
                    Err(PluginArchiveError::EmptyPath)
                ),
                "expected `{empty_or_root:?}` to fail as EmptyPath"
            );
        }

        let rejected = [
            // Parent traversal and Windows trailing-space/dot traversal variants.
            "..",
            "../evil",
            "package/../evil",
            "package/..",
            "./../evil",
            ".. /evil",
            "pkg/.. /evil",
            ".. ./evil",
            ".../evil",
            "package/.../evil",
            // Degenerate interior/trailing dot and empty segments.
            ".//evil",
            "package/.",
            "package/./plugin.json",
            "package//plugin.json",
            "package//",
            // Trailing spaces and trailing dots on leaf or directory segments.
            "NORMAL ",
            "package/NORMAL ",
            "NORMAL /plugin.json",
            "foo.",
            "pkg/foo.",
            "pkg/foo ",
            "foo./plugin.json",
            "package/ ",
            // Control characters (C0, DEL, C1).
            "pkg/bad\0name.txt",
            "pkg/bad\x01name",
            "pkg/bell\x07.txt",
            "pkg/bad\tname",
            "pkg/bad\nname",
            "pkg/cr\r.txt",
            "pkg/esc\x1b.txt",
            "pkg/us\x1f.txt",
            "pkg/del\x7f.txt",
            "pkg/nel\u{0085}.txt",
            // Full Windows DOS reserved device set (case, space-before-dot, multi-ext, stream).
            "CON",
            "pkg/CON",
            "PRN",
            "aUx",
            "Nul",
            "pkg/NUL.txt",
            "pkg/aux.json",
            "pkg/aUx .txt",
            "pkg/CONIN$",
            "pkg/conin$.txt",
            "pkg/CONOUT$.txt",
            "pkg/CLOCK$",
            "pkg/clock$.log",
            "pkg/COM0",
            "pkg/com0.txt",
            "pkg/COM1.log",
            "com5",
            "COM9",
            "pkg/LPT0",
            "lpt1",
            "LpT4",
            "pkg/lpt9",
            "pkg/COM¹",
            "pkg/com².txt",
            "pkg/com³",
            "pkg/LPT¹",
            "pkg/LPT²",
            "pkg/lpt³.log",
            "CON.txt",
            "package/con.tar.gz",
            "package/LPT1.a.b.c",
            "package/CON .txt",
            "package/aux/plugin.json",
            "NUL.dir/plugin.json",
            "package/CON:stream",
            "package/CON.txt:stream",
            "package/C:../evil",
            "package/readme.md:Zone.Identifier",
            "package/file.txt:$DATA",
            // Absolute, drive-letter, backslash, and UNC/device paths.
            "/",
            "/etc/passwd",
            "//server/share/evil",
            r"\evil",
            r"pkg\..\evil",
            r"\\server\share\evil",
            r"\\.\pipe\x",
            r"\\?\C:\evil",
            r"\\.\NUL",
            r"C:\Windows\evil.dll",
            "C:/Windows/evil.dll",
            "c:evil.dll",
            r"package\d:\evil",
            r"package\plugin.json",
        ];

        for bad in rejected {
            assert!(
                matches!(
                    checked_output_path_for_platform(out, Path::new(bad), true),
                    Err(PluginArchiveError::PathEscapesRoot { .. })
                ),
                "expected `{bad:?}` to be rejected"
            );
        }

        for (good, expected_rel) in [
            ("package/plugin.json", "package/plugin.json"),
            ("package/", "package"),
            (".klaus-plugin/plugin.json", ".klaus-plugin/plugin.json"),
            (".claude-plugin/plugin.json", ".claude-plugin/plugin.json"),
            (".codex-plugin/plugin.json", ".codex-plugin/plugin.json"),
            ("./pkg/plugin.json", "pkg/plugin.json"),
            ("./.klaus-plugin/plugin.json", ".klaus-plugin/plugin.json"),
            ("././pkg/plugin.json", "pkg/plugin.json"),
            ("pkg/my file v1.2.json", "pkg/my file v1.2.json"),
            ("pkg/中文说明.md", "pkg/中文说明.md"),
            ("pkg/nulled.txt", "pkg/nulled.txt"),
            ("pkg/COM10.txt", "pkg/COM10.txt"),
            ("pkg/LPT10.txt", "pkg/LPT10.txt"),
            ("pkg/conin$x.txt", "pkg/conin$x.txt"),
            ("pkg/aaé.txt", "pkg/aaé.txt"),
            ("package/config.json", "package/config.json"),
            ("package/console.js", "package/console.js"),
            ("package/auxiliary.md", "package/auxiliary.md"),
            (
                "package/中文目录/插件说明-v1.0.md",
                "package/中文目录/插件说明-v1.0.md",
            ),
            (
                "package/日本語/設定ファイル.json",
                "package/日本語/設定ファイル.json",
            ),
            ("package/한국어/가이드.md", "package/한국어/가이드.md"),
            (
                "package/données/café résumé.txt",
                "package/données/café résumé.txt",
            ),
            ("package/图标/🚀.svg", "package/图标/🚀.svg"),
        ] {
            let resolved = checked_output_path_for_platform(out, Path::new(good), true)
                .unwrap_or_else(|err| panic!("expected `{good}` to be accepted: {err}"));
            assert_eq!(resolved, out.join(expected_rel));
        }

        // Non-Windows semantics keep universal control-char and traversal guards without
        // applying Windows-specific colon, trailing-dot/space, or DOS device restrictions.
        for unix_bad in ["../evil", "/etc/passwd", "pkg/bad\x01name", "pkg/bad\nname"] {
            assert!(
                matches!(
                    checked_output_path_for_platform(out, Path::new(unix_bad), false),
                    Err(PluginArchiveError::PathEscapesRoot { .. })
                ),
                "expected `{unix_bad:?}` to be rejected under Unix semantics"
            );
        }
        for unix_ok in [
            "package/plugin.json",
            "./pkg/plugin.json",
            ".klaus-plugin/plugin.json",
            "package/file:tag",
            "package/foo.",
            "package/CON.txt",
        ] {
            assert!(
                checked_output_path_for_platform(out, Path::new(unix_ok), false).is_ok(),
                "expected `{unix_ok}` to be accepted under Unix semantics"
            );
        }
    }

    #[tokio::test]
    async fn unpack_rejects_unsafe_windows_and_escape_entries_across_all_hosts() {
        let temp = tempfile::tempdir().unwrap();
        for (idx, empty_entry) in [b".".as_slice(), b"./".as_slice(), b"./.".as_slice()]
            .into_iter()
            .enumerate()
        {
            let archive = temp.path().join(format!("empty-{idx}.tgz"));
            write_gnu_longname_archive(&archive, empty_entry, EntryType::Regular, b"nope");
            let out = temp.path().join(format!("empty-out-{idx}"));
            let err = unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
                .await
                .expect_err("degenerate dot file entry must fail extraction");
            assert!(
                err.to_string().contains("empty path"),
                "unexpected error for dot file entry #{idx}: {err}"
            );
        }

        let bad_entries: &[&[u8]] = &[
            b"..",
            b"../evil",
            b"package/.. /evil",
            b".. ./evil",
            b"package/./plugin.json",
            b"package//plugin.json",
            b"package/NORMAL ",
            b"package/foo.",
            b"package/bad\0name.txt",
            b"package/ctrl\x07.txt",
            b"package/line\nbreak.txt",
            b"package/del\x7f.txt",
            b"package/CON.txt",
            b"package/aUx .txt",
            b"package/CONIN$",
            b"package/CONOUT$.txt",
            b"package/CLOCK$",
            b"package/COM0",
            b"package/LPT\xc2\xb2.txt",
            b"package/lpt1.tar.gz",
            b"package/CON:stream",
            b"/etc/passwd",
            br"\\server\share\evil.dll",
            br"\\.\pipe\x",
            br"C:\Windows\evil.dll",
            br"package\..\evil",
            &[b'p', b'k', b'g', b'/', 0xff, 0xfe],
        ];

        for (idx, raw_entry) in bad_entries.iter().enumerate() {
            let archive = temp.path().join(format!("bad-{idx}.tgz"));
            write_gnu_longname_archive(&archive, raw_entry, EntryType::Regular, b"nope");
            let out = temp.path().join(format!("out-{idx}"));
            let err = unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
                .await
                .expect_err("unsafe archive entry must fail extraction");
            assert!(
                err.to_string().contains("escapes extraction root"),
                "unexpected error for entry #{idx} ({}): {err}",
                String::from_utf8_lossy(raw_entry)
            );
        }
        assert!(!temp.path().join("evil").exists());
    }

    #[tokio::test]
    async fn unpack_preserves_unicode_leading_dot_slash_and_hidden_manifest_dirs() {
        let temp = tempfile::tempdir().unwrap();
        let archive = temp.path().join("unicode.tgz");
        let file = std::fs::File::create(&archive).unwrap();
        let encoder = GzEncoder::new(file, Compression::default());
        let mut builder = Builder::new(encoder);
        for (raw_name, entry_type, body) in [
            ("./", EntryType::Directory, Vec::new()),
            (
                "./.klaus-plugin/plugin.json",
                EntryType::Regular,
                br#"{"name":"unicode-pkg"}"#.to_vec(),
            ),
            (
                "./pkg/中文目录/插件说明-v1.0.md",
                EntryType::Regular,
                "你好，世界".as_bytes().to_vec(),
            ),
            (
                "pkg/日本語/設定.json",
                EntryType::Regular,
                br#"{"ok":true}"#.to_vec(),
            ),
            (
                "pkg/données/café résumé.txt",
                EntryType::Regular,
                "accented".as_bytes().to_vec(),
            ),
            ("pkg/图标/🚀.svg", EntryType::Regular, b"<svg/>".to_vec()),
        ] {
            let mut long_path = Vec::with_capacity(raw_name.len() + 1);
            long_path.extend_from_slice(raw_name.as_bytes());
            long_path.push(0);

            let mut long_header = Header::new_gnu();
            long_header.set_entry_type(EntryType::GNULongName);
            long_header.set_size(long_path.len() as u64);
            long_header.set_mode(0o644);
            long_header.set_path("././@LongLink").unwrap();
            long_header.set_cksum();
            builder.append(&long_header, long_path.as_slice()).unwrap();

            let mut header = Header::new_gnu();
            header.set_entry_type(entry_type);
            header.set_size(if entry_type.is_file() {
                body.len() as u64
            } else {
                0
            });
            header.set_mode(0o644);
            header.set_path("entry").unwrap();
            header.set_cksum();
            builder.append(&header, body.as_slice()).unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap();

        let out = temp.path().join("out");
        unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
            .await
            .unwrap();

        assert_eq!(
            std::fs::read_to_string(out.join(".klaus-plugin/plugin.json")).unwrap(),
            r#"{"name":"unicode-pkg"}"#
        );
        assert_eq!(
            std::fs::read_to_string(out.join("pkg/中文目录/插件说明-v1.0.md")).unwrap(),
            "你好，世界"
        );
        assert_eq!(
            std::fs::read_to_string(out.join("pkg/日本語/設定.json")).unwrap(),
            r#"{"ok":true}"#
        );
        assert_eq!(
            std::fs::read_to_string(out.join("pkg/données/café résumé.txt")).unwrap(),
            "accented"
        );
        assert_eq!(
            std::fs::read_to_string(out.join("pkg/图标/🚀.svg")).unwrap(),
            "<svg/>"
        );
    }

    #[tokio::test]
    async fn unpack_rejects_case_colliding_files_and_allows_repeated_directories() {
        let temp = tempfile::tempdir().unwrap();

        let repeated_dirs = temp.path().join("repeated-dirs.tgz");
        write_archive(
            &repeated_dirs,
            vec![
                ("pkg/", EntryType::Directory, Vec::new()),
                ("pkg/", EntryType::Directory, Vec::new()),
                ("PKG/", EntryType::Directory, Vec::new()),
                ("pkg/SKILL.md", EntryType::Regular, b"hello".to_vec()),
            ],
        );
        let ok_out = temp.path().join("ok-out");
        unpack_tar_gz_file(&repeated_dirs, &ok_out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(ok_out.join("pkg/SKILL.md")).unwrap(),
            "hello"
        );

        for (idx, entries) in [
            vec![
                ("pkg/SKILL.md", EntryType::Regular, b"first".to_vec()),
                ("pkg/skill.md", EntryType::Regular, b"second".to_vec()),
            ],
            vec![
                ("pkg/item", EntryType::Regular, b"file".to_vec()),
                ("pkg/ITEM/", EntryType::Directory, Vec::new()),
            ],
            vec![
                ("pkg/item", EntryType::Regular, b"file".to_vec()),
                ("pkg/ITEM/nested.txt", EntryType::Regular, b"sub".to_vec()),
            ],
        ]
        .into_iter()
        .enumerate()
        {
            let archive = temp.path().join(format!("collision-{idx}.tgz"));
            write_archive(&archive, entries);
            let out = temp.path().join(format!("collision-out-{idx}"));
            let err = unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
                .await
                .expect_err("case-colliding archive paths must fail extraction");
            assert!(
                err.to_string()
                    .contains("duplicate or case-conflicting entry"),
                "unexpected collision error #{idx}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn unpack_rejects_archives_over_the_entry_count_limit() {
        let temp = tempfile::tempdir().unwrap();
        let archive_path = temp.path().join("too-many.tgz");
        {
            let file = std::fs::File::create(&archive_path).unwrap();
            let encoder = GzEncoder::new(file, Compression::fast());
            let mut builder = Builder::new(encoder);
            for idx in 0..=MAX_PLUGIN_BUNDLE_ENTRIES {
                let name = format!("pkg/f-{idx}.txt");
                let mut header = Header::new_gnu();
                header.set_entry_type(EntryType::Regular);
                header.set_size(0);
                header.set_mode(0o644);
                header.set_cksum();
                builder.append_data(&mut header, name, &[][..]).unwrap();
            }
            builder.into_inner().unwrap().finish().unwrap();
        }

        let out = temp.path().join("too-many-out");
        let err = unpack_tar_gz_file(&archive_path, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
            .await
            .expect_err("archive exceeding entry cap must fail");
        assert!(
            err.to_string()
                .contains("entry count exceeds maximum of 20000 entries"),
            "unexpected error: {err}"
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn rejects_nested_drive_prefixes_and_windows_reserved_raw_entries_on_windows() {
        let base = temp_dir();
        for (idx, entry) in [
            "package/C:../evil",
            r"package\d:\evil",
            ".. /evil",
            "pkg/.. /evil",
            "pkg/foo.",
            "pkg/foo ",
            "pkg/NUL.txt",
            "pkg/aUx .txt",
            "pkg/CONIN$",
            "pkg/CONOUT$.txt",
            "pkg/CLOCK$",
            "pkg/COM0",
            "pkg/LPT².txt",
            r"pkg\..\evil",
            r"\\server\share\evil",
        ]
        .into_iter()
        .enumerate()
        {
            let archive = base.join(format!("win-raw-{idx}.tgz"));
            write_raw_archive(&archive, entry, b'0', b"nope");
            let out = base.join(format!("out-{idx}"));
            assert!(
                unpack_tar_gz_file(&archive, &out, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
                    .await
                    .is_err(),
                "expected `{entry}` to fail extraction on Windows"
            );
            assert!(
                std::fs::read_dir(&out).unwrap().next().is_none(),
                "expected staging dir to stay empty for `{entry}`"
            );
        }
        assert!(!base.join("evil").exists());
    }
}
