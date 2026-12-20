//! Defect: plugin `.tar.gz` extraction only checked `:` under `cfg!(windows)`
//! while relying on host `Path::components()`, letting archive entries with
//! trailing spaces or dots (`.. `, `NORMAL `, `foo.`), control characters, DOS
//! reserved device names (`CON.txt`, `aUx .txt`, `CONIN$`, `COM0`, `LPT²`),
//! backslashes, drive prefixes, UNC paths, case-colliding duplicate files, and
//! unbounded entry counts pass validation or overwrite extracted files.
//!
//! Root cause: `checked_output_path` gated its colon check on `cfg!(windows)`,
//! delegated segment splitting to host `std::path::Path::components()`, and
//! `unpack_tar` tracked neither normalized case-folded entry paths nor an entry
//! count cap.
//!
//! Fixed by: 2026-12-20 portable plugin archive path and extraction hardening.

use std::path::Path;

use flate2::write::GzEncoder;
use flate2::Compression;
use klaus_agent_core::extensions::plugins::archive::{
    checked_output_path_for_platform, unpack_tar_gz_file, PluginArchiveError,
    MAX_PLUGIN_BUNDLE_ENTRIES, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES,
};
use klaus_agent_core::extensions::plugins::remote::{install_plugin, PluginSpec};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use tar::{Builder, EntryType, Header};

use super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor;

fn write_gnu_longname_tar_gz(
    path: &Path,
    entries: &[(&[u8], EntryType, &[u8])],
    compression: Compression,
) {
    let file = std::fs::File::create(path).unwrap();
    let encoder = GzEncoder::new(file, compression);
    let mut builder = Builder::new(encoder);

    for (raw_entry_path, entry_type, body) in entries {
        let mut long_path = Vec::with_capacity(raw_entry_path.len() + 1);
        long_path.extend_from_slice(raw_entry_path);
        long_path.push(0);

        let mut long_header = Header::new_gnu();
        long_header.set_entry_type(EntryType::GNULongName);
        long_header.set_size(long_path.len() as u64);
        long_header.set_mode(0o644);
        long_header.set_path("././@LongLink").unwrap();
        long_header.set_cksum();
        builder.append(&long_header, long_path.as_slice()).unwrap();

        let mut header = Header::new_gnu();
        header.set_entry_type(*entry_type);
        header.set_size(if entry_type.is_file() {
            body.len() as u64
        } else {
            0
        });
        header.set_mode(0o644);
        header.set_path("entry").unwrap();
        header.set_cksum();
        builder.append(&header, *body).unwrap();
    }

    let encoder = builder.into_inner().unwrap();
    encoder.finish().unwrap();
}

#[cfg(windows)]
fn write_raw_ustar_tar_gz(path: &Path, raw_name: &[u8], body: &[u8]) {
    use std::io::Write;

    let mut tar_bytes = vec![0u8; 1536];
    tar_bytes[..raw_name.len()].copy_from_slice(raw_name);
    tar_bytes[100..108].copy_from_slice(b"0000644\0");
    tar_bytes[108..116].copy_from_slice(b"0000000\0");
    tar_bytes[116..124].copy_from_slice(b"0000000\0");
    let size_field = format!("{:011o}\0", body.len());
    tar_bytes[124..136].copy_from_slice(size_field.as_bytes());
    tar_bytes[136..148].copy_from_slice(b"00000000000\0");
    tar_bytes[148..156].fill(b' ');
    tar_bytes[156] = b'0';
    tar_bytes[257..263].copy_from_slice(b"ustar\0");
    tar_bytes[263..265].copy_from_slice(b"00");
    let checksum: u32 = tar_bytes[..512].iter().map(|&b| u32::from(b)).sum();
    let chk = format!("{checksum:06o}\0 ");
    tar_bytes[148..156].copy_from_slice(chk.as_bytes());
    tar_bytes[512..512 + body.len()].copy_from_slice(body);

    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(&tar_bytes).unwrap();
    std::fs::write(path, gz.finish().unwrap()).unwrap();
}

#[tokio::test]
async fn plugin_tar_extraction_rejects_windows_reserved_and_escaping_paths_deterministically() {
    let temp = tempfile::tempdir().unwrap();
    let dest = temp.path().join("staging");

    for empty_or_root in ["", ".", "./", "./."] {
        assert!(matches!(
            checked_output_path_for_platform(&dest, Path::new(empty_or_root), true),
            Err(PluginArchiveError::EmptyPath)
        ));
    }

    for allowed in [
        "package/plugin.json",
        ".klaus-plugin/plugin.json",
        ".claude-plugin/plugin.json",
        ".codex-plugin/plugin.json",
        "./pkg/plugin.json",
        "pkg/my file v1.2.json",
        "pkg/中文说明.md",
        "pkg/nulled.txt",
        "pkg/COM10.txt",
    ] {
        assert!(
            checked_output_path_for_platform(&dest, Path::new(allowed), true).is_ok(),
            "expected `{allowed}` to pass Windows archive path validation"
        );
    }

    let unsafe_entries: &[&[u8]] = &[
        b"..",
        b"../outside.txt",
        b".. /outside.txt",
        b"package/.. /outside.txt",
        b".. ./outside.txt",
        b"package/.../outside.txt",
        b"package/.",
        b"package/./plugin.json",
        b"package//plugin.json",
        b"NORMAL ",
        b"package/NORMAL ",
        b"NORMAL /plugin.json",
        b"foo.",
        b"package/foo.",
        b"package/foo ",
        b"package/bad\0name.txt",
        b"package/bad\x01name.txt",
        b"package/bad\tname.txt",
        b"package/ctrl\x1f.txt",
        b"package/line\nbreak.txt",
        b"package/del\x7f.txt",
        b"CON",
        b"con.txt",
        b"package/CON.txt",
        b"package/NUL.txt",
        b"package/aux.json",
        b"package/aUx .txt",
        b"package/PrN.tar.gz",
        b"package/aux/plugin.json",
        b"package/CONIN$",
        b"package/CONOUT$.txt",
        b"package/CLOCK$",
        b"package/COM0",
        b"package/COM1.log",
        b"package/com9.a.b",
        b"package/LPT0.txt",
        b"package/LPT1.txt",
        b"package/lpt9",
        "package/COM¹".as_bytes(),
        "package/LPT²".as_bytes(),
        "package/lpt³.txt".as_bytes(),
        b"package/CON .txt",
        b"package/CON:stream",
        b"package/CON.txt:Zone.Identifier",
        b"package/C:../outside.txt",
        b"/etc/passwd",
        b"//server/share/plugin.json",
        br"\outside.txt",
        br"\\server\share\plugin.json",
        br"\\.\pipe\x",
        br"\\?\C:\plugin.json",
        br"C:\Windows\System32\evil.dll",
        b"C:/Windows/System32/evil.dll",
        br"package\d:\outside.txt",
        br"package\plugin.json",
        br"package\..\outside.txt",
    ];

    for (idx, raw_entry) in unsafe_entries.iter().enumerate() {
        let archive_path = temp.path().join(format!("unsafe-{idx}.tgz"));
        write_gnu_longname_tar_gz(
            &archive_path,
            &[(raw_entry, EntryType::Regular, b"payload")],
            Compression::default(),
        );
        let extract_dir = temp.path().join(format!("extract-{idx}"));

        let err = unpack_tar_gz_file(&archive_path, &extract_dir, MAX_PLUGIN_BUNDLE_EXTRACT_BYTES)
            .await
            .expect_err("unsafe archive path must fail extraction");
        assert!(
            err.to_string().contains("escapes extraction root"),
            "entry #{idx} ({}) returned unexpected error: {err}",
            String::from_utf8_lossy(raw_entry)
        );
    }

    // Case-colliding files across leading `./` and bare paths are rejected, while repeated
    // directories are allowed.
    let colliding_archive = temp.path().join("colliding.tgz");
    write_gnu_longname_tar_gz(
        &colliding_archive,
        &[
            (b"./pkg/", EntryType::Directory, b""),
            (b"pkg/", EntryType::Directory, b""),
            (b"./pkg/SKILL.md", EntryType::Regular, b"first"),
            (b"pkg/skill.md", EntryType::Regular, b"second"),
        ],
        Compression::default(),
    );
    let colliding_err = unpack_tar_gz_file(
        &colliding_archive,
        temp.path().join("colliding-out"),
        MAX_PLUGIN_BUNDLE_EXTRACT_BYTES,
    )
    .await
    .expect_err("case-colliding files must fail extraction");
    assert!(
        colliding_err
            .to_string()
            .contains("duplicate or case-conflicting entry"),
        "unexpected duplicate error: {colliding_err}"
    );

    assert_eq!(MAX_PLUGIN_BUNDLE_ENTRIES, 20_000);
    assert!(!temp.path().join("outside.txt").exists());
}

#[tokio::test]
async fn plugin_tarball_install_extracts_leading_dot_slash_hidden_dir_and_unicode_paths() {
    let temp = tempfile::tempdir().unwrap();
    let archive_path = temp.path().join("unicode-plugin.tgz");
    write_gnu_longname_tar_gz(
        &archive_path,
        &[
            (b"./", EntryType::Directory, b""),
            (
                b"./unicode-demo/.klaus-plugin/plugin.json",
                EntryType::Regular,
                br#"{"name":"unicode-demo","version":"1.0.0"}"#,
            ),
            (
                "./unicode-demo/commands/你好.md".as_bytes(),
                EntryType::Regular,
                "---\ndescription: 中文命令\n---\n你好，世界".as_bytes(),
            ),
            (
                "unicode-demo/文档/日本語/ガイド-v1.0.md".as_bytes(),
                EntryType::Regular,
                "マルチ言語ドキュメント".as_bytes(),
            ),
            (
                "unicode-demo/assets/🚀 图标.svg".as_bytes(),
                EntryType::Regular,
                b"<svg xmlns=\"http://www.w3.org/2000/svg\"/>",
            ),
        ],
        Compression::default(),
    );

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let plugin_home = temp.path().join("plugin-home");
    let installed = install_plugin(
        &process,
        PluginSpec::Str(archive_path.to_string_lossy().into_owned()),
        Some(plugin_home.to_string_lossy().into_owned()),
    )
    .await
    .expect("unicode plugin tarball with leading ./ should install")
    .expect("installed plugin manifest should load");

    assert_eq!(installed.name, "unicode-demo");
    let installed_root = std::path::PathBuf::from(&installed.dir);
    assert_eq!(
        std::fs::read_to_string(installed_root.join("commands/你好.md")).unwrap(),
        "---\ndescription: 中文命令\n---\n你好，世界"
    );
    assert_eq!(
        std::fs::read_to_string(installed_root.join("文档/日本語/ガイド-v1.0.md")).unwrap(),
        "マルチ言語ドキュメント"
    );
    assert_eq!(
        std::fs::read_to_string(installed_root.join("assets/🚀 图标.svg")).unwrap(),
        "<svg xmlns=\"http://www.w3.org/2000/svg\"/>"
    );
    process.shutdown().await.unwrap();
}

#[cfg(windows)]
#[tokio::test]
async fn plugin_tar_raw_ustar_rejects_win32_canonicalization_and_device_entries_on_windows() {
    let temp = tempfile::tempdir().unwrap();
    for (idx, raw_name) in [
        b".. /evil".as_slice(),
        b"pkg/foo.".as_slice(),
        b"pkg/NUL.txt".as_slice(),
        b"pkg/aUx .txt".as_slice(),
        b"pkg/CONIN$".as_slice(),
        "pkg/LPT².txt".as_bytes(),
    ]
    .into_iter()
    .enumerate()
    {
        let archive_path = temp.path().join(format!("win-raw-{idx}.tar.gz"));
        write_raw_ustar_tar_gz(&archive_path, raw_name, b"evil");
        let extract_dir = temp.path().join(format!("win-out-{idx}"));

        let err = unpack_tar_gz_file(&archive_path, &extract_dir, 1024 * 1024)
            .await
            .expect_err("unsafe Win32 tar entry must fail extraction on Windows");
        assert!(
            err.to_string().contains("escapes extraction root"),
            "unexpected error for raw Win32 entry #{idx}: {err}"
        );
        assert!(
            std::fs::read_dir(&extract_dir).unwrap().next().is_none(),
            "staging dir must remain empty for raw Win32 entry #{idx}"
        );
    }
    assert!(!temp.path().join("evil").exists());
}
