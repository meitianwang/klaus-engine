//! Preflight recursive removal without descending through links or mounted trees.
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

fn unsafe_target() -> io::Error {
    io::Error::other("mounted or unverifiable worktree")
}

pub(super) fn checked_root(path: &Path) -> io::Result<PathBuf> {
    if !path.is_absolute()
        || path
            .components()
            .any(|part| part == std::path::Component::ParentDir)
    {
        return Err(unsafe_target());
    }
    // Strip trailing separators before lstat so a substituted link is never followed.
    let path = path
        .parent()
        .ok_or_else(unsafe_target)?
        .join(path.file_name().ok_or_else(unsafe_target)?);
    let initial = fs::symlink_metadata(&path)?;
    if !initial.is_dir() {
        return Err(unsafe_target());
    }
    let root = crate::fs::node_path::canonicalize_host(&path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if initial.dev() != fs::metadata(root.parent().ok_or_else(unsafe_target)?)?.dev() {
            return Err(unsafe_target());
        }
    }
    #[cfg(target_os = "linux")]
    check_mountinfo(&root, &fs::read("/proc/self/mountinfo")?)?;
    #[cfg(not(target_os = "linux"))]
    check_directories(&root, &initial)?;

    let current = fs::symlink_metadata(&path)?;
    if !current.is_dir() || crate::fs::node_path::canonicalize_host(path)? != root {
        return Err(unsafe_target());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if current.dev() != initial.dev() || current.ino() != initial.ino() {
            return Err(unsafe_target());
        }
    }
    Ok(root)
}

// Bind mounts can share a device with their parent. Match the fifth field in
// the current namespace, preserving non-UTF-8 names and component boundaries.
#[cfg(any(target_os = "linux", all(test, unix)))]
fn check_mountinfo(root: &Path, table: &[u8]) -> io::Result<()> {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let records = table.strip_suffix(b"\n").ok_or_else(unsafe_target)?;
    for record in records.split(|&b| b == b'\n') {
        let fields: Vec<_> = record.split(|&b| b == b' ').collect();
        if fields.len() < 10
            || !fields[6..].contains(&b"-".as_slice())
            || !fields[4].starts_with(b"/")
        {
            return Err(unsafe_target());
        }
        let mut pieces = fields[4].split(|&b| b == b'\\');
        let mut path = pieces.next().unwrap_or_default().to_vec();
        for escaped in pieces {
            let (code, rest) = escaped.split_at_checked(3).ok_or_else(unsafe_target)?;
            path.push(match code {
                b"040" => b' ',
                b"011" => b'\t',
                b"012" => b'\n',
                b"134" => b'\\',
                _ => return Err(unsafe_target()),
            });
            path.extend_from_slice(rest);
        }
        if Path::new(OsStr::from_bytes(&path)).starts_with(root) {
            return Err(unsafe_target());
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn check_directories(root: &Path, initial: &fs::Metadata) -> io::Result<()> {
    #[cfg(windows)]
    reject_reparse_directory(initial)?;
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let info = fs::symlink_metadata(&path)?;
        if !info.is_dir() {
            return Err(unsafe_target());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if info.dev() != initial.dev() {
                return Err(unsafe_target());
            }
        }
        #[cfg(windows)]
        reject_reparse_directory(&info)?;
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            #[cfg(windows)]
            reject_reparse_directory(&entry.metadata()?)?;
            if entry.file_type()?.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    Ok(())
}

#[cfg(windows)]
fn reject_reparse_directory(info: &fs::Metadata) -> io::Result<()> {
    use std::os::windows::fs::MetadataExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
    };
    let mask = FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT;
    if info.file_attributes() & mask == mask {
        return Err(unsafe_target());
    }
    Ok(())
}

#[cfg(all(test, unix))]
#[test]
fn worktree_mountinfo_matches_exact_and_nested_bind_targets() {
    let root = Path::new("/dir/a b");
    let table = |target: &str| format!("21 1 8:2 / {target} rw - ext4 /dev/example rw\n");
    for target in [r"/dir/a\040b", r"/dir/a\040b/nested"] {
        assert!(check_mountinfo(root, table(target).as_bytes()).is_err());
    }
    assert!(check_mountinfo(root, table(r"/dir/a\040b-other").as_bytes()).is_ok());
    for bad in [b"".as_slice(), b"incomplete\n", b"1 2 3 4 / rw"] {
        assert!(check_mountinfo(root, bad).is_err());
    }
}

#[cfg(all(test, windows))]
#[test]
fn checked_root_rejects_root_and_nested_ntfs_junctions() {
    let temp = tempfile::tempdir().unwrap();
    let canonical = temp.path().canonicalize().unwrap();
    let canonical_str = canonical.to_str().unwrap();
    let base = PathBuf::from(canonical_str.strip_prefix(r"\\?\").unwrap_or(canonical_str));
    let tree = base.join("tree");
    let external = base.join("external");
    fs::create_dir_all(tree.join("sub")).unwrap();
    fs::create_dir_all(&external).unwrap();
    fs::write(external.join("marker.txt"), "safe").unwrap();

    assert_eq!(checked_root(&tree).unwrap(), tree);

    let mklink = |target: &Path, link: &Path| {
        let out = std::process::Command::new("cmd")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    };

    let alias = base.join("alias");
    mklink(&tree, &alias);
    assert!(checked_root(&alias).is_err());
    assert!(checked_root(Path::new(&format!(r"{}\", alias.display()))).is_err());

    let nested = tree.join("sub").join("mounted");
    mklink(&external, &nested);
    assert!(checked_root(&tree).is_err());

    fs::remove_dir(&nested).unwrap();
    assert_eq!(checked_root(&tree).unwrap(), tree);
    assert_eq!(
        fs::read_to_string(external.join("marker.txt")).unwrap(),
        "safe"
    );
}
