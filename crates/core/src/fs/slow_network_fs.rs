//! Cross-platform slow/network filesystem detection with mount-root caching
//! and bounded probe timeouts.
//!
//! Filesystem walks over NFS, SMB/CIFS, Ceph, FUSE network mounts, Windows UNC
//! shares, or on-demand cloud placeholder folders can take orders of magnitude
//! longer than local disk reads — or hang indefinitely when a mount stalls.
//! Detecting slow mounts lets search and session-startup scans surface targeted
//! hints when their time budget expires, while keeping every probe inside a
//! bounded blocking task so a stalled mount cannot hang the detector itself.

use crate::fs::node_path::project_runtime_path;
use crate::runtime_values::RuntimePath;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::time::Instant;

/// Unified default time budget for workspace search tools (grep, glob, file index).
pub const DEFAULT_SEARCH_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_SEARCH_TIMEOUT: Duration = Duration::from_millis(DEFAULT_SEARCH_TIMEOUT_MS);

/// Unified default time budget for session-startup directory scans.
pub const DEFAULT_SESSION_SCAN_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_SESSION_SCAN_TIMEOUT: Duration =
    Duration::from_millis(DEFAULT_SESSION_SCAN_TIMEOUT_MS);

/// Maximum time a slow-filesystem probe may block before treating the mount as
/// slow/unresponsive rather than stalling the caller.
pub const SLOW_FS_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum number of cached mount-root entries retained per process.
const MAX_MOUNT_CACHE_ENTRIES: usize = 512;

/// TTL for process-wide mount table snapshots (Linux `/proc/mounts`, macOS `getfsstat`).
#[cfg(any(target_os = "linux", target_os = "macos"))]
const MOUNT_TABLE_TTL: Duration = Duration::from_secs(30);

/// Win32 `GetDriveTypeW` return value for network drives (`DRIVE_REMOTE`).
pub const WIN32_DRIVE_REMOTE: u32 = 4;
/// Win32 file attribute for offline storage (`FILE_ATTRIBUTE_OFFLINE`).
pub const WIN32_FILE_ATTRIBUTE_OFFLINE: u32 = 0x0000_1000;
/// Win32 file attribute for cloud placeholders hydrated on data access
/// (`FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS`).
pub const WIN32_FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS: u32 = 0x0040_0000;

/// Cached mount-root classification: `mount_root -> is_slow_network_fs`.
static MOUNT_CACHE: LazyLock<Mutex<HashMap<String, bool>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn cache_get(key: &str) -> Option<bool> {
    MOUNT_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(key)
        .copied()
}

fn cache_put(key: String, is_slow: bool) {
    let mut guard = MOUNT_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if guard.len() >= MAX_MOUNT_CACHE_ENTRIES && !guard.contains_key(&key) {
        guard.clear();
    }
    guard.insert(key, is_slow);
}

#[cfg(test)]
pub(crate) fn clear_mount_cache() {
    MOUNT_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clear();
    #[cfg(target_os = "linux")]
    {
        *LINUX_MOUNT_TABLE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
    #[cfg(target_os = "macos")]
    {
        *MACOS_MOUNT_TABLE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

/// A parsed mount-table entry used for deepest-prefix mount resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MountEntry {
    pub mountpoint: String,
    pub fstype: String,
    pub flags: u32,
}

/// Unescape octal escapes used in `/proc/mounts` (e.g. `\040` for space).
#[allow(dead_code)]
pub(crate) fn unescape_proc_mount_field(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 3 < bytes.len() {
            let d1 = bytes[i + 1];
            let d2 = bytes[i + 2];
            let d3 = bytes[i + 3];
            if (b'0'..=b'7').contains(&d1)
                && (b'0'..=b'7').contains(&d2)
                && (b'0'..=b'7').contains(&d3)
            {
                let val = ((d1 - b'0') << 6) | ((d2 - b'0') << 3) | (d3 - b'0');
                out.push(val);
                i += 4;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse `/proc/mounts` content into mount entries.
#[allow(dead_code)]
pub(crate) fn parse_proc_mounts(content: &str) -> Vec<MountEntry> {
    let mut entries = Vec::new();
    for line in content.lines() {
        let mut fields = line.split_ascii_whitespace();
        let Some(_device) = fields.next() else {
            continue;
        };
        let Some(raw_mountpoint) = fields.next() else {
            continue;
        };
        let Some(raw_fstype) = fields.next() else {
            continue;
        };
        entries.push(MountEntry {
            mountpoint: unescape_proc_mount_field(raw_mountpoint),
            fstype: unescape_proc_mount_field(raw_fstype),
            flags: 0,
        });
    }
    entries
}

/// Find the deepest mount entry whose mountpoint contains `path` on a path boundary.
pub(crate) fn find_deepest_mount<'a>(
    path: &str,
    mounts: &'a [MountEntry],
) -> Option<&'a MountEntry> {
    let normalized = if path.len() > 1 {
        path.trim_end_matches('/')
    } else {
        path
    };
    let mut best: Option<&MountEntry> = None;
    for entry in mounts {
        let mp = if entry.mountpoint.len() > 1 {
            entry.mountpoint.trim_end_matches('/')
        } else {
            entry.mountpoint.as_str()
        };
        let matches = if mp == "/" {
            normalized.starts_with('/')
        } else if normalized == mp {
            true
        } else {
            normalized
                .strip_prefix(mp)
                .is_some_and(|rest| rest.starts_with('/'))
        };
        if matches {
            let replace = match best {
                None => true,
                Some(prev) => mp.len() >= prev.mountpoint.trim_end_matches('/').len(),
            };
            if replace {
                best = Some(entry);
            }
        }
    }
    best
}

/// Classify a Linux `statfs.f_type` magic number when definitive.
/// Returns `None` for ambiguous/generic magics (such as FUSE) that need mount-table lookup.
#[allow(dead_code)]
pub(crate) fn classify_linux_magic(f_type: u64) -> Option<bool> {
    match f_type {
        // Known network / distributed filesystems
        0x6969       // NFS_SUPER_MAGIC
        | 0x517b     // SMB_SUPER_MAGIC
        | 0xff53_4d42 // CIFS_SUPER_MAGIC
        | 0xfe53_4d42 // SMB2_SUPER_MAGIC
        | 0x00c3_6400 // CEPH_SUPER_MAGIC
        | 0x0102_1997 // V9FS_MAGIC (9P)
        | 0x0000_564c // NCP_SUPER_MAGIC
        | 0x5346_414f // AFS_SUPER_MAGIC
        => Some(true),

        // Known fast local filesystems
        0xef53        // EXT2/3/4
        | 0x5846_5342 // XFS
        | 0x9123_683e // BTRFS
        | 0x0102_1994 // TMPFS
        | 0x2fc1_2fc1 // ZFS
        | 0x794c_7630 // OVERLAYFS
        | 0x7371_7368 // SQUASHFS
        | 0x8584_58f6 // RAMFS
        | 0xf2f5_2010 // F2FS
        => Some(false),

        _ => None,
    }
}

/// Classify a Linux filesystem type name from `/proc/mounts`.
#[allow(dead_code)]
pub(crate) fn is_slow_linux_fstype(fstype: &str) -> bool {
    let lower = fstype.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "nfs"
            | "nfs4"
            | "cifs"
            | "smb"
            | "smb3"
            | "smbfs"
            | "ceph"
            | "9p"
            | "davfs"
            | "ncpfs"
            | "afs"
            | "glusterfs"
            | "lustre"
            | "gpfs"
            | "panfs"
            | "orangefs"
            | "pvfs2"
            | "fuse.gvfsd-fuse"
            | "fuse.kio-fuse"
            | "fuse.mount-cifs"
    ) {
        return true;
    }
    const PREFIXES: &[&str] = &[
        "nfs",
        "smb",
        "ceph",
        "davfs",
        "fuse.sshfs",
        "fuse.ceph",
        "fuse.glusterfs",
        "fuse.rclone",
        "fuse.s3fs",
        "fuse.juicefs",
        "fuse.davfs",
        "fuse.ultra_fuse",
        "fuse.wfs",
        "fuse.ossfs",
        "fuse.gcsfuse",
        "fuse.goofys",
        "fuse.smb",
        "fuse.nfs",
        "fuse.cifs",
        "fuse.webdav",
    ];
    PREFIXES.iter().any(|prefix| lower.starts_with(prefix))
}

/// Combined Linux classifier: `statfs` magic first, then `/proc/mounts` deepest mount fstype.
#[allow(dead_code)]
pub(crate) fn classify_linux_fs(
    path: &str,
    mounts: &[MountEntry],
    statfs_type: Option<u64>,
) -> bool {
    if let Some(magic) = statfs_type {
        if let Some(verdict) = classify_linux_magic(magic) {
            return verdict;
        }
    }
    find_deepest_mount(path, mounts).is_some_and(|entry| is_slow_linux_fstype(&entry.fstype))
}

/// Combined macOS classifier using `statfs.f_fstypename` and `f_flags` (`MNT_LOCAL`).
pub(crate) fn classify_macos_fs(fstype: &str, flags: u32, mnt_local_flag: u32) -> bool {
    let lower = fstype.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "smbfs"
            | "nfs"
            | "webdav"
            | "afpfs"
            | "macfuse"
            | "osxfuse"
            | "fuse-t"
            | "fusefs"
            | "cifs"
            | "ftp"
            | "sshfs"
            | "rclone"
            | "ceph"
            | "glusterfs"
            | "cloudfiles"
    ) || lower.starts_with("fuse.")
        || lower.starts_with("macfuse")
        || lower.starts_with("osxfuse")
    {
        return true;
    }
    if matches!(
        lower.as_str(),
        "apfs"
            | "hfs"
            | "tmpfs"
            | "devfs"
            | "autofs"
            | "volfs"
            | "synthfs"
            | "nullfs"
            | "fdesc"
            | "msdos"
            | "exfat"
            | "ntfs"
            | "udf"
            | "cd9660"
    ) {
        return false;
    }
    (flags & mnt_local_flag) == 0
}

/// Whether `path` uses a Windows UNC network prefix (`\\server\share`, `//server/share`,
/// `\\?\UNC\server\share`, or `\\.\UNC\server\share`).
pub(crate) fn is_windows_unc_path(path: &str) -> bool {
    if let Some(rest) = path
        .strip_prefix("\\\\?\\")
        .or_else(|| path.strip_prefix("\\\\.\\"))
    {
        let upper = rest.get(..4).map(str::to_ascii_uppercase);
        return matches!(upper.as_deref(), Some("UNC\\" | "UNC/"));
    }
    if let Some(rest) = path.strip_prefix("\\\\") {
        return !rest.is_empty()
            && !rest.starts_with('\\')
            && !rest.starts_with('?')
            && !rest.starts_with('.');
    }
    if let Some(rest) = path.strip_prefix("//") {
        return !rest.is_empty() && !rest.starts_with('/');
    }
    false
}

/// Extract a canonical Windows UNC share root (`\\server\share`, lowercased) for caching.
pub(crate) fn windows_unc_root(path: &str) -> Option<String> {
    if !is_windows_unc_path(path) {
        return None;
    }
    let trimmed = if let Some(rest) = path
        .strip_prefix("\\\\?\\")
        .or_else(|| path.strip_prefix("\\\\.\\"))
    {
        rest.get(4..)?
    } else if let Some(rest) = path.strip_prefix("\\\\") {
        rest
    } else if let Some(rest) = path.strip_prefix("//") {
        rest
    } else {
        return None;
    };
    let mut parts = trimmed
        .split(['\\', '/'])
        .filter(|segment| !segment.is_empty());
    let server = parts.next()?.to_ascii_lowercase();
    let share = parts.next().map(str::to_ascii_lowercase);
    Some(match share {
        Some(share) => format!("\\\\{server}\\{share}"),
        None => format!("\\\\{server}"),
    })
}

/// Extract a normalized Windows drive root (`X:\`) if present.
#[allow(dead_code)]
pub(crate) fn windows_drive_root(path: &str) -> Option<String> {
    let trimmed = path
        .strip_prefix("\\\\?\\")
        .or_else(|| path.strip_prefix("\\\\.\\"))
        .unwrap_or(path);
    let bytes = trimmed.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        let drive = (bytes[0] as char).to_ascii_uppercase();
        return Some(format!("{drive}:\\"));
    }
    None
}

/// Whether Windows file attributes mark an on-demand cloud placeholder or offline file.
#[allow(dead_code)]
pub(crate) fn has_windows_cloud_placeholder_attrs(attrs: u32) -> bool {
    (attrs & (WIN32_FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS | WIN32_FILE_ATTRIBUTE_OFFLINE)) != 0
}

/// Combined Windows classifier: UNC syntax, `GetDriveTypeW == DRIVE_REMOTE`, or
/// cloud/offline file attributes.
#[allow(dead_code)]
pub(crate) fn classify_windows_fs(
    path: &str,
    drive_type: Option<u32>,
    file_attrs: Option<u32>,
) -> bool {
    if is_windows_unc_path(path) {
        return true;
    }
    if drive_type == Some(WIN32_DRIVE_REMOTE) {
        return true;
    }
    file_attrs.is_some_and(has_windows_cloud_placeholder_attrs)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
type CachedMountTable = LazyLock<Mutex<Option<(Instant, Vec<MountEntry>)>>>;

#[cfg(target_os = "linux")]
static LINUX_MOUNT_TABLE: CachedMountTable = LazyLock::new(|| Mutex::new(None));

#[cfg(target_os = "linux")]
fn read_linux_mount_table_sync() -> Vec<MountEntry> {
    let now = Instant::now();
    {
        let guard = LINUX_MOUNT_TABLE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((captured_at, ref mounts)) = *guard {
            if now.duration_since(captured_at) < MOUNT_TABLE_TTL {
                return mounts.clone();
            }
        }
    }
    let parsed = std::fs::read_to_string("/proc/mounts")
        .map(|raw| parse_proc_mounts(&raw))
        .unwrap_or_default();
    let mut guard = LINUX_MOUNT_TABLE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some((now, parsed.clone()));
    parsed
}

#[cfg(target_os = "linux")]
fn linux_statfs_magic(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statfs(c_path.as_ptr(), &mut buf) };
    if rc == 0 {
        Some(buf.f_type as u64)
    } else {
        None
    }
}

#[cfg(target_os = "linux")]
fn probe_linux_sync(path: &Path) -> bool {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let path_str = resolved.to_string_lossy();
    let mounts = read_linux_mount_table_sync();
    let mount_key = find_deepest_mount(&path_str, &mounts).map(|entry| entry.mountpoint.clone());
    if let Some(ref key) = mount_key {
        if let Some(cached) = cache_get(key) {
            return cached;
        }
    }
    let magic = linux_statfs_magic(&resolved);
    let verdict = classify_linux_fs(&path_str, &mounts, magic);
    if let Some(key) = mount_key {
        cache_put(key, verdict);
    }
    verdict
}

#[cfg(target_os = "macos")]
static MACOS_MOUNT_TABLE: CachedMountTable = LazyLock::new(|| Mutex::new(None));

#[cfg(target_os = "macos")]
fn c_char_array_to_string(buf: &[libc::c_char]) -> String {
    let bytes: Vec<u8> = buf
        .iter()
        .take_while(|&&ch| ch != 0)
        .map(|&ch| ch as u8)
        .collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

#[cfg(target_os = "macos")]
fn read_macos_mount_table_sync() -> Vec<MountEntry> {
    let now = Instant::now();
    {
        let guard = MACOS_MOUNT_TABLE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((captured_at, ref mounts)) = *guard {
            if now.duration_since(captured_at) < MOUNT_TABLE_TTL {
                return mounts.clone();
            }
        }
    }
    let mut entries = Vec::new();
    let count = unsafe { libc::getfsstat(std::ptr::null_mut(), 0, libc::MNT_NOWAIT) };
    if count > 0 {
        let cap = (count as usize).saturating_add(4);
        let mut buf: Vec<libc::statfs> = vec![unsafe { std::mem::zeroed() }; cap];
        let buf_bytes = (cap * std::mem::size_of::<libc::statfs>()) as libc::c_int;
        let written = unsafe { libc::getfsstat(buf.as_mut_ptr(), buf_bytes, libc::MNT_NOWAIT) };
        if written > 0 {
            for stat in buf.into_iter().take(written as usize) {
                let mountpoint = c_char_array_to_string(&stat.f_mntonname);
                let fstype = c_char_array_to_string(&stat.f_fstypename);
                if !mountpoint.is_empty() {
                    entries.push(MountEntry {
                        mountpoint,
                        fstype,
                        flags: stat.f_flags,
                    });
                }
            }
        }
    }
    let mut guard = MACOS_MOUNT_TABLE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *guard = Some((now, entries.clone()));
    entries
}

#[cfg(target_os = "macos")]
fn macos_statfs_info(path: &Path) -> Option<(String, String, u32)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut buf: libc::statfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statfs(c_path.as_ptr(), &mut buf) };
    if rc == 0 {
        let mountpoint = c_char_array_to_string(&buf.f_mntonname);
        let fstype = c_char_array_to_string(&buf.f_fstypename);
        Some((mountpoint, fstype, buf.f_flags))
    } else {
        None
    }
}

#[cfg(target_os = "macos")]
fn probe_macos_sync(path: &Path) -> bool {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let path_str = resolved.to_string_lossy();
    let mounts = read_macos_mount_table_sync();
    if let Some(entry) = find_deepest_mount(&path_str, &mounts) {
        if let Some(cached) = cache_get(&entry.mountpoint) {
            return cached;
        }
        let verdict = classify_macos_fs(&entry.fstype, entry.flags, libc::MNT_LOCAL as u32);
        cache_put(entry.mountpoint.clone(), verdict);
        return verdict;
    }
    if let Some((mountpoint, fstype, flags)) = macos_statfs_info(&resolved) {
        if let Some(cached) = cache_get(&mountpoint) {
            return cached;
        }
        let verdict = classify_macos_fs(&fstype, flags, libc::MNT_LOCAL as u32);
        if !mountpoint.is_empty() {
            cache_put(mountpoint, verdict);
        }
        return verdict;
    }
    false
}

#[cfg(target_os = "windows")]
fn to_wide_null(s: &str) -> Vec<u16> {
    use std::os::windows::ffi::OsStrExt;
    std::ffi::OsStr::new(s)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect()
}

#[cfg(target_os = "windows")]
fn probe_windows_sync(path: &Path) -> bool {
    use windows_sys::Win32::Storage::FileSystem::{
        GetDriveTypeW, GetFileAttributesW, INVALID_FILE_ATTRIBUTES,
    };

    let path_str = path.to_string_lossy();
    if is_windows_unc_path(&path_str) {
        if let Some(root) = windows_unc_root(&path_str) {
            cache_put(root, true);
        }
        return true;
    }

    let drive_root = windows_drive_root(&path_str);
    let drive_type = if let Some(ref root) = drive_root {
        if let Some(cached_remote) = cache_get(root) {
            if cached_remote {
                return true;
            }
            Some(0)
        } else {
            let wide_root = to_wide_null(root);
            let dt = unsafe { GetDriveTypeW(wide_root.as_ptr()) };
            let is_remote = dt == WIN32_DRIVE_REMOTE;
            cache_put(root.clone(), is_remote);
            if is_remote {
                return true;
            }
            Some(dt)
        }
    } else {
        None
    };

    let wide_path = to_wide_null(&path_str);
    let raw_attrs = unsafe { GetFileAttributesW(wide_path.as_ptr()) };
    let file_attrs = (raw_attrs != INVALID_FILE_ATTRIBUTES).then_some(raw_attrs);
    classify_windows_fs(&path_str, drive_type, file_attrs)
}

fn probe_platform_sync(path: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        probe_linux_sync(path)
    }
    #[cfg(target_os = "macos")]
    {
        probe_macos_sync(path)
    }
    #[cfg(target_os = "windows")]
    {
        probe_windows_sync(path)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = path;
        false
    }
}

/// Run a custom blocking probe inside `spawn_blocking` with a bounded timeout.
/// If the probe exceeds `timeout`, returns `true` (treating a hung mount as slow)
/// without writing to the cache.
async fn run_bounded_probe<F>(timeout: Duration, probe: F) -> bool
where
    F: FnOnce() -> bool + Send + 'static,
{
    let handle = tokio::task::spawn_blocking(probe);
    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => false,
        Err(_) => true,
    }
}

/// Detect whether `path` resides on a slow or network-backed filesystem.
///
/// Uses a process-wide mount-root cache and executes OS probes inside a
/// bounded `spawn_blocking` task so a stalled network mount cannot hang the
/// caller.
pub async fn is_slow_network_fs(path: &Path) -> bool {
    // Fast syntactic UNC check works without spawning a blocking probe.
    let raw = path.to_string_lossy();
    if is_windows_unc_path(&raw) {
        if let Some(root) = windows_unc_root(&raw) {
            cache_put(root, true);
        }
        return true;
    }
    let owned = path.to_path_buf();
    run_bounded_probe(SLOW_FS_PROBE_TIMEOUT, move || probe_platform_sync(&owned)).await
}

/// Detect whether any path in `paths` resides on a slow or network-backed filesystem.
pub async fn is_any_slow_network_fs(paths: &[PathBuf]) -> bool {
    for path in paths {
        if is_slow_network_fs(path).await {
            return true;
        }
    }
    false
}

/// Detect whether a single [`RuntimePath`] resides on a slow/network filesystem.
pub async fn is_runtime_path_slow_network_fs(path: &RuntimePath) -> bool {
    let Ok(projected) = project_runtime_path(path, "slow_network_fs") else {
        return false;
    };
    is_slow_network_fs(&projected).await
}

/// Detect whether any [`RuntimePath`] in `paths` resides on a slow/network filesystem.
pub async fn is_any_runtime_path_slow_network_fs(paths: &[RuntimePath]) -> bool {
    for path in paths {
        let Ok(projected) = project_runtime_path(path, "slow_network_fs") else {
            continue;
        };
        if is_slow_network_fs(&projected).await {
            return true;
        }
    }
    false
}

/// Format a trailing notice appended to partial search output when the time
/// budget expired after collecting some results.
pub fn format_partial_search_timeout_notice(elapsed: Duration, slow_network_fs: bool) -> String {
    let secs = elapsed.as_secs().max(1);
    if slow_network_fs {
        format!(
            "... [search timed out after {secs}s; the search root is on a slow network filesystem, so the results above are partial. Narrow the path or glob and search again] ..."
        )
    } else {
        format!(
            "... [search timed out after {secs}s; the results above are partial. Narrow the path or glob and search again] ..."
        )
    }
}

/// Format an error message when a search timed out with zero results collected.
pub fn format_empty_search_timeout_message(timeout: Duration, slow_network_fs: bool) -> String {
    let secs = timeout.as_secs().max(1);
    if slow_network_fs {
        format!(
            "Search timed out after {secs}s. The search root is on a slow network filesystem, so a full-tree walk may not finish within the budget — narrow the path or pattern and search again."
        )
    } else {
        format!(
            "Search timed out after {secs}s. It may have matched files but did not finish — try a more specific path or pattern."
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_magic_classifies_network_local_and_ambiguous() {
        assert_eq!(classify_linux_magic(0x6969), Some(true)); // NFS
        assert_eq!(classify_linux_magic(0x517b), Some(true)); // SMB
        assert_eq!(classify_linux_magic(0xff53_4d42), Some(true)); // CIFS
        assert_eq!(classify_linux_magic(0xfe53_4d42), Some(true)); // SMB2
        assert_eq!(classify_linux_magic(0x00c3_6400), Some(true)); // Ceph
        assert_eq!(classify_linux_magic(0xef53), Some(false)); // ext4
        assert_eq!(classify_linux_magic(0x5846_5342), Some(false)); // XFS
        assert_eq!(classify_linux_magic(0x0102_1994), Some(false)); // tmpfs
        assert_eq!(classify_linux_magic(0x6573_5546), None); // FUSE -> fallback to /proc/mounts
    }

    #[test]
    fn linux_proc_mounts_deepest_match_and_octal_unescape() {
        let raw = "\
/dev/sda1 / ext4 rw,relatime 0 0
server:/export /mnt/nfs nfs4 rw,relatime 0 0
sshfs#host:/dir /mnt/remote\\040share fuse.sshfs rw 0 0
wfs /mnt/wfs fuse.ultra_fuse rw 0 0
local-fuse /mnt/local fuse.encfs rw 0 0
";
        let mounts = parse_proc_mounts(raw);
        assert!(!classify_linux_fs("/srv/local/repo", &mounts, Some(0xef53)));
        assert!(classify_linux_fs(
            "/mnt/nfs/project",
            &mounts,
            Some(0x6573_5546)
        ));
        assert!(classify_linux_fs(
            "/mnt/remote share/src",
            &mounts,
            Some(0x6573_5546)
        ));
        assert!(classify_linux_fs("/mnt/wfs/repo", &mounts, None));
        assert!(!classify_linux_fs(
            "/mnt/local/file",
            &mounts,
            Some(0x6573_5546)
        ));
        // Prefix boundary: /mnt/nfs2 must NOT match /mnt/nfs
        assert!(!classify_linux_fs("/mnt/nfs2/repo", &mounts, None));
    }

    #[test]
    fn macos_classifier_handles_fstypes_and_mnt_local() {
        const MNT_LOCAL: u32 = 0x0000_1000;
        assert!(classify_macos_fs("smbfs", MNT_LOCAL, MNT_LOCAL));
        assert!(classify_macos_fs("nfs", 0, MNT_LOCAL));
        assert!(classify_macos_fs("webdav", 0, MNT_LOCAL));
        assert!(classify_macos_fs("afpfs", 0, MNT_LOCAL));
        assert!(classify_macos_fs("macfuse", MNT_LOCAL, MNT_LOCAL));
        assert!(classify_macos_fs("osxfuse", MNT_LOCAL, MNT_LOCAL));
        assert!(!classify_macos_fs("apfs", MNT_LOCAL, MNT_LOCAL));
        assert!(!classify_macos_fs("hfs", MNT_LOCAL, MNT_LOCAL));
        assert!(!classify_macos_fs("devfs", 0, MNT_LOCAL));
        assert!(!classify_macos_fs("autofs", 0, MNT_LOCAL));
        // Unknown remote filesystem lacking MNT_LOCAL is treated as slow.
        assert!(classify_macos_fs("customnetfs", 0, MNT_LOCAL));
        assert!(!classify_macos_fs("customlocalfs", MNT_LOCAL, MNT_LOCAL));
    }

    #[test]
    fn windows_classifier_handles_unc_remote_drive_and_cloud_placeholders() {
        assert!(is_windows_unc_path(r"\\fileserver\team\repo"));
        assert!(is_windows_unc_path("//fileserver/team/repo"));
        assert!(is_windows_unc_path(r"\\?\UNC\fileserver\team\repo"));
        assert!(!is_windows_unc_path(r"\\?\C:\work\repo"));
        assert!(!is_windows_unc_path(r"C:\work\repo"));

        assert_eq!(
            windows_unc_root(r"\\FileServer\Team\sub\dir").as_deref(),
            Some(r"\\fileserver\team")
        );
        assert_eq!(
            windows_unc_root(r"\\?\UNC\FileServer\Team\sub").as_deref(),
            Some(r"\\fileserver\team")
        );
        assert_eq!(windows_drive_root(r"c:\repo\src").as_deref(), Some("C:\\"));
        assert_eq!(
            windows_drive_root(r"\\?\d:\repo\src").as_deref(),
            Some("D:\\")
        );

        assert!(classify_windows_fs(r"\\srv\share\a", None, None));
        assert!(classify_windows_fs(
            r"Z:\project",
            Some(WIN32_DRIVE_REMOTE),
            None
        ));
        assert!(classify_windows_fs(
            r"C:\work\OneDrive\repo",
            Some(3),
            Some(WIN32_FILE_ATTRIBUTE_RECALL_ON_DATA_ACCESS)
        ));
        assert!(classify_windows_fs(
            r"C:\work\Cloud\repo",
            Some(3),
            Some(WIN32_FILE_ATTRIBUTE_OFFLINE)
        ));
        assert!(!classify_windows_fs(r"C:\repo", Some(3), Some(0x10)));
    }

    #[tokio::test]
    async fn bounded_probe_returns_true_when_probe_hangs() {
        let slow = run_bounded_probe(Duration::from_millis(40), || {
            std::thread::sleep(Duration::from_millis(300));
            false
        })
        .await;
        assert!(slow, "a stalled filesystem probe must time out as slow");
    }

    #[tokio::test]
    async fn local_temp_dir_is_not_slow_and_populates_mount_cache() {
        clear_mount_cache();
        let dir = std::env::temp_dir();
        let first = is_slow_network_fs(&dir).await;
        assert!(
            !first,
            "local temp dir should not classify as slow network fs"
        );
        let second = is_slow_network_fs(&dir).await;
        assert!(!second);
    }

    #[tokio::test]
    async fn unc_path_detected_immediately_on_any_platform() {
        clear_mount_cache();
        assert!(is_slow_network_fs(Path::new(r"\\nas.local\workspace\repo")).await);
        assert_eq!(cache_get(r"\\nas.local\workspace"), Some(true));
    }

    #[test]
    fn timeout_notices_reflect_slow_fs_and_partial_state() {
        let partial_slow = format_partial_search_timeout_notice(Duration::from_secs(30), true);
        assert!(partial_slow.contains("30s"));
        assert!(partial_slow.contains("slow network filesystem"));
        assert!(partial_slow.contains("partial"));

        let partial_local = format_partial_search_timeout_notice(Duration::from_secs(30), false);
        assert!(partial_local.contains("30s"));
        assert!(!partial_local.contains("slow network filesystem"));
        assert!(partial_local.contains("partial"));

        let empty_slow = format_empty_search_timeout_message(Duration::from_secs(30), true);
        assert!(empty_slow.contains("slow network filesystem"));
        assert!(empty_slow.contains("30s"));
    }
}
