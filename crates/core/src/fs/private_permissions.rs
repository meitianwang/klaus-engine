//! Private owner-only filesystem helpers for session storage on Unix.
//!
//! Newly created session logs, indexes, locks, temporary files, and directories
//! are created with `0o600` / `0o700` modes directly at creation time on Unix.
//! Existing files and directories keep their permissions unchanged, and non-Unix
//! platforms preserve their default filesystem ACL behavior.

use std::io;
use std::path::Path;

#[cfg(unix)]
pub const PRIVATE_FILE_MODE: u32 = 0o600;

#[cfg(unix)]
pub const PRIVATE_DIR_MODE: u32 = 0o700;

/// Returns `std::fs::OpenOptions` configured for owner-only (`0o600`) file
/// creation on Unix.
pub fn private_std_open_options() -> std::fs::OpenOptions {
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(PRIVATE_FILE_MODE);
    }
    options
}

/// Returns `tokio::fs::OpenOptions` configured for owner-only (`0o600`) file
/// creation on Unix.
pub fn private_tokio_open_options() -> tokio::fs::OpenOptions {
    let mut options = tokio::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        options.mode(PRIVATE_FILE_MODE);
    }
    options
}

/// Creates a directory and any missing parent directories with owner-only
/// (`0o700`) permissions on Unix. Existing directories are left untouched.
pub fn create_private_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(PRIVATE_DIR_MODE);
    }
    builder.create(path)
}

/// Async counterpart of [`create_private_dir_all`].
pub async fn create_private_dir_all_async(path: impl AsRef<Path>) -> io::Result<()> {
    let mut builder = tokio::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        builder.mode(PRIVATE_DIR_MODE);
    }
    builder.create(path).await
}

/// Atomically pre-creates a new SQLite database file with mode `0o600` on Unix
/// before SQLite opens it, avoiding a creation-to-chmod permission window.
///
/// Returns `Ok(true)` when this call created the file, or `Ok(false)` when the
/// path already existed (or on non-Unix platforms).
pub fn prepare_private_sqlite_file(path: &Path) -> io::Result<bool> {
    #[cfg(unix)]
    {
        match private_std_open_options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
        {
            Ok(_file) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
            Err(error) => Err(error),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(false)
    }
}

/// Ensures a newly created SQLite database file and any present WAL/SHM/journal
/// sidecar files do not grant group or other permissions on Unix.
pub fn tighten_sqlite_files(path: &Path, created: bool) -> io::Result<()> {
    #[cfg(unix)]
    {
        if created {
            tighten_regular_file(path)?;
        }
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut sidecar = path.as_os_str().to_os_string();
            sidecar.push(suffix);
            tighten_regular_file(Path::new(&sidecar))?;
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (path, created);
        Ok(())
    }
}

#[cfg(unix)]
fn tighten_regular_file(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if !metadata.file_type().is_file() {
        return Ok(());
    }
    if (metadata.permissions().mode() & 0o077) == 0 {
        return Ok(());
    }
    match std::fs::set_permissions(path, std::fs::Permissions::from_mode(PRIVATE_FILE_MODE)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;

    fn mode(path: &Path) -> u32 {
        std::fs::symlink_metadata(path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    }

    #[test]
    fn private_dir_and_file_helpers_enforce_owner_only_modes_without_mutating_existing_entries() {
        let fixture = tempfile::tempdir().unwrap();
        let existing_dir = fixture.path().join("existing-dir");
        std::fs::create_dir(&existing_dir).unwrap();
        std::fs::set_permissions(&existing_dir, std::fs::Permissions::from_mode(0o755)).unwrap();

        let nested = existing_dir.join("sessions").join("nested");
        create_private_dir_all(&nested).unwrap();
        assert_eq!(mode(&existing_dir), 0o755);
        assert_eq!(mode(&existing_dir.join("sessions")), 0o700);
        assert_eq!(mode(&nested), 0o700);

        let new_file = nested.join("rollout.jsonl");
        let mut handle = private_std_open_options()
            .create(true)
            .append(true)
            .open(&new_file)
            .unwrap();
        handle.write_all(b"line\n").unwrap();
        drop(handle);
        assert_eq!(mode(&new_file), 0o600);

        let existing_file = nested.join("legacy.jsonl");
        std::fs::write(&existing_file, b"old\n").unwrap();
        std::fs::set_permissions(&existing_file, std::fs::Permissions::from_mode(0o644)).unwrap();
        let mut reopened = private_std_open_options()
            .create(true)
            .append(true)
            .open(&existing_file)
            .unwrap();
        reopened.write_all(b"more\n").unwrap();
        drop(reopened);
        assert_eq!(mode(&existing_file), 0o644);
    }

    #[test]
    fn sqlite_helpers_precreate_private_db_and_tighten_sidecars_only() {
        let fixture = tempfile::tempdir().unwrap();
        let db = fixture.path().join("threads-index.sqlite3");
        assert!(prepare_private_sqlite_file(&db).unwrap());
        assert_eq!(mode(&db), 0o600);
        assert!(!prepare_private_sqlite_file(&db).unwrap());

        let wal = fixture.path().join("threads-index.sqlite3-wal");
        let shm = fixture.path().join("threads-index.sqlite3-shm");
        std::fs::write(&wal, b"wal").unwrap();
        std::fs::write(&shm, b"shm").unwrap();
        std::fs::set_permissions(&wal, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::set_permissions(&shm, std::fs::Permissions::from_mode(0o644)).unwrap();

        tighten_sqlite_files(&db, true).unwrap();
        assert_eq!(mode(&db), 0o600);
        assert_eq!(mode(&wal), 0o600);
        assert_eq!(mode(&shm), 0o600);

        let legacy_db = fixture.path().join("legacy.sqlite3");
        std::fs::write(&legacy_db, b"legacy").unwrap();
        std::fs::set_permissions(&legacy_db, std::fs::Permissions::from_mode(0o644)).unwrap();
        let legacy_wal = fixture.path().join("legacy.sqlite3-wal");
        std::fs::write(&legacy_wal, b"wal").unwrap();
        std::fs::set_permissions(&legacy_wal, std::fs::Permissions::from_mode(0o644)).unwrap();

        assert!(!prepare_private_sqlite_file(&legacy_db).unwrap());
        tighten_sqlite_files(&legacy_db, false).unwrap();
        assert_eq!(mode(&legacy_db), 0o644);
        assert_eq!(mode(&legacy_wal), 0o600);
    }
}
