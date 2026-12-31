//! Storage slimming maintenance for `threads-index.sqlite3`.
//!
//! Three bounded, crash-safe mechanisms reclaim and bound index bloat without
//! ever invoking an in-place `VACUUM` on an existing database:
//! 1. **Shadow DB migration**: builds a fresh sibling SQLite database with
//!    `auto_vacuum = INCREMENTAL`, streams all threads through Phase 1 pre-write
//!    trimming (media pooling + oversized tool payload bounding), verifies
//!    integrity and counts, quiesces/evicts all pooled handles, and swaps files
//!    atomically with rollback and startup orphan cleanup.
//! 2. **Cold-session LRU eviction**: evicts derivable history projection tables
//!    for the coldest unprotected sessions when resident volume exceeds budget,
//!    while retaining lightweight list metadata (`page_threads_v2`,
//!    `page_epochs_v1`, `thread-metadata.sqlite3`) so reopening transparently
//!    rebuilds from the source rollout with zero data loss.
//! 3. **Idle incremental reclamation**: runs bounded `PRAGMA incremental_vacuum(N)`
//!    batches and WAL truncation only during idle windows, yielding immediately
//!    on active traffic or shutdown cancellation.

use super::projection;
use super::{
    evict_all_pooled, evict_and_quiesce_pooled, pooled_active_count, pooled_idle_count,
    pooled_last_activity_ms, sql_error, ProjectionLease, TurnIndexDb, CURRENT_SCHEMA_VERSION,
};
use crate::runtime_values::runtime_json;
use crate::store::sqlite::{configure_journal, EvictAllReport};
use crate::store::thread_history::{
    bound_message_for_index_storage_in, bound_tool_output_for_display_in,
    truncated_output_placeholder,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const AUTO_VACUUM_NONE: i64 = 0;
pub const AUTO_VACUUM_FULL: i64 = 1;
pub const AUTO_VACUUM_INCREMENTAL: i64 = 2;

const SHADOW_MARKER: &str = ".shadow.";
const BACKUP_SUFFIX: &str = ".pre-shadow-bak";
const DEFAULT_MIN_SHADOW_SOURCE_BYTES: u64 = 32 * 1024 * 1024; // 32 MiB
const DEFAULT_MIN_FREE_MARGIN_BYTES: u64 = 512 * 1024 * 1024; // 512 MiB
const FAST_COPY_CHUNK_LIMIT: usize = 16 * 1024;
const MAX_PARSEABLE_ITEM_BYTES: usize = 24 * 1024 * 1024;
const OVERSIZED_PREVIEW_BYTES: usize = 4 * 1024;
const MAX_RECENT_ACCESS_ENTRIES: usize = 4096;

static SHADOW_NONCE: AtomicU64 = AtomicU64::new(1);

// Tracks paths that already completed startup orphan cleanup in this process.
static CLEANED_ORPHAN_PATHS: LazyLock<Mutex<HashSet<PathBuf>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

// In-memory LRU recency tracker updated on reads/writes without taking SQLite write locks.
static RECENT_THREAD_ACCESS: LazyLock<Mutex<HashMap<(PathBuf, String), i64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn normalize_db_key(db_path: &Path) -> PathBuf {
    std::path::absolute(db_path).unwrap_or_else(|_| db_path.to_path_buf())
}

fn sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn remove_file_if_exists(path: &Path) -> io::Result<bool> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

fn remove_sqlite_bundle(base: &Path) -> io::Result<usize> {
    let mut removed = 0usize;
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let target = if suffix.is_empty() {
            base.to_path_buf()
        } else {
            sidecar_path(base, suffix)
        };
        if remove_file_if_exists(&target)? {
            removed += 1;
        }
    }
    Ok(removed)
}

pub fn sqlite_bundle_bytes(base: &Path) -> u64 {
    ["", "-wal", "-shm", "-journal"]
        .into_iter()
        .map(|suffix| {
            let path = if suffix.is_empty() {
                base.to_path_buf()
            } else {
                sidecar_path(base, suffix)
            };
            std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
        })
        .sum()
}

pub fn query_auto_vacuum(db_path: &Path) -> io::Result<i64> {
    let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(sql_error)?;
    conn.pragma_query_value(None, "auto_vacuum", |row| row.get(0))
        .map_err(sql_error)
}

pub fn query_freelist_and_pages(db_path: &Path) -> io::Result<(i64, i64, i64)> {
    let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(sql_error)?;
    let freelist: i64 = conn
        .pragma_query_value(None, "freelist_count", |row| row.get(0))
        .map_err(sql_error)?;
    let pages: i64 = conn
        .pragma_query_value(None, "page_count", |row| row.get(0))
        .map_err(sql_error)?;
    let page_size: i64 = conn
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .map_err(sql_error)?;
    Ok((freelist, pages, page_size))
}

/// Record a read/write access for `thread` in `db_path` without acquiring any
/// SQLite write lock. Maintenance passes flush these timestamps into
/// `history_thread_access`.
pub fn record_thread_access(db_path: &Path, thread: &str) {
    record_thread_access_at(db_path, thread, now_epoch_ms());
}

pub fn record_thread_access_at(db_path: &Path, thread: &str, epoch_ms: i64) {
    let key = (normalize_db_key(db_path), thread.to_string());
    let mut map = RECENT_THREAD_ACCESS
        .lock()
        .expect("recent thread access map");
    if map.len() >= MAX_RECENT_ACCESS_ENTRIES && !map.contains_key(&key) {
        if let Some(oldest_key) = map
            .iter()
            .min_by_key(|(_, ts)| **ts)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest_key);
        }
    }
    map.entry(key)
        .and_modify(|ts| *ts = (*ts).max(epoch_ms))
        .or_insert(epoch_ms);
}

fn drain_recent_access_for_db(db_path: &Path) -> Vec<(String, i64)> {
    let normalized = normalize_db_key(db_path);
    let mut map = RECENT_THREAD_ACCESS
        .lock()
        .expect("recent thread access map");
    let mut out = Vec::new();
    map.retain(|(path, thread), ts| {
        if *path == normalized {
            out.push((thread.clone(), *ts));
            false
        } else {
            true
        }
    });
    out
}

pub(crate) fn clear_recent_access_for_db(db_path: &Path) {
    let normalized = normalize_db_key(db_path);
    let mut map = RECENT_THREAD_ACCESS
        .lock()
        .expect("recent thread access map");
    map.retain(|(path, _), _| *path != normalized);
}

fn is_shadow_or_backup_artifact(db_file_name: &str, candidate: &str) -> bool {
    let shadow_prefix = format!("{db_file_name}{SHADOW_MARKER}");
    let backup_prefix = format!("{db_file_name}{BACKUP_SUFFIX}");
    candidate.starts_with(&shadow_prefix) || candidate.starts_with(&backup_prefix)
}

/// Remove orphan shadow files (`<db>.shadow.*`) and leftover swap backups
/// (`<db>.pre-shadow-bak*`) once the live database is present and intact.
pub fn cleanup_orphan_shadow_files(db_path: &Path) -> io::Result<usize> {
    if !db_path.exists() {
        return Ok(0);
    }
    let Some(parent) = db_path.parent() else {
        return Ok(0);
    };
    let Some(db_file_name) = db_path.file_name().and_then(|n| n.to_str()) else {
        return Ok(0);
    };
    let lock_file = TurnIndexDb::open_lock_file(db_path)?;
    match fs2::FileExt::try_lock_exclusive(&lock_file) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(0),
        Err(err) => return Err(err),
    }
    let _lease = ProjectionLease(lock_file);
    cleanup_orphan_shadow_files_locked(parent, db_file_name)
}

fn cleanup_orphan_shadow_files_locked(parent: &Path, db_file_name: &str) -> io::Result<usize> {
    let entries = match std::fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(0),
        Err(err) => return Err(err),
    };
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if is_shadow_or_backup_artifact(db_file_name, name_str)
            && remove_file_if_exists(&entry.path())?
        {
            removed += 1;
        }
    }
    Ok(removed)
}

/// Called on `TurnIndexDb::open_connection` before validating the main DB file.
///
/// If a crash occurred between moving the original DB to `.pre-shadow-bak` and
/// renaming the shadow DB into place, this restores `.pre-shadow-bak` so the
/// original database is recovered cleanly. Otherwise, once per path per process,
/// it cleans up any orphan `.shadow.*` / `.pre-shadow-bak*` files left by an
/// interrupted migration without blocking active writers.
pub(super) fn recover_interrupted_shadow_if_needed(
    db_path: &Path,
    holds_exclusive_lock: bool,
) -> io::Result<()> {
    let backup = sidecar_path(db_path, BACKUP_SUFFIX);
    let mut restored_backup = false;
    if !db_path.exists() && backup.exists() {
        let _lease = if holds_exclusive_lock {
            None
        } else {
            let lock_file = TurnIndexDb::open_lock_file(db_path)?;
            fs2::FileExt::lock_exclusive(&lock_file)?;
            Some(ProjectionLease(lock_file))
        };
        if !db_path.exists() && backup.exists() {
            restore_backup_files(db_path)?;
            restored_backup = true;
            tracing::warn!(
                path = %db_path.display(),
                "restored thread index backup after interrupted shadow migration swap"
            );
        }
    }

    let normalized = normalize_db_key(db_path);
    if !restored_backup {
        let mut cleaned = CLEANED_ORPHAN_PATHS
            .lock()
            .expect("cleaned orphan shadow paths");
        if cleaned.contains(&normalized) {
            return Ok(());
        }
        cleaned.insert(normalized);
    }

    if !db_path.exists() {
        return Ok(());
    }
    let Some(parent) = db_path.parent() else {
        return Ok(());
    };
    let Some(db_file_name) = db_path.file_name().and_then(|n| n.to_str()) else {
        return Ok(());
    };
    if holds_exclusive_lock {
        let removed = cleanup_orphan_shadow_files_locked(parent, db_file_name)?;
        if removed > 0 {
            tracing::info!(
                path = %db_path.display(),
                removed,
                "cleaned orphan shadow migration files on startup"
            );
        }
        return Ok(());
    }
    let lock_file = TurnIndexDb::open_lock_file(db_path)?;
    match fs2::FileExt::try_lock_exclusive(&lock_file) {
        Ok(()) => {
            let _lease = ProjectionLease(lock_file);
            let removed = cleanup_orphan_shadow_files_locked(parent, db_file_name)?;
            if removed > 0 {
                tracing::info!(
                    path = %db_path.display(),
                    removed,
                    "cleaned orphan shadow migration files on startup"
                );
            }
        }
        Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
            // Another writer/migrator owns the lock right now; retry next open.
            let mut cleaned = CLEANED_ORPHAN_PATHS
                .lock()
                .expect("cleaned orphan shadow paths");
            cleaned.remove(&normalize_db_key(db_path));
        }
        Err(err) => return Err(err),
    }
    Ok(())
}

// ============================================================================
// Pillar 1: Shadow DB Migration to auto_vacuum = INCREMENTAL
// ============================================================================

#[derive(Debug, Clone)]
pub struct ShadowMigrationPolicy {
    /// Minimum total DB bundle size before shadow migration triggers.
    pub min_source_bytes: u64,
    /// Minimum free disk margin required after accounting for shadow copy space.
    pub min_free_margin_bytes: u64,
    /// When true, required space = `source_total_bytes + min_free_margin_bytes`.
    pub require_source_size_headroom: bool,
    /// How long to wait for active pooled leases to drain before atomic swap.
    pub quiesce_timeout: Duration,
    /// Optional media pool directory override (defaults to `<config_dir>/media`).
    pub media_dir: Option<PathBuf>,
    /// Optional disk free-space override for deterministic tests.
    pub available_space_override: Option<u64>,
}

impl Default for ShadowMigrationPolicy {
    fn default() -> Self {
        Self {
            min_source_bytes: DEFAULT_MIN_SHADOW_SOURCE_BYTES,
            min_free_margin_bytes: DEFAULT_MIN_FREE_MARGIN_BYTES,
            require_source_size_headroom: true,
            quiesce_timeout: Duration::from_secs(5),
            media_dir: None,
            available_space_override: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShadowMigrationStatus {
    Migrated,
    SkippedMissing,
    SkippedAlreadyIncremental,
    SkippedBelowThreshold,
    SkippedInsufficientSpace,
    SkippedBusy,
    Cancelled,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HandleReleaseProof {
    pub evict_all_called: bool,
    pub evicted_idle_handles: usize,
    pub pool_idle_for_path: usize,
    pub pool_active_for_path: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowMigrationReport {
    pub status: ShadowMigrationStatus,
    pub before_auto_vacuum: Option<i64>,
    pub after_auto_vacuum: Option<i64>,
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub available_space_bytes: Option<u64>,
    pub required_space_bytes: Option<u64>,
    pub threads_copied: usize,
    pub delta_threads_resynced: usize,
    pub trimmed_chunk_items: usize,
    pub raw_chunk_bytes_before: u64,
    pub raw_chunk_bytes_after: u64,
    pub orphans_cleaned: usize,
    pub handle_release: Option<HandleReleaseProof>,
}

impl Default for ShadowMigrationReport {
    fn default() -> Self {
        Self {
            status: ShadowMigrationStatus::SkippedMissing,
            before_auto_vacuum: None,
            after_auto_vacuum: None,
            before_bytes: 0,
            after_bytes: 0,
            available_space_bytes: None,
            required_space_bytes: None,
            threads_copied: 0,
            delta_threads_resynced: 0,
            trimmed_chunk_items: 0,
            raw_chunk_bytes_before: 0,
            raw_chunk_bytes_after: 0,
            orphans_cleaned: 0,
            handle_release: None,
        }
    }
}

/// Callback invoked after `Pool::evict_all` confirms zero active/idle pooled
/// handles on the target database, immediately before atomic file replacement.
pub type HandleReleaseHook<'a> = &'a dyn Fn(&HandleReleaseProof, &Path) -> io::Result<()>;

/// Optional verification/fault-injection hooks used by regression tests to
/// verify pool handle release before swap and atomic rollback on failure.
#[derive(Default)]
pub struct ShadowMigrationHooks<'a> {
    pub on_handles_released: Option<HandleReleaseHook<'a>>,
    pub fail_before_final_rename: bool,
}

pub fn migrate_to_incremental_shadow(
    db_path: &Path,
    policy: &ShadowMigrationPolicy,
    cancelled: &AtomicBool,
) -> io::Result<ShadowMigrationReport> {
    migrate_to_incremental_shadow_with_hooks(
        db_path,
        policy,
        cancelled,
        ShadowMigrationHooks::default(),
    )
}

pub fn migrate_to_incremental_shadow_with_hooks(
    db_path: &Path,
    policy: &ShadowMigrationPolicy,
    cancelled: &AtomicBool,
    hooks: ShadowMigrationHooks<'_>,
) -> io::Result<ShadowMigrationReport> {
    let mut report = ShadowMigrationReport::default();

    if cancelled.load(Ordering::Acquire) {
        report.status = ShadowMigrationStatus::Cancelled;
        return Ok(report);
    }

    if !db_path.exists() {
        let backup = sidecar_path(db_path, BACKUP_SUFFIX);
        if backup.exists() {
            recover_interrupted_shadow_if_needed(db_path, false)?;
        }
        if !db_path.exists() {
            report.status = ShadowMigrationStatus::SkippedMissing;
            return Ok(report);
        }
    }

    report.orphans_cleaned = cleanup_orphan_shadow_files(db_path)?;
    report.before_bytes = sqlite_bundle_bytes(db_path);

    let before_auto_vacuum = query_auto_vacuum(db_path)?;
    report.before_auto_vacuum = Some(before_auto_vacuum);
    report.after_auto_vacuum = Some(before_auto_vacuum);

    if before_auto_vacuum == AUTO_VACUUM_INCREMENTAL {
        report.status = ShadowMigrationStatus::SkippedAlreadyIncremental;
        report.after_bytes = report.before_bytes;
        return Ok(report);
    }

    if report.before_bytes < policy.min_source_bytes {
        report.status = ShadowMigrationStatus::SkippedBelowThreshold;
        report.after_bytes = report.before_bytes;
        return Ok(report);
    }

    let parent = db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let available = available_space_bytes(parent, policy.available_space_override)?;
    let required = if policy.require_source_size_headroom {
        report
            .before_bytes
            .saturating_add(policy.min_free_margin_bytes)
    } else {
        policy.min_free_margin_bytes
    };
    report.available_space_bytes = Some(available);
    report.required_space_bytes = Some(required);
    if available < required {
        tracing::warn!(
            path = %db_path.display(),
            available_bytes = available,
            required_bytes = required,
            source_bytes = report.before_bytes,
            "skipping shadow migration of thread index due to insufficient free disk space"
        );
        report.status = ShadowMigrationStatus::SkippedInsufficientSpace;
        report.after_bytes = report.before_bytes;
        return Ok(report);
    }

    // Ensure source DB is at CURRENT_SCHEMA_VERSION before reading its tables.
    {
        let _ensure_open = TurnIndexDb::open(&db_path.to_string_lossy())?;
    }

    let media_dir = policy
        .media_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from(crate::fs::paths::media_pool_dir()));
    let nonce = SHADOW_NONCE.fetch_add(1, Ordering::Relaxed);
    let shadow_path = sidecar_path(
        db_path,
        &format!("{SHADOW_MARKER}{}.{nonce}", std::process::id()),
    );
    let _ = remove_sqlite_bundle(&shadow_path);

    let build_result = (|| -> io::Result<()> {
        let shadow_conn = create_incremental_shadow_db(&shadow_path)?;
        let src_conn = open_readonly_connection(db_path)?;

        let mut watermarks = collect_thread_watermarks(&src_conn)?;
        let threads: Vec<String> = watermarks.keys().cloned().collect();
        let mut copy_stats = CopyStats::default();

        for (index, thread) in threads.iter().enumerate() {
            if cancelled.load(Ordering::Acquire) {
                report.status = ShadowMigrationStatus::Cancelled;
                return Ok(());
            }
            if index > 0 && index % 16 == 0 {
                let current_avail = available_space_bytes(parent, policy.available_space_override)?;
                if current_avail < policy.min_free_margin_bytes {
                    tracing::warn!(
                        path = %db_path.display(),
                        available_bytes = current_avail,
                        margin_bytes = policy.min_free_margin_bytes,
                        "aborting shadow migration because free disk space dropped below safety margin"
                    );
                    report.status = ShadowMigrationStatus::SkippedInsufficientSpace;
                    return Ok(());
                }
            }
            copy_thread_rows(&src_conn, &shadow_conn, thread, &media_dir, &mut copy_stats)?;
            report.threads_copied += 1;
        }
        drop(src_conn);

        if cancelled.load(Ordering::Acquire) {
            report.status = ShadowMigrationStatus::Cancelled;
            return Ok(());
        }

        // Acquire exclusive writer lease + quiesce/evict the connection pool so
        // delta reconciliation, verification, and atomic replacement run with
        // zero active or idle pooled handles on `db_path`.
        let lock_file = TurnIndexDb::open_lock_file(db_path)?;
        match fs2::FileExt::try_lock_exclusive(&lock_file) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                report.status = ShadowMigrationStatus::SkippedBusy;
                return Ok(());
            }
            Err(err) => return Err(err),
        }
        let _writer_lease = ProjectionLease(lock_file);

        let (quiesce_guard, evict_report) =
            match evict_and_quiesce_pooled(db_path, policy.quiesce_timeout) {
                Ok(pair) => pair,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    report.status = ShadowMigrationStatus::SkippedBusy;
                    return Ok(());
                }
                Err(err) => return Err(err),
            };

        // Re-check any delta mutations that landed while streaming ran.
        let src_locked = open_readonly_connection(db_path)?;
        let latest_watermarks = collect_thread_watermarks(&src_locked)?;
        for (thread, latest_wm) in &latest_watermarks {
            if watermarks.get(thread) != Some(latest_wm) {
                delete_thread_from_shadow(&shadow_conn, thread)?;
                copy_thread_rows(
                    &src_locked,
                    &shadow_conn,
                    thread,
                    &media_dir,
                    &mut copy_stats,
                )?;
                watermarks.insert(thread.clone(), latest_wm.clone());
                report.delta_threads_resynced += 1;
            }
        }
        for old_thread in watermarks.keys() {
            if !latest_watermarks.contains_key(old_thread) {
                delete_thread_from_shadow(&shadow_conn, old_thread)?;
                report.delta_threads_resynced += 1;
            }
        }

        verify_shadow_matches_source(&src_locked, &shadow_conn)?;
        drop(src_locked);

        // Flush shadow WAL and switch journal_mode to DELETE so the replacement
        // is a single clean `.sqlite3` file with `auto_vacuum = 2` committed in
        // its header and zero stale sidecars.
        finalize_shadow_connection(shadow_conn)?;

        // Checkpoint the original DB in a short-lived connection and close it,
        // then perform a final defensive `Pool::evict_all()` sweep to guarantee
        // every main/`-wal`/`-shm` handle is closed before rename/replace.
        checkpoint_and_close_source(db_path)?;
        let final_evict: EvictAllReport = evict_all_pooled()?;
        let proof = HandleReleaseProof {
            evict_all_called: true,
            evicted_idle_handles: evict_report
                .evicted_idle
                .saturating_add(final_evict.evicted_idle),
            pool_idle_for_path: pooled_idle_count(db_path)?,
            pool_active_for_path: pooled_active_count(db_path)?,
        };
        if proof.pool_idle_for_path != 0 || proof.pool_active_for_path != 0 {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "pool handles not fully released before shadow swap (idle={}, active={})",
                    proof.pool_idle_for_path, proof.pool_active_for_path
                ),
            ));
        }
        if let Some(callback) = hooks.on_handles_released {
            callback(&proof, db_path)?;
        }
        report.handle_release = Some(proof);

        swap_shadow_into_place(db_path, &shadow_path, hooks.fail_before_final_rename)?;
        drop(quiesce_guard);

        report.trimmed_chunk_items = copy_stats.trimmed_items;
        report.raw_chunk_bytes_before = copy_stats.raw_bytes_before;
        report.raw_chunk_bytes_after = copy_stats.raw_bytes_after;
        report.after_auto_vacuum = Some(query_auto_vacuum(db_path)?);
        report.after_bytes = sqlite_bundle_bytes(db_path);
        report.status = ShadowMigrationStatus::Migrated;
        Ok(())
    })();

    if build_result.is_err() || report.status != ShadowMigrationStatus::Migrated {
        let _ = remove_sqlite_bundle(&shadow_path);
    }
    build_result?;
    Ok(report)
}

fn available_space_bytes(dir: &Path, override_bytes: Option<u64>) -> io::Result<u64> {
    if let Some(bytes) = override_bytes {
        return Ok(bytes);
    }
    fs2::available_space(dir)
}

fn open_readonly_connection(db_path: &Path) -> io::Result<Connection> {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(sql_error)?;
    conn.busy_timeout(Duration::from_millis(3000))
        .map_err(sql_error)?;
    Ok(conn)
}

fn create_incremental_shadow_db(shadow_path: &Path) -> io::Result<Connection> {
    let created = crate::fs::private_permissions::prepare_private_sqlite_file(shadow_path)?;
    let conn = Connection::open(shadow_path).map_err(sql_error)?;
    conn.busy_timeout(Duration::from_millis(5000))
        .map_err(sql_error)?;
    // CRITICAL: set auto_vacuum=INCREMENTAL BEFORE any page is written!
    // Never invoke VACUUM on an existing DB.
    conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")
        .map_err(sql_error)?;
    configure_journal(&conn).map_err(sql_error)?;
    TurnIndexDb::upgrade_schema(&conn, 0)?;
    ensure_access_table(&conn)?;
    ensure_maintenance_state_table(&conn)?;
    apply_fts5_automerge_if_present(&conn, 8)?;
    let mode: i64 = conn
        .pragma_query_value(None, "auto_vacuum", |row| row.get(0))
        .map_err(sql_error)?;
    if mode != AUTO_VACUUM_INCREMENTAL {
        return Err(io::Error::other(format!(
            "shadow database failed to initialize auto_vacuum=INCREMENTAL (got {mode})"
        )));
    }
    crate::fs::private_permissions::tighten_sqlite_files(shadow_path, created)?;
    Ok(conn)
}

fn finalize_shadow_connection(conn: Connection) -> io::Result<()> {
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
        .map_err(sql_error)?;
    let _: String = conn
        .query_row("PRAGMA journal_mode=DELETE", [], |row| row.get(0))
        .map_err(sql_error)?;
    drop(conn);
    Ok(())
}

fn checkpoint_and_close_source(db_path: &Path) -> io::Result<()> {
    let conn = Connection::open(db_path).map_err(sql_error)?;
    conn.busy_timeout(Duration::from_millis(1000))
        .map_err(sql_error)?;
    let _ = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    drop(conn);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ThreadWatermark {
    indexed_len: Option<i64>,
    stamp: Option<i64>,
    next_offset: Option<i64>,
    next_ordinal: Option<i64>,
    items_revision: Option<String>,
    epoch: Option<String>,
    chunk_rows: i64,
    access_ms: Option<i64>,
}

fn table_exists(conn: &Connection, table: &str) -> io::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        params![table],
        |row| row.get(0),
    )
    .map_err(sql_error)
}

fn collect_thread_watermarks(conn: &Connection) -> io::Result<BTreeMap<String, ThreadWatermark>> {
    let mut threads = BTreeSet::new();
    for (table, col) in [
        ("page_threads_v2", "id"),
        ("page_epochs_v1", "thread"),
        ("history_projection_state", "thread"),
        ("history_turn_projection", "thread"),
        ("history_items", "thread"),
        ("history_item_chunks", "thread"),
        ("history_legacy_imports", "thread"),
        ("history_projection_failures", "thread"),
    ] {
        if !table_exists(conn, table)? {
            continue;
        }
        let sql = format!("SELECT DISTINCT {col} FROM {table}");
        let mut stmt = conn.prepare(&sql).map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql_error)?;
        for row in rows {
            threads.insert(row.map_err(sql_error)?);
        }
    }

    let has_access = table_exists(conn, "history_thread_access")?;
    let mut out = BTreeMap::new();
    for thread in threads {
        let pt: Option<(i64, i64)> = conn
            .query_row(
                "SELECT indexed_len, stamp FROM page_threads_v2 WHERE id=?1",
                params![&thread],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?;
        let ps: Option<(i64, i64, Option<String>)> = conn
            .query_row(
                "SELECT next_rollout_byte_offset, next_rollout_ordinal, items_revision FROM history_projection_state WHERE thread=?1",
                params![&thread],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error)?;
        let epoch: Option<String> = conn
            .query_row(
                "SELECT epoch FROM page_epochs_v1 WHERE thread=?1",
                params![&thread],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error)?;
        let chunk_rows: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM history_item_chunks WHERE thread=?1",
                params![&thread],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        let access_ms: Option<i64> = if has_access {
            conn.query_row(
                "SELECT last_access_ms FROM history_thread_access WHERE thread=?1",
                params![&thread],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error)?
        } else {
            None
        };
        out.insert(
            thread,
            ThreadWatermark {
                indexed_len: pt.map(|v| v.0),
                stamp: pt.map(|v| v.1),
                next_offset: ps.as_ref().map(|v| v.0),
                next_ordinal: ps.as_ref().map(|v| v.1),
                items_revision: ps.and_then(|v| v.2),
                epoch,
                chunk_rows,
                access_ms,
            },
        );
    }
    Ok(out)
}

#[derive(Default)]
struct CopyStats {
    trimmed_items: usize,
    raw_bytes_before: u64,
    raw_bytes_after: u64,
}

fn delete_thread_from_shadow(conn: &Connection, thread: &str) -> io::Result<()> {
    TurnIndexDb::with_immediate_tx(conn, |conn| {
        for (table, col) in [
            ("history_item_chunks", "thread"),
            ("history_items", "thread"),
            ("history_turn_projection", "thread"),
            ("history_projection_state", "thread"),
            ("history_rollout_ordinals", "thread"),
            ("history_control_projection", "thread"),
            ("history_message_turns", "thread"),
            ("history_goal_projection", "thread"),
            ("history_side_task_state", "thread"),
            ("history_user_presentations", "thread"),
            ("history_presentation_backfill", "thread"),
            ("history_legacy_imports", "thread"),
            ("history_projection_failures", "thread"),
            ("history_thread_access", "thread"),
            ("page_records_v2", "thread"),
            ("page_turns_v2", "thread"),
            ("page_epochs_v1", "thread"),
            ("page_threads_v2", "id"),
        ] {
            if table_exists(conn, table)? {
                let sql = format!("DELETE FROM {table} WHERE {col}=?1");
                conn.execute(&sql, params![thread]).map_err(sql_error)?;
            }
        }
        Ok(())
    })
}

fn copy_thread_rows(
    src: &Connection,
    dst: &Connection,
    thread: &str,
    media_dir: &Path,
    stats: &mut CopyStats,
) -> io::Result<()> {
    TurnIndexDb::with_immediate_tx(dst, |dst| {
        // 1. page_epochs_v1
        if let Some(epoch) = src
            .query_row(
                "SELECT epoch FROM page_epochs_v1 WHERE thread=?1",
                params![thread],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error)?
        {
            dst.execute(
                "INSERT OR REPLACE INTO page_epochs_v1(thread,epoch) VALUES(?1,?2)",
                params![thread, epoch],
            )
            .map_err(sql_error)?;
        }

        // 2. page_threads_v2
        if let Some((path, indexed_len, stamp, newline, record_count, turn_count)) = src
            .query_row(
                "SELECT path,indexed_len,stamp,newline,record_count,turn_count FROM page_threads_v2 WHERE id=?1",
                params![thread],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, i64>(5)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error)?
        {
            dst.execute(
                "INSERT OR REPLACE INTO page_threads_v2(id,path,indexed_len,stamp,newline,record_count,turn_count) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![thread, path, indexed_len, stamp, newline, record_count, turn_count],
            )
            .map_err(sql_error)?;
        }

        // 3. page_turns_v2
        {
            let mut select = src
                .prepare("SELECT id,offset FROM page_turns_v2 WHERE thread=?1")
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare("INSERT OR REPLACE INTO page_turns_v2(thread,id,offset) VALUES(?1,?2,?3)")
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, String>(0).map_err(sql_error)?,
                        row.get::<_, i64>(1).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 4. page_records_v2
        {
            let mut select = src
                .prepare(
                    "SELECT offset,len,position,turn,kind,message_id,message_type,tool,event,event_turn,boundary,retained FROM page_records_v2 WHERE thread=?1",
                )
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT OR REPLACE INTO page_records_v2(thread,offset,len,position,turn,kind,message_id,message_type,tool,event,event_turn,boundary,retained) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, i64>(0).map_err(sql_error)?,
                        row.get::<_, i64>(1).map_err(sql_error)?,
                        row.get::<_, i64>(2).map_err(sql_error)?,
                        row.get::<_, String>(3).map_err(sql_error)?,
                        row.get::<_, String>(4).map_err(sql_error)?,
                        row.get::<_, Option<String>>(5).map_err(sql_error)?,
                        row.get::<_, Option<String>>(6).map_err(sql_error)?,
                        row.get::<_, Option<String>>(7).map_err(sql_error)?,
                        row.get::<_, Option<String>>(8).map_err(sql_error)?,
                        row.get::<_, Option<String>>(9).map_err(sql_error)?,
                        row.get::<_, Option<i64>>(10).map_err(sql_error)?,
                        row.get::<_, i64>(11).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 5. history_projection_state
        if let Some((off, ord, rev, rev_off)) = src
            .query_row(
                "SELECT next_rollout_byte_offset,next_rollout_ordinal,items_revision,items_revision_offset FROM history_projection_state WHERE thread=?1",
                params![thread],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error)?
        {
            dst.execute(
                "INSERT OR REPLACE INTO history_projection_state(thread,next_rollout_byte_offset,next_rollout_ordinal,items_revision,items_revision_offset) VALUES(?1,?2,?3,?4,?5)",
                params![thread, off, ord, rev, rev_off],
            )
            .map_err(sql_error)?;
        }

        // 6. history_rollout_ordinals
        {
            let mut select = src
                .prepare("SELECT byte_offset,ordinal FROM history_rollout_ordinals WHERE thread=?1")
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT OR REPLACE INTO history_rollout_ordinals(thread,byte_offset,ordinal) VALUES(?1,?2,?3)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, i64>(0).map_err(sql_error)?,
                        row.get::<_, i64>(1).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 7. history_turn_projection
        {
            let mut select = src
                .prepare(
                    "SELECT turn,payload,ordinal,byte_offset,byte_len,updated_ordinal FROM history_turn_projection WHERE thread=?1",
                )
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT OR REPLACE INTO history_turn_projection(thread,turn,payload,ordinal,byte_offset,byte_len,updated_ordinal) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, String>(0).map_err(sql_error)?,
                        row.get::<_, String>(1).map_err(sql_error)?,
                        row.get::<_, i64>(2).map_err(sql_error)?,
                        row.get::<_, i64>(3).map_err(sql_error)?,
                        row.get::<_, i64>(4).map_err(sql_error)?,
                        row.get::<_, i64>(5).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 8. history_items
        {
            let mut select = src
                .prepare(
                    "SELECT turn,item_id,rollout_ordinal,item_type FROM history_items WHERE thread=?1",
                )
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT OR REPLACE INTO history_items(thread,turn,item_id,rollout_ordinal,item_type) VALUES(?1,?2,?3,?4,?5)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, String>(0).map_err(sql_error)?,
                        row.get::<_, String>(1).map_err(sql_error)?,
                        row.get::<_, i64>(2).map_err(sql_error)?,
                        row.get::<_, String>(3).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 9. history_item_chunks — apply Phase 1 pre-write trimming while streaming!
        copy_thread_item_chunks_trimmed(src, dst, thread, media_dir, stats)?;

        // 10. history_control_projection
        {
            let mut select = src
                .prepare(
                    "SELECT byte_offset,payload FROM history_control_projection WHERE thread=?1",
                )
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT OR REPLACE INTO history_control_projection(thread,byte_offset,payload) VALUES(?1,?2,?3)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, i64>(0).map_err(sql_error)?,
                        row.get::<_, String>(1).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 11. history_message_turns
        {
            let mut select = src
                .prepare("SELECT item_id,turn FROM history_message_turns WHERE thread=?1")
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT OR REPLACE INTO history_message_turns(thread,item_id,turn) VALUES(?1,?2,?3)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, String>(0).map_err(sql_error)?,
                        row.get::<_, String>(1).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 12. history_goal_projection
        if let Some(payload) = src
            .query_row(
                "SELECT payload FROM history_goal_projection WHERE thread=?1",
                params![thread],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(sql_error)?
        {
            dst.execute(
                "INSERT OR REPLACE INTO history_goal_projection(thread,payload) VALUES(?1,?2)",
                params![thread, payload],
            )
            .map_err(sql_error)?;
        }

        // 13. history_legacy_imports
        if let Some((source_len, source_stamp)) = src
            .query_row(
                "SELECT source_len,source_stamp FROM history_legacy_imports WHERE thread=?1",
                params![thread],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()
            .map_err(sql_error)?
        {
            dst.execute(
                "INSERT OR REPLACE INTO history_legacy_imports(thread,source_len,source_stamp) VALUES(?1,?2,?3)",
                params![thread, source_len, source_stamp],
            )
            .map_err(sql_error)?;
        }

        // 14. history_projection_failures
        {
            let mut select = src
                .prepare(
                    "SELECT at_ms,byte_offset,ordinal,message FROM history_projection_failures WHERE thread=?1",
                )
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT INTO history_projection_failures(thread,at_ms,byte_offset,ordinal,message) VALUES(?1,?2,?3,?4,?5)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, i64>(0).map_err(sql_error)?,
                        row.get::<_, i64>(1).map_err(sql_error)?,
                        row.get::<_, i64>(2).map_err(sql_error)?,
                        row.get::<_, String>(3).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 15. history_side_task_state
        if table_exists(src, "history_side_task_state")? {
            if let Some(prefix_open) = src
                .query_row(
                    "SELECT prefix_open FROM history_side_task_state WHERE thread=?1",
                    params![thread],
                    |row| row.get::<_, i64>(0),
                )
                .optional()
                .map_err(sql_error)?
            {
                dst.execute(
                    "INSERT OR REPLACE INTO history_side_task_state(thread,prefix_open) VALUES(?1,?2)",
                    params![thread, prefix_open],
                )
                .map_err(sql_error)?;
            }
        }

        // 16. history_user_presentations
        if table_exists(src, "history_user_presentations")? {
            let mut select = src
                .prepare(
                    "SELECT target_id,display_id,turn,ordinal FROM history_user_presentations WHERE thread=?1",
                )
                .map_err(sql_error)?;
            let mut insert = dst
                .prepare(
                    "INSERT OR REPLACE INTO history_user_presentations(thread,target_id,display_id,turn,ordinal) VALUES(?1,?2,?3,?4,?5)",
                )
                .map_err(sql_error)?;
            let mut rows = select.query(params![thread]).map_err(sql_error)?;
            while let Some(row) = rows.next().map_err(sql_error)? {
                insert
                    .execute(params![
                        thread,
                        row.get::<_, String>(0).map_err(sql_error)?,
                        row.get::<_, String>(1).map_err(sql_error)?,
                        row.get::<_, String>(2).map_err(sql_error)?,
                        row.get::<_, i64>(3).map_err(sql_error)?,
                    ])
                    .map_err(sql_error)?;
            }
        }

        // 17. history_presentation_backfill
        if table_exists(src, "history_presentation_backfill")? {
            if let Some((next_ordinal, end_ordinal)) = src
                .query_row(
                    "SELECT next_ordinal,end_ordinal FROM history_presentation_backfill WHERE thread=?1",
                    params![thread],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()
                .map_err(sql_error)?
            {
                dst.execute(
                    "INSERT OR REPLACE INTO history_presentation_backfill(thread,next_ordinal,end_ordinal) VALUES(?1,?2,?3)",
                    params![thread, next_ordinal, end_ordinal],
                )
                .map_err(sql_error)?;
            }
        }

        // 18. Optional auxiliary access table (does not alter user_version = 10)
        if table_exists(src, "history_thread_access")? {
            if let Some(last_access_ms) = src
                .query_row(
                    "SELECT last_access_ms FROM history_thread_access WHERE thread=?1",
                    params![thread],
                    |row| row.get::<_, i64>(0),
                )
                .optional()
                .map_err(sql_error)?
            {
                dst.execute(
                    "INSERT OR REPLACE INTO history_thread_access(thread,last_access_ms) VALUES(?1,?2)",
                    params![thread, last_access_ms],
                )
                .map_err(sql_error)?;
            }
        }

        Ok(())
    })
}

fn copy_thread_item_chunks_trimmed(
    src: &Connection,
    dst: &Connection,
    thread: &str,
    media_dir: &Path,
    stats: &mut CopyStats,
) -> io::Result<()> {
    let mut select = src
        .prepare(
            "SELECT turn,item_id,part,rollout_ordinal,payload FROM history_item_chunks WHERE thread=?1 ORDER BY turn,item_id,part",
        )
        .map_err(sql_error)?;
    let mut insert = dst
        .prepare(
            "INSERT INTO history_item_chunks(thread,turn,item_id,part,rollout_ordinal,payload) VALUES(?1,?2,?3,?4,?5,?6)",
        )
        .map_err(sql_error)?;

    let mut current_key: Option<(String, String, i64)> = None;
    let mut parts: Vec<Vec<u8>> = Vec::new();
    let mut total_bytes: usize = 0;
    let mut oversized = false;
    let mut oversized_preview = Vec::new();

    let flush = |insert: &mut rusqlite::Statement<'_>,
                 key: &(String, String, i64),
                 parts: &mut Vec<Vec<u8>>,
                 total_bytes: usize,
                 oversized: bool,
                 oversized_preview: &mut Vec<u8>,
                 stats: &mut CopyStats|
     -> io::Result<()> {
        let (turn, item_id, ordinal) = key;
        stats.raw_bytes_before = stats.raw_bytes_before.saturating_add(total_bytes as u64);

        if oversized {
            if item_id.starts_with("output:") {
                let preview_str = String::from_utf8_lossy(oversized_preview);
                let placeholder = truncated_output_placeholder(preview_str.as_ref(), total_bytes);
                let encoded = runtime_json::stringify(&placeholder)
                    .try_to_utf8()
                    .map_err(io::Error::other)?;
                stats.trimmed_items += 1;
                stats.raw_bytes_after = stats.raw_bytes_after.saturating_add(encoded.len() as u64);
                write_chunked_payload(insert, thread, turn, item_id, *ordinal, encoded.as_bytes())?;
            } else {
                // Keep non-output items > 24 MiB verbatim to avoid OOM and preserve legacy_row_readable.
                for (part_idx, chunk) in parts.drain(..).enumerate() {
                    stats.raw_bytes_after =
                        stats.raw_bytes_after.saturating_add(chunk.len() as u64);
                    insert
                        .execute(params![
                            thread,
                            turn,
                            item_id,
                            part_idx as i64,
                            *ordinal,
                            chunk
                        ])
                        .map_err(sql_error)?;
                }
            }
            parts.clear();
            oversized_preview.clear();
            return Ok(());
        }

        // Fast path: small single-part item with no inline base64 payload.
        if parts.len() == 1
            && total_bytes <= FAST_COPY_CHUNK_LIMIT
            && !contains_subslice(&parts[0], b"base64")
        {
            let chunk = parts.remove(0);
            stats.raw_bytes_after = stats.raw_bytes_after.saturating_add(chunk.len() as u64);
            insert
                .execute(params![thread, turn, item_id, 0i64, *ordinal, chunk])
                .map_err(sql_error)?;
            return Ok(());
        }

        let mut combined = Vec::with_capacity(total_bytes);
        for chunk in parts.iter() {
            combined.extend_from_slice(chunk);
        }

        if let Ok(text) = std::str::from_utf8(&combined) {
            if let Ok(mut parsed) = runtime_json::parse(&text.into()) {
                let mut trimmed = false;
                if item_id.starts_with("message:") {
                    if let Some(inner) = parsed.get_mut("message") {
                        bound_message_for_index_storage_in(inner, media_dir);
                    } else {
                        bound_message_for_index_storage_in(&mut parsed, media_dir);
                    }
                    trimmed = true;
                } else if item_id.starts_with("output:") {
                    bound_tool_output_for_display_in(&mut parsed, media_dir);
                    trimmed = true;
                }
                if trimmed {
                    let encoded = runtime_json::stringify(&parsed)
                        .try_to_utf8()
                        .map_err(io::Error::other)?;
                    if encoded.len() < combined.len() {
                        stats.trimmed_items += 1;
                    }
                    stats.raw_bytes_after =
                        stats.raw_bytes_after.saturating_add(encoded.len() as u64);
                    write_chunked_payload(
                        insert,
                        thread,
                        turn,
                        item_id,
                        *ordinal,
                        encoded.as_bytes(),
                    )?;
                    parts.clear();
                    return Ok(());
                }
            }
        }

        // Fallback: preserve original chunks verbatim for legacy/unparseable rows.
        for (part_idx, chunk) in parts.drain(..).enumerate() {
            stats.raw_bytes_after = stats.raw_bytes_after.saturating_add(chunk.len() as u64);
            insert
                .execute(params![
                    thread,
                    turn,
                    item_id,
                    part_idx as i64,
                    *ordinal,
                    chunk
                ])
                .map_err(sql_error)?;
        }
        Ok(())
    };

    let mut rows = select.query(params![thread]).map_err(sql_error)?;
    while let Some(row) = rows.next().map_err(sql_error)? {
        let turn: String = row.get(0).map_err(sql_error)?;
        let item_id: String = row.get(1).map_err(sql_error)?;
        let _part: i64 = row.get(2).map_err(sql_error)?;
        let ordinal: i64 = row.get(3).map_err(sql_error)?;
        let payload: Vec<u8> = row.get(4).map_err(sql_error)?;

        let same_item = current_key
            .as_ref()
            .is_some_and(|(ct, ci, _)| ct == &turn && ci == &item_id);
        if !same_item {
            if let Some(prev_key) = current_key.take() {
                flush(
                    &mut insert,
                    &prev_key,
                    &mut parts,
                    total_bytes,
                    oversized,
                    &mut oversized_preview,
                    stats,
                )?;
            }
            current_key = Some((turn, item_id, ordinal));
            total_bytes = 0;
            oversized = false;
            oversized_preview.clear();
        }

        total_bytes = total_bytes.saturating_add(payload.len());
        if oversized_preview.len() < OVERSIZED_PREVIEW_BYTES {
            let need = OVERSIZED_PREVIEW_BYTES - oversized_preview.len();
            oversized_preview.extend_from_slice(&payload[..payload.len().min(need)]);
        }
        if !oversized && total_bytes > MAX_PARSEABLE_ITEM_BYTES {
            oversized = true;
            // For oversized tool outputs we only need the preview + total size.
            if current_key
                .as_ref()
                .is_some_and(|(_, id, _)| id.starts_with("output:"))
            {
                parts.clear();
            }
        }
        if !oversized
            || current_key
                .as_ref()
                .is_some_and(|(_, id, _)| !id.starts_with("output:"))
        {
            parts.push(payload);
        }
    }

    if let Some(prev_key) = current_key.take() {
        flush(
            &mut insert,
            &prev_key,
            &mut parts,
            total_bytes,
            oversized,
            &mut oversized_preview,
            stats,
        )?;
    }

    Ok(())
}

fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() || haystack.len() < needle.len() {
        return false;
    }
    haystack.windows(needle.len()).any(|w| w == needle)
}

fn write_chunked_payload(
    insert: &mut rusqlite::Statement<'_>,
    thread: &str,
    turn: &str,
    item_id: &str,
    ordinal: i64,
    payload: &[u8],
) -> io::Result<()> {
    let chunk_size = projection::CHUNK_BYTES;
    if payload.is_empty() {
        insert
            .execute(params![thread, turn, item_id, 0i64, ordinal, &[] as &[u8]])
            .map_err(sql_error)?;
        return Ok(());
    }
    for (part, slice) in payload.chunks(chunk_size).enumerate() {
        insert
            .execute(params![thread, turn, item_id, part as i64, ordinal, slice])
            .map_err(sql_error)?;
    }
    Ok(())
}

fn verify_shadow_matches_source(src: &Connection, shadow: &Connection) -> io::Result<()> {
    let auto_vacuum: i64 = shadow
        .pragma_query_value(None, "auto_vacuum", |row| row.get(0))
        .map_err(sql_error)?;
    if auto_vacuum != AUTO_VACUUM_INCREMENTAL {
        return Err(io::Error::other(format!(
            "shadow verification failed: expected auto_vacuum=2, got {auto_vacuum}"
        )));
    }
    let user_version: i64 = shadow
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(sql_error)?;
    if user_version != CURRENT_SCHEMA_VERSION {
        return Err(io::Error::other(format!(
            "shadow verification failed: expected user_version={CURRENT_SCHEMA_VERSION}, got {user_version}"
        )));
    }
    let integrity: String = shadow
        .query_row("PRAGMA integrity_check(1)", [], |row| row.get(0))
        .map_err(sql_error)?;
    if !integrity.eq_ignore_ascii_case("ok") {
        return Err(io::Error::other(format!(
            "shadow integrity_check failed: {integrity}"
        )));
    }

    for table in [
        "page_threads_v2",
        "page_epochs_v1",
        "history_projection_state",
        "history_turn_projection",
        "history_items",
    ] {
        let src_count: i64 = src
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .map_err(sql_error)?;
        let dst_count: i64 = shadow
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .map_err(sql_error)?;
        if src_count != dst_count {
            return Err(io::Error::other(format!(
                "shadow count mismatch for {table}: source={src_count}, shadow={dst_count}"
            )));
        }
    }

    // Logical item count in history_item_chunks must match even when trimming
    // reduces the number of 64 KiB physical chunk parts per item.
    let src_chunk_items: i64 = src
        .query_row(
            "SELECT COUNT(*) FROM (SELECT DISTINCT thread, turn, item_id FROM history_item_chunks)",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error)?;
    let dst_chunk_items: i64 = shadow
        .query_row(
            "SELECT COUNT(*) FROM (SELECT DISTINCT thread, turn, item_id FROM history_item_chunks)",
            [],
            |row| row.get(0),
        )
        .map_err(sql_error)?;
    if src_chunk_items != dst_chunk_items {
        return Err(io::Error::other(format!(
            "shadow logical chunk item count mismatch: source={src_chunk_items}, shadow={dst_chunk_items}"
        )));
    }

    Ok(())
}

fn rename_with_retries(src: &Path, dst: &Path) -> io::Result<()> {
    let mut last_err = None;
    for attempt in 0..8 {
        match std::fs::rename(src, dst) {
            Ok(()) => return Ok(()),
            Err(err)
                if attempt < 7
                    && matches!(
                        err.kind(),
                        io::ErrorKind::PermissionDenied | io::ErrorKind::WouldBlock
                    ) =>
            {
                last_err = Some(err);
                std::thread::sleep(Duration::from_millis(25 * (attempt as u64 + 1)));
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::other("rename failed after retries")))
}

fn remove_backup_files(db_path: &Path) -> io::Result<()> {
    for suffix in [
        BACKUP_SUFFIX,
        ".pre-shadow-bak-wal",
        ".pre-shadow-bak-shm",
        ".pre-shadow-bak-journal",
    ] {
        let _ = remove_file_if_exists(&sidecar_path(db_path, suffix))?;
    }
    Ok(())
}

fn restore_backup_files(db_path: &Path) -> io::Result<()> {
    let _ = remove_sqlite_bundle(db_path);
    for (bak_suffix, live_suffix) in [
        (BACKUP_SUFFIX, ""),
        (".pre-shadow-bak-wal", "-wal"),
        (".pre-shadow-bak-shm", "-shm"),
        (".pre-shadow-bak-journal", "-journal"),
    ] {
        let src = sidecar_path(db_path, bak_suffix);
        if src.exists() {
            let dst = if live_suffix.is_empty() {
                db_path.to_path_buf()
            } else {
                sidecar_path(db_path, live_suffix)
            };
            rename_with_retries(&src, &dst)?;
        }
    }
    Ok(())
}

fn swap_shadow_into_place(
    db_path: &Path,
    shadow_path: &Path,
    fail_before_final_rename: bool,
) -> io::Result<()> {
    remove_backup_files(db_path)?;

    // Move original DB and its sidecars into backup slots first so replacement
    // works identically on Windows (where rename onto an open/existing file
    // fails) and Unix, with deterministic rollback on any error.
    for (live_suffix, bak_suffix) in [
        ("", BACKUP_SUFFIX),
        ("-wal", ".pre-shadow-bak-wal"),
        ("-shm", ".pre-shadow-bak-shm"),
        ("-journal", ".pre-shadow-bak-journal"),
    ] {
        let src = if live_suffix.is_empty() {
            db_path.to_path_buf()
        } else {
            sidecar_path(db_path, live_suffix)
        };
        if src.exists() {
            if let Err(err) = rename_with_retries(&src, &sidecar_path(db_path, bak_suffix)) {
                let _ = restore_backup_files(db_path);
                return Err(err);
            }
        }
    }

    if fail_before_final_rename {
        let _ = restore_backup_files(db_path);
        return Err(io::Error::other(
            "injected failure before final shadow rename (rolled back)",
        ));
    }

    if let Err(err) = rename_with_retries(shadow_path, db_path) {
        let _ = restore_backup_files(db_path);
        return Err(err);
    }

    // Remove any leftover shadow sidecars (none expected after journal_mode=DELETE).
    for suffix in ["-wal", "-shm", "-journal"] {
        let _ = remove_file_if_exists(&sidecar_path(shadow_path, suffix));
    }
    let _ = crate::fs::private_permissions::tighten_sqlite_files(db_path, false);
    remove_backup_files(db_path)?;
    Ok(())
}

// ============================================================================
// Pillar 2: Cold-Session LRU Eviction & Transparent On-Demand Rebuild
// ============================================================================

/// Maximum rows deleted per single transaction during cold-session LRU eviction.
pub const MAX_EVICT_ROWS_PER_BATCH: usize = 32;
/// Maximum pages reclaimed per `PRAGMA incremental_vacuum(N)` micro-batch.
pub const MAX_INCREMENTAL_VACUUM_PAGES_PER_BATCH: u32 = 32;
/// Default sleep-to-work multiplier for <= 10% background duty cycle (`t` work -> `9*t` sleep).
pub const DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER: u32 = 9;
/// Safety cap on `history_turn_projection.payload` inspected during eviction planning.
const MAX_TURN_META_PAYLOAD_BYTES: i64 = 64 * 1024;
const STATE_KEY_VACUUM_NEEDED: &str = "vacuum_needed";

fn ensure_maintenance_state_table(conn: &Connection) -> io::Result<()> {
    // Auxiliary key-value state table created lazily without bumping user_version (10).
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS history_maintenance_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
         );",
    )
    .map_err(sql_error)
}

pub(super) fn mark_vacuum_needed_conn(conn: &Connection) -> io::Result<()> {
    ensure_maintenance_state_table(conn)?;
    conn.execute(
        "INSERT INTO history_maintenance_state(key,value) VALUES(?1,'1')
         ON CONFLICT(key) DO UPDATE SET value='1'",
        params![STATE_KEY_VACUUM_NEEDED],
    )
    .map_err(sql_error)?;
    Ok(())
}

fn clear_vacuum_needed_conn(conn: &Connection) -> io::Result<()> {
    if !table_exists(conn, "history_maintenance_state")? {
        return Ok(());
    }
    conn.execute(
        "INSERT INTO history_maintenance_state(key,value) VALUES(?1,'0')
         ON CONFLICT(key) DO UPDATE SET value='0'",
        params![STATE_KEY_VACUUM_NEEDED],
    )
    .map_err(sql_error)?;
    Ok(())
}

fn is_vacuum_needed_conn(conn: &Connection) -> io::Result<bool> {
    if !table_exists(conn, "history_maintenance_state")? {
        return Ok(false);
    }
    let val: Option<String> = conn
        .query_row(
            "SELECT value FROM history_maintenance_state WHERE key=?1",
            params![STATE_KEY_VACUUM_NEEDED],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error)?;
    Ok(val.as_deref() == Some("1"))
}

/// Explicitly mark that a real deletion occurred in `db_path` and incremental
/// vacuum is eligible to run during the next idle window.
pub fn mark_vacuum_needed(db_path: &Path) -> io::Result<()> {
    if !db_path.exists() {
        return Ok(());
    }
    let conn = Connection::open(db_path).map_err(sql_error)?;
    conn.busy_timeout(Duration::from_millis(1000))
        .map_err(sql_error)?;
    mark_vacuum_needed_conn(&conn)
}

/// Inspect whether `db_path` has pending post-deletion work awaiting incremental vacuum.
pub fn is_vacuum_needed(db_path: &Path) -> io::Result<bool> {
    if !db_path.exists() {
        return Ok(false);
    }
    let conn = open_readonly_connection(db_path)?;
    is_vacuum_needed_conn(&conn)
}

/// Compute the <= 10% duty-cycle backoff sleep for a single micro-batch that took `work_elapsed`.
pub fn duty_cycle_sleep_duration(
    work_elapsed: Duration,
    backoff_multiplier: u32,
    min_sleep: Duration,
    max_sleep: Duration,
) -> Duration {
    let scaled = work_elapsed.saturating_mul(backoff_multiplier);
    let target = scaled.max(min_sleep);
    if max_sleep.is_zero() {
        target
    } else {
        target.min(max_sleep)
    }
}

/// Defensively apply `automerge` to any FTS5 virtual table present in `conn`
/// without altering `user_version` or table schemas.
fn apply_fts5_automerge_if_present(conn: &Connection, automerge: i64) -> io::Result<()> {
    let mut stmt = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type='table' AND lower(COALESCE(sql,'')) LIKE '%using fts5%'",
        )
        .map_err(sql_error)?;
    let tables: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(sql_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql_error)?;
    for table in tables {
        if !table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            continue;
        }
        let sql = format!("INSERT INTO {table}({table}, rank) VALUES('automerge', ?1)");
        let _ = conn.execute(&sql, params![automerge]);
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct ColdEvictionPolicy {
    /// Maximum total projected chunk bytes to keep resident before evicting coldest threads.
    pub max_chunks_bytes: u64,
    /// Maximum number of threads with resident projection chunks.
    pub max_resident_threads: usize,
    /// Minimum number of hottest recently-accessed threads always kept resident.
    pub min_hot_threads: usize,
    /// Threads accessed more recently than `now - min_cold_age` are never evicted.
    pub min_cold_age: Duration,
    /// Explicit active/in-flight thread IDs to protect unconditionally.
    pub protected_threads: HashSet<String>,
    /// Optional path to `thread-metadata.sqlite3` so pinned threads are protected.
    pub metadata_db_path: Option<PathBuf>,
    /// Optional synthetic "now" in epoch ms for deterministic tests.
    pub now_ms: Option<i64>,
    /// Maximum rows deleted per single micro-batch transaction (clamped to `1..=32`).
    pub evict_rows_per_batch: usize,
    /// Backoff multiplier after each micro-batch (`9` => <= 10% duty cycle).
    pub duty_cycle_backoff_multiplier: u32,
    /// Minimum sleep between micro-batches (0 lets duty-cycle multiplier govern alone).
    pub min_batch_sleep: Duration,
    /// Upper cap on a single duty-cycle backoff sleep.
    pub max_backoff_sleep: Duration,
}

impl Default for ColdEvictionPolicy {
    fn default() -> Self {
        Self {
            max_chunks_bytes: 512 * 1024 * 1024, // 512 MiB
            max_resident_threads: 200,
            min_hot_threads: 32,
            min_cold_age: Duration::from_secs(7 * 24 * 60 * 60), // 7 days
            protected_threads: HashSet::new(),
            metadata_db_path: None,
            now_ms: None,
            evict_rows_per_batch: MAX_EVICT_ROWS_PER_BATCH,
            duty_cycle_backoff_multiplier: DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER,
            min_batch_sleep: Duration::from_millis(5),
            max_backoff_sleep: Duration::from_secs(2),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ColdEvictionReport {
    pub resident_threads_before: usize,
    pub resident_threads_after: usize,
    pub resident_chunks_bytes_before: u64,
    pub resident_chunks_bytes_after: u64,
    pub evicted_threads: Vec<String>,
    pub evicted_chunks_bytes: u64,
    pub protected_skipped: usize,
    /// Threads skipped safely due to malformed/unknown metadata format or per-thread I/O error.
    pub errored_skipped: usize,
    pub skipped_error_threads: Vec<String>,
    /// Number of <= 32-row delete micro-batch transactions executed.
    pub micro_batches_executed: usize,
    /// Largest single micro-batch row count deleted (always <= 32).
    pub max_rows_deleted_in_batch: usize,
    /// Total micro-batch execution time in microseconds.
    pub total_work_us: u64,
    /// Total duty-cycle backoff sleep time in microseconds.
    pub total_backoff_sleep_us: u64,
    pub cancelled: bool,
}

fn ensure_access_table(conn: &Connection) -> io::Result<()> {
    // Auxiliary LRU table created lazily without bumping SQLite user_version (10).
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS history_thread_access (
            thread TEXT PRIMARY KEY,
            last_access_ms INTEGER NOT NULL
         );",
    )
    .map_err(sql_error)
}

fn flush_recent_access_to_db(conn: &Connection, db_path: &Path) -> io::Result<()> {
    let entries = drain_recent_access_for_db(db_path);
    if entries.is_empty() {
        return Ok(());
    }
    TurnIndexDb::with_immediate_tx(conn, |conn| {
        ensure_access_table(conn)?;
        let mut stmt = conn
            .prepare(
                "INSERT INTO history_thread_access(thread,last_access_ms) VALUES(?1,?2)
                 ON CONFLICT(thread) DO UPDATE SET last_access_ms=MAX(last_access_ms, excluded.last_access_ms)",
            )
            .map_err(sql_error)?;
        for (thread, ts) in &entries {
            stmt.execute(params![thread, *ts]).map_err(sql_error)?;
        }
        Ok(())
    })
}

fn load_pinned_threads(metadata_db_path: Option<&Path>) -> HashSet<String> {
    let mut pinned = HashSet::new();
    let Some(path) = metadata_db_path else {
        return pinned;
    };
    let Ok(entries) =
        crate::store::thread_metadata::ThreadMetadataDb::list_host_metadata_readonly(path)
    else {
        return pinned;
    };
    for (id, host_meta) in entries {
        if is_host_metadata_pinned(&host_meta) {
            pinned.insert(id);
        }
    }
    pinned
}

fn is_host_metadata_pinned(value: &crate::runtime_values::RuntimeJson) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    if obj.get("pinned").and_then(|v| v.as_bool()) == Some(true) {
        return true;
    }
    if obj
        .get("sidebarPinnedAt")
        .and_then(|v| v.as_i64())
        .is_some_and(|ts| ts > 0)
    {
        return true;
    }
    if obj
        .get("pinnedAt")
        .and_then(|v| v.as_i64())
        .is_some_and(|ts| ts > 0)
    {
        return true;
    }
    false
}

fn is_rollout_writer_locked(rollout_path: &Path) -> bool {
    let lock_path = sidecar_path(rollout_path, ".lock");
    if !lock_path.exists() {
        return false;
    }
    let Ok(file) = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
    else {
        return false;
    };
    match fs2::FileExt::try_lock_exclusive(&file) {
        Ok(()) => {
            let _ = fs2::FileExt::unlock(&file);
            false
        }
        Err(err) if err.kind() == io::ErrorKind::WouldBlock => true,
        Err(_) => true,
    }
}

/// Inspect lightweight turn-state metadata without reading any large body blobs
/// (`history_item_chunks`). Returns `Err(InvalidData)` if a session has an
/// oversized or unrecognized/malformed turn metadata payload so the caller can
/// safely stop at that session and skip it without affecting other sessions.
fn has_unfinished_turn(conn: &Connection, thread: &str) -> io::Result<bool> {
    let pending_legacy: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM history_legacy_imports WHERE thread=?1)",
            params![thread],
            |row| row.get(0),
        )
        .map_err(sql_error)?;
    if pending_legacy {
        return Ok(true);
    }

    let latest_meta_len: Option<i64> = conn
        .query_row(
            "SELECT LENGTH(payload) FROM history_turn_projection WHERE thread=?1 ORDER BY ordinal DESC LIMIT 1",
            params![thread],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error)?;
    let Some(meta_len) = latest_meta_len else {
        return Ok(false);
    };
    if meta_len > MAX_TURN_META_PAYLOAD_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "turn metadata payload for thread {thread} exceeds safety cap ({meta_len} bytes)"
            ),
        ));
    }

    let latest_payload: Option<String> = conn
        .query_row(
            "SELECT payload FROM history_turn_projection WHERE thread=?1 ORDER BY ordinal DESC LIMIT 1",
            params![thread],
            |row| row.get(0),
        )
        .optional()
        .map_err(sql_error)?;
    let Some(payload) = latest_payload else {
        return Ok(false);
    };
    let value = serde_json::from_str::<serde_json::Value>(&payload).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unrecognized turn metadata JSON for thread {thread}: {err}"),
        )
    })?;
    let Some(obj) = value.as_object() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected non-object turn metadata format for thread {thread}"),
        ));
    };
    let has_known_turn_fields = obj.contains_key("turnStatus")
        || obj.contains_key("turnStatuses")
        || obj.contains_key("turnStartedAtMs")
        || obj.contains_key("turnFinishedAtMs")
        || obj.contains_key("turnDurationMs")
        || obj.contains_key("turnFinalMessage")
        || obj.contains_key("projectionMetadataVersion")
        || obj.contains_key("fileChanges")
        || obj.contains_key("messageTurn")
        || obj.contains_key("turnCwds")
        || obj.contains_key("id")
        || obj.contains_key("status")
        || obj.contains_key("startedAtMs")
        || obj.contains_key("finishedAtMs");
    if !obj.is_empty() && !has_known_turn_fields {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown turn metadata schema for thread {thread}"),
        ));
    }
    if let Some(status) = obj.get("status").and_then(|v| v.as_str()) {
        let lower = status.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "running" | "in_progress" | "inprogress" | "pending" | "waiting" | "queued"
        ) {
            return Ok(true);
        }
    }
    if obj.get("startedAtMs").is_some()
        && obj.get("finishedAtMs").is_none()
        && obj.get("status").and_then(|v| v.as_str()).is_none()
    {
        return Ok(true);
    }
    let statuses = obj
        .get("turnStatus")
        .or_else(|| obj.get("turnStatuses"))
        .and_then(|v| v.as_object());
    if let Some(statuses) = statuses {
        for status in statuses.values().filter_map(|v| v.as_str()) {
            let lower = status.to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "running" | "in_progress" | "inprogress" | "pending" | "waiting" | "queued"
            ) {
                return Ok(true);
            }
        }
    }
    if let Some(started) = obj.get("turnStartedAtMs").and_then(|v| v.as_object()) {
        let finished = obj.get("turnFinishedAtMs").and_then(|v| v.as_object());
        for turn_id in started.keys() {
            let has_finished = finished.is_some_and(|map| map.contains_key(turn_id));
            let has_terminal_status = statuses
                .and_then(|map| map.get(turn_id))
                .and_then(|v| v.as_str())
                .is_some_and(|s| {
                    matches!(
                        s.to_ascii_lowercase().as_str(),
                        "completed" | "failed" | "interrupted" | "cancelled" | "aborted" | "error"
                    )
                });
            if !has_finished && !has_terminal_status {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn rollout_mtime_ms(path: &Path) -> Option<i64> {
    let resolved = crate::store::compression::resolve(path).ok()?;
    let meta = std::fs::metadata(resolved).ok()?;
    let modified = meta.modified().ok()?;
    modified
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
}

struct ResidentCandidate {
    thread: String,
    chunk_bytes: u64,
    effective_last_access_ms: i64,
    protected: bool,
}

/// Evict heavy derivable projection rows for the coldest unprotected sessions
/// until resident volume is within `policy` budgets.
///
/// Retains `page_threads_v2`, `page_epochs_v1`, `history_thread_access`, and
/// `thread-metadata.sqlite3` intact. When a user later opens, paginates, or
/// jumps to an evicted thread, `TurnIndexDb::import_if_missing` transparently
/// rebuilds its projection from the source rollout JSONL/`.zst` through Phase 1
/// pre-write trimming.
pub fn evict_cold_threads(
    db_path: &Path,
    policy: &ColdEvictionPolicy,
    cancelled: &AtomicBool,
) -> io::Result<ColdEvictionReport> {
    let mut report = ColdEvictionReport::default();
    if cancelled.load(Ordering::Acquire) {
        report.cancelled = true;
        return Ok(report);
    }
    if !db_path.exists() {
        return Ok(report);
    }

    let mut db = TurnIndexDb::open(&db_path.to_string_lossy())?;
    flush_recent_access_to_db(&db.conn, db_path)?;

    let now_ms = policy.now_ms.unwrap_or_else(now_epoch_ms);
    let min_cold_age_ms = policy.min_cold_age.as_millis().min(i64::MAX as u128) as i64;
    let cold_cutoff_ms = now_ms.saturating_sub(min_cold_age_ms);
    let pinned_threads = load_pinned_threads(policy.metadata_db_path.as_deref());

    let has_access_table = table_exists(&db.conn, "history_thread_access")?;
    let resident_ids: Vec<String> = {
        let mut stmt = db
            .conn
            .prepare(
                "SELECT thread FROM history_projection_state
                 UNION
                 SELECT DISTINCT thread FROM history_item_chunks",
            )
            .map_err(sql_error)?;
        let ids = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_error)?;
        ids
    };

    if resident_ids.is_empty() {
        return Ok(report);
    }

    let mut chunk_bytes_by_thread: HashMap<String, u64> = HashMap::new();
    {
        let mut stmt = db
            .conn
            .prepare("SELECT thread, COALESCE(SUM(LENGTH(payload)), 0) FROM history_item_chunks GROUP BY thread")
            .map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(sql_error)?;
        for row in rows {
            let (thread, bytes) = row.map_err(sql_error)?;
            chunk_bytes_by_thread.insert(thread, bytes.max(0) as u64);
        }
    }

    let mut path_by_thread: HashMap<String, String> = HashMap::new();
    {
        let mut stmt = db
            .conn
            .prepare("SELECT id, path FROM page_threads_v2")
            .map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(sql_error)?;
        for row in rows {
            let (id, path) = row.map_err(sql_error)?;
            path_by_thread.insert(id, path);
        }
    }

    let mut access_by_thread: HashMap<String, i64> = HashMap::new();
    if has_access_table {
        let mut stmt = db
            .conn
            .prepare("SELECT thread, last_access_ms FROM history_thread_access")
            .map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(sql_error)?;
        for row in rows {
            let (thread, ts) = row.map_err(sql_error)?;
            access_by_thread.insert(thread, ts);
        }
    }

    let mut candidates = Vec::with_capacity(resident_ids.len());
    let mut total_chunk_bytes = 0u64;

    for thread in resident_ids {
        let chunk_bytes = chunk_bytes_by_thread.get(&thread).copied().unwrap_or(0);
        total_chunk_bytes = total_chunk_bytes.saturating_add(chunk_bytes);

        let rollout_path = path_by_thread.get(&thread).map(PathBuf::from);
        let source_exists = rollout_path
            .as_deref()
            .is_some_and(|p| crate::store::compression::resolve(p).is_ok());
        let file_mtime = rollout_path.as_deref().and_then(rollout_mtime_ms);
        let recorded_access = access_by_thread.get(&thread).copied();
        let effective_last_access_ms = match (recorded_access, file_mtime) {
            (Some(a), Some(b)) => a.max(b),
            (Some(a), None) => a,
            (None, Some(b)) => b,
            (None, None) => now_ms,
        };

        let explicit_protected = policy.protected_threads.contains(&thread);
        let pinned = pinned_threads.contains(&thread);
        let live_locked = rollout_path
            .as_deref()
            .is_some_and(is_rollout_writer_locked);
        let unfinished = match has_unfinished_turn(&db.conn, &thread) {
            Ok(flag) => flag,
            Err(err) => {
                // Safe per-session stop: log and skip this thread without touching
                // its rows or disrupting healthy sessions.
                eprintln!(
                    "[thread-index-maintenance] skipping thread {thread} during eviction planning due to unrecognized/malformed record: {err}"
                );
                report.errored_skipped += 1;
                report.skipped_error_threads.push(thread.clone());
                candidates.push(ResidentCandidate {
                    thread,
                    chunk_bytes,
                    effective_last_access_ms,
                    protected: true,
                });
                continue;
            }
        };
        let too_recent = effective_last_access_ms > cold_cutoff_ms;

        // Zero-data-loss guard: never evict a thread if its backing rollout file
        // cannot be resolved on disk.
        let protected = explicit_protected
            || pinned
            || live_locked
            || unfinished
            || too_recent
            || !source_exists;

        candidates.push(ResidentCandidate {
            thread,
            chunk_bytes,
            effective_last_access_ms,
            protected,
        });
    }

    report.resident_threads_before = candidates.len();
    report.resident_chunks_bytes_before = total_chunk_bytes;
    report.resident_threads_after = candidates.len();
    report.resident_chunks_bytes_after = total_chunk_bytes;

    if candidates.len() <= policy.max_resident_threads
        && total_chunk_bytes <= policy.max_chunks_bytes
    {
        return Ok(report);
    }

    // Protect the top `min_hot_threads` most recently accessed threads regardless
    // of age.
    if policy.min_hot_threads > 0 {
        let mut by_hottest: Vec<usize> = (0..candidates.len()).collect();
        by_hottest.sort_by(|&a, &b| {
            candidates[b]
                .effective_last_access_ms
                .cmp(&candidates[a].effective_last_access_ms)
                .then_with(|| candidates[a].thread.cmp(&candidates[b].thread))
        });
        for idx in by_hottest.into_iter().take(policy.min_hot_threads) {
            candidates[idx].protected = true;
        }
    }

    let mut evictable = Vec::new();
    for candidate in candidates {
        if candidate.protected {
            report.protected_skipped += 1;
        } else {
            evictable.push(candidate);
        }
    }

    // Coldest first; break ties by reclaiming larger chunk footprints first.
    evictable.sort_by(|a, b| {
        a.effective_last_access_ms
            .cmp(&b.effective_last_access_ms)
            .then_with(|| b.chunk_bytes.cmp(&a.chunk_bytes))
            .then_with(|| a.thread.cmp(&b.thread))
    });

    let rows_per_batch = policy
        .evict_rows_per_batch
        .clamp(1, MAX_EVICT_ROWS_PER_BATCH);

    let mut remaining_threads = report.resident_threads_before;
    let mut remaining_bytes = report.resident_chunks_bytes_before;

    for candidate in evictable {
        if remaining_threads <= policy.max_resident_threads
            && remaining_bytes <= policy.max_chunks_bytes
        {
            break;
        }
        if cancelled.load(Ordering::Acquire) {
            report.cancelled = true;
            break;
        }
        match evict_single_thread_projection_batched(
            &mut db,
            &candidate.thread,
            rows_per_batch,
            policy,
            cancelled,
            &mut report,
        ) {
            Ok(EvictThreadOutcome::Evicted) => {
                remaining_threads = remaining_threads.saturating_sub(1);
                remaining_bytes = remaining_bytes.saturating_sub(candidate.chunk_bytes);
                report.evicted_chunks_bytes = report
                    .evicted_chunks_bytes
                    .saturating_add(candidate.chunk_bytes);
                report.evicted_threads.push(candidate.thread);
            }
            Ok(EvictThreadOutcome::YieldedBusy) => {
                break;
            }
            Ok(EvictThreadOutcome::Cancelled) => {
                report.cancelled = true;
                break;
            }
            Err(err) => {
                // Isolate unexpected per-session errors without harming other threads.
                eprintln!(
                    "[thread-index-maintenance] skipping thread {} during batched eviction: {err}",
                    candidate.thread
                );
                report.errored_skipped += 1;
                report.skipped_error_threads.push(candidate.thread);
            }
        }
    }

    report.resident_threads_after = remaining_threads;
    report.resident_chunks_bytes_after = remaining_bytes;
    Ok(report)
}

enum EvictThreadOutcome {
    Evicted,
    YieldedBusy,
    Cancelled,
}

/// Delete heavy derivable projection data for `thread` in bounded <= 32-row
/// micro-batch transactions, applying <= 10% duty-cycle backoff between batches.
///
/// Deletes `history_projection_state` in the very first micro-batch so an
/// interruption or concurrent reopen always triggers a clean full rebuild from
/// the source rollout rather than exposing partial chunks.
fn evict_single_thread_projection_batched(
    db: &mut TurnIndexDb,
    thread: &str,
    rows_per_batch: usize,
    policy: &ColdEvictionPolicy,
    cancelled: &AtomicBool,
    report: &mut ColdEvictionReport,
) -> io::Result<EvictThreadOutcome> {
    let tables = [
        // Must come first for crash safety: absence triggers full rebuild on reopen.
        "history_projection_state",
        "history_item_chunks",
        "history_items",
        "history_turn_projection",
        "history_user_presentations",
        "history_presentation_backfill",
        "history_rollout_ordinals",
        "history_control_projection",
        "history_message_turns",
        "history_goal_projection",
        "history_side_task_state",
        "page_records_v2",
        "page_turns_v2",
    ];
    let limit = rows_per_batch.clamp(1, MAX_EVICT_ROWS_PER_BATCH) as i64;
    let mut deleted_any_for_thread = false;

    for table in tables {
        loop {
            if cancelled.load(Ordering::Acquire) {
                return Ok(EvictThreadOutcome::Cancelled);
            }
            let lease = match db.try_projection_lease() {
                Ok(lease) => lease,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(EvictThreadOutcome::YieldedBusy);
                }
                Err(err) => return Err(err),
            };
            let batch_started = Instant::now();
            let deleted: usize = TurnIndexDb::with_immediate_tx(&db.conn, |conn| {
                let sql = format!(
                    "DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE thread=?1 LIMIT ?2)"
                );
                let count = conn
                    .execute(&sql, params![thread, limit])
                    .map_err(sql_error)?;
                if count > 0 {
                    mark_vacuum_needed_conn(conn)?;
                }
                Ok(count)
            })?;
            let work_elapsed = batch_started.elapsed();
            drop(lease);

            if deleted == 0 {
                break;
            }
            deleted_any_for_thread = true;
            report.micro_batches_executed += 1;
            report.max_rows_deleted_in_batch = report.max_rows_deleted_in_batch.max(deleted);
            report.total_work_us = report
                .total_work_us
                .saturating_add(work_elapsed.as_micros().min(u64::MAX as u128) as u64);

            let backoff = duty_cycle_sleep_duration(
                work_elapsed,
                policy.duty_cycle_backoff_multiplier,
                policy.min_batch_sleep,
                policy.max_backoff_sleep,
            );
            if !backoff.is_zero() {
                let sleep_started = Instant::now();
                let completed = interruptible_sleep(backoff, cancelled, None);
                report.total_backoff_sleep_us = report.total_backoff_sleep_us.saturating_add(
                    sleep_started.elapsed().as_micros().min(u64::MAX as u128) as u64,
                );
                if !completed {
                    return Ok(EvictThreadOutcome::Cancelled);
                }
            }
            if (deleted as i64) < limit {
                break;
            }
        }
    }

    if deleted_any_for_thread {
        let _ = mark_vacuum_needed_conn(&db.conn);
    }
    Ok(EvictThreadOutcome::Evicted)
}

// ============================================================================
// Pillar 3: Background Idle Incremental Reclamation (PRAGMA incremental_vacuum)
// ============================================================================

#[derive(Debug, Clone)]
pub struct IncrementalVacuumPolicy {
    /// Pages to reclaim per `PRAGMA incremental_vacuum(N)` call (clamped to `1..=32`).
    pub pages_per_batch: u32,
    /// Maximum batches per maintenance pass.
    pub max_batches_per_run: usize,
    /// Minimum freelist page count before starting incremental reclamation.
    pub min_freelist_pages: u64,
    /// Minimum cooperative sleep between batches (interruptible by cancel/busy).
    pub batch_sleep: Duration,
    /// Backoff multiplier after each batch (`9` => <= 10% duty cycle: work `t`, sleep >= `9*t`).
    pub duty_cycle_backoff_multiplier: u32,
    /// Upper cap on a single duty-cycle backoff sleep.
    pub max_backoff_sleep: Duration,
    /// Only run incremental vacuum when a real deletion/eviction dirty marker is set.
    pub require_deletion_marker: bool,
    /// Minimum idle time since last pool activity on `db_path` before reclaiming.
    pub idle_grace: Duration,
    /// Short SQLite busy timeout so active readers/writers always win.
    pub busy_timeout: Duration,
    /// Whether to run `PRAGMA wal_checkpoint(TRUNCATE)` after reclaiming pages so
    /// on-disk DB + WAL bytes actually shrink.
    pub checkpoint_after_reclaim: bool,
}

impl Default for IncrementalVacuumPolicy {
    fn default() -> Self {
        Self {
            pages_per_batch: MAX_INCREMENTAL_VACUUM_PAGES_PER_BATCH,
            max_batches_per_run: 256,
            min_freelist_pages: 32,
            batch_sleep: Duration::from_millis(10),
            duty_cycle_backoff_multiplier: DEFAULT_DUTY_CYCLE_BACKOFF_MULTIPLIER,
            max_backoff_sleep: Duration::from_secs(2),
            require_deletion_marker: true,
            idle_grace: Duration::from_secs(5),
            busy_timeout: Duration::from_millis(50),
            checkpoint_after_reclaim: true,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IncrementalVacuumReport {
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub before_freelist_pages: u64,
    pub after_freelist_pages: u64,
    pub before_page_count: u64,
    pub after_page_count: u64,
    pub page_size: u64,
    pub effective_pages_per_batch: u32,
    pub batches_executed: usize,
    pub pages_reclaimed: u64,
    pub total_work_us: u64,
    pub total_backoff_sleep_us: u64,
    pub checkpointed: bool,
    pub skipped_not_incremental: bool,
    pub skipped_no_deletion: bool,
    pub skipped_below_threshold: bool,
    pub yielded_busy: bool,
    pub cancelled: bool,
}

fn is_db_busy(
    db_path: &Path,
    busy_signal: Option<&AtomicBool>,
    idle_grace: Duration,
) -> io::Result<bool> {
    if busy_signal.is_some_and(|sig| sig.load(Ordering::Acquire)) {
        return Ok(true);
    }
    if pooled_active_count(db_path)? > 0 {
        return Ok(true);
    }
    if !idle_grace.is_zero() {
        if let Some(last_ms) = pooled_last_activity_ms(db_path)? {
            let elapsed_ms = now_epoch_ms().saturating_sub(last_ms).max(0) as u64;
            if elapsed_ms < idle_grace.as_millis().min(u64::MAX as u128) as u64 {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn interruptible_sleep(
    duration: Duration,
    cancelled: &AtomicBool,
    busy_signal: Option<&AtomicBool>,
) -> bool {
    if duration.is_zero() {
        return !cancelled.load(Ordering::Acquire)
            && !busy_signal.is_some_and(|sig| sig.load(Ordering::Acquire));
    }
    let deadline = Instant::now() + duration;
    loop {
        if cancelled.load(Ordering::Acquire)
            || busy_signal.is_some_and(|sig| sig.load(Ordering::Acquire))
        {
            return false;
        }
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return true;
        };
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

fn is_sqlite_busy_err(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(code, _)
            if matches!(
                code.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            )
    )
}

/// Reclaim freelist pages in bounded `PRAGMA incremental_vacuum(N)` batches
/// during idle windows, yielding immediately on cancellation or active traffic.
/// Never invokes full `VACUUM`.
pub fn run_incremental_vacuum(
    db_path: &Path,
    policy: &IncrementalVacuumPolicy,
    cancelled: &AtomicBool,
    busy_signal: Option<&AtomicBool>,
) -> io::Result<IncrementalVacuumReport> {
    let mut report = IncrementalVacuumReport::default();
    if !db_path.exists() {
        return Ok(report);
    }
    if cancelled.load(Ordering::Acquire) {
        report.cancelled = true;
        return Ok(report);
    }
    if is_db_busy(db_path, busy_signal, policy.idle_grace)? {
        report.yielded_busy = true;
        return Ok(report);
    }

    let auto_vacuum = query_auto_vacuum(db_path)?;
    if auto_vacuum != AUTO_VACUUM_INCREMENTAL {
        report.skipped_not_incremental = true;
        return Ok(report);
    }

    report.before_bytes = sqlite_bundle_bytes(db_path);
    let (before_freelist, before_pages, page_size) = query_freelist_and_pages(db_path)?;
    report.before_freelist_pages = before_freelist.max(0) as u64;
    report.after_freelist_pages = report.before_freelist_pages;
    report.before_page_count = before_pages.max(0) as u64;
    report.after_page_count = report.before_page_count;
    report.page_size = page_size.max(0) as u64;
    report.after_bytes = report.before_bytes;

    if policy.require_deletion_marker && !is_vacuum_needed(db_path)? {
        report.skipped_no_deletion = true;
        return Ok(report);
    }

    if report.before_freelist_pages == 0 {
        // Nothing left to reclaim; reset dirty marker quietly if set.
        if policy.require_deletion_marker {
            if let Ok(lock_file) = TurnIndexDb::open_lock_file(db_path) {
                if fs2::FileExt::try_lock_exclusive(&lock_file).is_ok() {
                    let _lease = ProjectionLease(lock_file);
                    if let Ok(conn) = Connection::open(db_path) {
                        let _ = conn.busy_timeout(policy.busy_timeout);
                        let _ = clear_vacuum_needed_conn(&conn);
                    }
                }
            }
        }
        report.skipped_below_threshold = true;
        return Ok(report);
    }

    if report.before_freelist_pages < policy.min_freelist_pages {
        report.skipped_below_threshold = true;
        return Ok(report);
    }

    let pages_per_batch = policy
        .pages_per_batch
        .clamp(1, MAX_INCREMENTAL_VACUUM_PAGES_PER_BATCH);
    report.effective_pages_per_batch = pages_per_batch;
    let pragma_sql = format!("PRAGMA incremental_vacuum({pages_per_batch});");
    let mut last_freelist = report.before_freelist_pages;

    for batch_idx in 0..policy.max_batches_per_run {
        if cancelled.load(Ordering::Acquire) {
            report.cancelled = true;
            break;
        }
        if is_db_busy(db_path, busy_signal, policy.idle_grace)? {
            report.yielded_busy = true;
            break;
        }

        let lock_file = TurnIndexDb::open_lock_file(db_path)?;
        match fs2::FileExt::try_lock_exclusive(&lock_file) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                report.yielded_busy = true;
                break;
            }
            Err(err) => return Err(err),
        }
        let lease = ProjectionLease(lock_file);

        let batch_started = Instant::now();
        let conn = Connection::open(db_path).map_err(sql_error)?;
        conn.busy_timeout(policy.busy_timeout).map_err(sql_error)?;
        // IMPORTANT: PRAGMA incremental_vacuum(N) yields one step per freed page;
        // stepping the prepared statement to SQLITE_DONE reclaims up to N pages,
        // whereas execute_batch/single-step would only reclaim 1 page per call.
        let step_result: Result<(), rusqlite::Error> = (|| {
            let mut stmt = conn.prepare(&pragma_sql)?;
            let mut rows = stmt.query([])?;
            while rows.next()?.is_some() {}
            Ok(())
        })();
        match step_result {
            Ok(()) => {}
            Err(err) if is_sqlite_busy_err(&err) => {
                drop(conn);
                drop(lease);
                report.yielded_busy = true;
                break;
            }
            Err(err) => return Err(sql_error(err)),
        }

        let current_freelist: u64 = conn
            .pragma_query_value(None, "freelist_count", |row| row.get::<_, i64>(0))
            .map_err(sql_error)?
            .max(0) as u64;
        if current_freelist == 0 && policy.require_deletion_marker {
            let _ = clear_vacuum_needed_conn(&conn);
        }
        let work_elapsed = batch_started.elapsed();
        drop(conn);
        drop(lease);

        report.batches_executed += 1;
        report.total_work_us = report
            .total_work_us
            .saturating_add(work_elapsed.as_micros().min(u64::MAX as u128) as u64);
        let freed_now = last_freelist.saturating_sub(current_freelist);
        report.pages_reclaimed = report.pages_reclaimed.saturating_add(freed_now);
        last_freelist = current_freelist;

        if current_freelist == 0 {
            break;
        }
        if freed_now == 0 {
            // Remaining freelist pages are currently pinned (e.g., active snapshot).
            report.yielded_busy = true;
            break;
        }
        if batch_idx + 1 < policy.max_batches_per_run {
            let backoff = duty_cycle_sleep_duration(
                work_elapsed,
                policy.duty_cycle_backoff_multiplier,
                policy.batch_sleep,
                policy.max_backoff_sleep,
            );
            let sleep_started = Instant::now();
            let completed = interruptible_sleep(backoff, cancelled, busy_signal);
            report.total_backoff_sleep_us = report
                .total_backoff_sleep_us
                .saturating_add(sleep_started.elapsed().as_micros().min(u64::MAX as u128) as u64);
            if !completed {
                if cancelled.load(Ordering::Acquire) {
                    report.cancelled = true;
                } else {
                    report.yielded_busy = true;
                }
                break;
            }
        }
    }

    if policy.checkpoint_after_reclaim
        && report.batches_executed > 0
        && !cancelled.load(Ordering::Acquire)
        && !is_db_busy(db_path, busy_signal, policy.idle_grace)?
    {
        let lock_file = TurnIndexDb::open_lock_file(db_path)?;
        if fs2::FileExt::try_lock_exclusive(&lock_file).is_ok() {
            let _lease = ProjectionLease(lock_file);
            // Evict idle pooled handles so no stale WAL read-mark prevents truncation.
            let _ = evict_all_pooled();
            let conn = Connection::open(db_path).map_err(sql_error)?;
            conn.busy_timeout(policy.busy_timeout).map_err(sql_error)?;
            if let Ok((busy, _log, _checkpointed)) =
                conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })
            {
                report.checkpointed = busy == 0;
            }
            drop(conn);
        }
    }

    let (after_freelist, after_pages, _) = query_freelist_and_pages(db_path)?;
    report.after_freelist_pages = after_freelist.max(0) as u64;
    report.after_page_count = after_pages.max(0) as u64;
    report.after_bytes = sqlite_bundle_bytes(db_path);
    Ok(report)
}

// ============================================================================
// Orchestrated Maintenance Pass (Shadow Migration -> Cold LRU -> Idle Vacuum)
// ============================================================================

#[derive(Debug, Clone, Default)]
pub struct IndexMaintenancePolicy {
    pub shadow: ShadowMigrationPolicy,
    pub cold_eviction: ColdEvictionPolicy,
    pub incremental_vacuum: IncrementalVacuumPolicy,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexMaintenanceReport {
    pub shadow: ShadowMigrationReport,
    pub cold_eviction: ColdEvictionReport,
    pub incremental_vacuum: IncrementalVacuumReport,
}

pub fn run_index_maintenance(
    db_path: &Path,
    policy: &IndexMaintenancePolicy,
    cancelled: &AtomicBool,
    busy_signal: Option<&AtomicBool>,
) -> io::Result<IndexMaintenanceReport> {
    let shadow = migrate_to_incremental_shadow(db_path, &policy.shadow, cancelled)?;
    let cold_eviction = if cancelled.load(Ordering::Acquire) {
        ColdEvictionReport {
            cancelled: true,
            ..Default::default()
        }
    } else {
        evict_cold_threads(db_path, &policy.cold_eviction, cancelled)?
    };
    let incremental_vacuum = if cancelled.load(Ordering::Acquire) {
        IncrementalVacuumReport {
            cancelled: true,
            ..Default::default()
        }
    } else {
        run_incremental_vacuum(db_path, &policy.incremental_vacuum, cancelled, busy_signal)?
    };
    Ok(IndexMaintenanceReport {
        shadow,
        cold_eviction,
        incremental_vacuum,
    })
}
