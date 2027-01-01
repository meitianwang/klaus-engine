//! Durable, keyed transcript projection. Rollout byte positions are recovery
//! checkpoints; page readers consume committed turn and item payloads.
mod load;
pub mod maintenance;
mod pipeline;
mod presentation;
mod projection;
#[cfg(test)]
mod revision_tests;
mod scan;
#[cfg(test)]
mod tests;

use crate::runtime_values::RuntimeString;
use crate::schemas::message::{CompactBoundaryMessage, Message};
use crate::schemas::rollout::RolloutItem;
use crate::store::rollout::parse_rollout_line;
use crate::store::thread_history::{project_thread_history, ThreadHistory};
use rusqlite::{params, Connection, OptionalExtension};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

/// The same refusal budget used by the message-page facade.
pub const MAX_ITEMS_PAGE_BYTES: u64 = 16 * 1024 * 1024;
const CURRENT_SCHEMA_VERSION: i64 = 10;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnShell {
    pub id: String,
    pub ord: i64,
    pub ordinal: i64,
    pub byte_offset: i64,
    pub byte_len: i64,
    pub status: Option<String>,
    pub started_at_ms: Option<i64>,
    pub finished_at_ms: Option<i64>,
    pub duration_ms: Option<i64>,
    pub error: Option<String>,
    pub error_kind: Option<String>,
    pub final_message_id: Option<String>,
    pub cancelled_tools: Vec<String>,
    pub first_user_item_id: Option<String>,
    pub final_agent_item_id: Option<String>,
    pub items_view: String,
    pub updated_at_ordinal: i64,
}
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PageEnvelope {
    pub order: String,
    pub limit: usize,
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub backwards_cursor: Option<String>,
}
#[derive(Debug, Clone)]
pub struct ThreadPageSnapshot {
    pub history: ThreadHistory,
    /// Display dependencies for returned users, outside raw item pagination.
    pub presentation_records: Vec<crate::runtime_values::RuntimeJson>,
    pub page: PageEnvelope,
    pub shells: Vec<TurnShell>,
    pub file_changes: crate::engine::session::SessionFileChanges,
    /// Opaque revision of the projected item payloads, taken inside the same
    /// read snapshot as the page rows. `None` means the store cannot prove the
    /// revision covers this thread's items (legacy row without a token); readers
    /// must treat that as "no reuse evidence", never as an error.
    pub items_revision: Option<String>,
}

/// The head of one thread's durable history: inclusive backwards cursors plus
/// the opaque item revision covering them. Served from indexed bookkeeping, so
/// a resume-time freshness check costs no item payload decoding.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ThreadHistoryHead {
    pub turns_backwards_cursor: Option<String>,
    pub items_backwards_cursor: Option<String>,
    /// Only present when the projection recorded a token for the checkpoint
    /// it currently sits at. A token is valid only while the stored offset
    /// equals the token's own offset; a writer that advances the checkpoint
    /// without publishing a new token leaves the pair inconsistent and reads
    /// report `None`.
    pub items_revision: Option<String>,
}

/// Controls shared by turn and message windows. Ascending cursors are inclusive;
/// descending cursors name the first row excluded from the older page.
#[derive(Debug, Clone, Copy)]
pub struct MessageWindow<'a> {
    pub cursor: Option<&'a str>,
    pub limit: usize,
    pub desc: bool,
}

pub struct TurnIndexDb {
    path: std::path::PathBuf,
    file_id: Option<IndexFileIdentity>,
    conn: Connection,
    // Serialize materializers and explicit compatibility imports. Ordinary
    // page readers use SQLite snapshots without taking this writer lease.
    _lock: std::fs::File,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IndexFileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(windows)]
    volume_serial_number: u32,
    #[cfg(windows)]
    file_index: u64,
    #[cfg(not(any(unix, windows)))]
    len: u64,
    #[cfg(not(any(unix, windows)))]
    modified: Option<std::time::SystemTime>,
}

struct ProjectionLease(std::fs::File);
impl Drop for ProjectionLease {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.0);
    }
}

#[derive(Debug)]
struct CorruptIndexFileError(String);

impl std::fmt::Display for CorruptIndexFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CorruptIndexFileError {}

fn corrupt_index_error(message: impl Into<String>) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        CorruptIndexFileError(message.into()),
    )
}

#[derive(Debug)]
struct Record {
    turn: String,
    message_id: Option<String>,
}

static INDEX_POOL: super::sqlite::Pool<TurnIndexDb> = super::sqlite::Pool::new(|db| {
    db.conn
        .path()
        .filter(|path| !path.is_empty())
        .map(|_| &db.conn)
});

pub(super) fn close_pooled_under(dir: &Path) -> io::Result<()> {
    INDEX_POOL.close_under(dir)
}

pub(crate) fn evict_all_pooled() -> io::Result<super::sqlite::EvictAllReport> {
    INDEX_POOL.evict_all()
}

pub(super) fn evict_and_quiesce_pooled(
    path: &Path,
    timeout: std::time::Duration,
) -> io::Result<(
    super::sqlite::PoolQuiesceGuard<TurnIndexDb>,
    super::sqlite::EvictAllReport,
)> {
    INDEX_POOL.evict_all_and_quiesce(path, timeout)
}

pub(crate) fn pooled_active_count(path: &Path) -> io::Result<usize> {
    INDEX_POOL.active_count(path)
}

pub(crate) fn pooled_idle_count(path: &Path) -> io::Result<usize> {
    INDEX_POOL.idle_count_for_path(path)
}

pub(crate) fn pooled_last_activity_ms(path: &Path) -> io::Result<Option<i64>> {
    INDEX_POOL.last_activity_ms(path)
}

#[cfg(test)]
pub(super) fn idle_pooled_under(dir: &Path) -> io::Result<usize> {
    INDEX_POOL.idle_count_under(dir)
}

impl TurnIndexDb {
    pub(super) fn pooled(path: &str) -> io::Result<super::sqlite::Lease<Self>> {
        INDEX_POOL.checkout(Path::new(path), || Self::open(path))
    }

    pub fn open(path: &str) -> io::Result<Self> {
        let db_path = std::path::PathBuf::from(path);
        if let Some(parent) = db_path.parent() {
            if !parent.as_os_str().is_empty() {
                crate::fs::private_permissions::create_private_dir_all(parent)?;
            }
        }
        let lock = Self::open_lock_file(&db_path)?;
        let observed_id = index_file_identity(&db_path).ok().flatten();
        let (conn, file_id) = match Self::open_connection(&db_path, false) {
            Ok(opened) => opened,
            Err(error) if is_sqlite_corruption_error(&error) => {
                Self::quarantine_and_reopen_locked(&db_path, observed_id)?
            }
            Err(error) => return Err(error),
        };
        Ok(Self {
            path: db_path,
            file_id,
            conn,
            _lock: lock,
        })
    }

    fn open_lock_file(db_path: &Path) -> io::Result<std::fs::File> {
        let mut lock_path = db_path.as_os_str().to_os_string();
        lock_path.push(".lock");
        crate::fs::private_permissions::private_std_open_options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
    }

    fn open_connection(
        db_path: &Path,
        holds_exclusive_lock: bool,
    ) -> io::Result<(Connection, Option<IndexFileIdentity>)> {
        maintenance::recover_interrupted_shadow_if_needed(db_path, holds_exclusive_lock)?;
        if !super::sqlite::has_valid_header(db_path)? {
            return Err(corrupt_index_error(
                "invalid sqlite database header in thread index",
            ));
        }
        let is_empty_new = match std::fs::metadata(db_path) {
            Ok(meta) => meta.len() == 0,
            Err(err) if err.kind() == io::ErrorKind::NotFound => true,
            Err(err) => return Err(err),
        };
        let created = crate::fs::private_permissions::prepare_private_sqlite_file(db_path)?;
        let conn = Connection::open(db_path).map_err(sql_error)?;
        conn.busy_timeout(std::time::Duration::from_millis(3000))
            .map_err(sql_error)?;
        if is_empty_new {
            // Enable incremental auto-vacuum before WAL setup initializes page 1
            // so newly created indexes can reclaim freelist pages without VACUUM.
            conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")
                .map_err(sql_error)?;
        }
        crate::store::sqlite::configure_journal(&conn).map_err(sql_error)?;
        let mut version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(sql_error)?;
        if !(0..=CURRENT_SCHEMA_VERSION).contains(&version) {
            return Err(corrupt_index_error(format!(
                "corrupt or unsupported thread index schema version {version}"
            )));
        }
        if version < CURRENT_SCHEMA_VERSION {
            // Established readers skip schema upgrades without taking any lock.
            // When an upgrade is needed, serialize on the writer lease and re-read
            // `user_version` so concurrent readers wait cleanly instead of racing
            // into `BEGIN IMMEDIATE` and hitting `SQLITE_BUSY`.
            let _lease = if holds_exclusive_lock {
                None
            } else {
                let lease_file = Self::open_lock_file(db_path)?;
                fs2::FileExt::lock_exclusive(&lease_file)?;
                version = conn
                    .pragma_query_value(None, "user_version", |row| row.get(0))
                    .map_err(sql_error)?;
                if !(0..=CURRENT_SCHEMA_VERSION).contains(&version) {
                    return Err(corrupt_index_error(format!(
                        "corrupt or unsupported thread index schema version {version}"
                    )));
                }
                Some(ProjectionLease(lease_file))
            };
            if version < CURRENT_SCHEMA_VERSION {
                Self::upgrade_schema(&conn, version)?;
            }
        }
        let core_tables: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('page_threads_v2','history_projection_state','history_turn_projection','history_items')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        if core_tables != 4 {
            return Err(corrupt_index_error(
                "thread index header claims current schema without required tables",
            ));
        }
        crate::fs::private_permissions::tighten_sqlite_files(db_path, created)?;
        let file_id = index_file_identity(db_path)?;
        Ok((conn, file_id))
    }

    fn quarantine_and_reopen_locked(
        db_path: &Path,
        observed_id: Option<IndexFileIdentity>,
    ) -> io::Result<(Connection, Option<IndexFileIdentity>)> {
        let lease_file = Self::open_lock_file(db_path)?;
        fs2::FileExt::lock_exclusive(&lease_file)?;
        let _lease = ProjectionLease(lease_file);

        let current_id = index_file_identity(db_path)?;
        if observed_id.is_none() || current_id != observed_id {
            match Self::open_connection(db_path, true) {
                Ok(opened) => return Ok(opened),
                Err(error) if !is_sqlite_corruption_error(&error) => return Err(error),
                Err(_) => {}
            }
        }

        INDEX_POOL.evict(db_path)?;
        Self::quarantine_index_files(db_path)?;
        tracing::warn!(
            path = %db_path.display(),
            "quarantined corrupt thread index database and created a fresh index"
        );
        Self::open_connection(db_path, true)
    }

    fn quarantine_index_files(db_path: &Path) -> io::Result<()> {
        let sidecar = |suffix: &str| -> std::path::PathBuf {
            let mut os = db_path.as_os_str().to_os_string();
            os.push(suffix);
            std::path::PathBuf::from(os)
        };
        for backup_suffix in [
            ".corrupt",
            ".corrupt-wal",
            ".corrupt-shm",
            ".corrupt-journal",
        ] {
            match std::fs::remove_file(sidecar(backup_suffix)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        for (src_suffix, dst_suffix) in [
            ("", ".corrupt"),
            ("-wal", ".corrupt-wal"),
            ("-shm", ".corrupt-shm"),
            ("-journal", ".corrupt-journal"),
        ] {
            let src = if src_suffix.is_empty() {
                db_path.to_path_buf()
            } else {
                sidecar(src_suffix)
            };
            match std::fs::rename(&src, sidecar(dst_suffix)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn recover_from_corruption(&mut self) -> io::Result<()> {
        let observed_id = self.file_id;
        self.conn = Connection::open_in_memory().map_err(sql_error)?;
        let (conn, file_id) = Self::quarantine_and_reopen_locked(&self.path, observed_id)?;
        self.conn = conn;
        self.file_id = file_id;
        Ok(())
    }

    pub(crate) fn with_corruption_recovery<T>(
        &mut self,
        mut op: impl FnMut(&mut Self) -> io::Result<T>,
    ) -> io::Result<T> {
        match op(self) {
            Ok(value) => Ok(value),
            Err(error) if is_sqlite_corruption_error(&error) => {
                self.recover_from_corruption()?;
                op(self)
            }
            Err(error) => Err(error),
        }
    }

    fn with_immediate_tx<T>(
        conn: &Connection,
        run: impl FnOnce(&Connection) -> io::Result<T>,
    ) -> io::Result<T> {
        conn.execute_batch("BEGIN IMMEDIATE").map_err(sql_error)?;
        match run(conn) {
            Ok(value) => match conn.execute_batch("COMMIT") {
                Ok(()) => Ok(value),
                Err(error) => {
                    let _ = conn.execute_batch("ROLLBACK");
                    Err(sql_error(error))
                }
            },
            Err(error) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    fn upgrade_schema(conn: &Connection, mut version: i64) -> io::Result<()> {
        if version < 4 {
            // Upgrade derived caches without changing the source rollout. Established
            // readers skip DDL so a live projection transaction cannot block opening.
            Self::with_immediate_tx(conn, |conn| {
                conn.execute_batch(
                    "CREATE TABLE IF NOT EXISTS page_epochs_v1 (thread TEXT PRIMARY KEY, epoch TEXT NOT NULL);
                     CREATE TABLE IF NOT EXISTS page_threads_v2 (
                        id TEXT PRIMARY KEY, path TEXT NOT NULL, indexed_len INTEGER NOT NULL,
                        stamp INTEGER NOT NULL, newline INTEGER NOT NULL,
                        record_count INTEGER NOT NULL, turn_count INTEGER NOT NULL
                     );
                     CREATE TABLE IF NOT EXISTS page_turns_v2 (
                        thread TEXT NOT NULL, id TEXT NOT NULL, offset INTEGER NOT NULL,
                        PRIMARY KEY(thread,id)
                     );
                     CREATE INDEX IF NOT EXISTS page_turn_order_v2 ON page_turns_v2(thread,offset);
                     CREATE TABLE IF NOT EXISTS page_records_v2 (
                        thread TEXT NOT NULL, offset INTEGER NOT NULL, len INTEGER NOT NULL,
                        position INTEGER NOT NULL, turn TEXT NOT NULL, kind TEXT NOT NULL,
                        message_id TEXT, message_type TEXT, tool TEXT, event TEXT, event_turn TEXT,
                        boundary INTEGER, retained INTEGER NOT NULL DEFAULT 1,
                        PRIMARY KEY(thread,offset)
                     );
                     CREATE INDEX IF NOT EXISTS page_record_turn_v2 ON page_records_v2(thread,turn,retained,offset);
                     CREATE INDEX IF NOT EXISTS page_record_message_v2 ON page_records_v2(thread,turn,message_id,retained);
                     CREATE INDEX IF NOT EXISTS page_record_position_v2 ON page_records_v2(thread,retained,position);
                     CREATE INDEX IF NOT EXISTS page_record_eventturn_v2 ON page_records_v2(thread,event_turn,retained);
                     CREATE INDEX IF NOT EXISTS page_record_output_v2 ON page_records_v2(thread,tool,event,retained,offset);",
                )
                .map_err(sql_error)?;
                projection::create_schema(conn)?;
                conn.pragma_update(None, "user_version", 4)
                    .map_err(sql_error)
            })?;
            version = 4;
        }
        if version < 5 {
            presentation::upgrade(conn)?;
            version = 5;
        }
        if version < 6 {
            Self::with_immediate_tx(conn, |conn| {
                conn.execute_batch(
                    "CREATE INDEX IF NOT EXISTS history_turn_order ON history_turn_projection(thread,ordinal);
                     PRAGMA user_version=6;",
                )
                .map_err(sql_error)
            })?;
            version = 6;
        }
        if version < 7 {
            let stale_threads: Vec<String> = conn
                .prepare("SELECT DISTINCT thread FROM page_turns_v2 WHERE id LIKE '%-preamble'")
                .map_err(sql_error)?
                .query_map([], |row| row.get(0))
                .map_err(sql_error)?
                .collect::<Result<_, _>>()
                .map_err(sql_error)?;
            Self::with_immediate_tx(conn, |conn| {
                conn.execute_batch(
                    "CREATE TABLE IF NOT EXISTS history_side_task_state (
                        thread TEXT PRIMARY KEY, prefix_open INTEGER NOT NULL
                     );",
                )
                .map_err(sql_error)?;
                for thread in &stale_threads {
                    for (table, key) in [
                        ("history_item_chunks", "thread"),
                        ("history_turn_projection", "thread"),
                        ("history_projection_state", "thread"),
                        ("history_rollout_ordinals", "thread"),
                        ("history_goal_projection", "thread"),
                        ("history_control_projection", "thread"),
                        ("history_message_turns", "thread"),
                        ("history_items", "thread"),
                        ("history_user_presentations", "thread"),
                        ("history_presentation_backfill", "thread"),
                        ("history_legacy_imports", "thread"),
                        ("page_records_v2", "thread"),
                        ("page_turns_v2", "thread"),
                        ("page_threads_v2", "id"),
                        ("page_epochs_v1", "thread"),
                    ] {
                        conn.execute(
                            &format!("DELETE FROM {table} WHERE {key}=?1"),
                            params![thread],
                        )
                        .map_err(sql_error)?;
                    }
                }
                conn.pragma_update(None, "user_version", 7)
                    .map_err(sql_error)
            })?;
            version = 7;
        }
        if version < 8 {
            // The revision token lives on the projection checkpoint row. Old rows
            // carry no token, so head reads report "unknown" until the next item
            // write publishes one — a conservative cache miss, never an error.
            let columns: Vec<String> = conn
                .prepare("PRAGMA table_info(history_projection_state)")
                .map_err(sql_error)?
                .query_map([], |row| row.get(1))
                .map_err(sql_error)?
                .collect::<Result<_, _>>()
                .map_err(sql_error)?;
            Self::with_immediate_tx(conn, |conn| {
                if !columns.iter().any(|name| name == "items_revision") {
                    conn.execute_batch(
                        "ALTER TABLE history_projection_state ADD COLUMN items_revision TEXT",
                    )
                    .map_err(sql_error)?;
                }
                if !columns.iter().any(|name| name == "items_revision_offset") {
                    conn.execute_batch(
                        "ALTER TABLE history_projection_state ADD COLUMN items_revision_offset INTEGER",
                    )
                    .map_err(sql_error)?;
                }
                conn.pragma_update(None, "user_version", 8)
                    .map_err(sql_error)
            })?;
            version = 8;
        }
        if version < 9 {
            // Pre-v9 control projections discarded turn directories. Expire
            // only the derived checkpoints so each rollout rebuilds on demand.
            let stale_threads: Vec<String> = conn
                .prepare(
                    r#"SELECT DISTINCT thread FROM history_control_projection
                       WHERE instr(payload, '"contextTurnId":') > 0
                         AND instr(payload, '"turnCwds":') = 0"#,
                )
                .map_err(sql_error)?
                .query_map([], |row| row.get(0))
                .map_err(sql_error)?
                .collect::<Result<_, _>>()
                .map_err(sql_error)?;
            Self::with_immediate_tx(conn, |conn| {
                for thread in &stale_threads {
                    conn.execute(
                        "DELETE FROM history_projection_state WHERE thread=?1",
                        params![thread],
                    )
                    .map_err(sql_error)?;
                }
                conn.pragma_update(None, "user_version", 9)
                    .map_err(sql_error)
            })?;
            version = 9;
        }
        if version < 10 {
            // Old large-row projections could treat an answer as a new turn.
            // Discover affected threads in a read pass outside `BEGIN IMMEDIATE`:
            // only threads whose total indexed rollout exceeds `MAX_ITEMS_PAGE_BYTES`
            // can contain an oversized record, and probing `page_record_boundary_tail_v3`
            // avoids a multi-gigabyte full-table scan of `page_records_v2`.
            let has_boundary_index: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='page_record_boundary_tail_v3')",
                    [],
                    |row| row.get(0),
                )
                .map_err(sql_error)?;
            let query = if has_boundary_index {
                "SELECT t.id
                 FROM page_threads_v2 t
                 WHERE t.indexed_len > ?1
                   AND EXISTS (
                     SELECT 1 FROM page_records_v2 r INDEXED BY page_record_boundary_tail_v3
                     WHERE r.thread = t.id AND r.retained = 1 AND r.boundary IS NOT NULL
                       AND r.message_type = 'user' AND r.len > ?1
                   )"
            } else {
                "SELECT DISTINCT thread FROM page_records_v2
                 WHERE retained = 1 AND message_type = 'user'
                   AND boundary IS NOT NULL AND len > ?1"
            };
            let stale_threads: Vec<String> = conn
                .prepare(query)
                .map_err(sql_error)?
                .query_map(params![MAX_ITEMS_PAGE_BYTES], |row| row.get(0))
                .map_err(sql_error)?
                .collect::<Result<_, _>>()
                .map_err(sql_error)?;
            Self::with_immediate_tx(conn, |conn| {
                for thread in &stale_threads {
                    conn.execute(
                        "DELETE FROM history_projection_state WHERE thread=?1",
                        params![thread],
                    )
                    .map_err(sql_error)?;
                }
                conn.pragma_update(None, "user_version", 10)
                    .map_err(sql_error)
            })?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn window(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
        cursor: Option<&str>,
        limit: usize,
        desc: bool,
        view: &str,
    ) -> io::Result<ThreadPageSnapshot> {
        if !matches!(view, "full" | "summary" | "notLoaded") {
            return Err(invalid_input("unknown itemsView"));
        }
        maintenance::record_thread_access(&self.path, thread);
        self.with_corruption_recovery(|db| {
            db.import_if_missing(thread, path, len, stamp)?;
            db.backfill_presentations(thread)?;
            db.read_snapshot(|db| db.window_snapshot(thread, cursor, limit, desc, view))
        })
    }
    fn window_snapshot(
        &self,
        thread: &str,
        cursor: Option<&str>,
        limit: usize,
        desc: bool,
        view: &str,
    ) -> io::Result<ThreadPageSnapshot> {
        let cursor = self.decode_cursor(thread, cursor)?;
        let (ids, start, mut page) = self.turn_window(thread, cursor.as_deref(), limit, desc)?;
        self.encode_page(thread, &mut page)?;
        let mut records = Vec::new();
        for turn in &ids {
            if view == "full" {
                records.extend(self.messages(thread, turn, None)?);
            }
            if view == "summary" {
                records.extend(self.summary_records(thread, turn)?);
            }
        }
        let (history, file_changes) = self.read_projection(thread, &ids, records, false)?;
        let presentation_records = if view == "summary" {
            self.presentation_records(thread, &history, false)?
        } else {
            Vec::new()
        };
        let mut shells = self.shells(thread, &ids, start, &history)?;
        for shell in &mut shells {
            shell.items_view = view.into();
        }
        Ok(ThreadPageSnapshot {
            history,
            presentation_records,
            page,
            shells,
            file_changes,
            items_revision: self.items_revision(thread)?,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn window_around_turn(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
        around_turn_id: &str,
        limit: usize,
        desc: bool,
        view: &str,
    ) -> io::Result<ThreadPageSnapshot> {
        if !matches!(view, "full" | "summary" | "notLoaded") {
            return Err(invalid_input("unknown itemsView"));
        }
        maintenance::record_thread_access(&self.path, thread);
        self.with_corruption_recovery(|db| {
            db.import_if_missing(thread, path, len, stamp)?;
            db.backfill_presentations(thread)?;
            db.read_snapshot(|db| {
                db.window_around_turn_snapshot(thread, around_turn_id, limit, desc, view)
            })
        })
    }
    fn window_around_turn_snapshot(
        &self,
        thread: &str,
        around_turn_id: &str,
        limit: usize,
        desc: bool,
        view: &str,
    ) -> io::Result<ThreadPageSnapshot> {
        let (ids, start, mut page) =
            self.turn_window_around(thread, around_turn_id, limit, desc)?;
        self.encode_page(thread, &mut page)?;
        let mut records = Vec::new();
        for turn in &ids {
            if view == "full" {
                records.extend(self.messages(thread, turn, None)?);
            }
            if view == "summary" {
                records.extend(self.summary_records(thread, turn)?);
            }
        }
        let (history, file_changes) = self.read_projection(thread, &ids, records, false)?;
        let presentation_records = if view == "summary" {
            self.presentation_records(thread, &history, false)?
        } else {
            Vec::new()
        };
        let mut shells = self.shells(thread, &ids, start, &history)?;
        for shell in &mut shells {
            shell.items_view = view.into();
        }
        Ok(ThreadPageSnapshot {
            history,
            presentation_records,
            page,
            shells,
            file_changes,
            items_revision: self.items_revision(thread)?,
        })
    }

    /// Select message UUIDs before reading or decoding any message body.
    #[allow(clippy::too_many_arguments)]
    pub fn turn_slice(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
        turn: &str,
        window: MessageWindow<'_>,
    ) -> io::Result<Option<ThreadPageSnapshot>> {
        maintenance::record_thread_access(&self.path, thread);
        self.with_corruption_recovery(|db| {
            db.import_if_missing(thread, path, len, stamp)?;
            db.backfill_presentations(thread)?;
            db.read_snapshot(|db| db.turn_slice_snapshot(thread, turn, window))
        })
    }
    /// Resolve a stable item identity inside the same snapshot used to read its older page.
    #[allow(clippy::too_many_arguments)]
    pub fn turn_slice_before(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
        turn: &str,
        before_item_id: &str,
        limit: usize,
    ) -> io::Result<Option<ThreadPageSnapshot>> {
        if before_item_id.trim().is_empty() {
            return Err(invalid_input("beforeItemId must be nonempty"));
        }
        maintenance::record_thread_access(&self.path, thread);
        self.with_corruption_recovery(|db| {
            db.import_if_missing(thread, path, len, stamp)?;
            db.backfill_presentations(thread)?;
            db.read_snapshot(|db| {
                let cursor = match db.epoch(thread)? {
                    Some(epoch) => format!("migration:{epoch}:{before_item_id}"),
                    None => before_item_id.to_owned(),
                };
                db.turn_slice_snapshot(
                    thread,
                    turn,
                    MessageWindow {
                        cursor: Some(&cursor),
                        limit,
                        desc: true,
                    },
                )
            })
        })
    }
    fn turn_slice_snapshot(
        &self,
        thread: &str,
        turn: &str,
        window: MessageWindow<'_>,
    ) -> io::Result<Option<ThreadPageSnapshot>> {
        let ordinal = self
            .turn_ordinal(thread, turn)?
            .ok_or_else(|| invalid_input("unknown history turn"))?;
        let ord = self.turn_rank(thread, ordinal)?;
        let ids = [turn.to_owned()];
        let total: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM history_items WHERE thread=?1 AND turn=?2",
                params![thread, turn],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        let decoded_cursor = self.decode_cursor(thread, window.cursor)?;
        let anchor = match decoded_cursor.as_deref() {
            Some(cursor) => Some(self.conn.query_row(
                "SELECT rollout_ordinal FROM history_items WHERE thread=?1 AND turn=?2 AND item_id=?3",
                params![thread,turn,cursor], |row| row.get::<_,i64>(0)).optional().map_err(sql_error)?
                .ok_or_else(|| invalid_input("unknown history cursor"))?),
            None => None,
        };
        let start = if let Some(anchor) = anchor {
            self.conn
                .query_row(
                    "SELECT COUNT(*) FROM history_items WHERE thread=?1 AND turn=?2 AND rollout_ordinal<?3",
                    params![thread, turn, anchor],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(sql_error)? as usize
        } else if window.desc {
            total as usize
        } else {
            0
        };
        let (start, end) = if window.desc {
            (start.saturating_sub(window.limit), start)
        } else {
            (
                start,
                start.saturating_add(window.limit).min(total as usize),
            )
        };
        let message_at = |at: usize| -> io::Result<String> {
            self.conn.query_row(
                "SELECT item_id FROM history_items WHERE thread=?1 AND turn=?2 ORDER BY rollout_ordinal LIMIT 1 OFFSET ?3",
                params![thread,turn,at as i64], |row| row.get(0)).map_err(sql_error)
        };
        let has_more = if window.desc {
            start > 0
        } else {
            end < total as usize
        };
        let mut page = PageEnvelope {
            order: if window.desc {
                "newest_first"
            } else {
                "oldest_first"
            }
            .into(),
            limit: window.limit,
            next_cursor: if has_more {
                Some(message_at(if window.desc { start } else { end })?)
            } else {
                None
            },
            has_more,
            backwards_cursor: if window.desc && end < total as usize {
                Some(message_at(end)?)
            } else if !window.desc && start > 0 {
                Some(message_at(start - 1)?)
            } else {
                None
            },
        };
        self.encode_page(thread, &mut page)?;
        let records = self.messages(thread, turn, Some((start, end - start)))?;
        let (history, file_changes) = self.read_projection(thread, &ids, records, true)?;
        let presentation_records = self.presentation_records(thread, &history, true)?;
        let shells = self.shells(thread, &ids, ord, &history)?;
        Ok(Some(ThreadPageSnapshot {
            history,
            presentation_records,
            page,
            shells,
            file_changes,
            items_revision: self.items_revision(thread)?,
        }))
    }

    /// Read complete change metadata without paging or materializing message bodies.
    pub fn file_changes(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
    ) -> io::Result<crate::engine::session::SessionFileChanges> {
        maintenance::record_thread_access(&self.path, thread);
        self.with_corruption_recovery(|db| {
            db.import_if_missing(thread, path, len, stamp)?;
            db.read_snapshot(|db| {
                let mut statement = db
                    .conn
                    .prepare(
                        "SELECT payload FROM history_turn_projection WHERE thread=?1 ORDER BY ordinal",
                    )
                    .map_err(sql_error)?;
                let mut rows = statement.query(params![thread]).map_err(sql_error)?;
                let mut changes = crate::engine::session::SessionFileChanges::default();
                while let Some(row) = rows.next().map_err(sql_error)? {
                    let text: String = row.get(0).map_err(sql_error)?;
                    let value = crate::runtime_values::runtime_json::parse(&text.into())
                        .map_err(io::Error::other)?;
                    for change in value
                        .get("fileChanges")
                        .and_then(crate::runtime_values::RuntimeJson::as_array)
                        .into_iter()
                        .flatten()
                    {
                        let turn: Option<RuntimeString> =
                            crate::runtime_values::runtime_codec::decode_value(
                                change
                                    .get("turnId")
                                    .ok_or_else(|| io::Error::other("missing file turn"))?,
                            )
                            .map_err(io::Error::other)?;
                        let change: crate::types::events::FileChange =
                            crate::runtime_values::runtime_codec::decode_value(change)
                                .map_err(io::Error::other)?;
                        changes.record_change(turn.as_ref(), &change);
                    }
                }
                Ok(changes)
            })
        })
    }

    fn projection_lease(&self) -> io::Result<ProjectionLease> {
        let file = self._lock.try_clone()?;
        fs2::FileExt::lock_exclusive(&file)?;
        Ok(ProjectionLease(file))
    }
    fn try_projection_lease(&self) -> io::Result<ProjectionLease> {
        let file = self._lock.try_clone()?;
        fs2::FileExt::try_lock_exclusive(&file)?;
        Ok(ProjectionLease(file))
    }
    fn read_snapshot<T>(&mut self, read: impl FnOnce(&Self) -> io::Result<T>) -> io::Result<T> {
        self.conn
            .execute_batch("BEGIN DEFERRED")
            .map_err(sql_error)?;
        let result = read(self);
        match result {
            Ok(value) => match self.conn.execute_batch("COMMIT") {
                Ok(()) => Ok(value),
                Err(error) => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    Err(sql_error(error))
                }
            },
            Err(error) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }
    pub(crate) fn invalidate_all(&mut self) -> io::Result<()> {
        maintenance::clear_recent_access_for_db(&self.path);
        self.with_corruption_recovery(|db| {
            let before_changes = db.conn.total_changes();
            db.conn.execute_batch("BEGIN IMMEDIATE; DELETE FROM history_user_presentations; DELETE FROM history_presentation_backfill; DELETE FROM history_item_chunks; DELETE FROM history_turn_projection; DELETE FROM history_projection_state; DELETE FROM history_rollout_ordinals; DELETE FROM history_control_projection; DELETE FROM history_message_turns; DELETE FROM history_goal_projection; DELETE FROM history_items; DELETE FROM history_legacy_imports; DELETE FROM page_records_v2; DELETE FROM page_turns_v2; DELETE FROM page_threads_v2; DELETE FROM page_epochs_v1; COMMIT;").map_err(sql_error)?;
            if db.conn.total_changes() > before_changes {
                let _ = maintenance::mark_vacuum_needed_conn(&db.conn);
            }
            Ok(())
        })
    }
    fn epoch(&self, thread: &str) -> io::Result<Option<String>> {
        self.conn
            .query_row(
                "SELECT epoch FROM page_epochs_v1 WHERE thread=?1",
                params![thread],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error)
    }
    fn decode_cursor(&self, thread: &str, cursor: Option<&str>) -> io::Result<Option<String>> {
        let Some(cursor) = cursor else {
            return Ok(None);
        };
        match self.epoch(thread)? {
            Some(epoch) => cursor
                .strip_prefix(&format!("migration:{epoch}:"))
                .map(|value| Some(value.to_string()))
                .ok_or_else(|| {
                    invalid_input("history cursor belongs to a previous storage revision")
                }),
            None => Ok(Some(cursor.to_string())),
        }
    }
    fn encode_page(&self, thread: &str, page: &mut PageEnvelope) -> io::Result<()> {
        if let Some(epoch) = self.epoch(thread)? {
            for cursor in [&mut page.next_cursor, &mut page.backwards_cursor] {
                if let Some(value) = cursor.take() {
                    *cursor = Some(format!("migration:{epoch}:{value}"));
                }
            }
        }
        Ok(())
    }
    /// The revision token valid for the projection's current checkpoint, read
    /// inside the caller's snapshot. A token whose offset no longer equals the
    /// checkpoint was left behind by a writer that advanced without publishing,
    /// so it is reported as unknown rather than trusted.
    fn items_revision(&self, thread: &str) -> io::Result<Option<String>> {
        let source: Option<(String, i64, i64)> = self
            .conn
            .query_row(
                "SELECT path,indexed_len,stamp FROM page_threads_v2 WHERE id=?1",
                params![thread],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(sql_error)?;
        if let Some((path, len, stamp)) = source {
            let check_stamp = stamp > 1_000_000_000_000_000;
            match std::fs::metadata(&path) {
                Ok(metadata)
                    if crate::store::rollout_segments::logical_rollout_len(
                        Path::new(&path),
                        metadata.len(),
                    ) as i64
                        == len
                        && (!check_stamp
                            || crate::store::jsonl_store::file_stamp(&metadata) == stamp) => {}
                _ => return Ok(None),
            }
        }
        self.conn
            .query_row(
                "SELECT CASE WHEN items_revision_offset = next_rollout_byte_offset THEN items_revision END FROM history_projection_state WHERE thread=?1",
                params![thread],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional().map(|value| value.flatten()).map_err(sql_error)
    }
    /// Inclusive backwards cursors plus the item revision, served entirely from
    /// indexed bookkeeping — no item payload is decoded. `None` revision means
    /// "cannot prove freshness"; callers must re-read instead of reusing.
    pub fn history_head(&mut self, thread: &str) -> io::Result<ThreadHistoryHead> {
        self.with_corruption_recovery(|db| db.history_head_once(thread))
    }

    fn history_head_once(&mut self, thread: &str) -> io::Result<ThreadHistoryHead> {
        // A head read never waits on the projection writer and never launches a
        // catch-up scan: it reports the committed checkpoint as-is. When another
        // writer holds the projection lock or the durable file has moved past the
        // checkpoint, the head degrades to unknown (a cache miss) instead of
        // failing the caller.
        let _lease = match self.try_projection_lease() {
            Ok(lease) => lease,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Ok(ThreadHistoryHead::default());
            }
            Err(error) => return Err(error),
        };
        self.read_snapshot(|db| {
            let revision = db.items_revision(thread)?;
            let epoch = db.epoch(thread)?;
            let encode = |cursor: Option<String>| -> Option<String> {
                cursor.map(|value| match epoch.as_deref() {
                    Some(epoch) => format!("migration:{epoch}:{value}"),
                    None => value,
                })
            };
            let turns_backwards_cursor = db
                .conn
                .query_row(
                    "SELECT turn FROM history_turn_projection WHERE thread=?1 ORDER BY ordinal DESC LIMIT 1",
                    params![thread],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(sql_error)?;
            let items_backwards_cursor = db
                .conn
                .query_row(
                    "SELECT item_id FROM history_items WHERE thread=?1 ORDER BY rollout_ordinal DESC LIMIT 1",
                    params![thread],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(sql_error)?;
            Ok(ThreadHistoryHead {
                turns_backwards_cursor: encode(turns_backwards_cursor),
                items_backwards_cursor: encode(items_backwards_cursor),
                items_revision: revision,
            })
        })
    }
    fn turn_ordinal(&self, thread: &str, turn: &str) -> io::Result<Option<i64>> {
        self.conn
            .query_row(
                "SELECT ordinal FROM history_turn_projection WHERE thread=?1 AND turn=?2",
                params![thread, turn],
                |row| row.get(0),
            )
            .optional()
            .map_err(sql_error)
    }
    fn turn_rank(&self, thread: &str, ordinal: i64) -> io::Result<usize> {
        self.conn
            .query_row(
                "SELECT COUNT(*) FROM history_turn_projection WHERE thread=?1 AND ordinal<?2",
                params![thread, ordinal],
                |row| row.get::<_, i64>(0),
            )
            .map(|rank| rank as usize)
            .map_err(sql_error)
    }
    /// Select only the requested identities and one look-ahead row from the ordinal index.
    fn turn_window(
        &self,
        thread: &str,
        cursor: Option<&str>,
        limit: usize,
        desc: bool,
    ) -> io::Result<(Vec<String>, usize, PageEnvelope)> {
        let anchor = cursor
            .map(|id| {
                self.turn_ordinal(thread, id)?
                    .ok_or_else(|| invalid_input("unknown history cursor"))
            })
            .transpose()?;
        let sql = if desc {
            "SELECT turn,ordinal FROM history_turn_projection WHERE thread=?1 AND ordinal<?2 ORDER BY ordinal DESC LIMIT ?3"
        } else {
            "SELECT turn,ordinal FROM history_turn_projection WHERE thread=?1 AND ordinal>=?2 ORDER BY ordinal ASC LIMIT ?3"
        };
        let mut statement = self.conn.prepare(sql).map_err(sql_error)?;
        let mut rows = statement
            .query_map(
                params![
                    thread,
                    anchor.unwrap_or(if desc { i64::MAX } else { i64::MIN }),
                    limit.saturating_add(1) as i64
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .map_err(sql_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_error)?;
        let has_more = rows.len() > limit;
        let extra = if has_more {
            rows.pop().map(|row| row.0)
        } else {
            None
        };
        if desc {
            rows.reverse();
        }
        let start = rows
            .first()
            .map(|row| self.turn_rank(thread, row.1))
            .transpose()?
            .unwrap_or(0);
        let ids: Vec<String> = rows.into_iter().map(|row| row.0).collect();
        let backwards_cursor = if desc {
            cursor.map(str::to_owned)
        } else if let Some(anchor) = anchor {
            self.conn.query_row("SELECT turn FROM history_turn_projection WHERE thread=?1 AND ordinal<?2 ORDER BY ordinal DESC LIMIT 1",params![thread,anchor],|row|row.get(0)).optional().map_err(sql_error)?
        } else {
            None
        };
        let next_cursor = if has_more {
            if desc {
                ids.first().cloned()
            } else {
                extra
            }
        } else {
            None
        };
        Ok((
            ids,
            start,
            PageEnvelope {
                order: if desc { "newest_first" } else { "oldest_first" }.into(),
                limit,
                next_cursor,
                has_more,
                backwards_cursor,
            },
        ))
    }
    /// Select a turn window centered around `around_turn_id`, returning both
    /// older (`next_cursor`) and newer (`backwards_cursor`) continuation cursors.
    fn turn_window_around(
        &self,
        thread: &str,
        around_turn_id: &str,
        limit: usize,
        desc: bool,
    ) -> io::Result<(Vec<String>, usize, PageEnvelope)> {
        let anchor_ord = self
            .turn_ordinal(thread, around_turn_id)?
            .ok_or_else(|| invalid_input("unknown aroundTurnId"))?;
        let cap = limit.max(1);
        let desired_before = cap / 2;
        let desired_after = cap.saturating_sub(1).saturating_sub(desired_before);

        // Fetch up to `cap` older turns so unused newer slots can spill backwards.
        let older_fetch = cap.saturating_add(1) as i64;
        let mut older_stmt = self
            .conn
            .prepare(
                "SELECT turn,ordinal FROM history_turn_projection WHERE thread=?1 AND ordinal<?2 ORDER BY ordinal DESC LIMIT ?3",
            )
            .map_err(sql_error)?;
        let older_all: Vec<(String, i64)> = older_stmt
            .query_map(params![thread, anchor_ord, older_fetch], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(sql_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_error)?;

        // Fetch anchor plus up to `cap` newer turns so unused older slots can spill forwards.
        let newer_fetch = cap.saturating_add(2) as i64;
        let mut newer_stmt = self
            .conn
            .prepare(
                "SELECT turn,ordinal FROM history_turn_projection WHERE thread=?1 AND ordinal>=?2 ORDER BY ordinal ASC LIMIT ?3",
            )
            .map_err(sql_error)?;
        let newer_all: Vec<(String, i64)> = newer_stmt
            .query_map(params![thread, anchor_ord, newer_fetch], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(sql_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_error)?;

        let after_only_len = newer_all.len().saturating_sub(1);
        let mut take_before = desired_before.min(older_all.len());
        let mut take_after = desired_after.min(after_only_len);
        let remaining = cap.saturating_sub(1 + take_before + take_after);
        if remaining > 0 {
            let extra_after = remaining.min(after_only_len.saturating_sub(take_after));
            take_after += extra_after;
            let remaining = remaining - extra_after;
            if remaining > 0 {
                take_before += remaining.min(older_all.len().saturating_sub(take_before));
            }
        }

        let has_older = older_all.len() > take_before;
        let has_newer = after_only_len > take_after;
        let first_newer_after = if has_newer {
            newer_all.get(1 + take_after).map(|row| row.0.clone())
        } else {
            None
        };

        let mut rows: Vec<(String, i64)> = older_all.into_iter().take(take_before).collect();
        rows.reverse();
        rows.extend(newer_all.into_iter().take(1 + take_after));

        let first_ord = rows.first().map(|row| row.1);
        let start = first_ord
            .map(|ord| self.turn_rank(thread, ord))
            .transpose()?
            .unwrap_or(0);
        let ids: Vec<String> = rows.into_iter().map(|row| row.0).collect();

        let (has_more, next_cursor, backwards_cursor) = if desc {
            (
                has_older,
                if has_older {
                    ids.first().cloned()
                } else {
                    None
                },
                first_newer_after,
            )
        } else {
            let last_older_before = if has_older {
                if let Some(first_ord) = first_ord {
                    self.conn
                        .query_row(
                            "SELECT turn FROM history_turn_projection WHERE thread=?1 AND ordinal<?2 ORDER BY ordinal DESC LIMIT 1",
                            params![thread, first_ord],
                            |row| row.get::<_, String>(0),
                        )
                        .optional()
                        .map_err(sql_error)?
                } else {
                    None
                }
            } else {
                None
            };
            (has_newer, first_newer_after, last_older_before)
        };

        Ok((
            ids,
            start,
            PageEnvelope {
                order: if desc { "newest_first" } else { "oldest_first" }.into(),
                limit: cap,
                next_cursor,
                has_more,
                backwards_cursor,
            },
        ))
    }
    fn messages(
        &self,
        thread: &str,
        turn: &str,
        window: Option<(usize, usize)>,
    ) -> io::Result<Vec<Record>> {
        let mut statement = self
            .conn
            .prepare(
                "SELECT turn,item_id FROM history_items
             WHERE thread=?1 AND turn=?2 ORDER BY rollout_ordinal LIMIT ?3 OFFSET ?4",
            )
            .map_err(sql_error)?;
        let (start, limit) = window.unwrap_or((0, i64::MAX as usize));
        let rows = statement
            .query_map(
                params![thread, turn, limit as i64, start as i64],
                record_from_row,
            )
            .map_err(sql_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql_error);
        rows
    }
    fn shells(
        &self,
        thread: &str,
        ids: &[String],
        start: usize,
        history: &ThreadHistory,
    ) -> io::Result<Vec<TurnShell>> {
        let index = &history.turn_index;
        ids.iter().enumerate().map(|(local,id)| {
            let (ordinal,offset,len,updated):(i64,i64,i64,i64)=self.conn.query_row("SELECT ordinal,byte_offset,byte_len,updated_ordinal FROM history_turn_projection WHERE thread=?1 AND turn=?2",params![thread,id],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).map_err(sql_error)?;
            let key=RuntimeString::from(id.as_str());
            let text=|value:Option<&RuntimeString>|value.and_then(|value|value.try_to_utf8().ok());
            let first=self.conn.query_row("SELECT item_id FROM history_items WHERE thread=?1 AND turn=?2 AND item_type='user' ORDER BY rollout_ordinal LIMIT 1",params![thread,id],|row|row.get(0)).optional().map_err(sql_error)?;
            let last=self.conn.query_row("SELECT item_id FROM history_items WHERE thread=?1 AND turn=?2 AND item_type='assistant' ORDER BY rollout_ordinal DESC LIMIT 1",params![thread,id],|row|row.get(0)).optional().map_err(sql_error)?;
            Ok(TurnShell {id:id.clone(),ord:(start+local) as i64,ordinal,byte_offset:offset,byte_len:len,
                status:text(index.turn_status.get(&key)),started_at_ms:index.turn_started_at_ms.get(&key).copied(),
                finished_at_ms:index.turn_finished_at_ms.get(&key).copied(),duration_ms:index.turn_duration_ms.get(&key).map(|value|*value as i64),
                error:text(index.turn_errors.get(&key)),error_kind:text(index.turn_error_kinds.get(&key)),
                final_message_id:text(index.turn_final_message.get(&key)),
                cancelled_tools:index.turn_cancelled_tools.get(&key).map(|tools|tools.iter().filter_map(|tool|tool.try_to_utf8().ok()).collect()).unwrap_or_default(),
                first_user_item_id:first,final_agent_item_id:text(index.turn_final_message.get(&key)).or(last),items_view:"full".into(),updated_at_ordinal:updated})
        }).collect()
    }

    fn ensure(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
        source: &std::fs::File,
    ) -> io::Result<()> {
        maintenance::record_thread_access(&self.path, thread);
        let stored: Option<(String, i64, i64, bool,i64,i64)> = self
            .conn
            .query_row(
                "SELECT path,indexed_len,stamp,newline,record_count,turn_count FROM page_threads_v2 WHERE id=?1",
                params![thread],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?,row.get(4)?,row.get(5)?)),
            )
            .optional()
            .map_err(sql_error)?;
        let projected: bool = self
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM history_projection_state WHERE thread=?1)",
                params![thread],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        let rewrite =
            stored
                .as_ref()
                .is_some_and(|(previous_path, indexed, previous_stamp, ..)| {
                    previous_path != path
                        || (*indexed == len as i64
                            && stamp > 1_000_000_000_000_000
                            && *previous_stamp > 1_000_000_000_000_000
                            && *previous_stamp != stamp)
                });
        let rebuild = !projected || rewrite;
        if projected && !rewrite {
            let indexed = stored
                .as_ref()
                .ok_or_else(|| io::Error::other("history projection control ledger is missing"))?
                .1;
            if indexed > len as i64 {
                return Err(io::Error::other("durable rollout shrank before projection"));
            }
            if indexed == len as i64 && stored.as_ref().unwrap().2 == stamp {
                return Ok(());
            }
        }
        let from = if rebuild {
            0
        } else {
            stored.as_ref().unwrap().1 as u64
        };
        let initial_ordinal = if rebuild {
            0
        } else {
            self.conn
                .query_row(
                    "SELECT next_rollout_ordinal FROM history_projection_state WHERE thread=?1",
                    params![thread],
                    |row| row.get(0),
                )
                .map_err(sql_error)?
        };
        let initial_skip_prefix = if rebuild {
            false
        } else {
            self.conn
                .query_row(
                    "SELECT COALESCE((SELECT prefix_open FROM history_side_task_state WHERE thread=?1),0)!=0",
                    params![thread],
                    |row| row.get(0),
                )
                .map_err(sql_error)?
        };
        // The running item-content digest chain. A token is only published once
        // the whole source prefix has been digested; a legacy projection whose
        // earlier bytes were never hashed stays unknown until an explicit
        // full rebuild, so its revision never claims coverage it cannot prove.
        let mut revision: Option<[u8; 32]> = if rebuild {
            Some([0; 32])
        } else {
            let checkpoint: i64 = self
                .conn
                .query_row(
                    "SELECT next_rollout_byte_offset FROM history_projection_state WHERE thread=?1",
                    params![thread],
                    |row| row.get(0),
                )
                .map_err(sql_error)?;
            if checkpoint == from as i64 {
                self.conn
                    .query_row(
                        "SELECT items_revision, items_revision_offset FROM history_projection_state WHERE thread=?1",
                        params![thread],
                        |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<i64>>(1)?)),
                    )
                    .optional()
                    .map_err(sql_error)?
                    .filter(|(_, offset)| *offset == Some(from as i64))
                    .and_then(|(token, _)| token)
                    .and_then(|token| decode_revision_token(&token))
            } else {
                None
            }
        };
        let source = source.try_clone()?;
        let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        std::thread::scope(|scope| {
            let (sender, receiver) = std::sync::mpsc::sync_channel(pipeline::QUEUED_BATCHES);
            let producer_cancelled = cancelled.clone();
            let producer = scope.spawn(move || {
                pipeline::producer(
                    source,
                    from,
                    len,
                    initial_ordinal,
                    initial_skip_prefix,
                    sender,
                    producer_cancelled,
                )
            });
            let mut first = true;
            let mut expected = from;
            let result = (|| {
                while let Ok(message) = receiver.recv() {
                    match message {
                        pipeline::ProjectionMessage::Batch(mut batch) => {
                            if batch.start != expected {
                                return Err(io::Error::other(
                                    "history projection batch is out of order",
                                ));
                            }
                            // Receive and normalize the complete batch before taking the SQLite writer lease.
                            let transaction_started = std::time::Instant::now();
                            self.conn
                                .execute_batch("BEGIN IMMEDIATE")
                                .map_err(sql_error)?;
                            let apply = (|| {
                                if rebuild && first {
                                    self.conn
                                        .execute(
                                            "DELETE FROM page_epochs_v1 WHERE thread=?1",
                                            params![thread],
                                        )
                                        .map_err(sql_error)?;
                                    self.conn
                                        .execute(
                                            "DELETE FROM page_records_v2 WHERE thread=?1",
                                            params![thread],
                                        )
                                        .map_err(sql_error)?;
                                    self.conn
                                        .execute(
                                            "DELETE FROM page_turns_v2 WHERE thread=?1",
                                            params![thread],
                                        )
                                        .map_err(sql_error)?;
                                    self.clear_projection(thread)?;
                                }
                                let checkpoint:i64=self.conn.query_row("SELECT COALESCE((SELECT next_rollout_byte_offset FROM history_projection_state WHERE thread=?1),0)",params![thread],|row|row.get(0)).map_err(sql_error)?;
                                if checkpoint != batch.start as i64 {
                                    return Err(io::Error::other(
                                        "history projection checkpoint changed",
                                    ));
                                }
                                let counts: (i64, i64) = if rebuild && first {
                                    (0, 0)
                                } else {
                                    self.conn.query_row("SELECT record_count,turn_count FROM page_threads_v2 WHERE id=?1",params![thread],|row|Ok((row.get(0)?,row.get(1)?))).optional().map_err(sql_error)?.unwrap_or((0,0))
                                };
                                let stats =
                                    self.apply_batch(thread, &mut batch, revision.as_mut())?;
                                let token: Option<String> = revision.map(|chain| {
                                    const HEX: &[u8; 16] = b"0123456789abcdef";
                                    let mut out = String::with_capacity(64);
                                    for byte in chain {
                                        out.push(HEX[(byte >> 4) as usize] as char);
                                        out.push(HEX[(byte & 0x0f) as usize] as char);
                                    }
                                    out
                                });
                                self.conn.execute("INSERT INTO history_projection_state(thread,next_rollout_byte_offset,next_rollout_ordinal,items_revision,items_revision_offset) VALUES(?1,?2,?3,?4,?2) ON CONFLICT(thread) DO UPDATE SET next_rollout_byte_offset=excluded.next_rollout_byte_offset,next_rollout_ordinal=excluded.next_rollout_ordinal,items_revision=COALESCE(excluded.items_revision, items_revision),items_revision_offset=CASE WHEN excluded.items_revision IS NOT NULL THEN excluded.next_rollout_byte_offset ELSE items_revision_offset END",params![thread,batch.end as i64,batch.next_ordinal,token]).map_err(sql_error)?;
                                self.conn.execute("INSERT INTO page_threads_v2(id,path,indexed_len,stamp,newline,record_count,turn_count) VALUES(?1,?2,?3,?4,1,?5,?6) ON CONFLICT(id) DO UPDATE SET path=?2,indexed_len=?3,stamp=?4,newline=1,record_count=excluded.record_count,turn_count=excluded.turn_count",params![thread,path,batch.end as i64,stamp,counts.0+stats.records_added as i64,counts.1+stats.turn_delta]).map_err(sql_error)?;
                                Ok(stats)
                            })();
                            let stats = match apply {
                                Ok(stats) => stats,
                                Err(error) => {
                                    let _ = self.conn.execute_batch("ROLLBACK");
                                    return Err(error);
                                }
                            };
                            if let Err(error) = self.conn.execute_batch("COMMIT") {
                                let _ = self.conn.execute_batch("ROLLBACK");
                                return Err(sql_error(error));
                            }
                            #[cfg(debug_assertions)]
                            if std::env::var_os("KLAUS_HISTORY_PROJECTION_PROFILE").is_some() {
                                eprintln!(
                                    "history_projection_batch {}",
                                    serde_json::json!({"start":batch.start,"end":batch.end,"nextOrdinal":batch.next_ordinal,"steps":batch.steps.len(),"sourceReadUs":batch.source_read_us,"normalizeUs":batch.normalize_us,"recordsUs":stats.records_us,"cleanupUs":stats.refresh.cleanup_us,"metadataUs":stats.refresh.metadata_us,"controlRows":stats.refresh.control_rows,"transactionUs":transaction_started.elapsed().as_micros() as u64})
                                );
                            }
                            #[cfg(not(debug_assertions))]
                            let _ = (
                                stats.records_us,
                                stats.refresh.cleanup_us,
                                stats.refresh.metadata_us,
                                stats.refresh.control_rows,
                                batch.source_read_us,
                                batch.normalize_us,
                                transaction_started,
                            );
                            expected = batch.end;
                            first = false;
                        }
                        pipeline::ProjectionMessage::Complete(end) => {
                            if end != expected {
                                return Err(io::Error::other(
                                    "history projection completion mismatch",
                                ));
                            }
                            return Ok(());
                        }
                        pipeline::ProjectionMessage::Failed(error) => return Err(error),
                    }
                }
                Err(io::Error::other(
                    "history projection producer ended without completion",
                ))
            })();
            cancelled.store(true, std::sync::atomic::Ordering::Release);
            drop(receiver);
            producer
                .join()
                .map_err(|_| io::Error::other("history projection producer panicked"))?;
            result
        })
    }

    /// Compatibility import for saved rollouts predating materialized history.
    /// Once published, normal page reads trust SQLite until an explicit
    /// migration invalidates the projection.
    /// Best-effort catch-up for a published projection whose source grew.
    ///
    /// A read must never wait for the projection writer or fail because the
    /// source moved: it serves the committed pages and only repairs the index
    /// when the writer lease is free. A projection that is behind is a cache
    /// miss, never a reason to hide committed history.
    /// Whether the durable source differs from what the projection last covered.
    /// Growth always counts; an equal-length file only counts when its mtime
    /// moved, which is how a rewrite that preserved size (and a truncate-then-
    /// append back to the same length) stops looking fresh-complete. A stored
    /// stamp of 0 means the writer recorded no mtime, so length alone decides.
    fn source_moved(indexed: i64, len: i64, last_stamp: i64, stamp: i64) -> bool {
        indexed < len
            || (indexed == len
                && stamp > 1_000_000_000_000_000
                && last_stamp > 1_000_000_000_000_000
                && stamp != last_stamp)
    }

    fn try_catch_up_projection(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
    ) -> io::Result<()> {
        let stored: Option<(i64, i64)> = self
            .conn
            .query_row(
                "SELECT indexed_len, stamp FROM page_threads_v2 WHERE id=?1",
                params![thread],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?;
        if stored.is_none_or(|(indexed, last_stamp)| {
            !Self::source_moved(indexed, len as i64, last_stamp, stamp)
        }) {
            return Ok(());
        }
        let Ok(_lease) = self.try_projection_lease() else {
            // A writer owns the projection; it will publish the new prefix.
            return Ok(());
        };
        let stored: Option<(i64, i64)> = self
            .conn
            .query_row(
                "SELECT indexed_len, stamp FROM page_threads_v2 WHERE id=?1",
                params![thread],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?;
        if stored.is_none_or(|(indexed, last_stamp)| {
            !Self::source_moved(indexed, len as i64, last_stamp, stamp)
        }) {
            return Ok(());
        }
        let source = match crate::store::rollout_segments::open_logical_seekable(Path::new(path)) {
            Ok(source) => source,
            Err(error) => {
                tracing::warn!(%error, %path, "history projection catch-up could not open source");
                return Ok(());
            }
        };
        let len = if path.ends_with(".zst") {
            source.metadata().map(|m| m.len()).unwrap_or(len)
        } else {
            crate::store::rollout_segments::logical_rollout_len(Path::new(path), len)
        };
        if let Err(error) = self.ensure(thread, path, len, stamp, &source) {
            if is_sqlite_corruption_error(&error) {
                return Err(error);
            }
            let _ = self.record_projection_failure(thread, &error.to_string());
            tracing::warn!(%error, %thread, "history projection catch-up failed");
        }
        Ok(())
    }

    /// Persist the first error of a failed projection pass together with the
    /// checkpoint it stopped at. These rows survive restarts, so a projection
    /// that keeps failing explains itself instead of leaving only a stderr warn.
    pub(crate) fn record_projection_failure(&self, thread: &str, error: &str) -> io::Result<()> {
        let (offset, ordinal): (i64, i64) = self
            .conn
            .query_row(
                "SELECT next_rollout_byte_offset,next_rollout_ordinal FROM history_projection_state WHERE thread=?1",
                params![thread],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?
            .unwrap_or((0, 0));
        let at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_millis() as i64)
            .unwrap_or(0);
        self.conn
            .execute(
                "INSERT INTO history_projection_failures(thread,at_ms,byte_offset,ordinal,message) VALUES(?1,?2,?3,?4,?5)",
                params![thread, at, offset, ordinal, error],
            )
            .map_err(sql_error)?;
        self.conn
            .execute(
                "DELETE FROM history_projection_failures WHERE thread=?1 AND id NOT IN (SELECT id FROM history_projection_failures WHERE thread=?1 ORDER BY id DESC LIMIT 20)",
                params![thread],
            )
            .map_err(sql_error)?;
        Ok(())
    }

    fn import_if_missing(
        &mut self,
        thread: &str,
        path: &str,
        len: u64,
        stamp: i64,
    ) -> io::Result<()> {
        let exists: bool = self
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM history_projection_state WHERE thread=?1)",
                params![thread],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        let pending: Option<(i64, i64)> = self
            .conn
            .query_row(
                "SELECT source_len,source_stamp FROM history_legacy_imports WHERE thread=?1",
                params![thread],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?;
        if exists && pending.is_none() {
            self.try_catch_up_projection(thread, path, len, stamp)?;
            return Ok(());
        }
        {
            let _lease = self.projection_lease()?;
            let exists: bool = self
                .conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM history_projection_state WHERE thread=?1)",
                    params![thread],
                    |row| row.get(0),
                )
                .map_err(sql_error)?;
            let pending: Option<(i64, i64)> = self
                .conn
                .query_row(
                    "SELECT source_len,source_stamp FROM history_legacy_imports WHERE thread=?1",
                    params![thread],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(sql_error)?;
            if exists && pending.is_none() {
                return Ok(());
            }
            let raw = std::fs::metadata(path)?;
            let revision = (
                raw.len() as i64,
                crate::store::jsonl_store::file_stamp(&raw),
            );
            if pending.is_some_and(|previous| previous != revision) {
                self.delete_thread_once(thread)?;
            }
            self.conn.execute("INSERT INTO history_legacy_imports(thread,source_len,source_stamp) VALUES(?1,?2,?3) ON CONFLICT(thread) DO UPDATE SET source_len=excluded.source_len,source_stamp=excluded.source_stamp",params![thread,revision.0,revision.1]).map_err(sql_error)?;
            let source = crate::store::rollout_segments::open_logical_seekable(Path::new(path))?;
            let len = if path.ends_with(".zst") {
                source.metadata()?.len()
            } else {
                crate::store::rollout_segments::logical_rollout_len(Path::new(path), len)
            };
            if let Err(error) = self.ensure(thread, path, len, stamp, &source) {
                if !is_sqlite_corruption_error(&error) {
                    let _ = self.record_projection_failure(thread, &error.to_string());
                }
                return Err(error);
            }
            let after = std::fs::metadata(path)?;
            if (
                after.len() as i64,
                crate::store::jsonl_store::file_stamp(&after),
            ) != revision
            {
                return Err(io::Error::other(
                    "saved history changed during compatibility import",
                ));
            }
            self.conn
                .execute(
                    "DELETE FROM history_legacy_imports WHERE thread=?1",
                    params![thread],
                )
                .map_err(sql_error)?;
        }
        Ok(())
    }

    fn apply_batch(
        &self,
        thread: &str,
        batch: &mut pipeline::Batch,
        mut revision: Option<&mut [u8; 32]>,
    ) -> io::Result<projection::ApplyStats> {
        let records_started = std::time::Instant::now();
        let mut rewound = false;
        let mut goals_changed = false;
        let mut records_added = 0usize;
        let mut turn_delta = 0i64;
        let preamble = format!("{thread}-preamble");
        let mut turn = self.conn.query_row("SELECT turn FROM page_records_v2 WHERE thread=?1 AND retained=1 ORDER BY offset DESC LIMIT 1",params![thread],|row| row.get::<_,String>(0)).optional().map_err(sql_error)?.unwrap_or(preamble);
        let mut position: i64 = self.conn.query_row("SELECT COALESCE(MAX(position),-1)+1 FROM page_records_v2 WHERE thread=?1 AND retained=1",params![thread],|row| row.get(0)).map_err(sql_error)?;
        let mut pending = self.conn.query_row(
            "SELECT c.offset FROM page_records_v2 c WHERE c.thread=?1 AND c.retained=1 AND c.kind='turn_context'
             AND NOT EXISTS (SELECT 1 FROM page_records_v2 u WHERE u.thread=c.thread AND u.retained=1 AND u.boundary IS NOT NULL AND u.offset>c.offset)
             ORDER BY c.offset DESC LIMIT 1",
            params![thread],|row|row.get::<_,i64>(0)).optional().map_err(sql_error)?;
        let mut active_context = self.active_context(thread)?;
        let mut is_side_task_thread: bool = self
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM history_side_task_state WHERE thread=?1)",
                params![thread],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        let mut skip_prefix: bool = self
            .conn
            .query_row(
                "SELECT COALESCE((SELECT prefix_open FROM history_side_task_state WHERE thread=?1),0)!=0",
                params![thread],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        let mut affected = std::collections::BTreeSet::new();
        for step in &mut batch.steps {
            let offset = step.offset;
            let len = step.len;
            // Content revisions exclude mutable turn metadata. Consumers fetch
            // fresh status/timing maps independently while reusing item payloads.
            let content_changed = step.header.as_ref().is_some_and(|header| {
                matches!(header.kind.as_str(), "message" | "compacted")
                    || matches!(
                        header.event.as_deref(),
                        Some(
                            "rollback"
                                | "thread_rolled_back"
                                | "tool_result_output"
                                | "user_input_presentation"
                        )
                    )
            });
            if let (true, Some(chain), Some(digest)) =
                (content_changed, revision.as_mut(), step.source_digest)
            {
                use sha2::Digest as _;
                let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
                hasher.update(**chain);
                hasher.update(digest);
                **chain = hasher.finalize().into();
            }
            self.conn.execute("INSERT INTO history_rollout_ordinals(thread,byte_offset,ordinal) VALUES(?1,?2,?3)",params![thread,offset as i64,step.ordinal]).map_err(sql_error)?;
            if let Some(header) = step.header.as_ref() {
                if header.kind == "session_meta" {
                    let is_side_task = header.meta.as_ref().and_then(|meta| meta.role.as_deref())
                        == Some("side_task");
                    is_side_task_thread = is_side_task;
                    skip_prefix = is_side_task;
                    if is_side_task {
                        self.conn
                            .execute(
                                "INSERT INTO history_side_task_state(thread,prefix_open) VALUES(?1,1) ON CONFLICT(thread) DO UPDATE SET prefix_open=1",
                                params![thread],
                            )
                            .map_err(sql_error)?;
                        position += 1;
                        continue;
                    }
                } else if skip_prefix {
                    if pipeline::is_side_task_prefix_end_inclusive(header) {
                        skip_prefix = false;
                        self.conn
                            .execute(
                                "INSERT INTO history_side_task_state(thread,prefix_open) VALUES(?1,0) ON CONFLICT(thread) DO UPDATE SET prefix_open=0",
                                params![thread],
                            )
                            .map_err(sql_error)?;
                        position += 1;
                        continue;
                    }
                    if pipeline::is_side_task_prefix_end_before(header) {
                        skip_prefix = false;
                        self.conn
                            .execute(
                                "INSERT INTO history_side_task_state(thread,prefix_open) VALUES(?1,0) ON CONFLICT(thread) DO UPDATE SET prefix_open=0",
                                params![thread],
                            )
                            .map_err(sql_error)?;
                    } else {
                        position += 1;
                        continue;
                    }
                }
                goals_changed |= header.event.as_deref() == Some("goal_completed");
                if header.kind == "rollback" {
                    rewound = true;
                    let count = header.num_turns.unwrap_or(0) as i64;
                    if count > 0 {
                        let cut: Option<i64>=self.conn.query_row("SELECT MIN(boundary) FROM (SELECT boundary FROM page_records_v2 WHERE thread=?1 AND retained=1 AND boundary IS NOT NULL ORDER BY offset DESC LIMIT ?2)",params![thread,count],|row| row.get(0)).map_err(sql_error)?;
                        if let Some(cut) = cut {
                            self.conn.execute("UPDATE page_records_v2 SET retained=0 WHERE thread=?1 AND offset>=?2",params![thread,cut]).map_err(sql_error)?;
                            turn_delta -=
                                self.conn
                                    .execute(
                                        "DELETE FROM page_turns_v2 WHERE thread=?1 AND offset>=?2",
                                        params![thread, cut],
                                    )
                                    .map_err(sql_error)? as i64;
                            turn=self.conn.query_row("SELECT turn FROM page_records_v2 WHERE thread=?1 AND retained=1 ORDER BY offset DESC LIMIT 1",params![thread],|row| row.get(0)).optional().map_err(sql_error)?.unwrap_or_else(|| format!("{thread}-preamble"));
                            position=self.conn.query_row("SELECT COALESCE(MAX(position),-1)+1 FROM page_records_v2 WHERE thread=?1 AND retained=1",params![thread],|row| row.get(0)).map_err(sql_error)?;
                            pending = None;
                        }
                    }
                    active_context = self.active_context(thread)?;
                    let mut statement = self
                        .conn
                        .prepare("SELECT id FROM page_turns_v2 WHERE thread=?1 ORDER BY offset")
                        .map_err(sql_error)?;
                    affected.extend(
                        statement
                            .query_map(params![thread], |row| row.get::<_, String>(0))
                            .map_err(sql_error)?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(sql_error)?,
                    );
                    continue;
                }
                if header.event.as_deref() == Some("rollout_migration") {
                    if let Some(epoch) = header
                        .payload
                        .as_ref()
                        .and_then(|payload| payload.cursor_epoch.as_ref())
                    {
                        self.conn.execute("INSERT INTO page_epochs_v1(thread,epoch) VALUES(?1,?2) ON CONFLICT(thread) DO UPDATE SET epoch=?2",params![thread,epoch]).map_err(sql_error)?;
                    }
                }
                if header.kind == "turn_context" {
                    active_context = header.ctx.as_ref().and_then(|ctx| ctx.turn_id.clone());
                    if let Some(id) = header.ctx.as_ref().and_then(|ctx| ctx.turn_id.clone()) {
                        turn = id;
                    }
                    pending = Some(offset as i64);
                }
                let creates_turn = !is_side_task_thread
                    || !turn.ends_with("-preamble")
                    || (!step.skip_item && matches!(header.kind.as_str(), "message" | "compacted"));
                if creates_turn {
                    turn_delta += self
                        .conn
                        .execute(
                            "INSERT OR IGNORE INTO page_turns_v2(thread,id,offset) VALUES(?1,?2,?3)",
                            params![thread, turn, offset as i64],
                        )
                        .map_err(sql_error)? as i64;
                }
                // An undecodable message keeps its byte range and ordinal but
                // contributes no display item. Advancing the checkpoint past it
                // is what keeps one bad record from hiding every later turn.
                let message = if step.skip_item {
                    None
                } else {
                    header.message.as_ref()
                };
                let message_id = if header.kind == "compacted" && !step.skip_item {
                    Some(format!("history-compaction-{position}"))
                } else {
                    message.and_then(|message| message.uuid.clone())
                };
                let boundary = if header.kind == "message"
                    && !step.skip_item
                    && step.boundary_candidate
                {
                    let same_turn_already_closed = if let Some(ctx_turn) = active_context.as_deref()
                    {
                        self.conn
                            .query_row(
                                "SELECT 1 FROM page_records_v2 WHERE thread=?1 AND retained=1 AND turn=?2 AND (boundary IS NOT NULL OR message_type IN ('assistant','tool_result')) LIMIT 1",
                                params![thread, ctx_turn],
                                |_| Ok(true),
                            )
                            .optional()
                            .map_err(sql_error)?
                            .unwrap_or(false)
                    } else {
                        false
                    };
                    if same_turn_already_closed {
                        None
                    } else {
                        Some(pending.take().unwrap_or(offset as i64))
                    }
                } else {
                    None
                };
                if let Some((target_uuid, true)) = step.steer_attribution.as_ref() {
                    self.conn
                        .execute(
                            "UPDATE page_records_v2 SET boundary=NULL WHERE thread=?1 AND message_id=?2 AND retained=1",
                            params![thread, target_uuid],
                        )
                        .map_err(sql_error)?;
                }
                let tool = message
                    .and_then(|message| message.tool_use_id.clone())
                    .or_else(|| {
                        header
                            .payload
                            .as_ref()
                            .and_then(|payload| payload.tool_use_id.clone())
                    });
                let event_turn = header.turn_id.as_ref().or_else(|| {
                    header
                        .payload
                        .as_ref()
                        .and_then(|payload| payload.turn_id.as_ref())
                });
                self.conn.execute("INSERT INTO page_records_v2(thread,offset,len,position,turn,kind,message_id,message_type,tool,event,boundary,event_turn) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                    params![thread,offset as i64,len as i64,position,turn,header.kind,message_id,message.and_then(|message|message.kind.as_ref()),tool,header.event,boundary,event_turn]).map_err(sql_error)?;
                records_added += 1;
                if header.event.as_deref() == Some("goal_submission_bound") {
                    if let (Some(bound), Some(payload)) =
                        (header.turn_id.as_deref(), header.payload.as_ref())
                    {
                        for id in [&payload.message_uuid, &payload.display_uuid]
                            .into_iter()
                            .flatten()
                        {
                            let previous:Option<String>=self.conn.query_row("SELECT turn FROM page_records_v2 WHERE thread=?1 AND message_id=?2 AND retained=1 ORDER BY offset LIMIT 1",params![thread,id],|row|row.get(0)).optional().map_err(sql_error)?;
                            if let Some(previous) = previous {
                                affected.insert(previous);
                            }
                            self.conn.execute("UPDATE page_records_v2 SET turn=?3 WHERE thread=?1 AND message_id=?2 AND retained=1",params![thread,id,bound]).map_err(sql_error)?;
                            self.conn.execute("UPDATE history_item_chunks SET turn=?3 WHERE thread=?1 AND (item_id='message:'||?2 OR item_id='output:'||?2)",params![thread,id,bound]).map_err(sql_error)?;
                            self.conn.execute("INSERT INTO history_message_turns(thread,item_id,turn) VALUES(?1,?2,?3) ON CONFLICT(thread,item_id) DO UPDATE SET turn=excluded.turn",params![thread,id,bound]).map_err(sql_error)?;
                            self.conn.execute("UPDATE history_items SET turn=?3 WHERE thread=?1 AND item_id=?2",params![thread,id,bound]).map_err(sql_error)?;
                        }
                    }
                }
                if let Some(id) = &message_id {
                    if let Some(mapped) = &active_context {
                        self.conn.execute("INSERT INTO history_message_turns(thread,item_id,turn) VALUES(?1,?2,?3) ON CONFLICT(thread,item_id) DO UPDATE SET turn=excluded.turn",params![thread,id,mapped]).map_err(sql_error)?;
                    }
                }
                affected.insert(turn.clone());
                if let Some(target) = event_turn {
                    affected.insert(target.clone());
                }
                self.persist_step(thread, &turn, message_id.as_deref(), step)?;
                position += 1;
            }
        }
        let records_us = records_started.elapsed().as_micros() as u64;
        let refresh = self.refresh_turns(thread, &affected, batch.start, rewound, goals_changed)?;
        Ok(projection::ApplyStats {
            records_us,
            records_added,
            turn_delta,
            refresh,
        })
    }
}

fn record_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Record> {
    Ok(Record {
        turn: row.get(0)?,
        message_id: row.get(1)?,
    })
}

#[cfg(test)]
fn page_window(
    ids: &[String],
    cursor: Option<&str>,
    limit: usize,
    desc: bool,
) -> io::Result<(usize, usize, PageEnvelope)> {
    let anchor = cursor
        .map(|cursor| {
            ids.iter()
                .position(|id| id == cursor)
                .ok_or_else(|| invalid_input("unknown history cursor"))
        })
        .transpose()?;
    let (start, end) = if desc {
        let end = anchor.unwrap_or(ids.len());
        (end.saturating_sub(limit), end)
    } else {
        let start = anchor.unwrap_or(0);
        (start, start.saturating_add(limit).min(ids.len()))
    };
    let has_more = if desc { start > 0 } else { end < ids.len() };
    Ok((
        start,
        end,
        PageEnvelope {
            order: if desc { "newest_first" } else { "oldest_first" }.into(),
            limit,
            next_cursor: has_more.then(|| ids[if desc { start } else { end }].clone()),
            has_more,
            backwards_cursor: if desc && end < ids.len() {
                Some(ids[end].clone())
            } else if !desc && start > 0 {
                Some(ids[start - 1].clone())
            } else {
                None
            },
        },
    ))
}
/// Parse a stored revision token back into its 32-byte digest. Tokens are
/// lowercase hex written by this module only; a malformed value is treated as
/// absent so the read degrades to "unknown revision" instead of failing.
pub(crate) fn decode_revision_token(token: &str) -> Option<[u8; 32]> {
    let bytes = token.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (slot, pair) in out.iter_mut().zip(bytes.chunks(2)) {
        let digit = |value: u8| match value {
            b'0'..=b'9' => Some(value - b'0'),
            b'a'..=b'f' => Some(value - b'a' + 10),
            _ => None,
        };
        let (high, low) = (digit(pair[0])?, digit(pair[1])?);
        *slot = (high << 4) | low;
    }
    Some(out)
}

fn oversized(bytes: u64) -> io::Error {
    invalid_input(&format!(
        "decoded message length too large: found at least {bytes} bytes"
    ))
}
fn invalid_input(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn sql_error(error: rusqlite::Error) -> io::Error {
    use rusqlite::ErrorCode;
    let kind = match error.sqlite_error_code() {
        Some(
            ErrorCode::DatabaseCorrupt
            | ErrorCode::NotADatabase
            | ErrorCode::TypeMismatch
            | ErrorCode::ConstraintViolation,
        ) => io::ErrorKind::InvalidData,
        Some(
            ErrorCode::PermissionDenied
            | ErrorCode::ReadOnly
            | ErrorCode::AuthorizationForStatementDenied,
        ) => io::ErrorKind::PermissionDenied,
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => io::ErrorKind::WouldBlock,
        _ => match &error {
            rusqlite::Error::InvalidColumnType(..)
            | rusqlite::Error::IntegralValueOutOfRange(..) => io::ErrorKind::InvalidData,
            _ => io::ErrorKind::Other,
        },
    };
    io::Error::new(kind, error)
}

pub(crate) fn is_sqlite_corruption_error(error: &io::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = error
        .get_ref()
        .map(|inner| inner as &(dyn std::error::Error + 'static));
    while let Some(cause) = current {
        if cause.downcast_ref::<CorruptIndexFileError>().is_some() {
            return true;
        }
        if let Some(rusqlite::Error::SqliteFailure(ffi_err, _)) =
            cause.downcast_ref::<rusqlite::Error>()
        {
            if matches!(
                ffi_err.code,
                rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase
            ) || matches!(
                ffi_err.extended_code,
                rusqlite::ffi::SQLITE_IOERR_SHORT_READ | rusqlite::ffi::SQLITE_IOERR_CORRUPTFS
            ) {
                return true;
            }
        }
        current = cause.source();
    }
    false
}

#[cfg(unix)]
pub(super) fn index_file_identity(path: &Path) -> io::Result<Option<IndexFileIdentity>> {
    use std::os::unix::fs::MetadataExt;
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(IndexFileIdentity {
            dev: metadata.dev(),
            ino: metadata.ino(),
        })),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(windows)]
pub(super) fn index_file_identity(path: &Path) -> io::Result<Option<IndexFileIdentity>> {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_SHARE_DELETE, FILE_SHARE_READ,
        FILE_SHARE_WRITE,
    };

    let open_shared = |share_mode: u32| {
        std::fs::OpenOptions::new()
            .read(true)
            .share_mode(share_mode)
            .open(path)
    };
    let file = match open_shared(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(_) => match open_shared(FILE_SHARE_READ | FILE_SHARE_WRITE) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        },
    };
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    if unsafe { GetFileInformationByHandle(file.as_raw_handle() as _, &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let file_index = ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64;
    Ok(Some(IndexFileIdentity {
        volume_serial_number: info.dwVolumeSerialNumber,
        file_index,
    }))
}

#[cfg(not(any(unix, windows)))]
pub(super) fn index_file_identity(path: &Path) -> io::Result<Option<IndexFileIdentity>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(IndexFileIdentity {
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
