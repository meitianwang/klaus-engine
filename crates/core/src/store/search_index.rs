//! Independent, rebuildable SQLite FTS5 search index (`search-index.sqlite3`).
//!
//! Strictly isolated from `thread-metadata.sqlite3` and `threads-index.sqlite3`.
//! Any corruption quarantines the index file to `*.corrupt.<ts>` and triggers
//! asynchronous rebuild while live queries smoothly fall back to rollout scan.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use tokio::sync::Notify;

use crate::runtime_values::RuntimeString;
use crate::schemas::rollout::{RolloutItem, SessionMeta, SessionRole};
use crate::store::compression;
use crate::store::rollout::parse_rollout_line;
use crate::store::search::{
    decode_search_cursor, encode_search_cursor, extract_item_segments, parse_search_query,
    resolve_enabled_roles, sanitize_visible_text, snippet_with_terms_spans, workdir_matches_roots,
    ExtractedSegment, SessionSearchHit, SessionSearchIndexStatus, SessionSearchOptions,
    SessionSearchPage, DEFAULT_MAX_HITS_PER_SESSION, DEFAULT_SEARCH_BUDGET_MS,
    DEFAULT_SEARCH_LIMIT, MAX_HITS_PER_SESSION, MAX_SEARCH_BUDGET_MS, MAX_SEARCH_LIMIT,
    MAX_SEARCH_LINE_BYTES,
};
use crate::store::session_store::ThreadSummary;
use crate::store::thread_metadata::ThreadMetadataDb;
use crate::types::abort::AbortSignal;

pub const SEARCH_INDEX_FILENAME: &str = "search-index.sqlite3";
const CURRENT_SCHEMA_VERSION: i64 = 2;
const COALESCE_DELAY_MS: u64 = 500;
const BATCH_TX_FILES: usize = 48;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS indexed_files (
    file_key        TEXT PRIMARY KEY,
    thread_id       TEXT NOT NULL,
    subagent_id     TEXT,
    subagent_title  TEXT,
    rollout_path    TEXT NOT NULL,
    file_len        INTEGER NOT NULL,
    file_mtime_ns   INTEGER NOT NULL,
    parsed_offset   INTEGER NOT NULL,
    is_archived     INTEGER NOT NULL DEFAULT 0,
    session_role    TEXT NOT NULL DEFAULT 'main',
    workdir         TEXT,
    title           TEXT NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL DEFAULT 0,
    updated_at      INTEGER NOT NULL DEFAULT 0,
    indexed_at      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_indexed_files_thread ON indexed_files(thread_id);
CREATE INDEX IF NOT EXISTS idx_indexed_files_updated ON indexed_files(is_archived, updated_at DESC);

CREATE TABLE IF NOT EXISTS search_docs (
    doc_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    file_key        TEXT NOT NULL,
    thread_id       TEXT NOT NULL,
    subagent_id     TEXT,
    turn_id         TEXT,
    message_uuid    TEXT,
    role            TEXT NOT NULL,
    created_at      INTEGER NOT NULL,
    is_archived     INTEGER NOT NULL DEFAULT 0,
    session_role    TEXT NOT NULL DEFAULT 'main',
    workdir         TEXT,
    content         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_search_docs_file ON search_docs(file_key);
CREATE INDEX IF NOT EXISTS idx_search_docs_recent ON search_docs(is_archived, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_search_docs_thread_role ON search_docs(thread_id, role);

CREATE VIRTUAL TABLE IF NOT EXISTS search_docs_fts USING fts5(
    content,
    content='search_docs',
    content_rowid='doc_id',
    tokenize='trigram case_sensitive 0'
);

CREATE TRIGGER IF NOT EXISTS search_docs_ai AFTER INSERT ON search_docs BEGIN
    INSERT INTO search_docs_fts(rowid, content) VALUES (new.doc_id, new.content);
END;

CREATE TRIGGER IF NOT EXISTS search_docs_ad AFTER DELETE ON search_docs BEGIN
    INSERT INTO search_docs_fts(search_docs_fts, rowid, content) VALUES('delete', old.doc_id, old.content);
END;

CREATE TRIGGER IF NOT EXISTS search_docs_au AFTER UPDATE ON search_docs BEGIN
    INSERT INTO search_docs_fts(search_docs_fts, rowid, content) VALUES('delete', old.doc_id, old.content);
    INSERT INTO search_docs_fts(rowid, content) VALUES (new.doc_id, new.content);
END;

INSERT INTO search_docs_fts(search_docs_fts, rank) VALUES('automerge', 8);
"#;

pub const SEARCH_FTS5_AUTOMERGE: i64 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    len: u64,
}

struct ExclusiveLease(File);

impl Drop for ExclusiveLease {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.0);
    }
}

fn file_identity(path: &Path) -> io::Result<Option<FileIdentity>> {
    match std::fs::metadata(path) {
        Ok(meta) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                Ok(Some(FileIdentity {
                    dev: meta.dev(),
                    ino: meta.ino(),
                    len: meta.len(),
                }))
            }
            #[cfg(not(unix))]
            {
                Ok(Some(FileIdentity { len: meta.len() }))
            }
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn file_mtime_ns(meta: &std::fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn file_mtime_ms(meta: &std::fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn sql_error(error: rusqlite::Error) -> io::Error {
    if is_rusqlite_corrupt(&error) {
        corrupt_error(error.to_string())
    } else {
        io::Error::other(error.to_string())
    }
}

fn is_rusqlite_corrupt(error: &rusqlite::Error) -> bool {
    match error {
        rusqlite::Error::SqliteFailure(code, msg) => {
            matches!(
                code.code,
                rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase
            ) || msg
                .as_deref()
                .map(|m| {
                    let lower = m.to_ascii_lowercase();
                    lower.contains("malformed")
                        || lower.contains("not a database")
                        || lower.contains("corrupt")
                })
                .unwrap_or(false)
        }
        _ => false,
    }
}

fn corrupt_error(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

pub(crate) fn is_corruption_io_error(error: &io::Error) -> bool {
    if error.kind() == io::ErrorKind::InvalidData {
        return true;
    }
    let lower = error.to_string().to_ascii_lowercase();
    lower.contains("malformed")
        || lower.contains("not a database")
        || lower.contains("corrupt")
        || lower.contains("sqlite_corrupt")
        || lower.contains("sqlite_notadb")
}

fn session_role_str(role: SessionRole) -> &'static str {
    match role {
        SessionRole::Main => "main",
        SessionRole::SideTask => "side_task",
        SessionRole::Companion => "companion",
    }
}

fn base_indexable_roles() -> HashSet<&'static str> {
    [
        "user",
        "assistant",
        "tool_result",
        "summary",
        "thinking",
        "tool_use",
    ]
    .into_iter()
    .collect()
}

fn fts5_escape_term(term: &str) -> String {
    let mut out = String::with_capacity(term.len() + 2);
    out.push('"');
    for ch in term.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

fn build_fts5_match_expr(terms: &[String]) -> String {
    terms
        .iter()
        .map(|t| fts5_escape_term(t))
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Debug, Clone)]
pub(crate) struct DiscoveredRollout {
    pub file_key: String,
    pub thread_id: String,
    pub subagent_id: Option<String>,
    pub subagent_title: Option<String>,
    pub rollout_path: PathBuf,
    pub is_archived: bool,
    pub file_len: i64,
    pub file_mtime_ns: i64,
    pub file_mtime_ms: i64,
}

#[derive(Debug, Clone)]
struct IndexedFileState {
    file_key: String,
    rollout_path: String,
    file_len: i64,
    file_mtime_ns: i64,
    parsed_offset: i64,
    is_archived: bool,
    doc_count: i64,
}

/// Synchronous SQLite FTS5 database handle.
pub struct SearchIndexDb {
    path: PathBuf,
    conn: Connection,
    pub(crate) quarantined_on_open: bool,
}

static SEARCH_POOL: super::sqlite::Pool<SearchIndexDb> =
    super::sqlite::Pool::new(|db| (!db.quarantined_on_open).then_some(&db.conn));

pub(super) fn close_pooled_under(dir: &Path) -> io::Result<()> {
    SEARCH_POOL.close_under(dir)
}

#[cfg(test)]
pub(super) fn idle_pooled_under(dir: &Path) -> io::Result<usize> {
    SEARCH_POOL.idle_count_under(dir)
}

impl SearchIndexDb {
    fn pooled(path: &Path) -> io::Result<super::sqlite::Lease<Self>> {
        SEARCH_POOL.checkout(path, || Self::open(path))
    }

    pub fn open(db_path: &Path) -> io::Result<Self> {
        if let Some(parent) = db_path.parent().filter(|p| !p.as_os_str().is_empty()) {
            crate::fs::private_permissions::create_private_dir_all(parent)?;
        }
        let observed = file_identity(db_path)?;
        match Self::open_connection(db_path, false) {
            Ok(conn) => Ok(Self {
                path: db_path.to_path_buf(),
                conn,
                quarantined_on_open: false,
            }),
            Err(err) if is_corruption_io_error(&err) => {
                let conn = Self::quarantine_and_reopen_locked(db_path, observed)?;
                Ok(Self {
                    path: db_path.to_path_buf(),
                    conn,
                    quarantined_on_open: true,
                })
            }
            Err(err) => Err(err),
        }
    }

    fn open_lock_file(db_path: &Path) -> io::Result<File> {
        let mut lock_path = db_path.as_os_str().to_os_string();
        lock_path.push(".lock");
        crate::fs::private_permissions::private_std_open_options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
    }

    fn open_connection(db_path: &Path, holds_lock: bool) -> io::Result<Connection> {
        if !super::sqlite::has_valid_header(db_path)? {
            return Err(corrupt_error(
                "invalid sqlite database header in search index",
            ));
        }
        let created = crate::fs::private_permissions::prepare_private_sqlite_file(db_path)?;
        let conn = Connection::open(db_path).map_err(sql_error)?;
        conn.busy_timeout(Duration::from_millis(5000))
            .map_err(sql_error)?;
        crate::store::sqlite::configure_journal(&conn).map_err(sql_error)?;
        conn.pragma_update(None, "temp_store", "MEMORY")
            .map_err(sql_error)?;
        conn.pragma_update(None, "cache_size", -16000)
            .map_err(sql_error)?;

        let mut version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(sql_error)?;
        if !(0..=CURRENT_SCHEMA_VERSION).contains(&version) {
            return Err(corrupt_error(format!(
                "unsupported search index schema version {version}"
            )));
        }
        if version < CURRENT_SCHEMA_VERSION {
            let _lease = if holds_lock {
                None
            } else {
                let lock = Self::open_lock_file(db_path)?;
                fs2::FileExt::lock_exclusive(&lock)?;
                version = conn
                    .pragma_query_value(None, "user_version", |row| row.get(0))
                    .map_err(sql_error)?;
                if !(0..=CURRENT_SCHEMA_VERSION).contains(&version) {
                    return Err(corrupt_error(format!(
                        "unsupported search index schema version {version}"
                    )));
                }
                Some(ExclusiveLease(lock))
            };
            if version < CURRENT_SCHEMA_VERSION {
                conn.execute_batch(SCHEMA_SQL).map_err(sql_error)?;
                conn.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)
                    .map_err(sql_error)?;
            }
        }

        let core_tables: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('indexed_files','search_docs','search_docs_fts')",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        if core_tables != 3 {
            return Err(corrupt_error("search index missing required tables"));
        }
        Self::ensure_fts5_automerge(&conn, db_path, holds_lock)?;
        crate::fs::private_permissions::tighten_sqlite_files(db_path, created)?;
        Ok(conn)
    }

    /// Raise FTS5 `automerge` threshold from the SQLite default (4) to 8 to
    /// reduce write amplification on incremental indexing without altering
    /// `user_version` or table schemas.
    fn ensure_fts5_automerge(
        conn: &Connection,
        db_path: &Path,
        holds_lock: bool,
    ) -> io::Result<()> {
        let current: Option<i64> = conn
            .query_row(
                "SELECT CAST(v AS INTEGER) FROM search_docs_fts_config WHERE k='automerge'",
                [],
                |row| row.get(0),
            )
            .optional()
            .unwrap_or(None);
        if current == Some(SEARCH_FTS5_AUTOMERGE) {
            return Ok(());
        }
        let _lease = if holds_lock {
            None
        } else {
            let lock = Self::open_lock_file(db_path)?;
            match fs2::FileExt::try_lock_exclusive(&lock) {
                Ok(()) => Some(ExclusiveLease(lock)),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(err) => return Err(err),
            }
        };
        let _ = conn.execute(
            "INSERT INTO search_docs_fts(search_docs_fts, rank) VALUES('automerge', ?1)",
            params![SEARCH_FTS5_AUTOMERGE],
        );
        Ok(())
    }

    pub(crate) fn quarantine_corrupt_files(db_path: &Path) -> io::Result<()> {
        let lock = Self::open_lock_file(db_path)?;
        fs2::FileExt::lock_exclusive(&lock)?;
        let _lease = ExclusiveLease(lock);
        Self::quarantine_files_under_lock(db_path)
    }

    fn quarantine_files_under_lock(db_path: &Path) -> io::Result<()> {
        SEARCH_POOL.evict(db_path)?;
        let ts = now_epoch_ms();
        let suffixes = ["", "-wal", "-shm"];
        for suffix in suffixes {
            let mut src = db_path.as_os_str().to_os_string();
            src.push(suffix);
            let src_path = PathBuf::from(&src);
            if src_path.exists() {
                let mut dst = db_path.as_os_str().to_os_string();
                dst.push(format!("{suffix}.corrupt.{ts}"));
                let _ = std::fs::rename(&src_path, PathBuf::from(dst));
            }
        }
        Ok(())
    }

    fn quarantine_and_reopen_locked(
        db_path: &Path,
        observed: Option<FileIdentity>,
    ) -> io::Result<Connection> {
        let lock = Self::open_lock_file(db_path)?;
        fs2::FileExt::lock_exclusive(&lock)?;
        let _lease = ExclusiveLease(lock);

        let current = file_identity(db_path)?;
        if observed.is_some() && current != observed {
            if let Ok(conn) = Self::open_connection(db_path, true) {
                return Ok(conn);
            }
        }
        Self::quarantine_files_under_lock(db_path)?;
        Self::open_connection(db_path, true)
    }

    fn tighten_files(&self) {
        let _ = crate::fs::private_permissions::tighten_sqlite_files(&self.path, true);
    }

    pub fn indexed_file_count(&self) -> io::Result<usize> {
        let count: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM indexed_files WHERE subagent_id IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(sql_error)?;
        Ok(count.max(0) as usize)
    }

    pub fn indexed_thread_ids(&self) -> io::Result<HashSet<String>> {
        let mut stmt = self
            .conn
            .prepare("SELECT thread_id FROM indexed_files WHERE subagent_id IS NULL")
            .map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql_error)?;
        let mut set = HashSet::new();
        for row in rows {
            set.insert(row.map_err(sql_error)?);
        }
        Ok(set)
    }

    fn load_indexed_map(&self) -> io::Result<HashMap<String, IndexedFileState>> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT f.file_key, f.rollout_path, f.file_len, f.file_mtime_ns,
                        f.parsed_offset, f.is_archived,
                        (SELECT COUNT(*) FROM search_docs d WHERE d.file_key = f.file_key) AS doc_count
                 FROM indexed_files f",
            )
            .map_err(sql_error)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(IndexedFileState {
                    file_key: row.get(0)?,
                    rollout_path: row.get(1)?,
                    file_len: row.get(2)?,
                    file_mtime_ns: row.get(3)?,
                    parsed_offset: row.get(4)?,
                    is_archived: row.get::<_, i64>(5)? != 0,
                    doc_count: row.get(6)?,
                })
            })
            .map_err(sql_error)?;
        let mut map = HashMap::new();
        for row in rows {
            let item = row.map_err(sql_error)?;
            map.insert(item.file_key.clone(), item);
        }
        Ok(map)
    }

    fn load_indexed_for_threads(
        &self,
        thread_ids: &HashMap<String, DirtyMode>,
    ) -> io::Result<HashMap<String, IndexedFileState>> {
        let mut stmt = self
            .conn
            .prepare_cached(
                "SELECT f.file_key, f.rollout_path, f.file_len, f.file_mtime_ns,
                        f.parsed_offset, f.is_archived,
                        (SELECT COUNT(*) FROM search_docs d WHERE d.file_key = f.file_key) AS doc_count
                 FROM indexed_files f
                 WHERE f.thread_id = ?1",
            )
            .map_err(sql_error)?;
        let mut map = HashMap::new();
        for thread_id in thread_ids.keys() {
            let rows = stmt
                .query_map(params![thread_id], |row| {
                    Ok(IndexedFileState {
                        file_key: row.get(0)?,
                        rollout_path: row.get(1)?,
                        file_len: row.get(2)?,
                        file_mtime_ns: row.get(3)?,
                        parsed_offset: row.get(4)?,
                        is_archived: row.get::<_, i64>(5)? != 0,
                        doc_count: row.get(6)?,
                    })
                })
                .map_err(sql_error)?;
            for row in rows {
                let item = row.map_err(sql_error)?;
                map.insert(item.file_key.clone(), item);
            }
        }
        Ok(map)
    }

    fn prune_keys(&mut self, stale: &[String]) -> io::Result<usize> {
        if stale.is_empty() {
            return Ok(0);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        {
            let mut del_docs = tx
                .prepare_cached("DELETE FROM search_docs WHERE file_key = ?1")
                .map_err(sql_error)?;
            let mut del_file = tx
                .prepare_cached("DELETE FROM indexed_files WHERE file_key = ?1")
                .map_err(sql_error)?;
            for key in stale {
                del_docs.execute(params![key]).map_err(sql_error)?;
                del_file.execute(params![key]).map_err(sql_error)?;
            }
        }
        tx.commit().map_err(sql_error)?;
        self.tighten_files();
        Ok(stale.len())
    }

    /// O(1) title update without re-reading the rollout file.
    pub fn update_title(&mut self, thread_id: &str, new_title: &str) -> io::Result<()> {
        let cleaned = sanitize_visible_text(new_title);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        let row_meta: Option<(String, i64, i64, String, Option<String>)> = tx
            .query_row(
                "SELECT file_key, created_at, is_archived, session_role, workdir
                 FROM indexed_files WHERE thread_id = ?1 AND subagent_id IS NULL",
                params![thread_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()
            .map_err(sql_error)?;
        if let Some((file_key, created_at, is_archived, session_role, workdir)) = row_meta {
            tx.execute(
                "UPDATE indexed_files SET title = ?1, indexed_at = ?2 WHERE file_key = ?3",
                params![cleaned, now_epoch_ms(), file_key],
            )
            .map_err(sql_error)?;
            tx.execute(
                "DELETE FROM search_docs WHERE file_key = ?1 AND role = 'title'",
                params![file_key],
            )
            .map_err(sql_error)?;
            if !cleaned.is_empty() {
                tx.execute(
                    "INSERT INTO search_docs
                     (file_key, thread_id, subagent_id, turn_id, message_uuid, role, created_at, is_archived, session_role, workdir, content)
                     VALUES (?1, ?2, NULL, NULL, NULL, 'title', ?3, ?4, ?5, ?6, ?7)",
                    params![
                        file_key,
                        thread_id,
                        created_at,
                        is_archived,
                        session_role,
                        workdir,
                        cleaned
                    ],
                )
                .map_err(sql_error)?;
            }
        }
        tx.commit().map_err(sql_error)?;
        self.tighten_files();
        Ok(())
    }

    /// O(1) archive/unarchive update across main thread + subagent rows.
    pub fn set_archived(
        &mut self,
        thread_id: &str,
        is_archived: bool,
        new_rollout_path: Option<&str>,
    ) -> io::Result<()> {
        let flag = if is_archived { 1i64 } else { 0i64 };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        if let Some(path) = new_rollout_path {
            tx.execute(
                "UPDATE indexed_files SET is_archived = ?1, rollout_path = ?2, indexed_at = ?3
                 WHERE thread_id = ?4 AND subagent_id IS NULL",
                params![flag, path, now_epoch_ms(), thread_id],
            )
            .map_err(sql_error)?;
        }
        tx.execute(
            "UPDATE indexed_files SET is_archived = ?1, indexed_at = ?2 WHERE thread_id = ?3",
            params![flag, now_epoch_ms(), thread_id],
        )
        .map_err(sql_error)?;
        tx.execute(
            "UPDATE search_docs SET is_archived = ?1 WHERE thread_id = ?2",
            params![flag, thread_id],
        )
        .map_err(sql_error)?;
        tx.commit().map_err(sql_error)?;
        self.tighten_files();
        Ok(())
    }

    /// O(1) thread ID rename across `indexed_files` and `search_docs`.
    pub fn rename_thread(
        &mut self,
        old_thread_id: &str,
        new_thread_id: &str,
        new_rollout_path: &str,
    ) -> io::Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        // Delete any pre-existing rows for the destination id to avoid key conflict.
        tx.execute(
            "DELETE FROM search_docs WHERE thread_id = ?1",
            params![new_thread_id],
        )
        .map_err(sql_error)?;
        tx.execute(
            "DELETE FROM indexed_files WHERE thread_id = ?1",
            params![new_thread_id],
        )
        .map_err(sql_error)?;
        tx.execute(
            "UPDATE indexed_files
             SET file_key = CASE WHEN subagent_id IS NULL THEN ?1 ELSE ?1 || '::subagent::' || subagent_id END,
                 thread_id = ?1,
                 rollout_path = CASE WHEN subagent_id IS NULL THEN ?2 ELSE rollout_path END,
                 indexed_at = ?3
             WHERE thread_id = ?4",
            params![new_thread_id, new_rollout_path, now_epoch_ms(), old_thread_id],
        )
        .map_err(sql_error)?;
        tx.execute(
            "UPDATE search_docs
             SET file_key = CASE WHEN subagent_id IS NULL THEN ?1 ELSE ?1 || '::subagent::' || subagent_id END,
                 thread_id = ?1
             WHERE thread_id = ?2",
            params![new_thread_id, old_thread_id],
        )
        .map_err(sql_error)?;
        tx.commit().map_err(sql_error)?;
        self.tighten_files();
        Ok(())
    }

    /// Cascade delete all indexed rows for a thread.
    pub fn delete_thread(&mut self, thread_id: &str) -> io::Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        tx.execute(
            "DELETE FROM search_docs WHERE thread_id = ?1",
            params![thread_id],
        )
        .map_err(sql_error)?;
        tx.execute(
            "DELETE FROM indexed_files WHERE thread_id = ?1",
            params![thread_id],
        )
        .map_err(sql_error)?;
        tx.commit().map_err(sql_error)?;
        self.tighten_files();
        Ok(())
    }

    /// Upsert a batch of parsed files inside a single SQLite transaction.
    fn apply_batch(&mut self, items: &[PreparedFileUpdate]) -> io::Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let now = now_epoch_ms();
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql_error)?;
        {
            let mut del_docs = tx
                .prepare_cached("DELETE FROM search_docs WHERE file_key = ?1")
                .map_err(sql_error)?;
            let mut ins_doc = tx
                .prepare_cached(
                    "INSERT INTO search_docs
                     (file_key, thread_id, subagent_id, turn_id, message_uuid, role, created_at, is_archived, session_role, workdir, content)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                )
                .map_err(sql_error)?;
            let mut upsert_file = tx
                .prepare_cached(
                    "INSERT INTO indexed_files
                     (file_key, thread_id, subagent_id, subagent_title, rollout_path, file_len, file_mtime_ns, parsed_offset, is_archived, session_role, workdir, title, created_at, updated_at, indexed_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
                     ON CONFLICT(file_key) DO UPDATE SET
                       thread_id = excluded.thread_id,
                       subagent_id = excluded.subagent_id,
                       subagent_title = excluded.subagent_title,
                       rollout_path = excluded.rollout_path,
                       file_len = excluded.file_len,
                       file_mtime_ns = excluded.file_mtime_ns,
                       parsed_offset = excluded.parsed_offset,
                       is_archived = excluded.is_archived,
                       session_role = excluded.session_role,
                       workdir = excluded.workdir,
                       title = excluded.title,
                       created_at = excluded.created_at,
                       updated_at = excluded.updated_at,
                       indexed_at = excluded.indexed_at",
                )
                .map_err(sql_error)?;
            let mut update_meta_only = tx
                .prepare_cached(
                    "UPDATE indexed_files
                     SET rollout_path = ?1, file_len = ?2, file_mtime_ns = ?3, parsed_offset = ?4,
                         is_archived = ?5, updated_at = ?6, indexed_at = ?7
                     WHERE file_key = ?8",
                )
                .map_err(sql_error)?;

            for item in items {
                let archived_i = if item.is_archived { 1i64 } else { 0i64 };
                match &item.mode {
                    PreparedMode::FullReplace {
                        title,
                        session_role,
                        workdir,
                        created_at,
                        segments,
                    } => {
                        del_docs
                            .execute(params![item.file_key])
                            .map_err(sql_error)?;
                        if item.subagent_id.is_none() && !title.is_empty() {
                            ins_doc
                                .execute(params![
                                    item.file_key,
                                    item.thread_id,
                                    item.subagent_id,
                                    Option::<&str>::None,
                                    Option::<&str>::None,
                                    "title",
                                    *created_at,
                                    archived_i,
                                    *session_role,
                                    workdir.as_deref(),
                                    title,
                                ])
                                .map_err(sql_error)?;
                        }
                        for seg in segments {
                            let ts = seg.matched_at.unwrap_or(item.updated_at);
                            ins_doc
                                .execute(params![
                                    item.file_key,
                                    item.thread_id,
                                    item.subagent_id,
                                    seg.turn_id.as_deref(),
                                    seg.message_uuid.as_deref(),
                                    seg.role,
                                    ts,
                                    archived_i,
                                    *session_role,
                                    workdir.as_deref(),
                                    seg.text,
                                ])
                                .map_err(sql_error)?;
                        }
                        upsert_file
                            .execute(params![
                                item.file_key,
                                item.thread_id,
                                item.subagent_id,
                                item.subagent_title,
                                item.rollout_path,
                                item.file_len,
                                item.file_mtime_ns,
                                item.parsed_offset,
                                archived_i,
                                *session_role,
                                workdir.as_deref(),
                                title,
                                *created_at,
                                item.updated_at,
                                now,
                            ])
                            .map_err(sql_error)?;
                    }
                    PreparedMode::IncrementalAppend {
                        session_role,
                        workdir,
                        segments,
                    } => {
                        for seg in segments {
                            let ts = seg.matched_at.unwrap_or(item.updated_at);
                            ins_doc
                                .execute(params![
                                    item.file_key,
                                    item.thread_id,
                                    item.subagent_id,
                                    seg.turn_id.as_deref(),
                                    seg.message_uuid.as_deref(),
                                    seg.role,
                                    ts,
                                    archived_i,
                                    *session_role,
                                    workdir.as_deref(),
                                    seg.text,
                                ])
                                .map_err(sql_error)?;
                        }
                        update_meta_only
                            .execute(params![
                                item.rollout_path,
                                item.file_len,
                                item.file_mtime_ns,
                                item.parsed_offset,
                                archived_i,
                                item.updated_at,
                                now,
                                item.file_key,
                            ])
                            .map_err(sql_error)?;
                    }
                }
            }
        }
        tx.commit().map_err(sql_error)?;
        self.tighten_files();
        Ok(())
    }

    fn prune_missing_keys(&mut self, live_keys: &HashSet<String>) -> io::Result<usize> {
        let existing = self.load_indexed_map()?;
        let stale: Vec<String> = existing
            .into_keys()
            .filter(|k| !live_keys.contains(k))
            .collect();
        self.prune_keys(&stale)
    }

    /// Deterministic 3-route query execution:
    /// - Route A (`long_terms` only): FTS5 `trigram` fast path (`backend = "fts5"`).
    /// - Route B (`long_terms` + `short_terms`): FTS5 narrowing + exact Rust check (`backend = "hybrid"`).
    /// - Route C (`short_terms` only, e.g. 1-2 char CJK or symbols): indexed `search_docs`
    ///   recency scan without touching JSONL/zstd (`backend = "hybrid"`).
    pub fn query(
        &self,
        options: &SessionSearchOptions,
        metadata_db: Option<&ThreadMetadataDb>,
        signal: &AbortSignal,
    ) -> io::Result<SessionSearchPage> {
        let started = Instant::now();
        let raw_query = options.query.try_to_utf8().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "session search query must be Unicode text",
            )
        })?;
        let parsed = parse_search_query(&raw_query);
        if parsed.all_terms.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "session search query must not be empty",
            ));
        }

        let limit = options
            .limit
            .unwrap_or(DEFAULT_SEARCH_LIMIT)
            .min(MAX_SEARCH_LIMIT);
        let enabled_roles = resolve_enabled_roles(options.roles.as_deref())?;
        let cursor_anchor = match &options.cursor {
            Some(raw) => {
                let s = raw.try_to_utf8().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "cursor must be valid UTF-8")
                })?;
                let t = s.trim();
                if t.is_empty() {
                    None
                } else {
                    Some(decode_search_cursor(t)?)
                }
            }
            None => None,
        };
        let budget_ms = options
            .budget_ms
            .unwrap_or(DEFAULT_SEARCH_BUDGET_MS)
            .clamp(1, MAX_SEARCH_BUDGET_MS);
        let budget = Duration::from_millis(budget_ms);
        let max_hits_per_session = options
            .max_hits_per_session
            .unwrap_or(DEFAULT_MAX_HITS_PER_SESSION)
            .clamp(1, MAX_HITS_PER_SESSION);

        if limit == 0 {
            return Ok(SessionSearchPage {
                backend: RuntimeString::from("fts5"),
                index_state: RuntimeString::from("ready"),
                elapsed_ms: started.elapsed().as_millis() as u64,
                ..SessionSearchPage::default()
            });
        }

        let archived_only = options.archived_only == Some(true);
        let include_archived = archived_only || options.include_archived == Some(true);
        let requested_role = options.role.unwrap_or(SessionRole::Main);
        let role_filter = session_role_str(requested_role);

        let mut workdir_roots: Vec<String> = Vec::new();
        if let Some(cwds) = &options.cwds {
            for p in cwds {
                if let Ok(s) = p.as_runtime_string().try_to_utf8() {
                    if !s.trim().is_empty() {
                        workdir_roots.push(s.trim().to_string());
                    }
                }
            }
        }
        if let Some(cwd) = &options.cwd {
            if let Ok(s) = cwd.as_runtime_string().try_to_utf8() {
                if !s.trim().is_empty() {
                    workdir_roots.push(s.trim().to_string());
                }
            }
        }

        let is_fts_route = !parsed.long_terms.is_empty();
        let backend_name = if parsed.short_terms.is_empty() {
            "fts5"
        } else {
            "hybrid"
        };

        let archive_clause = if archived_only {
            "d.is_archived = 1"
        } else if include_archived {
            "1 = 1"
        } else {
            "d.is_archived = 0"
        };

        let mut grouped: HashMap<(String, Option<String>), SessionHitGroup> = HashMap::new();
        let mut complete = true;

        if is_fts_route {
            // Route A & Route B: FTS5 trigram fast path (+ Rust short-term verification for Route B).
            let match_expr = build_fts5_match_expr(&parsed.long_terms);
            let candidate_cap = (limit * 30).clamp(600, 4000) as i64;
            let sql = format!(
                "SELECT d.file_key, d.thread_id, d.subagent_id, d.turn_id, d.message_uuid,
                        d.role, d.created_at, d.is_archived, d.workdir, d.content,
                        f.title, f.created_at, f.updated_at, f.subagent_title,
                        bm25(search_docs_fts) AS rank
                 FROM search_docs_fts
                 JOIN search_docs d ON d.doc_id = search_docs_fts.rowid
                 JOIN indexed_files f ON f.file_key = d.file_key
                 WHERE search_docs_fts MATCH ?1
                   AND d.session_role = ?2
                   AND {archive_clause}
                 ORDER BY f.updated_at DESC, rank ASC
                 LIMIT ?3"
            );
            let mut stmt = self.conn.prepare(&sql).map_err(sql_error)?;
            let mut rows = stmt
                .query(params![match_expr, role_filter, candidate_cap])
                .map_err(sql_error)?;
            let mut scanned = 0usize;
            while let Some(row) = rows.next().map_err(sql_error)? {
                scanned += 1;
                if scanned.is_multiple_of(64) {
                    if signal.is_cancelled() {
                        return Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "session_search_cancelled",
                        ));
                    }
                    if started.elapsed() >= budget {
                        complete = false;
                        break;
                    }
                }
                let doc_role: String = row.get(5).map_err(sql_error)?;
                if !enabled_roles.contains(doc_role.as_str()) {
                    continue;
                }
                let doc_created_at: i64 = row.get(6).map_err(sql_error)?;
                let file_updated_at: i64 = row.get(12).map_err(sql_error)?;
                let effective_ts = if doc_created_at > 0 {
                    doc_created_at
                } else {
                    file_updated_at
                };
                if let Some(since) = options.since_ms {
                    if effective_ts < since {
                        continue;
                    }
                }
                if let Some(until) = options.until_ms {
                    if effective_ts > until {
                        continue;
                    }
                }
                let workdir: Option<String> = row.get(8).map_err(sql_error)?;
                if !workdir_roots.is_empty()
                    && !workdir_matches_roots(workdir.as_deref().unwrap_or(""), &workdir_roots)
                {
                    continue;
                }
                let thread_id: String = row.get(1).map_err(sql_error)?;
                if let Some((cursor_ts, ref cursor_id)) = cursor_anchor {
                    if file_updated_at > cursor_ts
                        || (file_updated_at == cursor_ts
                            && thread_id.as_str() >= cursor_id.as_str())
                    {
                        continue;
                    }
                }
                let content: String = row.get(9).map_err(sql_error)?;
                let Some((snippet, spans)) = snippet_with_terms_spans(&content, &parsed.all_terms)
                else {
                    continue;
                };

                let subagent_id: Option<String> = row.get(2).map_err(sql_error)?;
                let turn_id: Option<String> = row.get(3).map_err(sql_error)?;
                let message_uuid: Option<String> = row.get(4).map_err(sql_error)?;
                let is_archived = row.get::<_, i64>(7).map_err(sql_error)? != 0;
                let file_title: String = row.get(10).map_err(sql_error)?;
                let file_created_at: i64 = row.get(11).map_err(sql_error)?;
                let subagent_title: Option<String> = row.get(13).map_err(sql_error)?;
                let bm25_rank: f64 = row.get(14).map_err(sql_error)?;

                let key = (thread_id.clone(), subagent_id.clone());
                let group = grouped.entry(key).or_insert_with(|| SessionHitGroup {
                    thread_id,
                    subagent_id,
                    subagent_title,
                    title: file_title,
                    workdir,
                    created_at: file_created_at,
                    updated_at: file_updated_at,
                    is_archived,
                    total_matches: 0,
                    candidates: Vec::new(),
                });
                group.total_matches += 1;
                group.candidates.push(HitCandidate {
                    role: doc_role,
                    snippet,
                    spans,
                    turn_id,
                    message_uuid,
                    matched_at: effective_ts,
                    bm25_rank,
                });
            }
        } else {
            // Route C: 1-2 char short terms / pure symbols — stream `search_docs` in
            // `idx_search_docs_recent` order WITHOUT joining `indexed_files` per row.
            let sql = format!(
                "SELECT d.file_key, d.thread_id, d.subagent_id, d.turn_id, d.message_uuid,
                        d.role, d.created_at, d.is_archived, d.workdir, d.content
                 FROM search_docs d
                 WHERE d.session_role = ?1
                   AND {archive_clause}
                 ORDER BY d.is_archived ASC, d.created_at DESC"
            );
            let mut stmt = self.conn.prepare(&sql).map_err(sql_error)?;
            let mut rows = stmt.query(params![role_filter]).map_err(sql_error)?;
            let mut scanned = 0usize;
            let mut matched_file_keys: HashSet<String> = HashSet::new();
            let mut raw_hits: Vec<RouteCRow> = Vec::new();
            // Stop once we have plenty of distinct sessions to fill limit + 1 + buffer.
            let session_cap = (limit + 1).saturating_mul(3).max(64);
            let mut distinct_sessions: HashSet<(String, Option<String>)> = HashSet::new();

            while let Some(row) = rows.next().map_err(sql_error)? {
                scanned += 1;
                if scanned.is_multiple_of(64) {
                    if signal.is_cancelled() {
                        return Err(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "session_search_cancelled",
                        ));
                    }
                    if started.elapsed() >= budget {
                        complete = false;
                        break;
                    }
                }
                let doc_role: String = row.get(5).map_err(sql_error)?;
                if !enabled_roles.contains(doc_role.as_str()) {
                    continue;
                }
                let doc_created_at: i64 = row.get(6).map_err(sql_error)?;
                if let Some(since) = options.since_ms {
                    if doc_created_at < since {
                        continue;
                    }
                }
                if let Some(until) = options.until_ms {
                    if doc_created_at > until {
                        continue;
                    }
                }
                let workdir: Option<String> = row.get(8).map_err(sql_error)?;
                if !workdir_roots.is_empty()
                    && !workdir_matches_roots(workdir.as_deref().unwrap_or(""), &workdir_roots)
                {
                    continue;
                }
                let content: String = row.get(9).map_err(sql_error)?;
                let Some((snippet, spans)) = snippet_with_terms_spans(&content, &parsed.all_terms)
                else {
                    continue;
                };

                let file_key: String = row.get(0).map_err(sql_error)?;
                let thread_id: String = row.get(1).map_err(sql_error)?;
                let subagent_id: Option<String> = row.get(2).map_err(sql_error)?;
                let turn_id: Option<String> = row.get(3).map_err(sql_error)?;
                let message_uuid: Option<String> = row.get(4).map_err(sql_error)?;
                let is_archived = row.get::<_, i64>(7).map_err(sql_error)? != 0;

                matched_file_keys.insert(file_key.clone());
                distinct_sessions.insert((thread_id.clone(), subagent_id.clone()));
                raw_hits.push(RouteCRow {
                    file_key,
                    thread_id,
                    subagent_id,
                    turn_id,
                    message_uuid,
                    role: doc_role,
                    created_at: doc_created_at,
                    is_archived,
                    workdir,
                    snippet,
                    spans,
                });

                if distinct_sessions.len() >= session_cap && raw_hits.len() >= session_cap * 2 {
                    break;
                }
            }

            // Look up file metadata only for matched files (O(matched_files)).
            let mut meta_map: HashMap<String, (String, i64, i64, Option<String>)> = HashMap::new();
            let mut meta_stmt = self
                .conn
                .prepare_cached(
                    "SELECT title, created_at, updated_at, subagent_title FROM indexed_files WHERE file_key = ?1",
                )
                .map_err(sql_error)?;
            for fk in &matched_file_keys {
                if let Some(info) = meta_stmt
                    .query_row(params![fk], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    })
                    .optional()
                    .map_err(sql_error)?
                {
                    meta_map.insert(fk.clone(), info);
                }
            }

            for hit in raw_hits {
                let (file_title, file_created_at, file_updated_at, subagent_title) = meta_map
                    .get(&hit.file_key)
                    .cloned()
                    .unwrap_or_else(|| (String::new(), hit.created_at, hit.created_at, None));
                if let Some((cursor_ts, ref cursor_id)) = cursor_anchor {
                    if file_updated_at > cursor_ts
                        || (file_updated_at == cursor_ts
                            && hit.thread_id.as_str() >= cursor_id.as_str())
                    {
                        continue;
                    }
                }
                let key = (hit.thread_id.clone(), hit.subagent_id.clone());
                let group = grouped.entry(key).or_insert_with(|| SessionHitGroup {
                    thread_id: hit.thread_id,
                    subagent_id: hit.subagent_id,
                    subagent_title,
                    title: file_title,
                    workdir: hit.workdir,
                    created_at: file_created_at,
                    updated_at: file_updated_at,
                    is_archived: hit.is_archived,
                    total_matches: 0,
                    candidates: Vec::new(),
                });
                group.total_matches += 1;
                group.candidates.push(HitCandidate {
                    role: hit.role,
                    snippet: hit.snippet,
                    spans: hit.spans,
                    turn_id: hit.turn_id,
                    message_uuid: hit.message_uuid,
                    matched_at: hit.created_at,
                    bm25_rank: 0.0,
                });
            }
        }

        // Order groups by updated_at DESC, thread_id DESC for deterministic keyset pagination.
        let mut groups: Vec<SessionHitGroup> = grouped.into_values().collect();
        groups.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| b.thread_id.cmp(&a.thread_id))
        });

        let mut items: Vec<SessionSearchHit> = Vec::new();
        let mut sessions_returned = 0usize;
        let mut has_more = !complete;
        let mut last_returned_key: Option<(i64, String)> = None;

        for mut group in groups {
            if sessions_returned >= limit {
                has_more = true;
                break;
            }
            // Prefer title match first, then most recent / best bm25 rank.
            group.candidates.sort_by(|a, b| {
                let a_title = a.role == "title";
                let b_title = b.role == "title";
                b_title
                    .cmp(&a_title)
                    .then_with(|| b.matched_at.cmp(&a.matched_at))
                    .then_with(|| {
                        a.bm25_rank
                            .partial_cmp(&b.bm25_rank)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
            });

            let mut summary = ThreadSummary {
                id: RuntimeString::from(group.thread_id.clone()),
                created_at: group.created_at,
                updated_at: group.updated_at,
                cwd: RuntimeString::from(group.workdir.clone().unwrap_or_default()),
                model: RuntimeString::default(),
                title: if group.title.is_empty() {
                    None
                } else {
                    Some(RuntimeString::from(group.title.clone()))
                },
                archived: Some(group.is_archived),
                role: requested_role,
                parent_thread_id: None,
                forked_from_id: None,
                host_metadata: None,
            };
            // Always verify authoritative title/metadata from `thread-metadata.sqlite3`
            // so stale index titles can never flash in results.
            if let Some(meta_db) = metadata_db {
                let _ = meta_db.overlay_summary(&mut summary);
            }
            if summary.role != requested_role {
                continue;
            }
            // If the ONLY match was a stale title that no longer matches the authoritative
            // title, skip it.
            let auth_title_utf8 = summary
                .title
                .as_ref()
                .and_then(|t| t.try_to_utf8().ok())
                .unwrap_or_default();
            group.candidates.retain(|cand| {
                if cand.role != "title" {
                    return true;
                }
                snippet_with_terms_spans(&auth_title_utf8, &parsed.all_terms).is_some()
            });
            if group.candidates.is_empty() {
                continue;
            }

            sessions_returned += 1;
            last_returned_key = Some((group.updated_at, group.thread_id.clone()));

            for cand in group.candidates.into_iter().take(max_hits_per_session) {
                items.push(SessionSearchHit {
                    thread: summary.clone(),
                    role: RuntimeString::from(cand.role),
                    snippet: RuntimeString::from(cand.snippet),
                    highlight_spans: cand.spans,
                    matches: group.total_matches as u64,
                    turn_id: cand.turn_id.map(RuntimeString::from),
                    message_uuid: cand.message_uuid.map(RuntimeString::from),
                    matched_at: if cand.matched_at > 0 {
                        Some(cand.matched_at)
                    } else {
                        None
                    },
                    is_archived: group.is_archived,
                    subagent_id: group.subagent_id.clone().map(RuntimeString::from),
                    subagent_title: group.subagent_title.clone().map(RuntimeString::from),
                });
            }
        }

        let next_cursor = if has_more {
            last_returned_key.map(|(ts, id)| RuntimeString::from(encode_search_cursor(ts, &id)))
        } else {
            None
        };

        Ok(SessionSearchPage {
            items,
            next_cursor,
            has_more,
            complete,
            backend: RuntimeString::from(backend_name),
            index_state: RuntimeString::from("ready"),
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    }
}

struct HitCandidate {
    role: String,
    snippet: String,
    spans: Vec<crate::store::search::HighlightSpan>,
    turn_id: Option<String>,
    message_uuid: Option<String>,
    matched_at: i64,
    bm25_rank: f64,
}

struct SessionHitGroup {
    thread_id: String,
    subagent_id: Option<String>,
    subagent_title: Option<String>,
    title: String,
    workdir: Option<String>,
    created_at: i64,
    updated_at: i64,
    is_archived: bool,
    total_matches: usize,
    candidates: Vec<HitCandidate>,
}

struct RouteCRow {
    file_key: String,
    thread_id: String,
    subagent_id: Option<String>,
    turn_id: Option<String>,
    message_uuid: Option<String>,
    role: String,
    created_at: i64,
    is_archived: bool,
    workdir: Option<String>,
    snippet: String,
    spans: Vec<crate::store::search::HighlightSpan>,
}

struct PreparedFileUpdate {
    file_key: String,
    thread_id: String,
    subagent_id: Option<String>,
    subagent_title: Option<String>,
    rollout_path: String,
    file_len: i64,
    file_mtime_ns: i64,
    parsed_offset: i64,
    is_archived: bool,
    updated_at: i64,
    mode: PreparedMode,
}

enum PreparedMode {
    FullReplace {
        title: String,
        session_role: &'static str,
        workdir: Option<String>,
        created_at: i64,
        segments: Vec<ExtractedSegment>,
    },
    IncrementalAppend {
        session_role: &'static str,
        workdir: Option<String>,
        segments: Vec<ExtractedSegment>,
    },
}

/// Buffer size for streaming rollout readers in `search_index`.
const SEARCH_STREAM_BUF_BYTES: usize = 64 * 1024;

/// Read the next `\n`-delimited line from `reader` into `buf` without
/// allocating beyond `max_bytes`.
///
/// Returns:
/// - `Ok(None)` at EOF (0 bytes consumed),
/// - `Ok(Some(false))` when the line exceeded `max_bytes` (the remainder up to
///   `\n` has been drained and `buf` is empty),
/// - `Ok(Some(true))` when a line of length `<= max_bytes` is placed in `buf`.
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> io::Result<Option<bool>> {
    buf.clear();
    let mut any_bytes = false;
    let mut exceeded = false;
    loop {
        let available = match reader.fill_buf() {
            Ok(slice) => slice,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if available.is_empty() {
            if !any_bytes {
                return Ok(None);
            }
            return Ok(Some(!exceeded));
        }
        any_bytes = true;
        if let Some(nl) = available.iter().position(|&b| b == b'\n') {
            if !exceeded {
                if buf.len().saturating_add(nl) > max_bytes {
                    exceeded = true;
                    buf.clear();
                } else {
                    buf.extend_from_slice(&available[..nl]);
                }
            }
            reader.consume(nl + 1);
            return Ok(Some(!exceeded));
        }
        let chunk_len = available.len();
        if !exceeded {
            if buf.len().saturating_add(chunk_len) > max_bytes {
                exceeded = true;
                buf.clear();
            } else {
                buf.extend_from_slice(available);
            }
        }
        reader.consume(chunk_len);
    }
}

/// Stream a `BufRead` line-by-line enforcing `MAX_SEARCH_LINE_BYTES`, invoking
/// `on_line` for each non-empty UTF-8 line until EOF or `ControlFlow::Break`.
fn for_each_bounded_line<R: BufRead, F>(reader: &mut R, mut on_line: F) -> io::Result<()>
where
    F: FnMut(&str) -> std::ops::ControlFlow<()>,
{
    let mut buf = Vec::with_capacity(4096);
    while let Some(within_limit) = read_bounded_line(reader, &mut buf, MAX_SEARCH_LINE_BYTES)? {
        if !within_limit || buf.is_empty() {
            continue;
        }
        let line = std::str::from_utf8(&buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        if on_line(line).is_break() {
            break;
        }
    }
    Ok(())
}

/// Stream a rollout file (`.jsonl` or `.jsonl.zst`) line-by-line without
/// loading the entire file into memory.
fn for_each_rollout_line<F>(path: &Path, on_line: F) -> io::Result<()>
where
    F: FnMut(&str) -> std::ops::ControlFlow<()>,
{
    let resolved = compression::resolve(path).unwrap_or_else(|_| path.to_path_buf());
    let file = File::open(&resolved)?;
    let is_zst = resolved
        .file_name()
        .and_then(|n| n.to_str())
        .map(|n| n.ends_with(".zst"))
        .unwrap_or(false);
    if is_zst {
        let decoder = zstd::stream::read::Decoder::new(file)?;
        let mut reader = BufReader::with_capacity(SEARCH_STREAM_BUF_BYTES, decoder);
        for_each_bounded_line(&mut reader, on_line)
    } else {
        let mut reader = BufReader::with_capacity(SEARCH_STREAM_BUF_BYTES, file);
        for_each_bounded_line(&mut reader, on_line)
    }
}

fn read_first_meta_streaming(path: &Path) -> io::Result<Option<SessionMeta>> {
    let mut found = None;
    for_each_rollout_line(path, |line| {
        if let Some(RolloutItem::SessionMeta { meta, .. }) = parse_rollout_line(line) {
            found = Some(meta);
            return std::ops::ControlFlow::Break(());
        }
        std::ops::ControlFlow::Continue(())
    })?;
    Ok(found)
}

fn prepare_file_update(
    file: &DiscoveredRollout,
    prev: Option<&IndexedFileState>,
    force_full: bool,
    meta_db: Option<&ThreadMetadataDb>,
) -> io::Result<Option<PreparedFileUpdate>> {
    let rollout_path_str = file.rollout_path.to_string_lossy().to_string();
    let is_zst = rollout_path_str.ends_with(".zst");

    // Unchanged check: also re-verify non-empty files whose `search_docs`
    // rows are missing so stale/partial index state self-heals on reconcile.
    if !force_full {
        if let Some(p) = prev {
            if p.file_len == file.file_len
                && p.file_mtime_ns == file.file_mtime_ns
                && p.is_archived == file.is_archived
                && p.rollout_path == rollout_path_str
                && (p.doc_count > 0 || file.file_len == 0)
            {
                return Ok(None);
            }
        }
    }

    let allowed_roles = base_indexable_roles();

    // Fast path: incremental tail append on uncompressed `.jsonl` via streaming BufRead.
    if !force_full && !is_zst {
        if let Some(p) = prev {
            if p.doc_count > 0
                && p.parsed_offset > 0
                && file.file_len >= p.parsed_offset
                && p.rollout_path == rollout_path_str
            {
                let mut f = File::open(&file.rollout_path)?;
                f.seek(SeekFrom::Start(p.parsed_offset as u64))?;
                let mut reader = BufReader::with_capacity(SEARCH_STREAM_BUF_BYTES, f);
                let mut has_rollback = false;
                let mut current_turn_id: Option<String> = None;
                let mut current_turn_started_at: Option<i64> = None;
                let mut new_segments = Vec::new();
                for_each_bounded_line(&mut reader, |line| {
                    let Some(item) = parse_rollout_line(line) else {
                        return std::ops::ControlFlow::Continue(());
                    };
                    if matches!(item, RolloutItem::Rollback(_)) {
                        has_rollback = true;
                        return std::ops::ControlFlow::Break(());
                    }
                    if let RolloutItem::TurnContext { ctx } = &item {
                        current_turn_id = ctx
                            .turn_id
                            .as_ref()
                            .and_then(|v| v.try_to_utf8().ok())
                            .filter(|v| !v.is_empty());
                        current_turn_started_at = ctx.started_at_ms;
                        return std::ops::ControlFlow::Continue(());
                    }
                    new_segments.extend(extract_item_segments(
                        &item,
                        current_turn_id.as_deref(),
                        current_turn_started_at,
                        &allowed_roles,
                    ));
                    std::ops::ControlFlow::Continue(())
                })?;
                if file.subagent_id.is_some() {
                    for seg in &mut new_segments {
                        seg.role = "subagent";
                    }
                }
                if !has_rollback {
                    let mut role = SessionRole::Main;
                    let mut workdir: Option<String> = None;
                    if let Some(db) = meta_db {
                        if let Ok(Some(meta)) = db.get(&RuntimeString::from(file.thread_id.clone()))
                        {
                            role = meta.role.unwrap_or(SessionRole::Main);
                            workdir = meta.cwd.try_to_utf8().ok().filter(|s| !s.is_empty());
                        }
                    }
                    if role == SessionRole::Companion {
                        return Ok(None);
                    }
                    return Ok(Some(PreparedFileUpdate {
                        file_key: file.file_key.clone(),
                        thread_id: file.thread_id.clone(),
                        subagent_id: file.subagent_id.clone(),
                        subagent_title: file.subagent_title.clone(),
                        rollout_path: rollout_path_str,
                        file_len: file.file_len,
                        file_mtime_ns: file.file_mtime_ns,
                        parsed_offset: file.file_len,
                        is_archived: file.is_archived,
                        updated_at: file.file_mtime_ms,
                        mode: PreparedMode::IncrementalAppend {
                            session_role: session_role_str(role),
                            workdir,
                            segments: new_segments,
                        },
                    }));
                }
            }
        }
    }

    // Full parse path (first-time index, `.jsonl.zst`, rollback, or shrunk file)
    // using a single streaming pass over bounded lines.
    let auth_meta = meta_db
        .and_then(|db| db.get(&RuntimeString::from(file.thread_id.clone())).ok())
        .flatten();
    if auth_meta
        .as_ref()
        .and_then(|m| m.role)
        .is_some_and(|r| r == SessionRole::Companion)
    {
        return Ok(None);
    }

    let mut meta: Option<SessionMeta> = None;
    let mut acc = crate::store::search::RolloutSegmentAccumulator::new();
    for_each_rollout_line(&file.rollout_path, |line| {
        let Some(item) = parse_rollout_line(line) else {
            return std::ops::ControlFlow::Continue(());
        };
        if meta.is_none() {
            if let RolloutItem::SessionMeta { meta: ref m, .. } = item {
                meta = Some(m.clone());
                if auth_meta.is_none() && m.role == Some(SessionRole::Companion) {
                    return std::ops::ControlFlow::Break(());
                }
            }
        }
        acc.push_item(&item, &allowed_roles);
        std::ops::ControlFlow::Continue(())
    })?;

    if meta.is_none() && file.subagent_id.is_some() {
        // Subagent rollouts live at `<dir>/<stem>/subagents/agent-<id>.jsonl`;
        // inherit parent session metadata from sibling `<dir>/<stem>.jsonl[.zst]`.
        if let Some(stem_dir) = file.rollout_path.parent().and_then(|p| p.parent()) {
            for ext in [".jsonl", ".jsonl.zst"] {
                let candidate = PathBuf::from(format!("{}{ext}", stem_dir.display()));
                if candidate.is_file() {
                    if let Ok(parent_meta) = read_first_meta_streaming(&candidate) {
                        meta = parent_meta;
                        break;
                    }
                }
            }
        }
    }
    if let Some(auth) = auth_meta {
        meta = Some(auth);
    }
    let session_role = meta
        .as_ref()
        .and_then(|m| m.role)
        .unwrap_or(SessionRole::Main);
    if session_role == SessionRole::Companion {
        return Ok(None);
    }
    let workdir = meta
        .as_ref()
        .and_then(|m| m.cwd.try_to_utf8().ok())
        .filter(|s| !s.is_empty());
    let title = meta
        .as_ref()
        .and_then(|m| m.title.as_ref())
        .and_then(|t| t.try_to_utf8().ok())
        .map(|s| sanitize_visible_text(&s))
        .unwrap_or_default();
    let created_at = meta
        .as_ref()
        .map(|m| m.created_at)
        .unwrap_or(file.file_mtime_ms);
    let mut segments = acc.finish();
    if file.subagent_id.is_some() {
        for seg in &mut segments {
            seg.role = "subagent";
        }
    }

    Ok(Some(PreparedFileUpdate {
        file_key: file.file_key.clone(),
        thread_id: file.thread_id.clone(),
        subagent_id: file.subagent_id.clone(),
        subagent_title: file.subagent_title.clone(),
        rollout_path: rollout_path_str,
        file_len: file.file_len,
        file_mtime_ns: file.file_mtime_ns,
        parsed_offset: if is_zst { 0 } else { file.file_len },
        is_archived: file.is_archived,
        updated_at: file.file_mtime_ms.max(created_at),
        mode: PreparedMode::FullReplace {
            title,
            session_role: session_role_str(session_role),
            workdir,
            created_at,
            segments,
        },
    }))
}

/// Discover main session rollout files (`.jsonl` and `.jsonl.zst`) across active & archive dirs.
pub(crate) fn discover_main_rollouts(
    sessions_dir: &Path,
    archive_root: &Path,
) -> Vec<DiscoveredRollout> {
    let mut found = Vec::new();
    let mut seen_threads = HashSet::new();
    collect_rollouts_in_dir(sessions_dir, false, &mut seen_threads, &mut found);
    collect_rollouts_in_dir(archive_root, true, &mut seen_threads, &mut found);
    // Most recently modified first so background indexing prioritizes recent sessions.
    found.sort_by(|a, b| b.file_mtime_ns.cmp(&a.file_mtime_ns));
    found
}

fn push_discovered_main_and_subagents(
    path: PathBuf,
    thread_id: &str,
    is_archived: bool,
    out: &mut Vec<DiscoveredRollout>,
) -> bool {
    let Ok(meta) = std::fs::metadata(&path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    out.push(DiscoveredRollout {
        file_key: thread_id.to_string(),
        thread_id: thread_id.to_string(),
        subagent_id: None,
        subagent_title: None,
        rollout_path: path.clone(),
        is_archived,
        file_len: meta.len() as i64,
        file_mtime_ns: file_mtime_ns(&meta),
        file_mtime_ms: file_mtime_ms(&meta),
    });
    if let (Some(dir), Some(stem)) = (
        path.parent(),
        name.strip_suffix(".jsonl.zst")
            .or_else(|| name.strip_suffix(".jsonl")),
    ) {
        let subagents_dir = dir.join(stem).join("subagents");
        if subagents_dir.is_dir() {
            collect_subagent_rollouts(&subagents_dir, thread_id, is_archived, out);
        }
    }
    true
}

fn push_rollout_pair(candidates: &mut Vec<(PathBuf, bool)>, path: PathBuf, is_archived: bool) {
    let raw = path.to_string_lossy().into_owned();
    if let Some(stem) = raw.strip_suffix(".jsonl.zst") {
        candidates.push((PathBuf::from(format!("{stem}.jsonl")), is_archived));
        candidates.push((path, is_archived));
    } else if let Some(stem) = raw.strip_suffix(".jsonl") {
        let zst = PathBuf::from(format!("{stem}.jsonl.zst"));
        candidates.push((path, is_archived));
        candidates.push((zst, is_archived));
    } else {
        candidates.push((path, is_archived));
    }
}

fn main_candidates_from_hint(
    hint: &Path,
    archive_root: &Path,
    candidates: &mut Vec<(PathBuf, bool)>,
) {
    let is_archived = hint.starts_with(archive_root);
    if hint
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        == Some("subagents")
    {
        if let Some(stem_dir) = hint.parent().and_then(|p| p.parent()) {
            let base = stem_dir.to_string_lossy();
            candidates.push((PathBuf::from(format!("{base}.jsonl")), is_archived));
            candidates.push((PathBuf::from(format!("{base}.jsonl.zst")), is_archived));
            return;
        }
    }
    push_rollout_pair(candidates, hint.to_path_buf(), is_archived);
}

/// Targeted discovery for incremental dirty updates: resolves each dirty thread
/// via O(1) path hints, existing indexed path, or `thread-metadata.sqlite3`,
/// only falling back to a filename-filtered directory pass for unlocated new
/// threads without ever stat'ing or descending into unrelated sessions.
fn discover_rollouts_for_threads(
    sessions_dir: &Path,
    archive_root: &Path,
    dirty_threads: &HashMap<String, DirtyMode>,
    path_hints: &HashMap<String, PathBuf>,
    existing: &HashMap<String, IndexedFileState>,
    meta_db: Option<&ThreadMetadataDb>,
) -> (Vec<DiscoveredRollout>, usize) {
    let mut found = Vec::new();
    let mut unresolved: HashSet<String> = HashSet::new();
    let mut fallback_dir_scans = 0usize;

    for thread_id in dirty_threads.keys() {
        let mut candidates: Vec<(PathBuf, bool)> = Vec::new();
        if let Some(hint) = path_hints.get(thread_id) {
            main_candidates_from_hint(hint, archive_root, &mut candidates);
        }
        if let Some(prev) = existing.get(thread_id) {
            let prev_path = PathBuf::from(&prev.rollout_path);
            let prev_archived = prev.is_archived || prev_path.starts_with(archive_root);
            push_rollout_pair(&mut candidates, prev_path, prev_archived);
        }
        if let Some(db) = meta_db {
            if let Ok(Some(meta)) = db.get(&RuntimeString::from(thread_id.clone())) {
                let prefixed = format!("{}-{thread_id}", meta.created_at);
                for (root, archived) in [(sessions_dir, false), (archive_root, true)] {
                    candidates.push((root.join(format!("{prefixed}.jsonl")), archived));
                    candidates.push((root.join(format!("{prefixed}.jsonl.zst")), archived));
                }
            }
        }
        for (root, archived) in [(sessions_dir, false), (archive_root, true)] {
            candidates.push((root.join(format!("{thread_id}.jsonl")), archived));
            candidates.push((root.join(format!("{thread_id}.jsonl.zst")), archived));
        }

        let mut resolved = false;
        let mut tried: HashSet<PathBuf> = HashSet::new();
        for (candidate, is_archived) in candidates {
            if !tried.insert(candidate.clone()) {
                continue;
            }
            if push_discovered_main_and_subagents(candidate, thread_id, is_archived, &mut found) {
                resolved = true;
                break;
            }
        }
        if !resolved {
            unresolved.insert(thread_id.clone());
        }
    }

    if !unresolved.is_empty() {
        fallback_dir_scans += 1;
        for (dir, is_archived) in [(sessions_dir, false), (archive_root, true)] {
            if unresolved.is_empty() {
                break;
            }
            let Ok(entries) = std::fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let file_name = entry.file_name();
                let Some(name) = file_name.to_str() else {
                    continue;
                };
                if !compression::is_rollout_name(name) {
                    continue;
                }
                let Some(thread_id) = thread_id_from_rollout_name(name) else {
                    continue;
                };
                if !unresolved.contains(&thread_id) {
                    continue;
                }
                if push_discovered_main_and_subagents(
                    entry.path(),
                    &thread_id,
                    is_archived,
                    &mut found,
                ) {
                    unresolved.remove(&thread_id);
                    if unresolved.is_empty() {
                        break;
                    }
                }
            }
        }
    }

    (found, fallback_dir_scans)
}

fn collect_rollouts_in_dir(
    dir: &Path,
    is_archived: bool,
    seen_threads: &mut HashSet<String>,
    out: &mut Vec<DiscoveredRollout>,
) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !compression::is_rollout_name(name) {
            continue;
        }
        let Some(thread_id) = thread_id_from_rollout_name(name) else {
            continue;
        };
        if !seen_threads.insert(thread_id.clone()) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        out.push(DiscoveredRollout {
            file_key: thread_id.clone(),
            thread_id: thread_id.clone(),
            subagent_id: None,
            subagent_title: None,
            rollout_path: path.clone(),
            is_archived,
            file_len: meta.len() as i64,
            file_mtime_ns: file_mtime_ns(&meta),
            file_mtime_ms: file_mtime_ms(&meta),
        });
        // Also discover sibling subagent rollouts under `<stem>/subagents/agent-*.jsonl[.zst]`.
        if let Some(stem) = name
            .strip_suffix(".jsonl.zst")
            .or_else(|| name.strip_suffix(".jsonl"))
        {
            let subagents_dir = dir.join(stem).join("subagents");
            if subagents_dir.is_dir() {
                collect_subagent_rollouts(&subagents_dir, &thread_id, is_archived, out);
            }
        }
    }
}

fn collect_subagent_rollouts(
    subagents_dir: &Path,
    thread_id: &str,
    is_archived: bool,
    out: &mut Vec<DiscoveredRollout>,
) {
    let Ok(entries) = std::fs::read_dir(subagents_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with("agent-") || !compression::is_rollout_name(name) {
            continue;
        }
        let Some(stem) = name
            .strip_suffix(".jsonl.zst")
            .or_else(|| name.strip_suffix(".jsonl"))
        else {
            continue;
        };
        let Some(agent_id) = stem.strip_prefix("agent-").filter(|id| !id.is_empty()) else {
            continue;
        };
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        let subagent_title = read_subagent_title(subagents_dir, agent_id);
        out.push(DiscoveredRollout {
            file_key: format!("{thread_id}::subagent::{agent_id}"),
            thread_id: thread_id.to_string(),
            subagent_id: Some(agent_id.to_string()),
            subagent_title,
            rollout_path: path,
            is_archived,
            file_len: meta.len() as i64,
            file_mtime_ns: file_mtime_ns(&meta),
            file_mtime_ms: file_mtime_ms(&meta),
        });
    }
}

fn read_subagent_title(subagents_dir: &Path, agent_id: &str) -> Option<String> {
    let meta_path = subagents_dir.join(format!("agent-{agent_id}.meta.json"));
    let raw = std::fs::read_to_string(meta_path).ok()?;
    let parsed: serde_json::Value = serde_json::from_str(&raw).ok()?;
    for key in ["description", "title", "name", "agentType", "agent_type"] {
        if let Some(val) = parsed.get(key).and_then(|v| v.as_str()) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(sanitize_visible_text(trimmed));
            }
        }
    }
    None
}

fn thread_id_from_rollout_name(name: &str) -> Option<String> {
    let stem = name
        .strip_suffix(".jsonl.zst")
        .or_else(|| name.strip_suffix(".jsonl"))?;
    if stem.is_empty() {
        return None;
    }
    // Rollout filenames are `<timestamp>-<threadId>.jsonl[.zst]` or `<threadId>.jsonl[.zst]`.
    if let Some((prefix, rest)) = stem.split_once('-') {
        if prefix.len() >= 10 && prefix.bytes().all(|b| b.is_ascii_digit()) && !rest.is_empty() {
            return Some(rest.to_string());
        }
    }
    Some(stem.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirtyMode {
    Incremental,
    FullReindex,
}

#[derive(Debug, Clone)]
enum ImmediateOp {
    UpdateTitle {
        thread_id: String,
        title: String,
    },
    SetArchived {
        thread_id: String,
        is_archived: bool,
        new_path: Option<String>,
    },
    Rename {
        old_id: String,
        new_id: String,
        new_path: String,
    },
    Delete {
        thread_id: String,
    },
}

#[derive(Default)]
struct DirtyQueue {
    dirty_threads: HashMap<String, DirtyMode>,
    dirty_paths: HashMap<String, PathBuf>,
    immediate_ops: Vec<ImmediateOp>,
    full_scan_requested: bool,
    flush_requested: bool,
}

/// Process-local coordinator owning the non-blocking background indexing worker
/// and lock-free status counters for one `JsonlSessionStore`.
pub struct SearchIndexCoordinator {
    sessions_dir: PathBuf,
    archive_root: PathBuf,
    db_path: PathBuf,
    metadata_path: PathBuf,
    queue: StdMutex<DirtyQueue>,
    drain_lock: StdMutex<()>,
    notify: Notify,
    flush_notify: Notify,
    shutdown_notify: Notify,
    shutdown: AtomicBool,
    worker_started: AtomicBool,
    // 0 = none, 1 = building, 2 = ready, 3 = degraded
    state_code: AtomicUsize,
    indexed_sessions: AtomicUsize,
    total_sessions: AtomicUsize,
    pending_dirty: AtomicUsize,
    last_indexed_at: AtomicU64,
    #[cfg(test)]
    full_scan_runs: AtomicUsize,
    #[cfg(test)]
    incremental_fallback_scans: AtomicUsize,
}

impl Drop for SearchIndexCoordinator {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl SearchIndexCoordinator {
    pub fn new(sessions_dir: PathBuf, archive_root: PathBuf) -> Arc<Self> {
        let db_path = sessions_dir.join(SEARCH_INDEX_FILENAME);
        let metadata_path = sessions_dir.join("thread-metadata.sqlite3");
        Arc::new(Self {
            sessions_dir,
            archive_root,
            db_path,
            metadata_path,
            queue: StdMutex::new(DirtyQueue::default()),
            drain_lock: StdMutex::new(()),
            notify: Notify::new(),
            flush_notify: Notify::new(),
            shutdown_notify: Notify::new(),
            shutdown: AtomicBool::new(false),
            worker_started: AtomicBool::new(false),
            state_code: AtomicUsize::new(0),
            indexed_sessions: AtomicUsize::new(0),
            total_sessions: AtomicUsize::new(0),
            pending_dirty: AtomicUsize::new(0),
            last_indexed_at: AtomicU64::new(0),
            #[cfg(test)]
            full_scan_runs: AtomicUsize::new(0),
            #[cfg(test)]
            incremental_fallback_scans: AtomicUsize::new(0),
        })
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn is_uninitialized(&self) -> bool {
        self.state_code.load(Ordering::Acquire) == 0
    }

    pub fn is_shutdown(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    /// Stop background indexing and synchronously wait for any in-flight
    /// blocking drain to complete before closing cached SQLite handles under
    /// `sessions_dir`.
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        self.notify.notify_waiters();
        self.flush_notify.notify_waiters();
        self.shutdown_notify.notify_waiters();
        let _drain = self
            .drain_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _ = super::sqlite::close_pools_under(&self.sessions_dir);
    }

    pub fn state_str(&self) -> &'static str {
        match self.state_code.load(Ordering::Acquire) {
            1 => "building",
            2 => "ready",
            3 => "degraded",
            _ => "none",
        }
    }

    pub fn status(&self) -> SessionSearchIndexStatus {
        let state = self.state_str();
        let last = self.last_indexed_at.load(Ordering::Acquire);
        SessionSearchIndexStatus {
            backend: RuntimeString::from(if state == "none" { "scan" } else { "fts5" }),
            state: RuntimeString::from(state),
            indexed_sessions: self.indexed_sessions.load(Ordering::Acquire) as u64,
            total_sessions: self.total_sessions.load(Ordering::Acquire) as u64,
            pending_dirty: self.pending_dirty.load(Ordering::Acquire) as u64,
            last_updated_at: if last > 0 { Some(last as i64) } else { None },
        }
    }

    /// Ensure the single background worker is running when inside a Tokio runtime.
    pub fn ensure_worker(self: &Arc<Self>) {
        if self.is_shutdown() {
            return;
        }
        if self.worker_started.swap(true, Ordering::AcqRel) {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            self.worker_started.store(false, Ordering::Release);
            return;
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            Self::worker_loop(weak).await;
        });
    }

    /// Schedule a background diff/backfill scan without blocking the caller.
    pub fn schedule_backfill(self: &Arc<Self>) {
        if self.is_shutdown() {
            return;
        }
        {
            let mut q = self.queue.lock().expect("search index queue");
            q.full_scan_requested = true;
        }
        let _ = self
            .state_code
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire);
        self.ensure_worker();
        self.notify.notify_one();
        self.flush_notify.notify_waiters();
    }

    /// Mark a thread dirty (non-blocking, `< 10 µs` on hot streaming path).
    pub fn mark_dirty(self: &Arc<Self>, thread_id: &str, mode: DirtyMode) {
        self.mark_dirty_with_path(thread_id, mode, None);
    }

    /// Mark a thread dirty with an optional rollout path hint so incremental
    /// indexing locates the target rollout in O(1) without directory scans.
    pub fn mark_dirty_with_path(
        self: &Arc<Self>,
        thread_id: &str,
        mode: DirtyMode,
        path_hint: Option<PathBuf>,
    ) {
        if self.is_shutdown() {
            return;
        }
        let pending = {
            let mut q = self.queue.lock().expect("search index queue");
            let entry = q.dirty_threads.entry(thread_id.to_string()).or_insert(mode);
            if mode == DirtyMode::FullReindex {
                *entry = DirtyMode::FullReindex;
            }
            if let Some(path) = path_hint {
                q.dirty_paths.insert(thread_id.to_string(), path);
            }
            q.dirty_threads.len() + q.immediate_ops.len()
        };
        self.pending_dirty.store(pending, Ordering::Release);
        self.ensure_worker();
        self.notify.notify_one();
    }

    /// Wake the background indexing worker immediately (bypassing the coalesce
    /// delay) when the search index is active and has pending work. Called at
    /// rollout durability barriers (turn completion / flush / shutdown).
    pub fn request_flush(self: &Arc<Self>) {
        if self.is_shutdown() {
            return;
        }
        if self.state_code.load(Ordering::Acquire) == 0 && !self.db_path.exists() {
            return;
        }
        let should_wake = {
            let mut q = self.queue.lock().expect("search index queue");
            if q.dirty_threads.is_empty() && q.immediate_ops.is_empty() && !q.full_scan_requested {
                false
            } else {
                q.flush_requested = true;
                true
            }
        };
        if should_wake {
            self.ensure_worker();
            self.notify.notify_one();
            self.flush_notify.notify_waiters();
        }
    }

    pub fn notify_title_updated(self: &Arc<Self>, thread_id: &str, title: &str) {
        if self.is_shutdown() {
            return;
        }
        let pending = {
            let mut q = self.queue.lock().expect("search index queue");
            q.immediate_ops.push(ImmediateOp::UpdateTitle {
                thread_id: thread_id.to_string(),
                title: title.to_string(),
            });
            q.dirty_threads.len() + q.immediate_ops.len()
        };
        self.pending_dirty.store(pending, Ordering::Release);
        self.ensure_worker();
        self.notify.notify_one();
    }

    pub fn notify_archived_changed(
        self: &Arc<Self>,
        thread_id: &str,
        is_archived: bool,
        new_path: Option<String>,
    ) {
        if self.is_shutdown() {
            return;
        }
        let pending = {
            let mut q = self.queue.lock().expect("search index queue");
            q.immediate_ops.push(ImmediateOp::SetArchived {
                thread_id: thread_id.to_string(),
                is_archived,
                new_path,
            });
            q.dirty_threads.len() + q.immediate_ops.len()
        };
        self.pending_dirty.store(pending, Ordering::Release);
        self.ensure_worker();
        self.notify.notify_one();
    }

    pub fn notify_renamed(self: &Arc<Self>, old_id: &str, new_id: &str, new_path: &str) {
        if self.is_shutdown() {
            return;
        }
        let pending = {
            let mut q = self.queue.lock().expect("search index queue");
            q.immediate_ops.push(ImmediateOp::Rename {
                old_id: old_id.to_string(),
                new_id: new_id.to_string(),
                new_path: new_path.to_string(),
            });
            q.dirty_threads.len() + q.immediate_ops.len()
        };
        self.pending_dirty.store(pending, Ordering::Release);
        self.ensure_worker();
        self.notify.notify_one();
    }

    pub fn notify_deleted(self: &Arc<Self>, thread_id: &str) {
        if self.is_shutdown() {
            return;
        }
        let pending = {
            let mut q = self.queue.lock().expect("search index queue");
            q.dirty_threads.remove(thread_id);
            q.dirty_paths.remove(thread_id);
            q.immediate_ops.push(ImmediateOp::Delete {
                thread_id: thread_id.to_string(),
            });
            q.dirty_threads.len() + q.immediate_ops.len()
        };
        self.pending_dirty.store(pending, Ordering::Release);
        self.ensure_worker();
        self.notify.notify_one();
    }

    /// Synchronously flush all pending immediate + dirty work (and optional full diff scan).
    pub async fn sync_now(self: &Arc<Self>, full_scan: bool) -> io::Result<()> {
        if self.is_shutdown() {
            return Ok(());
        }
        if full_scan {
            let mut q = self.queue.lock().expect("search index queue");
            q.full_scan_requested = true;
        }
        let this = Arc::clone(self);
        tokio::task::spawn_blocking(move || this.drain_once_blocking())
            .await
            .map_err(io::Error::other)?
    }

    async fn worker_loop(weak: Weak<Self>) {
        loop {
            let Some(this) = weak.upgrade() else {
                break;
            };
            if this.is_shutdown() {
                break;
            }
            let has_work = {
                let q = this.queue.lock().expect("search index queue");
                !q.immediate_ops.is_empty() || !q.dirty_threads.is_empty() || q.full_scan_requested
            };
            if !has_work {
                let notified = this.notify.notified();
                let shutdown = this.shutdown_notify.notified();
                tokio::pin!(notified);
                tokio::pin!(shutdown);
                notified.as_mut().enable();
                shutdown.as_mut().enable();
                if this.is_shutdown() {
                    break;
                }
                let recheck_work = {
                    let q = this.queue.lock().expect("search index queue");
                    !q.immediate_ops.is_empty()
                        || !q.dirty_threads.is_empty()
                        || q.full_scan_requested
                };
                if !recheck_work {
                    tokio::select! {
                        biased;
                        _ = &mut shutdown => break,
                        _ = &mut notified => {}
                    }
                }
            }
            if this.is_shutdown() {
                break;
            }
            let skip_coalesce = {
                let mut q = this.queue.lock().expect("search index queue");
                !q.immediate_ops.is_empty()
                    || q.full_scan_requested
                    || std::mem::take(&mut q.flush_requested)
            };
            if !skip_coalesce {
                // Coalesce bursty streaming appends for 500 ms before touching SQLite,
                // unless a durability barrier or shutdown wakes us earlier.
                let flush = this.flush_notify.notified();
                let shutdown = this.shutdown_notify.notified();
                tokio::pin!(flush);
                tokio::pin!(shutdown);
                flush.as_mut().enable();
                shutdown.as_mut().enable();
                if this.is_shutdown() {
                    break;
                }
                let flush_now = {
                    let mut q = this.queue.lock().expect("search index queue");
                    !q.immediate_ops.is_empty()
                        || q.full_scan_requested
                        || std::mem::take(&mut q.flush_requested)
                };
                if !flush_now {
                    tokio::select! {
                        biased;
                        _ = &mut shutdown => break,
                        _ = &mut flush => {
                            let mut q = this.queue.lock().expect("search index queue");
                            q.flush_requested = false;
                        }
                        _ = tokio::time::sleep(Duration::from_millis(COALESCE_DELAY_MS)) => {}
                    }
                }
            }
            loop {
                if this.is_shutdown() {
                    return;
                }
                let run = Arc::clone(&this);
                let _ = tokio::task::spawn_blocking(move || run.drain_once_blocking()).await;
                if this.is_shutdown() {
                    return;
                }
                let more = {
                    let q = this.queue.lock().expect("search index queue");
                    !q.immediate_ops.is_empty()
                        || !q.dirty_threads.is_empty()
                        || q.full_scan_requested
                };
                if !more {
                    break;
                }
            }
        }
    }

    fn drain_once_blocking(&self) -> io::Result<()> {
        let _drain = self
            .drain_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_shutdown() {
            return Ok(());
        }
        let (immediate_ops, dirty_threads, dirty_paths, full_scan) = {
            let mut q = self.queue.lock().expect("search index queue");
            q.flush_requested = false;
            let ops = std::mem::take(&mut q.immediate_ops);
            let dirty = std::mem::take(&mut q.dirty_threads);
            let paths = std::mem::take(&mut q.dirty_paths);
            let scan = std::mem::take(&mut q.full_scan_requested);
            (ops, dirty, paths, scan)
        };
        if immediate_ops.is_empty() && dirty_threads.is_empty() && !full_scan {
            return Ok(());
        }

        let mut db = match SearchIndexDb::pooled(&self.db_path) {
            Ok(db) => db,
            Err(err) => {
                self.state_code.store(3, Ordering::Release);
                return Err(err);
            }
        };
        let need_full = full_scan || db.quarantined_on_open;
        if need_full && self.state_code.load(Ordering::Acquire) != 2 {
            self.state_code.store(1, Ordering::Release);
        }

        // Apply O(1) immediate lifecycle updates first.
        for op in immediate_ops {
            let res = match op {
                ImmediateOp::UpdateTitle { thread_id, title } => {
                    db.update_title(&thread_id, &title)
                }
                ImmediateOp::SetArchived {
                    thread_id,
                    is_archived,
                    new_path,
                } => db.set_archived(&thread_id, is_archived, new_path.as_deref()),
                ImmediateOp::Rename {
                    old_id,
                    new_id,
                    new_path,
                } => db.rename_thread(&old_id, &new_id, &new_path),
                ImmediateOp::Delete { thread_id } => db.delete_thread(&thread_id),
            };
            if let Err(err) = res {
                if is_corruption_io_error(&err) {
                    drop(db);
                    let _ = SearchIndexDb::quarantine_corrupt_files(&self.db_path);
                    self.state_code.store(1, Ordering::Release);
                    let mut q = self.queue.lock().expect("search index queue");
                    q.full_scan_requested = true;
                    return Err(err);
                }
            }
        }

        let meta_db = if self.metadata_path.exists() {
            ThreadMetadataDb::pooled(&self.metadata_path).ok()
        } else {
            None
        };

        if need_full {
            #[cfg(test)]
            self.full_scan_runs.fetch_add(1, Ordering::AcqRel);
            let discovered = discover_main_rollouts(&self.sessions_dir, &self.archive_root);
            self.total_sessions
                .store(discovered.len(), Ordering::Release);
            let live_keys: HashSet<String> =
                discovered.iter().map(|d| d.file_key.clone()).collect();
            let _ = db.prune_missing_keys(&live_keys);
            let existing = db.load_indexed_map()?;
            let mut batch: Vec<PreparedFileUpdate> = Vec::with_capacity(BATCH_TX_FILES);
            let mut done = 0usize;
            for item in &discovered {
                let prev = existing.get(&item.file_key);
                let force = dirty_threads
                    .get(&item.thread_id)
                    .map(|m| *m == DirtyMode::FullReindex)
                    .unwrap_or(false);
                if let Ok(Some(upd)) = prepare_file_update(item, prev, force, meta_db.as_deref()) {
                    batch.push(upd);
                    if batch.len() >= BATCH_TX_FILES {
                        db.apply_batch(&batch)?;
                        batch.clear();
                    }
                }
                done += 1;
                self.indexed_sessions.store(done, Ordering::Release);
            }
            if !batch.is_empty() {
                db.apply_batch(&batch)?;
            }
            let total_now = db.indexed_file_count().unwrap_or(discovered.len());
            self.indexed_sessions.store(total_now, Ordering::Release);
            self.total_sessions
                .store(discovered.len().max(total_now), Ordering::Release);
        } else if !dirty_threads.is_empty() {
            let existing = db.load_indexed_for_threads(&dirty_threads)?;
            let (discovered, fallback_scans) = discover_rollouts_for_threads(
                &self.sessions_dir,
                &self.archive_root,
                &dirty_threads,
                &dirty_paths,
                &existing,
                meta_db.as_deref(),
            );
            #[cfg(test)]
            if fallback_scans > 0 {
                self.incremental_fallback_scans
                    .fetch_add(fallback_scans, Ordering::AcqRel);
            }
            let _ = fallback_scans;
            let live_keys: HashSet<&str> = discovered.iter().map(|d| d.file_key.as_str()).collect();
            let stale_keys: Vec<String> = existing
                .keys()
                .filter(|k| !live_keys.contains(k.as_str()))
                .cloned()
                .collect();
            if !stale_keys.is_empty() {
                let _ = db.prune_keys(&stale_keys);
            }
            let mut batch = Vec::new();
            for item in &discovered {
                let Some(mode) = dirty_threads.get(&item.thread_id) else {
                    continue;
                };
                let prev = existing.get(&item.file_key);
                let force = *mode == DirtyMode::FullReindex;
                if let Ok(Some(upd)) = prepare_file_update(item, prev, force, meta_db.as_deref()) {
                    batch.push(upd);
                }
            }
            if !batch.is_empty() {
                db.apply_batch(&batch)?;
            }
            let total_now = db.indexed_file_count().unwrap_or(0);
            self.indexed_sessions.store(total_now, Ordering::Release);
            let prev_total = self.total_sessions.load(Ordering::Acquire);
            self.total_sessions
                .store(prev_total.max(total_now), Ordering::Release);
        }

        drop(meta_db);
        drop(db);
        if self.is_shutdown() {
            let _ = super::sqlite::close_pools_under(&self.sessions_dir);
            return Ok(());
        }

        let remaining = {
            let q = self.queue.lock().expect("search index queue");
            q.dirty_threads.len() + q.immediate_ops.len()
        };
        self.pending_dirty.store(remaining, Ordering::Release);
        self.last_indexed_at
            .store(now_epoch_ms().max(0) as u64, Ordering::Release);
        self.state_code.store(2, Ordering::Release);
        Ok(())
    }

    /// Execute a query against the SQLite FTS5 index, handling corruption quarantine
    /// automatically (returns `Ok(None)` when caller should fall back to Phase 1 scan).
    pub async fn try_query(
        self: &Arc<Self>,
        options: &SessionSearchOptions,
        signal: &AbortSignal,
    ) -> io::Result<Option<(SessionSearchPage, HashSet<String>)>> {
        if signal.is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "session search cancelled",
            ));
        }
        if self.is_shutdown() {
            return Ok(None);
        }
        // Reconcile once per process lifetime even when `search-index.sqlite3`
        // already exists from a prior run: rollouts written right before an
        // abrupt exit may be missing from `search_docs` until diffed.
        let current_state = self.state_code.load(Ordering::Acquire);
        if current_state == 0 {
            self.schedule_backfill();
            if !self.db_path.exists() {
                return Ok(None);
            }
        }
        // Flush pending immediate lifecycle ops (and queued dirty threads once
        // reconciled) before querying FTS5 so recent turns are immediately searchable.
        let should_sync = {
            let q = self.queue.lock().expect("search index queue");
            !q.immediate_ops.is_empty()
                || (!q.dirty_threads.is_empty()
                    && !q.full_scan_requested
                    && self.state_code.load(Ordering::Acquire) == 2)
        };
        if should_sync {
            let _ = self.sync_now(false).await;
        }

        let db_path = self.db_path.clone();
        let metadata_path = self.metadata_path.clone();
        let opts = options.clone();
        let sig = signal.clone();
        let this = Arc::clone(self);

        let result = tokio::task::spawn_blocking(move || {
            if this.is_shutdown() {
                return Ok(None);
            }
            // Capture state BEFORE querying so a concurrent backfill completion
            // cannot mark a pre-reconciliation FTS5 snapshot as "ready".
            let state_before_query = this.state_code.load(Ordering::Acquire);
            let db = SearchIndexDb::pooled(&db_path)?;
            if db.quarantined_on_open {
                return Err(corrupt_error("search index was quarantined on open"));
            }
            let indexed_ids = db.indexed_thread_ids()?;
            if indexed_ids.is_empty() && state_before_query != 2 {
                return Ok(None);
            }
            let meta_db = if metadata_path.exists() {
                ThreadMetadataDb::pooled(&metadata_path).ok()
            } else {
                None
            };
            let mut page = db.query(&opts, meta_db.as_deref(), &sig)?;
            page.index_state = RuntimeString::from(match state_before_query {
                2 => "ready",
                3 => "degraded",
                _ => "building",
            });
            Ok(Some((page, indexed_ids)))
        })
        .await
        .map_err(io::Error::other)?;

        match result {
            Ok(Some(found)) => Ok(Some(found)),
            Ok(None) => {
                self.schedule_backfill();
                Ok(None)
            }
            Err(err) if is_corruption_io_error(&err) => {
                let db_path = self.db_path.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    SearchIndexDb::quarantine_corrupt_files(&db_path)
                })
                .await;
                self.state_code.store(1, Ordering::Release);
                self.schedule_backfill();
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schemas::content::{ContentBlock, TextBlock};
    use crate::schemas::message::{AssistantMessage, Message, UserMessage};
    use crate::schemas::rollout::{RollbackItem, TurnContextSnapshot, ROLLOUT_SCHEMA_VERSION};
    use crate::store::rollout::serialize_rollout_item;
    use crate::types::permission::ExternalPermissionMode;

    fn write_rollout(path: &Path, meta: &SessionMeta, items: &[RolloutItem]) {
        let mut lines = Vec::with_capacity(items.len() + 1);
        lines.push(serialize_rollout_item(&RolloutItem::SessionMeta {
            schema_version: ROLLOUT_SCHEMA_VERSION,
            meta: meta.clone(),
        }));
        for item in items {
            lines.push(serialize_rollout_item(item));
        }
        std::fs::write(path, lines.join("\n") + "\n").unwrap();
    }

    fn write_rollout_zst(path: &Path, meta: &SessionMeta, items: &[RolloutItem]) {
        let mut lines = Vec::with_capacity(items.len() + 1);
        lines.push(serialize_rollout_item(&RolloutItem::SessionMeta {
            schema_version: ROLLOUT_SCHEMA_VERSION,
            meta: meta.clone(),
        }));
        for item in items {
            lines.push(serialize_rollout_item(item));
        }
        let raw = lines.join("\n") + "\n";
        let compressed = zstd::stream::encode_all(raw.as_bytes(), 3).unwrap();
        std::fs::write(path, compressed).unwrap();
    }

    fn make_meta(id: &str, title: &str, cwd: &str, created_at: i64) -> SessionMeta {
        SessionMeta {
            id: RuntimeString::from(id),
            created_at,
            cwd: RuntimeString::from(cwd),
            model: RuntimeString::from("test-model"),
            originator: None,
            cli_version: None,
            source: None,
            git: None,
            title: Some(RuntimeString::from(title)),
            role: Some(SessionRole::Main),
            parent_thread_id: None,
            forked_from_id: None,
            host_metadata: None,
        }
    }

    fn text_block(text: &str) -> ContentBlock {
        ContentBlock::Text(TextBlock {
            text: RuntimeString::from(text),
            citations: None,
            harness_envelope: None,
            message_id: None,
            phase: None,
        })
    }

    fn user_msg(uuid: &str, text: &str) -> RolloutItem {
        RolloutItem::Message {
            message: Message::User(UserMessage {
                uuid: RuntimeString::from(uuid),
                content: vec![text_block(text)],
                is_meta: None,
                question_answer: None,
            }),
        }
    }

    fn asst_msg(uuid: &str, text: &str) -> RolloutItem {
        RolloutItem::Message {
            message: Message::Assistant(AssistantMessage {
                uuid: RuntimeString::from(uuid),
                content: vec![text_block(text)],
                model: RuntimeString::from("test-model"),
                usage: None,
            }),
        }
    }

    fn turn_ctx(id: &str, started_at_ms: i64) -> RolloutItem {
        RolloutItem::TurnContext {
            ctx: TurnContextSnapshot {
                cwd: RuntimeString::from("/repo/app"),
                model: RuntimeString::from("test-model"),
                permission_mode: ExternalPermissionMode::Default,
                turn_id: Some(RuntimeString::from(id)),
                started_at_ms: Some(started_at_ms),
                approval_policy: None,
                sandbox_mode: None,
                approvals_reviewer: None,
                network_allowed: None,
                writable_roots: None,
            },
        }
    }

    #[tokio::test]
    async fn fts5_quotes_backslashes_cjk_short_terms_zst_and_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let sessions_dir = dir.path().join("sessions");
        let archive_dir = sessions_dir.join("archive");
        std::fs::create_dir_all(&archive_dir).unwrap();

        let meta_active = make_meta("sess-1", "Active Debug", "ssh://devbox/repo", 1_000);
        write_rollout(
            &sessions_dir.join("1700000001-sess-1.jsonl"),
            &meta_active,
            &[
                turn_ctx("t-1", 1_100),
                user_msg("u-1", r#"Check foo "bar" \baz and 数据库 死锁"#),
                asst_msg("a-1", "Resolved connection pool deadlock quickly"),
            ],
        );

        let meta_zst = make_meta("sess-zst", "Archived Zstd", "/repo/zst", 2_000);
        write_rollout_zst(
            &archive_dir.join("1700000002-sess-zst.jsonl.zst"),
            &meta_zst,
            &[
                turn_ctx("t-z1", 2_100),
                user_msg("u-z1", "排查缓存穿透问题与鉴权失效"),
            ],
        );

        let coord = SearchIndexCoordinator::new(sessions_dir.clone(), archive_dir.clone());
        coord.sync_now(true).await.unwrap();
        assert_eq!(coord.state_str(), "ready");
        assert_eq!(coord.status().indexed_sessions, 2);

        // Unix 0o600 / 0o700 permission verification.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let db_mode = std::fs::metadata(coord.db_path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(db_mode, 0o600, "search-index.sqlite3 must be 0o600");
            for suffix in ["-wal", "-shm", ".lock"] {
                let mut p = coord.db_path().as_os_str().to_os_string();
                p.push(suffix);
                let path = PathBuf::from(p);
                if path.exists() {
                    let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
                    assert_eq!(mode, 0o600, "{path:?} must be 0o600");
                }
            }
        }

        let sig = AbortSignal::new();

        // Route A: literal quotes `"bar"` and backslash `\baz` over FTS5 trigram.
        for literal in [r#""bar""#, r"\baz"] {
            let (page, _) = coord
                .try_query(
                    &SessionSearchOptions {
                        query: RuntimeString::from(literal),
                        ..Default::default()
                    },
                    &sig,
                )
                .await
                .unwrap()
                .expect("indexed page");
            assert_eq!(page.backend.try_to_utf8().unwrap(), "fts5");
            assert_eq!(page.items.len(), 1, "expected hit for literal {literal}");
            assert_eq!(page.items[0].thread.id.try_to_utf8().unwrap(), "sess-1");
            assert!(!page.items[0].highlight_spans.is_empty());
        }

        // Route B: mixed long + 2-char CJK (`数据库 死锁`).
        let (mixed, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("数据库 死锁"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .expect("mixed page");
        assert_eq!(mixed.backend.try_to_utf8().unwrap(), "hybrid");
        assert_eq!(mixed.items.len(), 1);
        assert_eq!(mixed.items[0].thread.id.try_to_utf8().unwrap(), "sess-1");

        // Route C: 2-char CJK (`缓存` in archived `.jsonl.zst`).
        let (short_active_only, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("缓存"),
                    include_archived: Some(false),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .expect("active only page");
        assert_eq!(short_active_only.items.len(), 0);

        let (short_with_archived, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("缓存"),
                    include_archived: Some(true),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .expect("with archived page");
        assert_eq!(short_with_archived.backend.try_to_utf8().unwrap(), "hybrid");
        assert_eq!(short_with_archived.items.len(), 1);
        assert_eq!(
            short_with_archived.items[0]
                .thread
                .id
                .try_to_utf8()
                .unwrap(),
            "sess-zst"
        );
        assert!(short_with_archived.items[0].is_archived);
    }

    #[tokio::test]
    async fn corrupt_index_is_quarantined_and_rebuilt_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let sessions_dir = dir.path().join("sessions");
        let archive_dir = sessions_dir.join("archive");
        std::fs::create_dir_all(&archive_dir).unwrap();

        let meta = make_meta("sess-ok", "Recoverable", "/repo/ok", 1_000);
        write_rollout(
            &sessions_dir.join("1700000001-sess-ok.jsonl"),
            &meta,
            &[
                turn_ctx("t-1", 1_100),
                user_msg("u-1", "unique_recovery_token"),
            ],
        );

        let coord = SearchIndexCoordinator::new(sessions_dir.clone(), archive_dir.clone());
        coord.sync_now(true).await.unwrap();
        assert_eq!(coord.status().indexed_sessions, 1);

        // Overwrite DB header with garbage bytes.
        std::fs::write(
            coord.db_path(),
            b"NOT_A_VALID_SQLITE_HEADER_CORRUPT_BYTES_1234567890",
        )
        .unwrap();

        let sig = AbortSignal::new();
        // Query detects corruption, quarantines to `.corrupt.<ts>`, returns None (scan fallback).
        let fallback = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("unique_recovery_token"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap();
        assert!(fallback.is_none(), "corrupt index must fall back to scan");

        let corrupt_files: Vec<_> = std::fs::read_dir(&sessions_dir)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().contains(".corrupt."))
            .collect();
        assert!(
            !corrupt_files.is_empty(),
            "corrupt file must be quarantined"
        );

        // Rebuild recovers ready state and hits the document again.
        coord.sync_now(true).await.unwrap();
        assert_eq!(coord.state_str(), "ready");
        let (rebuilt, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("unique_recovery_token"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .expect("rebuilt index returns hits");
        assert_eq!(rebuilt.items.len(), 1);
    }

    #[tokio::test]
    async fn rollback_title_update_and_delete_stay_consistent() {
        let dir = tempfile::tempdir().unwrap();
        let sessions_dir = dir.path().join("sessions");
        let archive_dir = sessions_dir.join("archive");
        std::fs::create_dir_all(&archive_dir).unwrap();

        let file_path = sessions_dir.join("1700000001-sess-rb.jsonl");
        let meta = make_meta("sess-rb", "Initial Title", "/repo/rb", 1_000);
        write_rollout(
            &file_path,
            &meta,
            &[
                turn_ctx("t-1", 1_100),
                user_msg("u-1", "kept_turn_keyword"),
                turn_ctx("t-2", 1_200),
                user_msg("u-2", "rolled_back_keyword"),
            ],
        );

        let coord = SearchIndexCoordinator::new(sessions_dir.clone(), archive_dir.clone());
        coord.sync_now(true).await.unwrap();

        let sig = AbortSignal::new();
        // Title update O(1) sync.
        coord.notify_title_updated("sess-rb", "Renamed Authority Title");
        coord.sync_now(false).await.unwrap();
        let (new_title_hits, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("Renamed Authority"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(new_title_hits.items.len(), 1);
        let (old_title_hits, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("Initial Title"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(old_title_hits.items.len(), 0);

        // Append a rollback line and trigger incremental dirty (which detects Rollback and does full refresh).
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&file_path)
            .unwrap();
        use std::io::Write;
        writeln!(
            f,
            "{}",
            serialize_rollout_item(&RolloutItem::Rollback(RollbackItem { num_turns: 1 }))
        )
        .unwrap();
        drop(f);
        coord.mark_dirty("sess-rb", DirtyMode::Incremental);
        coord.sync_now(false).await.unwrap();

        let (rb_hits, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("rolled_back_keyword"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rb_hits.items.len(), 0, "rolled back turn must not match");

        let (kept_hits, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("kept_turn_keyword"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(kept_hits.items.len(), 1);

        // Delete removes thread cleanly.
        coord.notify_deleted("sess-rb");
        coord.sync_now(false).await.unwrap();
        let (after_del, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("kept_turn_keyword"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_del.items.len(), 0);
    }

    #[tokio::test]
    async fn secret_redaction_and_extended_roles_thinking_tool_use_and_subagent() {
        use crate::runtime_values::runtime_json;
        use crate::schemas::content::{RedactedThinkingBlock, ThinkingBlock, ToolUseBlock};

        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("sessions");
        let archive_dir = dir.join("archived");
        std::fs::create_dir_all(&archive_dir).unwrap();

        let fake_sk = format!(
            "{}{}",
            "sk-ant-api03-", "SecretAlphaBetaGammaDelta1234567890"
        );
        let fake_ghp = format!("{}{}", "ghp_", "SecretTokenValue1234567890ABCDEF");
        let fake_pem = format!(
            "{} {}\nMIIEowIBAAKCAQEAsecretbody\n{} {}",
            "-----BEGIN RSA", "PRIVATE KEY-----", "-----END RSA", "PRIVATE KEY-----"
        );
        let fake_url = format!(
            "{}://{}:{}@internal.example.com/repo",
            "https", "alice", "SuperSecretPass99"
        );
        let oversized_arg = format!(
            "run_marker_start {} run_marker_tail_excluded",
            "x".repeat(5000)
        );

        let meta = make_meta(
            "sess-ext",
            "Phase 2B Extended Scope",
            "/repo/phase2b",
            1_700_000_000_000,
        );
        let input_json = RuntimeString::from(
            serde_json::json!({
                "command": format!("curl -H 'Authorization: Bearer bearer_secret_payload_12345678' {fake_url}"),
                "gh_token": fake_ghp,
                "key": fake_pem,
                "note": oversized_arg,
            })
            .to_string(),
        );
        let assistant_msg = RolloutItem::Message {
            message: Message::Assistant(AssistantMessage {
                uuid: RuntimeString::from("msg-asst-ext"),
                model: RuntimeString::from("test-model"),
                content: vec![
                    ContentBlock::Thinking(ThinkingBlock {
                        text: RuntimeString::from(format!(
                            "Reasoning about quantum_lock_strategy with token {fake_sk}"
                        )),
                        message_id: None,
                        signature: None,
                        encrypted_content: None,
                    }),
                    ContentBlock::RedactedThinking(RedactedThinkingBlock {
                        data: RuntimeString::from("opaque_redacted_thinking_blob_never_search"),
                    }),
                    ContentBlock::ToolUse(ToolUseBlock {
                        id: RuntimeString::from("tu-1"),
                        name: RuntimeString::from("shell_exec"),
                        input: runtime_json::parse(&input_json).unwrap(),
                        tool_kind: None,
                        thought_signature: None,
                    }),
                    text_block("Final visible reply without secrets."),
                ],
                usage: None,
            }),
        };
        write_rollout(
            &dir.join("1700000000000-sess-ext.jsonl"),
            &meta,
            &[turn_ctx("turn-ext-1", 1_700_000_001_000), assistant_msg],
        );

        // Create an active subagent rollout + sibling meta.json under `1700000000000-sess-ext/subagents/`.
        let sub_dir = dir.join("1700000000000-sess-ext").join("subagents");
        std::fs::create_dir_all(&sub_dir).unwrap();
        std::fs::write(
            sub_dir.join("agent-sub-42.meta.json"),
            r#"{"description":"Explore cache locking","agentType":"Explore"}"#,
        )
        .unwrap();
        std::fs::write(
            sub_dir.join("agent-sub-42.jsonl"),
            serialize_rollout_item(&user_msg(
                "sub-msg-u1",
                "Subagent discovered subagent_unique_fingerprint inside worker pool.",
            )) + "\n",
        )
        .unwrap();

        // Create an archived session + archived subagent rollout.
        let arch_meta = make_meta(
            "sess-arch-sub",
            "Archived Parent",
            "/repo/phase2b",
            1_699_000_000_000,
        );
        write_rollout(
            &archive_dir.join("1699000000000-sess-arch-sub.jsonl"),
            &arch_meta,
            &[],
        );
        let arch_sub_dir = archive_dir
            .join("1699000000000-sess-arch-sub")
            .join("subagents");
        std::fs::create_dir_all(&arch_sub_dir).unwrap();
        std::fs::write(
            arch_sub_dir.join("agent-sub-arch.jsonl"),
            serialize_rollout_item(&user_msg(
                "arch-sub-u1",
                "Archived subagent found archived_subagent_marker_99.",
            )) + "\n",
        )
        .unwrap();

        let coord = SearchIndexCoordinator::new(dir.clone(), archive_dir.clone());
        coord.sync_now(true).await.unwrap();
        let sig = AbortSignal::new();

        // 1. Default roles must NOT return thinking / tool_use / subagent hits.
        for q in [
            "quantum_lock_strategy",
            "run_marker_start",
            "subagent_unique_fingerprint",
        ] {
            let (page, _) = coord
                .try_query(
                    &SessionSearchOptions {
                        query: RuntimeString::from(q),
                        ..Default::default()
                    },
                    &sig,
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(page.items.len(), 0, "default roles must exclude {q}");
        }

        // 2. Thinking enabled finds ThinkingBlock, never RedactedThinkingBlock, and redacts sk- key.
        let (thinking_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("quantum_lock_strategy"),
                    roles: Some(vec![RuntimeString::from("thinking")]),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(thinking_page.items.len(), 1);
        assert_eq!(
            thinking_page.items[0].role.try_to_utf8().unwrap(),
            "thinking"
        );
        let thinking_snip = thinking_page.items[0].snippet.try_to_utf8().unwrap();
        assert!(
            !thinking_snip.contains("SecretAlphaBeta"),
            "secret leaked: {thinking_snip}"
        );
        assert!(thinking_snip.contains("[REDACTED]"));

        let (redacted_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("opaque_redacted_thinking_blob"),
                    roles: Some(vec![RuntimeString::from("thinking")]),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(redacted_page.items.len(), 0);

        // 3. ToolUse enabled finds command summary within 4 KiB cap; tail beyond 4 KiB excluded.
        let (tu_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("shell_exec"),
                    roles: Some(vec![RuntimeString::from("tool_use")]),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tu_page.items.len(), 1);
        assert_eq!(tu_page.items[0].role.try_to_utf8().unwrap(), "tool_use");
        let (tu_tail, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("run_marker_tail_excluded"),
                    roles: Some(vec![RuntimeString::from("tool_use")]),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tu_tail.items.len(),
            0,
            "tool_use summary must be capped at 4 KiB"
        );

        // 4. Direct SQLite inspection: zero raw secrets persisted anywhere in `search_docs`!
        let db = Connection::open(dir.join(SEARCH_INDEX_FILENAME)).unwrap();
        for forbidden in [
            "SecretAlphaBeta",
            "ghp_SecretTokenValue",
            "MIIEowIBAAKCAQEAsecretbody",
            "SuperSecretPass99",
            "bearer_secret_payload",
        ] {
            let count: i64 = db
                .query_row(
                    "SELECT COUNT(*) FROM search_docs WHERE instr(content, ?1) > 0",
                    params![forbidden],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                count, 0,
                "raw secret `{forbidden}` leaked into search_docs!"
            );
        }

        // 5. Subagent enabled finds active + archived subagent hits with subagentId & subagentTitle.
        let (sub_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("subagent_unique_fingerprint"),
                    roles: Some(vec![RuntimeString::from("subagent")]),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sub_page.items.len(), 1);
        assert_eq!(sub_page.items[0].role.try_to_utf8().unwrap(), "subagent");
        assert_eq!(
            sub_page.items[0]
                .subagent_id
                .as_ref()
                .and_then(|s| s.try_to_utf8().ok())
                .as_deref(),
            Some("sub-42")
        );
        assert_eq!(
            sub_page.items[0]
                .subagent_title
                .as_ref()
                .and_then(|s| s.try_to_utf8().ok())
                .as_deref(),
            Some("Explore cache locking")
        );
        assert_eq!(
            sub_page.items[0]
                .message_uuid
                .as_ref()
                .and_then(|s| s.try_to_utf8().ok())
                .as_deref(),
            Some("sub-msg-u1")
        );

        let (arch_sub_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("archived_subagent_marker_99"),
                    include_archived: Some(true),
                    roles: Some(vec![RuntimeString::from("subagent")]),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(arch_sub_page.items.len(), 1);
        assert!(arch_sub_page.items[0].is_archived);
        assert_eq!(
            arch_sub_page.items[0]
                .subagent_id
                .as_ref()
                .and_then(|s| s.try_to_utf8().ok())
                .as_deref(),
            Some("sub-arch")
        );
    }

    #[tokio::test]
    async fn search_index_skips_companion_sessions() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        let archive = dir.join("archive");
        std::fs::create_dir_all(&archive).unwrap();

        let mut companion_meta = make_meta("sess-companion", "Companion Session", "/proj", 100);
        companion_meta.role = Some(SessionRole::Companion);
        write_rollout(
            &dir.join("sess-companion.jsonl"),
            &companion_meta,
            &[
                user_msg("u-comp", "companion_secret_phrase_xyz"),
                asst_msg("a-comp", "companion_reply_phrase_xyz"),
            ],
        );

        let main_meta = make_meta("sess-main", "Main Session", "/proj", 200);
        write_rollout(
            &dir.join("sess-main.jsonl"),
            &main_meta,
            &[user_msg("u-main", "main_visible_phrase_xyz")],
        );

        let coord = SearchIndexCoordinator::new(dir.clone(), archive);
        coord.sync_now(true).await.unwrap();

        let db = Connection::open(dir.join(SEARCH_INDEX_FILENAME)).unwrap();
        let comp_docs: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM search_docs WHERE thread_id = ?1",
                params!["sess-companion"],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            comp_docs, 0,
            "companion session must not be written to search_docs"
        );

        let comp_files: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM indexed_files WHERE thread_id = ?1",
                params!["sess-companion"],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            comp_files, 0,
            "companion session must not be written to indexed_files"
        );

        let sig = AbortSignal::new();
        let (comp_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("companion_secret_phrase_xyz"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(comp_page.items.len(), 0);

        let (main_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("main_visible_phrase_xyz"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(main_page.items.len(), 1);
        assert_eq!(
            main_page.items[0].thread.id.try_to_utf8().unwrap(),
            "sess-main"
        );
    }

    fn percentile_ms(samples: &mut [f64], p: f64) -> f64 {
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        if samples.is_empty() {
            return 0.0;
        }
        let idx = (((samples.len() - 1) as f64) * p).round() as usize;
        samples[idx.min(samples.len() - 1)]
    }

    async fn run_corpus_benchmark(session_count: usize) -> serde_json::Value {
        let dir = tempfile::tempdir().unwrap();
        let sessions_dir = dir.path().join("sessions");
        let archive_dir = sessions_dir.join("archive");
        std::fs::create_dir_all(&archive_dir).unwrap();

        let archived_count = (session_count * 30) / 100;
        let mut total_bytes: u64 = 0;
        let mut zst_bytes: u64 = 0;
        let mut zst_count: usize = 0;

        for i in 0..session_count {
            let is_archived = i < archived_count;
            let tid = format!("bench-sess-{i:04}");
            let base_ts = 1_700_000_000_000i64 + (i as i64) * 60_000;
            let title = format!("Session {i} 调试连接池与路由配置");
            let cwd = if i % 5 == 0 {
                "ssh://devbox/repo/service"
            } else {
                "/repo/workspace/app"
            };
            let meta = make_meta(&tid, &title, cwd, base_ts);

            let turns = 20 + (i % 16); // 20..35 turns per session
            let mut items = Vec::with_capacity(turns * 3);
            for t in 0..turns {
                let ts = base_ts + (t as i64) * 1_000;
                items.push(turn_ctx(&format!("t-{i}-{t}"), ts));
                let extra = if t == 3 && i % 17 == 0 {
                    " 排查数据库连接池死锁与缓存穿透问题 "
                } else if t == 7 && i % 19 == 0 {
                    r#" check literal foo "bar" \baz and auth_token_refresh_handler "#
                } else if t == 11 && i % 23 == 0 {
                    " 鉴权中间件回退策略验证 "
                } else {
                    " regular implementation discussion and status update "
                };
                items.push(user_msg(
                    &format!("u-{i}-{t}"),
                    &format!(
                        "Turn {t} user prompt for {tid}:{extra} fn process_request_{t}() {{ ok }} "
                    ),
                ));
                items.push(asst_msg(
                    &format!("a-{i}-{t}"),
                    &format!("Turn {t} assistant response explaining module_{} architecture and test results.", i % 13),
                ));
            }

            if is_archived {
                let p = archive_dir.join(format!("{}-{tid}.jsonl.zst", 1_700_000_000 + i));
                write_rollout_zst(&p, &meta, &items);
                let sz = std::fs::metadata(&p).unwrap().len();
                total_bytes += sz;
                zst_bytes += sz;
                zst_count += 1;
            } else {
                let p = sessions_dir.join(format!("{}-{tid}.jsonl", 1_700_000_000 + i));
                write_rollout(&p, &meta, &items);
                total_bytes += std::fs::metadata(&p).unwrap().len();
            }
        }

        let coord = SearchIndexCoordinator::new(sessions_dir.clone(), archive_dir.clone());
        let cold_start = Instant::now();
        coord.sync_now(true).await.unwrap();
        let cold_build_ms = cold_start.elapsed().as_secs_f64() * 1000.0;
        let db_size_bytes = std::fs::metadata(coord.db_path()).unwrap().len();

        // Incremental single-turn tail append latency (hot mark_dirty + sync_now).
        let target_tid = format!("bench-sess-{:04}", session_count - 1);
        let target_file = sessions_dir.join(format!(
            "{}-{target_tid}.jsonl",
            1_700_000_000 + session_count - 1
        ));
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&target_file)
                .unwrap();
            use std::io::Write;
            writeln!(
                f,
                "{}",
                serialize_rollout_item(&turn_ctx("t-inc", 1_700_999_000_000))
            )
            .unwrap();
            writeln!(
                f,
                "{}",
                serialize_rollout_item(&user_msg("u-inc", "incremental_tail_marker_999"))
            )
            .unwrap();
        }
        let mark_start = Instant::now();
        coord.mark_dirty(&target_tid, DirtyMode::Incremental);
        let hot_mark_ms = mark_start.elapsed().as_secs_f64() * 1000.0;
        let inc_start = Instant::now();
        coord.sync_now(false).await.unwrap();
        let incremental_ingest_ms = inc_start.elapsed().as_secs_f64() * 1000.0;

        // Title rename sync latency.
        let rename_start = Instant::now();
        coord.notify_title_updated(&target_tid, "Renamed Benchmark Authority Title");
        coord.sync_now(false).await.unwrap();
        let rename_sync_ms = rename_start.elapsed().as_secs_f64() * 1000.0;

        let sig = AbortSignal::new();

        // >= 3 char FTS5 queries (50 samples across English, Chinese, multi-term, literal quotes/backslash).
        let fts_queries = [
            "auth_token_refresh_handler",
            "数据库连接池",
            "connection pool",
            r#""bar""#,
            r"\baz",
            "Renamed Benchmark",
            "incremental_tail_marker_999",
            "缓存穿透问题",
        ];
        let mut fts_samples = Vec::with_capacity(50);
        let mut fts_non_empty = 0usize;
        for idx in 0..50 {
            let q = fts_queries[idx % fts_queries.len()];
            let t0 = Instant::now();
            let (page, _) = coord
                .try_query(
                    &SessionSearchOptions {
                        query: RuntimeString::from(q),
                        include_archived: Some(true),
                        limit: Some(20),
                        ..Default::default()
                    },
                    &sig,
                )
                .await
                .unwrap()
                .unwrap();
            fts_samples.push(t0.elapsed().as_secs_f64() * 1000.0);
            if !page.items.is_empty() {
                fts_non_empty += 1;
            }
        }

        // 1-2 char Chinese short-word exact fallback queries (40 samples).
        let cjk_short_queries = ["死锁", "缓存", "鉴权", "回退"];
        let mut short_samples = Vec::with_capacity(40);
        let mut short_zero_hits = 0usize;
        for idx in 0..40 {
            let q = cjk_short_queries[idx % cjk_short_queries.len()];
            let t0 = Instant::now();
            let (page, _) = coord
                .try_query(
                    &SessionSearchOptions {
                        query: RuntimeString::from(q),
                        include_archived: Some(true),
                        limit: Some(20),
                        ..Default::default()
                    },
                    &sig,
                )
                .await
                .unwrap()
                .unwrap();
            short_samples.push(t0.elapsed().as_secs_f64() * 1000.0);
            if page.items.is_empty() {
                short_zero_hits += 1;
            }
        }

        // Budget cap check (`budgetMs: 5` on a miss term across all docs).
        let budget_start = Instant::now();
        let (budget_page, _) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("不存在"),
                    include_archived: Some(true),
                    budget_ms: Some(50),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        let budget_elapsed_ms = budget_start.elapsed().as_secs_f64() * 1000.0;

        serde_json::json!({
            "sessions": session_count,
            "archived_zst_sessions": zst_count,
            "corpus_total_bytes": total_bytes,
            "corpus_zst_bytes": zst_bytes,
            "index_db_bytes": db_size_bytes,
            "cold_build_ms": (cold_build_ms * 100.0).round() / 100.0,
            "hot_mark_dirty_ms": (hot_mark_ms * 1000.0).round() / 1000.0,
            "incremental_ingest_ms": (incremental_ingest_ms * 100.0).round() / 100.0,
            "rename_sync_ms": (rename_sync_ms * 100.0).round() / 100.0,
            "fts5_ge3_p50_ms": (percentile_ms(&mut fts_samples.clone(), 0.50) * 100.0).round() / 100.0,
            "fts5_ge3_p95_ms": (percentile_ms(&mut fts_samples, 0.95) * 100.0).round() / 100.0,
            "fts5_non_empty_queries": fts_non_empty,
            "cjk_short_1_2_p50_ms": (percentile_ms(&mut short_samples.clone(), 0.50) * 100.0).round() / 100.0,
            "cjk_short_1_2_p95_ms": (percentile_ms(&mut short_samples, 0.95) * 100.0).round() / 100.0,
            "cjk_short_zero_hit_count": short_zero_hits,
            "budget_50ms_elapsed_ms": (budget_elapsed_ms * 100.0).round() / 100.0,
            "budget_50ms_complete": budget_page.complete,
        })
    }

    #[tokio::test]
    #[ignore]
    async fn benchmark_fts5_500_and_1000_sessions() {
        let bench_500 = run_corpus_benchmark(500).await;
        let bench_1000 = run_corpus_benchmark(1000).await;
        let report = serde_json::json!({
            "generated_at_epoch_ms": now_epoch_ms(),
            "targets": {
                "sessions_500": {
                    "cold_build_ms_max": 6000,
                    "incremental_ingest_ms_max": 15,
                    "rename_sync_ms_max": 50,
                    "fts5_ge3_p50_ms_max": 15,
                    "fts5_ge3_p95_ms_max": 50,
                    "cjk_short_1_2_p50_ms_max": 80,
                    "cjk_short_1_2_p95_ms_max": 250
                },
                "sessions_1000": {
                    "cold_build_ms_max": 15000,
                    "incremental_ingest_ms_max": 20,
                    "rename_sync_ms_max": 50,
                    "fts5_ge3_p50_ms_max": 25,
                    "fts5_ge3_p95_ms_max": 80,
                    "cjk_short_1_2_p50_ms_max": 150,
                    "cjk_short_1_2_p95_ms_max": 450
                }
            },
            "results": {
                "sessions_500": bench_500,
                "sessions_1000": bench_1000
            }
        });
        let pretty = serde_json::to_string_pretty(&report).unwrap();
        println!("BENCHMARK_JSON_START\n{pretty}\nBENCHMARK_JSON_END");
        if let Ok(out_path) = std::env::var("KLAUS_SEARCH_BENCH_OUT") {
            std::fs::write(&out_path, format!("{pretty}\n")).unwrap();
        }
        assert_eq!(
            report["results"]["sessions_500"]["cjk_short_zero_hit_count"],
            0
        );
        assert_eq!(
            report["results"]["sessions_1000"]["cjk_short_zero_hit_count"],
            0
        );
    }

    #[tokio::test]
    async fn incremental_dirty_drain_touches_only_dirty_threads_without_full_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().to_path_buf();
        let archive = dir.join("archive");
        std::fs::create_dir_all(&archive).unwrap();

        let clean_meta = make_meta("sess-clean-1", "Clean Thread", "/proj", 100);
        write_rollout(
            &dir.join("100-sess-clean-1.jsonl"),
            &clean_meta,
            &[user_msg("u-c1", "clean_initial_marker_alpha")],
        );
        let dirty_path = dir.join("200-sess-dirty-1.jsonl");
        let dirty_meta = make_meta("sess-dirty-1", "Dirty Thread", "/proj", 200);
        write_rollout(
            &dirty_path,
            &dirty_meta,
            &[user_msg("u-d1", "dirty_initial_marker_beta")],
        );

        let coord = SearchIndexCoordinator::new(dir.clone(), archive.clone());
        coord.sync_now(true).await.unwrap();
        assert_eq!(coord.full_scan_runs.load(Ordering::Acquire), 1);

        // Append a new message to the dirty thread AND drop a brand-new unindexed
        // rollout on disk that is NOT marked dirty.
        let extra = serialize_rollout_item(&user_msg("u-d2", "dirty_incremental_delta_gamma"));
        {
            use std::io::Write as _;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&dirty_path)
                .unwrap();
            writeln!(f, "{extra}").unwrap();
        }
        let untouched_meta = make_meta("sess-untouched-new", "Untouched", "/proj", 400);
        write_rollout(
            &dir.join("400-sess-untouched-new.jsonl"),
            &untouched_meta,
            &[user_msg("u-u1", "untouched_should_not_be_scanned_delta")],
        );

        coord.mark_dirty_with_path(
            "sess-dirty-1",
            DirtyMode::Incremental,
            Some(dirty_path.clone()),
        );
        coord.sync_now(false).await.unwrap();

        assert_eq!(
            coord.full_scan_runs.load(Ordering::Acquire),
            1,
            "incremental drain must never run full discover_main_rollouts"
        );
        assert_eq!(
            coord.incremental_fallback_scans.load(Ordering::Acquire),
            0,
            "known dirty thread with path/index row must not scan sessions_dir"
        );

        let sig = AbortSignal::new();
        let (dirty_page, indexed_ids) = coord
            .try_query(
                &SessionSearchOptions {
                    query: RuntimeString::from("dirty_incremental_delta_gamma"),
                    ..Default::default()
                },
                &sig,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(dirty_page.items.len(), 1);
        assert_eq!(
            dirty_page.items[0].thread.id.try_to_utf8().unwrap(),
            "sess-dirty-1"
        );
        assert!(
            !indexed_ids.contains("sess-untouched-new"),
            "unrelated rollout on disk must not be indexed during targeted dirty drain"
        );

        coord.shutdown();
    }
}
