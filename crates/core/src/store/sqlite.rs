//! Common connection policy for local stores. A checked-out handle belongs to
//! one blocking operation. Never hold the idle-list lock across SQLite or I/O.
use super::thread_index::{index_file_identity, IndexFileIdentity};
use rusqlite::Connection;
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::SystemTime;

// A live WAL can supply page one even after the underlying database was
// overwritten. Check the main file first so callers keep their distinct
// recovery policies for derived indexes and authoritative metadata.
pub(super) fn has_valid_header(path: &Path) -> io::Result<bool> {
    let len = match std::fs::metadata(path) {
        Ok(meta) => meta.len(),
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(err) => return Err(err),
    };
    if len < 100 {
        // A newly created database is empty until SQLite initializes it.
        return Ok(len == 0);
    }
    let mut magic = [0u8; 16];
    std::fs::File::open(path)?.read_exact(&mut magic)?;
    Ok(&magic == b"SQLite format 3\0")
}

pub(crate) fn configure_journal(conn: &Connection) -> rusqlite::Result<()> {
    let mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    let wal = mode.eq_ignore_ascii_case("wal") || {
        // SQLite returns the actual mode when the VFS declines WAL. Do not
        // downgrade durability on rollback journals, or mask I/O and busy errors.
        let actual: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        actual.eq_ignore_ascii_case("wal")
    };
    conn.pragma_update(None, "synchronous", if wal { "NORMAL" } else { "FULL" })
}

const MAX_IDLE: usize = 8;

// SQLite cannot wait on every journal-mode upgrade: two simultaneous first
// opens can both hold read locks and fail immediately while upgrading to WAL.
// Serialize initialization per database, never the transactions using it.
fn checkout_lock(path: &Path) -> Arc<Mutex<()>> {
    type Locks = HashMap<PathBuf, Weak<Mutex<()>>>;
    static LOCKS: LazyLock<Mutex<Locks>> = LazyLock::new(Mutex::default);
    let mut locks = LOCKS.lock().expect("sqlite checkout locks");
    if let Some(lock) = locks.get(path).and_then(Weak::upgrade) {
        return lock;
    }
    locks.retain(|_, lock| lock.strong_count() != 0);
    let lock = Arc::new(Mutex::new(()));
    locks.insert(path.to_owned(), Arc::downgrade(&lock));
    lock
}

#[derive(PartialEq, Eq)]
struct Stamp {
    id: IndexFileIdentity,
    len: u64,
    modified: SystemTime,
}

impl Stamp {
    fn read(path: &Path) -> Option<Self> {
        let meta = path.metadata().ok()?;
        Some(Self {
            id: index_file_identity(path).ok()??,
            len: meta.len(),
            modified: meta.modified().ok()?,
        })
    }
}

struct Entry<T> {
    path: PathBuf,
    stamp: Option<Stamp>,
    db: T,
}

pub(super) struct Pool<T> {
    idle: Mutex<VecDeque<Entry<T>>>,
    connection: fn(&T) -> Option<&Connection>,
}

impl<T: Send> Pool<T> {
    pub(super) const fn new(connection: fn(&T) -> Option<&Connection>) -> Self {
        Self {
            idle: Mutex::new(VecDeque::new()),
            connection,
        }
    }

    pub(super) fn checkout(
        &'static self,
        path: &Path,
        open: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<Lease<T>> {
        let path = std::path::absolute(path)?;
        let lock = checkout_lock(&path);
        let _opening = lock
            .lock()
            .map_err(|_| io::Error::other("sqlite initialization panicked"))?;
        let cached = {
            let mut idle = self.idle.lock().expect("idle sqlite handles");
            idle.iter()
                .rposition(|e| e.path == path)
                .and_then(|i| idle.remove(i))
        };
        // A replaced, truncated or directly rewritten file must pass the
        // normal open-time validation and quarantine path again.
        let entry = match cached {
            Some(entry) if entry.stamp == Stamp::read(&path) => entry,
            stale => {
                if let Some(entry) = stale {
                    self.discard(entry)?;
                    self.evict(&path)?;
                }
                let db = open()?;
                Entry {
                    stamp: Stamp::read(&path),
                    path,
                    db,
                }
            }
        };
        Ok(Lease {
            pool: self,
            entry: Some(entry),
        })
    }

    // The last SQLite close normally checkpoints the WAL. A stale handle
    // must not rewrite a damaged header before quarantine can inspect it.
    fn discard(&self, entry: Entry<T>) -> io::Result<()> {
        if let Some(conn) = (self.connection)(&entry.db) {
            conn.set_db_config(
                rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                true,
            )
            .map_err(io::Error::other)?;
        }
        Ok(())
    }

    pub(super) fn evict(&self, path: &Path) -> io::Result<()> {
        let path = std::path::absolute(path)?;
        let removed = {
            let mut idle = self.idle.lock().expect("idle sqlite handles");
            let (removed, keep): (VecDeque<_>, _) = idle.drain(..).partition(|e| e.path == path);
            *idle = keep;
            removed
        };
        for entry in removed {
            self.discard(entry)?;
        }
        Ok(())
    }

    // Normal close path for store teardown: let SQLite checkpoint WAL and close
    // every cached handle under `dir` so callers can remove the directory cleanly
    // on Windows without sharing-violation errors.
    pub(super) fn close_under(&self, dir: &Path) -> io::Result<()> {
        let dir = std::path::absolute(dir)?;
        let removed = {
            let mut idle = self.idle.lock().expect("idle sqlite handles");
            let (removed, keep): (VecDeque<_>, _) =
                idle.drain(..).partition(|e| e.path.starts_with(&dir));
            *idle = keep;
            removed
        };
        drop(removed);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn idle_count_under(&self, dir: &Path) -> io::Result<usize> {
        let dir = std::path::absolute(dir)?;
        let idle = self.idle.lock().expect("idle sqlite handles");
        Ok(idle.iter().filter(|e| e.path.starts_with(&dir)).count())
    }
}

pub(super) fn close_pools_under(dir: &Path) -> io::Result<()> {
    super::thread_index::close_pooled_under(dir)?;
    super::thread_metadata::close_pooled_under(dir)?;
    super::search_index::close_pooled_under(dir)?;
    Ok(())
}

#[cfg(test)]
pub(super) fn pooled_handles_under(dir: &Path) -> io::Result<usize> {
    Ok(super::thread_index::idle_pooled_under(dir)?
        + super::thread_metadata::idle_pooled_under(dir)?
        + super::search_index::idle_pooled_under(dir)?)
}

pub(super) struct Lease<T: 'static> {
    pool: &'static Pool<T>,
    entry: Option<Entry<T>>,
}

impl<T> Deref for Lease<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.entry.as_ref().expect("checked out").db
    }
}

impl<T> DerefMut for Lease<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.entry.as_mut().expect("checked out").db
    }
}

impl<T> Drop for Lease<T> {
    fn drop(&mut self) {
        let entry = self.entry.take().expect("checked out");
        if std::thread::panicking()
            || entry.stamp.is_none()
            || !(self.pool.connection)(&entry.db).is_some_and(Connection::is_autocommit)
        {
            return;
        }
        let mut idle = self.pool.idle.lock().expect("idle sqlite handles");
        idle.push_back(entry);
        if idle.len() > MAX_IDLE {
            let oldest = idle.pop_front();
            drop(idle);
            drop(oldest);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unavailable_wal_keeps_full_synchronization() {
        let conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "synchronous", "OFF").unwrap();
        configure_journal(&conn).unwrap();
        let sync: i64 = conn
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(sync, 2);
    }
}
