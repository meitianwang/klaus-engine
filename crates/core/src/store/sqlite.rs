//! Common connection policy for local stores. A checked-out handle belongs to
//! one blocking operation. Never hold the pool state lock across SQLite or I/O.
use super::thread_index::{index_file_identity, IndexFileIdentity};
use rusqlite::Connection;
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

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

struct PoolState<T> {
    idle: VecDeque<Entry<T>>,
    active: Vec<(PathBuf, usize)>,
    quiesced: Vec<PathBuf>,
    last_activity_ms: Vec<(PathBuf, i64)>,
}

impl<T> PoolState<T> {
    const fn new() -> Self {
        Self {
            idle: VecDeque::new(),
            active: Vec::new(),
            quiesced: Vec::new(),
            last_activity_ms: Vec::new(),
        }
    }

    fn is_quiesced(&self, path: &Path) -> bool {
        self.quiesced.iter().any(|p| p == path)
    }

    fn active_for(&self, path: &Path) -> usize {
        self.active
            .iter()
            .find(|(p, _)| p == path)
            .map(|(_, count)| *count)
            .unwrap_or(0)
    }

    fn total_active(&self) -> usize {
        self.active.iter().map(|(_, count)| *count).sum()
    }

    fn increment_active(&mut self, path: &Path) {
        if let Some((_, count)) = self.active.iter_mut().find(|(p, _)| p == path) {
            *count += 1;
        } else {
            self.active.push((path.to_path_buf(), 1));
        }
        self.touch_activity(path);
    }

    fn decrement_active(&mut self, path: &Path) {
        if let Some(pos) = self.active.iter().position(|(p, _)| p == path) {
            if self.active[pos].1 <= 1 {
                self.active.swap_remove(pos);
            } else {
                self.active[pos].1 -= 1;
            }
        }
        self.touch_activity(path);
    }

    fn touch_activity(&mut self, path: &Path) {
        let now = now_epoch_ms();
        if let Some((_, ts)) = self.last_activity_ms.iter_mut().find(|(p, _)| p == path) {
            *ts = now;
        } else {
            if self.last_activity_ms.len() >= 64 {
                self.last_activity_ms.remove(0);
            }
            self.last_activity_ms.push((path.to_path_buf(), now));
        }
    }

    fn last_activity(&self, path: &Path) -> Option<i64> {
        self.last_activity_ms
            .iter()
            .find(|(p, _)| p == path)
            .map(|(_, ts)| *ts)
    }
}

/// Summary returned by [`Pool::evict_all`] and [`Pool::evict_all_and_quiesce`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EvictAllReport {
    pub evicted_idle: usize,
    pub remaining_active: usize,
}

/// Guard holding a database path quiesced while an atomic replacement swaps
/// files on disk. New checkouts for the path wait until the guard drops, and
/// returning leases drop their SQLite handles immediately instead of re-pooling.
pub(super) struct PoolQuiesceGuard<T: 'static> {
    pool: &'static Pool<T>,
    path: PathBuf,
}

impl<T: 'static> Drop for PoolQuiesceGuard<T> {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock().expect("sqlite pool state");
        state.quiesced.retain(|p| p != &self.path);
        self.pool.cv.notify_all();
    }
}

struct ActiveCheckoutGuard<'a, T> {
    pool: &'a Pool<T>,
    path: PathBuf,
    armed: bool,
}

impl<T> Drop for ActiveCheckoutGuard<'_, T> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self.pool.state.lock().expect("sqlite pool state");
        state.decrement_active(&self.path);
        self.pool.cv.notify_all();
    }
}

pub(super) struct Pool<T> {
    state: Mutex<PoolState<T>>,
    cv: Condvar,
    connection: fn(&T) -> Option<&Connection>,
}

impl<T: Send> Pool<T> {
    pub(super) const fn new(connection: fn(&T) -> Option<&Connection>) -> Self {
        Self {
            state: Mutex::new(PoolState::new()),
            cv: Condvar::new(),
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
        let (cached, _opening, mut active_guard) = loop {
            {
                let mut state = self.state.lock().expect("sqlite pool state");
                while state.is_quiesced(&path) {
                    state = self.cv.wait(state).expect("sqlite pool quiesce wait");
                }
            }
            let opening = lock
                .lock()
                .map_err(|_| io::Error::other("sqlite initialization panicked"))?;
            let mut state = self.state.lock().expect("sqlite pool state");
            if state.is_quiesced(&path) {
                drop(state);
                drop(opening);
                continue;
            }
            let cached = state
                .idle
                .iter()
                .rposition(|e| e.path == path)
                .and_then(|i| state.idle.remove(i));
            state.increment_active(&path);
            let active_guard = ActiveCheckoutGuard {
                pool: self,
                path: path.clone(),
                armed: true,
            };
            break (cached, opening, active_guard);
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
        active_guard.armed = false;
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
            let mut state = self.state.lock().expect("sqlite pool state");
            let (removed, keep): (VecDeque<_>, _) =
                state.idle.drain(..).partition(|e| e.path == path);
            state.idle = keep;
            removed
        };
        for entry in removed {
            self.discard(entry)?;
        }
        Ok(())
    }

    /// Close every idle pooled SQLite handle so main DB, `-wal`, and `-shm`
    /// file handles are released cleanly across platforms (including Windows).
    pub(super) fn evict_all(&self) -> io::Result<EvictAllReport> {
        let (removed, remaining_active) = {
            let mut state = self.state.lock().expect("sqlite pool state");
            let removed: VecDeque<_> = state.idle.drain(..).collect();
            let remaining_active = state.total_active();
            (removed, remaining_active)
        };
        let evicted_idle = removed.len();
        drop(removed);
        Ok(EvictAllReport {
            evicted_idle,
            remaining_active,
        })
    }

    /// Quiesce `path`, evict all idle handles in the pool, and wait up to
    /// `timeout` for every active lease on `path` to finish and close.
    /// Returns `WouldBlock` without keeping the path quiesced if active leases
    /// remain after `timeout`.
    pub(super) fn evict_all_and_quiesce(
        &'static self,
        path: &Path,
        timeout: Duration,
    ) -> io::Result<(PoolQuiesceGuard<T>, EvictAllReport)> {
        let path = std::path::absolute(path)?;
        let (removed, guard) = {
            let mut state = self.state.lock().expect("sqlite pool state");
            if state.is_quiesced(&path) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "sqlite path is already quiesced for replacement",
                ));
            }
            state.quiesced.push(path.clone());
            let removed: VecDeque<_> = state.idle.drain(..).collect();
            (
                removed,
                PoolQuiesceGuard {
                    pool: self,
                    path: path.clone(),
                },
            )
        };
        let evicted_idle = removed.len();
        // Drop closed connections outside the pool mutex so SQLite can cleanly
        // checkpoint and release all OS handles (`db`, `-wal`, `-shm`).
        drop(removed);

        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().expect("sqlite pool state");
        loop {
            let active_for_path = state.active_for(&path);
            if active_for_path == 0 {
                let extra: VecDeque<_> = state.idle.drain(..).collect();
                let remaining_active = state.total_active();
                drop(state);
                let total_evicted = evicted_idle + extra.len();
                drop(extra);
                return Ok((
                    guard,
                    EvictAllReport {
                        evicted_idle: total_evicted,
                        remaining_active,
                    },
                ));
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                drop(state);
                drop(guard);
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!(
                        "timed out waiting for {active_for_path} active sqlite lease(s) to close"
                    ),
                ));
            };
            let (next_state, wait_result) = self
                .cv
                .wait_timeout(state, remaining)
                .expect("sqlite pool active wait");
            state = next_state;
            if wait_result.timed_out() && state.active_for(&path) > 0 {
                let count = state.active_for(&path);
                drop(state);
                drop(guard);
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    format!("timed out waiting for {count} active sqlite lease(s) to close"),
                ));
            }
        }
    }

    // Normal close path for store teardown: let SQLite checkpoint WAL and close
    // every cached handle under `dir` so callers can remove the directory cleanly
    // on Windows without sharing-violation errors.
    pub(super) fn close_under(&self, dir: &Path) -> io::Result<()> {
        let dir = std::path::absolute(dir)?;
        let removed = {
            let mut state = self.state.lock().expect("sqlite pool state");
            let (removed, keep): (VecDeque<_>, _) =
                state.idle.drain(..).partition(|e| e.path.starts_with(&dir));
            state.idle = keep;
            removed
        };
        drop(removed);
        Ok(())
    }

    pub(super) fn active_count(&self, path: &Path) -> io::Result<usize> {
        let path = std::path::absolute(path)?;
        let state = self.state.lock().expect("sqlite pool state");
        Ok(state.active_for(&path))
    }

    pub(super) fn idle_count_for_path(&self, path: &Path) -> io::Result<usize> {
        let path = std::path::absolute(path)?;
        let state = self.state.lock().expect("sqlite pool state");
        Ok(state.idle.iter().filter(|e| e.path == path).count())
    }

    pub(super) fn last_activity_ms(&self, path: &Path) -> io::Result<Option<i64>> {
        let path = std::path::absolute(path)?;
        let state = self.state.lock().expect("sqlite pool state");
        Ok(state.last_activity(&path))
    }

    #[cfg(test)]
    pub(super) fn idle_count_under(&self, dir: &Path) -> io::Result<usize> {
        let dir = std::path::absolute(dir)?;
        let state = self.state.lock().expect("sqlite pool state");
        Ok(state
            .idle
            .iter()
            .filter(|e| e.path.starts_with(&dir))
            .count())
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
        let path = entry.path.clone();
        let can_pool = !std::thread::panicking()
            && entry.stamp.is_some()
            && (self.pool.connection)(&entry.db).is_some_and(Connection::is_autocommit);
        let evicted = {
            let mut state = self.pool.state.lock().expect("sqlite pool state");
            state.decrement_active(&path);
            self.pool.cv.notify_all();
            if can_pool && !state.is_quiesced(&path) {
                state.idle.push_back(entry);
                if state.idle.len() > MAX_IDLE {
                    state.idle.pop_front()
                } else {
                    None
                }
            } else {
                Some(entry)
            }
        };
        drop(evicted);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DummyDb {
        conn: Connection,
    }

    static TEST_POOL: Pool<DummyDb> = Pool::new(|db| Some(&db.conn));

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

    #[test]
    fn evict_all_and_quiesce_releases_idle_and_blocks_until_guard_drops() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("pool-test.sqlite3");
        {
            let lease = TEST_POOL
                .checkout(&db_path, || {
                    let conn = Connection::open(&db_path).map_err(io::Error::other)?;
                    configure_journal(&conn).map_err(io::Error::other)?;
                    conn.execute_batch("CREATE TABLE IF NOT EXISTS t(x INTEGER);")
                        .map_err(io::Error::other)?;
                    Ok(DummyDb { conn })
                })
                .unwrap();
            assert_eq!(TEST_POOL.active_count(&db_path).unwrap(), 1);
            let err = TEST_POOL
                .evict_all_and_quiesce(&db_path, Duration::from_millis(20))
                .err()
                .expect("active lease must block quiesce");
            assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
            drop(lease);
        }
        assert_eq!(TEST_POOL.active_count(&db_path).unwrap(), 0);
        assert_eq!(TEST_POOL.idle_count_for_path(&db_path).unwrap(), 1);

        let (guard, report) = TEST_POOL
            .evict_all_and_quiesce(&db_path, Duration::from_secs(1))
            .unwrap();
        assert!(report.evicted_idle >= 1);
        assert_eq!(TEST_POOL.idle_count_for_path(&db_path).unwrap(), 0);
        assert_eq!(TEST_POOL.active_count(&db_path).unwrap(), 0);

        let path_clone = db_path.clone();
        let waiter = std::thread::spawn(move || {
            let started = Instant::now();
            let lease = TEST_POOL
                .checkout(&path_clone, || {
                    let conn = Connection::open(&path_clone).map_err(io::Error::other)?;
                    Ok(DummyDb { conn })
                })
                .unwrap();
            drop(lease);
            started.elapsed()
        });
        std::thread::sleep(Duration::from_millis(40));
        drop(guard);
        let waited = waiter.join().unwrap();
        assert!(
            waited >= Duration::from_millis(30),
            "checkout should wait until quiesce guard drops, waited {waited:?}"
        );
        let _ = TEST_POOL.evict_all();
    }
}
