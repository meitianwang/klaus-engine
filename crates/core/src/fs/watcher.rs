//! A recursive directory watcher — the file-watcher half of the incremental
//! index. It leans on the platform's native recursive file-notification backend
//! (inotify on Linux, FSEvents on macOS, ReadDirectoryChanges on Windows) and
//! layers a short coalescing window plus an ignore filter on top. Raw OS events
//! are debounced (or throttled) and delivered as a deduped, sorted batch of
//! absolute paths — the consumer (e.g. the file index) reconciles each path by
//! stat-ing it, which is robust to the inconsistent event shapes different
//! platforms report.

use notify::{recommended_watcher, Event, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::{HashMap, HashSet};
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Predicate that returns true to SKIP a path (POSIX-relative path, is-dir flag).
pub type WatchIgnore = Arc<dyn Fn(&str, bool) -> bool + Send + Sync>;

/// Coalescing strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchMode {
    /// Flush a fixed window after the FIRST event of a burst.
    Debounce,
    /// Flush at most once per window even under a continuous stream.
    Throttle,
}

/// Options for [`DirectoryWatcher::start`].
pub struct DirectoryWatcherOptions {
    /// Root directory to watch (absolute).
    pub root: String,
    /// Return true to SKIP a path. `rel_path` is the POSIX-style path relative
    /// to `root`; `is_dir` is true for directories. Skipped directories produce
    /// no batch entries.
    pub ignore: Option<WatchIgnore>,
    /// Coalesce window in milliseconds (default 50).
    pub debounce_ms: Option<u64>,
    /// Cap on the number of directory watchers (default 20000). Retained for
    /// compatibility; the native recursive backend manages its own handles.
    pub max_watchers: Option<usize>,
    /// Coalescing strategy (default [`WatchMode::Debounce`]).
    pub mode: Option<WatchMode>,
    /// Delivered a deduped, sorted batch of absolute changed paths.
    pub on_batch: Box<dyn Fn(Vec<String>) + Send>,
}

/// A recursive directory watcher delivering coalesced batches of changed paths.
pub struct DirectoryWatcher {
    watcher: Mutex<Option<RecommendedWatcher>>,
    cancel: CancellationToken,
    handle: Mutex<Option<JoinHandle<()>>>,
    active: AtomicBool,
    healthy: Arc<AtomicBool>,
}

impl DirectoryWatcher {
    /// Begin watching the tree under `root`.
    pub async fn start(opts: DirectoryWatcherOptions) -> notify::Result<DirectoryWatcher> {
        let root = opts.root.clone();
        let ignore = opts.ignore.clone();
        let debounce = Duration::from_millis(opts.debounce_ms.unwrap_or(50));
        let _max_watchers = opts.max_watchers.unwrap_or(20_000);
        let mode = opts.mode.unwrap_or(WatchMode::Debounce);
        let on_batch = opts.on_batch;

        // The native backend may report canonical (symlink-resolved) paths that
        // differ from `root`; keep both forms so a changed path can be mapped
        // back to a path lexically under the caller-facing root.
        let canonical_root = tokio::fs::canonicalize(&root)
            .await
            .map(crate::fs::node_path::simplify_host)
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| root.clone());

        let (tx, rx) = mpsc::unbounded_channel::<String>();

        let cb_root = root.clone();
        let cb_canon = canonical_root.clone();
        let cb_ignore = ignore.clone();
        let healthy = Arc::new(AtomicBool::new(true));
        let callback_healthy = healthy.clone();
        let mut watcher = recommended_watcher(move |res: notify::Result<Event>| {
            // Keep backend failure observable so consumers can repair a lost
            // registration without rebuilding healthy watches periodically.
            let event = match res {
                Ok(e) => e,
                Err(_) => {
                    callback_healthy.store(false, Ordering::SeqCst);
                    return;
                }
            };
            for path in &event.paths {
                let path_str = path.to_string_lossy();
                let rel = match compute_rel(path_str.as_ref(), &cb_canon, &cb_root) {
                    Some(r) => r,
                    None => continue,
                };
                // We don't yet know if it's a dir; only filter when the predicate
                // rejects it as a FILE *and* as a DIR (a rejected file path can't
                // become a dir path under predicates that key on extension/name).
                let skip = match &cb_ignore {
                    Some(f) => (f.as_ref())(&rel, false) && (f.as_ref())(&rel, true),
                    None => false,
                };
                if skip {
                    continue;
                }
                let _ = tx.send(join(&cb_root, &rel));
            }
        })?;
        watcher.watch(Path::new(&root), RecursiveMode::Recursive)?;

        let cancel = CancellationToken::new();
        let handle = tokio::spawn(flusher_loop(rx, cancel.clone(), on_batch, mode, debounce));

        Ok(DirectoryWatcher {
            watcher: Mutex::new(Some(watcher)),
            cancel,
            handle: Mutex::new(Some(handle)),
            active: AtomicBool::new(true),
            healthy,
        })
    }

    /// Number of active watch registrations (for tests / diagnostics).
    pub fn watcher_count(&self) -> usize {
        if self.active.load(Ordering::SeqCst) {
            1
        } else {
            0
        }
    }

    /// Whether the registration remains active without a reported backend error.
    pub fn is_healthy(&self) -> bool {
        self.active.load(Ordering::SeqCst) && self.healthy.load(Ordering::SeqCst)
    }

    /// Stop watching and release all OS handles. Idempotent.
    pub fn close(&self) {
        if !self.active.swap(false, Ordering::SeqCst) {
            return;
        }
        self.cancel.cancel();
        *self.watcher.lock().unwrap() = None;
        if let Some(h) = self.handle.lock().unwrap().take() {
            h.abort();
        }
    }
}

impl Drop for DirectoryWatcher {
    fn drop(&mut self) {
        self.close();
    }
}

/// The coalescing loop: gather changed paths into a burst, wait out the window
/// (debounce or throttle), then deliver a deduped, sorted batch. Returns as soon
/// as the watcher is closed (no batch is delivered after close).
async fn flusher_loop(
    mut rx: mpsc::UnboundedReceiver<String>,
    cancel: CancellationToken,
    on_batch: Box<dyn Fn(Vec<String>) + Send>,
    mode: WatchMode,
    debounce: Duration,
) {
    let mut last_flush: Option<Instant> = None;
    loop {
        // Wait for the first event of a burst (or for close / channel shutdown).
        let first = tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            msg = rx.recv() => match msg {
                Some(p) => p,
                None => return,
            },
        };
        let mut pending: HashSet<String> = HashSet::new();
        pending.insert(first);

        // debounce: fixed window after the first event of a burst.
        // throttle: at most one flush per window, so a continuous stream drains
        // regularly (the remaining time until this window's flush is allowed).
        let wait = match mode {
            WatchMode::Throttle => match last_flush {
                Some(t) => debounce.saturating_sub(t.elapsed()),
                None => Duration::ZERO,
            },
            WatchMode::Debounce => debounce,
        };

        let sleep = tokio::time::sleep(wait);
        tokio::pin!(sleep);
        let mut channel_closed = false;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return,
                _ = &mut sleep => break,
                msg = rx.recv() => match msg {
                    Some(p) => { pending.insert(p); }
                    None => { channel_closed = true; break; }
                },
            }
        }

        last_flush = Some(Instant::now());
        let mut batch: Vec<String> = pending.into_iter().collect();
        batch.sort();
        if !batch.is_empty() {
            on_batch(batch);
        }
        if channel_closed {
            return;
        }
    }
}

/// Map an absolute changed `path` to a POSIX path relative to the watch root,
/// trying the canonical root first (the native backend may resolve symlinks)
/// then the caller-facing root. `None` for the root itself or an out-of-tree
/// path.
fn compute_rel(path: &str, canonical_root: &str, original_root: &str) -> Option<String> {
    let r1 = path_relative(canonical_root, path);
    if !r1.is_empty() && !r1.starts_with("..") {
        return Some(r1);
    }
    let r2 = path_relative(original_root, path);
    if !r2.is_empty() && !r2.starts_with("..") {
        return Some(r2);
    }
    None
}

/// `path.relative(from, to)` in the host dialect, rendered with `/` separators.
///
/// The result is only ever used as the ignore predicate's `rel_path`, which this module
/// documents as POSIX-style, so the separator is normalized after the comparison. Doing
/// the comparison itself by splitting on `/` alone made every Windows event look
/// out-of-tree: `C:\root\file` shares no `/`-delimited prefix with `C:\root`, so
/// [`compute_rel`] answered `None` for everything and the watcher delivered no batches at
/// all — the file index simply never saw a change on that platform.
fn path_relative(from: &str, to: &str) -> String {
    let relative = crate::permission::bash::node_path::relative(from, to);
    if cfg!(windows) {
        relative.replace('\\', "/")
    } else {
        relative
    }
}

/// Join a directory with a single child segment, POSIX-style.
fn join(a: &str, b: &str) -> String {
    if a.is_empty() {
        b.to_string()
    } else if a.ends_with('/') {
        format!("{a}{b}")
    } else {
        format!("{a}/{b}")
    }
}

/// Callback receiving POSIX-relative changed paths under a shared watch root.
pub(crate) type SharedBatchCallback = Arc<dyn Fn(&[String]) + Send + Sync>;

/// Normalize a watch root string into a platform-appropriate deduplication key.
///
/// On POSIX this collapses redundant slashes and strips trailing slashes while
/// preserving `"/"`. On Windows it additionally strips `\\?\` verbatim prefixes,
/// unifies separators to `\`, preserves drive roots (`c:\`), and folds ASCII/Unicode
/// case so equivalent paths share one underlying watcher.
pub(crate) fn normalize_watch_key_for_platform(raw: &str, windows: bool) -> String {
    if !windows {
        let mut out = String::with_capacity(raw.len());
        let mut prev_slash = false;
        for ch in raw.chars() {
            if ch == '/' {
                if !prev_slash {
                    out.push('/');
                    prev_slash = true;
                }
            } else {
                out.push(ch);
                prev_slash = false;
            }
        }
        while out.len() > 1 && out.ends_with('/') {
            out.pop();
        }
        return out;
    }

    let stripped = if let Some(rest) = raw
        .strip_prefix(r"\\?\UNC\")
        .or_else(|| raw.strip_prefix(r"\\?\unc\"))
    {
        format!(r"\\{rest}")
    } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        raw.to_string()
    };

    let unified = stripped.replace('/', "\\");
    let is_unc = unified.starts_with(r"\\");
    let body = if is_unc { &unified[2..] } else { &unified[..] };

    let mut collapsed = String::with_capacity(unified.len());
    if is_unc {
        collapsed.push_str(r"\\");
    }
    let mut prev_sep = false;
    for ch in body.chars() {
        if ch == '\\' {
            if !prev_sep {
                collapsed.push('\\');
                prev_sep = true;
            }
        } else {
            collapsed.push(ch);
            prev_sep = false;
        }
    }

    if is_unc {
        while collapsed.len() > 2 && collapsed.ends_with('\\') {
            collapsed.pop();
        }
    } else {
        let is_drive_root = |s: &str| {
            let bytes = s.as_bytes();
            bytes.len() == 3
                && bytes[0].is_ascii_alphabetic()
                && bytes[1] == b':'
                && bytes[2] == b'\\'
        };
        while collapsed.len() > 1 && collapsed.ends_with('\\') && !is_drive_root(&collapsed) {
            collapsed.pop();
        }
    }

    collapsed.to_lowercase()
}

/// Resolve a requested root path to `(dedup_key, watch_root)`.
///
/// Prefers `canonicalize` (without Windows verbatim prefixes) so symlink aliases
/// and macOS `/var` vs `/private/var` share one OS watcher; falls back safely to
/// the requested root when `canonicalize` fails.
pub(crate) async fn resolve_shared_watch_root(root: &str) -> (String, String) {
    let resolved = tokio::fs::canonicalize(root)
        .await
        .map(crate::fs::node_path::simplify_host)
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| root.to_string());
    let key = normalize_watch_key_for_platform(&resolved, cfg!(windows));
    (key, resolved)
}

struct SharedSubscriber {
    active: Arc<AtomicBool>,
    on_rel_batch: SharedBatchCallback,
}

struct SharedWatchEntry {
    key: String,
    #[cfg(test)]
    watch_root: String,
    watcher: DirectoryWatcher,
    subscribers: Arc<Mutex<HashMap<u64, SharedSubscriber>>>,
    #[cfg(test)]
    dispatch_batch: Arc<dyn Fn(Vec<String>) + Send + Sync>,
}

/// Reference-counted pool sharing one [`DirectoryWatcher`] per canonical
/// `realpath(root)` across multiple consumers (e.g. concurrent [`FileIndex`]
/// instances). When the last subscriber for a root drops or closes, the
/// underlying OS watcher is immediately stopped and reclaimed.
pub(crate) struct SharedDirectoryWatcherPool {
    entries: Mutex<HashMap<String, Arc<SharedWatchEntry>>>,
    init_locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    next_subscriber_id: AtomicU64,
    #[cfg(test)]
    total_watcher_starts: AtomicUsize,
}

/// Subscription lease returned by [`SharedDirectoryWatcherPool::subscribe`].
/// Dropping or closing it removes the subscriber and tears down the underlying
/// [`DirectoryWatcher`] as soon as the final subscriber leaves.
pub(crate) struct SharedWatchHandle {
    pool: Arc<SharedDirectoryWatcherPool>,
    entry: Arc<SharedWatchEntry>,
    subscriber_id: u64,
    active: Arc<AtomicBool>,
}

impl SharedWatchHandle {
    /// Stop receiving events and release this subscription. Idempotent.
    pub(crate) fn close(&self) {
        if !self.active.swap(false, Ordering::SeqCst) {
            return;
        }
        self.pool.unsubscribe(&self.entry, self.subscriber_id);
    }

    #[cfg(test)]
    pub(crate) fn key(&self) -> &str {
        &self.entry.key
    }
}

impl Drop for SharedWatchHandle {
    fn drop(&mut self) {
        self.close();
    }
}

impl SharedDirectoryWatcherPool {
    pub(crate) fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            init_locks: Mutex::new(HashMap::new()),
            next_subscriber_id: AtomicU64::new(1),
            #[cfg(test)]
            total_watcher_starts: AtomicUsize::new(0),
        }
    }

    fn init_lock_for(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .init_locks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = locks.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        if locks.len() > 64 {
            locks.retain(|_, weak| weak.strong_count() > 0);
        }
        let created = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(key.to_string(), Arc::downgrade(&created));
        created
    }

    fn try_attach(
        &self,
        key: &str,
        subscriber_id: u64,
        subscriber: &SharedSubscriber,
    ) -> Option<Arc<SharedWatchEntry>> {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = entries.get(key)?.clone();
        if !entry.watcher.is_healthy() {
            entries.remove(key);
            return None;
        }
        {
            let mut subs = entry
                .subscribers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            subs.insert(
                subscriber_id,
                SharedSubscriber {
                    active: subscriber.active.clone(),
                    on_rel_batch: subscriber.on_rel_batch.clone(),
                },
            );
        }
        Some(entry)
    }

    /// Subscribe to recursive change batches under `root`, sharing one
    /// underlying [`DirectoryWatcher`] per normalized `realpath(root)`.
    pub(crate) async fn subscribe(
        self: &Arc<Self>,
        root: String,
        early_ignore: Option<WatchIgnore>,
        debounce_ms: Option<u64>,
        on_rel_batch: SharedBatchCallback,
    ) -> notify::Result<SharedWatchHandle> {
        let (key, watch_root) = resolve_shared_watch_root(&root).await;
        let subscriber_id = self.next_subscriber_id.fetch_add(1, Ordering::Relaxed);
        let active = Arc::new(AtomicBool::new(true));
        let subscriber = SharedSubscriber {
            active: active.clone(),
            on_rel_batch,
        };

        if let Some(entry) = self.try_attach(&key, subscriber_id, &subscriber) {
            return Ok(SharedWatchHandle {
                pool: Arc::clone(self),
                entry,
                subscriber_id,
                active,
            });
        }

        // Single-flight cold start per normalized root so concurrent subscribers
        // never create duplicate OS watchers for the same directory.
        let key_lock = self.init_lock_for(&key);
        let _init_guard = key_lock.lock().await;

        if let Some(entry) = self.try_attach(&key, subscriber_id, &subscriber) {
            return Ok(SharedWatchHandle {
                pool: Arc::clone(self),
                entry,
                subscriber_id,
                active,
            });
        }

        let subscribers: Arc<Mutex<HashMap<u64, SharedSubscriber>>> =
            Arc::new(Mutex::new(HashMap::from([(subscriber_id, subscriber)])));
        let fanout_subs = subscribers.clone();
        let fanout_root = watch_root.clone();
        let dispatch_batch: Arc<dyn Fn(Vec<String>) + Send + Sync> = Arc::new(move |paths| {
            let rels: Vec<String> = paths
                .iter()
                .filter_map(|p| compute_rel(p, &fanout_root, &fanout_root))
                .collect();
            if rels.is_empty() {
                return;
            }
            let callbacks: Vec<SharedBatchCallback> = {
                let subs = fanout_subs
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                subs.values()
                    .filter(|s| s.active.load(Ordering::Acquire))
                    .map(|s| s.on_rel_batch.clone())
                    .collect()
            };
            for callback in callbacks {
                callback(&rels);
            }
        });
        let watcher_dispatch = dispatch_batch.clone();
        let on_batch: Box<dyn Fn(Vec<String>) + Send> = Box::new(move |paths| {
            watcher_dispatch(paths);
        });

        let watcher = DirectoryWatcher::start(DirectoryWatcherOptions {
            root: watch_root.clone(),
            ignore: early_ignore,
            debounce_ms,
            max_watchers: None,
            mode: None,
            on_batch,
        })
        .await?;

        #[cfg(test)]
        self.total_watcher_starts.fetch_add(1, Ordering::SeqCst);

        let entry = Arc::new(SharedWatchEntry {
            key: key.clone(),
            #[cfg(test)]
            watch_root,
            watcher,
            subscribers,
            #[cfg(test)]
            dispatch_batch,
        });
        {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            entries.insert(key, entry.clone());
        }

        Ok(SharedWatchHandle {
            pool: Arc::clone(self),
            entry,
            subscriber_id,
            active,
        })
    }

    fn unsubscribe(&self, entry: &Arc<SharedWatchEntry>, subscriber_id: u64) {
        let should_close = {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut subs = entry
                .subscribers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            subs.remove(&subscriber_id);
            let empty = subs.is_empty();
            drop(subs);
            if empty
                && entries
                    .get(&entry.key)
                    .is_some_and(|current| Arc::ptr_eq(current, entry))
            {
                entries.remove(&entry.key);
            }
            empty
        };
        if should_close {
            entry.watcher.close();
        }
    }

    #[cfg(test)]
    pub(crate) fn active_watcher_count(&self) -> usize {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    #[cfg(test)]
    pub(crate) fn subscriber_count_for_key(&self, key: &str) -> usize {
        let entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entries
            .get(key)
            .map(|entry| {
                entry
                    .subscribers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .len()
            })
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn watcher_count_for_key(&self, key: &str) -> usize {
        let entries = self
            .entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        entries
            .get(key)
            .map(|entry| entry.watcher.watcher_count())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn total_watcher_starts(&self) -> usize {
        self.total_watcher_starts.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn dispatch_rel_batch_for_test(&self, key: &str, rel_paths: &[&str]) -> bool {
        let entry = {
            let entries = self
                .entries
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            entries.get(key).cloned()
        };
        let Some(entry) = entry else {
            return false;
        };
        let abs_paths: Vec<String> = rel_paths
            .iter()
            .map(|rel| join(&entry.watch_root, rel))
            .collect();
        (entry.dispatch_batch)(abs_paths);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir() -> std::path::PathBuf {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let mut dir = std::env::temp_dir();
        let unique = format!(
            "ae-wthr-{}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        dir.push(unique);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    async fn sleep(ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }

    #[tokio::test]
    async fn delivers_coalesced_batches_in_throttle_mode() {
        let dir = temp_dir();
        let batches: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = batches.clone();
        let watcher = DirectoryWatcher::start(DirectoryWatcherOptions {
            root: dir.to_string_lossy().into_owned(),
            ignore: None,
            debounce_ms: Some(30),
            max_watchers: None,
            mode: Some(WatchMode::Throttle),
            on_batch: Box::new(move |paths| sink.lock().unwrap().push(paths)),
        })
        .await
        .unwrap();
        {
            std::fs::write(dir.join("a.ts"), "x").unwrap();
            std::fs::write(dir.join("b.ts"), "y").unwrap();
            let mut seen = false;
            for _ in 0..60 {
                if seen {
                    break;
                }
                let hit = batches
                    .lock()
                    .unwrap()
                    .iter()
                    .flatten()
                    .any(|p| p.ends_with("a.ts"));
                if hit {
                    seen = true;
                } else {
                    sleep(50).await;
                }
            }
            assert!(seen);
        }
        watcher.close();
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn close_is_idempotent() {
        let dir = temp_dir();
        let watcher = DirectoryWatcher::start(DirectoryWatcherOptions {
            root: dir.to_string_lossy().into_owned(),
            ignore: None,
            debounce_ms: Some(20),
            max_watchers: None,
            mode: None,
            on_batch: Box::new(|_| {}),
        })
        .await
        .unwrap();
        assert_eq!(watcher.watcher_count(), 1);
        watcher.close();
        assert_eq!(watcher.watcher_count(), 0);
        watcher.close(); // second close is a no-op
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn normalize_watch_key_handles_posix_and_windows_variants() {
        assert_eq!(
            normalize_watch_key_for_platform("/private/var/folders/a/repo/", false),
            "/private/var/folders/a/repo"
        );
        assert_eq!(
            normalize_watch_key_for_platform("/private/var//folders///a/repo///", false),
            "/private/var/folders/a/repo"
        );
        assert_eq!(normalize_watch_key_for_platform("/", false), "/");

        assert_eq!(
            normalize_watch_key_for_platform(r"C:\Users\Alice\Repo\", true),
            r"c:\users\alice\repo"
        );
        assert_eq!(
            normalize_watch_key_for_platform("c:/Users/Alice/Repo", true),
            r"c:\users\alice\repo"
        );
        assert_eq!(
            normalize_watch_key_for_platform(r"\\?\C:\Users\Alice\Repo\", true),
            r"c:\users\alice\repo"
        );
        assert_eq!(normalize_watch_key_for_platform(r"C:\", true), r"c:\");
        assert_eq!(normalize_watch_key_for_platform("c:/", true), r"c:\");
        assert_eq!(
            normalize_watch_key_for_platform(r"\\?\UNC\Server\Share\Dir\", true),
            r"\\server\share\dir"
        );
        assert_eq!(
            normalize_watch_key_for_platform("//server/share/dir/", true),
            r"\\server\share\dir"
        );
    }

    #[tokio::test]
    async fn resolve_shared_watch_root_falls_back_safely_when_canonicalize_fails() {
        let missing = "/tmp/klaus-nonexistent-shared-watch-root-999999/";
        let (key, watch_root) = resolve_shared_watch_root(missing).await;
        assert_eq!(watch_root, missing);
        assert_eq!(
            key,
            normalize_watch_key_for_platform(missing, cfg!(windows))
        );
    }

    #[tokio::test]
    async fn shared_watcher_pool_dedups_concurrent_subscribers_and_reclaims_on_last_drop() {
        let dir = temp_dir();
        let dir_str = dir.to_string_lossy().into_owned();
        let slash_alias = format!("{dir_str}/");
        #[cfg(unix)]
        let symlink_dir = {
            let link = dir.parent().unwrap().join(format!(
                "{}-link",
                dir.file_name().unwrap().to_string_lossy()
            ));
            std::os::unix::fs::symlink(&dir, &link).unwrap();
            link
        };
        #[cfg(unix)]
        let alias_str = symlink_dir.to_string_lossy().into_owned();
        #[cfg(not(unix))]
        let alias_str = slash_alias.clone();

        let pool = Arc::new(SharedDirectoryWatcherPool::new());
        let seen: Vec<Arc<Mutex<Vec<String>>>> =
            (0..4).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();

        let roots = vec![
            dir_str.clone(),
            slash_alias,
            alias_str.clone(),
            dir_str.clone(),
        ];

        // Subscribe all 4 concurrently (mixing realpath, trailing slash, and symlink).
        let futs = roots
            .into_iter()
            .zip(seen.iter().cloned())
            .map(|(root, sink)| {
                let pool = pool.clone();
                async move {
                    let cb: SharedBatchCallback = Arc::new(move |rels: &[String]| {
                        sink.lock().unwrap().extend(rels.iter().cloned());
                    });
                    pool.subscribe(root, None, Some(25), cb).await.unwrap()
                }
            });
        let mut handles = futures::future::join_all(futs).await;

        let shared_key = handles[0].key().to_string();
        for h in &handles {
            assert_eq!(h.key(), shared_key);
        }
        assert_eq!(pool.active_watcher_count(), 1);
        assert_eq!(pool.total_watcher_starts(), 1);
        assert_eq!(pool.subscriber_count_for_key(&shared_key), 4);
        assert_eq!(pool.watcher_count_for_key(&shared_key), 1);

        // One batch fans out to every subscriber sharing the canonical root.
        std::fs::write(dir.join("alpha.txt"), "1").unwrap();
        assert!(pool.dispatch_rel_batch_for_test(&shared_key, &["alpha.txt"]));
        assert!(
            seen.iter()
                .all(|s| s.lock().unwrap().iter().any(|p| p == "alpha.txt")),
            "all 4 shared subscribers should receive alpha.txt"
        );

        // Closing/dropping 3 subscribers leaves the remaining subscriber active on the same watcher.
        handles[0].close();
        handles[0].close(); // idempotent
        drop(handles.remove(0));
        drop(handles.remove(0));
        drop(handles.remove(0));
        assert_eq!(pool.active_watcher_count(), 1);
        assert_eq!(pool.subscriber_count_for_key(&shared_key), 1);
        assert_eq!(pool.watcher_count_for_key(&shared_key), 1);

        std::fs::write(dir.join("beta.txt"), "2").unwrap();
        assert!(pool.dispatch_rel_batch_for_test(&shared_key, &["beta.txt"]));
        assert!(seen[3].lock().unwrap().iter().any(|p| p == "beta.txt"));
        for removed in &seen[..3] {
            assert!(
                !removed.lock().unwrap().iter().any(|p| p == "beta.txt"),
                "released subscribers must not receive subsequent batches"
            );
        }

        // Dropping the final subscriber immediately destroys the underlying watcher.
        handles.clear();
        assert_eq!(pool.active_watcher_count(), 0);
        assert_eq!(pool.subscriber_count_for_key(&shared_key), 0);
        assert_eq!(pool.watcher_count_for_key(&shared_key), 0);
        assert!(!pool.dispatch_rel_batch_for_test(&shared_key, &["orphan.txt"]));

        // Re-subscribing after full teardown cleanly starts a fresh watcher (reload safe).
        let reloaded_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = reloaded_seen.clone();
        let reloaded = pool
            .subscribe(
                alias_str,
                None,
                Some(25),
                Arc::new(move |rels: &[String]| {
                    sink.lock().unwrap().extend(rels.iter().cloned());
                }),
            )
            .await
            .unwrap();
        assert_eq!(pool.active_watcher_count(), 1);
        assert_eq!(pool.total_watcher_starts(), 2);
        std::fs::write(dir.join("gamma.txt"), "3").unwrap();
        assert!(pool.dispatch_rel_batch_for_test(&shared_key, &["gamma.txt"]));
        assert!(reloaded_seen
            .lock()
            .unwrap()
            .iter()
            .any(|p| p == "gamma.txt"));

        drop(reloaded);
        assert_eq!(pool.active_watcher_count(), 0);
        #[cfg(unix)]
        std::fs::remove_file(&symlink_dir).ok();
        std::fs::remove_dir_all(&dir).ok();
    }
}
