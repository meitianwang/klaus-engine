//! Persistent discovery catalog cache for local `stdio` MCP servers.
//!
//! Spawning every configured `stdio` MCP subprocess eagerly during session
//! startup pays child process creation, `initialize`, and `tools/list` latency
//! even when a turn never invokes that server's tools. Caching the discovered
//! catalog keyed by a fingerprint of the server declaration (and any local
//! command/script file metadata) allows warm sessions to register the server's
//! tool schemas, prompts, resources, and instructions immediately while keeping
//! the child process unspawned until a tool, prompt, or resource on that server
//! is actually requested.

use crate::fs::lockfile::{with_lock, LockOptions};
use crate::mcp::types::{
    McpResourceTemplateDescriptor, McpServerConfig, McpServerInfo, McpToolDescriptor,
};
use crate::runtime_process::RuntimeEnv;
use crate::runtime_values::{
    runtime_codec, runtime_json, RuntimeCodecError, RuntimeDecode, RuntimeEncode, RuntimeEncoder,
    RuntimeJson, RuntimeObject, RuntimeObjectEncoder, RuntimePath, RuntimeString,
};
use crate::types::tool::{McpPromptDescriptor, McpResourceDescriptor};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex as StdMutex, OnceLock};
use std::time::UNIX_EPOCH;

/// How long a cached `stdio` server catalog remains valid without a live refresh.
pub const STDIO_CATALOG_TTL_MS: i64 = 7 * 24 * 60 * 60 * 1000;

/// Maximum number of server fingerprints retained in the cache file.
const MAX_STDIO_CATALOG_ENTRIES: usize = 128;

/// Cached discovery snapshot for a single `stdio` MCP server.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StdioCatalogSnapshot {
    pub tools: Vec<McpToolDescriptor>,
    pub resources: Vec<McpResourceDescriptor>,
    pub resource_templates: Vec<McpResourceTemplateDescriptor>,
    pub prompts: Vec<McpPromptDescriptor>,
    pub instructions: Option<RuntimeString>,
    pub server_info: Option<McpServerInfo>,
}

impl RuntimeEncode for StdioCatalogSnapshot {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("tools", &self.tools)?;
        if !self.resources.is_empty() {
            object.field("resources", &self.resources)?;
        }
        if !self.resource_templates.is_empty() {
            object.field("resourceTemplates", &self.resource_templates)?;
        }
        if !self.prompts.is_empty() {
            object.field("prompts", &self.prompts)?;
        }
        if let Some(instructions) = &self.instructions {
            object.field("instructions", instructions)?;
        }
        if let Some(server_info) = &self.server_info {
            object.field("serverInfo", server_info)?;
        }
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for StdioCatalogSnapshot {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                tools: object.defaulted("tools", &[], Vec::new)?,
                resources: object.defaulted("resources", &[], Vec::new)?,
                resource_templates: object.defaulted("resourceTemplates", &[], Vec::new)?,
                prompts: object.defaulted("prompts", &[], Vec::new)?,
                instructions: object.optional("instructions", &[])?,
                server_info: object.optional("serverInfo", &[])?,
            })
        })
    }
}

#[derive(Debug, Clone)]
struct StoredEntry {
    ts: i64,
    snapshot: StdioCatalogSnapshot,
}

impl RuntimeEncode for StoredEntry {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("ts", &self.ts)?;
        object.field("snapshot", &self.snapshot)?;
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for StoredEntry {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                ts: object.required("ts", &[])?,
                snapshot: object.required("snapshot", &[])?,
            })
        })
    }
}

/// Lockfile-serialized JSON map of `fingerprint -> { ts, snapshot }`.
#[derive(Clone)]
pub struct StdioCatalogCache {
    file: String,
}

enum PendingCacheOp {
    Put {
        key: RuntimeString,
        encoded: RuntimeJson,
        now: i64,
    },
    Remove {
        key: String,
    },
}

#[derive(Default)]
struct FileBatchState {
    flushing: bool,
    ops: Vec<PendingCacheOp>,
    waiters: Vec<tokio::sync::oneshot::Sender<()>>,
}

static STDIO_CACHE_BATCHES: OnceLock<StdMutex<HashMap<String, FileBatchState>>> = OnceLock::new();
static STDIO_CACHE_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
static STDIO_CACHE_DISK_WRITES: AtomicU64 = AtomicU64::new(0);

impl StdioCatalogCache {
    pub fn new(file: impl Into<String>) -> Self {
        Self { file: file.into() }
    }

    pub async fn get_fresh(
        &self,
        fingerprint: &str,
        ttl_ms: i64,
        now: i64,
    ) -> Option<StdioCatalogSnapshot> {
        let raw = tokio::fs::read_to_string(&self.file).await.ok()?;
        let parsed = runtime_json::parse(&RuntimeString::from(raw)).ok()?;
        let map = parsed.as_object()?;
        let entry_val = map.get(fingerprint)?;
        let entry: StoredEntry = runtime_codec::decode_value(entry_val).ok()?;
        if now.saturating_sub(entry.ts) < ttl_ms {
            Some(entry.snapshot)
        } else {
            None
        }
    }

    pub async fn put(&self, fingerprint: &str, snapshot: &StdioCatalogSnapshot, now: i64) {
        let Ok(encoded) = runtime_codec::encode_value(&StoredEntry {
            ts: now,
            snapshot: snapshot.clone(),
        }) else {
            return;
        };
        self.enqueue_mutation(PendingCacheOp::Put {
            key: RuntimeString::from(fingerprint),
            encoded,
            now,
        })
        .await;
    }

    pub async fn remove(&self, fingerprint: &str) {
        self.enqueue_mutation(PendingCacheOp::Remove {
            key: fingerprint.to_string(),
        })
        .await;
    }

    async fn enqueue_mutation(&self, op: PendingCacheOp) {
        let batches = STDIO_CACHE_BATCHES.get_or_init(|| StdMutex::new(HashMap::new()));
        let (rx, is_flusher) = {
            let mut guard = batches
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = guard.entry(self.file.clone()).or_default();
            let (tx, rx) = tokio::sync::oneshot::channel();
            state.ops.push(op);
            state.waiters.push(tx);
            if state.flushing {
                (rx, false)
            } else {
                state.flushing = true;
                (rx, true)
            }
        };

        if !is_flusher {
            let _ = rx.await;
            return;
        }

        loop {
            let (ops, waiters) = {
                let mut guard = batches
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(state) = guard.get_mut(&self.file) else {
                    break;
                };
                if state.ops.is_empty() {
                    state.flushing = false;
                    if state.waiters.is_empty() {
                        guard.remove(&self.file);
                    }
                    break;
                }
                let ops = std::mem::take(&mut state.ops);
                let waiters = std::mem::take(&mut state.waiters);
                (ops, waiters)
            };

            self.flush_batch(ops).await;
            for waiter in waiters {
                let _ = waiter.send(());
            }
        }
        let _ = rx.await;
    }

    async fn flush_batch(&self, ops: Vec<PendingCacheOp>) {
        if let Some(parent) = Path::new(&self.file).parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        let file = self.file.clone();
        let _ = with_lock(
            &self.file,
            move || async move {
                let mut map = match tokio::fs::read_to_string(&file).await {
                    Ok(raw) => runtime_json::parse(&RuntimeString::from(raw))
                        .ok()
                        .and_then(|v| v.as_object().cloned())
                        .unwrap_or_default(),
                    Err(_) => RuntimeObject::new(),
                };
                let max_now = ops
                    .iter()
                    .filter_map(|op| match op {
                        PendingCacheOp::Put { now, .. } => Some(*now),
                        PendingCacheOp::Remove { .. } => None,
                    })
                    .max()
                    .unwrap_or(0);
                let mut changed = false;
                if max_now > 0 {
                    let expired: Vec<RuntimeString> =
                        map.entries()
                            .filter_map(|(k, value)| {
                                let fresh =
                                    value.get("ts").and_then(RuntimeJson::as_i64).is_some_and(
                                        |ts| max_now.saturating_sub(ts) < STDIO_CATALOG_TTL_MS,
                                    );
                                (!fresh).then(|| k.clone())
                            })
                            .collect();
                    for stale_key in expired {
                        map.remove(stale_key);
                        changed = true;
                    }
                }
                for op in ops {
                    match op {
                        PendingCacheOp::Put { key, encoded, now } => {
                            let skip_identical = map.get(&key).is_some_and(|prev| {
                                let same_snapshot = prev.get("snapshot") == encoded.get("snapshot");
                                let still_fresh = prev
                                    .get("ts")
                                    .and_then(RuntimeJson::as_i64)
                                    .is_some_and(|prev_ts| {
                                        now.saturating_sub(prev_ts) < STDIO_CATALOG_TTL_MS / 2
                                    });
                                same_snapshot && still_fresh
                            });
                            if !skip_identical {
                                map.insert(key, encoded);
                                changed = true;
                            }
                        }
                        PendingCacheOp::Remove { key } => {
                            if map.remove(key.as_str()).is_some() {
                                changed = true;
                            }
                        }
                    }
                }
                if map.len() > MAX_STDIO_CATALOG_ENTRIES {
                    let mut timestamps: Vec<(RuntimeString, i64)> = map
                        .entries()
                        .map(|(k, v)| {
                            let ts = v.get("ts").and_then(RuntimeJson::as_i64).unwrap_or(0);
                            (k.clone(), ts)
                        })
                        .collect();
                    timestamps.sort_by_key(|(_, ts)| *ts);
                    let drop_count = timestamps.len().saturating_sub(MAX_STDIO_CATALOG_ENTRIES);
                    for (stale_key, _) in timestamps.into_iter().take(drop_count) {
                        map.remove(stale_key);
                        changed = true;
                    }
                }
                if !changed {
                    return Ok(());
                }
                let serialized = runtime_json::stringify(&RuntimeJson::Object(map)).to_node_utf8();
                let seq = STDIO_CACHE_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
                let tmp = format!("{file}.tmp.{}.{seq}", std::process::id());
                if let Err(err) = tokio::fs::write(&tmp, serialized).await {
                    let _ = tokio::fs::remove_file(&tmp).await;
                    return Err(err);
                }
                if let Err(err) = tokio::fs::rename(&tmp, &file).await {
                    let _ = tokio::fs::remove_file(&tmp).await;
                    return Err(err);
                }
                #[cfg(test)]
                STDIO_CACHE_DISK_WRITES.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
            LockOptions::default(),
        )
        .await;
    }
}

/// Resolve the default `stdio` catalog cache file under `explicit_dir`,
/// `$KLAUS_CONFIG_DIR`, `fallback_lock_dir`, or `~/.klaus`.
pub fn default_stdio_catalog_cache(
    explicit_dir: Option<&str>,
    fallback_lock_dir: Option<&str>,
) -> StdioCatalogCache {
    let env_dir = std::env::var("KLAUS_CONFIG_DIR")
        .ok()
        .filter(|dir| !dir.trim().is_empty());
    let base = explicit_dir
        .filter(|dir| !dir.is_empty())
        .map(str::to_string)
        .or(env_dir)
        .or_else(|| {
            fallback_lock_dir
                .filter(|dir| !dir.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| format!("{}/.klaus", home_dir()));
    StdioCatalogCache::new(format!("{base}/mcp-stdio-catalog-cache.json"))
}

/// Compute a deterministic SHA-256 fingerprint for a `stdio` MCP declaration.
/// Includes any existing local executable or script file size + mtime so local
/// edits or package updates invalidate the cached catalog automatically.
pub fn stdio_catalog_fingerprint(
    config: &McpServerConfig,
    cwd: Option<&RuntimePath>,
) -> Option<String> {
    let McpServerConfig::Stdio {
        name,
        command,
        args,
        env,
        options,
    } = config
    else {
        return None;
    };

    let cwd_utf8 = cwd.and_then(|path: &RuntimePath| path.as_runtime_string().try_to_utf8().ok());
    let mut hasher = Sha256::new();
    hasher.update(b"klaus-mcp-stdio-catalog-v1\0");
    hasher.update(crate::mcp::client::PROTOCOL_VERSION.as_bytes());
    if options.protocol == Some(crate::mcp::types::McpProtocolMode::Stateless20260728) {
        hasher.update(b"\0protocol:2026-07-28");
    }
    hasher.update(b"\0name:");
    hasher.update(name.as_bytes());
    hasher.update(b"\0cmd:");
    hasher.update(command.as_bytes());
    update_local_file_stamp(&mut hasher, command, cwd_utf8.as_deref());

    hasher.update(b"\0args:");
    if let Some(args) = args {
        for arg in args {
            hasher.update((arg.len() as u64).to_le_bytes());
            hasher.update(arg.as_bytes());
            update_local_file_stamp(&mut hasher, arg, cwd_utf8.as_deref());
        }
    }

    hasher.update(b"\0env:");
    if let Some(env) = env {
        if let Ok(encoded) = runtime_codec::encode_value(env) {
            hasher.update(runtime_json::stringify(&encoded).to_node_utf8());
        }
    }

    let include_cwd = stdio_config_depends_on_cwd(command, args.as_deref(), env.as_ref());
    hasher.update(b"\0cwd:");
    if include_cwd {
        if let Some(cwd) = cwd {
            hasher.update(cwd.as_runtime_string().to_node_utf8());
        }
    } else {
        hasher.update(b"none");
    }

    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Some(hex)
}

fn is_cross_platform_absolute_path(token: &str) -> bool {
    if token.starts_with('/') || token.starts_with("\\\\") {
        return true;
    }
    let bytes = token.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'\\' || bytes[2] == b'/')
}

fn is_windows_short_flag(token: &str) -> bool {
    let bytes = token.as_bytes();
    bytes.len() == 2 && bytes[0] == b'/' && bytes[1].is_ascii_alphabetic()
}

fn token_looks_relative_path(token: &str) -> bool {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return false;
    }
    if matches!(trimmed, "." | "..")
        || trimmed.starts_with("./")
        || trimmed.starts_with("../")
        || trimmed.starts_with(".\\")
        || trimmed.starts_with("..\\")
    {
        return true;
    }
    if is_cross_platform_absolute_path(trimmed)
        || is_windows_short_flag(trimmed)
        || trimmed.contains("://")
    {
        return false;
    }
    trimmed.contains('/') || trimmed.contains('\\')
}

fn env_value_looks_relative(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return false;
    }
    if matches!(trimmed, "." | "..")
        || trimmed.starts_with("./")
        || trimmed.starts_with("../")
        || trimmed.starts_with(".\\")
        || trimmed.starts_with("..\\")
        || trimmed.contains(":./")
        || trimmed.contains(":../")
        || trimmed.contains(";.\\")
        || trimmed.contains(";..\\")
    {
        return true;
    }
    false
}

/// Returns whether a `stdio` server's discovered tool catalog can vary with
/// the session working directory. Global plugins launched with an absolute
/// binary or an interpreter (`node`/`python3`/`cmd.exe`) pointing at an
/// absolute entrypoint and no relative path arguments or env entries share one
/// catalog fingerprint across workspaces.
pub(crate) fn stdio_config_depends_on_cwd(
    command: &str,
    args: Option<&[String]>,
    env: Option<&RuntimeEnv>,
) -> bool {
    let command_is_abs = is_cross_platform_absolute_path(command);
    let command_is_bare = !command.is_empty()
        && !command.contains('/')
        && !command.contains('\\')
        && command != "."
        && command != "..";
    if !command_is_abs && !command_is_bare {
        return true;
    }

    let args_slice = args.unwrap_or(&[]);
    let mut has_absolute_entrypoint = command_is_abs;

    for arg in args_slice {
        if arg.starts_with('-') {
            if let Some((_, rhs)) = arg.split_once('=') {
                if token_looks_relative_path(rhs) {
                    return true;
                }
            }
            continue;
        }
        if is_windows_short_flag(arg) {
            continue;
        }
        if is_cross_platform_absolute_path(arg) {
            has_absolute_entrypoint = true;
            continue;
        }
        if token_looks_relative_path(arg) {
            return true;
        }
    }

    if !has_absolute_entrypoint {
        return true;
    }

    if let Some(env_map) = env {
        for (key, value) in env_map.entries() {
            let Ok(key_str) = key.try_to_utf8() else {
                return true;
            };
            if matches!(key_str.as_str(), "PWD" | "OLDPWD") {
                return true;
            }
            let Ok(val_str) = value.try_to_utf8() else {
                return true;
            };
            if env_value_looks_relative(&val_str) {
                return true;
            }
        }
    }

    false
}

fn update_local_file_stamp(hasher: &mut Sha256, token: &str, cwd: Option<&str>) {
    if token.is_empty() || token.starts_with('-') {
        return;
    }
    let candidate = Path::new(token);
    let resolved: PathBuf = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else if token.contains('/') || token.contains('\\') {
        match cwd {
            Some(base) if !base.is_empty() => Path::new(base).join(candidate),
            _ => candidate.to_path_buf(),
        }
    } else {
        return;
    };
    let Ok(meta) = std::fs::metadata(&resolved) else {
        return;
    };
    if !meta.is_file() {
        return;
    }
    hasher.update(b"\0file-len:");
    hasher.update(meta.len().to_le_bytes());
    if let Ok(modified) = meta.modified() {
        if let Ok(since_epoch) = modified.duration_since(UNIX_EPOCH) {
            hasher.update(b"\0file-mtime:");
            hasher.update(since_epoch.as_nanos().to_le_bytes());
        }
    }
}

fn home_dir() -> String {
    #[allow(deprecated)]
    std::env::home_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::types::McpServerOptions;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "klaus-mcp-stdio-cat-{tag}-{}-{n}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn round_trips_snapshot_and_honors_ttl_and_removal() {
        let dir = temp_dir("rt");
        let cache = StdioCatalogCache::new(
            dir.join("mcp-stdio-catalog-cache.json")
                .to_string_lossy()
                .into_owned(),
        );
        let snapshot = StdioCatalogSnapshot {
            tools: vec![McpToolDescriptor {
                name: "ping".into(),
                title: Some("Ping".into()),
                description: Some("Connectivity check".into()),
                input_schema: Some(
                    runtime_json::parse(&RuntimeString::from(r#"{"type":"object"}"#)).unwrap(),
                ),
                annotations: None,
                meta: None,
            }],
            resources: Vec::new(),
            resource_templates: Vec::new(),
            prompts: Vec::new(),
            instructions: Some("Use ping sparingly.".into()),
            server_info: Some(McpServerInfo {
                name: Some("demo".into()),
                version: Some("1.2.0".into()),
                title: None,
            }),
        };

        cache.put("fp-1", &snapshot, 1_000).await;
        assert_eq!(cache.get_fresh("fp-1", 5_000, 3_000).await, Some(snapshot));
        assert_eq!(cache.get_fresh("fp-1", 5_000, 7_000).await, None);

        cache.remove("fp-1").await;
        assert_eq!(cache.get_fresh("fp-1", 5_000, 2_000).await, None);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn fingerprint_changes_when_script_file_or_declaration_changes() {
        let dir = temp_dir("fp");
        let script = dir.join("server.js");
        std::fs::write(&script, "console.log('v1');").unwrap();

        let make_cfg = |arg: &str| McpServerConfig::Stdio {
            name: "local".into(),
            command: "node".into(),
            args: Some(vec![script.to_string_lossy().into_owned(), arg.into()]),
            env: None,
            options: McpServerOptions::default(),
        };
        let cwd = RuntimePath::from(dir.to_string_lossy().into_owned());
        let fp1 = stdio_catalog_fingerprint(&make_cfg("--mode=a"), Some(&cwd)).unwrap();
        let fp2 = stdio_catalog_fingerprint(&make_cfg("--mode=b"), Some(&cwd)).unwrap();
        assert_ne!(fp1, fp2);

        std::fs::write(&script, "console.log('version-two-longer-payload');").unwrap();
        let fp3 = stdio_catalog_fingerprint(&make_cfg("--mode=a"), Some(&cwd)).unwrap();
        assert_ne!(fp1, fp3);

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn fingerprint_strips_cwd_for_global_absolute_plugins_and_keeps_cwd_for_relative_configs() {
        let dir_a = temp_dir("cwd-a");
        let dir_b = temp_dir("cwd-b");
        let plugin_dir = temp_dir("plugin-root");
        let script = plugin_dir.join("server.mjs");
        std::fs::write(&script, "console.log('plugin');").unwrap();
        let cwd_a = RuntimePath::from(dir_a.to_string_lossy().into_owned());
        let cwd_b = RuntimePath::from(dir_b.to_string_lossy().into_owned());

        // 1. Global plugin launched via bare interpreter + absolute script path shares fingerprint across cwds.
        let node_plugin = McpServerConfig::Stdio {
            name: "latex".into(),
            command: "node".into(),
            args: Some(vec![script.to_string_lossy().into_owned()]),
            env: None,
            options: McpServerOptions::default(),
        };
        assert_eq!(
            stdio_catalog_fingerprint(&node_plugin, Some(&cwd_a)),
            stdio_catalog_fingerprint(&node_plugin, Some(&cwd_b))
        );

        // 2. Absolute binary with non-path flags shares fingerprint across cwds.
        let abs_bin = McpServerConfig::Stdio {
            name: "abs-bin".into(),
            command: "/usr/local/bin/example-mcp".into(),
            args: Some(vec!["--stdio".into()]),
            env: None,
            options: McpServerOptions::default(),
        };
        assert_eq!(
            stdio_catalog_fingerprint(&abs_bin, Some(&cwd_a)),
            stdio_catalog_fingerprint(&abs_bin, Some(&cwd_b))
        );

        // 3. Windows cmd.exe wrapper with short slash flags + Windows absolute entrypoint shares fingerprint.
        let win_plugin = McpServerConfig::Stdio {
            name: "win-plugin".into(),
            command: "cmd.exe".into(),
            args: Some(vec![
                "/d".into(),
                "/s".into(),
                "/c".into(),
                r"C:\plugins\example\run-mcp.cmd".into(),
            ]),
            env: None,
            options: McpServerOptions::default(),
        };
        assert_eq!(
            stdio_catalog_fingerprint(&win_plugin, Some(&cwd_a)),
            stdio_catalog_fingerprint(&win_plugin, Some(&cwd_b))
        );

        // 4. Relative command, relative script arg, bare relative script, '.' arg, '--dir=./sub',
        //    and relative env value all keep cwd in the fingerprint so workspaces stay isolated.
        let relative_cases = vec![
            McpServerConfig::Stdio {
                name: "rel-cmd".into(),
                command: "./bin/local-mcp".into(),
                args: None,
                env: None,
                options: McpServerOptions::default(),
            },
            McpServerConfig::Stdio {
                name: "rel-arg".into(),
                command: "node".into(),
                args: Some(vec!["./scripts/mcp.mjs".into()]),
                env: None,
                options: McpServerOptions::default(),
            },
            McpServerConfig::Stdio {
                name: "bare-script".into(),
                command: "node".into(),
                args: Some(vec!["mcp.mjs".into()]),
                env: None,
                options: McpServerOptions::default(),
            },
            McpServerConfig::Stdio {
                name: "dot-arg".into(),
                command: "/usr/local/bin/fs-mcp".into(),
                args: Some(vec![".".into()]),
                env: None,
                options: McpServerOptions::default(),
            },
            McpServerConfig::Stdio {
                name: "flag-rel-arg".into(),
                command: "/usr/local/bin/fs-mcp".into(),
                args: Some(vec!["--root=./workspace".into()]),
                env: None,
                options: McpServerOptions::default(),
            },
            {
                let mut env = RuntimeEnv::new();
                env.insert(
                    RuntimeString::from("MCP_CONFIG"),
                    RuntimeString::from("./local.json"),
                );
                McpServerConfig::Stdio {
                    name: "rel-env".into(),
                    command: "/usr/local/bin/fs-mcp".into(),
                    args: Some(vec!["--stdio".into()]),
                    env: Some(env),
                    options: McpServerOptions::default(),
                }
            },
        ];
        for cfg in relative_cases {
            assert_ne!(
                stdio_catalog_fingerprint(&cfg, Some(&cwd_a)),
                stdio_catalog_fingerprint(&cfg, Some(&cwd_b)),
                "relative stdio config {:?} must retain cwd in fingerprint",
                cfg.name()
            );
        }

        let _ = std::fs::remove_dir_all(dir_a);
        let _ = std::fs::remove_dir_all(dir_b);
        let _ = std::fs::remove_dir_all(plugin_dir);
    }

    #[tokio::test]
    async fn cache_skips_redundant_disk_write_for_identical_fresh_snapshot() {
        let dir = temp_dir("dedup");
        let cache = StdioCatalogCache::new(
            dir.join("mcp-stdio-catalog-cache.json")
                .to_string_lossy()
                .into_owned(),
        );
        let snapshot = StdioCatalogSnapshot {
            tools: vec![McpToolDescriptor {
                name: "echo".into(),
                title: None,
                description: Some("Echo".into()),
                input_schema: None,
                annotations: None,
                meta: None,
            }],
            ..Default::default()
        };

        cache.put("fp-dedup", &snapshot, 10_000).await;
        let writes_after_first = STDIO_CACHE_DISK_WRITES.load(Ordering::Relaxed);
        cache.put("fp-dedup", &snapshot, 10_500).await;
        assert_eq!(
            STDIO_CACHE_DISK_WRITES.load(Ordering::Relaxed),
            writes_after_first,
            "identical fresh snapshot put should not rewrite cache file"
        );

        let _ = std::fs::remove_dir_all(dir);
    }
}
