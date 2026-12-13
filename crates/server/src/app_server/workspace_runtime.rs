//! Endpoint-owned workspace filesystem, bounded command execution, fuzzy file
//! search, and interactive process/PTY sessions over the app-server facade.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;
use klaus_agent_core::fs::file_index::{EntryKind, FileIndex, FileIndexOptions};
use klaus_agent_core::runtime_values::{RuntimePath, RuntimeString};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use super::{wire, AppServerState};

const DEFAULT_READ_MAX_BYTES: usize = 16 * 1024 * 1024;
const HARD_FILE_BYTES_CAP: usize = 64 * 1024 * 1024;
const DEFAULT_EXEC_TIMEOUT_MS: u64 = 60_000;
const MAX_EXEC_TIMEOUT_MS: u64 = 600_000;
const DEFAULT_EXEC_OUTPUT_LIMIT: usize = 8 * 1024 * 1024;
const HARD_EXEC_OUTPUT_CAP: usize = 32 * 1024 * 1024;
const STDERR_EXEC_CAP: usize = 256 * 1024;
const MAX_SEARCH_SESSIONS: usize = 64;
const MAX_PROCESS_SESSIONS: usize = 32;
const MAX_STDIN_WRITE_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct WorkspaceRuntime {
    searches: Mutex<HashMap<String, Arc<HeldSearchSession>>>,
    processes: Mutex<HashMap<String, Arc<ManagedProcess>>>,
}

struct HeldSearchSession {
    owner_tag: Option<String>,
    roots: Vec<(String, FileIndex)>,
}

enum ProcessBackend {
    #[cfg(unix)]
    Pty {
        master: Arc<tokio::io::unix::AsyncFd<std::os::fd::OwnedFd>>,
        write_lock: tokio::sync::Mutex<()>,
    },
    Piped {
        stdin: tokio::sync::Mutex<Option<tokio::process::ChildStdin>>,
    },
}

struct ManagedProcess {
    owner_tag: Option<String>,
    pid: Option<u32>,
    backend: ProcessBackend,
    closing: AtomicBool,
    done: tokio::sync::Notify,
    exited: AtomicBool,
}

#[derive(Debug)]
enum DispatchError {
    InvalidParams(String),
    Engine(String),
}

impl DispatchError {
    fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidParams(msg.into())
    }
    fn engine(msg: impl Into<String>) -> Self {
        Self::Engine(msg.into())
    }
}

fn validate_absolute_path(raw: &str, field: &str) -> Result<PathBuf, DispatchError> {
    if raw.is_empty() || raw.contains('\0') {
        return Err(DispatchError::invalid(format!(
            "{field} must be a non-empty path without null bytes"
        )));
    }
    let path = PathBuf::from(raw);
    if !path.is_absolute() {
        return Err(DispatchError::invalid(format!(
            "{field} must be an absolute path: {raw}"
        )));
    }
    Ok(path)
}

fn modified_ms(meta: &std::fs::Metadata) -> Option<u64> {
    meta.modified()
        .ok()
        .and_then(|t: SystemTime| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
}

fn obtain_process_context(
) -> Result<klaus_agent_core::runtime_process::RuntimeProcessContext, DispatchError> {
    #[cfg(test)]
    {
        Ok(crate::test_process_context())
    }
    #[cfg(not(test))]
    {
        klaus_agent_core::runtime_process::RuntimeProcessSupervisor::initialize_current()
            .and_then(klaus_agent_core::runtime_process::RuntimeProcessContext::initialize)
            .map_err(|_| DispatchError::engine("Unable to initialize workspace process context"))
    }
}

pub(super) async fn stop_all(state: &AppServerState) {
    state.workspace_runtime.searches.lock().unwrap().clear();
    let handles: Vec<Arc<ManagedProcess>> = state
        .workspace_runtime
        .processes
        .lock()
        .unwrap()
        .drain()
        .map(|(_, h)| h)
        .collect();
    for handle in handles {
        terminate_managed_process(&handle).await;
    }
}

pub(super) async fn dispatch(state: Arc<AppServerState>, id: Value, method: String, params: Value) {
    tokio::spawn(async move {
        let outcome = handle(&state, method.as_str(), params).await;
        match outcome {
            Ok(result) => state.send(wire::response(&id, result)).await,
            Err(DispatchError::InvalidParams(message)) => {
                state
                    .send(wire::error_response(&id, wire::INVALID_PARAMS, &message))
                    .await;
            }
            Err(DispatchError::Engine(message)) => {
                state
                    .send(wire::error_response(&id, wire::ENGINE_ERROR, &message))
                    .await;
            }
        }
    });
}

async fn handle(
    state: &Arc<AppServerState>,
    method: &str,
    params: Value,
) -> Result<Value, DispatchError> {
    match method {
        "fs/readDirectory" => {
            let p: wire::FsReadDirectoryParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = fs_read_directory(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "fs/getMetadata" => {
            let p: wire::FsGetMetadataParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = fs_get_metadata(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "fs/readFile" => {
            let p: wire::FsReadFileParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = fs_read_file(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "fs/writeFile" => {
            let p: wire::FsWriteFileParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = fs_write_file(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "fs/createDirectory" => {
            let p: wire::FsCreateDirectoryParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = fs_create_directory(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "fs/remove" => {
            let p: wire::FsRemoveParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = fs_remove(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "fs/rename" => {
            let p: wire::FsRenameParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = fs_rename(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "command/exec" => {
            let p: wire::CommandExecParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = command_exec(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "workspace/fileSearch" => {
            let p: wire::WorkspaceFileSearchParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = workspace_file_search(p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "workspace/fileSearchSessionStart" => {
            let p: wire::WorkspaceFileSearchSessionStartParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = workspace_file_search_session_start(state, p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "workspace/fileSearchSessionQuery" => {
            let p: wire::WorkspaceFileSearchSessionQueryParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = workspace_file_search_session_query(state, p)?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "workspace/fileSearchSessionStop" => {
            let p: wire::WorkspaceFileSearchSessionStopParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = workspace_file_search_session_stop(state, p)?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "process/spawn" => {
            let p: wire::ProcessSpawnParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = process_spawn(state.clone(), p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "process/writeStdin" => {
            let p: wire::ProcessWriteStdinParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = process_write_stdin(state, p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "process/resizePty" => {
            let p: wire::ProcessResizePtyParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = process_resize_pty(state, p)?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "process/kill" => {
            let p: wire::ProcessKillParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = process_kill(state, p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        "process/releaseOwner" => {
            let p: wire::ProcessReleaseOwnerParams = serde_json::from_value(params)
                .map_err(|e| DispatchError::invalid(e.to_string()))?;
            let result = process_release_owner(state, p).await?;
            serde_json::to_value(result).map_err(|e| DispatchError::engine(e.to_string()))
        }
        other => Err(DispatchError::engine(format!("Unhandled method: {other}"))),
    }
}

// --- Filesystem -------------------------------------------------------------

async fn fs_read_directory(
    params: wire::FsReadDirectoryParams,
) -> Result<wire::FsReadDirectoryResult, DispatchError> {
    let dir_path = validate_absolute_path(&params.path, "path")?;
    let mut reader = tokio::fs::read_dir(&dir_path).await.map_err(|e| {
        DispatchError::engine(format!("Failed to read directory {}: {e}", params.path))
    })?;
    let mut entries = Vec::new();
    while let Some(entry) = reader.next_entry().await.map_err(|e| {
        DispatchError::engine(format!(
            "Failed while reading directory {}: {e}",
            params.path
        ))
    })? {
        let file_name = entry.file_name().to_string_lossy().into_owned();
        let sym_meta = tokio::fs::symlink_metadata(entry.path()).await.ok();
        let is_symbolic_link = sym_meta
            .as_ref()
            .is_some_and(|m| m.file_type().is_symlink());
        let resolved_meta = if is_symbolic_link {
            tokio::fs::metadata(entry.path()).await.ok().or(sym_meta)
        } else {
            sym_meta
        };
        let (is_directory, is_file, size, modified_at_ms) = match resolved_meta {
            Some(ref m) => (m.is_dir(), m.is_file(), m.len(), modified_ms(m)),
            None => (false, false, 0, None),
        };
        entries.push(wire::FsDirectoryEntry {
            file_name,
            is_directory,
            is_file,
            is_symbolic_link,
            size,
            modified_at_ms,
        });
    }
    entries.sort_by(|a, b| a.file_name.cmp(&b.file_name));
    Ok(wire::FsReadDirectoryResult { entries })
}

async fn fs_get_metadata(
    params: wire::FsGetMetadataParams,
) -> Result<wire::FsGetMetadataResult, DispatchError> {
    let target = validate_absolute_path(&params.path, "path")?;
    let follow = params.follow_symlinks.unwrap_or(true);
    let sym_meta = match tokio::fs::symlink_metadata(&target).await {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(wire::FsGetMetadataResult {
                exists: false,
                canonical_path: None,
                is_directory: false,
                is_file: false,
                is_symbolic_link: false,
                size: 0,
                modified_at_ms: None,
            });
        }
        Err(e) => {
            return Err(DispatchError::engine(format!(
                "Failed to inspect metadata for {}: {e}",
                params.path
            )));
        }
    };
    let is_symbolic_link = sym_meta.file_type().is_symlink();
    if !follow {
        let canonical_parent = match target.parent() {
            Some(parent) => tokio::fs::canonicalize(parent)
                .await
                .ok()
                .and_then(|cp| target.file_name().map(|name| cp.join(name)))
                .map(|p| p.to_string_lossy().into_owned()),
            None => Some(target.to_string_lossy().into_owned()),
        };
        return Ok(wire::FsGetMetadataResult {
            exists: true,
            canonical_path: canonical_parent,
            is_directory: sym_meta.is_dir(),
            is_file: sym_meta.is_file(),
            is_symbolic_link,
            size: sym_meta.len(),
            modified_at_ms: modified_ms(&sym_meta),
        });
    }
    match tokio::fs::metadata(&target).await {
        Ok(meta) => {
            let canonical_path = tokio::fs::canonicalize(&target)
                .await
                .ok()
                .map(|p| p.to_string_lossy().into_owned());
            Ok(wire::FsGetMetadataResult {
                exists: true,
                canonical_path,
                is_directory: meta.is_dir(),
                is_file: meta.is_file(),
                is_symbolic_link,
                size: meta.len(),
                modified_at_ms: modified_ms(&meta),
            })
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(wire::FsGetMetadataResult {
            exists: false,
            canonical_path: None,
            is_directory: false,
            is_file: false,
            is_symbolic_link,
            size: 0,
            modified_at_ms: None,
        }),
        Err(e) => Err(DispatchError::engine(format!(
            "Failed to inspect target metadata for {}: {e}",
            params.path
        ))),
    }
}

async fn fs_read_file(
    params: wire::FsReadFileParams,
) -> Result<wire::FsReadFileResult, DispatchError> {
    let target = validate_absolute_path(&params.path, "path")?;
    let max_bytes = params
        .max_bytes
        .unwrap_or(DEFAULT_READ_MAX_BYTES)
        .min(HARD_FILE_BYTES_CAP);
    let offset = params.offset.unwrap_or(0);
    let mut file = tokio::fs::File::open(&target)
        .await
        .map_err(|e| DispatchError::engine(format!("Failed to open {}: {e}", params.path)))?;
    let meta = file
        .metadata()
        .await
        .map_err(|e| DispatchError::engine(format!("Failed to stat {}: {e}", params.path)))?;
    if !meta.is_file() {
        return Err(DispatchError::engine(format!(
            "Path is not a regular file: {}",
            params.path
        )));
    }
    let total_size = meta.len();
    if offset >= total_size || max_bytes == 0 {
        return Ok(wire::FsReadFileResult {
            data_base64: String::new(),
            total_size,
            bytes_read: 0,
            truncated: offset < total_size,
        });
    }
    if offset > 0 {
        file.seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|e| DispatchError::engine(format!("Failed to seek {}: {e}", params.path)))?;
    }
    let to_read = ((total_size - offset) as usize).min(max_bytes);
    let mut buf = Vec::with_capacity(to_read);
    let mut limited = file.take(to_read as u64);
    limited
        .read_to_end(&mut buf)
        .await
        .map_err(|e| DispatchError::engine(format!("Failed to read {}: {e}", params.path)))?;
    let bytes_read = buf.len();
    let truncated = offset.saturating_add(bytes_read as u64) < total_size;
    Ok(wire::FsReadFileResult {
        data_base64: BASE64.encode(&buf),
        total_size,
        bytes_read,
        truncated,
    })
}

async fn fs_write_file(
    params: wire::FsWriteFileParams,
) -> Result<wire::FsWriteFileResult, DispatchError> {
    let target = validate_absolute_path(&params.path, "path")?;
    let bytes = BASE64
        .decode(params.data_base64.as_bytes())
        .map_err(|e| DispatchError::invalid(format!("Invalid dataBase64: {e}")))?;
    if bytes.len() > HARD_FILE_BYTES_CAP {
        return Err(DispatchError::invalid(format!(
            "File write exceeds {HARD_FILE_BYTES_CAP} bytes"
        )));
    }
    if params.create_parents.unwrap_or(false) {
        if let Some(parent) = target.parent() {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                DispatchError::engine(format!("Failed to create parent directory: {e}"))
            })?;
        }
    }
    tokio::fs::write(&target, &bytes)
        .await
        .map_err(|e| DispatchError::engine(format!("Failed to write {}: {e}", params.path)))?;
    Ok(wire::FsWriteFileResult {
        bytes_written: bytes.len(),
    })
}

async fn fs_create_directory(
    params: wire::FsCreateDirectoryParams,
) -> Result<wire::FsMutationResult, DispatchError> {
    let target = validate_absolute_path(&params.path, "path")?;
    let res = if params.recursive.unwrap_or(true) {
        tokio::fs::create_dir_all(&target).await
    } else {
        tokio::fs::create_dir(&target).await
    };
    res.map_err(|e| {
        DispatchError::engine(format!("Failed to create directory {}: {e}", params.path))
    })?;
    Ok(wire::FsMutationResult { ok: true })
}

async fn fs_remove(params: wire::FsRemoveParams) -> Result<wire::FsMutationResult, DispatchError> {
    let target = validate_absolute_path(&params.path, "path")?;
    let force = params.force.unwrap_or(false);
    let recursive = params.recursive.unwrap_or(false);
    let meta = match tokio::fs::symlink_metadata(&target).await {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && force => {
            return Ok(wire::FsMutationResult { ok: true });
        }
        Err(e) => {
            return Err(DispatchError::engine(format!(
                "Failed to inspect {} before removal: {e}",
                params.path
            )));
        }
    };
    let res = if meta.file_type().is_symlink() || !meta.is_dir() {
        tokio::fs::remove_file(&target).await
    } else if recursive {
        tokio::fs::remove_dir_all(&target).await
    } else {
        tokio::fs::remove_dir(&target).await
    };
    match res {
        Ok(()) => Ok(wire::FsMutationResult { ok: true }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && force => {
            Ok(wire::FsMutationResult { ok: true })
        }
        Err(e) => Err(DispatchError::engine(format!(
            "Failed to remove {}: {e}",
            params.path
        ))),
    }
}

async fn fs_rename(params: wire::FsRenameParams) -> Result<wire::FsMutationResult, DispatchError> {
    let from = validate_absolute_path(&params.from_path, "fromPath")?;
    let to = validate_absolute_path(&params.to_path, "toPath")?;
    tokio::fs::rename(&from, &to).await.map_err(|e| {
        DispatchError::engine(format!(
            "Failed to rename {} to {}: {e}",
            params.from_path, params.to_path
        ))
    })?;
    Ok(wire::FsMutationResult { ok: true })
}

// --- Bounded Command Execution ----------------------------------------------

#[cfg(unix)]
fn signal_process_group(pid: u32, sig: libc::c_int) {
    if pid > 0 && pid <= i32::MAX as u32 {
        unsafe {
            let _ = libc::kill(-(pid as i32), sig);
        }
    }
}

async fn command_exec(
    params: wire::CommandExecParams,
) -> Result<wire::CommandExecResult, DispatchError> {
    if params.command.is_empty() {
        return Err(DispatchError::invalid(
            "command must contain at least an executable",
        ));
    }
    let program = &params.command[0];
    if program.is_empty() || program.contains('\0') {
        return Err(DispatchError::invalid(
            "command executable must be non-empty without null bytes",
        ));
    }
    if params.command[1..].iter().any(|arg| arg.contains('\0')) {
        return Err(DispatchError::invalid(
            "command arguments must not contain null bytes",
        ));
    }
    let cwd = match params.cwd.as_deref() {
        Some(raw) => Some(validate_absolute_path(raw, "cwd")?),
        None => None,
    };
    let stdin_bytes = match params.stdin_base64.as_deref() {
        Some(encoded) => Some(
            BASE64
                .decode(encoded.as_bytes())
                .map_err(|e| DispatchError::invalid(format!("Invalid stdinBase64: {e}")))?,
        ),
        None => None,
    };
    let timeout = Duration::from_millis(
        params
            .timeout_ms
            .unwrap_or(DEFAULT_EXEC_TIMEOUT_MS)
            .clamp(1, MAX_EXEC_TIMEOUT_MS),
    );
    let max_stdout = params
        .max_output_bytes
        .unwrap_or(DEFAULT_EXEC_OUTPUT_LIMIT)
        .min(HARD_EXEC_OUTPUT_CAP);
    let max_stderr = STDERR_EXEC_CAP.min(max_stdout.max(4096));

    let mut std_cmd = std::process::Command::new(program);
    std_cmd.args(&params.command[1..]);
    if let Some(ref dir) = cwd {
        std_cmd.current_dir(dir);
    }
    if let Some(env_map) = params.env {
        for (k, v) in env_map {
            if k.is_empty() || k.contains('\0') || k.contains('=') {
                continue;
            }
            match v {
                Some(val) if !val.contains('\0') => {
                    std_cmd.env(k, val);
                }
                None => {
                    std_cmd.env_remove(k);
                }
                _ => {}
            }
        }
    }
    std_cmd.stdin(if stdin_bytes.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    std_cmd.stdout(Stdio::piped());
    std_cmd.stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        std_cmd.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        std_cmd.creation_flags(0x0800_0000);
    }

    let mut cmd = tokio::process::Command::from(std_cmd);
    cmd.kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .map_err(|e| DispatchError::engine(format!("Failed to spawn {program}: {e}")))?;
    let pid = child.id();

    if let (Some(bytes), Some(mut stdin)) = (stdin_bytes, child.stdin.take()) {
        tokio::spawn(async move {
            let _ = stdin.write_all(&bytes).await;
            let _ = stdin.shutdown().await;
        });
    }

    let mut stdout_pipe = child.stdout.take().expect("stdout piped");
    let mut stderr_pipe = child.stderr.take().expect("stderr piped");
    let truncated_flag = Arc::new(AtomicBool::new(false));

    let trunc_out = truncated_flag.clone();
    let stdout_task = tokio::spawn(async move {
        let mut collected = Vec::new();
        let mut chunk = [0u8; 16 * 1024];
        loop {
            match stdout_pipe.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    let remaining = max_stdout.saturating_sub(collected.len());
                    if remaining > 0 {
                        collected.extend_from_slice(&chunk[..n.min(remaining)]);
                    }
                    if n > remaining {
                        trunc_out.store(true, Ordering::Release);
                        #[cfg(unix)]
                        if let Some(p) = pid {
                            signal_process_group(p, libc::SIGTERM);
                        }
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        collected
    });

    let stderr_task = tokio::spawn(async move {
        let mut collected = Vec::new();
        let mut chunk = [0u8; 8 * 1024];
        loop {
            match stderr_pipe.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    let remaining = max_stderr.saturating_sub(collected.len());
                    if remaining > 0 {
                        collected.extend_from_slice(&chunk[..n.min(remaining)]);
                    }
                }
                Err(_) => break,
            }
        }
        collected
    });

    let mut timed_out = false;
    let status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(wait_res) => wait_res
            .map_err(|e| DispatchError::engine(format!("Wait failed for {program}: {e}")))?,
        Err(_) => {
            timed_out = true;
            #[cfg(unix)]
            if let Some(p) = pid {
                signal_process_group(p, libc::SIGTERM);
                tokio::time::sleep(Duration::from_millis(200)).await;
                signal_process_group(p, libc::SIGKILL);
            }
            let _ = child.kill().await;
            child
                .wait()
                .await
                .map_err(|e| DispatchError::engine(format!("Wait after kill failed: {e}")))?
        }
    };

    #[cfg(unix)]
    if truncated_flag.load(Ordering::Acquire) {
        if let Some(p) = pid {
            signal_process_group(p, libc::SIGKILL);
        }
    }

    let stdout_bytes = stdout_task.await.unwrap_or_default();
    let stderr_bytes = stderr_task.await.unwrap_or_default();
    let truncated = truncated_flag.load(Ordering::Acquire);
    let exit_code = if timed_out || truncated {
        -1
    } else {
        status.code().unwrap_or(-1)
    };

    Ok(wire::CommandExecResult {
        exit_code,
        stdout_base64: BASE64.encode(&stdout_bytes),
        stderr_base64: BASE64.encode(&stderr_bytes),
        timed_out,
        truncated,
    })
}

// --- Workspace Fuzzy File Search --------------------------------------------

async fn build_search_indices(
    roots: &[String],
) -> Result<(Vec<(String, FileIndex)>, u64), DispatchError> {
    if roots.is_empty() {
        return Err(DispatchError::invalid(
            "roots must contain at least one workspace directory",
        ));
    }
    let context = obtain_process_context()?;
    let mut indices = Vec::with_capacity(roots.len());
    let mut total_entries = 0u64;
    let deadline =
        tokio::time::Instant::now() + klaus_agent_core::fs::slow_network_fs::DEFAULT_SEARCH_TIMEOUT;
    for raw in roots {
        let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now()) else {
            eprintln!(
                "[klaus-agent-server] workspace file search budget exhausted before {raw}; returning partial indices ({} roots, {total_entries} entries)",
                indices.len()
            );
            break;
        };
        if remaining.is_zero() {
            eprintln!(
                "[klaus-agent-server] workspace file search budget exhausted before {raw}; returning partial indices ({} roots, {total_entries} entries)",
                indices.len()
            );
            break;
        }
        let dir = validate_absolute_path(raw, "roots")?;
        let meta = match tokio::time::timeout_at(deadline, tokio::fs::metadata(&dir)).await {
            Ok(Ok(meta)) => meta,
            Ok(Err(e)) => {
                return Err(DispatchError::engine(format!(
                    "Workspace root is inaccessible ({raw}): {e}"
                )));
            }
            Err(_) => {
                eprintln!(
                    "[klaus-agent-server] workspace root stat timed out for {raw}; returning partial indices ({} roots, {total_entries} entries)",
                    indices.len()
                );
                break;
            }
        };
        if !meta.is_dir() {
            return Err(DispatchError::invalid(format!(
                "Workspace root is not a directory: {raw}"
            )));
        }
        let index = FileIndex::create(
            context.clone(),
            FileIndexOptions {
                root: RuntimePath::from(dir.to_string_lossy().as_ref()),
                watch: false,
                timeout: Some(remaining),
                ..Default::default()
            },
        )
        .await;
        if index.timed_out() || index.truncated() {
            eprintln!(
                "[klaus-agent-server] workspace file index stopped early for {raw} (timed_out={}, truncated={}, slow_network_fs={}, entries={})",
                index.timed_out(),
                index.truncated(),
                index.slow_network_fs(),
                index.size() + index.all_dirs().len()
            );
        }
        total_entries += (index.size() + index.all_dirs().len()) as u64;
        indices.push((raw.clone(), index));
    }
    Ok((indices, total_entries))
}

fn rank_search_indices(
    indices: &[(String, FileIndex)],
    query: &str,
    raw_limit: Option<i32>,
) -> wire::WorkspaceFileSearchResult {
    let limit = raw_limit.unwrap_or(50);
    if limit == 0 {
        return wire::WorkspaceFileSearchResult {
            hits: Vec::new(),
            scanned: 0,
        };
    }
    let rt_query = RuntimeString::from(query);
    let mut hits = Vec::new();
    let mut scanned = 0u64;
    for (idx, (root, file_index)) in indices.iter().enumerate() {
        if limit < 0 && idx > 0 {
            break;
        }
        if limit > 0 && hits.len() >= limit as usize {
            break;
        }
        let per_root_limit = if limit < 0 {
            200_000usize
        } else {
            (limit as usize).saturating_sub(hits.len())
        };
        let before = file_index.scanned_file_count();
        let results = file_index.search(&rt_query, per_root_limit);
        scanned += file_index.scanned_file_count().saturating_sub(before);
        for item in results {
            let rel_posix = String::from_utf8(item.path.to_node_utf8()).unwrap_or_default();
            let name = rel_posix
                .rsplit('/')
                .next()
                .unwrap_or(rel_posix.as_str())
                .to_string();
            let rel = if idx == 0 {
                rel_posix
            } else {
                Path::new(root)
                    .join(&rel_posix)
                    .to_string_lossy()
                    .into_owned()
            };
            hits.push(wire::WorkspaceFileHit {
                rel,
                name,
                is_dir: item.kind == EntryKind::Dir,
            });
        }
    }
    wire::WorkspaceFileSearchResult { hits, scanned }
}

async fn workspace_file_search(
    params: wire::WorkspaceFileSearchParams,
) -> Result<wire::WorkspaceFileSearchResult, DispatchError> {
    let (indices, _) = build_search_indices(&params.roots).await?;
    Ok(rank_search_indices(&indices, &params.query, params.limit))
}

async fn workspace_file_search_session_start(
    state: &Arc<AppServerState>,
    params: wire::WorkspaceFileSearchSessionStartParams,
) -> Result<wire::WorkspaceFileSearchSessionStartResult, DispatchError> {
    let (indices, scanned) = build_search_indices(&params.roots).await?;
    let session_id = format!("fsearch-{}", uuid::Uuid::new_v4());
    let mut guard = state.workspace_runtime.searches.lock().unwrap();
    if guard.len() >= MAX_SEARCH_SESSIONS {
        return Err(DispatchError::engine(
            "Too many concurrent workspace search sessions",
        ));
    }
    guard.insert(
        session_id.clone(),
        Arc::new(HeldSearchSession {
            owner_tag: params.owner_tag,
            roots: indices,
        }),
    );
    Ok(wire::WorkspaceFileSearchSessionStartResult {
        search_session_id: session_id,
        roots: params.roots,
        scanned,
    })
}

fn workspace_file_search_session_query(
    state: &Arc<AppServerState>,
    params: wire::WorkspaceFileSearchSessionQueryParams,
) -> Result<wire::WorkspaceFileSearchResult, DispatchError> {
    if params.search_session_id.is_empty() {
        return Err(DispatchError::invalid("searchSessionId is required"));
    }
    let session = state
        .workspace_runtime
        .searches
        .lock()
        .unwrap()
        .get(&params.search_session_id)
        .cloned()
        .ok_or_else(|| DispatchError::engine("Search session not found or expired"))?;
    if let Some(ref expected) = session.owner_tag {
        if params.owner_tag.as_deref() != Some(expected.as_str()) {
            return Err(DispatchError::engine(
                "Search session belongs to another owner",
            ));
        }
    }
    Ok(rank_search_indices(
        &session.roots,
        &params.query,
        params.limit,
    ))
}

fn workspace_file_search_session_stop(
    state: &Arc<AppServerState>,
    params: wire::WorkspaceFileSearchSessionStopParams,
) -> Result<wire::FsMutationResult, DispatchError> {
    let mut guard = state.workspace_runtime.searches.lock().unwrap();
    if let Some(existing) = guard.get(&params.search_session_id) {
        if let Some(ref expected) = existing.owner_tag {
            if params.owner_tag.as_deref() != Some(expected.as_str()) {
                return Err(DispatchError::engine(
                    "Search session belongs to another owner",
                ));
            }
        }
        guard.remove(&params.search_session_id);
    }
    Ok(wire::FsMutationResult { ok: true })
}

// --- Interactive Process / PTY Sessions -------------------------------------

fn resolve_default_shell(
    explicit: Option<&str>,
    explicit_args: Option<Vec<String>>,
) -> (String, Vec<String>) {
    if let Some(cmd) = explicit.filter(|s| !s.trim().is_empty()) {
        return (cmd.to_string(), explicit_args.unwrap_or_default());
    }
    #[cfg(windows)]
    {
        let comspec = std::env::var("COMSPEC")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "cmd.exe".to_string());
        (comspec, explicit_args.unwrap_or_default())
    }
    #[cfg(not(windows))]
    {
        let candidates = [
            std::env::var("SHELL").ok().unwrap_or_default(),
            "/bin/zsh".to_string(),
            "/bin/bash".to_string(),
            "/bin/sh".to_string(),
        ];
        let shell = candidates
            .into_iter()
            .find(|c| !c.is_empty() && !c.contains('\0') && Path::new(c).exists())
            .unwrap_or_else(|| "/bin/sh".to_string());
        let args = explicit_args.unwrap_or_else(|| {
            let base = Path::new(&shell)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("");
            if base.contains("sh") {
                vec!["-l".to_string()]
            } else {
                Vec::new()
            }
        });
        (shell, args)
    }
}

async fn process_spawn(
    state: Arc<AppServerState>,
    params: wire::ProcessSpawnParams,
) -> Result<wire::ProcessSpawnResult, DispatchError> {
    let raw_cwd = validate_absolute_path(&params.cwd, "cwd")?;
    let canonical_cwd = tokio::fs::canonicalize(&raw_cwd)
        .await
        .map_err(|e| DispatchError::engine(format!("Invalid process cwd {}: {e}", params.cwd)))?;
    let cwd_meta = tokio::fs::metadata(&canonical_cwd)
        .await
        .map_err(|e| DispatchError::engine(format!("Failed to stat cwd {}: {e}", params.cwd)))?;
    if !cwd_meta.is_dir() {
        return Err(DispatchError::invalid(format!(
            "Process cwd is not a directory: {}",
            params.cwd
        )));
    }
    let cwd_string = canonical_cwd.to_string_lossy().into_owned();
    let process_id = match params.process_id {
        Some(ref id) if !id.trim().is_empty() && id.len() <= 120 && !id.contains('\0') => {
            id.trim().to_string()
        }
        _ => format!("proc-{}", uuid::Uuid::new_v4()),
    };
    {
        let guard = state.workspace_runtime.processes.lock().unwrap();
        if guard.contains_key(&process_id) {
            return Err(DispatchError::invalid(format!(
                "Process {process_id} already exists"
            )));
        }
        if guard.len() >= MAX_PROCESS_SESSIONS {
            return Err(DispatchError::engine(
                "BUSY: maximum concurrent terminal processes reached",
            ));
        }
    }

    let (command, args) = resolve_default_shell(params.command.as_deref(), params.args);
    if command.contains('\0') || args.iter().any(|a| a.contains('\0')) {
        return Err(DispatchError::invalid(
            "Process command and arguments must not contain null bytes",
        ));
    }
    let cols = params.cols.unwrap_or(80).clamp(20, 400);
    let rows = params.rows.unwrap_or(24).clamp(4, 120);
    let want_tty = params.tty.unwrap_or(true);

    #[cfg(unix)]
    if want_tty {
        return spawn_unix_pty(
            state,
            process_id,
            params.owner_tag,
            command,
            args,
            canonical_cwd,
            cwd_string,
            params.env,
            cols,
            rows,
        );
    }

    spawn_piped_process(
        state,
        process_id,
        params.owner_tag,
        command,
        args,
        canonical_cwd,
        cwd_string,
        params.env,
    )
}

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn spawn_unix_pty(
    state: Arc<AppServerState>,
    process_id: String,
    owner_tag: Option<String>,
    command: String,
    args: Vec<String>,
    canonical_cwd: PathBuf,
    cwd_string: String,
    env: Option<std::collections::BTreeMap<String, String>>,
    cols: u16,
    rows: u16,
) -> Result<wire::ProcessSpawnResult, DispatchError> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::process::{CommandExt as _, ExitStatusExt as _};

    let mut ws = libc::winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    let mut master_raw: libc::c_int = -1;
    let mut slave_raw: libc::c_int = -1;
    #[allow(clippy::unnecessary_cast)]
    let rc = unsafe {
        libc::openpty(
            &mut master_raw,
            &mut slave_raw,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::addr_of_mut!(ws) as _,
        )
    };
    if rc < 0 {
        return Err(DispatchError::engine(format!(
            "openpty failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    let master_fd = unsafe { OwnedFd::from_raw_fd(master_raw) };
    let slave_fd = unsafe { OwnedFd::from_raw_fd(slave_raw) };

    let flags = unsafe { libc::fcntl(master_fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe {
            libc::fcntl(
                master_fd.as_raw_fd(),
                libc::F_SETFL,
                flags | libc::O_NONBLOCK,
            )
        } < 0
    {
        return Err(DispatchError::engine(format!(
            "Failed to configure non-blocking PTY master: {}",
            std::io::Error::last_os_error()
        )));
    }

    let slave_in = slave_fd
        .try_clone()
        .map_err(|e| DispatchError::engine(format!("Failed to clone PTY slave stdin: {e}")))?;
    let slave_out = slave_fd
        .try_clone()
        .map_err(|e| DispatchError::engine(format!("Failed to clone PTY slave stdout: {e}")))?;

    let mut std_cmd = std::process::Command::new(&command);
    std_cmd.args(&args);
    std_cmd.current_dir(&canonical_cwd);
    std_cmd.env("TERM", "xterm-256color");
    std_cmd.env("COLORTERM", "truecolor");
    std_cmd.env("PWD", &cwd_string);
    if let Some(env_map) = env {
        for (k, v) in env_map {
            if !k.is_empty() && !k.contains('\0') && !k.contains('=') && !v.contains('\0') {
                std_cmd.env(k, v);
            }
        }
    }
    std_cmd.stdin(Stdio::from(slave_in));
    std_cmd.stdout(Stdio::from(slave_out));
    std_cmd.stderr(Stdio::from(slave_fd));
    unsafe {
        std_cmd.pre_exec(|| {
            if libc::setsid() < 0 {
                return Err(std::io::Error::last_os_error());
            }
            #[allow(clippy::useless_conversion)]
            if libc::ioctl(0, libc::TIOCSCTTY.into(), 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut cmd = tokio::process::Command::from(std_cmd);
    cmd.kill_on_drop(true);
    let mut child = cmd.spawn().map_err(|e| {
        DispatchError::engine(format!("Failed to spawn PTY process {command}: {e}"))
    })?;
    let pid = child.id();

    let async_master = Arc::new(
        tokio::io::unix::AsyncFd::new(master_fd)
            .map_err(|e| DispatchError::engine(format!("Failed to register PTY master: {e}")))?,
    );
    let managed = Arc::new(ManagedProcess {
        owner_tag: owner_tag.clone(),
        pid,
        backend: ProcessBackend::Pty {
            master: async_master.clone(),
            write_lock: tokio::sync::Mutex::new(()),
        },
        closing: AtomicBool::new(false),
        done: tokio::sync::Notify::new(),
        exited: AtomicBool::new(false),
    });
    state
        .workspace_runtime
        .processes
        .lock()
        .unwrap()
        .insert(process_id.clone(), managed.clone());

    let pid_for_task = process_id.clone();
    tokio::spawn(async move {
        let sequence = AtomicU64::new(1);
        let mut buf = [0u8; 16 * 1024];
        loop {
            let mut guard = match async_master.readable().await {
                Ok(g) => g,
                Err(_) => break,
            };
            let read_res = guard.try_io(|inner| {
                let n = unsafe {
                    libc::read(
                        inner.get_ref().as_raw_fd(),
                        buf.as_mut_ptr().cast::<libc::c_void>(),
                        buf.len(),
                    )
                };
                if n < 0 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(n as usize)
                }
            });
            match read_res {
                Ok(Ok(0)) => break,
                Ok(Ok(n)) => {
                    let seq = sequence.fetch_add(1, Ordering::Relaxed);
                    state
                        .notify(
                            "process/output",
                            json!({
                                "processId": pid_for_task,
                                "ownerTag": owner_tag,
                                "dataBase64": BASE64.encode(&buf[..n]),
                                "sequence": seq,
                            }),
                        )
                        .await;
                }
                Ok(Err(e)) if e.raw_os_error() == Some(libc::EIO) => break,
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Ok(Err(_)) => break,
                Err(_would_block) => continue,
            }
        }

        let wait_res = child.wait().await;
        let (exit_code, signal) = match wait_res {
            Ok(status) => (status.code(), status.signal()),
            Err(_) => (None, None),
        };
        state
            .workspace_runtime
            .processes
            .lock()
            .unwrap()
            .remove(&pid_for_task);
        managed.exited.store(true, Ordering::Release);
        managed.done.notify_waiters();
        let seq = sequence.fetch_add(1, Ordering::Relaxed);
        state
            .notify(
                "process/exited",
                json!({
                    "processId": pid_for_task,
                    "ownerTag": owner_tag,
                    "exitCode": exit_code,
                    "signal": signal,
                    "sequence": seq,
                    "outputComplete": true,
                }),
            )
            .await;
    });

    Ok(wire::ProcessSpawnResult {
        process_id,
        cwd: cwd_string,
        command,
    })
}

#[allow(clippy::too_many_arguments)]
fn spawn_piped_process(
    state: Arc<AppServerState>,
    process_id: String,
    owner_tag: Option<String>,
    command: String,
    args: Vec<String>,
    canonical_cwd: PathBuf,
    cwd_string: String,
    env: Option<std::collections::BTreeMap<String, String>>,
) -> Result<wire::ProcessSpawnResult, DispatchError> {
    let mut std_cmd = std::process::Command::new(&command);
    std_cmd.args(&args);
    std_cmd.current_dir(&canonical_cwd);
    std_cmd.env("TERM", "xterm-256color");
    std_cmd.env("COLORTERM", "truecolor");
    std_cmd.env("PWD", &cwd_string);
    if let Some(env_map) = env {
        for (k, v) in env_map {
            if !k.is_empty() && !k.contains('\0') && !k.contains('=') && !v.contains('\0') {
                std_cmd.env(k, v);
            }
        }
    }
    std_cmd.stdin(Stdio::piped());
    std_cmd.stdout(Stdio::piped());
    std_cmd.stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt as _;
        std_cmd.process_group(0);
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt as _;
        std_cmd.creation_flags(0x0800_0000);
    }

    let mut cmd = tokio::process::Command::from(std_cmd);
    cmd.kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .map_err(|e| DispatchError::engine(format!("Failed to spawn process {command}: {e}")))?;
    let pid = child.id();
    let stdin = child.stdin.take();
    let mut stdout = child.stdout.take().expect("stdout piped");
    let mut stderr = child.stderr.take().expect("stderr piped");

    let managed = Arc::new(ManagedProcess {
        owner_tag: owner_tag.clone(),
        pid,
        backend: ProcessBackend::Piped {
            stdin: tokio::sync::Mutex::new(stdin),
        },
        closing: AtomicBool::new(false),
        done: tokio::sync::Notify::new(),
        exited: AtomicBool::new(false),
    });
    state
        .workspace_runtime
        .processes
        .lock()
        .unwrap()
        .insert(process_id.clone(), managed.clone());

    let pid_for_task = process_id.clone();
    tokio::spawn(async move {
        let sequence = Arc::new(AtomicU64::new(1));
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(32);
        let tx_err = tx.clone();
        let out_reader = tokio::spawn(async move {
            let mut buf = [0u8; 8 * 1024];
            while let Ok(n) = stdout.read(&mut buf).await {
                if n == 0 || tx.send(buf[..n].to_vec()).await.is_err() {
                    break;
                }
            }
        });
        let err_reader = tokio::spawn(async move {
            let mut buf = [0u8; 8 * 1024];
            while let Ok(n) = stderr.read(&mut buf).await {
                if n == 0 || tx_err.send(buf[..n].to_vec()).await.is_err() {
                    break;
                }
            }
        });

        while let Some(chunk) = rx.recv().await {
            let seq = sequence.fetch_add(1, Ordering::Relaxed);
            state
                .notify(
                    "process/output",
                    json!({
                        "processId": pid_for_task,
                        "ownerTag": owner_tag,
                        "dataBase64": BASE64.encode(&chunk),
                        "sequence": seq,
                    }),
                )
                .await;
        }
        let _ = out_reader.await;
        let _ = err_reader.await;
        let wait_res = child.wait().await;
        let exit_code = wait_res.ok().and_then(|s| s.code());
        state
            .workspace_runtime
            .processes
            .lock()
            .unwrap()
            .remove(&pid_for_task);
        managed.exited.store(true, Ordering::Release);
        managed.done.notify_waiters();
        let seq = sequence.fetch_add(1, Ordering::Relaxed);
        state
            .notify(
                "process/exited",
                json!({
                    "processId": pid_for_task,
                    "ownerTag": owner_tag,
                    "exitCode": exit_code,
                    "signal": Value::Null,
                    "sequence": seq,
                    "outputComplete": true,
                }),
            )
            .await;
    });

    Ok(wire::ProcessSpawnResult {
        process_id,
        cwd: cwd_string,
        command,
    })
}

fn owned_process(
    state: &Arc<AppServerState>,
    process_id: &str,
    owner_tag: Option<&str>,
) -> Result<Arc<ManagedProcess>, DispatchError> {
    let handle = state
        .workspace_runtime
        .processes
        .lock()
        .unwrap()
        .get(process_id)
        .cloned()
        .ok_or_else(|| DispatchError::engine("Process not found or already exited"))?;
    if let Some(ref expected) = handle.owner_tag {
        if owner_tag != Some(expected.as_str()) {
            return Err(DispatchError::engine("Process belongs to another owner"));
        }
    }
    Ok(handle)
}

async fn process_write_stdin(
    state: &Arc<AppServerState>,
    params: wire::ProcessWriteStdinParams,
) -> Result<wire::FsMutationResult, DispatchError> {
    let bytes = BASE64
        .decode(params.data_base64.as_bytes())
        .map_err(|e| DispatchError::invalid(format!("Invalid dataBase64: {e}")))?;
    if bytes.len() > MAX_STDIN_WRITE_BYTES {
        return Err(DispatchError::invalid("Process input exceeds 1 MiB"));
    }
    let handle = owned_process(state, &params.process_id, params.owner_tag.as_deref())?;
    if handle.closing.load(Ordering::Acquire) {
        return Err(DispatchError::engine("Process is closing"));
    }
    match &handle.backend {
        #[cfg(unix)]
        ProcessBackend::Pty { master, write_lock } => {
            use std::os::fd::AsRawFd as _;
            let _guard = write_lock.lock().await;
            let mut offset = 0usize;
            while offset < bytes.len() {
                if handle.closing.load(Ordering::Acquire) {
                    return Err(DispatchError::engine(
                        "Process input interrupted while closing",
                    ));
                }
                let mut writable = master
                    .writable()
                    .await
                    .map_err(|e| DispatchError::engine(format!("PTY write failed: {e}")))?;
                let slice = &bytes[offset..];
                match writable.try_io(|inner| {
                    let n = unsafe {
                        libc::write(
                            inner.get_ref().as_raw_fd(),
                            slice.as_ptr().cast::<libc::c_void>(),
                            slice.len(),
                        )
                    };
                    if n < 0 {
                        Err(std::io::Error::last_os_error())
                    } else {
                        Ok(n as usize)
                    }
                }) {
                    Ok(Ok(0)) => {
                        return Err(DispatchError::engine("PTY closed during write"));
                    }
                    Ok(Ok(written)) => offset += written,
                    Ok(Err(e)) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Ok(Err(e)) => {
                        return Err(DispatchError::engine(format!("PTY write error: {e}")));
                    }
                    Err(_would_block) => continue,
                }
            }
        }
        ProcessBackend::Piped { stdin } => {
            let mut guard = stdin.lock().await;
            let pipe = guard
                .as_mut()
                .ok_or_else(|| DispatchError::engine("Process stdin is closed"))?;
            pipe.write_all(&bytes)
                .await
                .map_err(|e| DispatchError::engine(format!("Stdin write error: {e}")))?;
            pipe.flush()
                .await
                .map_err(|e| DispatchError::engine(format!("Stdin flush error: {e}")))?;
        }
    }
    Ok(wire::FsMutationResult { ok: true })
}

fn process_resize_pty(
    state: &Arc<AppServerState>,
    params: wire::ProcessResizePtyParams,
) -> Result<wire::FsMutationResult, DispatchError> {
    let handle = owned_process(state, &params.process_id, params.owner_tag.as_deref())?;
    let cols = params.cols.clamp(20, 400);
    let rows = params.rows.clamp(4, 120);
    match &handle.backend {
        #[cfg(unix)]
        ProcessBackend::Pty { master, .. } => {
            use std::os::fd::AsRawFd as _;
            let ws = libc::winsize {
                ws_row: rows,
                ws_col: cols,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            #[allow(clippy::useless_conversion)]
            let rc =
                unsafe { libc::ioctl(master.get_ref().as_raw_fd(), libc::TIOCSWINSZ.into(), &ws) };
            if rc < 0 {
                return Err(DispatchError::engine(format!(
                    "PTY resize failed: {}",
                    std::io::Error::last_os_error()
                )));
            }
        }
        ProcessBackend::Piped { .. } => {}
    }
    Ok(wire::FsMutationResult { ok: true })
}

async fn terminate_managed_process(handle: &Arc<ManagedProcess>) {
    handle.closing.store(true, Ordering::Release);
    if handle.exited.load(Ordering::Acquire) {
        return;
    }
    let notified = handle.done.notified();
    #[cfg(unix)]
    if let Some(pid) = handle.pid {
        signal_process_group(pid, libc::SIGHUP);
        signal_process_group(pid, libc::SIGTERM);
    }
    #[cfg(windows)]
    if let Some(pid) = handle.pid {
        let _ = std::process::Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    if let ProcessBackend::Piped { stdin } = &handle.backend {
        let _ = stdin.lock().await.take();
    }
    if tokio::time::timeout(Duration::from_millis(300), notified)
        .await
        .is_err()
    {
        #[cfg(unix)]
        if let Some(pid) = handle.pid {
            signal_process_group(pid, libc::SIGKILL);
        }
        if !handle.exited.load(Ordering::Acquire) {
            let _ = tokio::time::timeout(Duration::from_millis(500), handle.done.notified()).await;
        }
    }
}

async fn process_kill(
    state: &Arc<AppServerState>,
    params: wire::ProcessKillParams,
) -> Result<wire::FsMutationResult, DispatchError> {
    let maybe_handle = {
        let guard = state.workspace_runtime.processes.lock().unwrap();
        match guard.get(&params.process_id) {
            Some(h) => {
                if let Some(ref expected) = h.owner_tag {
                    if params.owner_tag.as_deref() != Some(expected.as_str()) {
                        return Err(DispatchError::engine("Process belongs to another owner"));
                    }
                }
                Some(h.clone())
            }
            None => None,
        }
    };
    if let Some(handle) = maybe_handle {
        terminate_managed_process(&handle).await;
    }
    Ok(wire::FsMutationResult { ok: true })
}

async fn process_release_owner(
    state: &Arc<AppServerState>,
    params: wire::ProcessReleaseOwnerParams,
) -> Result<wire::ProcessReleaseOwnerResult, DispatchError> {
    if params.owner_tag.is_empty() {
        return Err(DispatchError::invalid("ownerTag must be non-empty"));
    }
    let closed_searches = {
        let mut searches = state.workspace_runtime.searches.lock().unwrap();
        let before = searches.len();
        searches.retain(|_, s| s.owner_tag.as_deref() != Some(params.owner_tag.as_str()));
        before - searches.len()
    };
    let processes_to_kill: Vec<Arc<ManagedProcess>> = {
        let guard = state.workspace_runtime.processes.lock().unwrap();
        guard
            .values()
            .filter(|p| p.owner_tag.as_deref() == Some(params.owner_tag.as_str()))
            .cloned()
            .collect()
    };
    let killed_processes = processes_to_kill.len();
    for handle in processes_to_kill {
        terminate_managed_process(&handle).await;
    }
    Ok(wire::ProcessReleaseOwnerResult {
        killed_processes,
        closed_searches,
    })
}
