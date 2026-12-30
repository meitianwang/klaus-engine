//! Run a model-supplied shell command under the sandbox.
//!
//! The whole descendant tree is spawned into its own detached process group so
//! it can be reaped on abort/timeout (grandchildren included), output is capped
//! by a bounded head/tail aggregator so a runaway command cannot exhaust memory,
//! and both a deadline and a cancellation signal terminate the group with an
//! escalating SIGTERM-then-SIGKILL sequence.

use super::CommandSpawnRequest;
use crate::network_proxy::ManagedNetworkSandboxContext;
use crate::runtime_process::{
    RuntimeEnv, RuntimeProcessContext, RuntimeProcessController, RuntimeProcessSurface,
    RuntimeSignal, RuntimeSpawnRequest, SignalDelivery,
};
use crate::runtime_values::{NodeChunkUtf8, RuntimePath, RuntimeString};
use crate::types::abort::AbortSignal;
use crate::types::sandbox::SandboxBackend;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::time::Instant;

/// Grace window to drain buffered stdout/stderr after the shell leader exits
/// before sweeping surviving members of the foreground process group that may
/// still hold inherited stdio descriptors open.
const POST_EXIT_PIPE_DRAIN_GRACE: Duration = Duration::from_millis(100);

/// Upper bound to wait for pipe EOF after sweeping the foreground process group,
/// so an explicitly detached (`setsid`) daemon that inherited stdio cannot stall
/// a completed foreground command until `timeout_ms`.
const POST_SWEEP_PIPE_CLOSE_CAP: Duration = Duration::from_millis(50);

struct ForegroundCleanupGuard {
    controller: RuntimeProcessController,
    completed: bool,
}

impl ForegroundCleanupGuard {
    fn new(controller: RuntimeProcessController) -> Self {
        Self {
            controller,
            completed: false,
        }
    }

    fn finish(&mut self) {
        if !self.completed {
            self.completed = true;
            let _ = self.controller.kill_process_group_survivors();
        }
    }
}

impl Drop for ForegroundCleanupGuard {
    fn drop(&mut self) {
        if !self.completed
            && self.controller.signal(RuntimeSignal::Kill) == SignalDelivery::NotDelivered
        {
            let _ = self.controller.kill_process_group_survivors();
        }
    }
}

/// Bounded output aggregator: keep the head and a rolling tail, collapsing the
/// middle. This caps memory regardless of how much a command prints.
struct BoundedOutput {
    head: Vec<Vec<u8>>,
    head_bytes: usize,
    tail: VecDeque<Vec<u8>>,
    tail_bytes: usize,
    elided: usize,
    head_limit: usize,
    tail_limit: usize,
    /// Newlines seen across the whole stream, including elided bytes.
    newlines_seen: usize,
    /// Whether the last pushed byte was a newline (no trailing partial line).
    ends_with_newline: bool,
    pushed_any: bool,
}

impl BoundedOutput {
    fn new(cap: usize) -> Self {
        let head_limit = ((cap as f64) * 0.6).floor() as usize;
        let tail_limit = cap - head_limit;
        BoundedOutput {
            head: Vec::new(),
            head_bytes: 0,
            tail: VecDeque::new(),
            tail_bytes: 0,
            elided: 0,
            head_limit,
            tail_limit,
            newlines_seen: 0,
            ends_with_newline: false,
            pushed_any: false,
        }
    }

    fn push(&mut self, input: &[u8]) {
        if !input.is_empty() {
            self.newlines_seen += input.iter().filter(|byte| **byte == b'\n').count();
            self.ends_with_newline = *input.last().expect("checked non-empty") == b'\n';
            self.pushed_any = true;
        }
        let mut buf: &[u8] = input;
        if self.head_bytes < self.head_limit {
            let room = self.head_limit - self.head_bytes;
            if buf.len() <= room {
                self.head.push(buf.to_vec());
                self.head_bytes += buf.len();
                return;
            }
            self.head.push(buf[..room].to_vec());
            self.head_bytes += room;
            buf = &buf[room..];
        }
        self.tail.push_back(buf.to_vec());
        self.tail_bytes += buf.len();
        while self.tail_bytes > self.tail_limit && !self.tail.is_empty() {
            // The deque is non-empty here, so a front always exists.
            let front_len = self.tail.front().map(Vec::len).unwrap_or(0);
            if self.tail_bytes >= front_len && self.tail.len() > 1 {
                self.tail.pop_front();
                self.tail_bytes -= front_len;
                self.elided += front_len;
            } else {
                // Trim within the single front buffer.
                let overflow = self.tail_bytes - self.tail_limit;
                if let Some(front) = self.tail.front_mut() {
                    *front = front[overflow..].to_vec();
                }
                self.tail_bytes -= overflow;
                self.elided += overflow;
            }
        }
    }

    fn elided_bytes(&self) -> usize {
        self.elided
    }

    /// Lines the process produced across the whole stream, with `str::lines`
    /// semantics (a trailing partial line counts as one). Stays correct when
    /// the middle was elided, unlike counting the rendered text's lines.
    fn total_lines_seen(&self) -> usize {
        if !self.pushed_any {
            return 0;
        }
        self.newlines_seen + usize::from(!self.ends_with_newline)
    }

    /// The aggregated text: head + tail verbatim, with an elision marker spliced
    /// in when the middle was dropped.
    fn render(&self) -> RuntimeString {
        let head: Vec<u8> = self.head.concat();
        let mut tail: Vec<u8> = Vec::new();
        for chunk in &self.tail {
            tail.extend_from_slice(chunk);
        }
        let head_s = NodeChunkUtf8::decode_chunk(&head);
        let tail_s = NodeChunkUtf8::decode_chunk(&tail);
        if self.elided == 0 {
            head_s.concat(&tail_s)
        } else {
            head_s
                .concat(&RuntimeString::from_utf8(&format!(
                    "\n… [{} bytes elided] …\n",
                    self.elided
                )))
                .concat(&tail_s)
        }
    }
}

/// Which pipe a streamed chunk arrived on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputStream {
    Stdout,
    Stderr,
}

/// One shell run request.
pub struct RunShellOptions<'a> {
    pub process_context: RuntimeProcessContext,
    pub command: RuntimeString,
    pub cwd: RuntimePath,
    pub sandbox: &'a dyn SandboxBackend,
    pub signal: AbortSignal,
    pub timeout_ms: u64,
    pub max_output_bytes: usize,
    pub env: Option<RuntimeEnv>,
    pub network_allowed: Option<bool>,
    pub managed_network: Option<ManagedNetworkSandboxContext>,
    pub writable_roots: Option<Vec<RuntimeString>>,
    /// Waive the sandbox's write confinement; see
    /// [`CommandSpawnRequest::unconfined_writes`].
    pub unconfined_writes: bool,
    /// Streamed progress callback, invoked per stdout/stderr chunk as it arrives.
    #[allow(clippy::type_complexity)]
    pub on_chunk: Option<
        Box<
            dyn Fn(OutputStream, &RuntimeString) -> crate::types::tool::BoxFuture<'static, ()>
                + Send
                + 'a,
        >,
    >,
}

/// The outcome of a shell run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunShellResult {
    pub output: RuntimeString,
    /// The process exit code, or `None` when it was terminated by a signal.
    pub exit_code: Option<i32>,
    /// The terminating signal name (e.g. `"SIGKILL"`), or `None` on a normal exit.
    pub signal: Option<RuntimeString>,
    pub timed_out: bool,
    pub aborted: bool,
    pub elided_bytes: usize,
    /// Lines counted across the whole stream, including bytes the capture
    /// buffer elided; `output` alone undercounts once elision happened.
    pub total_lines: usize,
}

/// The signal name the close event reports for a signal number (POSIX names).
#[cfg(unix)]
fn signal_name(sig: i32) -> RuntimeString {
    // An if-chain (rather than a match) so numerically-aliased signals on a given
    // platform never trip an unreachable-pattern error at compile time.
    if sig == libc::SIGHUP {
        return RuntimeString::from("SIGHUP");
    }
    if sig == libc::SIGINT {
        return RuntimeString::from("SIGINT");
    }
    if sig == libc::SIGQUIT {
        return RuntimeString::from("SIGQUIT");
    }
    if sig == libc::SIGILL {
        return RuntimeString::from("SIGILL");
    }
    if sig == libc::SIGTRAP {
        return RuntimeString::from("SIGTRAP");
    }
    if sig == libc::SIGABRT {
        return RuntimeString::from("SIGABRT");
    }
    if sig == libc::SIGBUS {
        return RuntimeString::from("SIGBUS");
    }
    if sig == libc::SIGFPE {
        return RuntimeString::from("SIGFPE");
    }
    if sig == libc::SIGKILL {
        return RuntimeString::from("SIGKILL");
    }
    if sig == libc::SIGUSR1 {
        return RuntimeString::from("SIGUSR1");
    }
    if sig == libc::SIGSEGV {
        return RuntimeString::from("SIGSEGV");
    }
    if sig == libc::SIGUSR2 {
        return RuntimeString::from("SIGUSR2");
    }
    if sig == libc::SIGPIPE {
        return RuntimeString::from("SIGPIPE");
    }
    if sig == libc::SIGALRM {
        return RuntimeString::from("SIGALRM");
    }
    if sig == libc::SIGTERM {
        return RuntimeString::from("SIGTERM");
    }
    if sig == libc::SIGCHLD {
        return RuntimeString::from("SIGCHLD");
    }
    if sig == libc::SIGCONT {
        return RuntimeString::from("SIGCONT");
    }
    if sig == libc::SIGSTOP {
        return RuntimeString::from("SIGSTOP");
    }
    if sig == libc::SIGTSTP {
        return RuntimeString::from("SIGTSTP");
    }
    if sig == libc::SIGTTIN {
        return RuntimeString::from("SIGTTIN");
    }
    if sig == libc::SIGTTOU {
        return RuntimeString::from("SIGTTOU");
    }
    if sig == libc::SIGURG {
        return RuntimeString::from("SIGURG");
    }
    if sig == libc::SIGXCPU {
        return RuntimeString::from("SIGXCPU");
    }
    if sig == libc::SIGXFSZ {
        return RuntimeString::from("SIGXFSZ");
    }
    if sig == libc::SIGVTALRM {
        return RuntimeString::from("SIGVTALRM");
    }
    if sig == libc::SIGPROF {
        return RuntimeString::from("SIGPROF");
    }
    if sig == libc::SIGWINCH {
        return RuntimeString::from("SIGWINCH");
    }
    if sig == libc::SIGSYS {
        return RuntimeString::from("SIGSYS");
    }
    RuntimeString::from_utf8(&format!("SIG{sig}"))
}

/// Coalesce interval between live progress callbacks once the first chunk has streamed.
pub const PROGRESS_COALESCE_INTERVAL: Duration = Duration::from_millis(50);
/// Maximum retained UTF-8 tail bytes emitted in a single coalesced progress callback.
pub const MAX_PROGRESS_CHUNK_BYTES: usize = 16 * 1024;
/// Upper bound on live progress callback emissions for a single foreground command.
pub const MAX_PROGRESS_EVENTS_PER_COMMAND: usize = 2_000;

struct RollingProgressChunk {
    bytes: Vec<u8>,
    cap: usize,
}

impl RollingProgressChunk {
    fn new(cap: usize) -> Self {
        Self {
            bytes: Vec::new(),
            cap: cap.max(4),
        }
    }

    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn clear(&mut self) {
        self.bytes.clear();
    }

    fn push(&mut self, incoming: &[u8]) {
        if incoming.is_empty() {
            return;
        }
        if incoming.len() >= self.cap {
            let mut start = incoming.len() - self.cap;
            while start < incoming.len() && (incoming[start] & 0b1100_0000) == 0b1000_0000 {
                start += 1;
            }
            self.bytes.clear();
            self.bytes.extend_from_slice(&incoming[start..]);
            return;
        }
        let total = self.bytes.len() + incoming.len();
        if total > self.cap {
            let mut drop_len = total - self.cap;
            if drop_len < self.bytes.len() {
                while drop_len < self.bytes.len()
                    && (self.bytes[drop_len] & 0b1100_0000) == 0b1000_0000
                {
                    drop_len += 1;
                }
                self.bytes.drain(..drop_len);
            } else {
                let mut start = drop_len - self.bytes.len();
                while start < incoming.len() && (incoming[start] & 0b1100_0000) == 0b1000_0000 {
                    start += 1;
                }
                self.bytes.clear();
                self.bytes.extend_from_slice(&incoming[start..]);
                return;
            }
        }
        self.bytes.extend_from_slice(incoming);
    }

    fn take_decodable(&mut self, stream_closed: bool) -> Option<RuntimeString> {
        if self.bytes.is_empty() {
            return None;
        }
        if stream_closed {
            let text = NodeChunkUtf8::decode_chunk(&self.bytes);
            self.bytes.clear();
            return Some(text);
        }
        let check_from = self.bytes.len().saturating_sub(3);
        let trailing_incomplete = match std::str::from_utf8(&self.bytes[check_from..]) {
            Ok(_) => 0,
            Err(err) => match err.error_len() {
                None => self.bytes.len() - (check_from + err.valid_up_to()),
                Some(_) => 0,
            },
        };
        let emit_len = self.bytes.len().saturating_sub(trailing_incomplete);
        if emit_len == 0 {
            return None;
        }
        let text = NodeChunkUtf8::decode_chunk(&self.bytes[..emit_len]);
        self.bytes.drain(..emit_len);
        Some(text)
    }
}

/// Run a shell command under the sandbox. Uses a detached process group so the
/// whole tree (including grandchildren) can be killed on abort/timeout.
pub async fn run_shell(opts: RunShellOptions<'_>) -> RunShellResult {
    let RunShellOptions {
        process_context,
        command,
        cwd,
        sandbox,
        signal,
        timeout_ms,
        max_output_bytes,
        env,
        network_allowed,
        managed_network,
        writable_roots,
        unconfined_writes,
        on_chunk,
    } = opts;

    let request = CommandSpawnRequest {
        command,
        cwd: cwd.clone(),
        env,
        writable_roots: writable_roots.unwrap_or_else(|| vec![cwd.as_runtime_string().clone()]),
        network_allowed: network_allowed.unwrap_or(false),
        managed_network,
        unconfined_writes,
    };
    let spec = request.to_spawn_spec(sandbox);

    let mut agg = BoundedOutput::new(max_output_bytes);
    let mut timed_out = false;
    let mut aborted = false;

    let spawner = process_context.spawner();
    let request =
        RuntimeSpawnRequest::from_spawn_spec(spec, RuntimeProcessSurface::ForegroundShell);
    let mut child = match spawner.spawn(request).await {
        Ok(child) => child,
        Err(e) => {
            if signal.is_cancelled() {
                aborted = true;
            }
            let message = RuntimeString::from("\n[spawn error] ")
                .concat(e.message())
                .concat(&RuntimeString::from("\n"));
            agg.push(&message.to_node_utf8());
            return RunShellResult {
                output: agg.render(),
                exit_code: None,
                signal: None,
                timed_out,
                aborted,
                elided_bytes: agg.elided_bytes(),
                total_lines: agg.total_lines_seen(),
            };
        }
    };
    let controller = child.controller();
    let mut cleanup_guard = ForegroundCleanupGuard::new(child.controller());
    let mut out_pipe = child.take_stdout().expect("foreground stdout piped");
    let mut err_pipe = child.take_stderr().expect("foreground stderr piped");

    // Keep exactly one progress record in this operation owner. A full writer
    // pauses pipe reads while cancellation, escalation and reaping stay live.
    let mut progress: Option<crate::types::tool::BoxFuture<'static, ()>> = None;
    let mut out_done = false;
    let mut err_done = false;
    let mut exited = false;
    let mut final_status = None;

    let mut out_chunk = vec![0u8; 65536];
    let mut err_chunk = vec![0u8; 65536];

    let timeout_fut = tokio::time::sleep(Duration::from_millis(timeout_ms));
    tokio::pin!(timeout_fut);
    // The delayed hard-kill, armed 2s after the first SIGTERM; disabled until then.
    let sigkill_fut = tokio::time::sleep(Duration::from_secs(2));
    tokio::pin!(sigkill_fut);
    let mut sigkill_armed = false;
    let mut sigkill_scheduled = false;

    let post_exit_drain_fut = tokio::time::sleep(POST_EXIT_PIPE_DRAIN_GRACE);
    tokio::pin!(post_exit_drain_fut);
    let mut post_exit_drain_stage: u8 = 0;

    let coalesce_fut = tokio::time::sleep(PROGRESS_COALESCE_INTERVAL);
    tokio::pin!(coalesce_fut);
    let mut coalesce_armed = false;
    let mut next_emit_at: Option<Instant> = None;
    let mut emitted_chunks: usize = 0;
    let mut prefer_err = false;
    let mut pending_out = RollingProgressChunk::new(MAX_PROGRESS_CHUNK_BYTES);
    let mut pending_err = RollingProgressChunk::new(MAX_PROGRESS_CHUNK_BYTES);

    // Drain both pipes and reap the child. On the deadline or the abort signal,
    // SIGTERM the group and schedule a SIGKILL 2s later, but keep reading until the
    // process actually closes so buffered output (and a graceful exit) is captured.
    while !(out_done
        && err_done
        && exited
        && progress.is_none()
        && (on_chunk.is_none()
            || emitted_chunks >= MAX_PROGRESS_EVENTS_PER_COMMAND
            || (pending_out.is_empty() && pending_err.is_empty())))
    {
        if progress.is_none() {
            coalesce_armed = false;
            if let Some(cb) = &on_chunk {
                if emitted_chunks < MAX_PROGRESS_EVENTS_PER_COMMAND
                    && (!pending_out.is_empty() || !pending_err.is_empty())
                {
                    let drain_complete = out_done && err_done && exited;
                    let now = Instant::now();
                    if drain_complete || next_emit_at.is_none_or(|deadline| now >= deadline) {
                        let next_chunk = if prefer_err {
                            pending_err
                                .take_decodable(err_done)
                                .map(|text| (OutputStream::Stderr, text))
                                .or_else(|| {
                                    pending_out
                                        .take_decodable(out_done)
                                        .map(|text| (OutputStream::Stdout, text))
                                })
                        } else {
                            pending_out
                                .take_decodable(out_done)
                                .map(|text| (OutputStream::Stdout, text))
                                .or_else(|| {
                                    pending_err
                                        .take_decodable(err_done)
                                        .map(|text| (OutputStream::Stderr, text))
                                })
                        };
                        if let Some((stream, text)) = next_chunk {
                            prefer_err = stream == OutputStream::Stdout;
                            emitted_chunks += 1;
                            if emitted_chunks >= MAX_PROGRESS_EVENTS_PER_COMMAND {
                                pending_out.clear();
                                pending_err.clear();
                            }
                            next_emit_at = Some(now + PROGRESS_COALESCE_INTERVAL);
                            progress = Some(cb(stream, &text));
                        }
                    } else if let Some(deadline) = next_emit_at {
                        coalesce_fut.as_mut().reset(deadline);
                        coalesce_armed = true;
                    }
                }
            }
        }

        tokio::select! {
            biased;
            _ = &mut timeout_fut, if !timed_out => {
                timed_out = true;
                controller.signal(RuntimeSignal::Terminate);
                if !sigkill_scheduled {
                    sigkill_fut.as_mut().reset(Instant::now() + Duration::from_secs(2));
                    sigkill_armed = true;
                    sigkill_scheduled = true;
                }
            }
            _ = signal.cancelled(), if !aborted => {
                aborted = true;
                controller.signal(RuntimeSignal::Terminate);
                if !sigkill_scheduled {
                    sigkill_fut.as_mut().reset(Instant::now() + Duration::from_secs(2));
                    sigkill_armed = true;
                    sigkill_scheduled = true;
                }
            }
            _ = &mut sigkill_fut, if sigkill_armed => {
                sigkill_armed = false;
                controller.signal(RuntimeSignal::Kill);
            }
            _ = async { progress.as_mut().expect("progress branch is enabled").await }, if progress.is_some() => {
                progress = None;
            }
            _ = &mut coalesce_fut, if coalesce_armed && progress.is_none() => {
                coalesce_armed = false;
            }
            r = out_pipe.read(&mut out_chunk[..]), if !out_done && progress.is_none() => {
                match r {
                    Ok(0) | Err(_) => out_done = true,
                    Ok(n) => {
                        agg.push(&out_chunk[..n]);
                        if on_chunk.is_some() && emitted_chunks < MAX_PROGRESS_EVENTS_PER_COMMAND {
                            pending_out.push(&out_chunk[..n]);
                        }
                    }
                }
            }
            r = err_pipe.read(&mut err_chunk[..]), if !err_done && progress.is_none() => {
                match r {
                    Ok(0) | Err(_) => err_done = true,
                    Ok(n) => {
                        agg.push(&err_chunk[..n]);
                        if on_chunk.is_some() && emitted_chunks < MAX_PROGRESS_EVENTS_PER_COMMAND {
                            pending_err.push(&err_chunk[..n]);
                        }
                    }
                }
            }
            s = child.wait_terminal(), if !exited => {
                exited = true;
                final_status = s.ok();
                sigkill_armed = false;
                if (!out_done || !err_done) && post_exit_drain_stage == 0 {
                    post_exit_drain_fut
                        .as_mut()
                        .reset(Instant::now() + POST_EXIT_PIPE_DRAIN_GRACE);
                    post_exit_drain_stage = 1;
                }
            }
            _ = &mut post_exit_drain_fut, if post_exit_drain_stage > 0 && (!out_done || !err_done) => {
                if post_exit_drain_stage == 1 {
                    let _ = controller.kill_process_group_survivors();
                    post_exit_drain_fut
                        .as_mut()
                        .reset(Instant::now() + POST_SWEEP_PIPE_CLOSE_CAP);
                    post_exit_drain_stage = 2;
                } else {
                    out_done = true;
                    err_done = true;
                    post_exit_drain_stage = 0;
                }
            }
        }
    }

    let (exit_code, sig) = match final_status {
        Some(st) => {
            let signal = st.signal();
            #[cfg(unix)]
            let signal = signal.map(signal_name);
            #[cfg(not(unix))]
            let signal = signal.map(|sig| RuntimeString::from(format!("SIG{sig}")));
            (st.code(), signal)
        }
        // A failed reap is exotic; report a code-less, signal-less exit.
        None => (None, None),
    };

    cleanup_guard.finish();
    #[cfg(windows)]
    {
        let _ = controller
            .wait_tree_cleanup(Duration::from_millis(500))
            .await;
    }
    child.disarm();
    RunShellResult {
        output: agg.render(),
        exit_code,
        signal: sig,
        timed_out,
        aborted,
        elided_bytes: agg.elided_bytes(),
        total_lines: agg.total_lines_seen(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Everything below the pure `BoundedOutput` cases drives a real POSIX shell, so its
    // helpers and their imports are gated with it; on Windows they would be types and
    // functions with no user.
    #[cfg(unix)]
    use crate::runtime_process::ParentEnvSnapshot;
    #[cfg(unix)]
    use crate::types::sandbox::{ExecRequest, SandboxKind, SandboxPolicy, SpawnSpec};
    #[cfg(unix)]
    use std::path::PathBuf;
    #[cfg(unix)]
    use std::sync::{Arc, Mutex};

    #[cfg(unix)]
    type CapturedExecRequest = Arc<Mutex<Option<(ExecRequest, SandboxPolicy)>>>;

    // ---- BoundedOutput (pure) ----

    #[test]
    fn bounded_output_concatenates_when_within_cap() {
        let mut b = BoundedOutput::new(1000);
        b.push(b"hello");
        b.push(b" world");
        assert_eq!(b.render(), "hello world");
        assert_eq!(b.elided_bytes(), 0);
    }

    #[test]
    fn bounded_output_head_only_fill() {
        // head_limit = floor(10 * 0.6) = 6; both chunks fit in the head untouched.
        let mut b = BoundedOutput::new(10);
        b.push(b"abc");
        b.push(b"de");
        assert_eq!(b.render(), "abcde");
        assert_eq!(b.elided_bytes(), 0);
    }

    #[test]
    fn bounded_output_elides_middle_keeping_head_and_tail() {
        // cap 10 → head_limit 6, tail_limit 4.
        let mut b = BoundedOutput::new(10);
        b.push(b"0123456789ABCDE"); // 15 bytes
        assert_eq!(b.render(), "012345\n… [5 bytes elided] …\nBCDE");
        assert_eq!(b.elided_bytes(), 5);
    }

    #[test]
    fn bounded_output_accumulates_elision_across_pushes() {
        let mut b = BoundedOutput::new(10);
        b.push(b"012345678"); // fills head (6) + tail ("678")
        b.push(b"9ABCDEF"); // overflows the tail, dropping the older tail bytes
        assert_eq!(b.render(), "012345\n… [6 bytes elided] …\nCDEF");
        assert_eq!(b.elided_bytes(), 6);
    }

    #[test]
    fn bounded_output_counts_stream_lines_across_elision() {
        // cap 10 → head_limit 6, tail_limit 4.
        let mut b = BoundedOutput::new(10);
        assert_eq!(b.total_lines_seen(), 0);
        b.push(b"a\nb\n");
        assert_eq!(b.total_lines_seen(), 2);
        b.push(b"c");
        // A trailing partial line counts as one, matching `str::lines`.
        assert_eq!(b.total_lines_seen(), 3);
        b.push(b"ddddd");
        b.push(b"\n");
        assert!(b.elided_bytes() > 0);
        // "cddddd\n" completes the third line: the count spans the whole
        // stream even though the middle was elided from the retained bytes.
        assert_eq!(b.total_lines_seen(), 3);
    }

    // ---- test sandbox backends ----

    /// Passes the invocation through unchanged, recording the request + policy so
    /// tests can assert what `run_shell` handed the backend. Fills the environment
    /// from the request (or the current process env, so `bash` resolves on PATH).
    #[cfg(unix)]
    struct PassthroughSandbox {
        captured: CapturedExecRequest,
    }

    #[cfg(unix)]
    impl SandboxBackend for PassthroughSandbox {
        fn kind(&self) -> SandboxKind {
            SandboxKind::Process
        }
        fn is_available(&self) -> bool {
            true
        }
        fn transform(&self, req: &ExecRequest, policy: &SandboxPolicy) -> SpawnSpec {
            *self.captured.lock().unwrap() = Some((req.clone(), policy.clone()));
            let file = req.argv[0].clone();
            let args = req.argv[1..].to_vec();
            let env = req.env.clone().unwrap_or_else(ParentEnvSnapshot::capture);
            SpawnSpec {
                file,
                args,
                cwd: req.cwd.clone(),
                env,
            }
        }
    }

    /// Produces a spawn spec pointing at a nonexistent binary, to exercise the
    /// spawn-error path.
    #[cfg(unix)]
    struct FailingSandbox;

    #[cfg(unix)]
    impl SandboxBackend for FailingSandbox {
        fn kind(&self) -> SandboxKind {
            SandboxKind::Process
        }
        fn is_available(&self) -> bool {
            true
        }
        fn transform(&self, req: &ExecRequest, _policy: &SandboxPolicy) -> SpawnSpec {
            SpawnSpec {
                file: "/nonexistent/definitely-not-a-real-binary-xyz".into(),
                args: Vec::new(),
                cwd: req.cwd.clone(),
                env: ParentEnvSnapshot::capture(),
            }
        }
    }

    #[cfg(unix)]
    fn temp_dir() -> PathBuf {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let mut dir = std::env::temp_dir();
        let unique = format!(
            "ae-exec-{}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        dir.push(unique);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[cfg(unix)]
    fn passthrough() -> (CapturedExecRequest, PassthroughSandbox) {
        let captured = Arc::new(Mutex::new(None));
        let sb = PassthroughSandbox {
            captured: captured.clone(),
        };
        (captured, sb)
    }

    #[cfg(unix)]
    fn opts<'a>(
        command: &str,
        cwd: &str,
        sandbox: &'a dyn SandboxBackend,
        signal: AbortSignal,
    ) -> RunShellOptions<'a> {
        RunShellOptions {
            process_context: crate::runtime_process::test_runtime_process_context(),
            command: command.into(),
            cwd: cwd.into(),
            sandbox,
            signal,
            timeout_ms: 30_000,
            max_output_bytes: 1_000_000,
            env: None,
            network_allowed: None,
            managed_network: None,
            writable_roots: None,
            unconfined_writes: false,
            on_chunk: None,
        }
    }

    // ---- signal name mapping ----

    #[cfg(unix)]
    #[test]
    fn signal_name_maps_common_signals() {
        assert_eq!(signal_name(libc::SIGTERM), "SIGTERM");
        assert_eq!(signal_name(libc::SIGKILL), "SIGKILL");
        assert_eq!(signal_name(libc::SIGSYS), "SIGSYS");
        // An unmapped number falls through to a generic name.
        assert_eq!(signal_name(9999), "SIG9999");
    }

    // ---- run_shell (Unix, needs bash) ----

    #[cfg(unix)]
    #[tokio::test]
    async fn runs_a_command_and_captures_stdout() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (_cap, sb) = passthrough();
        let res = run_shell(opts("echo hello", &d, &sb, AbortSignal::new())).await;
        assert_eq!(res.output, "hello\n");
        assert_eq!(res.exit_code, Some(0));
        assert_eq!(res.signal, None);
        assert!(!res.timed_out);
        assert!(!res.aborted);
        assert_eq!(res.elided_bytes, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn propagates_a_nonzero_exit_code() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (_cap, sb) = passthrough();
        let res = run_shell(opts("exit 3", &d, &sb, AbortSignal::new())).await;
        assert_eq!(res.exit_code, Some(3));
        assert!(!res.timed_out);
        assert!(!res.aborted);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn caps_output_and_reports_elided_bytes() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (_cap, sb) = passthrough();
        let mut o = opts("printf 'a%.0s' $(seq 1 5000)", &d, &sb, AbortSignal::new());
        o.max_output_bytes = 100; // head_limit 60, tail_limit 40
        let res = run_shell(o).await;
        assert_eq!(res.exit_code, Some(0));
        assert_eq!(res.elided_bytes, 4900);
        assert!(res.output.contains("[4900 bytes elided]"));
        // Head + tail retained, middle collapsed: 60 + 40 = 100 'a's total.
        assert_eq!(
            res.output
                .as_utf16()
                .iter()
                .filter(|&&unit| unit == u16::from(b'a'))
                .count(),
            100
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn times_out_a_long_running_command() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (_cap, sb) = passthrough();
        let mut o = opts("sleep 5", &d, &sb, AbortSignal::new());
        o.timeout_ms = 150;
        let res = run_shell(o).await;
        assert!(res.timed_out);
        assert!(!res.aborted);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn aborts_when_the_signal_is_already_cancelled() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (_cap, sb) = passthrough();
        let signal = AbortSignal::new();
        signal.cancel();
        let res = run_shell(opts("sleep 5", &d, &sb, signal)).await;
        assert!(res.aborted);
        assert!(!res.timed_out);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn streams_chunks_through_the_callback() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (_cap, sb) = passthrough();
        let seen: Arc<Mutex<RuntimeString>> = Arc::new(Mutex::new(RuntimeString::default()));
        let sink = seen.clone();
        let mut o = opts("echo streamed", &d, &sb, AbortSignal::new());
        o.on_chunk = Some(Box::new(
            move |stream: OutputStream, chunk: &RuntimeString| {
                if stream == OutputStream::Stdout {
                    let mut seen = sink.lock().unwrap();
                    *seen = seen.concat(chunk);
                }
                Box::pin(async {})
            },
        ));
        let res = run_shell(o).await;
        assert_eq!(res.output, "streamed\n");
        assert!(seen.lock().unwrap().contains("streamed"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn replaces_the_environment_from_the_options() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (_cap, sb) = passthrough();
        let mut env = RuntimeEnv::new();
        // PATH is required for `bash` to resolve once the parent env is scrubbed.
        env.insert(
            "PATH".into(),
            std::env::var("PATH").unwrap_or_default().into(),
        );
        env.insert("FOO".into(), "bar".into());
        let mut o = opts("printf '%s' \"$FOO\"", &d, &sb, AbortSignal::new());
        o.env = Some(env);
        let res = run_shell(o).await;
        assert_eq!(res.output, "bar");
        assert_eq!(res.exit_code, Some(0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reports_a_spawn_error() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let sb = FailingSandbox;
        let res = run_shell(opts("whatever", &d, &sb, AbortSignal::new())).await;
        assert!(res.output.contains("[spawn error]"));
        assert_eq!(res.exit_code, None);
        assert_eq!(res.signal, None);
        assert!(!res.timed_out);
        assert!(!res.aborted);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn defaults_the_policy_writable_root_to_cwd_and_no_network() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (captured, sb) = passthrough();
        let _ = run_shell(opts("true", &d, &sb, AbortSignal::new())).await;
        let (req, policy) = captured.lock().unwrap().clone().unwrap();
        assert_eq!(policy.writable_roots, vec![RuntimeString::from(d.clone())]);
        assert!(!policy.network_allowed);
        // The invocation is the platform shell wrapping the command.
        assert_eq!(
            req.argv,
            vec![
                RuntimeString::from("bash"),
                RuntimeString::from("-c"),
                RuntimeString::from("true"),
            ]
        );
        assert_eq!(req.cwd, RuntimePath::from(d));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn forwards_provided_writable_roots_and_network_flag() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let (captured, sb) = passthrough();
        let mut o = opts("true", &d, &sb, AbortSignal::new());
        o.writable_roots = Some(vec!["/x".into(), "/y".into()]);
        o.network_allowed = Some(true);
        let _ = run_shell(o).await;
        let (_req, policy) = captured.lock().unwrap().clone().unwrap();
        assert_eq!(
            policy.writable_roots,
            vec![RuntimeString::from("/x"), RuntimeString::from("/y")]
        );
        assert!(policy.network_allowed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    struct KillPidOnDrop(libc::pid_t);

    #[cfg(unix)]
    impl Drop for KillPidOnDrop {
        fn drop(&mut self) {
            if self.0 > 1 {
                unsafe {
                    let _ = libc::kill(self.0, libc::SIGKILL);
                }
            }
        }
    }

    #[cfg(unix)]
    fn pid_is_alive(pid: libc::pid_t) -> bool {
        if pid <= 1 {
            return false;
        }
        let rc = unsafe { libc::kill(pid, 0) };
        if rc == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }

    #[cfg(unix)]
    async fn wait_for_pid_exit(pid: libc::pid_t, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if !pid_is_alive(pid) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        !pid_is_alive(pid)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reaps_same_process_group_descendants_when_foreground_command_exits_zero() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let pid_file = dir.join("descendant.pid");
        let cmd = format!(
            "(sleep 30 </dev/null >/dev/null 2>&1 & echo $! > '{}') && exit 0",
            pid_file.display()
        );
        let (_cap, sb) = passthrough();
        let res = run_shell(opts(&cmd, &d, &sb, AbortSignal::new())).await;
        assert_eq!(res.exit_code, Some(0));
        assert!(!res.timed_out);

        let spawned_pid: libc::pid_t = std::fs::read_to_string(&pid_file)
            .expect("pid file written")
            .trim()
            .parse()
            .expect("valid pid");
        let _guard = KillPidOnDrop(spawned_pid);
        assert!(
            wait_for_pid_exit(spawned_pid, Duration::from_secs(2)).await,
            "same-group descendant {spawned_pid} should be reaped when foreground command exits"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reaps_same_process_group_descendant_tree_when_foreground_command_crashes_nonzero() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let child_pid_file = dir.join("child.pid");
        let helper_pid_file = dir.join("helper.pid");
        let cmd = format!(
            "bash -c 'sleep 30 </dev/null >/dev/null 2>&1 & echo $! > \"{}\"; exec sleep 30' </dev/null >/dev/null 2>&1 & \
             child=$!; echo \"$child\" > '{}'; \
             while [ ! -s '{}' ]; do sleep 0.01; done; \
             exit 1",
            helper_pid_file.display(),
            child_pid_file.display(),
            helper_pid_file.display()
        );
        let (_cap, sb) = passthrough();
        let res = run_shell(opts(&cmd, &d, &sb, AbortSignal::new())).await;
        assert_eq!(res.exit_code, Some(1));
        assert!(!res.timed_out);

        let child_pid: libc::pid_t = std::fs::read_to_string(&child_pid_file)
            .expect("child pid written")
            .trim()
            .parse()
            .expect("valid child pid");
        let helper_pid: libc::pid_t = std::fs::read_to_string(&helper_pid_file)
            .expect("helper pid written")
            .trim()
            .parse()
            .expect("valid helper pid");
        let _g1 = KillPidOnDrop(child_pid);
        let _g2 = KillPidOnDrop(helper_pid);
        assert!(
            wait_for_pid_exit(child_pid, Duration::from_secs(2)).await,
            "same-group child {child_pid} should be reaped after nonzero crash"
        );
        assert!(
            wait_for_pid_exit(helper_pid, Duration::from_secs(2)).await,
            "same-group nested helper {helper_pid} should be reaped after nonzero crash"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn does_not_hang_when_same_group_descendant_holds_inherited_stdio_open() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let pid_file = dir.join("holder.pid");
        let cmd = format!(
            "sleep 30 & echo $! > '{}'; printf 'leader-finished\\n'; exit 0",
            pid_file.display()
        );
        let (_cap, sb) = passthrough();
        let mut o = opts(&cmd, &d, &sb, AbortSignal::new());
        o.timeout_ms = 10_000;
        let started = Instant::now();
        let res = run_shell(o).await;
        let elapsed = started.elapsed();

        assert_eq!(res.output, "leader-finished\n");
        assert_eq!(res.exit_code, Some(0));
        assert!(!res.timed_out);
        assert!(
            elapsed < Duration::from_secs(3),
            "foreground command took {elapsed:?} instead of draining promptly after leader exit"
        );

        let holder_pid: libc::pid_t = std::fs::read_to_string(&pid_file)
            .expect("holder pid written")
            .trim()
            .parse()
            .expect("valid holder pid");
        let _guard = KillPidOnDrop(holder_pid);
        assert!(
            wait_for_pid_exit(holder_pid, Duration::from_secs(2)).await,
            "stdio-holding descendant {holder_pid} should be terminated"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn preserves_explicitly_detached_new_session_daemon_without_negative_impact() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let cmd = "perl -MPOSIX=setsid -e 'defined(my $p = fork) or die; if ($p == 0) { setsid() or die; open STDIN, \"</dev/null\"; open STDOUT, \">/dev/null\"; open STDERR, \">/dev/null\"; exec \"sleep\", \"30\"; } print \"$p\\n\";'";
        let (_cap, sb) = passthrough();
        let res = run_shell(opts(cmd, &d, &sb, AbortSignal::new())).await;
        assert_eq!(res.exit_code, Some(0));
        assert!(!res.timed_out);

        let daemon_pid: libc::pid_t = String::from_utf8_lossy(&res.output.to_node_utf8())
            .trim()
            .parse()
            .expect("detached daemon pid printed");
        let _guard = KillPidOnDrop(daemon_pid);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            pid_is_alive(daemon_pid),
            "explicitly setsid-detached daemon {daemon_pid} must remain alive after foreground command exits"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn returns_promptly_and_preserves_detached_new_session_daemon_with_inherited_stdio() {
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let pid_file = dir.join("detached-stdio.pid");
        let cmd = format!(
            "perl -MPOSIX=setsid -e 'defined(my $p = fork) or die; if ($p == 0) {{ setsid() or die; exec \"sleep\", \"30\"; }} open my $fh, \">\", $ARGV[0] or die; print $fh \"$p\\n\"; close $fh;' '{}' && printf 'detached-started\\n'",
            pid_file.display()
        );
        let (_cap, sb) = passthrough();
        let mut o = opts(&cmd, &d, &sb, AbortSignal::new());
        o.timeout_ms = 10_000;
        let started = Instant::now();
        let res = run_shell(o).await;
        let elapsed = started.elapsed();

        assert_eq!(res.output, "detached-started\n");
        assert_eq!(res.exit_code, Some(0));
        assert!(!res.timed_out);
        assert!(
            elapsed < Duration::from_secs(3),
            "foreground command hung {elapsed:?} on inherited stdio of detached daemon"
        );

        let daemon_pid: libc::pid_t = std::fs::read_to_string(&pid_file)
            .expect("detached pid written")
            .trim()
            .parse()
            .expect("valid detached pid");
        let _guard = KillPidOnDrop(daemon_pid);
        assert!(
            pid_is_alive(daemon_pid),
            "explicitly setsid-detached daemon {daemon_pid} must stay alive even if stdio was inherited"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn reaps_real_headless_browser_and_helpers_when_automation_script_crashes() {
        let chrome =
            std::path::Path::new("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome");
        if !chrome.exists() {
            return;
        }
        let dir = temp_dir();
        let d = dir.to_string_lossy().into_owned();
        let profile_dir = dir.join("headless-chrome-prof");
        std::fs::create_dir_all(&profile_dir).unwrap();
        let port_file = profile_dir.join("DevToolsActivePort");
        let pid_file = dir.join("chrome.pid");

        let cmd = format!(
            "'{}' --headless=new --no-first-run --no-default-browser-check \
             --password-store=basic --use-mock-keychain \
             --remote-debugging-port=0 --user-data-dir='{}' about:blank </dev/null >/dev/null 2>&1 & \
             cpid=$!; echo \"$cpid\" > '{}'; \
             deadline=$((SECONDS + 10)); \
             while [ ! -s '{}' ] && [ $SECONDS -lt $deadline ]; do sleep 0.05; done; \
             exit 1",
            chrome.display(),
            profile_dir.display(),
            pid_file.display(),
            port_file.display(),
        );
        let (_cap, sb) = passthrough();
        let res = run_shell(opts(&cmd, &d, &sb, AbortSignal::new())).await;
        assert_eq!(res.exit_code, Some(1));
        assert!(!res.timed_out);
        assert!(
            port_file.exists(),
            "headless browser should have finished booting DevToolsActivePort before script crash"
        );

        let chrome_pid: libc::pid_t = std::fs::read_to_string(&pid_file)
            .expect("chrome pid written")
            .trim()
            .parse()
            .expect("valid chrome pid");
        let _guard = KillPidOnDrop(chrome_pid);
        assert!(
            wait_for_pid_exit(chrome_pid, Duration::from_secs(3)).await,
            "headless browser main process {chrome_pid} should be reaped on script crash"
        );

        let marker = profile_dir.to_string_lossy().into_owned();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut remaining = String::new();
        while Instant::now() < deadline {
            let ps_out = std::process::Command::new("ps")
                .args(["-ax", "-o", "pid=,command="])
                .output()
                .expect("ps output");
            let text = String::from_utf8_lossy(&ps_out.stdout);
            let matched: Vec<&str> = text.lines().filter(|line| line.contains(&marker)).collect();
            if matched.is_empty() {
                remaining.clear();
                break;
            }
            remaining = matched.join("\n");
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        assert!(
            remaining.is_empty(),
            "all headless browser helper/crashpad processes should exit after foreground crash, left:\n{remaining}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
