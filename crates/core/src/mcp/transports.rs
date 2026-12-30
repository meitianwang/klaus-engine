//! Hand-rolled MCP transports over JSON-RPC 2.0.
//!
//! There is no MCP client library here, so this module implements the wire
//! transports directly:
//!  - [`StdioTransport`] spawns a child process and exchanges newline-delimited
//!    JSON-RPC over its stdin/stdout (one JSON object per line, UTF-8),
//!  - [`SseTransport`] speaks the legacy HTTP + Server-Sent-Events protocol (a
//!    GET event stream plus a POST message channel),
//!  - [`HttpTransport`] speaks the streamable HTTP protocol (POST a request, read
//!    the reply as JSON or an SSE stream; honor a returned session id),
//!  - [`InMemoryTransport`] links two peers over a channel pair (for tests and the
//!    in-process server variant).
//!
//! Every transport delivers inbound traffic as [`TransportEvent`]s on a channel
//! the caller supplies to [`Transport::start`], so a [`crate::mcp::client::Client`]
//! can pump them uniformly regardless of the wire.

use crate::mcp::oauth::{
    auth, AuthOptions, AuthResult, McpFetch, OAuthClientProvider, OAuthTokens,
};
use crate::runtime_process::{
    RuntimeChildStdin, RuntimeEnv, RuntimeProcessContext, RuntimeProcessController, RuntimeSignal,
    SignalDelivery, SpawnedRuntimeProcess,
};
use crate::runtime_values::{
    runtime_json, NodeBufferUtf8, RuntimeJson, RuntimeObject, RuntimeString, WhatwgUtf8,
};
use crate::types::abort::AbortSignal;
use async_trait::async_trait;
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::sync::Mutex as AsyncMutex;

const HTTP_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
const HTTP_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const MAX_SHARED_HTTP_CLIENTS: usize = 16;

const HTTP_CLIENT_PROXY_ENV_VARS: [&str; 8] = [
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
];

const HTTP_CLIENT_CA_ENV_VARS: [&str; 4] = [
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
];

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CaEnvStamp {
    value: Option<std::ffi::OsString>,
    meta: Option<(u64, u128)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SharedHttpClientKey {
    connect_timeout_ms: u64,
    request_timeout_ms: Option<u64>,
    proxy_env: Vec<Option<std::ffi::OsString>>,
    ca_env: Vec<CaEnvStamp>,
}

impl SharedHttpClientKey {
    fn capture(
        connect_timeout: std::time::Duration,
        request_timeout: Option<std::time::Duration>,
    ) -> Self {
        let proxy_env = HTTP_CLIENT_PROXY_ENV_VARS
            .iter()
            .map(std::env::var_os)
            .collect();
        let ca_env = HTTP_CLIENT_CA_ENV_VARS
            .iter()
            .map(|name| {
                let value = std::env::var_os(name);
                let meta = value.as_ref().and_then(|path| {
                    let meta = std::fs::metadata(path).ok()?;
                    let mtime = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map(|d| d.as_nanos())
                        .unwrap_or(0);
                    Some((meta.len(), mtime))
                });
                CaEnvStamp { value, meta }
            })
            .collect();
        Self {
            connect_timeout_ms: connect_timeout.as_millis().min(u64::MAX as u128) as u64,
            request_timeout_ms: request_timeout.map(|d| d.as_millis().min(u64::MAX as u128) as u64),
            proxy_env,
            ca_env,
        }
    }
}

struct SharedHttpClientPool {
    entries: HashMap<SharedHttpClientKey, (u64, Arc<std::sync::OnceLock<reqwest::Client>>)>,
    tick: u64,
}

impl SharedHttpClientPool {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            tick: 0,
        }
    }

    fn slot_for(&mut self, key: SharedHttpClientKey) -> Arc<std::sync::OnceLock<reqwest::Client>> {
        self.tick = self.tick.wrapping_add(1);
        let now = self.tick;
        if let Some((last_used, slot)) = self.entries.get_mut(&key) {
            *last_used = now;
            return Arc::clone(slot);
        }
        if self.entries.len() >= MAX_SHARED_HTTP_CLIENTS {
            if let Some(evict_key) = self
                .entries
                .iter()
                .min_by_key(|(_, (used, _))| *used)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&evict_key);
            }
        }
        let slot = Arc::new(std::sync::OnceLock::new());
        self.entries.insert(key, (now, Arc::clone(&slot)));
        slot
    }
}

static SHARED_HTTP_CLIENT_POOL: std::sync::OnceLock<Mutex<SharedHttpClientPool>> =
    std::sync::OnceLock::new();

#[cfg(test)]
static SHARED_HTTP_CLIENT_BUILDS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
pub(crate) fn shared_http_client_build_count() -> usize {
    SHARED_HTTP_CLIENT_BUILDS.load(Ordering::SeqCst)
}

/// Reuse a process-scoped `reqwest::Client` across MCP HTTP/SSE/OAuth transports
/// that share identical timeout, proxy, and CA environment configuration. This
/// avoids repeatedly reloading the OS root certificate store on every connection
/// while preserving proxy and CA isolation when configuration changes.
pub(crate) fn shared_http_client(
    connect_timeout: std::time::Duration,
    request_timeout: Option<std::time::Duration>,
) -> reqwest::Client {
    let key = SharedHttpClientKey::capture(connect_timeout, request_timeout);
    let pool = SHARED_HTTP_CLIENT_POOL.get_or_init(|| Mutex::new(SharedHttpClientPool::new()));
    let slot = pool
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .slot_for(key);
    slot.get_or_init(|| {
        #[cfg(test)]
        SHARED_HTTP_CLIENT_BUILDS.fetch_add(1, Ordering::SeqCst);
        let mut builder = reqwest::Client::builder().connect_timeout(connect_timeout);
        if let Some(timeout) = request_timeout {
            builder = builder.timeout(timeout);
        }
        builder.build().unwrap_or_else(|_| reqwest::Client::new())
    })
    .clone()
}

fn build_remote_http_client() -> reqwest::Client {
    shared_http_client(HTTP_CONNECT_TIMEOUT, None)
}

/// Grace period between the polite termination signal and the forced kill of
/// an MCP server's process group.
const MCP_PROCESS_TERM_GRACE_PERIOD: std::time::Duration = std::time::Duration::from_secs(2);
/// Bound on waiting for an MCP server to exit after its streams close before
/// the transport falls back to a hard kill.
const MCP_TRANSPORT_CLOSE_WAIT: std::time::Duration = std::time::Duration::from_secs(3);
/// Time queued stderr lines get to arrive after the reader is stopped, even
/// when a spawned descendant still holds the pipe open.
const MCP_STDERR_DRAIN_GRACE_PERIOD: std::time::Duration = std::time::Duration::from_millis(250);
/// Upper bound on a single newline-delimited JSON-RPC frame read from an MCP
/// server's stdout. Generous enough for large tool responses (e.g. encoded
/// attachments) while protecting against unbounded memory growth.
pub(crate) const MCP_STDIO_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Upper bound on bytes drained past `MCP_STDIO_MAX_FRAME_BYTES` while seeking
/// the next newline on stdout before closing a runaway stream.
const MCP_STDIO_MAX_DISCARD_BYTES: usize = 256 * 1024 * 1024;
/// Upper bound on a single diagnostic line buffered from an MCP server's stderr.
pub(crate) const MCP_STDIO_MAX_STDERR_LINE_BYTES: usize = 64 * 1024;
/// Capacity threshold above which a reusable line buffer releases excess memory.
const MCP_STDIO_BUFFER_SHRINK_THRESHOLD: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq)]
enum BoundedLineOutcome {
    Line(Vec<u8>),
    Oversized { prefix: Vec<u8>, total_bytes: usize },
    OversizedDrainLimitExceeded { total_bytes: usize },
    Eof,
}

/// Cancel-safe bounded newline-delimited reader state.
///
/// Keeping all accumulator and discard state on the struct ensures dropping
/// `next_line` inside `tokio::select!` never loses buffered bytes or corrupts
/// frame boundaries.
struct BoundedLineState {
    buf: Vec<u8>,
    max_bytes: usize,
    max_discard_bytes: Option<usize>,
    retain_prefix: bool,
    discarding: bool,
    total_bytes: usize,
    discarded_bytes: usize,
}

impl BoundedLineState {
    fn new(max_bytes: usize, max_discard_bytes: Option<usize>, retain_prefix: bool) -> Self {
        Self {
            buf: Vec::new(),
            max_bytes,
            max_discard_bytes,
            retain_prefix,
            discarding: false,
            total_bytes: 0,
            discarded_bytes: 0,
        }
    }

    fn reset_line(&mut self) {
        if self.buf.capacity() > MCP_STDIO_BUFFER_SHRINK_THRESHOLD {
            self.buf = Vec::new();
        } else {
            self.buf.clear();
        }
        self.discarding = false;
        self.total_bytes = 0;
        self.discarded_bytes = 0;
    }

    async fn next_line<R: tokio::io::AsyncBufRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> std::io::Result<BoundedLineOutcome> {
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                if self.discarding {
                    let prefix = std::mem::take(&mut self.buf);
                    let total_bytes = self.total_bytes;
                    self.reset_line();
                    return Ok(BoundedLineOutcome::Oversized {
                        prefix,
                        total_bytes,
                    });
                }
                if self.buf.is_empty() {
                    return Ok(BoundedLineOutcome::Eof);
                }
                let line = std::mem::take(&mut self.buf);
                self.reset_line();
                return Ok(BoundedLineOutcome::Line(line));
            }

            let newline_pos = available.iter().position(|&b| b == b'\n');
            let (chunk, found_newline, consume_len) = match newline_pos {
                Some(pos) => (&available[..pos], true, pos + 1),
                None => (available, false, available.len()),
            };

            if self.discarding {
                self.total_bytes = self.total_bytes.saturating_add(chunk.len());
                self.discarded_bytes = self.discarded_bytes.saturating_add(chunk.len());
                reader.consume(consume_len);
                if found_newline {
                    let prefix = std::mem::take(&mut self.buf);
                    let total_bytes = self.total_bytes;
                    self.reset_line();
                    return Ok(BoundedLineOutcome::Oversized {
                        prefix,
                        total_bytes,
                    });
                }
                if self
                    .max_discard_bytes
                    .is_some_and(|cap| self.discarded_bytes > cap)
                {
                    let total_bytes = self.total_bytes;
                    self.reset_line();
                    return Ok(BoundedLineOutcome::OversizedDrainLimitExceeded { total_bytes });
                }
                continue;
            }

            let new_total = self.total_bytes.saturating_add(chunk.len());
            if new_total > self.max_bytes {
                if self.retain_prefix {
                    let remaining_keep = self.max_bytes.saturating_sub(self.buf.len());
                    let keep_len = remaining_keep.min(chunk.len());
                    self.buf.extend_from_slice(&chunk[..keep_len]);
                } else if self.buf.capacity() > MCP_STDIO_BUFFER_SHRINK_THRESHOLD {
                    self.buf = Vec::new();
                } else {
                    self.buf.clear();
                }
                self.total_bytes = new_total;
                self.discarded_bytes = self.total_bytes.saturating_sub(self.max_bytes);
                reader.consume(consume_len);

                if found_newline {
                    let prefix = std::mem::take(&mut self.buf);
                    let total_bytes = self.total_bytes;
                    self.reset_line();
                    return Ok(BoundedLineOutcome::Oversized {
                        prefix,
                        total_bytes,
                    });
                }
                self.discarding = true;
                if self
                    .max_discard_bytes
                    .is_some_and(|cap| self.discarded_bytes > cap)
                {
                    let total_bytes = self.total_bytes;
                    self.reset_line();
                    return Ok(BoundedLineOutcome::OversizedDrainLimitExceeded { total_bytes });
                }
                continue;
            }

            self.buf.extend_from_slice(chunk);
            self.total_bytes = new_total;
            reader.consume(consume_len);
            if found_newline {
                let line = std::mem::take(&mut self.buf);
                self.reset_line();
                return Ok(BoundedLineOutcome::Line(line));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// A transport or protocol failure. `code` carries an HTTP status or JSON-RPC
/// error code when one is available, which the connect path uses to tell a
/// 401/403 ("needs auth") apart from a hard failure. `aborted` marks a
/// cooperative cancellation (the caller's abort signal fired).
#[derive(Debug, Clone)]
pub struct McpError {
    pub message: RuntimeString,
    pub code: Option<i64>,
    /// Transport status is separate from the server-controlled JSON-RPC code.
    pub http_status: Option<u16>,
    pub aborted: bool,
}

impl McpError {
    pub fn new(message: impl Into<RuntimeString>) -> Self {
        McpError {
            message: message.into(),
            code: None,
            http_status: None,
            aborted: false,
        }
    }

    pub fn with_code(message: impl Into<RuntimeString>, code: i64) -> Self {
        McpError {
            message: message.into(),
            code: Some(code),
            http_status: None,
            aborted: false,
        }
    }

    pub fn aborted() -> Self {
        McpError {
            message: "The operation was aborted".into(),
            code: None,
            http_status: None,
            aborted: true,
        }
    }
}

impl std::fmt::Display for McpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.message)
    }
}

impl std::error::Error for McpError {}

pub type McpResult<T> = Result<T, McpError>;

// ---------------------------------------------------------------------------
// JSON-RPC framing (pure, testable)
// ---------------------------------------------------------------------------

/// Serialize one JSON-RPC message to a single newline-terminated line. This is
/// the stdio framing: one JSON object per line, no embedded newlines (JSON
/// serialization never emits a raw newline inside a string).
pub fn encode_ndjson(message: &RuntimeJson) -> RuntimeString {
    runtime_json::stringify(message).concat(&RuntimeString::from("\n"))
}

/// Parse one newline-delimited JSON-RPC line into a message value. Surrounding
/// whitespace (including a trailing `\r`) is trimmed first.
pub fn decode_ndjson(line: &RuntimeString) -> Result<RuntimeJson, runtime_json::RuntimeJsonError> {
    runtime_json::parse(line)
}

/// One decoded Server-Sent-Events block: its `event` type (default `message`
/// when absent) and the concatenated `data` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    pub event: Option<RuntimeString>,
    pub data: RuntimeString,
    pub id: Option<RuntimeString>,
}

/// Parse a single SSE event block (the text between two blank lines). Multiple
/// `data:` lines are joined with `\n`; a single leading space after the colon is
/// stripped; lines beginning with `:` are comments and ignored.
pub fn parse_sse_event(block: &RuntimeString) -> SseEvent {
    let mut event = None;
    let mut id = None;
    let mut data_lines = Vec::new();
    for raw in block.as_utf16().split(|unit| *unit == u16::from(b'\n')) {
        let line = raw.strip_suffix(&[u16::from(b'\r')]).unwrap_or(raw);
        if line.is_empty() || line.first() == Some(&u16::from(b':')) {
            continue;
        }
        let (field, value) = match line.iter().position(|unit| *unit == u16::from(b':')) {
            Some(index) => {
                let value = &line[index + 1..];
                (
                    &line[..index],
                    value.strip_prefix(&[u16::from(b' ')]).unwrap_or(value),
                )
            }
            None => (line, &[][..]),
        };
        if field == "event".encode_utf16().collect::<Vec<_>>() {
            event = Some(RuntimeString::from_utf16(value.to_vec()));
        } else if field == "data".encode_utf16().collect::<Vec<_>>() {
            data_lines.push(RuntimeString::from_utf16(value.to_vec()));
        } else if field == "id".encode_utf16().collect::<Vec<_>>() {
            id = Some(RuntimeString::from_utf16(value.to_vec()));
        }
    }
    let data = join_runtime_strings(&data_lines, "\n");
    SseEvent { event, data, id }
}

/// Incremental SSE decoder: feed raw response chunks, receive complete events.
/// Event boundaries are blank lines (`\n\n`); `\r\n` is normalized to `\n`.
pub struct SseDecoder {
    buf: Vec<u16>,
    scan_offset: usize,
    utf8: WhatwgUtf8,
}

impl Default for SseDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl SseDecoder {
    pub fn new() -> Self {
        SseDecoder {
            buf: Vec::new(),
            scan_offset: 0,
            utf8: WhatwgUtf8::new(),
        }
    }

    /// Append a chunk of decoded text and return any events it completed.
    pub fn push(&mut self, chunk: &RuntimeString) -> Vec<SseEvent> {
        if chunk.is_empty() {
            return Vec::new();
        }
        let mut search_from = self.scan_offset.saturating_sub(2);
        let units = chunk.as_utf16();
        let mut index = 0;
        if let Some(last) = self.buf.last_mut() {
            if *last == u16::from(b'\r') && units.first() == Some(&u16::from(b'\n')) {
                *last = u16::from(b'\n');
                index = 1;
            }
        }
        while index < units.len() {
            if units[index] == u16::from(b'\r') && units.get(index + 1) == Some(&u16::from(b'\n')) {
                self.buf.push(u16::from(b'\n'));
                index += 2;
            } else {
                self.buf.push(units[index]);
                index += 1;
            }
        }
        let mut events = Vec::new();
        let mut event_start = 0;
        while let Some(rel) = self.buf[search_from..]
            .windows(2)
            .position(|window| window == [u16::from(b'\n'), u16::from(b'\n')])
        {
            let delim = search_from + rel;
            if delim > event_start {
                let block = RuntimeString::from_utf16(self.buf[event_start..delim].to_vec());
                events.push(parse_sse_event(&block));
            }
            event_start = delim + 2;
            search_from = event_start;
        }
        if event_start > 0 {
            self.buf.drain(..event_start);
        }
        self.scan_offset = self.buf.len();
        events
    }

    /// Decode one HTTP body chunk with the WHATWG UTF-8 state machine before
    /// applying SSE framing.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        let decoded = self.utf8.feed(chunk);
        self.push(&decoded)
    }

    pub fn finish(&mut self) -> Vec<SseEvent> {
        let decoded = std::mem::take(&mut self.utf8).finish();
        self.push(&decoded)
    }
}

fn join_runtime_strings(values: &[RuntimeString], separator: &str) -> RuntimeString {
    let Some(mut output) = values.first().cloned() else {
        return RuntimeString::default();
    };
    let separator = RuntimeString::from(separator);
    for value in &values[1..] {
        output = output.concat(&separator).concat(value);
    }
    output
}

fn whatwg_decode_complete(bytes: &[u8]) -> RuntimeString {
    let mut decoder = WhatwgUtf8::new();
    decoder.feed(bytes).concat(&decoder.finish())
}

/// URL parsing consumes Web-IDL `USVString`; this is the semantic HTTP URL
/// terminal, not a general runtime-string projection.
fn url_terminal_input(value: &RuntimeString) -> String {
    let value = trim_ecmascript(value);
    value
        .code_points()
        .map(|point| char::from_u32(point).unwrap_or(char::REPLACEMENT_CHARACTER))
        .collect()
}

fn trim_ecmascript(value: &RuntimeString) -> RuntimeString {
    let is_whitespace = |unit: u16| {
        matches!(
            unit,
            0x0009..=0x000d
                | 0x0020
                | 0x00a0
                | 0x1680
                | 0x2000..=0x200a
                | 0x2028
                | 0x2029
                | 0x202f
                | 0x205f
                | 0x3000
                | 0xfeff
        )
    };
    let units = value.as_utf16();
    let start = units
        .iter()
        .position(|unit| !is_whitespace(*unit))
        .unwrap_or(units.len());
    let end = units
        .iter()
        .rposition(|unit| !is_whitespace(*unit))
        .map_or(start, |index| index + 1);
    value.slice_utf16(start..end)
}

// ---------------------------------------------------------------------------
// Transport trait
// ---------------------------------------------------------------------------

/// One inbound transport event delivered to the pump.
#[derive(Debug)]
pub enum TransportEvent {
    /// A decoded JSON-RPC message (request, response, or notification).
    Message(RuntimeJson),
    /// A transport-level error (surfaced but non-fatal to the pump).
    Error(McpError),
    /// The transport closed; the pump fails any in-flight requests.
    Close,
}

/// A send failure and whether the request is known not to have executed.
#[derive(Debug, Clone)]
pub struct TransportSendError {
    pub error: McpError,
    pub recoverable_session_loss: bool,
}

impl From<McpError> for TransportSendError {
    fn from(error: McpError) -> Self {
        Self {
            error,
            recoverable_session_loss: false,
        }
    }
}

/// The transport seam a [`crate::mcp::client::Client`] talks to. Object-safe so a
/// client can hold `Arc<dyn Transport>` regardless of the concrete wire.
///
/// `start` is single-use: inbound traffic is delivered on `sink` until the
/// transport closes. Calling `start` twice returns an error.
#[async_trait]
pub trait Transport: Send + Sync {
    /// Begin the transport; deliver inbound events on `sink`.
    async fn start(&self, sink: mpsc::UnboundedSender<TransportEvent>) -> McpResult<()>;
    /// Send one JSON-RPC message.
    async fn send(&self, message: RuntimeJson) -> McpResult<()>;
    /// Send a frame with per-call failure classification.
    async fn send_classified(&self, message: RuntimeJson) -> Result<(), TransportSendError> {
        self.send(message).await.map_err(TransportSendError::from)
    }

    /// Send a frame with optional per-request transport headers (HTTP only).
    async fn send_classified_with_headers(
        &self,
        message: RuntimeJson,
        _extra_headers: Option<&HashMap<String, String>>,
    ) -> Result<(), TransportSendError> {
        self.send_classified(message).await
    }

    /// Whether this transport speaks HTTP POST requests (supports `Mcp-*` headers).
    fn is_http_transport(&self) -> bool {
        false
    }

    /// Whether this transport supports the stateless `2026-07-28` protocol revision.
    fn supports_stateless_protocol(&self) -> bool {
        true
    }

    /// Switch this transport into or out of stateless `2026-07-28` mode.
    fn set_stateless_mode(&self, _stateless: bool) {}

    /// Cancel an in-flight streaming request by JSON-RPC request id without sending
    /// a protocol notification.
    fn cancel_request(&self, _request_id: i64) {}

    /// Close the transport and release its resources. Idempotent.
    async fn close(&self) -> McpResult<()>;
    /// The session id the server assigned (streamable HTTP), if any.
    fn session_id(&self) -> Option<String> {
        None
    }
    /// Whether this transport can complete an interactive OAuth code exchange.
    fn supports_finish_auth(&self) -> bool {
        false
    }
    /// Replace the bearer used by subsequent remote requests without resetting
    /// the MCP transport/session. Non-HTTP transports return `false`.
    fn replace_bearer_token(&self, _access_token: String) -> bool {
        false
    }
    /// Exchange an authorization `code` for tokens on this transport.
    async fn finish_auth(&self, _code: String) -> McpResult<()> {
        Err(McpError::new(
            "finishAuth is not supported by this transport",
        ))
    }
}

// ---------------------------------------------------------------------------
// OAuth-aware remote transport
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum RemoteTransportKind {
    Http,
    Sse,
}

/// Wraps a remote transport with the existing MCP OAuth state machine.
///
/// A 401 drives discovery, dynamic registration, PKCE, refresh, and either
/// an interactive redirect or an authenticated retry. Interactive code exchange
/// happens on this same wrapper so its in-memory PKCE verifier is retained; the
/// caller then creates a fresh transport which reads the persisted token bundle.
pub struct OAuthTransport {
    kind: RemoteTransportKind,
    server_url: String,
    configured_headers: HashMap<String, String>,
    provider: Arc<dyn OAuthClientProvider>,
    fetch: Option<Arc<dyn McpFetch>>,
    inner: AsyncMutex<Option<Arc<dyn Transport>>>,
    current_inner: Mutex<Option<Arc<dyn Transport>>>,
    stateless: AtomicBool,
    sink: Mutex<Option<mpsc::UnboundedSender<TransportEvent>>>,
    started: AtomicBool,
    auth_lock: AsyncMutex<OAuthSession>,
}

impl OAuthTransport {
    pub fn http(
        server_url: String,
        configured_headers: HashMap<String, String>,
        provider: Arc<dyn OAuthClientProvider>,
        fetch: Option<Arc<dyn McpFetch>>,
    ) -> Self {
        Self::new(
            RemoteTransportKind::Http,
            server_url,
            configured_headers,
            provider,
            fetch,
        )
    }

    pub fn sse(
        server_url: String,
        configured_headers: HashMap<String, String>,
        provider: Arc<dyn OAuthClientProvider>,
        fetch: Option<Arc<dyn McpFetch>>,
    ) -> Self {
        Self::new(
            RemoteTransportKind::Sse,
            server_url,
            configured_headers,
            provider,
            fetch,
        )
    }

    fn new(
        kind: RemoteTransportKind,
        server_url: String,
        configured_headers: HashMap<String, String>,
        provider: Arc<dyn OAuthClientProvider>,
        fetch: Option<Arc<dyn McpFetch>>,
    ) -> Self {
        Self {
            kind,
            server_url,
            configured_headers,
            provider,
            fetch,
            inner: AsyncMutex::new(None),
            current_inner: Mutex::new(None),
            stateless: AtomicBool::new(false),
            sink: Mutex::new(None),
            started: AtomicBool::new(false),
            auth_lock: AsyncMutex::new(OAuthSession::default()),
        }
    }

    async fn build_inner(&self) -> McpResult<Arc<dyn Transport>> {
        let mut headers = self.configured_headers.clone();
        let tokens =
            self.provider.tokens().await.map_err(|error| {
                McpError::new(format!("MCP OAuth credential read failed: {error}"))
            })?;
        if let Some(OAuthTokens { access_token, .. }) = tokens {
            let header = runtime_oauth_access_token_to_header_host(&access_token)?;
            self.auth_lock.lock().await.bearer = Some(access_token);
            replace_bearer_header(&mut headers, &header);
        }
        let transport: Arc<dyn Transport> = match self.kind {
            RemoteTransportKind::Http => {
                Arc::new(HttpTransport::new(self.server_url.clone(), headers))
            }
            RemoteTransportKind::Sse => {
                Arc::new(SseTransport::new(self.server_url.clone(), headers))
            }
        };
        if self.stateless.load(Ordering::SeqCst) {
            transport.set_stateless_mode(true);
        }
        Ok(transport)
    }

    async fn install_fresh_inner(
        &self,
        sink: mpsc::UnboundedSender<TransportEvent>,
    ) -> McpResult<Arc<dyn Transport>> {
        let transport = self.build_inner().await?;
        transport.start(sink).await?;
        *self.current_inner.lock().unwrap() = Some(transport.clone());
        *self.inner.lock().await = Some(transport.clone());
        Ok(transport)
    }

    async fn authenticate_after_unauthorized(&self) -> McpResult<AuthResult> {
        auth(
            self.provider.as_ref(),
            AuthOptions {
                server_url: self.server_url.clone(),
                fetch: self.fetch.clone(),
                ..Default::default()
            },
        )
        .await
        .map_err(|error| McpError::new(format!("MCP OAuth authorization failed: {error}")))
    }

    async fn recover_bearer(&self, rejected: Option<&RuntimeString>) -> McpResult<RuntimeString> {
        if let Some(token) = rejected {
            if let Some(tokens) = self
                .provider
                .refresh_rejected(token)
                .await
                .map_err(|_| McpError::new("MCP OAuth refresh failed; retry later"))?
            {
                return Ok(tokens.access_token);
            }
        }
        match self.authenticate_after_unauthorized().await? {
            AuthResult::Redirect => Err(McpError::with_code("MCP authorization required", 401)),
            AuthResult::Authorized => self
                .provider
                .tokens()
                .await
                .map_err(|_| McpError::new("MCP OAuth credential read failed"))?
                .map(|tokens| tokens.access_token)
                .ok_or_else(|| McpError::new("MCP OAuth refresh returned no access token")),
        }
    }

    /// Only credential work is serialized. No lock spans a server operation.
    async fn prepare_send(
        &self,
        transport: &dyn Transport,
        rejected_generation: Option<u64>,
    ) -> McpResult<u64> {
        let mut session = self.auth_lock.lock().await;
        if let Some((failed_at, error)) = &session.failure {
            if failed_at.elapsed() < std::time::Duration::from_secs(1) {
                return Err(error.clone());
            }
            session.failure = None;
        }
        let next = match rejected_generation {
            Some(generation) if generation != session.generation => return Ok(session.generation),
            Some(_) => self.recover_bearer(session.bearer.as_ref()).await,
            None => match self.provider.tokens().await {
                Ok(Some(tokens)) if session.bearer.as_ref() == Some(&tokens.access_token) => {
                    return Ok(session.generation)
                }
                Ok(Some(tokens)) => Ok(tokens.access_token),
                Ok(None) if session.bearer.is_none() => return Ok(session.generation),
                Ok(None) => Err(McpError::with_code("MCP authorization required", 401)),
                Err(_) => Err(McpError::new(
                    "MCP OAuth credential refresh failed; retry later",
                )),
            },
        };
        let token = next.inspect_err(|error| {
            session.failure = Some((std::time::Instant::now(), error.clone()));
        })?;
        let header = runtime_oauth_access_token_to_header_host(&token)?;
        if header.trim().is_empty() || !transport.replace_bearer_token(header) {
            return Err(McpError::new(
                "MCP OAuth transport cannot install the refreshed bearer",
            ));
        }
        session.bearer = Some(token);
        session.generation += 1;
        Ok(session.generation)
    }
}

#[derive(Default)]
struct OAuthSession {
    bearer: Option<RuntimeString>,
    generation: u64,
    failure: Option<(std::time::Instant, McpError)>,
}

fn can_replay_after_auth(message: &RuntimeJson) -> bool {
    is_rpc_request(message)
        && message
            .get("method")
            .and_then(RuntimeJson::as_str)
            .is_some_and(|method| {
                [
                    "initialize",
                    "ping",
                    "tools/list",
                    "resources/list",
                    "resources/templates/list",
                    "prompts/list",
                ]
                .iter()
                .any(|name| method == *name)
            })
}

fn is_auth_error(error: &McpError) -> bool {
    error.http_status == Some(401)
}

#[async_trait]
impl Transport for OAuthTransport {
    async fn start(&self, sink: mpsc::UnboundedSender<TransportEvent>) -> McpResult<()> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Err(McpError::new("OAuthTransport already started"));
        }
        *self.sink.lock().unwrap() = Some(sink.clone());
        let transport = self.build_inner().await?;
        match transport.start(sink).await {
            Ok(()) => {
                *self.current_inner.lock().unwrap() = Some(transport.clone());
                *self.inner.lock().await = Some(transport);
                Ok(())
            }
            Err(error) if is_auth_error(&error) => {
                let rejected = self.auth_lock.lock().await.bearer.clone();
                self.recover_bearer(rejected.as_ref()).await?;
                let sink = self
                    .sink
                    .lock()
                    .unwrap()
                    .clone()
                    .ok_or_else(|| McpError::new("OAuth transport is not started"))?;
                self.install_fresh_inner(sink).await.map(|_| ())
            }
            Err(error) => Err(error),
        }
    }

    async fn send(&self, message: RuntimeJson) -> McpResult<()> {
        self.send_classified(message)
            .await
            .map_err(|error| error.error)
    }

    async fn send_classified(&self, message: RuntimeJson) -> Result<(), TransportSendError> {
        self.send_classified_with_headers(message, None).await
    }

    async fn send_classified_with_headers(
        &self,
        message: RuntimeJson,
        extra_headers: Option<&HashMap<String, String>>,
    ) -> Result<(), TransportSendError> {
        let transport = self
            .inner
            .lock()
            .await
            .clone()
            .ok_or_else(|| McpError::new("OAuth transport is not started"))?;
        let generation = self.prepare_send(transport.as_ref(), None).await?;
        match transport
            .send_classified_with_headers(message.clone(), extra_headers)
            .await
        {
            Err(error) if is_auth_error(&error.error) => {
                self.prepare_send(transport.as_ref(), Some(generation))
                    .await?;
                // A tool invocation or reply may have had effects before the rejection.
                if !can_replay_after_auth(&message) {
                    return Err(error);
                }
                transport
                    .send_classified_with_headers(message, extra_headers)
                    .await
            }
            result => result,
        }
    }

    fn is_http_transport(&self) -> bool {
        matches!(self.kind, RemoteTransportKind::Http)
    }

    fn supports_stateless_protocol(&self) -> bool {
        matches!(self.kind, RemoteTransportKind::Http)
    }

    fn set_stateless_mode(&self, stateless: bool) {
        self.stateless.store(stateless, Ordering::SeqCst);
        let inner = self.current_inner.lock().unwrap().clone();
        if let Some(transport) = inner {
            transport.set_stateless_mode(stateless);
        }
    }

    fn cancel_request(&self, request_id: i64) {
        let inner = self.current_inner.lock().unwrap().clone();
        if let Some(transport) = inner {
            transport.cancel_request(request_id);
        }
    }

    async fn close(&self) -> McpResult<()> {
        *self.current_inner.lock().unwrap() = None;
        let transport = self.inner.lock().await.take();
        if let Some(transport) = transport {
            transport.close().await?;
        }
        Ok(())
    }

    fn supports_finish_auth(&self) -> bool {
        true
    }

    async fn finish_auth(&self, code: String) -> McpResult<()> {
        let _guard = self.auth_lock.lock().await;
        let result = auth(
            self.provider.as_ref(),
            AuthOptions {
                server_url: self.server_url.clone(),
                authorization_code: Some(code),
                fetch: self.fetch.clone(),
                ..Default::default()
            },
        )
        .await
        .map_err(|error| McpError::new(format!("MCP OAuth code exchange failed: {error}")))?;
        if result != AuthResult::Authorized {
            return Err(McpError::new(
                "MCP OAuth code exchange did not authorize the transport",
            ));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// In-memory transport (linked pair)
// ---------------------------------------------------------------------------

/// One end of an in-process transport pair. Messages sent on one end surface as
/// inbound messages on the other. Used for tests and the `in-process` server
/// variant.
pub struct InMemoryTransport {
    /// Messages we send are pushed here (the peer's inbound channel).
    outgoing: Mutex<Option<mpsc::UnboundedSender<RuntimeJson>>>,
    /// The peer pushes messages for us here; taken by `start`.
    incoming: Mutex<Option<mpsc::UnboundedReceiver<RuntimeJson>>>,
    /// A clone of the sink, so `close` can emit our own `Close` event.
    sink: Mutex<Option<mpsc::UnboundedSender<TransportEvent>>>,
    started: AtomicBool,
}

impl InMemoryTransport {
    fn new(
        outgoing: mpsc::UnboundedSender<RuntimeJson>,
        incoming: mpsc::UnboundedReceiver<RuntimeJson>,
    ) -> Self {
        InMemoryTransport {
            outgoing: Mutex::new(Some(outgoing)),
            incoming: Mutex::new(Some(incoming)),
            sink: Mutex::new(None),
            started: AtomicBool::new(false),
        }
    }

    /// Create a linked pair of transports. Each end's `send` surfaces on the
    /// other end's inbound stream.
    pub fn create_linked_pair() -> (InMemoryTransport, InMemoryTransport) {
        let (tx_a, rx_a) = mpsc::unbounded_channel::<RuntimeJson>();
        let (tx_b, rx_b) = mpsc::unbounded_channel::<RuntimeJson>();
        // A's outbound goes into tx_b (B receives on rx_b); A receives on rx_a.
        let a = InMemoryTransport::new(tx_b, rx_a);
        let b = InMemoryTransport::new(tx_a, rx_b);
        (a, b)
    }
}

#[async_trait]
impl Transport for InMemoryTransport {
    async fn start(&self, sink: mpsc::UnboundedSender<TransportEvent>) -> McpResult<()> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Err(McpError::new("InMemoryTransport already started"));
        }
        *self.sink.lock().unwrap() = Some(sink.clone());
        let mut rx = self
            .incoming
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| McpError::new("InMemoryTransport has no inbound channel"))?;
        tokio::spawn(async move {
            while let Some(v) = rx.recv().await {
                if sink.send(TransportEvent::Message(v)).is_err() {
                    return;
                }
            }
            let _ = sink.send(TransportEvent::Close);
        });
        Ok(())
    }

    async fn send(&self, message: RuntimeJson) -> McpResult<()> {
        let guard = self.outgoing.lock().unwrap();
        match guard.as_ref() {
            Some(tx) => tx
                .send(message)
                .map_err(|_| McpError::new("InMemoryTransport peer is gone")),
            None => Err(McpError::new("InMemoryTransport is closed")),
        }
    }

    async fn close(&self) -> McpResult<()> {
        // Dropping `outgoing` closes the peer's inbound channel, so the peer emits Close.
        *self.outgoing.lock().unwrap() = None;
        if let Some(sink) = self.sink.lock().unwrap().take() {
            let _ = sink.send(TransportEvent::Close);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Stdio transport
// ---------------------------------------------------------------------------

/// Spawns the configured command and exchanges newline-delimited JSON-RPC over
/// its stdin/stdout.
pub struct StdioTransport {
    process_context: RuntimeProcessContext,
    command: String,
    args: Vec<String>,
    env: Option<RuntimeEnv>,
    child: AsyncMutex<Option<SpawnedRuntimeProcess>>,
    stdin: AsyncMutex<Option<RuntimeChildStdin>>,
    started: AtomicBool,
    /// Clone of the child's signal controller, held outside the async mutex so
    /// termination (and `Drop`) can act without awaiting.
    controller: Mutex<Option<RuntimeProcessController>>,
    /// Stop signal for the stderr reader task.
    stderr_stop: Mutex<Option<tokio::sync::watch::Sender<()>>>,
    /// Makes termination idempotent: the signals go out at most once.
    terminated: AtomicBool,
    termination_complete: Arc<AtomicBool>,
    termination_cancel: Arc<(Mutex<bool>, std::sync::Condvar)>,
    close_gate: AsyncMutex<Option<McpResult<()>>>,
    pub(super) readers: tokio_util::task::TaskTracker,
    reader_stop: tokio_util::sync::CancellationToken,
    max_stdout_frame_bytes: usize,
    max_stdout_discard_bytes: usize,
    max_stderr_line_bytes: usize,
}

impl StdioTransport {
    pub fn new(
        process_context: RuntimeProcessContext,
        command: String,
        args: Vec<String>,
        env: Option<RuntimeEnv>,
    ) -> Self {
        StdioTransport {
            process_context,
            command,
            args,
            env,
            child: AsyncMutex::new(None),
            stdin: AsyncMutex::new(None),
            started: AtomicBool::new(false),
            controller: Mutex::new(None),
            stderr_stop: Mutex::new(None),
            terminated: AtomicBool::new(false),
            termination_complete: Arc::new(AtomicBool::new(false)),
            termination_cancel: Arc::new((Mutex::new(false), std::sync::Condvar::new())),
            close_gate: AsyncMutex::new(None),
            readers: tokio_util::task::TaskTracker::new(),
            reader_stop: tokio_util::sync::CancellationToken::new(),
            max_stdout_frame_bytes: MCP_STDIO_MAX_FRAME_BYTES,
            max_stdout_discard_bytes: MCP_STDIO_MAX_DISCARD_BYTES,
            max_stderr_line_bytes: MCP_STDIO_MAX_STDERR_LINE_BYTES,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_frame_limits(
        mut self,
        max_stdout_frame_bytes: usize,
        max_stdout_discard_bytes: usize,
        max_stderr_line_bytes: usize,
    ) -> Self {
        self.max_stdout_frame_bytes = max_stdout_frame_bytes;
        self.max_stdout_discard_bytes = max_stdout_discard_bytes;
        self.max_stderr_line_bytes = max_stderr_line_bytes;
        self
    }
}

#[async_trait]
impl Transport for StdioTransport {
    async fn start(&self, sink: mpsc::UnboundedSender<TransportEvent>) -> McpResult<()> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Err(McpError::new("StdioTransport already started"));
        }
        let mut child = self
            .process_context
            .spawn_mcp_stdio(
                RuntimeString::from(self.command.as_str()),
                self.args
                    .iter()
                    .map(|arg| RuntimeString::from(arg.as_str()))
                    .collect(),
                self.env.clone(),
            )
            .await
            .map_err(|e| McpError::new(format!("failed to spawn MCP server: {e}")))?;
        *self.controller.lock().unwrap() = Some(child.controller());
        let stdout = child
            .take_stdout()
            .ok_or_else(|| McpError::new("child stdout unavailable"))?;
        // Drain stderr so a chatty child never blocks on a full pipe, keeping
        // the lines as bounded diagnostics. A stopped reader drains briefly and
        // exits even when a spawned descendant still holds the pipe open.
        if let Some(stderr) = child.take_stderr() {
            let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(());
            *self.stderr_stop.lock().unwrap() = Some(stop_tx);
            let program_name = self.command.clone();
            let reader_stop = self.reader_stop.clone();
            let max_stderr_line_bytes = self.max_stderr_line_bytes;
            self.readers.spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut state = BoundedLineState::new(max_stderr_line_bytes, None, true);
                let drain_deadline = tokio::time::sleep(MCP_STDERR_DRAIN_GRACE_PERIOD);
                tokio::pin!(drain_deadline);
                let mut draining = false;
                loop {
                    tokio::select! {
                        biased;
                        _ = reader_stop.cancelled() => break,
                        _ = &mut drain_deadline, if draining => break,
                        _ = stop_rx.changed(), if !draining => {
                            draining = true;
                            drain_deadline
                                .as_mut()
                                .reset(tokio::time::Instant::now() + MCP_STDERR_DRAIN_GRACE_PERIOD);
                        }
                        outcome = state.next_line(&mut reader) => match outcome {
                            Ok(BoundedLineOutcome::Line(raw)) => {
                                let trimmed = raw.strip_suffix(b"\r").unwrap_or(&raw);
                                let line = String::from_utf8_lossy(trimmed);
                                tracing::info!("MCP server stderr ({program_name}): {line}");
                            }
                            Ok(BoundedLineOutcome::Oversized { prefix, total_bytes }) => {
                                let trimmed = prefix.strip_suffix(b"\r").unwrap_or(&prefix);
                                let line = String::from_utf8_lossy(trimmed);
                                tracing::info!(
                                    "MCP server stderr ({program_name}): {line}... [truncated: {total_bytes} bytes exceeded {max_stderr_line_bytes}-byte limit]"
                                );
                            }
                            Ok(BoundedLineOutcome::OversizedDrainLimitExceeded { .. }) => break,
                            Ok(BoundedLineOutcome::Eof) => break,
                            Err(error) => {
                                tracing::warn!(
                                    "failed to read MCP server stderr ({program_name}): {error}"
                                );
                                break;
                            }
                        },
                    }
                }
            });
        }
        let stdin = child
            .take_stdin()
            .ok_or_else(|| McpError::new("child stdin unavailable"))?;
        *self.stdin.lock().await = Some(stdin);
        *self.child.lock().await = Some(child);

        let reader_stop = self.reader_stop.clone();
        let max_stdout_frame_bytes = self.max_stdout_frame_bytes;
        let max_stdout_discard_bytes = self.max_stdout_discard_bytes;
        self.readers.spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut state = BoundedLineState::new(
                max_stdout_frame_bytes,
                Some(max_stdout_discard_bytes),
                false,
            );
            loop {
                let outcome = tokio::select! {
                    biased;
                    _ = reader_stop.cancelled() => break,
                    outcome = state.next_line(&mut reader) => outcome,
                };
                match outcome {
                    Ok(BoundedLineOutcome::Eof) => break,
                    Ok(BoundedLineOutcome::Line(raw)) => {
                        let line = NodeBufferUtf8::decode(&raw);
                        if trim_ecmascript(&line).is_empty() {
                            continue;
                        }
                        match decode_ndjson(&line) {
                            Ok(v) => {
                                if sink.send(TransportEvent::Message(v)).is_err() {
                                    return;
                                }
                            }
                            Err(e) => {
                                let _ = sink.send(TransportEvent::Error(McpError::new(format!(
                                    "invalid JSON-RPC line: {e}"
                                ))));
                            }
                        }
                    }
                    Ok(BoundedLineOutcome::Oversized { total_bytes, .. }) => {
                        let _ = sink.send(TransportEvent::Error(McpError::new(format!(
                            "MCP stdio frame exceeded maximum size ({max_stdout_frame_bytes} bytes, received {total_bytes} bytes); frame discarded"
                        ))));
                    }
                    Ok(BoundedLineOutcome::OversizedDrainLimitExceeded { total_bytes }) => {
                        let _ = sink.send(TransportEvent::Error(McpError::new(format!(
                            "MCP stdio frame exceeded maximum size ({max_stdout_frame_bytes} bytes) and discard limit ({max_stdout_discard_bytes} bytes, received {total_bytes} bytes); closing stream"
                        ))));
                        break;
                    }
                    Err(e) => {
                        let _ = sink.send(TransportEvent::Error(McpError::new(format!(
                            "stdout read error: {e}"
                        ))));
                        break;
                    }
                }
            }
            let _ = sink.send(TransportEvent::Close);
        });
        Ok(())
    }

    async fn send(&self, message: RuntimeJson) -> McpResult<()> {
        let line = encode_ndjson(&message);
        let mut guard = self.stdin.lock().await;
        let stdin = guard
            .as_mut()
            .ok_or_else(|| McpError::new("StdioTransport is not connected"))?;
        stdin
            .write_all(&line.to_node_utf8())
            .await
            .map_err(|e| McpError::new(format!("stdin write error: {e}")))?;
        stdin
            .flush()
            .await
            .map_err(|e| McpError::new(format!("stdin flush error: {e}")))?;
        Ok(())
    }

    async fn close(&self) -> McpResult<()> {
        let mut completed = self.close_gate.lock().await;
        if let Some(result) = completed.as_ref() {
            return result.clone();
        }
        let process_result = self.close_processes().await;
        // Readers must settle even when waiting for a process reports an error.
        self.reader_stop.cancel();
        self.readers.close();
        let reader_result = tokio::time::timeout(MCP_TRANSPORT_CLOSE_WAIT, self.readers.wait())
            .await
            .map_err(|_| McpError::new("MCP pipe readers did not finish before close"));
        let result = process_result.and(reader_result);
        *completed = Some(result.clone());
        result
    }
}

impl StdioTransport {
    async fn close_processes(&self) -> McpResult<()> {
        // EOF lets cooperative servers flush their state before group termination.
        *self.stdin.lock().await = None;
        self.terminate();
        let controller = self.controller.lock().unwrap().clone();
        let mut owned_child = self.child.lock().await;
        if let Some(child) = owned_child.as_mut() {
            let first = tokio::time::timeout(MCP_TRANSPORT_CLOSE_WAIT, child.wait()).await;
            if let Ok(result) = first {
                result.map_err(|error| McpError::new(format!("MCP child wait failed: {error}")))?;
            } else {
                child.controller().signal(RuntimeSignal::Kill);
                tokio::time::timeout(MCP_TRANSPORT_CLOSE_WAIT, child.wait())
                    .await
                    .map_err(|_| McpError::new("MCP server did not exit after forced shutdown"))?
                    .map_err(|error| {
                        McpError::new(format!(
                            "MCP child wait failed after forced shutdown: {error}"
                        ))
                    })?;
            }
            owned_child.take();
        }
        drop(owned_child);
        let cancel_grace_if_group_exited = || {
            if controller
                .as_ref()
                .is_none_or(|ctrl| !ctrl.owned_process_group_alive())
            {
                let (lock, cvar) = &*self.termination_cancel;
                *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                cvar.notify_all();
            }
        };
        cancel_grace_if_group_exited();
        let termination_deadline = tokio::time::Instant::now() + MCP_TRANSPORT_CLOSE_WAIT;
        while !self.termination_complete.load(Ordering::Acquire) {
            if tokio::time::Instant::now() >= termination_deadline {
                return Err(McpError::new(
                    "MCP group termination did not complete before its deadline",
                ));
            }
            cancel_grace_if_group_exited();
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        if let Some(controller) = controller {
            let deadline = tokio::time::Instant::now() + MCP_PROCESS_TERM_GRACE_PERIOD;
            while controller.owned_process_group_alive() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            if controller.owned_process_group_alive() {
                controller.signal(RuntimeSignal::Kill);
                let deadline = tokio::time::Instant::now() + MCP_TRANSPORT_CLOSE_WAIT;
                while controller.owned_process_group_alive() {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(McpError::new(
                            "MCP process group is still alive after forced shutdown",
                        ));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        }
        Ok(())
    }
}

impl StdioTransport {
    /// Idempotently stop the server's process tree: a polite signal first,
    /// then a forced kill of the whole group after a grace period. The
    /// escalation runs on a plain thread so it survives task cancellation and
    /// runtime shutdown ordering.
    fn terminate(&self) {
        if self.terminated.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(controller) = self.controller.lock().unwrap().clone() {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            {
                if controller.signal(RuntimeSignal::Terminate) == SignalDelivery::Delivered {
                    let complete = self.termination_complete.clone();
                    let cancel = self.termination_cancel.clone();
                    std::thread::spawn(move || {
                        let (lock, cvar) = &*cancel;
                        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                        let (guard, _) = cvar
                            .wait_timeout_while(guard, MCP_PROCESS_TERM_GRACE_PERIOD, |cancelled| {
                                !*cancelled
                            })
                            .unwrap_or_else(|e| e.into_inner());
                        if !*guard {
                            controller.signal(RuntimeSignal::Kill);
                        }
                        complete.store(true, Ordering::Release);
                    });
                } else {
                    self.termination_complete.store(true, Ordering::Release);
                }
            }
            #[cfg(windows)]
            {
                // Windows tree control is one pinned hard action.
                controller.signal(RuntimeSignal::Kill);
                self.termination_complete.store(true, Ordering::Release);
            }
            #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
            {
                let _ = controller;
                self.termination_complete.store(true, Ordering::Release);
            }
        } else {
            self.termination_complete.store(true, Ordering::Release);
        }
        if let Some(stop) = self.stderr_stop.lock().unwrap().clone() {
            let _ = stop.send(());
        }
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        // A transport dropped without `close` (error paths, manager teardown
        // ordering) must not leave its server tree running.
        self.terminate();
        self.reader_stop.cancel();
        self.readers.close();
    }
}

// ---------------------------------------------------------------------------
// Remote transports (HTTP + SSE) over reqwest
// ---------------------------------------------------------------------------

/// Build a reqwest header map from a plain string map, ignoring any header that
/// fails to parse (never a hard connect failure).
fn header_map(headers: &HashMap<String, String>) -> reqwest::header::HeaderMap {
    let mut map = reqwest::header::HeaderMap::new();
    for (k, v) in headers {
        if let (Ok(name), Ok(val)) = (
            reqwest::header::HeaderName::from_bytes(k.as_bytes()),
            reqwest::header::HeaderValue::from_str(v),
        ) {
            map.insert(name, val);
        }
    }
    map
}

fn replace_bearer_header(headers: &mut HashMap<String, String>, access_token: &str) {
    headers.retain(|name, _| !name.eq_ignore_ascii_case("authorization"));
    headers.insert(
        "Authorization".to_string(),
        format!("Bearer {access_token}"),
    );
}

fn runtime_oauth_access_token_to_header_host(access_token: &RuntimeString) -> McpResult<String> {
    access_token.try_to_utf8().map_err(|error| {
        McpError::new(format!(
            "MCP OAuth access token is not a Unicode-scalar HTTP header value: {error}"
        ))
    })
}

/// Classify a reqwest error / HTTP status into an [`McpError`] carrying the
/// numeric status when present (so the connect path can detect 401/403).
fn http_error(status: reqwest::StatusCode, context: &str) -> McpError {
    McpError {
        http_status: Some(status.as_u16()),
        ..McpError::with_code(
            format!("{context}: HTTP {}", status.as_u16()),
            status.as_u16() as i64,
        )
    }
}

fn is_rpc_request(message: &RuntimeJson) -> bool {
    message
        .get("method")
        .and_then(RuntimeJson::as_str)
        .is_some()
        && matches!(message.get("id"), Some(id) if !id.is_null())
}

fn emit_expiry(sink: &Mutex<Option<mpsc::UnboundedSender<TransportEvent>>>, error: McpError) {
    if let Some(sink) = sink.lock().unwrap().take() {
        let _ = sink.send(TransportEvent::Error(error));
        let _ = sink.send(TransportEvent::Close);
    }
}

/// The legacy Server-Sent-Events transport: a long-lived GET event stream plus a
/// POST channel whose endpoint the server announces via an `endpoint` event.
pub struct SseTransport {
    url: String,
    headers: Mutex<HashMap<String, String>>,
    client: reqwest::Client,
    message_url: Arc<AsyncMutex<Option<String>>>,
    endpoint_ready: Arc<tokio::sync::Notify>,
    started: AtomicBool,
    closed: AbortSignal,
    stream_closed: AbortSignal,
    sink: Mutex<Option<mpsc::UnboundedSender<TransportEvent>>>,
}

impl SseTransport {
    pub fn new(url: String, headers: HashMap<String, String>) -> Self {
        SseTransport {
            url,
            headers: Mutex::new(headers),
            client: build_remote_http_client(),
            message_url: Arc::new(AsyncMutex::new(None)),
            endpoint_ready: Arc::new(tokio::sync::Notify::new()),
            started: AtomicBool::new(false),
            closed: AbortSignal::new(),
            stream_closed: AbortSignal::new(),
            sink: Mutex::new(None),
        }
    }
}

#[async_trait]
impl Transport for SseTransport {
    async fn start(&self, sink: mpsc::UnboundedSender<TransportEvent>) -> McpResult<()> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Err(McpError::new("SseTransport already started"));
        }
        *self.sink.lock().unwrap() = Some(sink.clone());
        let headers = self.headers.lock().unwrap().clone();
        let req = self
            .client
            .get(&self.url)
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .headers(header_map(&headers));
        let resp = tokio::select! {
            biased;
            _ = self.closed.cancelled() => return Err(McpError::new("SSE transport closed")),
            response = req.send() => response
                .map_err(|e| McpError::new(format!("SSE connect failed: {e}")))?,
        };
        if !resp.status().is_success() {
            return Err(http_error(resp.status(), "SSE connect failed"));
        }

        let base = reqwest::Url::parse(&self.url)
            .map_err(|e| McpError::new(format!("invalid SSE url: {e}")))?;
        let message_url = self.message_url.clone();
        let endpoint_ready = self.endpoint_ready.clone();
        let notified = self.endpoint_ready.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let closed = self.closed.clone();
        let stream_closed = self.stream_closed.clone();
        tokio::spawn(async move {
            let mut stream = resp.bytes_stream();
            let mut decoder = SseDecoder::new();
            loop {
                let chunk = tokio::select! {
                    biased;
                    _ = closed.cancelled() => break,
                    chunk = stream.next() => chunk,
                };
                let eof = chunk.is_none();
                let events = match chunk {
                    Some(Ok(bytes)) => decoder.push_bytes(&bytes),
                    None => decoder.finish(),
                    Some(Err(e)) => {
                        let _ = sink.send(TransportEvent::Error(McpError::new(format!(
                            "SSE read error: {e}"
                        ))));
                        break;
                    }
                };
                for ev in events {
                    if ev.event.as_ref().is_some_and(|event| event == "endpoint") {
                        if let Ok(joined) = base.join(&url_terminal_input(&ev.data)) {
                            *message_url.lock().await = Some(joined.to_string());
                            endpoint_ready.notify_waiters();
                        }
                    } else {
                        // "message" (or a data-only event) carries a JSON-RPC payload.
                        if let Ok(v) = decode_ndjson(&ev.data) {
                            if sink.send(TransportEvent::Message(v)).is_err() {
                                break;
                            }
                        }
                    }
                }
                if eof || sink.is_closed() {
                    break;
                }
            }
            stream_closed.cancel();
            if !closed.is_cancelled() {
                let _ = sink.send(TransportEvent::Close);
            }
        });

        // Wait until the server announced the POST endpoint, so the first send
        // (initialize) has somewhere to go. Bounded so a silent server cannot
        // hang the connect indefinitely.
        if self.message_url.lock().await.is_none() {
            tokio::select! {
                _ = notified => {}
                _ = self.closed.cancelled() => return Err(McpError::new("SSE transport closed")),
                _ = self.stream_closed.cancelled() => return Err(McpError::new("SSE stream closed before endpoint announcement")),
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                    if self.message_url.lock().await.is_none() {
                        return Err(McpError::new("SSE server did not send an endpoint event"));
                    }
                }
            }
        }
        Ok(())
    }

    async fn send(&self, message: RuntimeJson) -> McpResult<()> {
        self.send_classified(message)
            .await
            .map_err(|error| error.error)
    }

    async fn send_classified(&self, message: RuntimeJson) -> Result<(), TransportSendError> {
        let target = {
            let guard = self.message_url.lock().await;
            guard.clone()
        };
        let is_request = is_rpc_request(&message);
        if self.closed.is_cancelled() || self.stream_closed.is_cancelled() {
            return Err(TransportSendError {
                error: McpError::new("SSE stream is closed"),
                recoverable_session_loss: is_request,
            });
        }
        let target = target.ok_or_else(|| McpError::new("SSE endpoint is not ready"))?;
        let headers = self.headers.lock().unwrap().clone();
        let body = runtime_json::stringify(&message).to_node_utf8();
        let req = self
            .client
            .post(&target)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .headers(header_map(&headers))
            .body(body);
        let resp = tokio::select! {
            biased;
            _ = self.closed.cancelled() => {
                return Err(TransportSendError {
                    error: McpError::new("SSE stream is closed"),
                    recoverable_session_loss: is_request,
                })
            }
            _ = self.stream_closed.cancelled() => {
                return Err(TransportSendError {
                    error: McpError::new("SSE stream is closed"),
                    recoverable_session_loss: is_request,
                })
            }
            response = req.send() => response
                .map_err(|e| McpError::new(format!("SSE POST failed: {e}")))?,
        };
        if !resp.status().is_success() {
            let error = http_error(resp.status(), "SSE POST failed");
            if matches!(
                resp.status(),
                reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::GONE
            ) {
                self.closed.cancel();
                self.stream_closed.cancel();
                emit_expiry(&self.sink, error.clone());
                return Err(TransportSendError {
                    error,
                    recoverable_session_loss: is_request
                        && reqwest::Url::parse(&target).ok().as_ref() == Some(resp.url()),
                });
            }
            return Err(error.into());
        }
        Ok(())
    }

    async fn close(&self) -> McpResult<()> {
        self.closed.cancel();
        self.stream_closed.cancel();
        if let Some(sink) = self.sink.lock().unwrap().take() {
            let _ = sink.send(TransportEvent::Close);
        }
        Ok(())
    }

    fn supports_stateless_protocol(&self) -> bool {
        false
    }

    fn replace_bearer_token(&self, access_token: String) -> bool {
        replace_bearer_header(&mut self.headers.lock().unwrap(), &access_token);
        true
    }
}

/// The streamable HTTP transport: each request is POSTed and its reply is read
/// back as JSON or an SSE stream on the same response; the server may assign a
/// session id echoed on subsequent requests.
pub struct HttpTransport {
    url: String,
    headers: Mutex<HashMap<String, String>>,
    client: reqwest::Client,
    session_id: Arc<Mutex<Option<String>>>,
    stateless: AtomicBool,
    in_flight_streams: Arc<Mutex<HashMap<i64, AbortSignal>>>,
    started: AtomicBool,
    sink: Mutex<Option<mpsc::UnboundedSender<TransportEvent>>>,
    closed: AbortSignal,
}

impl HttpTransport {
    pub fn new(url: String, headers: HashMap<String, String>) -> Self {
        HttpTransport {
            url,
            headers: Mutex::new(headers),
            client: build_remote_http_client(),
            session_id: Arc::new(Mutex::new(None)),
            stateless: AtomicBool::new(false),
            in_flight_streams: Arc::new(Mutex::new(HashMap::new())),
            started: AtomicBool::new(false),
            sink: Mutex::new(None),
            closed: AbortSignal::new(),
        }
    }
}

#[async_trait]
impl Transport for HttpTransport {
    async fn start(&self, sink: mpsc::UnboundedSender<TransportEvent>) -> McpResult<()> {
        if self.started.swap(true, Ordering::SeqCst) {
            return Err(McpError::new("HttpTransport already started"));
        }
        *self.sink.lock().unwrap() = Some(sink);
        Ok(())
    }

    async fn send(&self, message: RuntimeJson) -> McpResult<()> {
        self.send_classified(message)
            .await
            .map_err(|error| error.error)
    }

    async fn send_classified(&self, message: RuntimeJson) -> Result<(), TransportSendError> {
        self.send_classified_with_headers(message, None).await
    }

    async fn send_classified_with_headers(
        &self,
        message: RuntimeJson,
        extra_headers: Option<&HashMap<String, String>>,
    ) -> Result<(), TransportSendError> {
        let stateless = self.stateless.load(Ordering::SeqCst);
        let is_notification = message.get("method").is_some() && message.get("id").is_none();
        if stateless && is_notification {
            return Ok(());
        }
        let is_request = is_rpc_request(&message);
        let sink = self.sink.lock().unwrap().clone();
        let sink = match sink {
            Some(sink) if !self.closed.is_cancelled() => sink,
            _ => {
                return Err(TransportSendError {
                    error: McpError::new(
                        if self.started.load(Ordering::SeqCst) || self.closed.is_cancelled() {
                            "HttpTransport is closed"
                        } else {
                            "HttpTransport is not started"
                        },
                    ),
                    recoverable_session_loss: is_request,
                })
            }
        };
        let is_reply = message.get("method").is_none()
            && message.get("id").is_some()
            && (message.get("result").is_some() || message.get("error").is_some());
        let mut headers = self.headers.lock().unwrap().clone();
        if let Some(extra) = extra_headers {
            for (name, value) in extra {
                headers.retain(|existing, _| !existing.eq_ignore_ascii_case(name));
                headers.insert(name.clone(), value.clone());
            }
        }
        let body = runtime_json::stringify(&message).to_node_utf8();
        let mut req = self
            .client
            .post(&self.url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(
                reqwest::header::ACCEPT,
                "application/json, text/event-stream",
            )
            .headers(header_map(&headers))
            .body(body);
        let sent_session_id = if stateless {
            None
        } else {
            self.session_id.lock().unwrap().clone()
        };
        if let Some(sid) = &sent_session_id {
            req = req.header("mcp-session-id", sid);
        }
        let resp = tokio::select! {
            biased;
            _ = self.closed.cancelled() => return Err(McpError::new("HttpTransport is closed").into()),
            response = req.send() => response
                .map_err(|e| McpError::new(format!("HTTP POST failed: {e}")))?,
        };
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND && sent_session_id.is_some() {
            let mut session = self.session_id.lock().unwrap();
            *session = None;
            self.closed.cancel();
            drop(session);
            emit_expiry(
                &self.sink,
                McpError::with_code("MCP session expired: HTTP 404", 404),
            );
            return Err(TransportSendError {
                error: http_error(status, "HTTP POST failed"),
                recoverable_session_loss: is_request
                    && reqwest::Url::parse(&self.url).ok().as_ref() == Some(resp.url()),
            });
        }
        if !stateless {
            if let Some(sid) = resp
                .headers()
                .get("mcp-session-id")
                .and_then(|v| v.to_str().ok())
            {
                let mut session_id = self.session_id.lock().unwrap();
                if status != reqwest::StatusCode::NOT_FOUND && !self.closed.is_cancelled() {
                    *session_id = Some(sid.to_string());
                }
            }
        }
        if status == reqwest::StatusCode::ACCEPTED
            || (!is_request && status == reqwest::StatusCode::NO_CONTENT)
        {
            return Ok(());
        }
        if !status.is_success() {
            if is_request
                && status.is_client_error()
                && !matches!(
                    status,
                    reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
                )
            {
                let body_bytes = tokio::select! {
                    biased;
                    _ = self.closed.cancelled() => None,
                    bytes = resp.bytes() => bytes.ok(),
                };
                if let Some(bytes) = body_bytes {
                    let text = whatwg_decode_complete(&bytes);
                    if let Ok(parsed) = decode_ndjson(&text) {
                        if let Some(err_obj) = parsed.get("error").and_then(RuntimeJson::as_object)
                        {
                            if let Some(rpc_code) =
                                err_obj.get("code").and_then(RuntimeJson::as_i64)
                            {
                                let msg = err_obj
                                    .get("message")
                                    .and_then(RuntimeJson::as_str)
                                    .cloned()
                                    .unwrap_or_else(|| {
                                        RuntimeString::from(format!(
                                            "HTTP POST failed: HTTP {}",
                                            status.as_u16()
                                        ))
                                    });
                                return Err(McpError {
                                    message: msg,
                                    code: Some(rpc_code),
                                    http_status: Some(status.as_u16()),
                                    aborted: false,
                                }
                                .into());
                            }
                        }
                    }
                }
            }
            return Err(http_error(status, "HTTP POST failed").into());
        }
        if !is_request {
            if is_reply {
                // Both peers assign JSON-RPC ids independently, so decoding a
                // body here could hand the router a response whose id collides
                // with an unrelated pending request of this client and falsely
                // resolve it. Reject unexpected reply-POST payloads up front.
                return Err(McpError::new(format!(
                    "HTTP reply POST returned unexpected status {}",
                    status.as_u16()
                ))
                .into());
            }
            // Outbound notifications have no pending waiter. Accept a generic
            // 2xx acknowledgement while dropping any body or stream before it
            // can fail empty-body decoding or enter the shared message router.
            return Ok(());
        }
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        if content_type.contains("text/event-stream") {
            let closed = self.closed.clone();
            let request_id = message.get("id").and_then(RuntimeJson::as_i64);
            let req_cancel = AbortSignal::new();
            if let Some(id) = request_id {
                self.in_flight_streams
                    .lock()
                    .unwrap()
                    .insert(id, req_cancel.clone());
            }
            let in_flight = self.in_flight_streams.clone();
            tokio::spawn(async move {
                let mut stream = resp.bytes_stream();
                let mut decoder = SseDecoder::new();
                let mut delivered = false;
                loop {
                    let chunk = tokio::select! {
                        biased;
                        _ = closed.cancelled() => break,
                        _ = req_cancel.cancelled() => break,
                        chunk = stream.next() => chunk,
                    };
                    let eof = chunk.is_none();
                    let events = match chunk {
                        Some(Ok(bytes)) => decoder.push_bytes(&bytes),
                        None => decoder.finish(),
                        Some(Err(_)) => break,
                    };
                    for ev in events {
                        if let Ok(v) = decode_ndjson(&ev.data) {
                            delivered |= v.get("method").is_none()
                                && v.get("id").and_then(RuntimeJson::as_i64) == request_id;
                            // The response stream identifies the parent even when
                            // several calls are waiting on the same connection.
                            let mut v = v;
                            if let Some(id) = request_id {
                                if v.get("method").is_some() && v.get("id").is_some() {
                                    v["relatedRequestId"] = RuntimeJson::from(id);
                                }
                            }
                            if sink.send(TransportEvent::Message(v)).is_err() {
                                break;
                            }
                        }
                    }
                    if eof {
                        break;
                    }
                }
                if let Some(id) = request_id {
                    in_flight.lock().unwrap().remove(&id);
                }
                if let Some(id) = request_id
                    .filter(|_| !delivered && !closed.is_cancelled() && !req_cancel.is_cancelled())
                {
                    let mut error = RuntimeObject::new();
                    error.insert("code", RuntimeJson::from(-32000_i64));
                    error.insert(
                        "message",
                        RuntimeJson::from("HTTP SSE stream ended before delivering a response"),
                    );
                    let mut reply = RuntimeObject::new();
                    reply.insert("jsonrpc", RuntimeJson::from("2.0"));
                    reply.insert("id", RuntimeJson::from(id));
                    reply.insert("error", RuntimeJson::Object(error));
                    let _ = sink.send(TransportEvent::Message(RuntimeJson::Object(reply)));
                }
            });
        } else {
            let body = tokio::select! {
                biased;
                _ = self.closed.cancelled() => return Err(McpError::new("HttpTransport is closed").into()),
                body = resp.bytes() => body
                    .map_err(|e| McpError::new(format!("HTTP response read failed: {e}")))?,
            };
            let body = whatwg_decode_complete(&body);
            let body = decode_ndjson(&body)
                .map_err(|e| McpError::new(format!("HTTP response parse failed: {e}")))?;
            let _ = sink.send(TransportEvent::Message(body));
        }
        Ok(())
    }

    fn is_http_transport(&self) -> bool {
        true
    }

    fn set_stateless_mode(&self, stateless: bool) {
        self.stateless.store(stateless, Ordering::SeqCst);
        if stateless {
            *self.session_id.lock().unwrap() = None;
        }
    }

    fn cancel_request(&self, request_id: i64) {
        if let Some(signal) = self.in_flight_streams.lock().unwrap().remove(&request_id) {
            signal.cancel();
        }
    }

    async fn close(&self) -> McpResult<()> {
        // Local completion must not depend on the server acknowledging DELETE.
        // Take the identity once so concurrent/repeated closes are idempotent.
        self.closed.cancel();
        let active_streams: Vec<_> = self
            .in_flight_streams
            .lock()
            .unwrap()
            .drain()
            .map(|(_, sig)| sig)
            .collect();
        for sig in active_streams {
            sig.cancel();
        }
        if let Some(sink) = self.sink.lock().unwrap().take() {
            let _ = sink.send(TransportEvent::Close);
        }
        let session = self.session_id.lock().unwrap().take();
        if let Some(sid) = session {
            let headers = self.headers.lock().unwrap().clone();
            let _ = self
                .client
                .delete(&self.url)
                .header("mcp-session-id", sid)
                .headers(header_map(&headers))
                .timeout(HTTP_CLOSE_TIMEOUT)
                .send()
                .await;
        }
        Ok(())
    }

    fn session_id(&self) -> Option<String> {
        self.session_id.lock().unwrap().clone()
    }

    fn replace_bearer_token(&self, access_token: String) -> bool {
        replace_bearer_header(&mut self.headers.lock().unwrap(), &access_token);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Gated with its only user, the unix-only stdio transport case below.
    #[cfg(unix)]
    use std::time::Duration;

    fn runtime(text: &str) -> RuntimeJson {
        runtime_json::parse(&RuntimeString::from(text)).unwrap()
    }

    macro_rules! json {
        ($($tokens:tt)+) => {
            runtime(stringify!($($tokens)+))
        };
    }

    #[test]
    fn bearer_replacement_removes_case_insensitive_stale_authorization_headers() {
        let mut headers = HashMap::from([
            ("authorization".to_string(), "Bearer stale".to_string()),
            ("x-routing-key".to_string(), "route-a".to_string()),
        ]);

        replace_bearer_header(&mut headers, "fresh");

        let authorization_headers = headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            authorization_headers,
            vec![("Authorization", "Bearer fresh")]
        );
        assert_eq!(
            headers.get("x-routing-key").map(String::as_str),
            Some("route-a")
        );
    }

    #[test]
    fn ndjson_round_trips_one_object_per_line() {
        let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" });
        let line = encode_ndjson(&msg);
        assert!(line.ends_with("\n"));
        assert!(!line.slice_utf16(..line.len_utf16() - 1).contains("\n"));
        let back = decode_ndjson(&line).unwrap();
        assert_eq!(back, msg);
    }

    #[test]
    fn decode_ndjson_trims_trailing_carriage_return() {
        let v = decode_ndjson(&RuntimeString::from("{\"a\":1}\r")).unwrap();
        assert_eq!(v, json!({ "a": 1 }));
    }

    #[test]
    fn ndjson_preserves_lone_surrogates_without_aliasing_literal_marker_text() {
        let decoded = decode_ndjson(&RuntimeString::from(
            r#"{"jsonrpc":"2.0","surrogate":"\ud800","literal":"\uFDD0ud800"}"#,
        ))
        .unwrap();
        assert_ne!(decoded["surrogate"], decoded["literal"]);

        let encoded = encode_ndjson(&decoded);
        assert_eq!(
            encoded,
            RuntimeString::from(
                "{\"jsonrpc\":\"2.0\",\"surrogate\":\"\\ud800\",\"literal\":\"﷐ud800\"}\n"
            )
        );
        assert_eq!(decode_ndjson(&encoded).unwrap(), decoded);
    }

    #[test]
    fn parses_sse_event_fields_and_joins_data() {
        let ev = parse_sse_event(&RuntimeString::from(
            "event: message\ndata: {\"a\":1}\ndata: more",
        ));
        assert_eq!(ev.event, Some(RuntimeString::from("message")));
        assert_eq!(ev.data, "{\"a\":1}\nmore");
    }

    #[test]
    fn parses_endpoint_event_without_leading_space() {
        let ev = parse_sse_event(&RuntimeString::from(
            "event:endpoint\ndata:/messages?sessionId=abc",
        ));
        assert_eq!(ev.event, Some(RuntimeString::from("endpoint")));
        assert_eq!(ev.data, "/messages?sessionId=abc");
    }

    #[test]
    fn sse_decoder_splits_on_blank_lines_across_chunks() {
        let mut d = SseDecoder::new();
        assert!(d.push(&RuntimeString::from("event: message\n")).is_empty());
        let evs = d.push(&RuntimeString::from(
            "data: hello\n\nevent: message\ndata: two\n\n",
        ));
        assert_eq!(evs.len(), 2);
        assert_eq!(evs[0].data, "hello");
        assert_eq!(evs[1].data, "two");
    }

    #[test]
    fn sse_decoder_normalizes_crlf_split_across_chunks() {
        let mut decoder = SseDecoder::new();
        assert!(decoder.push(&RuntimeString::from("data: ok\r")).is_empty());
        assert!(decoder.push(&RuntimeString::from("\n\r")).is_empty());
        let events = decoder.push(&RuntimeString::from("\n"));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, "ok");
    }

    #[test]
    fn sse_decoder_scans_large_chunked_event_incrementally() {
        let mut decoder = SseDecoder::new();
        let chunk = RuntimeString::from_utf16(vec![u16::from(b'x'); 16 * 1024]);
        let start = std::time::Instant::now();
        assert!(decoder.push(&RuntimeString::from("data: ")).is_empty());
        for _ in 0..512 {
            assert!(decoder.push(&chunk).is_empty());
        }
        let events = decoder.push(&RuntimeString::from("\n\n"));
        let elapsed = start.elapsed();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data.len_utf16(), 8 * 1024 * 1024);
        assert!(events[0]
            .data
            .as_utf16()
            .iter()
            .all(|unit| *unit == u16::from(b'x')));
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "decoding took {elapsed:?}"
        );
    }

    #[test]
    fn sse_decoder_normalizes_crlf() {
        let mut d = SseDecoder::new();
        let evs = d.push(&RuntimeString::from("data: x\r\n\r\n"));
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].data, "x");
    }

    #[test]
    fn sse_parser_preserves_lone_surrogate_data_units() {
        let block = RuntimeString::from_utf16([
            b'd' as u16,
            b'a' as u16,
            b't' as u16,
            b'a' as u16,
            b':' as u16,
            b' ' as u16,
            b'A' as u16,
            0xd800,
            b'B' as u16,
        ]);
        assert_eq!(
            parse_sse_event(&block).data,
            RuntimeString::from_utf16([b'A' as u16, 0xd800, b'B' as u16])
        );
    }

    #[test]
    fn http_sse_utf8_decoder_keeps_multibyte_sequences_across_chunks() {
        let mut decoder = SseDecoder::new();
        assert!(decoder.push_bytes(b"data: \xf0\x9f").is_empty());
        let events = decoder.push_bytes(b"\x98\x80\n\n");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data, RuntimeString::from("😀"));
    }

    #[tokio::test]
    async fn in_memory_pair_delivers_messages_both_ways() {
        let (a, b) = InMemoryTransport::create_linked_pair();
        let (tx_a, mut rx_a) = mpsc::unbounded_channel();
        let (tx_b, mut rx_b) = mpsc::unbounded_channel();
        a.start(tx_a).await.unwrap();
        b.start(tx_b).await.unwrap();
        a.send(json!({ "from": "a" })).await.unwrap();
        b.send(json!({ "from": "b" })).await.unwrap();
        match rx_b.recv().await.unwrap() {
            TransportEvent::Message(v) => assert_eq!(v, json!({ "from": "a" })),
            other => panic!("unexpected {other:?}"),
        }
        match rx_a.recv().await.unwrap() {
            TransportEvent::Message(v) => assert_eq!(v, json!({ "from": "b" })),
            other => panic!("unexpected {other:?}"),
        }
    }

    #[tokio::test]
    async fn in_memory_close_signals_peer() {
        let (a, b) = InMemoryTransport::create_linked_pair();
        let (tx_a, _rx_a) = mpsc::unbounded_channel();
        let (tx_b, mut rx_b) = mpsc::unbounded_channel();
        a.start(tx_a).await.unwrap();
        b.start(tx_b).await.unwrap();
        a.close().await.unwrap();
        // The peer eventually observes Close.
        loop {
            match rx_b.recv().await {
                Some(TransportEvent::Close) => break,
                Some(_) => continue,
                None => break,
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_transport_uses_the_injected_runtime_process_context() {
        let transport = StdioTransport::new(
            crate::runtime_process::test_runtime_process_context(),
            "/bin/sh".to_string(),
            vec![
                "-c".to_string(),
                "IFS= read -r line; printf '%s\\n' \"$line\"".to_string(),
            ],
            None,
        );
        let (sink, mut events) = mpsc::unbounded_channel();
        transport.start(sink).await.expect("start stdio transport");
        let message = json!({ "jsonrpc": "2.0", "id": 7, "method": "ping" });
        transport.send(message.clone()).await.expect("send request");

        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("stdio response deadline")
            .expect("stdio response event");
        match event {
            TransportEvent::Message(actual) => assert_eq!(actual, message),
            other => panic!("unexpected stdio event: {other:?}"),
        }
        transport.close().await.expect("close stdio transport");
    }

    #[tokio::test]
    async fn double_start_is_rejected() {
        let (a, _b) = InMemoryTransport::create_linked_pair();
        let (tx1, _r1) = mpsc::unbounded_channel();
        let (tx2, _r2) = mpsc::unbounded_channel();
        a.start(tx1).await.unwrap();
        assert!(a.start(tx2).await.is_err());
    }

    #[tokio::test]
    async fn bounded_line_reader_drains_oversized_line_and_recovers_next_frame() {
        let exact = "a".repeat(32);
        let oversized = "SECRET_TOKEN_".to_string() + &"x".repeat(200);
        let next = r#"{"jsonrpc":"2.0","id":2,"result":{"ok":true}}"#;
        let stream = format!("{exact}\n{oversized}\n{next}\n");
        let mut reader = BufReader::with_capacity(7, std::io::Cursor::new(stream.into_bytes()));
        let mut state = BoundedLineState::new(64, Some(1024), false);

        assert_eq!(
            state.next_line(&mut reader).await.unwrap(),
            BoundedLineOutcome::Line(exact.into_bytes())
        );
        assert_eq!(
            state.next_line(&mut reader).await.unwrap(),
            BoundedLineOutcome::Oversized {
                prefix: Vec::new(),
                total_bytes: oversized.len(),
            }
        );
        assert_eq!(
            state.next_line(&mut reader).await.unwrap(),
            BoundedLineOutcome::Line(next.as_bytes().to_vec())
        );
        assert_eq!(
            state.next_line(&mut reader).await.unwrap(),
            BoundedLineOutcome::Eof
        );
    }

    #[tokio::test]
    async fn bounded_line_reader_truncates_stderr_prefix_and_drains_large_line() {
        let oversized_len = 2 * 1024 * 1024;
        let mut stream = Vec::with_capacity(oversized_len + 32);
        stream.extend_from_slice(b"stderr-head-");
        stream.resize(oversized_len, b'z');
        stream.push(b'\n');
        stream.extend_from_slice(b"after-oversized\n");

        let mut reader = BufReader::with_capacity(4096, std::io::Cursor::new(stream));
        let mut state = BoundedLineState::new(128, None, true);

        match state.next_line(&mut reader).await.unwrap() {
            BoundedLineOutcome::Oversized {
                prefix,
                total_bytes,
            } => {
                assert_eq!(prefix.len(), 128);
                assert!(prefix.starts_with(b"stderr-head-"));
                assert_eq!(total_bytes, oversized_len);
            }
            other => panic!("expected oversized stderr line, got {other:?}"),
        }
        assert_eq!(
            state.next_line(&mut reader).await.unwrap(),
            BoundedLineOutcome::Line(b"after-oversized".to_vec())
        );
        assert_eq!(
            state.next_line(&mut reader).await.unwrap(),
            BoundedLineOutcome::Eof
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_transport_drops_oversized_stdout_frame_without_leaking_payload_and_keeps_connection_alive(
    ) {
        let script = r#"
            pad=$(printf '%0300d' 0)
            printf '{"jsonrpc":"2.0","id":1,"result":{"secret":"Bearer super-secret-auth-token-999","pad":"%s"}}\n' "$pad"
            printf '{"jsonrpc":"2.0","id":2,"result":{"ok":true}}\n'
        "#;
        let transport = StdioTransport::new(
            crate::runtime_process::test_runtime_process_context(),
            "/bin/sh".to_string(),
            vec!["-c".to_string(), script.to_string()],
            None,
        )
        .with_frame_limits(256, 4096, 128);
        let (sink, mut events) = mpsc::unbounded_channel();
        transport.start(sink).await.expect("start stdio transport");

        let first = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("oversized error deadline")
            .expect("oversized error event");
        match first {
            TransportEvent::Error(err) => {
                let msg = err.message.try_to_utf8().unwrap();
                assert!(
                    msg.contains("exceeded maximum size"),
                    "unexpected msg: {msg}"
                );
                assert!(
                    !msg.contains("super-secret-auth-token-999") && !msg.contains("Bearer"),
                    "oversized frame error must not echo payload: {msg}"
                );
            }
            other => panic!("expected TransportEvent::Error for oversized frame, got {other:?}"),
        }

        let second = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("follow-up response deadline")
            .expect("follow-up response event");
        match second {
            TransportEvent::Message(msg) => {
                assert_eq!(
                    msg,
                    json!({ "jsonrpc": "2.0", "id": 2, "result": { "ok": true } })
                );
            }
            other => panic!("expected follow-up valid JSON-RPC frame, got {other:?}"),
        }
        transport.close().await.expect("close stdio transport");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_transport_accepts_large_valid_response_under_default_limit() {
        let payload_len = 2 * 1024 * 1024;
        let script = format!(
            "printf '{{\"jsonrpc\":\"2.0\",\"id\":9,\"result\":{{\"blob\":\"'; dd if=/dev/zero bs=1024 count={} 2>/dev/null | tr '\\0' 'a'; printf '\"}}}}\\n'",
            payload_len / 1024
        );
        let transport = StdioTransport::new(
            crate::runtime_process::test_runtime_process_context(),
            "/bin/sh".to_string(),
            vec!["-c".to_string(), script],
            None,
        );
        let (sink, mut events) = mpsc::unbounded_channel();
        transport.start(sink).await.expect("start stdio transport");

        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("large frame deadline")
            .expect("large frame event");
        match event {
            TransportEvent::Message(msg) => {
                assert_eq!(msg["id"], json!(9));
                let blob = msg["result"]["blob"].as_str().unwrap();
                assert_eq!(blob.len_utf16(), payload_len);
            }
            other => panic!("expected large valid frame to succeed, got {other:?}"),
        }
        transport.close().await.expect("close stdio transport");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_transport_closes_stream_when_oversized_frame_exceeds_discard_limit() {
        let script = "printf 'SECRET_UNTERMINATED_'; dd if=/dev/zero bs=512 count=4 2>/dev/null | tr '\\0' 'x'";
        let transport = StdioTransport::new(
            crate::runtime_process::test_runtime_process_context(),
            "/bin/sh".to_string(),
            vec!["-c".to_string(), script.to_string()],
            None,
        )
        .with_frame_limits(64, 256, 64);
        let (sink, mut events) = mpsc::unbounded_channel();
        transport.start(sink).await.expect("start stdio transport");

        let first = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("discard-limit error deadline")
            .expect("discard-limit error event");
        match first {
            TransportEvent::Error(err) => {
                let msg = err.message.try_to_utf8().unwrap();
                assert!(msg.contains("discard limit"), "unexpected msg: {msg}");
                assert!(
                    !msg.contains("SECRET_UNTERMINATED_"),
                    "error must not echo payload: {msg}"
                );
            }
            other => panic!("expected discard-limit TransportEvent::Error, got {other:?}"),
        }

        let second = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("stream close deadline")
            .expect("stream close event");
        assert!(
            matches!(second, TransportEvent::Close),
            "expected TransportEvent::Close after discard limit, got {second:?}"
        );
        transport.close().await.expect("close stdio transport");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdio_transport_handles_oversized_stderr_line_without_blocking_stdout() {
        let script = r#"
            dd if=/dev/zero bs=1024 count=256 2>/dev/null | tr '\0' 'e' >&2
            printf '\nshort-stderr\n' >&2
            printf '{"jsonrpc":"2.0","id":15,"result":{"status":"alive"}}\n'
        "#;
        let transport = StdioTransport::new(
            crate::runtime_process::test_runtime_process_context(),
            "/bin/sh".to_string(),
            vec!["-c".to_string(), script.to_string()],
            None,
        )
        .with_frame_limits(4096, 8192, 64);
        let (sink, mut events) = mpsc::unbounded_channel();
        transport.start(sink).await.expect("start stdio transport");

        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("stdout response after oversized stderr deadline")
            .expect("stdout response event");
        match event {
            TransportEvent::Message(msg) => {
                assert_eq!(
                    msg,
                    json!({ "jsonrpc": "2.0", "id": 15, "result": { "status": "alive" } })
                );
            }
            other => panic!("expected stdout response after oversized stderr, got {other:?}"),
        }
        transport.close().await.expect("close stdio transport");
    }

    #[test]
    fn shared_http_client_reuses_matching_config_and_isolates_distinct_timeouts() {
        // Warm the default remote transport client slot once, then verify repeated
        // HttpTransport::new calls reuse the pooled client without rebuilding.
        let _first = HttpTransport::new("http://127.0.0.1:9/mcp".to_string(), HashMap::new());
        let after_first = shared_http_client_build_count();
        let _second = HttpTransport::new("http://127.0.0.1:9/mcp".to_string(), HashMap::new());
        let _third = HttpTransport::new("http://127.0.0.1:10/mcp".to_string(), HashMap::new());
        assert_eq!(
            shared_http_client_build_count(),
            after_first,
            "repeated HttpTransport::new calls with identical proxy/CA/timeout config must reuse one reqwest::Client"
        );

        // Distinct request timeout allocates its own pooled entry once and reuses it.
        let unique_timeout = Duration::from_millis(12_345);
        let _distinct1 = shared_http_client(HTTP_CONNECT_TIMEOUT, Some(unique_timeout));
        let after_distinct = shared_http_client_build_count();
        assert_eq!(after_distinct, after_first + 1);
        let _distinct2 = shared_http_client(HTTP_CONNECT_TIMEOUT, Some(unique_timeout));
        assert_eq!(shared_http_client_build_count(), after_distinct);
    }
}
