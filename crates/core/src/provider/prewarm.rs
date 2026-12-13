//! Provider transport prewarm: move the DNS + TCP + TLS (+ HTTP/2 ALPN)
//! handshake off the first model request's critical path.
//!
//! ## How it works
//!
//! A background task started at session
//! startup completes the handshake (and a cheap warmup
//! exchange) before the first turn; the first turn CONSUMES the warm
//! transport when ready and silently proceeds cold on timeout/failure.
//! The provider surface is HTTPS+SSE over `reqwest`, so the warmable
//! unit is the per-provider keep-alive connection pool entry:
//!
//! - at session creation a background task probes each resolved provider
//!   endpoint (first-party base, custom base URL / Foundry, Vertex, Bedrock)
//!   through the provider's OWN client, parking a fresh connection in that
//!   client's pool — the first real request then reuses it;
//! - a keep-alive loop re-probes entries before the pool's idle timeout can
//!   evict them, and re-warms after transport failures (expiry/disconnect);
//! - the first turn consumes the prewarm without blocking: if the initial
//!   probe already completed warm it reuses the pooled connection ("hit"); if
//!   the first turn arrives before prewarm starts or while it is still in
//!   flight, the speculative initial probe is skipped/cancelled immediately so
//!   the real turn proceeds without waiting. Prewarm failures NEVER fail a
//!   request;
//! - session shutdown cancels the loop.
//!
//! The whole feature is gated by `config.prewarm` (default on)
//! and emits `debug!` traces
//! for scheduled/hit/miss/expired/re-warm transitions.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::types::provider::ModelProvider;

/// Connect budget retained for callers resolving transport prewarm.
pub const PREWARM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Per-probe HTTP timeout (connect + one round trip).
pub const PREWARM_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// Keep-alive tick cadence while the session is alive.
pub const PREWARM_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(30);
/// Re-warm an entry once its last probe is this old. Must stay comfortably
/// under reqwest/hyper's ~90s pool idle timeout even with one tick of
/// jitter, so the pooled connection never goes stale.
pub const PREWARM_REWARM_AGE: Duration = Duration::from_secs(45);

/// One endpoint's prewarm result.
#[derive(Debug, Clone, PartialEq)]
pub struct PrewarmOutcome {
    pub endpoint: String,
    pub warm: bool,
    pub detail: String,
    pub elapsed_ms: u64,
}

/// The first turn's view of the prewarm.
#[derive(Debug, Clone, PartialEq)]
pub enum PrewarmResolution {
    /// At least one endpoint finished its handshake before the first turn
    /// needed it: the first request reuses the warm pool entry.
    Ready(Vec<PrewarmOutcome>),
    /// The first turn could not use the prewarm; the request proceeds cold.
    Unavailable { status: &'static str },
}

/// Cheap transport probe: one small GET through the provider's own client.
/// ANY HTTP status (even 404) means success — the goal is the completed
/// DNS+TCP+TLS(+ALPN) handshake and the parked keep-alive connection, never
/// the payload. The response body is drained so hyper returns the
/// connection to the pool.
pub async fn probe(client: &reqwest::Client, endpoint: &str) -> PrewarmOutcome {
    let started = Instant::now();
    let outcome = tokio::time::timeout(PREWARM_PROBE_TIMEOUT, async {
        let response = client.get(endpoint).send().await?;
        let _ = response.bytes().await?;
        Ok::<_, reqwest::Error>(())
    })
    .await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    match outcome {
        Ok(Ok(())) => PrewarmOutcome {
            endpoint: endpoint.to_string(),
            warm: true,
            detail: "handshake complete".to_string(),
            elapsed_ms,
        },
        Ok(Err(error)) => PrewarmOutcome {
            endpoint: endpoint.to_string(),
            warm: false,
            detail: format!("transport error: {error}"),
            elapsed_ms,
        },
        Err(_) => PrewarmOutcome {
            endpoint: endpoint.to_string(),
            warm: false,
            detail: format!("probe exceeded {}ms", PREWARM_PROBE_TIMEOUT.as_millis()),
            elapsed_ms,
        },
    }
}

struct PrewarmShared {
    /// Outcomes of the initial probe round (`None` while still warming or skipped).
    initial: Option<Vec<PrewarmOutcome>>,
    /// When the most recent probe round completed (drives re-warm).
    last_probe: Option<Instant>,
    /// Set once a real turn arrives before the speculative initial probe
    /// completes so an unstarted probe is skipped instead of racing the turn.
    turn_arrived: bool,
}

/// A session-scoped transport prewarm: the initial probe plus the
/// keep-alive loop, cancellable at session shutdown.
pub struct TransportPrewarm {
    task: JoinHandle<()>,
    cancel: CancellationToken,
    initial_cancel: CancellationToken,
    shared: Arc<Mutex<PrewarmShared>>,
    ready: Arc<tokio::sync::Notify>,
    started_at: Instant,
}

impl TransportPrewarm {
    /// Spawn the startup prewarm for one provider. Returns `None` when the
    /// provider exposes no HTTP endpoints to warm (e.g. test doubles).
    pub fn schedule(provider: Arc<dyn ModelProvider>) -> Option<Self> {
        if !provider.has_prewarm_endpoints() {
            debug!("transport prewarm: not scheduled (provider exposes no http endpoints)");
            return None;
        }
        let cancel = CancellationToken::new();
        let initial_cancel = CancellationToken::new();
        let shared = Arc::new(Mutex::new(PrewarmShared {
            initial: None,
            last_probe: None,
            turn_arrived: false,
        }));
        let ready = Arc::new(tokio::sync::Notify::new());
        let task = {
            let cancel = cancel.clone();
            let initial_cancel = initial_cancel.clone();
            let shared = shared.clone();
            let ready = ready.clone();
            tokio::spawn(async move {
                let skip_initial = {
                    let mut state = shared.lock().unwrap_or_else(|e| e.into_inner());
                    if state.turn_arrived {
                        state.last_probe.get_or_insert_with(Instant::now);
                        true
                    } else {
                        false
                    }
                };
                if skip_initial || cancel.is_cancelled() || initial_cancel.is_cancelled() {
                    debug!("transport prewarm: skipped initial probe (turn arrived first)");
                    ready.notify_waiters();
                } else {
                    let maybe_outcomes = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        _ = initial_cancel.cancelled() => None,
                        outcomes = provider.prewarm_transport() => Some(outcomes),
                    };
                    match maybe_outcomes {
                        Some(outcomes) => {
                            for outcome in &outcomes {
                                if outcome.warm {
                                    debug!(
                                        endpoint = %outcome.endpoint,
                                        elapsed_ms = outcome.elapsed_ms,
                                        "transport prewarm: warm"
                                    );
                                } else {
                                    debug!(
                                        endpoint = %outcome.endpoint,
                                        detail = %outcome.detail,
                                        "transport prewarm: failed (silent degrade)"
                                    );
                                }
                            }
                            {
                                let mut state = shared.lock().unwrap_or_else(|e| e.into_inner());
                                state.initial = Some(outcomes);
                                state.last_probe = Some(Instant::now());
                            }
                            ready.notify_waiters();
                        }
                        None => {
                            debug!(
                                "transport prewarm: cancelled in-flight initial probe (turn arrived)"
                            );
                            {
                                let mut state = shared.lock().unwrap_or_else(|e| e.into_inner());
                                state.last_probe.get_or_insert_with(Instant::now);
                            }
                            ready.notify_waiters();
                        }
                    }
                }

                // Keep-alive loop: re-probe entries that are old enough to be
                // at risk of pool idle eviction; this also re-warms after a
                // disconnect or a failed initial round.
                loop {
                    let tick = tokio::time::sleep(PREWARM_KEEP_ALIVE_INTERVAL);
                    tokio::select! {
                        _ = cancel.cancelled() => {
                            debug!("transport prewarm: keep-alive cancelled (session shutdown)");
                            break;
                        }
                        _ = tick => {
                            let due = shared
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .last_probe
                                .is_some_and(|at| at.elapsed() >= PREWARM_REWARM_AGE);
                            if !due {
                                continue;
                            }
                            debug!("transport prewarm: re-warming aged entries");
                            let outcomes = tokio::select! {
                                biased;
                                _ = cancel.cancelled() => {
                                    debug!("transport prewarm: re-warm cancelled (session shutdown)");
                                    break;
                                }
                                outcomes = provider.prewarm_transport() => outcomes,
                            };
                            for outcome in &outcomes {
                                if outcome.warm {
                                    debug!(
                                        endpoint = %outcome.endpoint,
                                        elapsed_ms = outcome.elapsed_ms,
                                        "transport prewarm: re-warm ok"
                                    );
                                } else {
                                    debug!(
                                        endpoint = %outcome.endpoint,
                                        detail = %outcome.detail,
                                        "transport prewarm: re-warm failed (silent degrade)"
                                    );
                                }
                            }
                            shared
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .last_probe = Some(Instant::now());
                        }
                    }
                }
            })
        };
        debug!("transport prewarm: scheduled");
        Some(Self {
            task,
            cancel,
            initial_cancel,
            shared,
            ready,
            started_at: Instant::now(),
        })
    }

    /// Skip an unstarted speculative initial probe or cancel one still in
    /// flight when a real turn arrives first. Already-completed warm results
    /// are preserved so the turn still reuses the warm connection pool.
    pub fn skip_if_pending(&self) {
        let should_cancel = {
            let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            if state.initial.is_some() {
                false
            } else {
                state.turn_arrived = true;
                state.last_probe.get_or_insert_with(Instant::now);
                true
            }
        };
        if should_cancel {
            self.initial_cancel.cancel();
            self.ready.notify_waiters();
        }
    }

    /// The first turn's non-blocking consumption point: reuse a completed warm
    /// probe immediately, or skip/cancel any pending speculative probe so the
    /// real turn never blocks waiting for prewarm.
    pub async fn resolve(&self, _timeout: Duration) -> PrewarmResolution {
        let initial = {
            let mut state = self.shared.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(outcomes) = state.initial.clone() {
                Some(outcomes)
            } else {
                state.turn_arrived = true;
                state.last_probe.get_or_insert_with(Instant::now);
                None
            }
        };
        match initial {
            Some(outcomes) if outcomes.iter().any(|outcome| outcome.warm) => {
                debug!(
                    age_ms = self.started_at.elapsed().as_millis() as u64,
                    "transport prewarm: hit (first request reuses the warm connection)"
                );
                PrewarmResolution::Ready(outcomes)
            }
            Some(_) => {
                debug!("transport prewarm: miss (failed)");
                PrewarmResolution::Unavailable { status: "failed" }
            }
            None => {
                self.initial_cancel.cancel();
                self.ready.notify_waiters();
                debug!(
                    "transport prewarm: skipped (real turn arrived before initial probe completed)"
                );
                PrewarmResolution::Unavailable { status: "skipped" }
            }
        }
    }

    #[cfg(test)]
    async fn wait_initial_for_test(&self, timeout: Duration) {
        let notified = self.ready.notified();
        if self
            .shared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .initial
            .is_some()
        {
            return;
        }
        let _ = tokio::time::timeout(timeout, notified).await;
    }

    /// Stop the keep-alive loop (session shutdown).
    pub fn cancel(&self) {
        self.initial_cancel.cancel();
        self.cancel.cancel();
        self.task.abort();
    }
}

impl Drop for TransportPrewarm {
    fn drop(&mut self) {
        self.initial_cancel.cancel();
        self.cancel.cancel();
        self.task.abort();
    }
}

/// Origin root (`scheme://host[:port]/`) of an absolute endpoint URL: the
/// cheapest same-origin probe target. WebSocket schemes (`ws`/`wss`) are
/// normalized to their HTTP upgrade equivalents (`http`/`https`). Unparseable
/// values pass through so the probe itself reports the transport error.
pub fn endpoint_origin(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(parsed) => {
            let scheme = match parsed.scheme() {
                "wss" => "https",
                "ws" => "http",
                other => other,
            };
            let mut origin = format!("{scheme}://{}", parsed.host_str().unwrap_or(""));
            if let Some(port) = parsed.port() {
                origin.push(':');
                origin.push_str(&port.to_string());
            }
            origin.push('/');
            origin
        }
        Err(_) => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;

    /// Minimal HTTP/1.1 keep-alive server: every accepted socket gets an id;
    /// every request is answered with a tiny body and the connection id is
    /// recorded per request, so tests can prove pooling reuse.
    struct ProbeServer {
        addr: std::net::SocketAddr,
        requests: Arc<StdMutex<Vec<usize>>>,
        connections: Arc<AtomicUsize>,
        shutdown: Option<std::sync::mpsc::Sender<()>>,
        join: Option<std::thread::JoinHandle<()>>,
    }

    impl ProbeServer {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let requests = Arc::new(StdMutex::new(Vec::new()));
            let connections = Arc::new(AtomicUsize::new(0));
            let (tx, rx) = std::sync::mpsc::channel::<()>();
            let requests_clone = requests.clone();
            let connections_clone = connections.clone();
            let join = std::thread::spawn(move || {
                listener.set_nonblocking(true).unwrap();
                let mut next_conn = 0_usize;
                let mut open: Vec<(std::net::TcpStream, usize)> = Vec::new();
                'outer: loop {
                    if rx.try_recv().is_ok() {
                        break 'outer;
                    }
                    // WouldBlock when idle; EINTR / ECONNABORTED under load.
                    // Neither invalidates the listener, so keep looping — exit is
                    // owned solely by the shutdown channel.
                    if let Ok((stream, _)) = listener.accept() {
                        // `accept` inherits the listener's nonblocking flag on
                        // BSD/macOS, which would make `set_read_timeout` below a
                        // no-op and turn every not-yet-arrived request into a
                        // WouldBlock error. The polling loop needs a blocking
                        // socket with a short read timeout instead.
                        let _ = stream.set_nonblocking(false);
                        let id = next_conn;
                        next_conn += 1;
                        connections_clone.fetch_add(1, Ordering::SeqCst);
                        open.push((stream, id));
                    }
                    let mut still_open = Vec::new();
                    for (mut stream, id) in open {
                        stream
                            .set_read_timeout(Some(Duration::from_millis(5)))
                            .unwrap();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let mut request_line = String::new();
                        match reader.read_line(&mut request_line) {
                            Ok(0) => continue, // closed
                            Ok(_) => {
                                // Drain headers.
                                let mut line = String::new();
                                loop {
                                    line.clear();
                                    match reader.read_line(&mut line) {
                                        Ok(0) | Err(_) => break,
                                        Ok(_) if line == "\r\n" => break,
                                        Ok(_) => {}
                                    }
                                }
                                if request_line.starts_with("GET") {
                                    requests_clone.lock().unwrap().push(id);
                                    let body = b"ok";
                                    let _ = stream.write_all(
                                        format!(
                                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n",
                                            body.len()
                                        )
                                        .as_bytes(),
                                    );
                                    let _ = stream.write_all(body);
                                    let _ = stream.flush();
                                }
                                still_open.push((stream, id));
                            }
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                                still_open.push((stream, id));
                            }
                            Err(_) => {}
                        }
                    }
                    open = still_open;
                    std::thread::sleep(Duration::from_millis(2));
                    if next_conn > 0
                        && open.is_empty()
                        && connections_clone.load(Ordering::SeqCst) > 0
                    {
                        // Keep serving until shutdown (connections may close).
                        if requests_clone.lock().unwrap().len() > 8 {
                            break 'outer;
                        }
                    }
                }
            });
            Self {
                addr,
                requests,
                connections,
                shutdown: Some(tx),
                join: Some(join),
            }
        }

        fn url(&self) -> String {
            format!("http://{}/", self.addr)
        }
    }

    impl Drop for ProbeServer {
        fn drop(&mut self) {
            if let Some(tx) = self.shutdown.take() {
                let _ = tx.send(());
            }
            if let Some(join) = self.join.take() {
                let _ = join.join();
            }
        }
    }

    fn test_capabilities() -> crate::types::provider::ProviderCapabilities {
        crate::types::provider::ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 200_000,
            max_output_tokens: 8_192,
            native_pdf: false,
            vision: false,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    #[tokio::test]
    async fn probe_warms_and_a_second_request_reuses_the_pooled_connection() {
        let server = ProbeServer::start();
        let client = reqwest::Client::new();

        let outcome = probe(&client, &server.url()).await;
        assert!(outcome.warm, "probe must succeed: {outcome:?}");

        // The follow-up request through the same client must land on the
        // SAME accepted socket — proof that the prewarm connection is
        // pooled and reused (the whole point of prewarming).
        let second = client.get(server.url()).send().await.unwrap();
        let _ = second.bytes().await.unwrap();

        let requests = server.requests.lock().unwrap().clone();
        assert_eq!(requests.len(), 2, "server saw {requests:?}");
        assert_eq!(
            requests[0], requests[1],
            "both requests must share one keep-alive connection"
        );
        assert_eq!(server.connections.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn probe_reports_transport_failure_without_throwing() {
        // 127.0.0.1:1 is closed by definition on loopback.
        let client = reqwest::Client::new();
        let outcome = probe(&client, "http://127.0.0.1:1/").await;
        assert!(!outcome.warm);
        assert!(outcome.detail.contains("transport error"), "{outcome:?}");
    }

    #[tokio::test]
    async fn resolve_is_ready_after_a_successful_initial_round() {
        let server = ProbeServer::start();
        struct WarmProvider(String);
        impl crate::types::provider::ModelProvider for WarmProvider {
            fn info(&self) -> &crate::types::provider::ProviderInfo {
                static INFO: std::sync::LazyLock<crate::types::provider::ProviderInfo> =
                    std::sync::LazyLock::new(|| crate::types::provider::ProviderInfo {
                        name: crate::runtime_values::RuntimeString::from("test"),
                        base_url: None,
                        env_key: None,
                        default_model: crate::runtime_values::RuntimeString::from("m"),
                    });
                &INFO
            }
            fn capabilities(
                &self,
                _model: &crate::runtime_values::RuntimeString,
            ) -> crate::types::provider::ProviderCapabilities {
                test_capabilities()
            }
            fn stream(
                &self,
                _req: crate::types::provider::ModelRequest,
                _signal: crate::types::abort::AbortSignal,
            ) -> crate::types::provider::ModelStream {
                panic!("stream is unused in prewarm tests")
            }
            fn has_prewarm_endpoints(&self) -> bool {
                true
            }
            fn prewarm_transport(
                &self,
            ) -> crate::types::tool::BoxFuture<'static, Vec<PrewarmOutcome>> {
                let url = self.0.clone();
                Box::pin(async move {
                    let client = reqwest::Client::new();
                    vec![probe(&client, &url).await]
                })
            }
        }
        let prewarm =
            TransportPrewarm::schedule(Arc::new(WarmProvider(server.url()))).expect("scheduled");
        prewarm.wait_initial_for_test(PREWARM_CONNECT_TIMEOUT).await;
        let resolution = prewarm.resolve(PREWARM_CONNECT_TIMEOUT).await;
        match resolution {
            PrewarmResolution::Ready(outcomes) => {
                assert_eq!(outcomes.len(), 1);
                assert!(outcomes[0].warm);
            }
            other => panic!("expected Ready, got {other:?}"),
        }
        prewarm.cancel();
    }

    #[tokio::test]
    async fn resolve_reports_failure_after_a_failed_initial_round() {
        struct ColdProvider;
        impl crate::types::provider::ModelProvider for ColdProvider {
            fn info(&self) -> &crate::types::provider::ProviderInfo {
                static INFO: std::sync::LazyLock<crate::types::provider::ProviderInfo> =
                    std::sync::LazyLock::new(|| crate::types::provider::ProviderInfo {
                        name: crate::runtime_values::RuntimeString::from("test"),
                        base_url: None,
                        env_key: None,
                        default_model: crate::runtime_values::RuntimeString::from("m"),
                    });
                &INFO
            }
            fn capabilities(
                &self,
                _model: &crate::runtime_values::RuntimeString,
            ) -> crate::types::provider::ProviderCapabilities {
                test_capabilities()
            }
            fn stream(
                &self,
                _req: crate::types::provider::ModelRequest,
                _signal: crate::types::abort::AbortSignal,
            ) -> crate::types::provider::ModelStream {
                panic!("stream is unused in prewarm tests")
            }
            fn has_prewarm_endpoints(&self) -> bool {
                true
            }
            fn prewarm_transport(
                &self,
            ) -> crate::types::tool::BoxFuture<'static, Vec<PrewarmOutcome>> {
                Box::pin(async {
                    let client = reqwest::Client::new();
                    vec![probe(&client, "http://127.0.0.1:1/").await]
                })
            }
        }
        let prewarm = TransportPrewarm::schedule(Arc::new(ColdProvider)).expect("scheduled");
        prewarm.wait_initial_for_test(PREWARM_CONNECT_TIMEOUT).await;
        let resolution = prewarm.resolve(PREWARM_CONNECT_TIMEOUT).await;
        assert_eq!(
            resolution,
            PrewarmResolution::Unavailable { status: "failed" }
        );
        prewarm.cancel();
    }

    #[tokio::test]
    async fn resolve_skips_in_flight_probe_without_blocking() {
        struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        struct SlowProvider {
            started: Arc<tokio::sync::Notify>,
            dropped: Arc<std::sync::atomic::AtomicBool>,
        }
        impl crate::types::provider::ModelProvider for SlowProvider {
            fn info(&self) -> &crate::types::provider::ProviderInfo {
                static INFO: std::sync::LazyLock<crate::types::provider::ProviderInfo> =
                    std::sync::LazyLock::new(|| crate::types::provider::ProviderInfo {
                        name: crate::runtime_values::RuntimeString::from("test"),
                        base_url: None,
                        env_key: None,
                        default_model: crate::runtime_values::RuntimeString::from("m"),
                    });
                &INFO
            }
            fn capabilities(
                &self,
                _model: &crate::runtime_values::RuntimeString,
            ) -> crate::types::provider::ProviderCapabilities {
                test_capabilities()
            }
            fn stream(
                &self,
                _req: crate::types::provider::ModelRequest,
                _signal: crate::types::abort::AbortSignal,
            ) -> crate::types::provider::ModelStream {
                panic!("stream is unused in prewarm tests")
            }
            fn has_prewarm_endpoints(&self) -> bool {
                true
            }
            fn prewarm_transport(
                &self,
            ) -> crate::types::tool::BoxFuture<'static, Vec<PrewarmOutcome>> {
                let started = self.started.clone();
                let dropped = self.dropped.clone();
                Box::pin(async move {
                    let _flag = DropFlag(dropped);
                    started.notify_one();
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    vec![]
                })
            }
        }
        let started = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let prewarm = TransportPrewarm::schedule(Arc::new(SlowProvider {
            started: started.clone(),
            dropped: dropped.clone(),
        }))
        .expect("scheduled");
        tokio::time::timeout(Duration::from_secs(2), started.notified())
            .await
            .expect("probe should start");
        let begin = Instant::now();
        let resolution = prewarm.resolve(PREWARM_CONNECT_TIMEOUT).await;
        let elapsed = begin.elapsed();
        assert_eq!(
            resolution,
            PrewarmResolution::Unavailable { status: "skipped" }
        );
        assert!(
            elapsed < Duration::from_millis(200),
            "resolve must not block on an in-flight speculative probe (took {elapsed:?})"
        );
        // Yield briefly so the background task observes initial_cancel and drops the future.
        for _ in 0..20 {
            if dropped.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "in-flight speculative probe must be cancelled when a real turn arrives"
        );
        prewarm.cancel();
    }

    #[tokio::test]
    async fn resolve_skips_unstarted_speculative_probe_when_turn_arrives_first() {
        struct CountingProvider {
            calls: Arc<AtomicUsize>,
        }
        impl crate::types::provider::ModelProvider for CountingProvider {
            fn info(&self) -> &crate::types::provider::ProviderInfo {
                static INFO: std::sync::LazyLock<crate::types::provider::ProviderInfo> =
                    std::sync::LazyLock::new(|| crate::types::provider::ProviderInfo {
                        name: crate::runtime_values::RuntimeString::from("test"),
                        base_url: None,
                        env_key: None,
                        default_model: crate::runtime_values::RuntimeString::from("m"),
                    });
                &INFO
            }
            fn capabilities(
                &self,
                _model: &crate::runtime_values::RuntimeString,
            ) -> crate::types::provider::ProviderCapabilities {
                test_capabilities()
            }
            fn stream(
                &self,
                _req: crate::types::provider::ModelRequest,
                _signal: crate::types::abort::AbortSignal,
            ) -> crate::types::provider::ModelStream {
                panic!("stream is unused in prewarm tests")
            }
            fn has_prewarm_endpoints(&self) -> bool {
                true
            }
            fn prewarm_transport(
                &self,
            ) -> crate::types::tool::BoxFuture<'static, Vec<PrewarmOutcome>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { vec![] })
            }
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let prewarm = TransportPrewarm::schedule(Arc::new(CountingProvider {
            calls: calls.clone(),
        }))
        .expect("scheduled");
        // Real turn arrives immediately before the spawned task gets polled.
        prewarm.skip_if_pending();
        let resolution = prewarm.resolve(PREWARM_CONNECT_TIMEOUT).await;
        assert_eq!(
            resolution,
            PrewarmResolution::Unavailable { status: "skipped" }
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "speculative prewarm must be skipped when a real turn arrived first"
        );
        prewarm.cancel();
    }

    #[tokio::test]
    async fn schedule_is_skipped_for_providers_without_http_endpoints() {
        struct BareProvider;
        impl crate::types::provider::ModelProvider for BareProvider {
            fn info(&self) -> &crate::types::provider::ProviderInfo {
                static INFO: std::sync::LazyLock<crate::types::provider::ProviderInfo> =
                    std::sync::LazyLock::new(|| crate::types::provider::ProviderInfo {
                        name: crate::runtime_values::RuntimeString::from("test"),
                        base_url: None,
                        env_key: None,
                        default_model: crate::runtime_values::RuntimeString::from("m"),
                    });
                &INFO
            }
            fn capabilities(
                &self,
                _model: &crate::runtime_values::RuntimeString,
            ) -> crate::types::provider::ProviderCapabilities {
                test_capabilities()
            }
            fn stream(
                &self,
                _req: crate::types::provider::ModelRequest,
                _signal: crate::types::abort::AbortSignal,
            ) -> crate::types::provider::ModelStream {
                panic!("stream is unused in prewarm tests")
            }
        }
        assert!(TransportPrewarm::schedule(Arc::new(BareProvider)).is_none());
    }

    #[test]
    fn endpoint_origin_extracts_scheme_host_and_port() {
        assert_eq!(
            endpoint_origin("https://api.anthropic.com/v1/messages"),
            "https://api.anthropic.com/"
        );
        assert_eq!(
            endpoint_origin("http://127.0.0.1:8080/v1/chat"),
            "http://127.0.0.1:8080/"
        );
        assert_eq!(
            endpoint_origin("https://us-east5-aiplatform.googleapis.com/v1/projects/p/x"),
            "https://us-east5-aiplatform.googleapis.com/"
        );
        assert_eq!(
            endpoint_origin("wss://chatgpt.com/backend-api/codex/responses"),
            "https://chatgpt.com/"
        );
        assert_eq!(
            endpoint_origin("ws://127.0.0.1:9000/responses"),
            "http://127.0.0.1:9000/"
        );
        assert_eq!(endpoint_origin("not a url"), "not a url");
    }
}
