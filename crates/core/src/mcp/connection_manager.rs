//! Owns a set of MCP server connections, aggregates their tools, and exposes
//! their states. Connection is parallel and fault-tolerant: one server failing
//! never blocks the others. Configs are retained so dropped/failed connections
//! can be re-dialed with backoff (supervision).

use crate::mcp::client::{
    authorization_revoked_client, connect_mcp_server, failed_client, ConnectMcpOptions,
    ManagedClient,
};
use crate::mcp::credential_store::CredentialStore;
use crate::mcp::runtime_snapshot::{mcp_runtime_snapshot_from_clients, McpRuntimeSnapshot};
use crate::mcp::types::{
    McpConnectionState, McpServerConfig, McpServerStatusUpdate, McpStatusObserverSlot,
};
use crate::runtime_process::RuntimeProcessContext;
use crate::runtime_values::{RuntimePath, RuntimeString};
use crate::types::errors::ToolError;
use crate::types::json::Json;
use crate::types::permission::PermissionResult;
use crate::types::tool::{
    McpResourceContent, PathTargets, PermissionPathKind, Tool, ToolContext, ToolExposure,
    ToolProgress, ToolResult, ValidationResult,
};
use async_trait::async_trait;
use futures::FutureExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Construction options for [`McpConnectionManager`].
#[derive(Default, Clone)]
pub struct McpConnectionManagerOptions {
    pub credential_store: Option<Arc<dyn CredentialStore>>,
    /// Forwarded to each `connect_mcp_server` call.
    pub connect_timeout_ms: Option<u64>,
    pub call_timeout_ms: Option<u64>,
    /// Complete dial options. Explicit legacy fields above override matching
    /// fields when present so existing callers remain source-compatible.
    pub connect_options: Option<ConnectMcpOptions>,
    /// Receives every lifecycle transition. Absent by default: an embedder that
    /// does not render connection status should not pay for the notifications.
    pub status_observer: Option<Arc<McpStatusObserverSlot>>,
}

/// Backoff policy for [`McpConnectionManager::reconnect_all_failed`].
#[derive(Default, Clone)]
pub struct ReconnectOptions {
    pub max_attempts: Option<u32>,
    pub base_delay_ms: Option<u64>,
    pub max_delay_ms: Option<u64>,
}

/// A resource advertised by a ready client, tagged with its server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaggedResource {
    pub server: String,
    pub uri: RuntimeString,
    pub name: Option<RuntimeString>,
    pub mime_type: Option<RuntimeString>,
}

struct Entry {
    config: McpServerConfig,
    client: ManagedClient,
}

fn same_connection_identity(left: &McpServerConfig, right: &McpServerConfig) -> bool {
    fn connection_config(mut config: McpServerConfig) -> McpServerConfig {
        let options = match &mut config {
            McpServerConfig::Stdio { options, .. }
            | McpServerConfig::Http { options, .. }
            | McpServerConfig::Sse { options, .. }
            | McpServerConfig::InProcess { options, .. }
            | McpServerConfig::HostManaged { options, .. } => options,
        };
        options.native_origin = None;
        if options.protocol == Some(crate::mcp::types::McpProtocolMode::Auto) {
            options.protocol = None;
        }
        options.enabled = None;
        options.required = None;
        options.startup_timeout_ms = None;
        options.always_load = None;
        options.supports_parallel_tool_calls = None;
        options.enabled_tools = None;
        options.disabled_tools = None;
        config
    }
    connection_config(left.clone()) == connection_config(right.clone())
}

/// Owns a set of MCP server connections, aggregates their tools, and exposes
/// their states.
pub struct McpConnectionManager {
    /// Name-keyed connections in insertion order (upsert keeps a name's slot).
    entries: Vec<(String, Entry)>,
    connect_opts: ConnectMcpOptions,
    initialized: bool,
    status_observer: Option<Arc<McpStatusObserverSlot>>,
}

impl McpConnectionManager {
    pub fn new(process_context: RuntimeProcessContext, opts: McpConnectionManagerOptions) -> Self {
        let mut connect_opts = opts
            .connect_options
            .unwrap_or_else(|| ConnectMcpOptions::new(process_context.clone()));
        connect_opts.process_context = process_context;
        if opts.credential_store.is_some() {
            connect_opts.credential_store = opts.credential_store;
        }
        if opts.connect_timeout_ms.is_some() {
            connect_opts.connect_timeout_ms = opts.connect_timeout_ms;
        }
        if opts.call_timeout_ms.is_some() {
            connect_opts.call_timeout_ms = opts.call_timeout_ms;
        }
        Self {
            entries: Vec::new(),
            connect_opts,
            initialized: false,
            status_observer: opts.status_observer,
        }
    }

    /// Report one transition to the host, if it installed a sink.
    ///
    /// Emitted from the transitions THEMSELVES rather than derived by diffing
    /// snapshots: a dial that fails and is re-dialed passes through the same
    /// end state twice, and a diff cannot tell that apart from nothing having
    /// happened.
    fn announce(&self, server_name: &str, client: &ManagedClient) {
        let Some(observer) = &self.status_observer else {
            return;
        };
        observer.notify(McpServerStatusUpdate {
            server_name: RuntimeString::from(server_name),
            state: client.state,
            auth_status: client.auth_status,
            failure_reason: client.failure_reason,
            error: client.error.clone(),
        });
    }

    /// Report a transition that has no client behind it (the pre-dial
    /// `connecting`, and the post-teardown `closed`).
    fn announce_state(&self, server_name: &str, state: McpConnectionState) {
        let Some(observer) = &self.status_observer else {
            return;
        };
        observer.notify(McpServerStatusUpdate {
            server_name: RuntimeString::from(server_name),
            state,
            auth_status: crate::mcp::oauth_provider::McpAuthStatus::Unsupported,
            failure_reason: None,
            error: None,
        });
    }

    /// Refresh per-attempt context before a lazy connect or reconnect. Stable
    /// credential/handler options remain owned by the manager.
    pub fn set_connection_context(
        &mut self,
        cwd: Option<RuntimePath>,
        signal: Option<crate::types::abort::AbortSignal>,
    ) {
        self.connect_opts.cwd = cwd;
        self.connect_opts.signal = signal;
    }

    /// Connect to all configured servers in parallel. Tolerant: rejected
    /// connections are recorded as failed clients rather than propagated. May be
    /// called more than once to add further servers; existing clients are kept.
    /// A config the user turned OFF (`enabled: false`) is dropped here rather
    /// than dialed: the enable state travels with the config, so a host that
    /// only writes the file cannot end up with a running server it disabled.
    pub async fn connect_all(&mut self, configs: Vec<McpServerConfig>) {
        self.connect_all_publishing(configs, Arc::new(|_| {})).await;
    }

    /// Connect all configured servers in parallel, publishing a full config-ordered
    /// client set to `publication` EVERY TIME one server settles — not only once
    /// the whole batch finishes. A host that renders or gates per-server (e.g. a
    /// session waiting for exactly one namespace) can act on the first ready row
    /// while the rest are still dialing.
    ///
    /// Semantics:
    /// - Servers disabled in config, and names already managed, are skipped, so a
    ///   second call only adds new servers.
    /// - Before any dial starts, every NEW server is inserted as a `Connecting`
    ///   placeholder row and one publication fires, so a snapshot taken at t=0
    ///   shows every pending name with its config instead of nothing.
    /// - Each settled dial REPLACES its placeholder row (the fresh row owns the
    ///   connection handles its listeners point at) and every publish carries a
    ///   full snapshot, so hosts read the current state by re-snapshotting rather
    ///   than holding a stale connecting clone.
    /// - Publications carry the full managed set in CONFIG order (the order of the
    ///   input list for new servers, existing rows keeping their slots), never
    ///   completion order, so a consumer reconciling by position sees a stable
    ///   frame regardless of which server answered first.
    /// - `initialized` flips true when the method returns, i.e. after every dial
    ///   has settled; publications before that are partial by design.
    /// - The callback runs synchronously on this task between dials' publish
    ///   points; it must be cheap and non-blocking (swap a snapshot, notify a
    ///   watch channel). It observes both ready and still-connecting rows, and
    ///   every row carries its config, so the parent can reconcile against the
    ///   full expected set without holding the manager lock.
    pub async fn connect_all_publishing(
        &mut self,
        configs: Vec<McpServerConfig>,
        publication: Arc<dyn Fn(Vec<ManagedClient>) + Send + Sync>,
    ) {
        let configs = configs
            .into_iter()
            .filter(McpServerConfig::is_enabled)
            .filter(|config| self.get_entry(config.name()).is_none())
            .collect::<Vec<_>>();
        // `connecting` goes out for every server BEFORE the parallel dial: it is
        // the only window in which a host can honestly show "starting", and it is
        // long (a cold stdio server is seconds). Without it the page has to pick
        // between showing nothing and showing "failed" for a server that is fine.
        for config in &configs {
            self.announce_state(config.name(), McpConnectionState::Connecting);
        }
        // Placeholder rows land FIRST so the opening publication already contains
        // every pending name; dials then replace them in place as they settle.
        for config in &configs {
            let name = config.name().to_string();
            let placeholder = ManagedClient::connecting_client(config);
            self.set_entry(
                name,
                Entry {
                    config: config.clone(),
                    client: placeholder,
                },
            );
        }
        if !configs.is_empty() {
            publication(self.clients());
        }
        let opts = self.connect_opts.clone();
        // Bare futures (no spawn): the caller's abort signal and the connect
        // pipeline's own per-phase deadlines remain the only cancellation paths.
        // `catch_unwind` settles a panicking dial as a real `Failed` row instead
        // of parking its placeholder in `connecting` forever. The config travels
        // OUTSIDE the caught future so a panic still yields the server identity.
        let mut dials = futures::stream::FuturesUnordered::new();
        for config in configs {
            let opts = opts.clone();
            dials.push(async move {
                // The dial borrows the config, so it runs INSIDE the caught
                // future and the identity travels out with it either way.
                let outcome = std::panic::AssertUnwindSafe(connect_mcp_server(&config, &opts))
                    .catch_unwind()
                    .await;
                (config, outcome)
            });
        }
        while let Some(settled) = futures::StreamExt::next(&mut dials).await {
            let (config, client) = match settled {
                (config, Ok(client)) => (config, client),
                (config, Err(panic)) => {
                    let detail = panic
                        .downcast_ref::<&str>()
                        .map(|s| s.to_string())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "unknown panic payload".to_string());
                    tracing::error!("MCP dial panicked: {detail}");
                    let name = config.name().to_string();
                    (config, failed_client(&name))
                }
            };
            let name = config.name().to_string();
            self.announce(&name, &client);
            // Replace the placeholder with the settled row: its push listeners,
            // lazy/recoverable wrappers and catalog cells all point at ITS OWN
            // state, so a later notification or refresh mutates what this manager
            // now holds (an in-place field merge would strand those callbacks on
            // the discarded row). `set_entry` keeps the slot's position, so the
            // published snapshot stays in config order.
            self.set_entry(name, Entry { config, client });
            publication(self.clients());
        }
        self.initialized = true;
    }

    async fn dial(&mut self, config: McpServerConfig, bypass_needs_auth_cache: bool) {
        let mut opts = self.connect_opts.clone();
        if bypass_needs_auth_cache {
            opts.skip_needs_auth_cache = Some(true);
            opts.skip_tool_catalog_cache = Some(true);
        }
        self.announce_state(config.name(), McpConnectionState::Connecting);
        let client = connect_mcp_server(&config, &opts).await;
        let name = config.name().to_string();
        self.announce(&name, &client);
        self.set_entry(name, Entry { config, client });
    }

    /// All resources advertised by ready clients, tagged with their server.
    pub fn resources(&self) -> Vec<TaggedResource> {
        let mut out: Vec<TaggedResource> = Vec::new();
        for (name, entry) in &self.entries {
            if entry.client.state != McpConnectionState::Ready {
                continue;
            }
            for r in &entry.client.resources {
                out.push(TaggedResource {
                    server: name.clone(),
                    uri: r.uri.clone(),
                    name: r.name.clone(),
                    mime_type: r.mime_type.clone(),
                });
            }
        }
        out
    }

    /// Read a resource from a specific server.
    pub async fn read_resource(
        &self,
        server: &str,
        uri: &RuntimeString,
    ) -> Vec<McpResourceContent> {
        match self.get_entry(server) {
            Some(entry) if entry.client.state == McpConnectionState::Ready => {
                entry.client.read_resource(uri).await
            }
            _ => Vec::new(),
        }
    }

    /// Host-driven tool call on a named server. `not_found` when the server is
    /// not managed; the ready-state gate lives in the client itself.
    pub async fn call_tool(
        &self,
        server: &str,
        tool: &RuntimeString,
        args: crate::types::json::Json,
        signal: Option<crate::types::abort::AbortSignal>,
    ) -> Result<crate::mcp::types::McpCallResult, RuntimeString> {
        match self.get_entry(server) {
            Some(entry) => entry.client.call_tool(tool, args, signal).await,
            None => Err(RuntimeString::from(format!(
                "not_found: MCP server '{server}'"
            ))),
        }
    }

    /// Render a named prompt on a named server. `not_found` when the server is
    /// not managed.
    pub async fn get_prompt(
        &self,
        server: &str,
        name: &RuntimeString,
        args: Option<crate::runtime_values::RuntimeObject>,
    ) -> Result<RuntimeString, RuntimeString> {
        match self.get_entry(server) {
            Some(entry) => Ok(entry.client.get_prompt(name, args).await),
            None => Err(RuntimeString::from(format!(
                "not_found: MCP server '{server}'"
            ))),
        }
    }

    /// Re-dial one server (closing any prior connection first).
    pub async fn reconnect(&mut self, server_name: &str) -> McpConnectionState {
        let (config, client) = match self.get_entry(server_name) {
            None => return McpConnectionState::Closed,
            Some(e) => (e.config.clone(), e.client.clone()),
        };
        client.close().await;
        self.dial(config, true).await;
        self.get_entry(server_name)
            .map(|e| e.client.state)
            .unwrap_or(McpConnectionState::Failed)
    }

    /// Re-dial servers whose prior connection attempt was aborted by turn
    /// cancellation (`McpConnectionState::Cancelled`) before settling.
    pub async fn reconnect_cancelled(&mut self) -> bool {
        self.reconnect_cancelled_publishing(Arc::new(|_| {})).await
    }

    /// Publishing variant of [`Self::reconnect_cancelled`]: each re-dialed server
    /// replaces its row and fires `publication` with the full config-ordered
    /// snapshot as soon as IT settles, so a host waiting on one namespace does not
    /// block on the slowest server in the batch. Same replace-on-settle semantics
    /// as [`Self::connect_all_publishing`]. Returns whether any server was
    /// re-dialed.
    pub async fn reconnect_cancelled_publishing(
        &mut self,
        publication: Arc<dyn Fn(Vec<ManagedClient>) + Send + Sync>,
    ) -> bool {
        self.redial_publishing(publication, false).await
    }

    pub(crate) async fn retry_startup_publishing(
        &mut self,
        publication: Arc<dyn Fn(Vec<ManagedClient>) + Send + Sync>,
    ) -> bool {
        self.redial_publishing(publication, true).await
    }

    async fn redial_publishing(
        &mut self,
        publication: Arc<dyn Fn(Vec<ManagedClient>) + Send + Sync>,
        transient: bool,
    ) -> bool {
        let selected = self
            .entries
            .iter()
            .filter(|(_, entry)| {
                entry.config.is_enabled()
                    && if transient {
                        entry.client.startup_retry_due()
                    } else {
                        entry.client.state == McpConnectionState::Cancelled
                    }
            })
            .map(|(_, entry)| entry.config.clone())
            .collect::<Vec<_>>();
        if selected.is_empty() {
            return false;
        }
        for config in &selected {
            self.announce_state(config.name(), McpConnectionState::Connecting);
        }
        let mut opts = self.connect_opts.clone();
        if transient {
            // A background retry must never launch an interactive authorization flow.
            opts.mcp_authorize_handler = None;
        }
        let mut dials = futures::stream::FuturesUnordered::new();
        for config in selected {
            let opts = opts.clone();
            dials.push(async move {
                let outcome = std::panic::AssertUnwindSafe(connect_mcp_server(&config, &opts))
                    .catch_unwind()
                    .await;
                (config, outcome)
            });
        }
        while let Some(settled) = futures::StreamExt::next(&mut dials).await {
            let (config, client) = match settled {
                (config, Ok(client)) => (config, client),
                (config, Err(panic)) => {
                    let detail = panic
                        .downcast_ref::<&str>()
                        .map(|s| s.to_string())
                        .or_else(|| panic.downcast_ref::<String>().cloned())
                        .unwrap_or_else(|| "unknown panic payload".to_string());
                    tracing::error!("MCP reconnect panicked: {detail}");
                    let name = config.name().to_string();
                    (config, failed_client(&name))
                }
            };
            let name = config.name().to_string();
            let client = if let Some(previous) = self.get_entry(&name) {
                client.after_startup_retry(&previous.client)
            } else {
                client
            };
            self.announce(&name, &client);
            self.set_entry(name, Entry { config, client });
            publication(self.clients());
        }
        true
    }

    /// Supervision: re-dial every server not currently `ready`, retrying with
    /// exponential backoff. Returns the names that became ready.
    pub async fn reconnect_all_failed(&mut self, opts: ReconnectOptions) -> Vec<String> {
        let max_attempts = opts.max_attempts.unwrap_or(3);
        let base_delay_ms = opts.base_delay_ms.unwrap_or(500);
        let max_delay_ms = opts.max_delay_ms.unwrap_or(8_000);
        let mut recovered: Vec<String> = Vec::new();

        let names: Vec<String> = self.entries.iter().map(|(n, _)| n.clone()).collect();
        for name in names {
            let ready =
                self.get_entry(&name).map(|e| e.client.state) == Some(McpConnectionState::Ready);
            if ready {
                continue;
            }
            for attempt in 1..=max_attempts {
                let state = self.reconnect(&name).await;
                if state == McpConnectionState::Ready {
                    recovered.push(name.clone());
                    break;
                }
                if attempt < max_attempts {
                    let delay = base_delay_ms
                        .saturating_mul(2u64.saturating_pow(attempt - 1))
                        .min(max_delay_ms);
                    sleep(delay).await;
                }
            }
        }
        recovered
    }

    /// All tools from `ready` clients, aggregated. On a tool-name collision
    /// across servers, later occurrences get a numeric suffix (`name_2`, ...).
    pub fn get_tools(&self) -> Vec<Arc<dyn Tool>> {
        let mut seen: HashMap<RuntimeString, u32> = HashMap::new();
        let mut out: Vec<Arc<dyn Tool>> = Vec::new();
        for (_, entry) in &self.entries {
            if entry.client.state != McpConnectionState::Ready {
                continue;
            }
            for tool in entry.client.tools() {
                let tname = tool.name();
                match seen.get(&tname).copied() {
                    None => {
                        seen.insert(tname, 1);
                        out.push(tool);
                    }
                    Some(prior) => {
                        let next = prior + 1;
                        let renamed = tname.concat(&RuntimeString::from(format!("_{next}")));
                        seen.insert(tname, next);
                        out.push(Arc::new(RenamedTool {
                            inner: tool,
                            name: renamed,
                        }));
                    }
                }
            }
        }
        out
    }

    /// Current state of each managed connection, keyed by server name.
    pub fn states(&self) -> HashMap<String, McpConnectionState> {
        let mut states = HashMap::new();
        for (name, entry) in &self.entries {
            states.insert(name.clone(), entry.client.state);
        }
        states
    }

    /// All managed clients (every state), so a host can expose their
    /// resources/prompts to the session. Pairs with [`Self::get_tools`].
    pub fn clients(&self) -> Vec<ManagedClient> {
        self.entries.iter().map(|(_, e)| e.client.clone()).collect()
    }

    /// Retained configuration for one managed server.
    pub fn config(&self, server_name: &str) -> Option<McpServerConfig> {
        self.get_entry(server_name)
            .map(|entry| entry.config.clone())
    }

    pub fn is_initialized(&self) -> bool {
        self.initialized
    }

    /// Add or replace a server. A matching connection identity reuses its
    /// transport and cached tool descriptors; removed connections close after
    /// their captured tools and resource clients are released.
    pub async fn upsert(&mut self, config: McpServerConfig) -> McpConnectionState {
        let name = config.name().to_string();
        if !config.is_enabled() {
            self.remove(&name).await;
            return McpConnectionState::Closed;
        }
        if let Some((_, entry)) = self
            .entries
            .iter_mut()
            .find(|(entry_name, _)| entry_name.as_str() == name)
        {
            if entry.config == config
                || (same_connection_identity(&entry.config, &config)
                    && entry.client.reconfigure_tool_visibility(&config))
            {
                entry.config = config;
                let state = entry.client.state;
                self.initialized = true;
                return state;
            }
        }
        self.dial(config, false).await;
        self.initialized = true;
        self.get_entry(&name)
            .map(|entry| entry.client.state)
            .unwrap_or(McpConnectionState::Failed)
    }

    /// Remove one retained server; its connection closes after captured users
    /// release it. Unknown names return `false`.
    pub async fn remove(&mut self, server_name: &str) -> bool {
        let Some(index) = self
            .entries
            .iter()
            .position(|(name, _)| name == server_name)
        else {
            return false;
        };
        self.entries.remove(index);
        self.announce_state(server_name, McpConnectionState::Closed);
        true
    }

    /// Diff a complete config set. Unchanged connections survive without
    /// re-listing; replaced connections close after their old users release them.
    pub async fn reload(&mut self, configs: Vec<McpServerConfig>) -> Result<(), String> {
        let mut order = HashMap::new();
        for (index, config) in configs.iter().enumerate() {
            let name = config.name().to_string();
            if order.insert(name.clone(), index).is_some() {
                return Err(format!("duplicate MCP server name: {name}"));
            }
        }

        let removed = self
            .entries
            .iter()
            .filter(|(name, _)| !order.contains_key(name))
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        for name in removed {
            self.remove(&name).await;
        }
        for config in configs {
            self.upsert(config).await;
        }
        self.entries.sort_by_key(|(name, _)| order[name]);
        self.initialized = true;
        Ok(())
    }

    /// Close a live authenticated client after credential revoke while retaining
    /// its config and reporting a real `needs-auth` runtime state.
    pub async fn mark_authorization_revoked(&mut self, server_name: &str) -> bool {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|(name, _)| name == server_name)
            .map(|(_, entry)| entry)
        else {
            return false;
        };
        entry.client.close().await;
        entry.client = authorization_revoked_client(server_name);
        let announced = entry.client.clone();
        self.announce(server_name, &announced);
        true
    }

    /// Read-only snapshot of the currently exposed MCP runtime surface.
    pub fn runtime_snapshot(&self) -> McpRuntimeSnapshot {
        mcp_runtime_snapshot_from_clients(&self.clients())
    }

    /// Close every managed connection. Best-effort; never throws.
    pub async fn shutdown(&mut self) {
        let clients: Vec<ManagedClient> =
            self.entries.iter().map(|(_, e)| e.client.clone()).collect();
        // Cleanup runs as its own task so an interrupt that cancels the
        // requesting shutdown cannot abandon server processes mid-close.
        let shutdown_task = tokio::spawn(async move {
            futures::future::join_all(clients.iter().map(|c| c.close())).await;
        });
        if let Err(error) = shutdown_task.await {
            tracing::warn!("MCP client shutdown task failed: {error}");
        }
        for (_, e) in &mut self.entries {
            e.client.state = McpConnectionState::Closed;
        }
    }

    // ---- name-keyed insertion-ordered map helpers ----

    fn get_entry(&self, name: &str) -> Option<&Entry> {
        self.entries.iter().find(|(n, _)| n == name).map(|(_, e)| e)
    }

    fn set_entry(&mut self, name: String, entry: Entry) {
        if let Some(slot) = self.entries.iter_mut().find(|(n, _)| *n == name) {
            slot.1 = entry;
        } else {
            self.entries.push((name, entry));
        }
    }
}

/// A tool that presents a different `name` than the tool it wraps, delegating
/// every other behavior to the inner tool (the collision-suffix rename).
struct RenamedTool {
    inner: Arc<dyn Tool>,
    name: RuntimeString,
}

#[async_trait]
impl Tool for RenamedTool {
    fn native_mcp_binding(&self) -> Option<crate::mcp::tool_wrapper::NativeMcpToolBinding> {
        self.inner.native_mcp_binding()
    }
    fn rebind_native_mcp(&self, replacement: Arc<dyn Tool>) -> Arc<dyn Tool> {
        Arc::new(Self {
            inner: self.inner.rebind_native_mcp(replacement),
            name: self.name.clone(),
        })
    }
    fn rebind_repl_scope(
        &self,
        runtime: Arc<crate::tools::builtins::repl::ReplRuntimeController>,
        scope: Option<RuntimeString>,
    ) -> Option<Arc<dyn Tool>> {
        self.inner.rebind_repl_scope(runtime, scope).map(|inner| {
            Arc::new(Self {
                inner,
                name: self.name.clone(),
            }) as Arc<dyn Tool>
        })
    }
    fn approval_metadata(&self) -> Option<crate::types::permission::ApprovalActionMetadata> {
        self.inner.approval_metadata().map(|mut metadata| {
            metadata.registered_tool_name = self.name.clone();
            metadata
        })
    }

    fn name(&self) -> RuntimeString {
        self.name.clone()
    }
    fn aliases(&self) -> Vec<RuntimeString> {
        self.inner.aliases()
    }
    fn description(&self) -> RuntimeString {
        self.inner.description()
    }
    fn input_schema(&self) -> Json {
        self.inner.input_schema()
    }
    fn output_schema(&self) -> Option<Json> {
        self.inner.output_schema()
    }
    fn exposure(&self) -> ToolExposure {
        self.inner.exposure()
    }
    fn search_hint(&self) -> Option<RuntimeString> {
        self.inner.search_hint()
    }
    fn max_result_size_chars(&self) -> Option<u64> {
        self.inner.max_result_size_chars()
    }
    fn mcp_server(&self) -> Option<RuntimeString> {
        self.inner.mcp_server()
    }
    fn wire_namespace(&self) -> Option<RuntimeString> {
        self.inner.wire_namespace()
    }
    fn is_enabled(&self) -> bool {
        self.inner.is_enabled()
    }
    fn is_concurrency_safe(&self, input: &Json) -> bool {
        self.inner.is_concurrency_safe(input)
    }
    fn is_read_only(&self, input: &Json) -> bool {
        self.inner.is_read_only(input)
    }
    fn is_destructive(&self, input: &Json) -> Option<bool> {
        self.inner.is_destructive(input)
    }
    fn parse_input(&self, input: &Json) -> Result<Json, ToolError> {
        self.inner.parse_input(input)
    }
    async fn validate_input(&self, input: &Json, ctx: &ToolContext) -> Option<ValidationResult> {
        self.inner.validate_input(input, ctx).await
    }
    async fn check_permissions(&self, input: &Json, ctx: &ToolContext) -> Option<PermissionResult> {
        self.inner.check_permissions(input, ctx).await
    }
    async fn call(
        &self,
        input: Json,
        ctx: &ToolContext,
        on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.inner.call(input, ctx, on_progress).await
    }
    async fn call_with_id(
        &self,
        call_id: &RuntimeString,
        input: Json,
        ctx: &ToolContext,
        on_progress: Option<ToolProgress>,
    ) -> Result<ToolResult, ToolError> {
        self.inner
            .call_with_id(call_id, input, ctx, on_progress)
            .await
    }
    fn summarize(&self, input: &Json) -> Option<RuntimeString> {
        self.inner.summarize(input)
    }
    fn to_command_string(&self, input: &Json) -> Option<RuntimeString> {
        self.inner.to_command_string(input)
    }
    fn get_path(&self, input: &Json) -> Option<PathTargets> {
        self.inner.get_path(input)
    }
    fn get_raw_path(&self, input: &Json) -> Option<Json> {
        self.inner.get_raw_path(input)
    }
    fn permission_path_kind(&self) -> Option<PermissionPathKind> {
        self.inner.permission_path_kind()
    }
}

/// Sleep for `ms` milliseconds without keeping the runtime alive on its own.
async fn sleep(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

#[cfg(test)]
mod approval_metadata_tests {
    use super::*;
    use crate::mcp::tool_wrapper::{wrap_mcp_tool, McpToolCall};
    use crate::mcp::types::{McpCallResult, McpToolDescriptor};
    use crate::types::permission::ApprovalActionSource;

    #[test]
    fn collision_rename_retains_registered_server_and_raw_tool_identity() {
        let call: McpToolCall =
            Arc::new(|_, _, _, _| Box::pin(async { Ok(McpCallResult::default()) }));
        let inner = wrap_mcp_tool(
            "registered-server",
            McpToolDescriptor {
                name: "raw-tool".into(),
                title: Some("Actual title".into()),
                ..Default::default()
            },
            call,
            None,
        );
        let renamed = RenamedTool {
            inner,
            name: "visible_collision_2".into(),
        };
        let metadata = renamed.approval_metadata().unwrap();
        assert_eq!(metadata.registered_tool_name, "visible_collision_2");
        assert!(
            matches!(metadata.source, ApprovalActionSource::Mcp(metadata)
            if metadata.server == "registered-server" && metadata.tool_name == "raw-tool"
                && metadata.tool_title == Some("Actual title".into()))
        );
    }
}

#[cfg(test)]
mod publishing_refresh_tests {
    //! Regression matrix for per-server publish (`connect_all_publishing`) and the
    //! pull-side directory refresh (`ManagedClient::refresh_tools`). The fake MCP
    //! server speaks real JSON-RPC frames over a real in-memory transport pair, so
    //! the engine's own client stack (handshake, tools/list, notification pump) is
    //! what runs under test.

    use super::*;
    use crate::mcp::transports::{Transport, TransportEvent};
    use crate::mcp::types::{McpInProcessServer, McpServerOptions};
    use crate::runtime_values::{RuntimeObject, RuntimeString};
    use crate::types::abort::AbortSignal;
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;

    fn manager() -> McpConnectionManager {
        McpConnectionManager::new(
            crate::runtime_process::test_runtime_process_context(),
            McpConnectionManagerOptions::default(),
        )
    }

    fn json(text: &str) -> crate::runtime_values::RuntimeJson {
        crate::runtime_values::runtime_json::parse(&RuntimeString::from(text)).unwrap()
    }

    fn tool_entry(name: &str, schema: &str) -> crate::runtime_values::RuntimeJson {
        json(&format!(
            "{{\"name\":\"{name}\",\"description\":\"t\",\"inputSchema\":{schema}}}"
        ))
    }

    fn object(
        entries: Vec<(&str, crate::runtime_values::RuntimeJson)>,
    ) -> crate::runtime_values::RuntimeJson {
        let mut object = RuntimeObject::new();
        for (key, value) in entries {
            object.insert(key, value);
        }
        crate::runtime_values::RuntimeJson::Object(object)
    }

    /// A raw MCP server driving the SERVER end of an in-memory transport pair with
    /// hand-written JSON-RPC frames — no engine code on this side.
    struct RawMcpServer {
        tools: Arc<Mutex<Vec<crate::runtime_values::RuntimeJson>>>,
        list_count: Arc<AtomicU64>,
        /// Live handle so tests can push `notifications/tools/list_changed`.
        transport: Mutex<Option<Arc<dyn Transport>>>,
        /// When set, the initialize reply waits for one permit from this gate.
        handshake_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
        /// When set, every `tools/list` reply waits for one permit from this gate.
        list_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
        /// When set, `connect` returns without ever driving the transport: the
        /// handshake hangs until the caller aborts.
        hang: AtomicBool,
        /// When set, `connect` panics before serving anything.
        panic_on_connect: AtomicBool,
        /// Set once the client end has closed this server's transport half — the
        /// real observable a dead connection leaves behind on a raw responder.
        closed: Arc<std::sync::atomic::AtomicBool>,
        /// When set, the responder closes the transport after answering the
        /// SECOND `tools/list` (the refresh attempt), simulating a server death
        /// between the connect-time list and the pull.
        close_after_list: Arc<std::sync::atomic::AtomicBool>,
    }

    impl RawMcpServer {
        fn new(tools: &[(&str, &str)]) -> Arc<Self> {
            Arc::new(Self {
                tools: Arc::new(Mutex::new(
                    tools.iter().map(|(n, s)| tool_entry(n, s)).collect(),
                )),
                list_count: Arc::new(AtomicU64::new(0)),
                transport: Mutex::new(None),
                handshake_gate: Mutex::new(None),
                list_gate: Mutex::new(None),
                hang: AtomicBool::new(false),
                panic_on_connect: AtomicBool::new(false),
                closed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                close_after_list: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            })
        }

        fn hanging() -> Arc<Self> {
            let s = Self::new(&[]);
            s.hang.store(true, Ordering::SeqCst);
            s
        }

        fn panicking() -> Arc<Self> {
            let s = Self::new(&[]);
            s.panic_on_connect.store(true, Ordering::SeqCst);
            s
        }

        /// Serves normally but holds each initialize reply until `gate` releases.
        fn gated_handshake(gate: Arc<tokio::sync::Semaphore>) -> Arc<Self> {
            let s = Self::new(&[("slow", "{\"type\":\"object\"}")]);
            *s.handshake_gate.lock().unwrap() = Some(gate);
            s
        }

        /// Serves the handshake but parks every `tools/list` reply behind `gate`,
        /// and closes the transport from the second list onward — so an abandoned
        /// refresh cannot leave a late reply racing a retry.
        fn gated_list(tools: &[(&str, &str)], gate: Arc<tokio::sync::Semaphore>) -> Arc<Self> {
            let s = Self::new(tools);
            *s.list_gate.lock().unwrap() = Some(gate);
            s
        }

        /// The server half of the pair, once `connect` has taken it — so a test can
        /// close the connection from the SERVER side (the honest dead-server shape:
        /// the client's own handle stays open, its requests just stop being answered
        /// and eventually error at their deadline).
        fn close_connection(&self) {
            let transport = self.transport.lock().unwrap().clone();
            tokio::spawn(async move {
                if let Some(transport) = transport {
                    let _ = transport.close().await;
                }
            });
        }

        fn set_tools(&self, tools: Vec<crate::runtime_values::RuntimeJson>) {
            *self.tools.lock().unwrap() = tools;
        }

        fn notify_list_changed(&self) {
            let transport = self.transport.lock().unwrap().clone();
            let Some(transport) = transport else {
                return;
            };
            tokio::spawn(async move {
                let _ = transport
                    .send(json(
                        "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}",
                    ))
                    .await;
            });
        }
    }

    #[async_trait]
    impl McpInProcessServer for RawMcpServer {
        async fn connect(&self, transport: Box<dyn Transport>) {
            if self.panic_on_connect.load(Ordering::SeqCst) {
                panic!("raw mcp dial panic");
            }
            if self.hang.load(Ordering::SeqCst) {
                // Return a server half that deliberately never answers the handshake.
                // The client's real request deadline/cancellation owns the wait.
                let (sink, _) = tokio::sync::mpsc::unbounded_channel();
                let _ = transport.start(sink).await;
                *self.transport.lock().unwrap() = Some(Arc::from(transport));
                return;
            }
            let transport: Arc<dyn Transport> = Arc::from(transport);
            *self.transport.lock().unwrap() = Some(transport.clone());
            let mut gate = self.handshake_gate.lock().unwrap().take();
            let list_gate = self.list_gate.lock().unwrap().clone();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<TransportEvent>();
            let tools = self.tools.clone();
            let list_count = self.list_count.clone();
            let close_after_list = self.close_after_list.clone();
            let transport_handle = transport.clone();
            let served = tokio::spawn(async move {
                while let Some(event) = rx.recv().await {
                    let TransportEvent::Message(message) = event else {
                        continue;
                    };
                    let Some(id) = message.get("id").cloned() else {
                        continue;
                    };
                    let method = message
                        .get("method")
                        .and_then(|m| m.as_str())
                        .map(|s| s.try_to_utf8().unwrap_or_default())
                        .unwrap_or_default();
                    let result = match method.as_str() {
                        "initialize" => {
                            if let Some(gate) = gate.take() {
                                gate.acquire().await.unwrap().forget();
                            }
                            json("{\"protocolVersion\":\"2025-11-25\",\"capabilities\":{\"tools\":{}},\"serverInfo\":{\"name\":\"raw\",\"version\":\"1\"}}")
                        }
                        "tools/list" => {
                            let n = list_count.fetch_add(1, Ordering::SeqCst) + 1;
                            if n > 1 {
                                if let Some(list_gate) = &list_gate {
                                    list_gate.acquire().await.unwrap().forget();
                                }
                            }
                            if close_after_list.load(Ordering::SeqCst) && n >= 2 {
                                // Die right at the refresh: no reply, transport down.
                                let _ = transport_handle.close().await;
                                continue;
                            }
                            object(vec![(
                                "tools",
                                crate::runtime_values::RuntimeJson::Array(
                                    tools.lock().unwrap().clone(),
                                ),
                            )])
                        }
                        "prompts/list" => object(vec![(
                            "prompts",
                            crate::runtime_values::RuntimeJson::Array(Vec::new()),
                        )]),
                        "resources/list" => object(vec![(
                            "resources",
                            crate::runtime_values::RuntimeJson::Array(Vec::new()),
                        )]),
                        "resources/templates/list" => object(vec![(
                            "resourceTemplates",
                            crate::runtime_values::RuntimeJson::Array(Vec::new()),
                        )]),
                        _ => continue,
                    };
                    let _ = transport_handle
                        .send(object(vec![
                            ("jsonrpc", RuntimeString::from("2.0").into()),
                            ("id", id),
                            ("result", result),
                        ]))
                        .await;
                }
            });
            // The transport seam delivers inbound events on a sink installed by
            // `start`; pump them into the responder until the peer closes.
            let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel::<TransportEvent>();
            transport.start(ev_tx).await.expect("server end starts");
            let closed_flag = self.closed.clone();
            tokio::spawn(async move {
                loop {
                    let Some(event) = ev_rx.recv().await else {
                        break;
                    };
                    let done = matches!(event, TransportEvent::Close | TransportEvent::Error(_));
                    if done {
                        closed_flag.store(true, Ordering::SeqCst);
                    }
                    if tx.send(event).is_err() || done {
                        break;
                    }
                }
                drop(tx);
                let _ = transport.close().await;
                let _ = served.await;
            });
        }
    }

    fn in_process_config(name: &str, server: Arc<RawMcpServer>) -> McpServerConfig {
        McpServerConfig::InProcess {
            name: name.to_string(),
            server,
            options: McpServerOptions {
                always_load: Some(true),
                ..Default::default()
            },
        }
    }

    fn frame_of(clients: &[ManagedClient]) -> Vec<(&'static str, McpConnectionState)> {
        clients
            .iter()
            .map(|c| {
                let slot: &'static str = match c.name.try_to_utf8().unwrap_or_default().as_str() {
                    "a" | "hang" | "race" | "drop" => "first",
                    _ => "second",
                };
                (slot, c.state)
            })
            .collect()
    }

    #[tokio::test]
    async fn opening_frame_carries_both_pending_names_in_config_order() {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let slow_first = RawMcpServer::gated_handshake(gate.clone());
        let quick_second = RawMcpServer::new(&[("b1", "{\"type\":\"object\"}")]);
        let mgr = manager();
        type Frame = Vec<(&'static str, McpConnectionState)>;
        let frames: Arc<Mutex<Vec<Frame>>> = Arc::new(Mutex::new(Vec::new()));
        let sink = frames.clone();
        let publication: Arc<dyn Fn(Vec<ManagedClient>) + Send + Sync> =
            Arc::new(move |clients| sink.lock().unwrap().push(frame_of(&clients)));
        let connect = tokio::spawn(async move {
            let mut mgr = mgr;
            mgr.connect_all_publishing(
                vec![
                    in_process_config("a", slow_first),
                    in_process_config("b", quick_second),
                ],
                publication,
            )
            .await;
            mgr
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        {
            let seen = frames.lock().unwrap().clone();
            assert!(
                !seen.is_empty(),
                "the batch must publish before any dial settles"
            );
            assert_eq!(
                seen[0],
                vec![
                    ("first", McpConnectionState::Connecting),
                    ("second", McpConnectionState::Connecting),
                ],
                "the first frame carries BOTH pending names in config order"
            );
        }
        gate.add_permits(1);
        let mgr = connect.await.unwrap();
        assert!(mgr.is_initialized());
        let seen = frames.lock().unwrap().clone();
        let last = seen.last().unwrap();
        assert_eq!(
            last,
            &vec![
                ("first", McpConnectionState::Ready),
                ("second", McpConnectionState::Ready),
            ]
        );
        // Config order survives completion order (`b` settled first): index 0 is `a`.
        let names: Vec<String> = mgr
            .clients()
            .iter()
            .map(|c| c.name.try_to_utf8().unwrap_or_default())
            .collect();
        assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    }

    #[tokio::test]
    async fn first_ready_publishes_before_the_batch_completes() {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let slow_first = RawMcpServer::gated_handshake(gate.clone());
        let quick_second = RawMcpServer::new(&[("b1", "{\"type\":\"object\"}")]);
        let mgr = manager();
        let early_ready_b = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = early_ready_b.clone();
        let publication: Arc<dyn Fn(Vec<ManagedClient>) + Send + Sync> = Arc::new(move |clients| {
            if clients.iter().any(|c| {
                c.name.try_to_utf8().unwrap_or_default() == "b"
                    && c.state == McpConnectionState::Ready
            }) {
                flag.store(true, Ordering::SeqCst);
            }
        });
        let connect = tokio::spawn(async move {
            let mut mgr = mgr;
            mgr.connect_all_publishing(
                vec![
                    in_process_config("a", slow_first),
                    in_process_config("b", quick_second),
                ],
                publication,
            )
            .await;
            mgr
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        // The batch has NOT completed (a still hangs) yet b's Ready already fired.
        assert!(
            !connect.is_finished(),
            "the batch must still be waiting on the hung server"
        );
        assert!(
            early_ready_b.load(Ordering::SeqCst),
            "publication must fire when the FIRST server settles, not only at batch end"
        );
        gate.add_permits(1);
        connect.await.unwrap();
    }

    #[tokio::test]
    async fn aborted_hung_dial_never_parks_and_never_blocks_the_batch() {
        let mut mgr = manager();
        let quick = RawMcpServer::new(&[("q", "{\"type\":\"object\"}")]);
        let signal = AbortSignal::new();
        mgr.set_connection_context(None, Some(signal.clone()));
        let published: Arc<Mutex<usize>> = Arc::new(Mutex::new(0));
        let counter = published.clone();
        let publication: Arc<dyn Fn(Vec<ManagedClient>) + Send + Sync> = Arc::new(move |_| {
            *counter.lock().unwrap() += 1;
        });
        let connect = tokio::spawn(async move {
            mgr.connect_all_publishing(
                vec![
                    in_process_config("hang", RawMcpServer::hanging()),
                    in_process_config("quick", quick),
                ],
                publication,
            )
            .await;
            mgr
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        signal.cancel();
        let mgr = tokio::time::timeout(Duration::from_secs(5), connect)
            .await
            .expect("the batch must settle once its signal cancels")
            .unwrap();
        let states = mgr.states();
        assert_eq!(
            states.get("hang"),
            Some(&McpConnectionState::Cancelled),
            "an aborted cold dial settles Cancelled, never a permanent Connecting"
        );
        assert_eq!(states.get("quick"), Some(&McpConnectionState::Ready));
        assert!(*published.lock().unwrap() >= 2, "opening + settling frames");
    }

    #[tokio::test]
    async fn panicking_dial_settles_failed_and_keeps_its_config_identity() {
        let mut mgr = manager();
        let good = RawMcpServer::new(&[("g", "{\"type\":\"object\"}")]);
        mgr.connect_all_publishing(
            vec![
                in_process_config("boom", RawMcpServer::panicking()),
                in_process_config("good", good),
            ],
            Arc::new(|_| {}),
        )
        .await;
        let states = mgr.states();
        assert_eq!(states.get("boom"), Some(&McpConnectionState::Failed));
        assert_eq!(states.get("good"), Some(&McpConnectionState::Ready));
        // Identity retained for supervision: the failed row still carries its config.
        assert!(mgr.config("boom").is_some());
    }

    #[tokio::test]
    async fn refresh_pulls_new_catalog_without_any_push() {
        let server = RawMcpServer::new(&[("old", "{\"type\":\"object\"}")]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("pull", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        assert_eq!(row.tools().len(), 1);
        let lists_after_connect = server.list_count.load(Ordering::SeqCst);

        // Change the catalog WITHOUT any capability advertisement or push.
        server.set_tools(vec![
            tool_entry("old", "{\"type\":\"object\"}"),
            tool_entry("fresh", "{\"type\":\"object\"}"),
        ]);
        let outcome = row.refresh_tools(true, None).await.unwrap();
        assert!(outcome.changed && !outcome.skipped_throttled && !outcome.shared);
        let names: Vec<String> = outcome
            .tools
            .iter()
            .map(|t| t.name().try_to_utf8().unwrap_or_default())
            .collect();
        assert!(names.iter().any(|n| n.ends_with("__fresh")), "{names:?}");
        assert_eq!(
            server.list_count.load(Ordering::SeqCst),
            lists_after_connect + 1
        );
    }

    #[tokio::test]
    async fn throttle_skips_second_pull_but_force_overrides() {
        let server = RawMcpServer::new(&[("one", "{\"type\":\"object\"}")]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("throttle", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        let base = server.list_count.load(Ordering::SeqCst);
        let first = row.refresh_tools(false, None).await.unwrap();
        assert!(
            !first.skipped_throttled,
            "the first opportunistic pull always runs"
        );
        assert_eq!(server.list_count.load(Ordering::SeqCst), base + 1);
        let second = row.refresh_tools(false, None).await.unwrap();
        assert!(second.skipped_throttled);
        assert_eq!(
            server.list_count.load(Ordering::SeqCst),
            base + 1,
            "the throttled call must not touch the server"
        );
        let forced = row.refresh_tools(true, None).await.unwrap();
        assert!(!forced.skipped_throttled);
        assert_eq!(server.list_count.load(Ordering::SeqCst), base + 2);
    }

    #[tokio::test]
    async fn concurrent_forced_refreshes_collapse_into_one_list() {
        let server = RawMcpServer::new(&[("one", "{\"type\":\"object\"}")]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("single", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        let base = server.list_count.load(Ordering::SeqCst);
        let handles: Vec<_> = (0..6)
            .map(|_| {
                let row = row.clone();
                tokio::spawn(async move { row.refresh_tools(true, None).await })
            })
            .collect();
        let mut shared_seen = 0usize;
        let mut winner_seen = 0usize;
        for handle in handles {
            let outcome = handle.await.unwrap().unwrap();
            if outcome.shared {
                shared_seen += 1;
            } else {
                winner_seen += 1;
            }
        }
        let lists = server.list_count.load(Ordering::SeqCst) - base;
        assert_eq!(
            lists, 1,
            "six concurrent forced callers must trigger exactly one tools/list"
        );
        assert_eq!(winner_seen, 1, "exactly one caller ran the re-list");
        assert_eq!(shared_seen, 5, "five callers rode along");
    }

    #[tokio::test]
    async fn cancelled_ride_along_reports_abort_not_winner_result() {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let server = RawMcpServer::gated_list(&[("one", "{\"type\":\"object\"}")], gate.clone());
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("race", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        // Winner: a forced refresh parked inside tools/list.
        let winner_row = row.clone();
        let winner = tokio::spawn(async move { winner_row.refresh_tools(true, None).await });
        tokio::time::sleep(Duration::from_millis(120)).await;
        // Loser: rides the same slot, then its OWN signal cancels.
        let loser_signal = AbortSignal::new();
        let loser_row = row.clone();
        let ride_signal = loser_signal.clone();
        let loser =
            tokio::spawn(async move { loser_row.refresh_tools(true, Some(ride_signal)).await });
        tokio::time::sleep(Duration::from_millis(60)).await;
        loser_signal.cancel();
        let loser_outcome = loser.await.unwrap();
        assert!(
            matches!(&loser_outcome, Err(err) if err.aborted),
            "a cancelled ride-along must report aborted, not inherit the pending winner: {loser_outcome:?}"
        );
        gate.add_permits(1);
        let winner_outcome = winner.await.unwrap();
        assert!(
            winner_outcome.is_ok(),
            "the winner still completes normally"
        );
    }

    #[tokio::test]
    async fn dropped_winner_releases_slot_so_waiters_refall_back() {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let server = RawMcpServer::gated_list(&[("one", "{\"type\":\"object\"}")], gate.clone());
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("drop", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        let winner_row = row.clone();
        let winner = tokio::spawn(async move { winner_row.refresh_tools(true, None).await });
        tokio::time::sleep(Duration::from_millis(120)).await;
        winner.abort(); // kill the winner mid-refresh
        gate.add_permits(4); // any later attempt may now complete
        let outcome = tokio::time::timeout(Duration::from_secs(5), row.refresh_tools(true, None))
            .await
            .expect("the abandoned winner must release the single-flight slot")
            .expect("the refallback attempt runs against a live server");
        assert!(!outcome.skipped_throttled);
    }

    #[tokio::test]
    async fn failed_refresh_keeps_last_good_catalog() {
        let server = RawMcpServer::new(&[("keep", "{\"type\":\"object\"}")]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("keepme", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        let before: Vec<String> = row
            .tools()
            .iter()
            .map(|t| t.name().try_to_utf8().unwrap_or_default())
            .collect();
        assert_eq!(before.len(), 1);
        // Kill the connection from the SERVER side only.
        server.close_connection();
        tokio::time::sleep(Duration::from_millis(100)).await;
        // A short call budget keeps this deterministic: the refresh rides the row's
        // per-call ceiling, so shrink it through a cloned option path is not needed —
        // instead we rely on the transport reporting Close quickly (the pump fails
        // pending requests on close), well inside the outer timeout below.
        let outcome = tokio::time::timeout(Duration::from_secs(10), row.refresh_tools(true, None))
            .await
            .expect("a closed transport settles its in-flight request promptly")
            .expect_err("a dead server must report an error");
        assert!(!outcome.message.try_to_utf8().unwrap().is_empty());
        let after: Vec<String> = row
            .tools()
            .iter()
            .map(|t| t.name().try_to_utf8().unwrap_or_default())
            .collect();
        assert_eq!(
            before, after,
            "a failed refresh preserves the last good set"
        );
        // And the slot released: a second attempt actually runs rather than
        // inheriting a stale broadcast (it errors again against the dead pipe).
        // The outer timeout must be unwrapped first — an Elapsed here means the
        // retry hung, which is exactly the contract this test guards.
        let second = tokio::time::timeout(Duration::from_secs(10), row.refresh_tools(true, None))
            .await
            .expect("the retry must settle, not hang")
            .expect_err("a dead server must report an error on the retry too");
        assert!(!second.message.try_to_utf8().unwrap().is_empty());
    }

    #[tokio::test]
    async fn same_names_reordered_does_not_rewrap() {
        let server = RawMcpServer::new(&[
            ("x", "{\"type\":\"object\"}"),
            ("y", "{\"type\":\"object\"}"),
        ]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("order", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        let wrapped_before = row.tools()[0].name();
        server.set_tools(vec![
            tool_entry("y", "{\"type\":\"object\"}"),
            tool_entry("x", "{\"type\":\"object\"}"),
        ]);
        let outcome = row.refresh_tools(true, None).await.unwrap();
        assert!(!outcome.changed, "a pure reshuffle is not a change");
        assert!(outcome.reordered);
        assert_eq!(
            row.tools()[0].name(),
            wrapped_before,
            "no re-wrap: identical wrapped identities survive"
        );
    }

    #[tokio::test]
    async fn same_name_schema_change_rewraps_and_serves_new_schema() {
        let server = RawMcpServer::new(&[(
            "tool",
            "{\"type\":\"object\",\"properties\":{\"old\":{\"type\":\"string\"}}}",
        )]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("schema", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        let old_schema = row.tools()[0].input_schema().to_string();
        assert!(old_schema.contains("old"), "{old_schema}");
        server.set_tools(vec![tool_entry(
            "tool",
            "{\"type\":\"object\",\"properties\":{\"brand-new\":{\"type\":\"number\"}}}",
        )]);
        let outcome = row.refresh_tools(true, None).await.unwrap();
        assert!(outcome.changed, "same-name metadata drift IS a change");
        let new_schema = row.tools()[0].input_schema().to_string();
        assert!(new_schema.contains("brand-new"), "{new_schema}");
        assert!(!new_schema.contains("\"old\""), "{new_schema}");
    }

    #[tokio::test]
    async fn removed_tool_disappears_from_the_wrapped_set() {
        let server = RawMcpServer::new(&[
            ("gone", "{\"type\":\"object\"}"),
            ("stays", "{\"type\":\"object\"}"),
        ]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("del", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        server.set_tools(vec![tool_entry("stays", "{\"type\":\"object\"}")]);
        let outcome = row.refresh_tools(true, None).await.unwrap();
        assert!(outcome.changed);
        let names: Vec<String> = outcome
            .tools
            .iter()
            .map(|t| t.name().try_to_utf8().unwrap_or_default())
            .collect();
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(names[0].ends_with("__stays"));
    }

    #[tokio::test]
    async fn list_changed_push_works_without_advertised_capability() {
        // The responder advertises plain `"capabilities":{"tools":{}}` (NO
        // listChanged flag) — the handler installs regardless, so a push relists
        // without waiting for a reconnect or the pull window.
        let server = RawMcpServer::new(&[("a", "{\"type\":\"object\"}")]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("push", server.clone())])
            .await;
        let row = mgr.clients().remove(0);
        let base = server.list_count.load(Ordering::SeqCst);
        server.set_tools(vec![
            tool_entry("a", "{\"type\":\"object\"}"),
            tool_entry("b", "{\"type\":\"object\"}"),
        ]);
        server.notify_list_changed();
        tokio::time::timeout(Duration::from_secs(5), async {
            while row.tools().len() != 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("push-driven relist must land despite no listChanged capability");
        assert_eq!(server.list_count.load(Ordering::SeqCst), base + 1);
    }

    #[tokio::test]
    async fn connect_all_delegates_and_keeps_batch_semantics() {
        let server = RawMcpServer::new(&[("z", "{\"type\":\"object\"}")]);
        let mut mgr = manager();
        mgr.connect_all(vec![in_process_config("plain", server.clone())])
            .await;
        assert!(mgr.is_initialized());
        assert_eq!(mgr.states().get("plain"), Some(&McpConnectionState::Ready));
        // Disabled configs are still skipped through the delegating path.
        let mut disabled = in_process_config("off", RawMcpServer::new(&[]));
        disabled.options_mut().enabled = Some(false);
        mgr.connect_all(vec![disabled]).await;
        assert!(mgr.config("off").is_none());
    }
}
