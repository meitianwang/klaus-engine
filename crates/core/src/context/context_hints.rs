//! Optional server context hints and the bounded request-only fallback when a
//! server cannot apply them. The transcript remains intact; only an outgoing
//! request replaces old reconstructible tool results.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::fs::node_path::resolve_runtime;
use crate::runtime_values::{RuntimeJson, RuntimeObject, RuntimePath, RuntimeString};
use crate::schemas::content::{ContentBlock, OutputBlock, TextBlock};
use crate::schemas::message::Message;
use crate::schemas::rollout::RolloutItem;
use crate::tools::file_state::InMemoryFileStateCache;
use crate::tools::result_storage::{maybe_spill_result, SpillOptions};
use crate::types::errors::ProviderError;
use crate::types::file_state::FileStateCache;
use crate::types::provider::ModelRequest;

pub const CONTEXT_HINT_BETA: &str = "context-hint-2026-04-09";
pub const CONTEXT_HINT_TARGET_TOKENS: u64 = 75_000;
pub const CONTEXT_HINT_MIN_SAVINGS: u64 = 20_000;
pub const CONTEXT_HINT_KEEP_RECENT: usize = 5;
pub const CONTEXT_HINT_STREAM_FALLBACK_CODE: &str = "context-hint-stream-fallback";
pub const CONTEXT_HINT_CLEARED_MARKER: &str = "[Old tool result content cleared]";
pub const CONTEXT_HINT_PERSISTED_PREFIX: &str = "<persisted-output>";
pub const CONTEXT_HINT_ROLLOUT_EVENT: &str = "context_hint_records";

/// Captured native request intent. Decoded or auxiliary requests do not inherit
/// it. The transport separately verifies its own first-party identity.
#[derive(Clone)]
pub struct ContextHintRequest {
    pub enabled: bool,
    pub main_thread: bool,
    /// Full text can be saved here before replacing an old result with a path.
    /// Without a directory, the original transcript still retains that text.
    pub artifact_dir: Option<RuntimePath>,
    /// Working directory used to resolve the recorded input of a cleared read.
    pub cwd: RuntimePath,
    /// Canonical read-state cache. A cleared read drops its baseline so the
    /// next edit must re-read a file whose content the model can no longer see.
    pub read_state: Option<Arc<InMemoryFileStateCache>>,
    pub state: Arc<ContextHintState>,
}

impl std::fmt::Debug for ContextHintRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ContextHintRequest")
            .field("enabled", &self.enabled)
            .field("main_thread", &self.main_thread)
            .field("artifact_dir", &self.artifact_dir)
            .field("cwd", &self.cwd)
            .field("read_state", &self.read_state.is_some())
            .finish()
    }
}

impl PartialEq for ContextHintRequest {
    fn eq(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.main_thread == other.main_thread
            && self.artifact_dir == other.artifact_dir
            && self.cwd == other.cwd
            && match (&self.read_state, &other.read_state) {
                (None, None) => true,
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                _ => false,
            }
            && Arc::ptr_eq(&self.state, &other.state)
    }
}

impl Eq for ContextHintRequest {}

#[derive(Clone, Default)]
struct FrozenHintResults {
    model: Option<RuntimeString>,
    replacements: HashMap<RuntimeString, RuntimeString>,
    persisted: Option<(RuntimeString, Vec<(RuntimeString, RuntimeString)>)>,
    unsupported_models: HashSet<RuntimeString>,
    /// One-shot flag armed when a main-thread turn starts after the prompt
    /// cache lifetime has elapsed; consumed before building the cold turn's
    /// outgoing request so aged reads and images are reclaimed without
    /// mutating warm prefixes on later turns.
    cold_reclaim_armed: bool,
}

/// Session-owned frozen request replacements. Sharing this state across one
/// conversation keeps later tool continuations from resending cleared output.
#[derive(Default)]
pub struct ContextHintState {
    inner: Mutex<FrozenHintResults>,
    rejected_media: RejectedMediaLedger,
}

const MAX_REJECTED_MEDIA_ENTRIES: usize = 256;

#[derive(Clone, PartialEq, Eq, Hash)]
struct RejectedMediaKey {
    model: RuntimeString,
    digest: [u8; 32],
}

#[derive(Default, Clone)]
struct RejectedMediaInner {
    order: std::collections::VecDeque<RejectedMediaKey>,
    entries: HashMap<RejectedMediaKey, TextBlock>,
}

/// Session- and turn-scoped memory of permanently rejected media blocks so
/// later tool steps and subsequent turns do not repeatedly re-upload multi-MB
/// attachments that the target model has already rejected with HTTP 400.
#[derive(Default)]
pub struct RejectedMediaLedger {
    inner: Mutex<RejectedMediaInner>,
}

impl RejectedMediaLedger {
    pub fn snapshot_clone(&self) -> Self {
        Self {
            inner: Mutex::new(
                self.inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
            ),
        }
    }

    pub fn normalize_model_key(model: &RuntimeString) -> RuntimeString {
        let units = model.as_utf16();
        if units.last() == Some(&u16::from(b']')) {
            if let Some(start) = units.iter().rposition(|unit| *unit == u16::from(b'[')) {
                return model.slice_utf16(..start);
            }
        }
        model.clone()
    }

    pub fn fingerprint_image(image: &crate::schemas::content::ImageBlock) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(b"image\0");
        for unit in image.mime_type.as_utf16() {
            hasher.update(unit.to_le_bytes());
        }
        hasher.update(b"\0");
        for unit in image.base64.as_utf16() {
            hasher.update(unit.to_le_bytes());
        }
        hasher.finalize().into()
    }

    pub fn fingerprint_document(doc: &crate::schemas::content::DocumentBlock) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(b"document\0");
        for unit in doc.mime_type.as_utf16() {
            hasher.update(unit.to_le_bytes());
        }
        hasher.update(b"\0");
        for unit in doc.base64.as_utf16() {
            hasher.update(unit.to_le_bytes());
        }
        hasher.finalize().into()
    }

    pub fn record(&self, model: &RuntimeString, digest: [u8; 32], marker: TextBlock) {
        let key = RejectedMediaKey {
            model: Self::normalize_model_key(model),
            digest,
        };
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let std::collections::hash_map::Entry::Occupied(mut existing) =
            inner.entries.entry(key.clone())
        {
            existing.insert(marker);
            return;
        }
        if inner.entries.len() >= MAX_REJECTED_MEDIA_ENTRIES {
            if let Some(oldest) = inner.order.pop_front() {
                inner.entries.remove(&oldest);
            }
        }
        inner.order.push_back(key.clone());
        inner.entries.insert(key, marker);
    }

    pub fn apply_for_model(&self, model: &RuntimeString, messages: &mut [Message]) -> usize {
        let normalized_model = Self::normalize_model_key(model);
        let entries = {
            let inner = self
                .inner
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if inner.entries.is_empty() {
                return 0;
            }
            inner.entries.clone()
        };
        let lookup = |digest: [u8; 32]| -> Option<TextBlock> {
            entries
                .get(&RejectedMediaKey {
                    model: normalized_model.clone(),
                    digest,
                })
                .cloned()
        };
        let apply_blocks = |blocks: &mut [ContentBlock]| -> usize {
            let mut replaced = 0;
            for block in blocks.iter_mut() {
                match block {
                    ContentBlock::Image(image) => {
                        if let Some(marker) = lookup(Self::fingerprint_image(image)) {
                            *block = ContentBlock::Text(marker);
                            replaced += 1;
                        }
                    }
                    ContentBlock::Document(doc) => {
                        if let Some(marker) = lookup(Self::fingerprint_document(doc)) {
                            *block = ContentBlock::Text(marker);
                            replaced += 1;
                        }
                    }
                    ContentBlock::ToolResult(result) => {
                        for out in &mut result.content {
                            if let OutputBlock::Image(image) = out {
                                if let Some(marker) = lookup(Self::fingerprint_image(image)) {
                                    *out = OutputBlock::Text(marker);
                                    replaced += 1;
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            replaced
        };
        let mut total = 0;
        for message in messages.iter_mut() {
            match message {
                Message::User(user) => total += apply_blocks(&mut user.content),
                Message::Assistant(assistant) => total += apply_blocks(&mut assistant.content),
                Message::ToolResult(result) => {
                    for out in &mut result.content {
                        if let OutputBlock::Image(image) = out {
                            if let Some(marker) = lookup(Self::fingerprint_image(image)) {
                                *out = OutputBlock::Text(marker);
                                total += 1;
                            }
                        }
                    }
                    if let Some(extra) = &mut result.extra_user_blocks {
                        total += apply_blocks(extra);
                    }
                }
                Message::System(_) | Message::CompactBoundary(_) => {}
            }
        }
        total
    }
}

impl std::fmt::Debug for ContextHintState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.inner.lock().unwrap();
        formatter
            .debug_struct("ContextHintState")
            .field("model", &inner.model)
            .field("replacement_count", &inner.replacements.len())
            .finish()
    }
}

impl ContextHintState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot_clone(&self) -> Self {
        let mut copy = self.inner.lock().unwrap().clone();
        copy.cold_reclaim_armed = false;
        Self {
            inner: Mutex::new(copy),
            rejected_media: self.rejected_media.snapshot_clone(),
        }
    }

    pub fn rejected_media(&self) -> &RejectedMediaLedger {
        &self.rejected_media
    }

    /// Arm a one-shot cold-cache reclaim pass for the next main-thread turn.
    pub fn arm_cold_reclaim(&self) {
        self.inner.lock().unwrap().cold_reclaim_armed = true;
    }

    /// Consume the one-shot cold-cache reclaim flag.
    pub fn take_cold_reclaim_arm(&self) -> bool {
        let mut inner = self.inner.lock().unwrap();
        std::mem::replace(&mut inner.cold_reclaim_armed, false)
    }

    /// Returns true when a previously bound model changes. The query owner can
    /// use this before estimating context to invalidate prior usage anchors.
    pub fn bind_model(&self, model: &RuntimeString) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let changed = inner
            .model
            .as_ref()
            .is_some_and(|previous| previous != model);
        if inner.model.as_ref() != Some(model) {
            inner.model = Some(model.clone());
            inner.replacements.clear();
        }
        changed
    }

    /// Reapply only this model's still-retained tool ids. Model changes discard
    /// the old request projection; compaction naturally prunes retired ids.
    pub fn apply_frozen(&self, model: &RuntimeString, messages: &mut [Message]) {
        let ids = {
            let mut ids = HashSet::new();
            visit_results(messages, |id, _| {
                ids.insert(id.clone());
            });
            ids
        };
        let replacements = {
            let mut inner = self.inner.lock().unwrap();
            if inner.model.as_ref() != Some(model) {
                inner.model = Some(model.clone());
                inner.replacements.clear();
            }
            inner.replacements.retain(|id, _| ids.contains(id));
            inner.replacements.clone()
        };
        ContextHintProjection {
            replacements,
            estimated_tokens_saved: 0,
        }
        .apply(messages);
    }

    pub fn record_projection(&self, model: &RuntimeString, projection: &ContextHintProjection) {
        let mut inner = self.inner.lock().unwrap();
        // A request captured before a model change cannot repopulate the newer
        // model's prefix with its stale result.
        if inner.model.as_ref() == Some(model) {
            inner.replacements.extend(projection.replacements.clone());
        }
    }

    /// Record that the endpoint rejected `CONTEXT_HINT_BETA` for `model`, so
    /// subsequent requests in this session omit the beta header and body field.
    pub fn mark_beta_unsupported(&self, model: &RuntimeString) {
        self.inner
            .lock()
            .unwrap()
            .unsupported_models
            .insert(model.clone());
    }

    pub fn is_beta_unsupported(&self, model: &RuntimeString) -> bool {
        self.inner
            .lock()
            .unwrap()
            .unsupported_models
            .contains(model)
    }

    pub fn records(&self) -> Vec<(RuntimeString, RuntimeString)> {
        let mut records: Vec<_> = self
            .inner
            .lock()
            .unwrap()
            .replacements
            .iter()
            .map(|(id, body)| (id.clone(), body.clone()))
            .collect();
        records.sort_by(|a, b| a.0.cmp(&b.0));
        records
    }

    /// Restore native persisted decisions; the next request prunes ids that are
    /// no longer present before applying any replacement.
    pub fn restore_records(
        &self,
        model: &RuntimeString,
        records: Vec<(RuntimeString, RuntimeString)>,
    ) {
        let mut inner = self.inner.lock().unwrap();
        inner.model = Some(model.clone());
        inner.replacements = records.into_iter().collect();
    }

    /// Check for an actual write without allocating a second snapshot.
    pub(crate) fn has_pending_record(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        let Some(model) = &inner.model else {
            return false;
        };
        match &inner.persisted {
            Some((previous_model, records)) => {
                if inner.replacements.is_empty() && records.is_empty() {
                    return false;
                }
                model != previous_model
                    || records.len() != inner.replacements.len()
                    || records
                        .iter()
                        .any(|(id, body)| inner.replacements.get(id) != Some(body))
            }
            None => !inner.replacements.is_empty(),
        }
    }

    /// Return a complete changed snapshot for the ignored native rollout event.
    /// Repeated messages in one tool round do not duplicate unchanged records.
    pub fn take_pending_record(&self) -> Option<RuntimeJson> {
        let mut inner = self.inner.lock().unwrap();
        let model = inner.model.clone()?;
        let mut records: Vec<_> = inner
            .replacements
            .iter()
            .map(|(id, body)| (id.clone(), body.clone()))
            .collect();
        records.sort_by(|a, b| a.0.cmp(&b.0));
        let current = (model.clone(), records.clone());
        if inner.persisted.as_ref() == Some(&current) {
            return None;
        }
        let first_empty = records.is_empty()
            && inner
                .persisted
                .as_ref()
                .is_none_or(|(_, previous)| previous.is_empty());
        inner.persisted = Some(current);
        if first_empty {
            return None;
        }
        let mut payload = RuntimeObject::new();
        payload.insert("model", RuntimeJson::String(model));
        payload.insert(
            "records",
            RuntimeJson::Array(
                records
                    .into_iter()
                    .map(|(id, body)| {
                        RuntimeJson::Array(vec![RuntimeJson::String(id), RuntimeJson::String(body)])
                    })
                    .collect(),
            ),
        );
        Some(RuntimeJson::Object(payload))
    }

    /// Native event payloads remain separate from the model-visible transcript.
    /// Malformed records cannot replace a previous valid snapshot.
    pub fn restore_rollout(&self, items: &[RolloutItem]) {
        for item in items.iter().rev() {
            let RolloutItem::Event(event) = item else {
                continue;
            };
            if event.event != CONTEXT_HINT_ROLLOUT_EVENT {
                continue;
            }
            let Some(payload) = event.payload.as_ref() else {
                continue;
            };
            let Some(model) = payload.get("model").and_then(RuntimeJson::as_str) else {
                continue;
            };
            let Some(entries) = payload.get("records").and_then(RuntimeJson::as_array) else {
                continue;
            };
            let records: Option<Vec<_>> = entries
                .iter()
                .map(|entry| {
                    let pair = entry.as_array()?;
                    if pair.len() != 2 {
                        return None;
                    }
                    Some((pair[0].as_str()?.clone(), pair[1].as_str()?.clone()))
                })
                .collect();
            let Some(mut records) = records else { continue };
            records.sort_by(|a, b| a.0.cmp(&b.0));
            self.restore_records(model, records.clone());
            self.inner.lock().unwrap().persisted = Some((model.clone(), records));
            return;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HintErrorAction {
    None,
    /// Disable the hint and resend once after locally replacing old results.
    ClearAndRetry,
    /// Disable an unsupported beta and resend the otherwise unchanged request.
    StripAndRetry,
    /// Keep normal error handling, but remove the hint from subsequent retries.
    Strip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContextHintParams {
    /// The beta is declared even when there is not yet enough old output to
    /// justify the optional body field.
    pub enabled: bool,
    pub target_tokens_saved: u64,
}

/// One controller per provider call. Disabling it is sticky across physical
/// retries, so a rejected hint never creates an unbounded remediation loop.
#[derive(Debug, Clone, Default)]
pub struct ContextHintController {
    request: Option<ContextHintRequest>,
    declared: bool,
    disabled: bool,
}

impl ContextHintController {
    pub fn new(request: Option<&ContextHintRequest>, first_party: bool) -> Self {
        Self {
            request: request
                .filter(|request| first_party && request.enabled && request.main_thread)
                .cloned(),
            ..Self::default()
        }
    }

    pub fn build_request(&mut self, messages: &[Message]) -> Option<ContextHintParams> {
        self.declared = false;
        if self.request.is_none() || self.disabled {
            return None;
        }
        self.declared = true;
        Some(ContextHintParams {
            enabled: hint_candidates(messages).tokens_saved >= CONTEXT_HINT_MIN_SAVINGS,
            target_tokens_saved: CONTEXT_HINT_TARGET_TOKENS,
        })
    }

    pub fn beta_active(&self) -> bool {
        self.declared && !self.disabled
    }

    pub fn artifact_dir(&self) -> Option<&RuntimePath> {
        self.request.as_ref()?.artifact_dir.as_ref()
    }

    pub fn request_intent(&self) -> Option<&ContextHintRequest> {
        self.request.as_ref()
    }

    pub fn on_request_error(&mut self, error: &ProviderError) -> HintErrorAction {
        if !self.beta_active() {
            return HintErrorAction::None;
        }
        let lower = error
            .message
            .try_to_utf8()
            .map(|text| text.to_ascii_lowercase())
            .unwrap_or_default();
        let names_context_hint_beta = (lower.contains("beta") || lower.contains("header"))
            && lower.contains(CONTEXT_HINT_BETA);
        let action = match error.status {
            Some(422 | 424) if !names_context_hint_beta => HintErrorAction::ClearAndRetry,
            Some(400 | 422)
                if names_context_hint_beta
                    || (error.status == Some(400)
                        && error.message.contains("Unexpected value")
                        && error.message.contains("anthropic-beta")) =>
            {
                HintErrorAction::StripAndRetry
            }
            Some(409 | 529) => HintErrorAction::Strip,
            _ => HintErrorAction::None,
        };
        if action != HintErrorAction::None {
            self.disabled = true;
        }
        action
    }

    /// A statusless invalid-request event requires query-owned partial-output
    /// retirement before resampling. Other stream failures remain unchanged.
    pub fn classify_stream_error(&mut self, error: &ProviderError) -> bool {
        if !self.beta_active()
            || error.status.is_some()
            || error
                .error_type
                .as_ref()
                .is_none_or(|kind| kind != "invalid_request_error")
        {
            return false;
        }
        self.disabled = true;
        true
    }
}

#[derive(Debug, Clone, Default)]
struct HintCandidates {
    results: HashMap<RuntimeString, Vec<OutputBlock>>,
    tokens_saved: u64,
}

fn eligible_tool(name: &RuntimeString) -> bool {
    matches!(
        name.try_to_utf8().ok().as_deref(),
        Some(
            "Read"
                | "read"
                | "Bash"
                | "bash"
                | "PowerShell"
                | "powershell"
                | "exec_command"
                | "write_stdin"
                | "Grep"
                | "grep"
                | "Glob"
                | "glob"
                | "WebSearch"
                | "web_search"
                | "WebFetch"
                | "web_fetch"
                | "Edit"
                | "edit"
                | "apply_patch"
                | "Write"
                | "write"
        )
    )
}

fn already_replaced(content: &[OutputBlock]) -> bool {
    matches!(content, [OutputBlock::Text(text)] if
        text.text == CONTEXT_HINT_CLEARED_MARKER
            || text.text.starts_with(CONTEXT_HINT_PERSISTED_PREFIX)
            || text.text.starts_with(crate::context::tool_result_budget::BUDGET_REPLACEMENT_TAG))
}

fn result_tokens(content: &[OutputBlock]) -> u64 {
    content
        .iter()
        .map(|block| match block {
            OutputBlock::Text(text) => (text.text.len_utf16() as u64).saturating_add(2) / 4,
            OutputBlock::Image(image) => {
                crate::context::images::estimate_image_tokens(image).max(2_000)
            }
        })
        .sum()
}

fn visit_results(messages: &[Message], mut visit: impl FnMut(&RuntimeString, &[OutputBlock])) {
    for message in messages {
        match message {
            Message::ToolResult(result) => {
                visit(&result.tool_use_id, &result.content);
                for block in result.extra_user_blocks.as_deref().unwrap_or_default() {
                    if let ContentBlock::ToolResult(result) = block {
                        visit(&result.tool_use_id, &result.content);
                    }
                }
            }
            Message::User(user) => {
                for block in &user.content {
                    if let ContentBlock::ToolResult(result) = block {
                        visit(&result.tool_use_id, &result.content);
                    }
                }
            }
            _ => {}
        }
    }
}

fn hint_candidates(messages: &[Message]) -> HintCandidates {
    let eligible: Vec<_> = messages
        .iter()
        .filter_map(|message| match message {
            Message::Assistant(assistant) => Some(&assistant.content),
            _ => None,
        })
        .flatten()
        .filter_map(|block| match block {
            ContentBlock::ToolUse(tool) if eligible_tool(&tool.name) => Some(tool.id.clone()),
            _ => None,
        })
        .collect();
    let keep: HashSet<RuntimeString> = eligible
        .iter()
        .rev()
        .take(CONTEXT_HINT_KEEP_RECENT)
        .cloned()
        .collect();
    let clear: HashSet<RuntimeString> = eligible
        .iter()
        .filter(|id| !keep.contains(*id))
        .cloned()
        .collect();
    let mut result = HintCandidates::default();
    visit_results(messages, |id, content| {
        if clear.contains(id) && !already_replaced(content) {
            result.tokens_saved = result.tokens_saved.saturating_add(result_tokens(content));
            result.results.insert(id.clone(), content.to_vec());
        }
    });
    result
}

/// The complete replacement decisions for a single request projection. Keeping
/// these exact bodies across transport retries preserves the request prefix.
#[derive(Debug, Clone, Default)]
pub struct ContextHintProjection {
    pub replacements: HashMap<RuntimeString, RuntimeString>,
    pub estimated_tokens_saved: u64,
}

impl ContextHintProjection {
    pub fn apply(&self, messages: &mut [Message]) {
        for message in messages {
            match message {
                Message::ToolResult(result) => {
                    replace_result(&self.replacements, &result.tool_use_id, &mut result.content);
                    for block in result.extra_user_blocks.as_deref_mut().unwrap_or_default() {
                        if let ContentBlock::ToolResult(result) = block {
                            replace_result(
                                &self.replacements,
                                &result.tool_use_id,
                                &mut result.content,
                            );
                        }
                    }
                }
                Message::User(user) => {
                    for block in &mut user.content {
                        if let ContentBlock::ToolResult(result) = block {
                            replace_result(
                                &self.replacements,
                                &result.tool_use_id,
                                &mut result.content,
                            );
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

fn replace_result(
    replacements: &HashMap<RuntimeString, RuntimeString>,
    id: &RuntimeString,
    content: &mut Vec<OutputBlock>,
) {
    if let Some(replacement) = replacements.get(id) {
        *content = vec![OutputBlock::Text(TextBlock {
            text: replacement.clone(),
            citations: None,
            harness_envelope: None,
            message_id: None,
            phase: None,
        })];
    }
}

/// Plan and persist one local fallback. A missing/unwritable artifact directory
/// uses a marker in the request while the durable transcript retains the body.
pub async fn project_hint_edits(
    messages: &[Message],
    artifact_dir: Option<&RuntimePath>,
) -> ContextHintProjection {
    let candidates = hint_candidates(messages);
    if candidates.tokens_saved < CONTEXT_HINT_MIN_SAVINGS {
        return ContextHintProjection::default();
    }
    let mut projection = ContextHintProjection {
        estimated_tokens_saved: candidates.tokens_saved,
        ..Default::default()
    };
    for (id, content) in candidates.results {
        let mut replacement = RuntimeString::from(CONTEXT_HINT_CLEARED_MARKER);
        if let Some(dir) = artifact_dir {
            let stored = maybe_spill_result(
                content,
                SpillOptions {
                    max_chars: 0.0,
                    dir: dir.clone(),
                    id: hint_spill_id(&id),
                    preserve_trailing_note: false,
                },
                |_, _, path| {
                    RuntimeString::from(CONTEXT_HINT_PERSISTED_PREFIX)
                        .concat(&"Tool result saved to: ".into())
                        .concat(path.as_runtime_string())
                        .concat(&"\n\nUse read to view</persisted-output>".into())
                },
            )
            .await;
            if stored.spilled_path.is_some() {
                if let [OutputBlock::Text(text)] = stored.content.as_slice() {
                    replacement = text.text.clone();
                }
            }
        }
        projection.replacements.insert(id, replacement);
    }
    tracing::debug!(
        cleared = projection.replacements.len(),
        estimated_tokens_saved = projection.estimated_tokens_saved,
        keep_recent = CONTEXT_HINT_KEEP_RECENT,
        "context hint projection replaced old reconstructible tool results"
    );
    projection
}

/// Reclaim aged `read` outputs and image blocks once the provider prompt cache
/// has expired. Unlike server-hint fallback, cold-cache clearing applies
/// whenever any aged read/media result sits outside the recent working window
/// (`keep_recent`, floored at `1`), while leaving non-`read` text results to
/// [`crate::context::tool_result_budget::ColdReclaim`] so their preview spills
/// remain intact.
pub fn project_cold_read_and_media_reclaim(
    messages: &[Message],
    keep_recent: usize,
) -> ContextHintProjection {
    let keep_recent = keep_recent.max(1);
    let mut eligible_calls: Vec<(RuntimeString, bool)> = Vec::new();
    for message in messages {
        if let Message::Assistant(assistant) = message {
            for block in &assistant.content {
                if let ContentBlock::ToolUse(tool) = block {
                    if eligible_tool(&tool.name) {
                        let is_read = matches!(
                            tool.name.try_to_utf8().ok().as_deref(),
                            Some("Read" | "read")
                        );
                        eligible_calls.push((tool.id.clone(), is_read));
                    }
                }
            }
        }
    }
    let keep: HashSet<RuntimeString> = eligible_calls
        .iter()
        .rev()
        .take(keep_recent)
        .map(|(id, _)| id.clone())
        .collect();
    let clear_reads: HashMap<RuntimeString, bool> = eligible_calls
        .into_iter()
        .filter(|(id, _)| !keep.contains(id))
        .collect();
    if clear_reads.is_empty() {
        return ContextHintProjection::default();
    }

    let mut projection = ContextHintProjection::default();
    visit_results(messages, |id, content| {
        let Some(&is_read) = clear_reads.get(id) else {
            return;
        };
        if already_replaced(content) {
            return;
        }
        let has_image = content
            .iter()
            .any(|block| matches!(block, OutputBlock::Image(_)));
        if is_read || has_image {
            projection.estimated_tokens_saved = projection
                .estimated_tokens_saved
                .saturating_add(result_tokens(content));
            projection
                .replacements
                .insert(id.clone(), RuntimeString::from(CONTEXT_HINT_CLEARED_MARKER));
        }
    });
    if !projection.replacements.is_empty() {
        tracing::debug!(
            cleared = projection.replacements.len(),
            estimated_tokens_saved = projection.estimated_tokens_saved,
            keep_recent,
            "cold-cache pass cleared aged read and image tool results"
        );
    }
    projection
}

/// Deterministic, filesystem-safe artifact name derived from the tool call id:
/// re-projecting the same intact transcript reuses one artifact instead of
/// leaking a fresh file per episode.
fn hint_spill_id(id: &RuntimeString) -> RuntimeString {
    let cleaned: String = id
        .try_to_utf8()
        .unwrap_or_default()
        .chars()
        .take(160)
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        RuntimeString::from("hint-result")
    } else {
        RuntimeString::from(cleaned)
    }
}

/// Mirror of one clear episode: every read whose result just left the model's
/// view drops its read-state baseline, so a later edit must re-read the file
/// instead of relying on content the model can no longer see. Cleared results
/// of other tools and reads inside the keep-recent window are untouched.
pub fn invalidate_cleared_reads(
    messages: &[Message],
    projection: &ContextHintProjection,
    intent: &ContextHintRequest,
) {
    let Some(read_state) = intent.read_state.as_ref() else {
        return;
    };
    if projection.replacements.is_empty() {
        return;
    }
    let mut invalidated = 0usize;
    for message in messages {
        let Message::Assistant(assistant) = message else {
            continue;
        };
        for block in &assistant.content {
            let ContentBlock::ToolUse(tool) = block else {
                continue;
            };
            if !matches!(
                tool.name.try_to_utf8().ok().as_deref(),
                Some("Read" | "read")
            ) || !projection.replacements.contains_key(&tool.id)
            {
                continue;
            }
            let Some(input) = tool.input.as_object() else {
                continue;
            };
            let Some(path) = input
                .get("path")
                .or_else(|| input.get("file_path"))
                .and_then(RuntimeJson::as_string)
            else {
                continue;
            };
            let Ok(resolved) = resolve_runtime(&intent.cwd, &[RuntimePath::from(path.clone())])
            else {
                continue;
            };
            read_state.delete(&resolved);
            invalidated += 1;
        }
    }
    if invalidated > 0 {
        tracing::debug!(
            invalidated_reads = invalidated,
            cleared = projection.replacements.len(),
            "context hint clear dropped read-state baselines for cleared reads"
        );
    }
}

/// The query layer owns retiring any partial visible response. It can then use
/// this request clone for one retry; clearing the native intent prevents another
/// hint fallback for the same episode.
pub async fn stream_fallback_request(
    request: &ModelRequest,
    error: &ProviderError,
) -> Option<ModelRequest> {
    let intent = request.context_hints.as_ref()?;
    if !intent.enabled
        || !intent.main_thread
        || error
            .code
            .as_ref()
            .is_none_or(|code| code != CONTEXT_HINT_STREAM_FALLBACK_CODE)
    {
        return None;
    }
    let mut next = request.clone();
    intent
        .state
        .apply_frozen(&request.model, &mut next.messages);
    let projection = project_hint_edits(&next.messages, intent.artifact_dir.as_ref()).await;
    intent.state.record_projection(&request.model, &projection);
    invalidate_cleared_reads(&next.messages, &projection, intent);
    next.context_hints = None;
    projection.apply(&mut next.messages);
    Some(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::runtime_json;
    use crate::schemas::content::ToolUseBlock;
    use crate::schemas::message::{AssistantMessage, ToolResultMessage};
    use crate::types::file_state::RecordOptions;

    fn unique_dir(tag: &str) -> std::path::PathBuf {
        let mut dir = std::env::temp_dir();
        dir.push(format!(
            "klaus-context-hints-{tag}-{}-{:?}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_nanos())
                .unwrap_or_default()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn runtime_path(dir: &std::path::Path) -> RuntimePath {
        RuntimePath::from(dir.to_string_lossy().into_owned())
    }

    fn pair(name: &str, id: &str, input: &str, body: String) -> [Message; 2] {
        [
            Message::Assistant(AssistantMessage {
                uuid: RuntimeString::from(format!("assistant-{id}")),
                model: RuntimeString::from("hint-model"),
                usage: None,
                content: vec![ContentBlock::ToolUse(ToolUseBlock {
                    id: RuntimeString::from(id),
                    name: RuntimeString::from(name),
                    input: runtime_json::parse(&RuntimeString::from(input)).unwrap(),
                    tool_kind: None,
                    thought_signature: None,
                })],
            }),
            Message::ToolResult(ToolResultMessage {
                uuid: RuntimeString::from(format!("result-{id}")),
                tool_use_id: RuntimeString::from(id),
                content: vec![OutputBlock::Text(TextBlock {
                    text: RuntimeString::from(body),
                    citations: None,
                    harness_envelope: None,
                    message_id: None,
                    phase: None,
                })],
                is_error: false,
                skipped: false,
                tool_kind: None,
                native_tool_output: None,
                output: None,
                extra_user_blocks: None,
            }),
        ]
    }

    #[tokio::test]
    async fn persisted_reference_is_wrapped_and_the_artifact_name_is_deterministic() {
        let host = unique_dir("persist");
        let dir = runtime_path(&host);
        let mut messages: Vec<Message> = Vec::new();
        messages.extend(pair(
            "read",
            "tool-a",
            r#"{"path":"a.txt"}"#,
            "x".repeat(80_000),
        ));
        for index in 0..5 {
            messages.extend(pair(
                "read",
                &format!("tool-keep-{index}"),
                r#"{"path":"kept.txt"}"#,
                format!("recent result {index}"),
            ));
        }
        let projection = project_hint_edits(&messages, Some(&dir)).await;
        assert_eq!(projection.replacements.len(), 1);
        let replacement = &projection.replacements[&RuntimeString::from("tool-a")];
        assert!(replacement.starts_with("<persisted-output>Tool result saved to: "));
        assert!(replacement.ends_with("\n\nUse read to view</persisted-output>"));
        let names: Vec<String> = std::fs::read_dir(&host)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["tool-a.txt".to_string()]);
        // A later episode re-projects the same intact transcript and must reuse
        // the one artifact instead of leaking another file per retry.
        let again = project_hint_edits(&messages, Some(&dir)).await;
        assert_eq!(
            again.replacements[&RuntimeString::from("tool-a")]
                .try_to_utf8()
                .unwrap(),
            replacement.try_to_utf8().unwrap()
        );
        assert_eq!(std::fs::read_dir(&host).unwrap().count(), 1);
        std::fs::remove_dir_all(&host).unwrap();
    }

    #[tokio::test]
    async fn clearing_reads_drops_their_baselines_but_keeps_other_tools() {
        let host = unique_dir("invalidate");
        let cwd = runtime_path(&host);
        let cache = Arc::new(InMemoryFileStateCache::default());
        let cleared = resolve_runtime(&cwd, &[RuntimePath::from("cleared.txt")]).unwrap();
        let kept = resolve_runtime(&cwd, &[RuntimePath::from("kept.txt")]).unwrap();
        let shell = resolve_runtime(&cwd, &[RuntimePath::from("shell.txt")]).unwrap();
        for path in [&cleared, &kept, &shell] {
            cache.record(path, 1.0, RecordOptions::default());
        }
        let mut messages: Vec<Message> = Vec::new();
        messages.extend(pair(
            "bash",
            "tool-0",
            r#"{"path":"shell.txt"}"#,
            "x".repeat(80_000),
        ));
        messages.extend(pair(
            "read",
            "tool-1",
            r#"{"path":"cleared.txt"}"#,
            "y".repeat(40_000),
        ));
        for index in 2..7 {
            messages.extend(pair(
                "read",
                &format!("tool-{index}"),
                r#"{"path":"kept.txt"}"#,
                format!("recent result {index}"),
            ));
        }
        let intent = ContextHintRequest {
            enabled: true,
            main_thread: true,
            artifact_dir: None,
            cwd: cwd.clone(),
            read_state: Some(cache.clone()),
            state: Arc::new(ContextHintState::new()),
        };
        let projection = project_hint_edits(&messages, None).await;
        assert_eq!(projection.replacements.len(), 2);
        assert!(projection
            .replacements
            .contains_key(&RuntimeString::from("tool-0")));
        assert!(projection
            .replacements
            .contains_key(&RuntimeString::from("tool-1")));
        invalidate_cleared_reads(&messages, &projection, &intent);
        assert!(
            !cache.has(&cleared),
            "a cleared read must drop its read-state baseline"
        );
        assert!(
            cache.has(&shell),
            "a cleared non-read tool never held a read baseline to drop"
        );
        assert!(cache.has(&kept), "kept reads stay tracked");
        std::fs::remove_dir_all(&host).unwrap();
    }
}
