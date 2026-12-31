use super::bare_tool_context;
use super::continuation_turn_options;
use super::home_dir;
use super::is_unc_path;
use super::join_path;
use super::join_runtime_strings;
use super::output_to_content;
use super::resolve_runtime_join;
use super::runtime_error_message_to_public_host;
use super::runtime_path_to_file_io_host;
use super::runtime_path_to_skill_shell_host;
use super::runtime_provider_name_to_log_host;
use super::runtime_text_to_at_mention_host;
use super::runtime_trim;
use super::to_content_blocks;
use super::to_store_compaction;
use super::tool_lifecycle_rollout_writer;
use super::validate_native_pdf_provider;
use super::ActiveTurnLease;
use super::AnyTool;
use super::EngineEventStream;
use super::Input;
use super::PermissionDecision;
use super::QueryCompactionRecord;
use super::Session;
use super::SetupContextClaim;
use super::SlashCommandOutcome;
use super::SnapshotDecisionOrderedSink;
use super::SystemPromptResolvable;
use super::SystemPromptThunk;
use super::ThinkingConfig;
use super::Turn;
use super::TurnAdmissionError;
use super::TurnLifecycleStream;
use super::TurnOptions;
use super::TurnResult;
use super::UserContentPart;
use super::ValidatedInput;
use crate::capabilities::RuntimeCapabilityResolution;
use crate::context::at_mention::extract_agent_mentions;
use crate::context::at_mention::extract_file_mentions;
use crate::context::at_mention::has_at_mention;
use crate::context::at_mention::FileMention;
use crate::context::tokens::tokens_from_usage;
use crate::context::tokens::{estimate_context_tokens, estimate_context_tokens_with_prefix};
use crate::engine::message_queue::QueuePriority;
use crate::engine::message_queue::QueuedMessage;
use crate::engine::message_queue::QueuedValue;
use crate::engine::query::QueryParams;
use crate::engine::query::ToolContextFactory;
use crate::engine::web_search_select::select_web_search;
use crate::extensions::commands::LocalRunOutcome;

struct ManagedStepAdmission {
    session: Arc<Session>,
    slot: super::InferenceSlot,
    initial: Arc<super::InferenceBundle>,
    reviewer: Arc<RwLock<Option<crate::types::permission::ApprovalsReviewer>>>,
    inner: Option<Arc<dyn crate::engine::query::ProviderCallAdmission>>,
}

impl crate::engine::query::ProviderCallAdmission for ManagedStepAdmission {
    fn prepare_request(
        &self,
        request: &mut crate::types::provider::ModelRequest,
    ) -> Result<(), RuntimeString> {
        if let Some(inner) = &self.inner {
            inner.prepare_request(request)?;
        }
        let bundle = Session::bundle_from_slot(&self.slot, &self.initial);
        let requirements = bundle
            .load_review_requirements_sync()
            .map_err(|error| RuntimeString::from(error.to_string()))?;
        let policy = self
            .session
            .resolve_managed_step_policy(&requirements, &request.model)
            .map_err(RuntimeString::from)?;
        *self.reviewer.write_recover() = policy.approvals_reviewer;
        // Enter the inner call boundary only after every pre-transport refusal.
        // A rejected request leaves a pending Setup claim prepared, so its
        // existing lease drop releases it rather than recording an unknown call.
        // The provider factory follows this method without an intervening await.
        if let Some(inner) = &self.inner {
            inner.before_call()?;
        }
        Ok(())
    }

    fn take_admitted_request_context(
        &self,
    ) -> Option<(Vec<Message>, Vec<crate::types::provider::SystemPromptPart>)> {
        self.inner
            .as_ref()
            .and_then(|inner| inner.take_admitted_request_context())
    }

    fn input_budget_exceeded(&self) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.input_budget_exceeded())
    }

    fn clear_input_budget_failure(&self) {
        if let Some(inner) = &self.inner {
            inner.clear_input_budget_failure();
        }
    }

    fn before_call(&self) -> Result<(), RuntimeString> {
        // The driver invokes this before the final wire request exists.
        // The composed inner boundary is admitted at the end of preparation.
        Ok(())
    }

    fn call_returned(&self) -> crate::engine::query::ProviderCallAdmissionReceipt {
        self.inner.as_ref().map_or_else(
            || Box::pin(async { Ok(()) }) as crate::engine::query::ProviderCallAdmissionReceipt,
            |inner| inner.call_returned(),
        )
    }

    fn call_panicked(&self) -> crate::engine::query::ProviderCallAdmissionReceipt {
        self.inner.as_ref().map_or_else(
            || Box::pin(async { Ok(()) }) as crate::engine::query::ProviderCallAdmissionReceipt,
            |inner| inner.call_panicked(),
        )
    }
}

/// The uuid every message variant carries, for turn-index bookkeeping.
fn message_uuid(message: &Message) -> Option<&RuntimeString> {
    match message {
        Message::User(m) => Some(&m.uuid),
        Message::Assistant(m) => Some(&m.uuid),
        Message::ToolResult(m) => Some(&m.uuid),
        Message::System(m) => Some(&m.uuid),
        Message::CompactBoundary(m) => Some(&m.uuid),
    }
}

/// Persist the tool lifecycle before publishing the same transition to the live
/// turn index.
///
/// The rollout is the durable record, but a LIVE `get_history` reads the index, so
/// a tool the stop killed has to be known in both places or the same turn answers
/// differently before and after a reopen.
fn tool_lifecycle_index_writer(
    session: Arc<Session>,
    sink: Option<crate::engine::query::OnToolLifecycle>,
) -> Option<crate::engine::query::OnToolLifecycle> {
    let sink = sink.map(Arc::new);
    Some(Box::new(move |record| {
        let session = session.clone();
        let sink = sink.clone();
        Box::pin(async move {
            if let Some(sink) = sink {
                sink(record.clone()).await?;
            }
            if record.phase == crate::types::events::ToolLifecyclePhase::Cancelled {
                let mut index = session.turn_index.lock_recover();
                let cancelled = index
                    .turn_cancelled_tools
                    .entry(record.turn_id)
                    .or_default();
                if !cancelled.contains(&record.tool_use_id) {
                    cancelled.push(record.tool_use_id);
                }
            }
            Ok(())
        })
    }))
}

/// Group one directly-persisted message under the running turn.
async fn record_turn_message(session: &Session, message: &Message, turn_id: &RuntimeString) {
    session.capture_review_message(message, turn_id).await;
    index_turn_message(session, message, turn_id);
}

fn index_turn_message(session: &Session, message: &Message, turn_id: &RuntimeString) {
    if let Some(uuid) = message_uuid(message) {
        session
            .turn_index
            .lock_recover()
            .message_turn
            .insert(uuid.clone(), turn_id.clone());
    }
}

/// Model-visible guidance persisted when the user interrupts a turn.
///
/// The turn's aborted state alone tells the model nothing about what an
/// interrupt did and did not stop, and it keeps acting on stale assumptions:
/// waiting on a background shell that is still running, re-running a command
/// that already half-applied, or expecting a sub-agent that was just cancelled.
/// This is written as a durable message rather than injected at resume, so the
/// guidance reaches the model on the very next request AND survives a restart
/// (history replay carries it like any other message).
///
/// Every claim here is the interrupt path's actual behaviour, not a generic
/// warning:
///   - background shells keep running; only the turn's own cancellation tokens
///     are fired;
///   - a tool call or command that was in flight may have partially executed,
///     since cancellation cannot roll back a side effect;
///   - accepted sub-agents retain their independent task and mailbox lifetimes;
///   - an unfinished child creation may be cancelled before input acceptance.
fn user_interrupt_guidance_message(turn_id: &RuntimeString) -> Message {
    let text = RuntimeString::from(
        "The user interrupted the previous turn on purpose. Background shells started with runInBackground are still running and were not stopped by the interrupt: read their output with TaskOutput, wait with Yield, and stop one with TaskStop when it is no longer wanted. Any tool call or command that was in flight may have partially executed, so check the current state before repeating it. Accepted sub-agents, including persistent teammates, continue independently. Stop a specific sub-agent explicitly when needed; an unfinished creation may have been cancelled before acceptance.",
    );
    Message::User(UserMessage {
        question_answer: None,
        // Unique per turn: a message uuid is the turn-attribution key, so two
        // interrupts in one session must not share an identity and cross-wire
        // their turn grouping on replay.
        uuid: RuntimeString::from("turn-interrupted-").concat(turn_id),
        content: vec![ContentBlock::Text(TextBlock {
            text,
            citations: None,
            harness_envelope: Some(crate::schemas::content::HarnessEnvelope::SystemReminder),
            message_id: None,
            phase: None,
        })],
        is_meta: Some(true),
    })
}

/// Build the host-only rendering record paired with one durable user message.
pub(crate) fn user_display_message(
    message_uuid: RuntimeString,
    metadata: &RuntimeJson,
    record_uuid: RuntimeString,
) -> Message {
    let mut envelope = RuntimeObject::new();
    envelope.insert("messageUuid", RuntimeJson::String(message_uuid));
    envelope.insert("localRender", metadata.clone());
    Message::System(SystemMessage {
        uuid: record_uuid,
        text: runtime_json::stringify(&RuntimeJson::Object(envelope)),
        subtype: SystemSubtype::UserDisplay,
    })
}

/// Rollout event discriminator for a turn's terminal state record: the renderer
/// reads these (alongside the `turn_context` boundary) to group history messages
/// by turn and to know whether each turn ended completed/interrupted/failed.
pub const TURN_LIFECYCLE_ROLLOUT_EVENT: &str = "turn_lifecycle";
/// Rollout event discriminator for ONE file edit this session performed. Written
/// per edit rather than as a running total so a resume can replay the same fold
/// the live session applied; a host asks for the folded set with
/// `get_file_changes`.
pub const FILE_CHANGE_ROLLOUT_EVENT: &str = "file_change";

/// Persist per-edit metadata and bounded per-edit preview without repeating
/// the cumulative `turnDiff` on every intermediate edit in the same turn.
fn intermediate_file_change_rollout_payload(
    change: &crate::types::events::FileChange,
) -> Option<RuntimeJson> {
    let slim = crate::types::events::FileChange {
        path: change.path.clone(),
        kind: change.kind,
        diff: change.diff.clone(),
        turn_diff: None,
        added: change.added,
        removed: change.removed,
    };
    crate::runtime_values::runtime_codec::encode_value(&slim).ok()
}

/// Persist the turn's final consolidated cumulative diff once per file at turn
/// end, without re-encoding a per-edit `diff`.
fn final_turn_file_change_rollout_payload(
    file: &crate::engine::session::SessionFileChange,
) -> Option<RuntimeJson> {
    let summary = crate::types::events::FileChange {
        path: file.path.clone(),
        kind: file.kind,
        diff: None,
        turn_diff: file.turn_diff.clone(),
        added: file.added,
        removed: file.removed,
    };
    crate::runtime_values::runtime_codec::encode_value(&summary).ok()
}
use crate::engine::session::is_session_shutdown_refusal;
use crate::goal::runtime::{GoalContinuation, GoalStopReason};
use crate::memory::snapshot_decision::AgentMemorySnapshotApplyError;
use crate::memory::snapshot_decision::AgentMemorySnapshotDecisionAudit;
use crate::runtime_values::runtime_json;
use crate::runtime_values::RuntimeJson;
use crate::runtime_values::RuntimeObject;
use crate::runtime_values::RuntimePath;
use crate::runtime_values::RuntimeString;
use crate::schemas::config::TotalTokensReminderMode;
use crate::schemas::content::ContentBlock;
use crate::schemas::content::TextBlock;
use crate::schemas::message::Message;
use crate::schemas::message::SystemMessage;
use crate::schemas::message::SystemSubtype;
use crate::schemas::message::Usage;
use crate::schemas::message::UserMessage;
use crate::schemas::rollout::SessionRole;
use crate::schemas::rollout::TurnContextSnapshot;
use crate::store::session_store::AppendEventOptions;
use crate::sync_ext::{MutexExt, RwLockExt};
use crate::tasks::task_store::get_task_list_id;
use crate::tools::builtins::tool_search::ensure_tool_search_with_late_mcp;
use crate::tools::pool::build_tool_pool;
use crate::tools::pool::to_tool_specs;
use crate::tools::pool::BuildPoolOptions;
use crate::types::errors::EngineError;
use crate::types::errors::EngineErrorCode;
use crate::types::errors::InputValidationError;
use crate::types::errors::TerminalReason;
use crate::types::errors::ToolError;
use crate::types::events::EngineEvent;
use crate::types::events::NotificationLevel;
use crate::types::events::ThreadItem;
use crate::types::file_state::FileStateCache;
use crate::types::json::runtime_schema_from_static;
use crate::types::json::Json;
use crate::types::permission::PermissionUpdate;
use crate::types::provider::{
    ANTIGRAVITY_IMPLICIT_CACHE_COLD_AFTER_MS, PROMPT_CACHE_COLD_AFTER_MS,
};
use crate::types::tool::RunBashOptions;
use crate::types::tool::ToolContext;
use async_stream::stream;
use futures::stream::StreamExt;
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};
use tokio_util::sync::CancellationToken;

/// Own the complete pending batch until history durably owns its original IDs.
struct PendingResumeBatch {
    queue: Arc<crate::engine::message_queue::MessageQueue>,
    items: Vec<Arc<QueuedMessage>>,
    content: Vec<Vec<ContentBlock>>,
}

impl Drop for PendingResumeBatch {
    fn drop(&mut self) {
        self.queue.release_pending_resume(&self.items);
    }
}

impl Session {
    async fn recover_portable_context(
        &self,
        messages: Vec<Message>,
    ) -> Result<Vec<Message>, RuntimeString> {
        if let Some(rollout) = self.persistence.rollout() {
            rollout.flush().await.map_err(|error| {
                RuntimeString::from(format!(
                    "Cannot flush local context before migration: {error}"
                ))
            })?;
        }
        let store = self.persistence.store().ok_or_else(|| {
            RuntimeString::from("Original local history is unavailable for this conversation.")
        })?;
        let mut snapshots = Vec::new();
        let mut thread = self
            .id
            .try_to_utf8()
            .map_err(|_| RuntimeString::from("The conversation identity is invalid."))?;
        let mut visited = std::collections::HashSet::new();
        for _ in 0..32 {
            if !visited.insert(thread.clone()) {
                return Err("The local context ancestry contains a cycle.".into());
            }
            let snapshot = store.read_thread(&thread).await.map_err(|error| {
                RuntimeString::from(format!("Cannot read original local context: {error}"))
            })?;
            // Side tasks and subagents link to their origin through the parent
            // thread while forks use the fork source; both inherit history whose
            // checkpoint archives live in the origin rollout.
            let parent = snapshot
                .meta
                .forked_from_id
                .clone()
                .or_else(|| snapshot.meta.parent_thread_id.clone())
                .and_then(|id| id.try_to_utf8().ok());
            snapshots.push(snapshot.raw_items);
            match crate::store::portable_history::recover_portable_history(&messages, &snapshots) {
                Ok(restored) => return Ok(restored),
                Err(error) => match parent {
                    Some(parent) => thread = parent,
                    None => return Err(error),
                },
            }
        }
        Err("The local context ancestry exceeds the recovery limit.".into())
    }

    // ---- the turn loop ----

    pub fn runtime_capability_snapshot_for_turn(
        &self,
        opts: &TurnOptions,
    ) -> RuntimeCapabilityResolution {
        let selected = opts
            .selected_capability_roots
            .as_deref()
            .or(self.selected_capability_roots.as_deref());
        self.plugin_projection()
            .map(|projection| projection.runtime_capabilities.clone())
            .unwrap_or_else(|| self.runtime_capabilities.clone())
            .resolve_selected(selected)
    }

    /// Atomically claim one pending main-thread now/next batch for ONE turn.
    /// Caller must serialize this with foreground runs and supply its stop fence.
    pub async fn resume_pending_streamed(
        self: &Arc<Self>,
        opts: TurnOptions,
    ) -> Result<Option<Turn>, RuntimeString> {
        if self.meta.role == Some(SessionRole::SideTask) || self.meta.parent_thread_id.is_some() {
            return Err("pending continuation requires an ordinary main session".into());
        }
        if self.turn.is_active() {
            return Err("a foreground turn is still active".into());
        }
        if opts
            .signal
            .as_ref()
            .is_some_and(|signal| signal.is_cancelled())
        {
            return Err("pending continuation interrupted".into());
        }
        let queue = self.conversation.queue().clone();
        let mut batch = PendingResumeBatch {
            items: queue.reserve_pending_resume()?,
            content: Vec::new(),
            queue,
        };
        if batch.items.is_empty() {
            return Ok(None);
        }
        batch.queue.await_pending_durability().await?;
        let mut validated = self
            .validate_input_for_turn(Input::Parts(Vec::new()), &opts)
            .map_err(|error| RuntimeString::from(error.message))?;
        let mut media_count = 0usize;
        let mut media_encoded_bytes = 0usize;
        for item in &batch.items {
            let input = match &item.value {
                QueuedValue::Text(text) => Input::Text(text.clone()),
                QueuedValue::Blocks(blocks) => Input::Parts(
                    blocks
                        .iter()
                        .map(|block| match block {
                            ContentBlock::Text(text) => Ok(UserContentPart::Text {
                                text: text.text.clone(),
                                harness_envelope: text.harness_envelope,
                            }),
                            ContentBlock::Image(image) => Ok(UserContentPart::Image {
                                base64: image.base64.clone(),
                                mime_type: image.mime_type.clone(),
                                source_path: image.source_path.clone(),
                            }),
                            ContentBlock::Document(document) => Ok(UserContentPart::Document {
                                base64: document.base64.clone(),
                                mime_type: document.mime_type.clone(),
                                filename: document.filename.clone(),
                            }),
                            ContentBlock::Media(media) => Ok(UserContentPart::Media {
                                base64: media.base64.clone(),
                                mime_type: media.mime_type.clone(),
                                filename: media.filename.clone(),
                            }),
                            _ => Err(RuntimeString::from(
                                "pending input contains unsupported user content",
                            )),
                        })
                        .collect::<Result<_, _>>()?,
                ),
            };
            let checked = self
                .validate_input_for_turn(input, &opts)
                .map_err(|error| RuntimeString::from(error.message))?;
            if let Input::Parts(parts) = &checked.input {
                for part in parts {
                    if let UserContentPart::Media { base64, .. } = part {
                        media_count += 1;
                        media_encoded_bytes = media_encoded_bytes
                            .checked_add(base64.len_utf16())
                            .ok_or_else(|| {
                            RuntimeString::from("pending media byte count overflow")
                        })?;
                    }
                }
                if media_count > crate::provider::native_media::MAX_MEDIA_INPUT_PARTS
                    || media_encoded_bytes
                        > crate::provider::native_media::MAX_MEDIA_INPUT_TOTAL_BYTES.div_ceil(3) * 4
                {
                    return Err("Pending input exceeds the native media limit; edit the queued batch before retrying".into());
                }
            }
            batch.content.push(to_content_blocks(&checked.input));
            validated.pdf_bytes = validated
                .pdf_bytes
                .checked_add(item.pdf_bytes)
                .ok_or_else(|| RuntimeString::from("pending PDF byte count overflow"))?;
            validated.pdf_documents = validated
                .pdf_documents
                .checked_add(item.pdf_documents)
                .ok_or_else(|| RuntimeString::from("pending PDF document count overflow"))?;
        }
        if validated.pdf_bytes > super::MAX_DIRECT_PDF_INPUT_BYTES
            || validated.pdf_documents > super::MAX_DIRECT_PDF_DOCUMENTS
        {
            return Err("Pending input exceeds the per-turn PDF limit; edit the queued batch before retrying".into());
        }
        if validated.pdf_bytes > 0 {
            self.validate_native_pdf_model(&validated.model)
                .map_err(|error| RuntimeString::from(error.message))?;
        }
        if opts
            .signal
            .as_ref()
            .is_some_and(|signal| signal.is_cancelled())
        {
            return Err("pending continuation interrupted".into());
        }
        Ok(Some(self.run_streamed_validated_with_pending(
            validated,
            opts,
            Some(batch),
        )))
    }

    /// Run a turn, returning its live engine-event stream.
    pub fn run_streamed(self: &Arc<Self>, input: Input, opts: TurnOptions) -> Turn {
        self.mark_turn_arrived_for_prewarm();
        let Ok(_inference_activity) = self.begin_inference_activity() else {
            return self.defer_model_update_turn(input, opts, None);
        };
        let validated = match self.validate_input_for_turn(input, &opts) {
            Ok(input) => input,
            Err(error) => {
                let engine_error = EngineError {
                    code: EngineErrorCode::InvalidInput,
                    message: error.message.clone().into(),
                    cause: Some(Box::new(error)),
                    request_id: None,
                    provider_kind: None,
                    retry_after_ms: None,
                };
                let rejected = self.clone();
                let events = stream! {
                    let event = EngineEvent::TurnFailed { inference: None,
                        error: engine_error
                    };
                    if let Some(observer) = &rejected.observer {
                        observer.lock_recover().on_event(&event);
                    }
                    rejected.log_event(&event);
                    yield event;
                };
                return Turn {
                    events: Box::pin(events),
                    rewind_turn_id: None,
                };
            }
        };
        self.run_streamed_validated(validated, opts)
    }

    /// Start a turn from the opaque validation result used by protocol
    /// boundaries. This prevents a second base64 decode between pre-checkpoint
    /// validation and core persistence.
    ///
    /// Each call owns one real turn. Goal continuations return to the ordinary
    /// admission queue before another turn can start.
    pub fn run_streamed_validated(
        self: &Arc<Self>,
        validated: ValidatedInput,
        opts: TurnOptions,
    ) -> Turn {
        self.run_streamed_validated_with_pending(validated, opts, None)
    }

    fn run_streamed_validated_with_pending(
        self: &Arc<Self>,
        validated: ValidatedInput,
        opts: TurnOptions,
        pending_resume: Option<PendingResumeBatch>,
    ) -> Turn {
        self.mark_turn_arrived_for_prewarm();
        self.run_goal_coordinated(validated, opts, pending_resume, None)
    }

    /// Admit saved goal work through the same turn boundary as explicit input.
    pub async fn run_goal_idle_streamed(
        self: &Arc<Self>,
        opts: TurnOptions,
    ) -> Result<Option<Turn>, RuntimeString> {
        self.run_goal_idle_streamed_for(None, opts).await
    }

    /// A reserved successor may consume only the generation it reserved.
    pub async fn run_goal_idle_streamed_for(
        self: &Arc<Self>,
        expected: Option<&RuntimeString>,
        opts: TurnOptions,
    ) -> Result<Option<Turn>, RuntimeString> {
        if self.collaboration_mode() == crate::planning::CollaborationMode::Plan
            || opts
                .goal_pending_input
                .as_ref()
                .is_some_and(|pending| pending())
            || self.goal_idle_has_pending_work()
        {
            return Ok(None);
        }
        let Some(goal) = self.goal_runtime() else {
            return Ok(None);
        };
        goal.set_progress_tool_enabled(
            self.collaboration_mode() == crate::planning::CollaborationMode::Default
                && self
                    .current_tools()
                    .iter()
                    .any(|tool| tool.name() == "update_plan"),
        );
        match goal
            .continuation_if_idle(self.has_pending_user_prompt())
            .await
            .map_err(|error| RuntimeString::from(error.to_string()))?
        {
            GoalContinuation::Stop => Ok(None),
            GoalContinuation::Continue { goal, prompt } => {
                if expected.is_some_and(|expected| expected != &goal.goal_id) {
                    return Ok(None);
                }
                let opts = continuation_turn_options(&opts);
                let input = self
                    .validate_input_for_turn(Input::Text(prompt.into()), &opts)
                    .map_err(|error| RuntimeString::from(error.message))?;
                Ok(Some(self.run_goal_coordinated(
                    input,
                    opts,
                    None,
                    Some(goal.goal_id),
                )))
            }
        }
    }

    fn goal_idle_has_pending_work(&self) -> bool {
        self.turn.is_active()
            || self.planning.snapshot().is_ok_and(|snapshot| {
                snapshot
                    .implementation
                    .is_some_and(|receipt| receipt.admission == "pending")
            })
            || !self.pending_questions().is_empty()
            || self
                .goal_runtime()
                .is_some_and(|goal| goal.has_descendant_work())
    }

    fn pending_resume_starts_real_user_turn(pending_resume: Option<&PendingResumeBatch>) -> bool {
        pending_resume.is_some_and(|batch| {
            batch.items.iter().any(|item| {
                item.is_meta != Some(true)
                    && item.mode != "task-notification"
                    && item.mode != "subagent-message"
                    && match &item.value {
                        QueuedValue::Text(_) => true,
                        QueuedValue::Blocks(blocks) => {
                            !blocks.is_empty()
                                && !blocks.iter().all(|block| {
                                    matches!(
                                        block,
                                        ContentBlock::Text(text)
                                            if text.harness_envelope
                                                == Some(crate::schemas::content::HarnessEnvelope::SystemReminder)
                                    )
                                })
                        }
                    }
            })
        })
    }

    fn run_goal_coordinated(
        self: &Arc<Self>,
        validated: ValidatedInput,
        mut opts: TurnOptions,
        pending_resume: Option<PendingResumeBatch>,
        expected_goal: Option<RuntimeString>,
    ) -> Turn {
        if opts.permission_mode_override.is_some() {
            return self.rejected_input_turn(InputValidationError::new(
                crate::types::errors::InputValidationErrorCode::UnsupportedInput,
                "Per-turn permissionMode is retired; update the session runtime policy instead.",
            ));
        }
        let Some(goal) = self.goal_runtime() else {
            return self.run_one_turn_streamed_validated(validated, opts, pending_resume, None);
        };
        let rewind_turn_id = if expected_goal.is_none()
            && !opts.meta_input
            && (crate::store::history_rewind::input_starts_real_user_turn(&validated.input, false)
                || Self::pending_resume_starts_real_user_turn(pending_resume.as_ref()))
        {
            let tid = opts
                .turn_id
                .clone()
                .filter(|id| !id.is_empty())
                .unwrap_or_else(|| RuntimeString::from((self.deps.uuid)()));
            opts.turn_id = Some(tid.clone());
            Some(tid)
        } else {
            None
        };
        let this = self.clone();
        let events = stream! {
            let captured_mode=this.collaboration_mode();
            let executing=captured_mode!=crate::planning::CollaborationMode::Plan;
            let automatic=expected_goal.is_some();
            if automatic&&opts.goal_pending_input.as_ref().is_some_and(|pending|pending()){return;}
            if let Err(error)=goal.on_turn_start_for(automatic,expected_goal.as_ref(),executing).await {
                if error.kind()!=std::io::ErrorKind::Interrupted {yield EngineEvent::TurnFailed{inference:None,error:super::internal_err(&format!("goal turn admission failed: {error}"))};}
                return;
            }
            #[cfg(any(test, feature="testing"))]
            goal.testing_note_phase("goal.admitted");
            let turn_epoch=goal.callback_epoch();
            let mut settlement=goal.turn_guard(turn_epoch);
            let mut failure=None;
            let mut aborted=false;
            {
                let mut events=this.run_one_turn_streamed_validated(validated,opts,pending_resume,Some(captured_mode)).events;
                while let Some(event)=events.next().await {
                    goal.note_event(&event);
                    match &event {
                        EngineEvent::TurnFailed{error,..}=>failure=Some(GoalStopReason::from_engine_error(error)),
                        EngineEvent::TurnCompleted{stop_reason,..}=>{aborted=*stop_reason==TerminalReason::Aborted;if !matches!(stop_reason,TerminalReason::Completed|TerminalReason::Aborted){failure=Some(GoalStopReason::from_terminal_reason(*stop_reason));}},
                        _=>{}
                    }
                    if let Some(reason)=failure.clone() {settlement.note_terminal(crate::goal::runtime::GoalTurnSettlement::Failed(reason));}
                    else if matches!(&event,EngineEvent::TurnCompleted{..}) {settlement.note_terminal(if aborted {crate::goal::runtime::GoalTurnSettlement::Aborted}else{crate::goal::runtime::GoalTurnSettlement::Completed});}
                    yield event;
                }
            }
            let settled=settlement.finish().await;
            if let Err(error)=settled {yield EngineEvent::TurnFailed{inference:None,error:super::internal_err(&format!("goal turn settlement failed: {error}"))};}
            let next_mode=this.collaboration_mode();
            if next_mode!=captured_mode {
                if let Err(error)=goal.synchronize_execution_mode(next_mode!=crate::planning::CollaborationMode::Plan).await {yield EngineEvent::TurnFailed{inference:None,error:super::internal_err(&format!("goal planning boundary failed: {error}"))};}
            }
            // Return the foreground owner after this real turn. The facade's
            // ordinary admission queue arbitrates the next idle event.
        };
        Turn {
            events: Box::pin(events),
            rewind_turn_id,
        }
    }

    /// Run exactly ONE turn from an already-validated input.
    fn run_one_turn_streamed_validated(
        self: &Arc<Self>,
        validated: ValidatedInput,
        mut opts: TurnOptions,
        pending_resume: Option<PendingResumeBatch>,
        captured_mode: Option<crate::planning::CollaborationMode>,
    ) -> Turn {
        crate::schemas::effort::normalize_legacy_ultra(&mut opts.effort, &mut opts.ultra_mode);
        let this = self.clone();
        this.cancel_cache_keepalive();
        let Ok(inference_activity) = this.begin_inference_activity_for(opts.model.as_ref()) else {
            return this.defer_model_update_turn(validated.input, opts, pending_resume);
        };
        let initial_bundle = inference_activity.bundle.clone();
        let advisor_enabled = initial_bundle.advisor_target.is_some();
        let is_main_role = this.meta.role.is_none() || this.meta.role == Some(SessionRole::Main);
        let automatic_goal_turn = this
            .goal_runtime()
            .is_some_and(|goal| goal.is_automatic_turn());
        let has_pending_user_message = pending_resume.as_ref().is_some_and(|batch| {
            batch.items.iter().any(|item| {
                item.is_meta != Some(true)
                    && item.mode != "task-notification"
                    && item.mode != "subagent-message"
            })
        });
        let is_user_message_turn = !automatic_goal_turn
            && !opts.meta_input
            && (!to_content_blocks(&validated.input).is_empty() || has_pending_user_message);
        let initial_latched_mode = {
            let mut guard = this.latched_execution_mode.lock_recover();
            if is_user_message_turn || guard.is_none() {
                let next = super::LatchedExecutionMode::from_bundle(&initial_bundle);
                *guard = Some(next.clone());
                next
            } else {
                guard.clone().expect("checked is_some")
            }
        };
        if !initial_latched_mode.orchestration_mode {
            this.clear_orchestration_fallback();
        }
        let turn_latched_mode = Arc::new(Mutex::new(initial_latched_mode.clone()));
        let latched_ultra_flag = Arc::new(std::sync::atomic::AtomicBool::new(
            initial_latched_mode.ultra_mode,
        ));
        let turn_model = opts
            .model
            .clone()
            .or_else(|| this.pending_model())
            .unwrap_or_else(|| initial_bundle.config.model.clone());
        let inference_slot: super::InferenceSlot = Arc::new(Mutex::new(None));
        let last_wire_request: Arc<Mutex<Option<crate::types::provider::ModelRequest>>> =
            Arc::new(Mutex::new(None));
        let last_step_warm_tokens = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let resolved_reviewer = Arc::new(RwLock::new(None));
        let inference_capture = crate::engine::query::InferenceCapture {
            slot: inference_slot.clone(),
            next: Some({
                let session = this.clone();
                let model_override = opts.model.clone();
                let reviewer = resolved_reviewer.clone();
                Arc::new(move |signal| {
                    let session = session.clone();
                    let model_override = model_override.clone();
                    let reviewer = reviewer.clone();
                    Box::pin(async move {
                        let capture = session
                            .capture_inference_for(&signal, model_override.as_ref())
                            .await?;
                        let requirements = capture
                            .bundle
                            .load_review_requirements()
                            .await
                            .map_err(|error| error.to_string())?;
                        let policy = session.resolve_managed_step_policy(
                            &requirements,
                            &capture.bundle.config.model,
                        )?;
                        *reviewer.write_recover() = policy.approvals_reviewer;
                        session
                            .consume_transport_prewarm_for(capture.bundle.revision)
                            .await;
                        Ok(capture)
                    })
                })
            }),
            model_override: opts.model.clone(),
            effort_override: opts.effort.clone(),
            ultra_override: opts.ultra_mode,
            latched_ultra_mode: Some(latched_ultra_flag.clone()),
            on_user_steer_relatch: is_main_role.then(|| {
                let session = this.clone();
                let turn_latched = turn_latched_mode.clone();
                let ultra_flag = latched_ultra_flag.clone();
                Arc::new(move |bundle: &super::InferenceBundle| {
                    let next = super::LatchedExecutionMode::from_bundle(bundle);
                    let mut current = turn_latched.lock_recover();
                    let changed = current.ultra_mode != next.ultra_mode
                        || current.orchestration_mode != next.orchestration_mode;
                    *current = next.clone();
                    drop(current);
                    *session.latched_execution_mode.lock_recover() = Some(next.clone());
                    ultra_flag.store(next.ultra_mode, Ordering::SeqCst);
                    if !next.orchestration_mode {
                        session.clear_orchestration_fallback();
                    }
                    changed
                }) as crate::engine::query::UserSteerModeRelatch
            }),
            last_wire_request: is_main_role.then(|| last_wire_request.clone()),
        };
        // The turn identity is minted up front (or reuses the pre-allocated id
        // from TurnOptions so pre-turn checkpoints anchor to the exact same id)
        // so every turn-scoped artifact this run produces (the rollout
        // turn_context boundary, the query params the provider loop sees, and
        // the closing turn lifecycle record) shares ONE id.
        let turn_id = opts
            .turn_id
            .clone()
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| RuntimeString::from((this.deps.uuid)()));
        let starts_real_user_turn = !opts.meta_input
            && (crate::store::history_rewind::input_starts_real_user_turn(&validated.input, false)
                || Self::pending_resume_starts_real_user_turn(pending_resume.as_ref()));
        let rewind_turn_id = starts_real_user_turn.then(|| turn_id.clone());
        // Open this turn's volume measurement: from here, each file's added/removed
        // is measured against what the turn FIRST finds there, so editing one file
        // repeatedly does not charge the same lines twice and the previous turn's
        // volume does not carry over.
        this.file_state.begin_turn();
        let validated = if !validated.provider_revision.matches(&initial_bundle)
            || validated.model != turn_model
        {
            match this.validate_input_for_bundle(validated.input, &turn_model, &initial_bundle) {
                Ok(validated) => validated,
                Err(error) => return this.rejected_input_turn(*error),
            }
        } else {
            validated
        };
        let input_pdf_bytes = validated.pdf_bytes;
        let input_pdf_documents = validated.pdf_documents;
        let input = validated.input;
        let abort = match &opts.signal {
            Some(s) => s.child_token(),
            None => CancellationToken::new(),
        };
        let turn_lease = match ActiveTurnLease::try_new_admitted(
            this.clone(),
            turn_model.clone(),
            abort.clone(),
            inference_activity,
        ) {
            Ok(lease) => lease,
            Err(TurnAdmissionError::Closed) => return this.rejected_closed_turn(),
            Err(TurnAdmissionError::GenerationExhausted) => {
                return this.rejected_input_turn(InputValidationError::new(
                    crate::types::errors::InputValidationErrorCode::UnsupportedInput,
                    "turn admission counter is exhausted",
                ));
            }
            Err(TurnAdmissionError::Busy) => {
                return this.rejected_input_turn(InputValidationError::new(
                    crate::types::errors::InputValidationErrorCode::UnsupportedInput,
                    "context compaction is in progress: retry after it completes",
                ));
            }
            Err(TurnAdmissionError::PluginRefreshPending) => {
                return this.rejected_input_turn(InputValidationError::new(
                    crate::types::errors::InputValidationErrorCode::UnsupportedInput,
                    "plugin update pending: retry this turn after the active turn ends",
                ));
            }
        };
        // Capture the live-model-override slot that set_active_turn_model will
        // write into; the query loop drains it before each LLM request.
        let live_model_override = this
            .turn
            .active_stack
            .lock_recover()
            .iter_mut()
            .find(|state| state.generation == turn_lease.generation)
            .map(|state| {
                state.turn_id = Some(turn_id.clone());
                state.live_model_override.clone()
            });
        let mut admission_records =
            vec![this
                .admit_prediction_source_checkpoint(turn_lease.generation, Some(turn_id.clone()))];
        this.async_questions
            .open(turn_id.clone(), turn_lease.generation, abort.clone());
        let question_generation = turn_lease.generation;
        // A validated, admitted turn closes Setup init immediately. The
        // receipt owns its append+flush independently from this Turn stream;
        // a Setup attempt that acquired the serial gate first is still allowed
        // to finish before SessionStart.
        let setup_init_close_receipt = this.close_setup_init_for_run();
        let turn_started_at_ms = (this.deps.now)();
        let automatic = this
            .goal_runtime()
            .is_some_and(|goal| goal.is_automatic_turn());
        let allow_mcp_form_input = !opts.meta_input
            && !automatic
            && this.meta.parent_thread_id.is_none()
            && (this.meta.role.is_none() || this.meta.role == Some(SessionRole::Main))
            && this.config.task_resource_scope.is_none();
        let turn_goal_metadata = super::TurnGoalMetadata {
            goal_continuation: automatic,
            input_origin: if automatic {
                "automatic".into()
            } else {
                "user".into()
            },
            goal_id: this
                .goal_runtime()
                .and_then(|goal| goal.request_identity().generation),
        };
        this.turn_index
            .lock_recover()
            .turn_goal_metadata
            .insert(turn_id.clone(), turn_goal_metadata.clone());
        if this.persistence.rollout().is_some() {
            if let Ok(payload) =
                crate::runtime_values::runtime_codec::encode_value(&turn_goal_metadata)
            {
                admission_records.push(crate::schemas::rollout::RolloutItem::Event(
                    crate::schemas::rollout::EventItem {
                        event: "turn_goal_metadata".into(),
                        turn_id: Some(turn_id.clone()),
                        payload: Some(payload),
                    },
                ));
            }
        }

        {
            let mut index = this.turn_index.lock_recover();
            index
                .turn_started_at_ms
                .insert(turn_id.clone(), turn_started_at_ms);
        }
        if let Some(goal) = this.goal_runtime().filter(|goal| goal.is_submission_turn()) {
            if let Some(id) = goal.take_submission_message() {
                let display = id.concat(&"-display".into());
                {
                    let mut index = this.turn_index.lock_recover();
                    index.message_turn.insert(id.clone(), turn_id.clone());
                    index.message_turn.insert(display.clone(), turn_id.clone());
                }
                if this.persistence.rollout().is_some() {
                    let mut payload = RuntimeObject::new();
                    payload.insert("messageUuid", RuntimeJson::String(id));
                    payload.insert("displayUuid", RuntimeJson::String(display));
                    admission_records.push(crate::schemas::rollout::RolloutItem::Event(
                        crate::schemas::rollout::EventItem {
                            event: "goal_submission_bound".into(),
                            turn_id: Some(turn_id.clone()),
                            payload: Some(RuntimeJson::Object(payload)),
                        },
                    ));
                }
            }
        }
        // Capture all provenance from one policy generation.
        if this.persistence.rollout().is_some() {
            let policy = this.runtime_policy_snapshot();
            admission_records.push(crate::schemas::rollout::RolloutItem::TurnContext {
                ctx: TurnContextSnapshot {
                    cwd: this.cwd_now().into_runtime_string(),
                    model: turn_model.clone(),
                    permission_mode: crate::types::permission::ExternalPermissionMode::Default,
                    turn_id: Some(turn_id.clone()),
                    started_at_ms: Some(turn_started_at_ms),
                    approval_policy: policy.state.approval_policy,
                    sandbox_mode: policy.state.sandbox_mode,
                    approvals_reviewer: policy.state.approvals_reviewer,
                    network_allowed: Some(policy.state.network_allowed),
                    writable_roots: Some(
                        this.permission_context_for_policy(&policy)
                            .additional_writable_roots
                            .iter()
                            .map(|root| root.as_runtime_string().clone())
                            .collect(),
                    ),
                },
            });
        }
        let input_text = match &input {
            Input::Text(s) => Some(s.clone()),
            Input::Parts(parts) => parts.iter().find_map(|part| match part {
                UserContentPart::Text {
                    text,
                    harness_envelope: None,
                } => Some(text.clone()),
                _ => None,
            }),
        };
        let structured_input = matches!(&input, Input::Parts(_));
        let user_uuid = (this.deps.uuid)();
        // Retain the original input; the captured model gates only its request view.
        let user_content = to_content_blocks(&input);
        // A turn started with NO input is a continuation: the client asks the model
        // to pick the thread back up after an interrupt, without adding a message.
        // Recording an empty user message for it would put a contentless turn into
        // history and the rollout, which each provider mapper then has to guess at
        // (Anthropic drops it, the OpenAI mappers forward an empty content array).
        let has_user_input = !user_content.is_empty();
        let ordinary_goal_input = has_user_input && !opts.meta_input;
        let display_msg = opts.display_metadata.as_ref().map(|metadata| {
            user_display_message(
                user_uuid.clone().into(),
                metadata,
                (this.deps.uuid)().into(),
            )
        });
        if this
            .goal
            .as_ref()
            .is_some_and(|goal| goal.is_automatic_turn())
        {
            if let Some(goal) = &this.goal {
                let wrapup = goal.active_generation().is_some() && goal.is_budget_wrapup_turn();
                goal.register_context_input(user_uuid.clone().into(), wrapup);
            }
        }
        let user_msg = UserMessage {
            question_answer: None,
            uuid: user_uuid.clone().into(),
            content: user_content.clone(),
            is_meta: opts.meta_input.then_some(true),
        };
        if has_user_input {
            if let Some(record) =
                this.capture_review_message_record(&Message::User(user_msg.clone()), &turn_id)
            {
                admission_records.push(record);
            }
            index_turn_message(&this, &Message::User(user_msg.clone()), &turn_id);
            this.push_history(Message::User(user_msg.clone()));
            if let Some(display_msg) = &display_msg {
                if let Some(record) = this.capture_review_message_record(display_msg, &turn_id) {
                    admission_records.push(record);
                }
                index_turn_message(&this, display_msg, &turn_id);
                this.push_history(display_msg.clone());
            }
        }
        if let Some(notice_text) = opts
            .transcript_notice
            .as_ref()
            .map(|value| {
                String::from_utf16_lossy(value.as_utf16())
                    .trim()
                    .to_string()
            })
            .filter(|value| !value.is_empty())
        {
            let notice_msg = Message::System(SystemMessage {
                uuid: (this.deps.uuid)().into(),
                text: RuntimeString::from_utf8(&notice_text),
                subtype: SystemSubtype::HookNotice,
            });
            if let Some(record) = this.capture_review_message_record(&notice_msg, &turn_id) {
                admission_records.push(record);
            }
            index_turn_message(&this, &notice_msg, &turn_id);
            this.push_history(notice_msg);
        }
        if let Err(error) = this.persistence.retain_admission_records(admission_records) {
            return this.rejected_input_turn(InputValidationError::new(
                crate::types::errors::InputValidationErrorCode::QueueUnavailable,
                format!("turn persistence admission failed: {error}"),
            ));
        }
        let turn_collaboration_mode = match captured_mode {
            Some(mode) => this.planning.begin_turn_in_mode(turn_id.clone(), mode),
            None => this.planning.begin_turn(turn_id.clone()),
        };
        // Goal metadata controls remain callable in either collaboration mode.
        // The captured mode still owns pursuit admission and accounting.
        let turn_goal = this.goal_runtime();
        if turn_collaboration_mode == crate::planning::CollaborationMode::Plan {
            if let Some(goal) = &turn_goal {
                goal.freeze_clock_for_planning();
            }
        }
        let turn_runtime_capabilities = super::SubagentCapabilityCapture::capture(
            this.runtime_capability_snapshot_for_turn(&opts),
        );
        let turn_browser_runtime = turn_runtime_capabilities
            .capabilities()
            .browser_runtime
            .clone();
        let turn_browser_tool_mapping = turn_runtime_capabilities
            .capabilities()
            .browser_tool_mapping
            .clone();
        let turn_lsp_manager = this.current_lsp_manager();

        // Web-search selection.
        let preserve_mode_prefix = initial_bundle.preserves_mode_tool_prefix(is_main_role);
        this.planning.set_preserve_tool_prefix(preserve_mode_prefix);
        let plugin_mcp_clients = this.plugin_mcp_clients_snapshot();
        let plugin_mcp_tools = Session::mcp_tools_from_clients(&plugin_mcp_clients);
        let late_mcp_expected = !this.mcp.plugin_servers().is_empty()
            || (!plugin_mcp_clients.is_empty() && plugin_mcp_tools.is_empty())
            || crate::engine::catalog_notification::has_prior_catalog_notification(&this.history());
        let web_selection = select_web_search(
            ensure_tool_search_with_late_mcp(
                build_tool_pool(BuildPoolOptions {
                    builtins: this.current_tools(),
                    mcp_tools: if plugin_mcp_tools.is_empty() {
                        None
                    } else {
                        Some(plugin_mcp_tools)
                    },
                    plugin_tools: None,
                }),
                late_mcp_expected,
            ),
            Some(&initial_bundle.config.web_search),
            initial_bundle.provider.capabilities(&turn_model).web_search,
        );
        let orchestration_enabled = is_main_role
            && initial_latched_mode.orchestration_mode
            && turn_collaboration_mode != crate::planning::CollaborationMode::Plan;
        let turn_fallback_declined = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let build_orchestrate_tool = {
            let session = this.clone();
            let slot = inference_slot.clone();
            let initial = initial_bundle.clone();
            let turn_latched = turn_latched_mode.clone();
            let turn_declined = turn_fallback_declined.clone();
            let wire_request = last_wire_request.clone();
            let warm_tokens = last_step_warm_tokens.clone();
            Arc::new(move || {
                let session = session.clone();
                let slot = slot.clone();
                let initial = initial.clone();
                let turn_latched = turn_latched.clone();
                let turn_declined = turn_declined.clone();
                let wire_request = wire_request.clone();
                let warm_tokens = warm_tokens.clone();
                crate::tools::builtins::orchestrate::create_orchestrate_execution_tool(Arc::new(
                    move |request, ctx| {
                        let session = session.clone();
                        let turn_declined = turn_declined.clone();
                        let stage_wire_request = wire_request.lock_recover().clone();
                        let stage_warm_tokens = warm_tokens.load(Ordering::SeqCst);
                        let latched = turn_latched.lock_recover().clone();
                        if !is_main_role
                            || !latched.orchestration_mode
                            || turn_collaboration_mode == crate::planning::CollaborationMode::Plan
                        {
                            return Box::pin(async {
                                Err(crate::types::errors::ToolError::new(
                                    crate::tools::builtins::orchestrate::ORCHESTRATE_INACTIVE_MODE_REFUSAL,
                                ))
                            });
                        }
                        let mut captured = (*Session::bundle_from_slot(&slot, &initial)).clone();
                        captured.orchestrator_target = latched.orchestrator_target;
                        captured.orchestration_mode = latched.orchestration_mode;
                        captured.orchestrator_fallback_to_main =
                            latched.orchestrator_fallback_to_main;
                        let captured = Arc::new(captured);
                        Box::pin(async move {
                            session
                                .run_orchestrated_execution(
                                    captured,
                                    request,
                                    ctx,
                                    turn_declined,
                                    stage_wire_request,
                                    stage_warm_tokens,
                                )
                                .await
                        })
                    },
                ))
            })
        };
        let mut available_tools = web_selection.tools;
        available_tools.retain(|tool| advisor_enabled || tool.name() != "advisor");
        crate::planning::tools::retain_for_mode_with_prefix_policy(
            &mut available_tools,
            turn_collaboration_mode,
            is_main_role,
            this.config.request_user_input_default,
            preserve_mode_prefix,
        );
        if orchestration_enabled {
            crate::tools::builtins::orchestrate::wrap_orchestration_planner_tools(
                &mut available_tools,
            );
        }
        if orchestration_enabled || preserve_mode_prefix {
            crate::tools::builtins::orchestrate::insert_orchestrate_execution_tool(
                &mut available_tools,
                build_orchestrate_tool(),
            );
        }
        if let Some(definition) = &this.root_agent_definition {
            definition.retain_tools(&mut available_tools);
        }
        this.prepare_subagent_tool_inventory(&mut available_tools, &initial_bundle.config);
        // A host-authored report is a text-only turn. This marker can only
        // narrow access. Enforce it again at dispatch, including late tools.
        let report_only = opts
            .display_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("reportOnly"))
            .and_then(RuntimeJson::as_bool)
            == Some(true);
        let tools_enabled = !report_only && initial_bundle.provider.capabilities(&turn_model).tools;
        let tool_search_allowed = this
            .root_agent_definition
            .as_ref()
            .is_none_or(|definition| definition.allows_tool(&RuntimeString::from("tool_search")));
        // Static fallback protocol: announce folded-catalog drift as one
        // engine-generated meta message in the live history. The wire tool
        // list stays frozen, the announcement sits at a stable history
        // position so its bytes cache after the first send, and the
        // history-scan ledger keeps retries idempotent. The notification is
        // not a rollout record: a cold resume simply re-announces the
        // current catalog on its first turn, which is the intended
        // restoration behavior.
        if tools_enabled && tool_search_allowed {
            if let Some(notification) =
                crate::engine::catalog_notification::catalog_notification_message(
                    &initial_bundle.config,
                    &this.history_snapshot(),
                    &available_tools,
                    initial_bundle
                        .provider
                        .native_deferred_loading_active(&turn_model),
                )
            {
                index_turn_message(&this, &notification, &turn_id);
                this.push_history(notification);
            }
        }
        let tools = if tools_enabled {
            available_tools.clone()
        } else {
            Vec::new()
        };
        if let Some(goal) = &turn_goal {
            goal.set_progress_tool_enabled(
                turn_collaboration_mode == crate::planning::CollaborationMode::Default
                    && tools.iter().any(|tool| tool.name() == "update_plan"),
            );
        }
        let active_advisor_exposed = Arc::new(std::sync::atomic::AtomicBool::new(
            tools.iter().any(|tool| tool.name() == "advisor"),
        ));
        let active_orchestration_exposed = Arc::new(std::sync::atomic::AtomicBool::new(
            orchestration_enabled
                && tools.iter().any(|tool| {
                    tool.name()
                        == crate::tools::builtins::orchestrate::ORCHESTRATE_EXECUTION_TOOL_NAME
                }),
        ));
        let active_subagents_exposed = Arc::new(std::sync::atomic::AtomicBool::new(
            tools.iter().any(|tool| tool.name() == "task"),
        ));
        let refresh_tools_async: Option<crate::engine::query::AsyncRefreshTools> = if report_only {
            None
        } else {
            let this = this.clone();
            let slot = inference_slot.clone();
            let initial = initial_bundle.clone();
            let model_override = opts.model.clone();
            let build_orchestrate = build_orchestrate_tool.clone();
            let turn_latched = turn_latched_mode.clone();
            let advisor_flag = active_advisor_exposed.clone();
            let orchestration_flag = active_orchestration_exposed.clone();
            let subagents_flag = active_subagents_exposed.clone();
            Some(Box::new(move || {
                let this = this.clone();
                let build_orchestrate = build_orchestrate.clone();
                let latched = turn_latched.lock_recover().clone();
                let advisor_flag = advisor_flag.clone();
                let orchestration_flag = orchestration_flag.clone();
                let subagents_flag = subagents_flag.clone();
                let bundle = Session::bundle_from_slot(&slot, &initial);
                let turn_model = model_override
                    .clone()
                    .unwrap_or_else(|| bundle.config.model.clone());
                Box::pin(async move {
                    let refresh_system_prompt = this.reconcile_plugin_mcp_for_step().await?;
                    for client in this.plugin_mcp_clients_snapshot() {
                        if client.state == crate::mcp::types::McpConnectionState::Ready {
                            let signal = this.turn.current_abort_snapshot();
                            tokio::spawn(async move {
                                if let Err(error) = client.refresh_tools(false, signal).await {
                                    tracing::debug!(server = ?client.name, error = ?error.message, "MCP catalog refresh retained last good snapshot");
                                }
                            });
                        }
                    }
                    let step_preserve_prefix = bundle.preserves_mode_tool_prefix(is_main_role);
                    this.planning.set_preserve_tool_prefix(step_preserve_prefix);
                    let mut base = this
                        .host_refresh_tools
                        .as_ref()
                        .map(|refresh| refresh())
                        .unwrap_or_else(|| this.current_tools());
                    this.prepare_planning_tool_inventory(&mut base);
                    this.prepare_subagent_tool_inventory(&mut base, &bundle.config);
                    let plugin_mcp_clients = this.plugin_mcp_clients_snapshot();
                    let plugin_mcp_tools = Session::mcp_tools_from_clients(&plugin_mcp_clients);
                    let late_mcp_expected = (!plugin_mcp_clients.is_empty()
                        && plugin_mcp_tools.is_empty())
                        || crate::engine::catalog_notification::has_prior_catalog_notification(
                            &this.history(),
                        );
                    let mut tools = select_web_search(
                        ensure_tool_search_with_late_mcp(
                            build_tool_pool(BuildPoolOptions {
                                builtins: base,
                                mcp_tools: if plugin_mcp_tools.is_empty() {
                                    None
                                } else {
                                    Some(plugin_mcp_tools)
                                },
                                plugin_tools: None,
                            }),
                            late_mcp_expected,
                        ),
                        Some(&bundle.config.web_search),
                        bundle.provider.capabilities(&turn_model).web_search,
                    )
                    .tools;
                    tools.retain(|tool| advisor_enabled || tool.name() != "advisor");
                    crate::planning::tools::retain_for_mode_with_prefix_policy(
                        &mut tools,
                        turn_collaboration_mode,
                        is_main_role,
                        this.config.request_user_input_default,
                        step_preserve_prefix,
                    );
                    let step_orchestration_enabled = is_main_role
                        && latched.orchestration_mode
                        && turn_collaboration_mode != crate::planning::CollaborationMode::Plan;
                    if step_orchestration_enabled {
                        crate::tools::builtins::orchestrate::wrap_orchestration_planner_tools(
                            &mut tools,
                        );
                    }
                    if step_orchestration_enabled || step_preserve_prefix {
                        crate::tools::builtins::orchestrate::insert_orchestrate_execution_tool(
                            &mut tools,
                            build_orchestrate(),
                        );
                    }
                    if let Some(definition) = &this.root_agent_definition {
                        definition.retain_tools(&mut tools);
                    }
                    let tools = if bundle.provider.capabilities(&turn_model).tools {
                        tools
                    } else {
                        Vec::new()
                    };
                    let next_advisor = tools.iter().any(|tool| tool.name() == "advisor");
                    let next_orchestration = step_orchestration_enabled
                        && tools.iter().any(|tool| {
                            tool.name()
                                == crate::tools::builtins::orchestrate::ORCHESTRATE_EXECUTION_TOOL_NAME
                        });
                    let next_subagents = tools.iter().any(|tool| tool.name() == "task");
                    let exposure_changed = advisor_flag.swap(next_advisor, Ordering::SeqCst)
                        != next_advisor
                        || orchestration_flag.swap(next_orchestration, Ordering::SeqCst)
                            != next_orchestration
                        || subagents_flag.swap(next_subagents, Ordering::SeqCst) != next_subagents;
                    Ok(crate::engine::query::AsyncToolRefresh {
                        tools,
                        refresh_system_prompt: refresh_system_prompt || exposure_changed,
                    })
                })
            }))
        };

        let permission = this.permission_context();

        // Base tool-context factory (mints a fresh ToolContext per tool call).
        let task_plan = crate::tasks::task_store::TaskPlanBinding::capture(&this.task_list_id());
        let mut goal_identity = turn_goal
            .as_ref()
            .map(|goal| goal.request_identity())
            .unwrap_or_default();
        if turn_collaboration_mode == crate::planning::CollaborationMode::Plan {
            goal_identity.accounting_enabled = false;
            goal_identity.goal_work = false;
        }
        let goal_generation = Arc::new(Mutex::new(goal_identity));
        // Reply-scoped gate for the background-work tools; the streaming loop
        // marks each new assistant reply on the same instance.
        let main_reply_gate = Arc::new(crate::types::tool::ReplyScopedGate::default());
        let tool_context_base: ToolContextFactory = {
            let reply_gate = main_reply_gate.clone();
            let goal_generation = goal_generation.clone();
            let turn_goal = turn_goal.clone();
            let this = this.clone();
            let abort = abort.clone();
            let question_turn_id = turn_id.clone();
            // Spawn-bearing tools stamp this onto detached children so a late
            // completion receipt still settles into the turn that started the
            // child, even when the child finishes long after it closed.
            let spawn_turn_id = turn_id.clone();
            let slot = inference_slot.clone();
            let initial = initial_bundle.clone();
            let model_override = opts.model.clone();
            let turn_runtime_capabilities = turn_runtime_capabilities.clone();
            let turn_browser_runtime = turn_browser_runtime.clone();
            let turn_browser_tool_mapping = turn_browser_tool_mapping.clone();
            let turn_lsp_manager = turn_lsp_manager.clone();
            let resolved_reviewer = resolved_reviewer.clone();
            Arc::new(move || {
                let policy = this.runtime_policy_snapshot();
                let (permission, permission_origin) =
                    this.permission_context_for_policy_with_origin(&policy);
                let mut ctx = bare_tool_context(
                    this.process_context.clone(),
                    this.background_processes.clone(),
                    this.cwd_now(),
                    abort.clone(),
                    this.file_state.clone() as Arc<dyn FileStateCache>,
                    permission.clone(),
                    policy.sandbox_backend.clone(),
                );
                ctx.reply_gate = Some(reply_gate.clone());
                {
                    let session = this.clone();
                    ctx.pending_namespaces =
                        Some(Box::new(move || session.pending_mcp_namespaces()));
                    let session = this.clone();
                    let signal = abort.clone();
                    ctx.await_tool = Some(Arc::new(move |name| {
                        let session = session.clone();
                        let signal = signal.clone();
                        Box::pin(async move { session.await_mcp_tool(name, signal).await })
                    }));
                }
                {
                    let session = this.clone();
                    let turn = question_turn_id.clone();
                    ctx.apply_skill_context = Some(Box::new(move |change| {
                        if let Some(path) = change.invoked_skill_path {
                            if let Some(content) = change.invoked_skill_content {
                                session.record_invoked_skill_content(None, &path, &content);
                            }
                            session.record_invoked_skill(None, &turn, &path);
                        }
                    }));
                }
                ctx.planning_read_only =
                    turn_collaboration_mode == crate::planning::CollaborationMode::Plan;
                policy.apply_to_context(&mut ctx);
                if let Some(reviewer) = *resolved_reviewer.read_recover() {
                    ctx.approvals_reviewer = Some(reviewer);
                }
                {
                    let this_e = this.clone();
                    ctx.enqueue_background_notice = Some(Arc::new(move |text: RuntimeString| {
                        if this_e.lifecycle.is_disposed() {
                            return;
                        }
                        let rendered = this_e.render_deferred_notice(&text);
                        let _ = this_e.conversation.queue().enqueue_pending_notification(
                            QueuedMessage {
                                trigger_turn: None,
                                value: QueuedValue::Blocks(vec![ContentBlock::Text(TextBlock {
                                    text: rendered,
                                    citations: None,
                                    harness_envelope: Some(
                                        crate::schemas::content::HarnessEnvelope::SystemReminder,
                                    ),
                                    message_id: None,
                                    phase: None,
                                })]),
                                mode: "task-notification".into(),
                                is_meta: Some(true),
                                origin: Some("background-shell".into()),
                                priority: Some(QueuePriority::Next),
                                uuid: Some((this_e.deps.uuid)().into()),
                                session_id: Some(this_e.id.clone()),
                                agent_id: None,
                                correlation_id: None,
                                pdf_bytes: 0,
                                pdf_documents: 0,
                                delivery: None,
                                display_metadata: None,
                            },
                        );
                    }));
                }
                if let Some(sink) = this.persistence.rollout().cloned() {
                    let record: crate::types::tool::RecordRolloutEventFn =
                        Arc::new(move |event: RuntimeString, payload: Option<Json>| {
                            let sink = sink.clone();
                            Box::pin(async move {
                                let prepared = sink.prepare_append().await.map_err(|error| {
                                    ToolError::fatal(format!(
                                        "Tool trace persistence admission failed: {error}"
                                    ))
                                })?;
                                prepared.commit(crate::schemas::rollout::RolloutItem::Event(
                                    crate::schemas::rollout::EventItem {
                                        event,
                                        turn_id: None,
                                        payload,
                                    },
                                ));
                                Ok(())
                            })
                        });
                    ctx.record_rollout_event = Some(record);
                }
                let bundle = Session::bundle_from_slot(&slot, &initial);
                ctx.advisor = advisor_enabled.then(|| crate::types::tool::AdvisorContext {
                    request: None,
                    query: {
                        let session = this.clone();
                        let mut captured = (*bundle).clone();
                        captured.advisor_target = initial.advisor_target.clone();
                        let bundle = Arc::new(captured);
                        Arc::new(move |question, request, signal| {
                            let session = session.clone();
                            let bundle = bundle.clone();
                            Box::pin(async move {
                                session
                                    .run_advisor_query(bundle, request, question, signal)
                                    .await
                            })
                        })
                    },
                });
                let turn_model = model_override
                    .clone()
                    .unwrap_or_else(|| bundle.config.model.clone());
                let turn_caps = bundle.provider.capabilities(&turn_model);
                ctx.native_pdf = Some(turn_caps.native_pdf);
                ctx.vision = Some(turn_caps.vision);
                if this.config.shell_env_capture || this.shell_env.get().is_some() {
                    let this_s = this.clone();
                    ctx.shell_env = Some(Arc::new(move || {
                        let this_s = this_s.clone();
                        Box::pin(async move { this_s.resolve_shell_env().await })
                    }));
                }
                {
                    let this_a = this.clone();
                    ctx.activate_skill_paths = Some(Box::new(move |paths: Vec<RuntimePath>| {
                        let cwd = this_a.cwd_now();
                        this_a.activate_skill_paths(&paths, &cwd);
                        this_a.feed_nested_memory_triggers(
                            this_a.memory_roots.nested_triggers(),
                            &paths,
                            &cwd,
                        );
                    }));
                }
                {
                    let this_b = this.clone();
                    let perm = permission.clone();
                    let sig = abort.clone();
                    ctx.run_bash = Some(Arc::new(
                        move |command: String, run_opts: Option<RunBashOptions>| {
                            let this_b = this_b.clone();
                            let perm = perm.clone();
                            let sig = sig.clone();
                            let cwd = this_b.cwd_now();
                            Box::pin(async move {
                                this_b
                                    .run_skill_bash(
                                        command,
                                        perm,
                                        runtime_path_to_skill_shell_host(&cwd),
                                        sig,
                                        run_opts,
                                        turn_collaboration_mode
                                            == crate::planning::CollaborationMode::Plan,
                                    )
                                    .await
                            })
                        },
                    ));
                }
                ctx.task_plan = Some(task_plan.clone());
                ctx.depth = Some(0);
                if this.config.forward_subagent_text {
                    ctx.forward_subagent_text = Some(true);
                }
                // Hand the spawning step's frozen capture to any sub-agent this
                // step produces, so a child of step A keeps A's bundle even when
                // its first poll lands after B is published or the catalog
                // refreshes. The slot holds this step's admitted guard.
                let parent_capture = slot.lock_recover().clone();
                ctx.spawn_sub_agent = Some(this.make_spawn_sub_agent_with_permission_origin(
                    0,
                    abort.clone(),
                    permission.clone(),
                    {
                        let s = this.clone();
                        Arc::new(move || s.history_snapshot())
                    },
                    false,
                    None,
                    Some(task_plan.fork()),
                    parent_capture.clone(),
                    Some(spawn_turn_id.clone()),
                    Some(permission_origin.clone()),
                    Some(turn_runtime_capabilities.clone()),
                    Some(turn_collaboration_mode),
                ));
                ctx.spawn_background_agent =
                    Some(this.make_spawn_background_agent_with_permission_origin(
                        0,
                        abort.clone(),
                        Some(spawn_turn_id.clone()),
                        permission.clone(),
                        {
                            let s = this.clone();
                            Arc::new(move || s.history_snapshot())
                        },
                        false,
                        None,
                        Some(task_plan.fork()),
                        parent_capture.clone(),
                        Some(permission_origin),
                        Some(turn_runtime_capabilities.clone()),
                        Some(turn_collaboration_mode),
                    ));
                if this.has_workflow_tool {
                    ctx.spawn_workflow_agent = Some(this.make_spawn_workflow_agent(
                        0,
                        abort.clone(),
                        permission.clone(),
                        None,
                        Some(task_plan.fork()),
                        parent_capture,
                        Some(spawn_turn_id.clone()),
                        turn_runtime_capabilities.clone(),
                        turn_collaboration_mode,
                    ));
                }
                ctx.workflow_journal = this.workflow_journal();
                ctx.swarm = this.swarm_controller(this.main_swarm_cell());
                ctx.cron = this.cron_controller();
                ctx.goal = turn_goal.clone();
                ctx.goal_generation = Some(goal_generation.clone());
                if let Some(lsp) = &turn_lsp_manager {
                    ctx.lsp = Some(lsp.controller());
                }
                ctx.browser = turn_browser_runtime.clone();
                ctx.browser_tool_mapping = turn_browser_tool_mapping.clone();
                {
                    let clients = this.all_mcp_resource_clients_snapshot();
                    ctx.mcp_clients = Some(Box::new(move || clients.clone()));
                }
                ctx.background_tasks = Some(this.background_task_registry_in_context(
                    None,
                    Some(super::SubagentResumeContext {
                        orchestration_guard: None,
                        mcp: this.current_subagent_mcp_capture(),
                        bundle: bundle.clone(),
                        permission: ctx.permission.clone(),
                        runtime_policy: policy.clone(),
                        cwd: ctx.cwd.clone(),
                        runtime_capabilities: turn_runtime_capabilities.clone(),
                    }),
                ));
                let team = this
                    .swarm_identity
                    .lock_recover()
                    .as_ref()
                    .map(|i| i.team.clone());
                ctx.task_list_id = Some(get_task_list_id(Some(&this.id), team.as_ref()));
                task_plan.observe(ctx.task_list_id.as_ref().unwrap());
                ctx.run_hook = this.make_run_hook();
                ctx.worktree = this.worktree_controller();
                // Preserve a bound document restored from historical session data.
                ctx.plan_file = this.plan_file_context(None);
                ctx.elicit = this.elicit_handler.clone();
                ctx.async_question = Some(
                    this.async_question_context(question_turn_id.clone(), question_generation),
                );
                ctx
            })
        };

        // Per-turn system prompt.
        let system_prompt: SystemPromptThunk = {
            let this = this.clone();
            let slot = inference_slot.clone();
            let initial = initial_bundle.clone();
            let model_override = opts.model.clone();
            let append = opts.system_prompt_append.clone();
            let advisor_flag = active_advisor_exposed.clone();
            let orchestration_flag = active_orchestration_exposed.clone();
            let subagents_flag = active_subagents_exposed.clone();
            this.turn.set_last_system_prompt_append(append.clone());
            Arc::new(move || {
                let this = this.clone();
                let bundle = Session::bundle_from_slot(&slot, &initial);
                let turn_model = model_override
                    .clone()
                    .unwrap_or_else(|| bundle.config.model.clone());
                let append = append.clone();
                let advisor_exposed = advisor_flag.load(Ordering::SeqCst);
                let orchestration_exposed = orchestration_flag.load(Ordering::SeqCst);
                let subagents_exposed = subagents_flag.load(Ordering::SeqCst);
                Box::pin(async move {
                    this.assemble_turn_system_prompt_parts(
                        &bundle,
                        &turn_model,
                        turn_collaboration_mode,
                        subagents_exposed,
                        advisor_exposed,
                        orchestration_exposed,
                        append.as_ref(),
                        true,
                    )
                    .await
                })
            })
        };

        // File mentions are expanded by the host before provider admission. Keep
        // that local preprocessing available even when a plain-chat model must
        // receive no tool schemas and cannot invoke tools itself.
        let read_tool = available_tools
            .iter()
            .find(|tool| tool.name() == "read")
            .cloned();

        let on_message: crate::engine::query::OnMessage = {
            let this = this.clone();
            let turn_id = turn_id.clone();
            let warm_tokens_sink = last_step_warm_tokens.clone();
            Box::new(move |m: Message| {
                let this = this.clone();
                let turn_id = turn_id.clone();
                let warm_tokens_sink = warm_tokens_sink.clone();
                Box::pin(async move {
                    let context_update = this.turn.context_window_update_gate.lock().await;
                    let prepared = match this.persistence.rollout() {
                        Some(rollout) => Some(rollout.prepare_batch(5).await.map_err(|error| {
                            RuntimeString::from(format!(
                                "message persistence admission failed: {error}"
                            ))
                        })?),
                        None => None,
                    };
                    let mut records = Vec::with_capacity(5);
                    if let Some(record) = this.capture_review_message_record(&m, &turn_id) {
                        records.push(record);
                    }
                    this.push_history(m.clone());
                    // Group this message under the running turn so `get_history`
                    // can serve the renderer a turn id per message.
                    if let Some(uuid) = message_uuid(&m) {
                        this.turn_index
                            .lock_recover()
                            .message_turn
                            .insert(uuid.clone(), turn_id.clone());
                    }
                    if let Message::Assistant(assistant) = &m {
                        if let Some(usage) = &assistant.usage {
                            warm_tokens_sink.store(
                                usage
                                    .cache_read_input_tokens
                                    .saturating_add(usage.cache_creation_input_tokens),
                                Ordering::SeqCst,
                            );
                            let mut window = this.turn.context_window_usage.lock_recover();
                            let previous = window.clone();
                            window.prefill_input_tokens.get_or_insert(
                                usage
                                    .input_tokens
                                    .saturating_add(usage.cache_read_input_tokens)
                                    .saturating_add(usage.cache_creation_input_tokens),
                            );
                            window.active_tokens = Some(tokens_from_usage(usage));
                            if *window != previous {
                                records.push(crate::schemas::rollout::RolloutItem::Event(
                                    crate::schemas::rollout::EventItem {
                                        event: crate::context::window_usage::WINDOW_USAGE_EVENT
                                            .into(),
                                        turn_id: None,
                                        payload: Some(crate::context::window_usage::encode(
                                            &window,
                                        )),
                                    },
                                ));
                            }
                        }
                        let has_tool_call = assistant
                            .content
                            .iter()
                            .any(|block| matches!(block, ContentBlock::ToolUse(_)));
                        // Stable answer text tagged as a partial answer may be
                        // followed by more output or tools, so on its own it
                        // never stamps the turn's final message.
                        let has_text = assistant.content.iter().any(|block| matches!(block,
                            ContentBlock::Text(text) if text.phase.as_ref().is_none_or(|phase| phase != "commentary" && phase != "partial_answer")));
                        let has_explicit_final = assistant.content.iter().any(|block| matches!(block,
                            ContentBlock::Text(text) if text.phase.as_ref().is_some_and(|phase| phase == "final_answer")));
                        let mut index = this.turn_index.lock_recover();
                        if has_explicit_final || (has_text && !has_tool_call) {
                            index
                                .turn_final_message
                                .insert(turn_id.clone(), assistant.uuid.clone());
                        }
                        drop(index);
                        // Restart the idle clock: a provider response just landed, so
                        // the prompt cache is warm as of now.
                        this.turn.mark_response_at_ms((this.deps.now)());
                        // Raise the long-horizon high-water mark behind the padded
                        // remaining-context countdown, so the figure can only descend.
                        if this.config.total_tokens_reminder
                            == TotalTokensReminderMode::PaddedCountdown
                        {
                            if let Some(usage) = &assistant.usage {
                                let spend = this.turn.padded_countdown_spend();
                                this.turn.advance_padded_countdown_high_water(
                                    spend.total_with(tokens_from_usage(usage)),
                                );
                                records.push(crate::schemas::rollout::RolloutItem::Event(crate::schemas::rollout::EventItem {
                                    event: crate::context::usage_checkpoint::CONTEXT_USAGE_ROLLOUT_EVENT.into(), turn_id: None,
                                    payload: Some(crate::context::usage_checkpoint::encode_checkpoint(this.turn.padded_countdown_spend())),
                                }));
                            }
                        }
                    }
                    if this.persistence.rollout().is_some() {
                        records.push(crate::schemas::rollout::RolloutItem::Message {
                            message: m.clone(),
                        });
                        // Structured results are inspection data, not provider
                        // replay content. Keep them in a separate rollout event.
                        if let Message::ToolResult(result) = &m {
                            if let Some(output) = &result.output {
                                let mut payload = RuntimeObject::new();
                                payload.insert(
                                    "toolUseId",
                                    RuntimeJson::String(result.tool_use_id.clone()),
                                );
                                payload.insert("output", output.clone());
                                records.push(crate::schemas::rollout::RolloutItem::Event(
                                    crate::schemas::rollout::EventItem {
                                        event: "tool_result_output".into(),
                                        turn_id: Some(turn_id.clone()),
                                        payload: Some(RuntimeJson::Object(payload)),
                                    },
                                ));
                            }
                        }
                    }
                    if let Some(prepared) = prepared {
                        prepared.commit(records);
                    }
                    drop(context_update);
                    if Self::is_ordinary_communication(&m) {
                        this.publish_subagent_prompt(
                            &String::from_utf8(this.id.to_node_utf8())
                                .expect("session ID projection is UTF-8"),
                            &m,
                        );
                    }
                    Ok(())
                })
            })
        };
        let on_compaction: crate::engine::query::OnCompaction = {
            let this = this.clone();
            Box::new(move |mut rec: QueryCompactionRecord| {
                let this = this.clone();
                Box::pin(async move {
                    let context_update = this.turn.context_window_update_gate.lock().await;
                    let prepared = match this.persistence.rollout() {
                        Some(rollout) => Some(rollout.prepare_batch(3).await.map_err(|error| {
                            RuntimeString::from(format!(
                                "compaction persistence admission failed: {error}"
                            ))
                        })?),
                        None => None,
                    };
                    let mut records = Vec::with_capacity(3);
                    let durable_history = this.history_snapshot();
                    let durable_source_ids: std::collections::HashSet<RuntimeString> =
                        durable_history
                            .iter()
                            .filter(|message| {
                                !crate::engine::catalog_notification::is_catalog_notification(message)
                                    && !crate::context::instruction_policy::is_workspace_instruction_projection(message)
                                    && !crate::store::portable_history::is_known_ephemeral_source_id(
                                        super::message_uuid(message),
                                    )
                            })
                            .map(super::message_uuid)
                            .cloned()
                            .collect();
                    if !rec.retires_context {
                        // The query sees model history without host rendering
                        // records. Repair the complete transcript so those records
                        // and their ordering survive the durable checkpoint.
                        rec.replacement_history = durable_history.clone();
                        rec.source_message_ids = rec
                            .replacement_history
                            .iter()
                            .map(super::message_uuid)
                            .filter(|id| durable_source_ids.contains(*id))
                            .cloned()
                            .collect();
                        rec.replaced_range = (0, rec.source_message_ids.len());
                        rec.replacement_history.retain(|message| {
                            !crate::context::instruction_policy::is_workspace_instruction_projection(
                                message,
                            )
                        });
                        crate::context::tokens::invalidate_context_usage(
                            &mut rec.replacement_history,
                        );
                    } else if !durable_source_ids.is_empty() {
                        // Exclude ephemeral request-only messages (setup context,
                        // ordinary-turn goal reminders, wrap-up notices, catalog
                        // notifications, planning context, synthetic tool receipts)
                        // that are never persisted as rollout rows.
                        rec.source_message_ids
                            .retain(|id| durable_source_ids.contains(id));
                    }
                    // Whatever this compaction retires is spent for good: fold it into
                    // the padded countdown's base BEFORE the history is replaced, or the
                    // reported remainder would rewind upward every time history is
                    // summarized away.
                    if rec.retires_context {
                        let source: std::collections::HashSet<_> =
                            rec.source_message_ids.iter().collect();
                        let retired_history: Vec<_> = durable_history
                            .into_iter()
                            .filter(|message| match message {
                                Message::User(user) if user.question_answer.is_some() => {
                                    source.contains(&user.uuid)
                                }
                                _ => true,
                            })
                            .collect();
                        let retired = estimate_context_tokens(&retired_history)
                            .saturating_sub(estimate_context_tokens(&rec.replacement_history));
                        this.turn.record_padded_countdown_retirement(retired);
                    }
                    let new_summary = rec.retires_context
                        && rec.replacement_history.iter().any(|message| {
                            matches!(message, Message::CompactBoundary(boundary)
                            if !rec.source_message_ids.contains(&boundary.uuid))
                        });
                    if new_summary {
                        this.refresh_workspace_instruction_cache();
                        this.file_state.clear();

                        this.memory_roots
                            .nested_loaded_paths()
                            .lock_recover()
                            .clear();
                        this.memory_roots.nested_triggers().lock_recover().clear();
                    }
                    let message_turn = this.turn_index.lock_recover().message_turn.clone();
                    rec.replacement_history = this.conversation.apply_compaction(
                        rec.replacement_history,
                        &rec.source_message_ids,
                        &message_turn,
                        this.persistence.store().is_none(),
                    );
                    this.turn.last_completed_wire_request.lock_recover().take();
                    if rec.retires_context {
                        this.clear_last_repair_hash();
                    }
                    let skip_duplicate_repair = !rec.retires_context
                        && this.should_skip_duplicate_repair(
                            &rec.source_message_ids,
                            &rec.replacement_history,
                        );
                    if !skip_duplicate_repair {
                        let mut compacted = to_store_compaction(&rec);
                        compacted.approval_parent_history =
                            this.review_parent_checkpoint_payload_if_changed(false);
                        records.push(crate::schemas::rollout::RolloutItem::Compacted(
                            crate::schemas::rollout::CompactedItem {
                                summary: compacted.summary,
                                replaced_range: compacted.replaced_range,
                                replacement_history: compacted.replacement_history,
                                source_message_ids: compacted.source_message_ids,
                                approval_parent_history: compacted.approval_parent_history,
                            },
                        ));
                    }
                    if new_summary {
                        let mut window = this.turn.context_window_usage.lock_recover();
                        window.active_tokens = Some(estimate_context_tokens_with_prefix(
                            &this.model_history(),
                            rec.prefix_tokens,
                        ));
                        window.prefill_input_tokens = None;
                        window.anchor_prefix_tokens = None;
                        window.window_number = window.window_number.saturating_add(1);
                        records.push(crate::schemas::rollout::RolloutItem::Event(
                            crate::schemas::rollout::EventItem {
                                event: crate::context::window_usage::WINDOW_USAGE_EVENT.into(),
                                turn_id: None,
                                payload: Some(crate::context::window_usage::encode(&window)),
                            },
                        ));
                    }
                    if rec.retires_context {
                        records.push(crate::schemas::rollout::RolloutItem::Event(
                            crate::schemas::rollout::EventItem {
                                event:
                                    crate::context::usage_checkpoint::CONTEXT_USAGE_ROLLOUT_EVENT
                                        .into(),
                                turn_id: None,
                                payload: Some(crate::context::usage_checkpoint::encode_checkpoint(
                                    this.turn.padded_countdown_spend(),
                                )),
                            },
                        ));
                    }
                    if let Some(prepared) = prepared {
                        prepared.commit(records);
                    }
                    drop(context_update);
                    Ok(())
                })
            })
        };
        let on_permission_update: crate::engine::query::OnPermissionUpdate = {
            let this = this.clone();
            Box::new(move |updates: Vec<PermissionUpdate>| {
                for u in updates {
                    this.apply_permission_update(u);
                }
            })
        };
        let on_surface_tools: crate::engine::query::OnSurfaceTools = {
            let this = this.clone();
            Box::new(move |names: Vec<RuntimeString>| {
                let this = this.clone();
                Box::pin(async move {
                    let sink = this.persistence.rollout().cloned();
                    this.record_surfaced_tools(&this.surfaced_tools, sink.as_ref(), names)
                        .await
                })
            })
        };
        let cost_so_far: crate::engine::query::CostSoFar = {
            let c = this.cost.clone();
            Box::new(move || c.lock_recover().total_cost_usd())
        };

        let mention_factory = tool_context_base.clone();
        let mut model_history = this.model_history();
        let planning_protected =
            this.inject_proposed_plan_into_history(&mut model_history, &turn_model);
        // One-shot tool-result reclaim: this turn starts after the provider's
        // prompt cache has certainly expired, so the whole prefix re-sends
        // regardless and the budget pass may trade aged full-size results down
        // to their persisted previews at no extra cache cost.
        let cold_cache_window_ms = if initial_bundle.provider.info().name == "gemini"
            && this
                .effective_session_cache_ttl(&initial_bundle.config)
                .is_none()
        {
            ANTIGRAVITY_IMPLICIT_CACHE_COLD_AFTER_MS
        } else {
            PROMPT_CACHE_COLD_AFTER_MS
        };
        let cold_reclaim_due = this.config.reclaim_tool_results_when_cache_cold
            && this
                .turn
                .cold_cache_reclaim_due((this.deps.now)(), cold_cache_window_ms);
        if initial_bundle.config.effective_aggregate_tool_results() && cold_reclaim_due {
            this.tool_result_budget_state()
                .lock_recover()
                .arm_cold_reclaim();
        }
        if initial_bundle.config.context_hints
            && this.meta.role != Some(crate::schemas::rollout::SessionRole::SideTask)
            && cold_reclaim_due
        {
            this.context_hint_state.arm_cold_reclaim();
        }
        let params = QueryParams {
            reply_gate: Some(main_reply_gate.clone()),
            session_role: this.meta.role,
            multi_agent_instructions: this.meta.role
                != Some(crate::schemas::rollout::SessionRole::SideTask),
            thread_id: this.id.clone(),
            turn_id: turn_id.clone(),
            model: turn_model.clone(),
            provider_info: Some(initial_bundle.provider.info().clone()),
            messages: model_history,
            compaction_protected_message_ids: planning_protected,
            context_window: Some(this.context_window()),
            precompute: Some(this.precompute_registry()),
            compaction_history: Some({
                let session = Arc::downgrade(&this);
                Arc::new(move || {
                    session
                        .upgrade()
                        .map(|session| session.history_snapshot())
                        .unwrap_or_default()
                })
            }),
            recover_compaction_history: this.persistence.store().map(|_| {
                let session = Arc::downgrade(&this);
                Arc::new(move |messages| {
                    let session = session.clone();
                    Box::pin(async move {
                        let session = session.upgrade().ok_or_else(|| RuntimeString::from("The conversation closed before its local context could be restored."))?;
                        session.recover_portable_context(messages).await
                    }) as futures::future::BoxFuture<'static, Result<Vec<Message>, RuntimeString>>
                }) as crate::engine::query::RecoverCompactionHistory
            }),
            compaction_output: this.compaction_output_sink(),
            tools: tools.clone(),
            tool_specs: to_tool_specs(&tools),
            refresh_tools: None,
            refresh_tools_async,
            agent_tool_policy: if report_only {
                Some(crate::engine::agent_definitions::AgentDefinition {
                    tools: Some(Vec::new()),
                    ..Default::default()
                })
            } else {
                this.root_agent_definition.clone()
            },
            system_prompt: SystemPromptResolvable::Fn(system_prompt),
            config: initial_bundle.config_for_model(&turn_model),
            max_turns: this
                .root_agent_definition
                .as_ref()
                .and_then(|definition| definition.max_turns),
            cost_so_far: Some(cost_so_far),
            tool_context_base,
            permission_engine: this.permission_engine.clone(),
            hook_bus: this.current_hook_bus(),
            signal: abort.clone(),
            approval_handler: opts
                .approval_handler
                .clone()
                .or_else(|| this.approval_handler.clone()),
            approval_reviewer: Some(
                this.approval_reviewer_for_turn(
                    initial_bundle.clone(),
                    opts.approval_reviewer
                        .clone()
                        .or_else(|| this.approval_reviewer.clone()),
                ),
            ),
            output_schema: opts.output_schema.as_ref().map(runtime_schema_from_static),
            token_budget: opts.token_budget,
            goal: turn_goal.clone(),
            goal_request_identity: Some(goal_generation.clone()),
            goal_pending_input: opts.goal_pending_input.clone(),
            goal_execution_enabled: Some({
                let this = this.clone();
                Arc::new(move || {
                    this.collaboration_mode() != crate::planning::CollaborationMode::Plan
                })
            }),
            goal_usage: None,
            web_search: web_selection.request,
            on_message: Some(on_message),
            prepare_request_usage: Some({
                let slot = inference_slot.clone();
                let initial = initial_bundle.clone();
                this.request_usage_recorder(Arc::new(move || {
                    Session::bundle_from_slot(&slot, &initial)
                }))
            }),
            retained_tool_tasks: Some(this.persistence.tool_tasks.clone()),
            message_rollout: this.persistence.rollout().cloned(),
            on_permission_update: Some(on_permission_update),
            on_compaction: Some(on_compaction),
            surfaced_tools: Some(this.surfaced_tools.lock_recover().iter().cloned().collect()),
            on_surface_tools: Some(on_surface_tools),
            on_tool_lifecycle: tool_lifecycle_index_writer(
                this.clone(),
                tool_lifecycle_rollout_writer(this.persistence.rollout().cloned()),
            ),
            provider_call_admission: None,
            on_provider_request_admitted: opts.on_provider_request_admitted.clone(),
            emit_thread_started: !this.turn.thread_started_emitted(),
            reminder_providers: this.reminder_providers.get().cloned().unwrap_or_default(),
            edited_files_reminder: this.edited_files_reminder.get().and_then(|o| o.clone()),
            effort: opts
                .effort
                .clone()
                .or_else(|| initial_bundle.config.effort.clone()),
            ultra_mode: opts.ultra_mode.unwrap_or(initial_latched_mode.ultra_mode),
            thinking: if initial_bundle.config.thinking {
                Some(ThinkingConfig::Adaptive)
            } else {
                None
            },
            skip_cache_write: None,
            cache_ttl: this.effective_session_cache_ttl(&initial_bundle.config),
            cache_domain: None,
            cache_key: Some(this.id.clone()),
            // Only a BOUND document has a path. Nothing is derived from the mode,
            // so entering plan mode does not by itself conjure a plan file — the
            // reminder then reports that no plan exists yet, which is the truth.
            plan_file_path: this.plan_file_context(None).map(|p| p.path),
            message_queue: Some(this.conversation.queue().clone()),
            input_pdf_bytes,
            input_pdf_documents,
            validate_native_pdf: {
                let provider = initial_bundle.provider.clone();
                Some(Arc::new(move |model| {
                    validate_native_pdf_provider(provider.as_ref(), model)
                }))
            },
            agent_id: None,
            agent_type: None,
            tool_result_budget_state: Some(this.tool_result_budget_state()),
            context_hint_state: (this.meta.role
                != Some(crate::schemas::rollout::SessionRole::SideTask))
                .then(|| this.context_hint_state.clone()),
            file_state: (this.meta.role
                != Some(crate::schemas::rollout::SessionRole::SideTask))
                .then(|| this.file_state.clone()),
            invoked_skills: (this.meta.role
                != Some(crate::schemas::rollout::SessionRole::SideTask))
                .then(|| {
                    let session = Arc::downgrade(&this);
                    Arc::new(move || {
                        session
                            .upgrade()
                            .map(|session| session.invoked_skills_snapshot(None))
                            .unwrap_or_default()
                    })
                        as Arc<
                            dyn Fn() -> Vec<crate::context::skill_receipts::InvokedSkillContent>
                                + Send
                                + Sync,
                        >
                }),
            on_tool_result_budget_records: {
                let this = this.clone();
                Some(Arc::new(move |records| {
                    let this = this.clone();
                    Box::pin(async move {
                        let sink = this.persistence.rollout().cloned();
                        this.record_tool_result_budget(sink.as_ref(), records).await
                    })
                }))
            },
            padded_countdown_spend: this.turn.padded_countdown_spend(),
            task_countdown_anchor: Some(this.context_countdown_anchor.clone()),
            // Only a main-loop turn may advance the latch, so a side call cannot
            // flip the declaration the main thread is caching against.
            thinking_context_cold: this
                .turn
                .latch_thinking_context_cold((this.deps.now)(), cold_cache_window_ms),
            context_edit_state: Some(this.context_edit_state.clone()),
            tool_freeze_state: Some(this.tool_freeze_state.clone()),
            live_model_override,
        };
        this.turn
            .thread_started_emitted
            .store(true, Ordering::SeqCst);
        let cache_warning = this.cache_policy_noop_warning(&turn_model, &initial_bundle);
        let deps = initial_bundle.deps.to_engine_deps();

        let this2 = this.clone();
        let abort2 = abort.clone();
        // The lifecycle writer needs the turn id even when the turn ends in
        // TurnFailed (that event carries no id), and `inner` moves `turn_id`.
        let instrument_turn_id = turn_id.clone();
        let goal_context_owner = this.clone();
        #[cfg(any(test, feature = "testing"))]
        if let Some(goal) = this2.goal_observation_runtime() {
            goal.testing_note_phase("run.stream.defined");
        }
        let inner = stream! {
            if let Some(rollout) = &this2.persistence.ordered_rollout {
                if let Err(error) = rollout.wait_prefixes().await {
                    yield EngineEvent::TurnFailed { inference: None, error: EngineError {
                        code: EngineErrorCode::Internal,
                        message: format!("turn persistence admission failed: {error}").into(),
                        cause: None, request_id: None, provider_kind: None, retry_after_ms: None,
                    }};
                    return;
                }
            }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("run.stream.firstPoll"); }
            let managed_admission = match initial_bundle.load_review_requirements().await {
                Ok(requirements) => this2.resolve_managed_step_policy(&requirements, &initial_bundle.config.model, ),
                Err(error) => Err(error.to_string()),
            };
            match managed_admission {
                Ok(policy) => { *resolved_reviewer.write_recover() = policy.approvals_reviewer; }
                Err(message) => {
                    yield EngineEvent::TurnFailed { inference: None, error: EngineError {
                        code: EngineErrorCode::InvalidInput, message: message.into(), cause: None,
                        request_id: None, provider_kind: None, retry_after_ms: None,
                    }};
                    return;
                }
            }
            // If init won admission before this run, wait for it to publish its
            // terminal result before SessionStart/the first model prompt. If the
            // run won admission, a later init observes the durable closed gate.
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.serial"); }
            {
                let _setup = this2.setup.serial.lock().await;
            }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.serial.ready"); }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.initClosed"); }
            if let Err(error) =
                Session::await_setup_init_close_durability(setup_init_close_receipt).await
            {
                #[cfg(any(test, feature = "testing"))]
                if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.initClosed.error"); }
                // The session is closing under this Turn: settle it as aborted,
                // exactly like a user cancel, instead of a red internal failure.
                if is_session_shutdown_refusal(&error) {
                    yield EngineEvent::TurnCompleted { turn_id: turn_id.clone(), usage: None, stop_reason: TerminalReason::Aborted };
                    return;
                }
                yield EngineEvent::TurnFailed { inference: None,
                    error: EngineError {
                        code: EngineErrorCode::Internal,
                        message: error,
                        cause: None,
                        request_id: None,
                        provider_kind: None,
                        retry_after_ms: None,
                    },
                };
                return;
            }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.initClosed.ready"); }
            // Companion turns have already awaited ordered prefix admission and
            // the durable InitClosed receipt. Let their writer sync turn context
            // alongside inference. Terminal, explicit flush and shutdown still
            // drain that same queue and propagate write failures. Other roles
            // require a second durability barrier before SessionStart.
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.flush"); }
            let admission = if this2.meta.role == Some(SessionRole::Companion) {
                Ok(())
            } else {
                this2.flush_setup_rollout().await
            };
            if let Err(error) = admission {
                #[cfg(any(test, feature = "testing"))]
                if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.flush.error"); }
                yield EngineEvent::TurnFailed { inference: None,
                    error: EngineError {
                        code: EngineErrorCode::Internal,
                        message: RuntimeString::from(format!(
                            "failed to persist Setup and turn admission boundary before provider execution: {error}"
                        )),
                        cause: None,
                        request_id: None,
                        provider_kind: None,
                        retry_after_ms: None,
                    },
                };
                return;
            }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("setup.flush.ready"); }
            let mut params = params;
            let mut mention_inputs = Vec::new();
            // Capture only admitted user blocks, before mention expansion or history projection.
            let mut submitted = Vec::new();
            let mut capture_attachments = |content: &[ContentBlock]| {
                if params.hook_bus.as_ref().is_some_and(|bus| bus.has(crate::hooks::types::HookEvent::UserPromptSubmit)) {
                    submitted.extend(content.iter().filter(|block| matches!(block, ContentBlock::Image(_) | ContentBlock::Document(_))).cloned());
                }
            };
            if let Some(batch) = pending_resume {
                if abort2.is_cancelled() {
                    yield EngineEvent::TurnCompleted { turn_id: turn_id.clone(), usage: None, stop_reason: TerminalReason::Aborted };
                    return;
                }
                for (item, content) in batch.items.iter().zip(&batch.content) {
                    if item.is_meta != Some(true) {
                        capture_attachments(content);
                    }
                    mention_inputs.push((
                        item.uuid.clone().expect("pending queue identity"),
                        content.clone(),
                        item.is_meta == Some(true),
                    ));
                    let message = Message::User(UserMessage {
            question_answer: None,
                        uuid: item.uuid.clone().expect("pending queue identity"),
                        content: content.clone(),
                        is_meta: item.is_meta,
                    });
                    record_turn_message(&this2, &message, &turn_id).await;
                    this2.push_history(message.clone());
                    params.messages.push(message.clone());
                    let display_message = item.display_metadata.as_ref().map(|metadata| {
                        user_display_message(
                            item.uuid.clone().expect("pending queue identity"),
                            metadata,
                            (this2.deps.uuid)().into(),
                        )
                    });
                    if let Some(display) = &display_message {
                        record_turn_message(&this2, display, &turn_id).await;
                        this2.push_history(display.clone());
                    }
                    if let Some(rollout) = this2.persistence.rollout() {
                        rollout.append_message(message).await;
                        if let Some(display) = display_message {
                            rollout.append_message(display).await;
                        }
                        rollout.append_event("queue_resume_input".into(), Some(AppendEventOptions {
                            turn_id: Some(turn_id.clone()),
                            payload: Some(crate::runtime_values::runtime_codec::encode_value(item.as_ref())
                                .expect("queued input has an exact codec")),
                        })).await;
                    }
                }
                if let Err(error) = batch.queue.remove_with_state_durable(
                    &batch.items, crate::engine::message_queue::QueueTerminalState::Drained,
                ).await {
                    yield EngineEvent::TurnFailed { inference: None, error: EngineError {
                        code: EngineErrorCode::Internal,
                        message: RuntimeString::from(format!("failed to persist pending input handoff: {}", runtime_error_message_to_public_host(&error))),
                        cause: None, request_id: None, provider_kind: None, retry_after_ms: None,
                    }};
                    return;
                }
                for item in &batch.items {
                    yield EngineEvent::InputApplied { correlation_id: item.correlation_id.clone() };
                }
            }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("mcp.reconcile"); }
            if let Err(error) = this2.reconcile_plugin_mcp_for_turn().await {
                yield EngineEvent::TurnFailed { inference: None, error: EngineError {
                    code: EngineErrorCode::Internal,
                    message: RuntimeString::from(error),
                    cause: None, request_id: None, provider_kind: None, retry_after_ms: None,
                }};
                return;
            }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("mcp.readLease"); }
            let _mcp_runtime_guard = if abort2.is_cancelled() {
                None
            } else {
                tokio::select! {
                    biased;
                    _ = abort2.cancelled() => None,
                    guard = this2.mcp.gate.read() => Some(guard),
                }
            };
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("mcp.clients"); }
            let plugin_mcp_clients = if _mcp_runtime_guard.is_some() {
                this2.plugin_mcp_clients_for_turn(&abort2).await
            } else {
                Vec::new()
            };
            if allow_mcp_form_input {
                this2
                    .mcp_elicitation_router
                    .enable_form_input_for_turn(question_generation);
            }
            if tools_enabled && !plugin_mcp_clients.is_empty() {
                let reconcile_main_role =
                    this2.meta.role.is_none() || this2.meta.role == Some(SessionRole::Main);
                let reconcile_preserve_prefix =
                    initial_bundle.preserves_mode_tool_prefix(reconcile_main_role);
                this2
                    .planning
                    .set_preserve_tool_prefix(reconcile_preserve_prefix);
                let plugin_mcp_tools = Session::mcp_tools_from_clients(&plugin_mcp_clients);
                let late_mcp_expected = plugin_mcp_tools.is_empty()
                    || crate::engine::catalog_notification::has_prior_catalog_notification(
                        &this2.history(),
                    );
                let selected = select_web_search(
                    ensure_tool_search_with_late_mcp(
                        build_tool_pool(BuildPoolOptions {
                            builtins: this2.current_tools(),
                            mcp_tools: if plugin_mcp_tools.is_empty() {
                                None
                            } else {
                                Some(plugin_mcp_tools)
                            },
                            plugin_tools: None,
                        }),
                        late_mcp_expected,
                    ),
                    Some(&initial_bundle.config.web_search),
                    initial_bundle.provider.capabilities(&turn_model).web_search,
                );
                params.tools = selected.tools;
                params.tools.retain(|tool| advisor_enabled || tool.name() != "advisor");
                crate::planning::tools::retain_for_mode_with_prefix_policy(
                    &mut params.tools,
                    turn_collaboration_mode,
                    reconcile_main_role,
                    this2.config.request_user_input_default,
                    reconcile_preserve_prefix,
                );
                if let Some(definition) = &this2.root_agent_definition {
                    definition.retain_tools(&mut params.tools);
                }
                this2.prepare_subagent_tool_inventory(&mut params.tools, &initial_bundle.config);
                // The reconcile pass can deliver plugin MCP tools after the
                // initial catalog announcement; diff the ledger again so a
                // late-arriving server is still announced while the frozen
                // tool list stays untouched.
                let tool_search_allowed = this2
                    .root_agent_definition
                    .as_ref()
                    .is_none_or(|definition| {
                        definition.allows_tool(&RuntimeString::from("tool_search"))
                    });
                if tool_search_allowed {
                    if let Some(notification) =
                        crate::engine::catalog_notification::catalog_notification_message(
                            &initial_bundle.config,
                            &this2.history_snapshot(),
                            &params.tools,
                            initial_bundle
                                .provider
                                .native_deferred_loading_active(&turn_model),
                        )
                    {
                        index_turn_message(&this2, &notification, &turn_id);
                        // The turn's message snapshot was taken before this
                        // reconcile pass, so the late announcement also joins
                        // the in-flight request at its history position.
                        params.messages.push(notification.clone());
                        this2.push_history(notification);
                    }
                }
                if orchestration_enabled {
                    crate::tools::builtins::orchestrate::wrap_orchestration_planner_tools(
                        &mut params.tools,
                    );
                }
                if orchestration_enabled || reconcile_preserve_prefix {
                    crate::tools::builtins::orchestrate::insert_orchestrate_execution_tool(
                        &mut params.tools,
                        build_orchestrate_tool(),
                    );
                }
                if let Some(definition) = &this2.root_agent_definition {
                    definition.retain_tools(&mut params.tools);
                }
                params.tool_specs = to_tool_specs(&params.tools);
                params.web_search = selected.request;
            }
            let mut active_user_content = user_content.clone();
            if let Some(line) = input_text.as_ref() {
                match this2
                    .run_slash_command_input(
                        line,
                        permission.clone(),
                        abort2.clone(),
                        turn_collaboration_mode == crate::planning::CollaborationMode::Plan,
                        turn_id.clone(),
                    )
                    .await
                {
                    Ok(Some(SlashCommandOutcome::Prompt(content))) => {
                        active_user_content = content;
                        if structured_input {
                            active_user_content.extend(user_content.iter().skip(1).cloned());
                        }
                        Session::replace_user_message_content(
                            &mut params.messages,
                            &user_uuid,
                            active_user_content.clone(),
                        );
                        let mut hist = this2.conversation.history.lock_recover();
                        Session::replace_user_message_content(
                            &mut hist,
                            &user_uuid,
                            active_user_content.clone(),
                        );
                    }
                    Ok(Some(SlashCommandOutcome::Local(outcome))) => {
                        if let Some(r) = this2.persistence.rollout() {
                            let msg = Message::User(UserMessage {
            question_answer: None,
                                uuid: user_uuid.clone().into(),
                                content: active_user_content.clone(),
                                is_meta: None,
                            });
                            record_turn_message(&this2, &msg, &turn_id).await;
                            r.append_message(msg).await;
                            if let Some(display_msg) = display_msg.clone() {
                                record_turn_message(&this2, &display_msg, &turn_id).await;
                                r.append_message(display_msg).await;
                            }
                        }
                        match outcome {
                            LocalRunOutcome::Message { text } => {
                                let msg = Message::System(SystemMessage {
                                    uuid: (this2.deps.uuid)().into(),
                                    text: text.clone().into(),
                                    subtype: SystemSubtype::LocalCommand,
                                });
                                this2.push_history(msg.clone());
                                if let Some(r) = this2.persistence.rollout() {
                                    record_turn_message(&this2, &msg, &turn_id).await;
                                    r.append_message(msg).await;
                                }
                                yield EngineEvent::Notification {
                                    level: NotificationLevel::Info,
                                    message: text.into(),
                                };
                            }
                            LocalRunOutcome::Noop => {}
                        }
                        yield EngineEvent::TurnCompleted {
                            turn_id: turn_id.clone(),
                            usage: None,
                            stop_reason: TerminalReason::Completed,
                        };
                        return;
                    }
                    Ok(None) => {}
                    Err(message) => {
                        if let Some(r) = this2.persistence.rollout() {
                            let msg = Message::User(UserMessage {
            question_answer: None,
                                uuid: user_uuid.clone().into(),
                                content: active_user_content.clone(),
                                is_meta: None,
                            });
                            record_turn_message(&this2, &msg, &turn_id).await;
                            r.append_message(msg).await;
                            if let Some(display_msg) = display_msg.clone() {
                                record_turn_message(&this2, &display_msg, &turn_id).await;
                                r.append_message(display_msg).await;
                            }
                        }
                        yield EngineEvent::TurnFailed { inference: None,
                            error: EngineError {
                                code: EngineErrorCode::Internal,
                                message: message.into(),
                                cause: None,
                                request_id: None,
                                provider_kind: None,
                                retry_after_ms: None,
                            },
                        };
                        return;
                    }
                }
            }
            if has_user_input {
                if let Some(r) = this2.persistence.rollout() {
                    let msg = Message::User(UserMessage {
            question_answer: None,
                        uuid: user_uuid.clone().into(),
                        content: active_user_content.clone(),
                        is_meta: params.goal.as_ref().is_some_and(|goal| goal.is_goal_context_turn()).then_some(true),
                    });
                    record_turn_message(&this2, &msg, &turn_id).await;
                    r.append_message(msg).await;
                    if let Some(display_msg) = display_msg.clone() {
                        record_turn_message(&this2, &display_msg, &turn_id).await;
                        r.append_message(display_msg).await;
                    }
                }
            }
            // `@`-mention expansion at DELIVERY (before query reads the messages).
            // Pending messages keep their own identities and expansion boundaries.
            if has_user_input {
                let current_is_meta = opts.meta_input
                    || params
                        .goal
                        .as_ref()
                        .is_some_and(|goal| goal.is_goal_context_turn());
                if !current_is_meta {
                    capture_attachments(&user_content);
                }
                mention_inputs.push((
                    user_uuid.clone().into(),
                    active_user_content,
                    current_is_meta,
                ));
            }
            // Expanded content belongs to the authority captured before asynchronous reads.
            // Accounting-only changes may refresh the prompt without invalidating that content.
            let goal_context_authority = params.goal.as_ref()
                .filter(|goal| goal.is_goal_context_turn())
                .and(params.goal_request_identity.as_ref())
                .map(|identity| identity.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner).clone());
            let mut goal_context_added = Vec::new();
            let mut surfaced_changed = false;
            for (mention_uuid, mention_content, mention_is_meta) in mention_inputs {
                let needs_at_mention = mention_content.iter().any(
                    |b| matches!(
                        b,
                        ContentBlock::Text(t)
                            if has_at_mention(&runtime_text_to_at_mention_host(&t.text))
                    ),
                );
                let needs_resource_refs = !mention_is_meta
                    && mention_content.iter().any(|b| {
                        matches!(
                            b,
                            ContentBlock::Text(t)
                                if crate::extensions::resource_references::has_explicit_resource_reference(
                                    &runtime_text_to_at_mention_host(&t.text)
                                )
                        )
                    });
                let mut added = Vec::new();
                if needs_at_mention {
                    let mut ctx = (mention_factory)();
                    ctx.emit = std::sync::Arc::new(|_| Box::pin(async {}));
                    ctx.signal = abort2.clone();
                    added.extend(
                        this2
                            .expand_at_mentions(&mention_content, &ctx, read_tool.as_ref())
                            .await,
                    );
                }
                if needs_resource_refs {
                    let (ref_blocks, ref_surfaced) = this2
                        .expand_explicit_resource_references(
                            &mention_content,
                            &params.tools,
                            permission.clone(),
                            abort2.clone(),
                            turn_collaboration_mode == crate::planning::CollaborationMode::Plan,
                            &turn_id,
                        )
                        .await;
                    // Discovery owned by an explicit reference may have completed
                    // after preflight. Include that settled inventory in this request
                    // while retaining the provider's deferred-wire policy.
                    for tool in Session::mcp_tools_from_clients(&this2.plugin_mcp_clients_snapshot()) {
                        if let Some(existing) = params.tools.iter_mut().find(|entry| entry.name() == tool.name()) {
                            *existing = tool;
                        } else { params.tools.push(tool); }
                    }
                    if let Some(definition) = &this2.root_agent_definition {
                        definition.retain_tools(&mut params.tools);
                    }
                    this2.prepare_subagent_tool_inventory(&mut params.tools, &initial_bundle.config);
                    params.tool_specs = to_tool_specs(&params.tools);
                    if let Some(notification) = crate::engine::catalog_notification::catalog_notification_message(
                        &initial_bundle.config, &this2.history_snapshot(), &params.tools,
                        initial_bundle.provider.native_deferred_loading_active(&turn_model),
                    ) {
                        index_turn_message(&this2, &notification, &turn_id);
                        params.messages.push(notification.clone());
                        this2.push_history(notification);
                    }
                    if !ref_surfaced.is_empty() {
                        // Only a native deferred lane materializes an explicit
                        // reference into the wire inventory. On the static
                        // fallback protocol the tools stay folded so the
                        // catalog announcement lists them and the search
                        // result delivers their definitions; pre-surfacing
                        // there would hide them from the catalog without
                        // delivering any schema.
                        let native_active = initial_bundle
                            .provider
                            .native_deferred_loading_active(&turn_model);
                        if native_active {
                            let sink = this2.persistence.rollout().cloned();
                            if this2
                                .record_surfaced_tools(
                                    &this2.surfaced_tools,
                                    sink.as_ref(),
                                    ref_surfaced,
                                )
                                .await
                                .is_ok()
                            {
                                surfaced_changed = true;
                            }
                        }
                    }
                    added.extend(ref_blocks);
                }
                if !added.is_empty() {
                    if mention_uuid == user_uuid && goal_context_authority.is_some() {
                        goal_context_added.extend_from_slice(&added);
                    }
                    for m in params.messages.iter_mut() {
                        if let Message::User(u) = m {
                            if u.uuid == mention_uuid {
                                u.content.extend(added.clone());
                                break;
                            }
                        }
                    }
                    let mut hist = this2.conversation.history.lock_recover();
                    for m in hist.iter_mut() {
                        if let Message::User(u) = m {
                            if u.uuid == mention_uuid {
                                u.content.extend(added.clone());
                                break;
                            }
                        }
                    }
                }
            }
            if surfaced_changed {
                params.surfaced_tools =
                    Some(this2.surfaced_tools.lock_recover().iter().cloned().collect());
            }
            let setup_claim = match this2.begin_setup_context_claim().await {
                Ok(claim) => claim,
                Err(message) => {
                    // The shutdown gate refused the claim because the session is
                    // closing: the Turn ends as an abort, not as a failure the
                    // user has to read as a broken request.
                    if is_session_shutdown_refusal(&message) {
                        yield EngineEvent::TurnCompleted { turn_id: turn_id.clone(), usage: None, stop_reason: TerminalReason::Aborted };
                        return;
                    }
                    yield EngineEvent::TurnFailed { inference: None,
                        error: EngineError {
                            code: EngineErrorCode::Internal,
                            message,
                            cause: None,
                            request_id: None,
                            provider_kind: None,
                            retry_after_ms: None,
                        },
                    };
                    return;
                }
            };
            if let Some(SetupContextClaim {
                additional_context: setup_context,
                admission,
            }) = setup_claim
            {
                if !setup_context.is_empty() {
                    // Claude's Setup additionalContext is an attachment message,
                    // not a system-prompt mutation. Keep it ephemeral to this
                    // first model run (so later turns do not receive it again),
                    // mark it meta so it is not a genuine user turn, and place it
                    // immediately before the real prompt so UserPromptSubmit still
                    // observes the actual user's text.
                    let content = setup_context
                        .into_iter()
                        .map(|text| {
                            ContentBlock::Text(TextBlock {
                                text,
                                citations: None,
                                harness_envelope: None,
                                message_id: None,
                                phase: None,
                            })
                        })
                        .collect();
                    let insert_at = params
                        .messages
                        .iter()
                        .rposition(|message| {
                            matches!(message, Message::User(user) if user.uuid == user_uuid)
                        })
                        .unwrap_or(params.messages.len());
                    params.messages.insert(
                        insert_at,
                        Message::User(UserMessage {
            question_answer: None,
                            uuid: RuntimeString::from((this2.deps.uuid)()),
                            content,
                            is_meta: Some(true),
                        }),
                    );
                }
                params.provider_call_admission = Some(admission);
            }
            params.provider_call_admission = Some(Arc::new(ManagedStepAdmission {
                session: this2.clone(),
                slot: inference_slot.clone(),
                initial: initial_bundle.clone(),
                reviewer: resolved_reviewer.clone(),
                inner: params.provider_call_admission.take(),
            }));
            // Cache-policy advisory at the head (warn-once, set atomically at delivery).
            // The Setup admission lease already lives in `params`, so dropping
            // the stream after this yielded advisory durably releases the claim.
            if let Some(w) = cache_warning {
                if !this2.turn.mark_cache_policy_warned() {
                    yield w;
                }
            }
            // A model step may publish a new plugin MCP binding after the prior tool batch exits.
            drop(_mcp_runtime_guard);
            if let Some(goal)=&params.goal {
                if goal.is_goal_context_turn() {
                    let expansion = goal_context_authority.as_ref()
                        .filter(|_| !goal_context_added.is_empty())
                        .map(|authority| (authority, goal_context_added.as_slice()));
                    if let Err(error)=goal.refresh_context_input(&mut params.messages,&RuntimeString::from(user_uuid.clone()),expansion).await {
                        if error.kind() == std::io::ErrorKind::Interrupted {
                            yield EngineEvent::TurnCompleted {turn_id:turn_id.clone(),usage:None,stop_reason:TerminalReason::Aborted};
                        } else {
                            yield EngineEvent::TurnFailed{inference:None,error:super::internal_err(&format!("goal context could not be prepared: {error}"))};
                        }
                        return;
                    }
                }
            }
            if ordinary_goal_input {
                if let Some(goal)=goal_context_owner.goal_runtime().filter(|goal|!goal.is_goal_context_turn()) {
                    let progress=params.tools.iter().any(|tool|tool.name()=="update_plan");
                    if let Some(text)=crate::goal::reminder::render_controlled(goal.goal().await,progress,turn_collaboration_mode==crate::planning::CollaborationMode::Default,goal.continuation_suppressed()) {
                        params.messages.push(Message::User(UserMessage {question_answer:None,uuid:(goal_context_owner.deps.uuid)().into(),content:vec![ContentBlock::Text(TextBlock{text:text.into(),citations:None,harness_envelope:None,message_id:None,phase:None})],is_meta:Some(true)}));
                    }
                }
            }
            #[cfg(any(test, feature = "testing"))]
            if let Some(goal) = this2.goal_observation_runtime() { goal.testing_note_phase("query.dispatch"); }
            let mut gen = crate::engine::query::query_submitted(params, deps, inference_capture, submitted);
            while let Some(ev) = gen.next().await {
                if is_main_role
                    && !abort2.is_cancelled()
                    && matches!(
                        &ev,
                        EngineEvent::TurnCompleted {
                            stop_reason: TerminalReason::Completed,
                            ..
                        }
                    )
                {
                    let latest_req = last_wire_request.lock_recover().take();
                    *this2.turn.last_completed_wire_request.lock_recover() = latest_req.clone();
                    let warm = last_step_warm_tokens.load(Ordering::SeqCst);
                    this2.arm_cache_keepalive_after_turn(
                        &inference_slot,
                        &initial_bundle,
                        latest_req,
                        warm,
                    );
                }
                yield ev;
            }
        };
        Turn {
            events: Box::pin(TurnLifecycleStream {
                inner: this.instrument(
                    this.project_proposed_plans(
                        Box::pin(inner),
                        instrument_turn_id.clone(),
                        turn_collaboration_mode,
                    ),
                    instrument_turn_id,
                ),
                lease: Some(turn_lease),
            }),
            rewind_turn_id,
        }
    }

    pub(crate) fn rejected_input_turn(self: &Arc<Self>, error: InputValidationError) -> Turn {
        let engine_error = EngineError {
            code: EngineErrorCode::InvalidInput,
            message: error.message.clone().into(),
            cause: Some(Box::new(error)),
            request_id: None,
            provider_kind: None,
            retry_after_ms: None,
        };
        let rejected = self.clone();
        let events = stream! {
            let event = EngineEvent::TurnFailed { inference: None, error: engine_error };
            if let Some(observer) = &rejected.observer {
                observer.lock_recover().on_event(&event);
            }
            rejected.log_event(&event);
            yield event;
        };
        Turn {
            events: Box::pin(events),
            rewind_turn_id: None,
        }
    }

    fn defer_model_update_turn(
        self: &Arc<Self>,
        input: Input,
        mut opts: TurnOptions,
        pending_resume: Option<PendingResumeBatch>,
    ) -> Turn {
        let session = self.clone();
        let signal = opts.signal.clone().unwrap_or_default();
        let rewind_turn_id = if !opts.meta_input
            && (crate::store::history_rewind::input_starts_real_user_turn(&input, false)
                || Self::pending_resume_starts_real_user_turn(pending_resume.as_ref()))
        {
            let tid = opts
                .turn_id
                .clone()
                .filter(|id| !id.is_empty())
                .unwrap_or_else(|| RuntimeString::from((self.deps.uuid)()));
            opts.turn_id = Some(tid.clone());
            Some(tid)
        } else {
            None
        };
        Turn {
            events: Box::pin(stream! {
                let capture = match session.capture_inference_for(&signal, opts.model.as_ref()).await {
                    Ok(capture) => capture,
                    Err(error) => {
                        let mut events = session.rejected_model_update_turn(error).events;
                        while let Some(event) = events.next().await { yield event; }
                        return;
                    }
                };
                let model = opts.model.clone().unwrap_or_else(|| capture.bundle.config.model.clone());
                let validated = match session.validate_input_for_bundle(input, &model, &capture.bundle) {
                    Ok(validated) => validated,
                    Err(error) => {
                        let mut events = session.rejected_input_turn(*error).events;
                        while let Some(event) = events.next().await { yield event; }
                        return;
                    }
                };
                let mut events = session.run_streamed_validated_with_pending(validated, opts, pending_resume).events;
                while let Some(event) = events.next().await { yield event; }
            }),
            rewind_turn_id,
        }
    }

    pub(crate) fn rejected_closed_turn(self: &Arc<Self>) -> Turn {
        self.rejected_model_update_turn("session is shutting down".to_string())
    }

    fn rejected_model_update_turn(self: &Arc<Self>, message: String) -> Turn {
        let engine_error = EngineError {
            code: EngineErrorCode::Aborted,
            message: message.into(),
            cause: None,
            request_id: None,
            provider_kind: None,
            retry_after_ms: None,
        };
        let rejected = self.clone();
        let events = stream! {
            let event = EngineEvent::TurnFailed { inference: None, error: engine_error };
            if let Some(observer) = &rejected.observer {
                observer.lock_recover().on_event(&event);
            }
            rejected.log_event(&event);
            yield event;
        };
        Turn {
            events: Box::pin(events),
            rewind_turn_id: None,
        }
    }

    /// Run a turn to completion, returning the aggregated outcome.
    pub async fn run(self: &Arc<Self>, input: Input, opts: TurnOptions) -> TurnResult {
        let has_schema = opts.output_schema.is_some();
        let turn = self.run_streamed(input, opts);
        let mut items: Vec<ThreadItem> = Vec::new();
        let mut final_text = RuntimeString::default();
        let mut usage: Option<Usage> = None;
        let mut stop_reason = TerminalReason::Completed;
        let mut error: Option<EngineError> = None;
        let mut events = turn.events;
        while let Some(ev) = events.next().await {
            match ev {
                EngineEvent::ItemCompleted { item, .. } => {
                    if let ThreadItem::AgentMessage { text, phase, .. } = &item {
                        if phase.as_ref().is_none_or(|phase| phase != "commentary") {
                            final_text = text.clone();
                        }
                    }
                    if let ThreadItem::ProposedPlan { plan, .. } = &item {
                        if plan.status == "proposed" {
                            final_text = plan.content.clone();
                        }
                    }
                    items.push(item);
                }
                EngineEvent::TurnCompleted {
                    usage: u,
                    stop_reason: sr,
                    ..
                } => {
                    usage = u;
                    stop_reason = sr;
                }
                EngineEvent::TurnFailed { error: e, .. } => {
                    stop_reason = TerminalReason::Error;
                    error = Some(e);
                }
                _ => {}
            }
        }
        let structured_output = if has_schema && !runtime_trim(&final_text).is_empty() {
            crate::runtime_values::runtime_json::parse(&final_text).ok()
        } else {
            None
        };
        TurnResult {
            items,
            final_text,
            usage,
            stop_reason,
            error,
            structured_output,
        }
    }

    /// Auto-wire observability + fire the turn-end memory/compaction hooks.
    ///
    /// `turn_id` is the turn id minted for this run. Everything this stream
    /// records per turn sources it from here: the file changes it folds and
    /// persists, and the terminal record for a failed turn (TurnFailed carries no
    /// id of its own).
    pub(crate) fn instrument(
        self: &Arc<Self>,
        mut events: EngineEventStream,
        turn_id: RuntimeString,
    ) -> EngineEventStream {
        let this = self.clone();
        Box::pin(stream! {
            let mut item_inference = std::collections::HashMap::new();
            let mut recorded_sources = std::collections::HashSet::new();
            while let Some(mut ev) = events.next().await {
                if let EngineEvent::ToolEvent { event: crate::types::events::ToolDomainEvent::PlanUpdated { progress }, .. } = &ev {
                    ev = EngineEvent::PlanUpdated { progress: progress.clone() };
                }
                // A worktree tool can move the execution directory within one turn.
                // Record the first visible item before forwarding it, including
                // providers that emit only a completed item.
                if let EngineEvent::ItemStarted { item: ThreadItem::AgentMessage { id, .. }, .. }
                    | EngineEvent::ItemCompleted { item: ThreadItem::AgentMessage { id, .. }, .. } = &ev
                {
                    if recorded_sources.insert(id.clone()) {
                        let cwd = this.cwd_now().into_runtime_string();
                        this.turn_index.lock_recover().assistant_cwds.insert(id.clone(), cwd.clone());
                        if let Some(rollout) = this.persistence.rollout() {
                            let mut payload = RuntimeObject::new();
                            payload.insert("messageId", RuntimeJson::String(id.clone()));
                            payload.insert("cwd", RuntimeJson::String(cwd));
                            rollout.append_event("assistant_cwd".into(), Some(AppendEventOptions {
                                turn_id: Some(turn_id.clone()), payload: Some(RuntimeJson::Object(payload)),
                            })).await;
                        }
                    }
                }
                match &ev {
                    EngineEvent::ItemStarted { item: ThreadItem::AgentMessage { id, .. }, inference: Some(inference) }
                    | EngineEvent::ItemUpdated { item: ThreadItem::AgentMessage { id, .. }, inference: Some(inference) }
                    | EngineEvent::ItemCompleted { item: ThreadItem::AgentMessage { id, .. }, inference: Some(inference) } => {
                        item_inference.insert(id.clone(), inference.clone());
                    }
                    _ => {}
                }
                let terminal = matches!(&ev, EngineEvent::TurnCompleted {..} | EngineEvent::TurnFailed {..});
                if terminal {
                    this.approval_review.breaker.lock_recover().clear_turn(&String::from_utf8(turn_id.to_node_utf8()).expect("Node text is UTF-8"));
                    let state = if matches!(&ev, EngineEvent::TurnCompleted {stop_reason: TerminalReason::Aborted, ..}) {"cancelled"} else {"expired"};
                    let _ = this.planning.finish_pending_questions(Some(&turn_id), state);
                    for question_resolved in this.async_questions.finish(&turn_id, state).await {
                        yield EngineEvent::QuestionResolved {question_resolved};
                    }
                }
                if !terminal {
                    if let Some(o) = &this.observer {
                        o.lock_recover().on_event(&ev);
                    }
                    this.log_event(&ev);
                }
                // What this TURN changed on disk, recorded per file. The host's
                // produced-output surface reads this, so it stays answerable in a
                // directory with no repository and after a resume, and it covers
                // what a sub-agent edited too. The turn id is what keeps one
                // turn's volume from being summed into the next one's.
                this.record_event_file_changes(Some(&turn_id), &ev);
                if let Some(r) = this.persistence.rollout() {
                    for change in crate::engine::session::file_changes_in_event(&ev) {
                        r.append_event(
                            FILE_CHANGE_ROLLOUT_EVENT.into(),
                            Some(AppendEventOptions {
                                turn_id: Some(turn_id.clone()),
                                payload: intermediate_file_change_rollout_payload(change),
                            }),
                        ).await;
                    }
                }
                // Persist the turn's terminal state next to its messages so
                // history reads can group messages by turn AND tell a completed
                // turn from an interrupted/failed one (the renderer's fold
                // decision reads exactly this). The turn_context boundary record
                // written at turn start carries the same id.
                let lifecycle: Option<(&RuntimeString, &str)> = match &ev {
                    EngineEvent::TurnCompleted { turn_id, stop_reason, .. } => {
                        Some((turn_id, match stop_reason {
                            TerminalReason::Completed => "completed",
                            TerminalReason::Aborted => "interrupted",
                            _ => "failed",
                        }))
                    }
                    // A failed turn never reaches TurnCompleted. Without this
                    // record the rollout reader classes the turn "interrupted"
                    // on resume and a provider error (e.g. a 404 from a
                    // misconfigured BYO endpoint) vanishes from history.
                    EngineEvent::TurnFailed { .. } => Some((&turn_id, "failed")),
                    _ => None,
                };
                let mut persistence_error = None;
                let mut terminal_payload = None;
                if let Some((turn_id, status)) = lifecycle {
                    // Persist model-visible interrupt guidance BEFORE the terminal
                    // record, so a client that re-reads the rollout on the abort
                    // event already sees it, and so history replay carries it into
                    // the next request. Only a USER-initiated interrupt takes its
                    // marker: a shutdown or poisoned-queue abort set none, and this
                    // guidance would then claim an intent that never happened.
                    if status == "interrupted" && this.turn.take_user_interrupt(turn_id) {
                        let guidance = user_interrupt_guidance_message(turn_id);
                        if let Some(r) = this.persistence.rollout() {
                            r.append_message(guidance.clone()).await;
                            if let Err(error) = r.flush().await {
                                tracing::warn!(
                                    reason = %error,
                                    "failed to flush interrupted-turn guidance before its terminal record"
                                );
                            }
                        }
                        record_turn_message(&this, &guidance, turn_id).await;
                        this.push_history(guidance);
                    }
                    let finished_at_ms = (this.deps.now)();
                    // A failed turn also records WHY: the live error card is
                    // ephemeral, so this message is the only way a resumed
                    // history can show the failure instead of a bare bubble.
                    let failure_message = match &ev {
                        EngineEvent::TurnFailed { error, .. } => Some(RuntimeString::from(
                            runtime_error_message_to_public_host(&error.message),
                        )),
                        EngineEvent::TurnCompleted { stop_reason, .. } => match stop_reason {
                            TerminalReason::PromptTooLong => Some(
                                "The conversation exceeded the model context window.".into(),
                            ),
                            TerminalReason::AuthFailed => Some(
                                "Authentication failed for the selected model provider.".into(),
                            ),
                            TerminalReason::TurnLimitExhausted => Some(
                                "Execution stopped after reaching its configured turn limit.".into(),
                            ),
                            TerminalReason::SpendLimitExhausted => Some(
                                "Execution stopped after reaching the session spending limit.".into(),
                            ),
                            TerminalReason::Error => {
                                Some("The turn ended with an unspecified engine error.".into())
                            }
                            TerminalReason::Completed | TerminalReason::Aborted => None,
                        },
                        _ => None,
                    };
                    // The normalized provider kind rides alongside the message so
                    // a resumed history can localize the failure card instead of
                    // parsing the raw text.
                    let failure_kind = match &ev {
                        EngineEvent::TurnFailed { error, .. } => {
                            error.provider_kind.map(|kind| RuntimeString::from(kind.as_str()))
                        }
                        EngineEvent::TurnCompleted { stop_reason: TerminalReason::AuthFailed, .. } => {
                            Some(RuntimeString::from("auth"))
                        }
                        _ => None,
                    };
                    let failure_details = match &ev {
                        EngineEvent::TurnFailed { error, .. } => {
                            crate::runtime_values::runtime_codec::encode_value(error).ok()
                                .and_then(|details| super::sanitize_turn_error_details(&details))
                        }
                        _ => None,
                    };
                    {
                        let mut index = this.turn_index.lock_recover();
                        let started_at_ms = index.turn_started_at_ms.get(turn_id).copied().unwrap_or(0);
                        let duration_ms = finished_at_ms
                            .saturating_sub(started_at_ms)
                            .max(0) as u64;
                        index.turn_status.insert(turn_id.clone(), status.into());
                        if status != "completed" {
                            index.turn_final_message.remove(turn_id);
                        }
                        index.turn_finished_at_ms.insert(turn_id.clone(), finished_at_ms);
                        index.turn_duration_ms.insert(turn_id.clone(), duration_ms);
                        if let Some(message) = &failure_message {
                            index.turn_errors.insert(turn_id.clone(), message.clone());
                        }
                        if let Some(kind) = &failure_kind {
                            index.turn_error_kinds.insert(turn_id.clone(), kind.clone());
                        }
                        if let Some(details) = &failure_details {
                            index.turn_error_details.insert(turn_id.clone(), details.clone());
                        } else {
                            index.turn_error_details.remove(turn_id);
                        }
                    }
                    match &ev {
                        EngineEvent::TurnFailed { inference, error }
                            if matches!(
                                error.provider_kind,
                                Some(
                                    crate::types::errors::ProviderErrorKind::RateLimit
                                        | crate::types::errors::ProviderErrorKind::Quota
                                        | crate::types::errors::ProviderErrorKind::Overloaded
                                        | crate::types::errors::ProviderErrorKind::BadGateway
                                        | crate::types::errors::ProviderErrorKind::PromptTooLong
                                        | crate::types::errors::ProviderErrorKind::RequestTooLarge
                                )
                            ) =>
                        {
                            let active = this.inference_snapshot();
                            let provider_name = active.provider.info().name.clone();
                            let model = inference.as_ref().map_or_else(
                                || active.config.model.clone(),
                                |identity| identity.model.clone(),
                            );
                            *this.turn.last_capacity_failed_turn.lock_recover() =
                                Some(crate::engine::session::CapacityFailedTurn {
                                    turn_id: turn_id.clone(),
                                    provider_name,
                                    model,
                                    account_id: active.provider.credential_account_id(),
                                });
                        }
                        _ if status == "completed" => {
                            *this.turn.last_capacity_failed_turn.lock_recover() = None;
                        }
                        _ => {}
                    }
                    if let Some(r) = this.persistence.rollout() {
                        for file in this.turn_file_changes_snapshot(turn_id) {
                            if file.turn_diff.is_some() {
                                r.append_event(
                                    FILE_CHANGE_ROLLOUT_EVENT.into(),
                                    Some(AppendEventOptions {
                                        turn_id: Some(turn_id.clone()),
                                        payload: final_turn_file_change_rollout_payload(&file),
                                    }),
                                )
                                .await;
                            }
                        }
                        let mut payload = RuntimeObject::new();
                        payload.insert("status", RuntimeJson::String(status.into()));
                        if let Some(metadata)=this.turn_index.lock_recover().turn_goal_metadata.get(turn_id) { payload.insert("goalContinuation",RuntimeJson::Bool(metadata.goal_continuation)); payload.insert("inputOrigin",RuntimeJson::String(metadata.input_origin.clone())); payload.insert("goalId",metadata.goal_id.clone().map(RuntimeJson::String).unwrap_or(RuntimeJson::Null)); }

                        let (started_at_ms, duration_ms, final_message_id) = {
                            let index = this.turn_index.lock_recover();
                            (
                                index.turn_started_at_ms.get(turn_id).copied().unwrap_or(0),
                                index.turn_duration_ms.get(turn_id).copied().unwrap_or(0),
                                index.turn_final_message.get(turn_id).cloned(),
                            )
                        };
                        if started_at_ms > 0 {
                            payload.insert(
                                "startedAtMs",
                                RuntimeJson::Number(crate::runtime_values::RuntimeNumber::from(started_at_ms)),
                            );
                        }
                        payload.insert(
                            "finishedAtMs",
                            RuntimeJson::Number(crate::runtime_values::RuntimeNumber::from(finished_at_ms)),
                        );
                        payload.insert(
                            "durationMs",
                            RuntimeJson::Number(crate::runtime_values::RuntimeNumber::from(duration_ms)),
                        );
                        if status == "completed" {
                            if let Some(message_id) = final_message_id {
                                payload.insert(
                                    "finalMessageId",
                                    RuntimeJson::String(message_id),
                                );
                            }
                        }
                        if let Some(message) = failure_message {
                            payload.insert("error", RuntimeJson::String(message));
                        }
                        if let Some(kind) = failure_kind {
                            payload.insert("kind", RuntimeJson::String(kind));
                        }
                        if let Some(details) = failure_details {
                            payload.insert("errorDetails", details);
                        }
                        if let EngineEvent::TurnFailed { error, .. } = &ev {
                            if let Some(provider) = error.provider_error() {
                                if let Ok(detail) = crate::runtime_values::runtime_codec::encode_value(provider) {
                                    payload.insert("providerError", detail);
                                }
                            }
                            if let Some(reason) = error.recovery_reason() {
                                payload.insert("recoveryReason", RuntimeJson::String(reason.clone()));
                            }
                        }
                        if matches!(&ev, EngineEvent::TurnFailed { .. }) {
                            if let Some(inference) = ev.inference() {
                                if let Ok(identity) = crate::runtime_values::runtime_codec::encode_value(inference) {
                                    payload.insert("inference", identity);
                                }
                            }
                        }
                        terminal_payload = Some(payload.clone());
                        r.append_event(
                            TURN_LIFECYCLE_ROLLOUT_EVENT.into(),
                            Some(AppendEventOptions {
                                turn_id: Some(turn_id.clone()),
                                payload: Some(RuntimeJson::Object(payload)),
                            }),
                        ).await;
                        // A terminal notification is a read-after-write boundary.
                        // Readers must see the accepted originals and their terminal
                        // record without flushing or activating a session themselves.
                        if let Err(error) = r.flush().await {
                            persistence_error = Some(error.to_string());
                        }
                    }
                }
                if let Some(reason) = persistence_error {
                    let message = RuntimeString::from(format!("Failed to persist the turn completion boundary: {reason}"));
                    let already_failed = matches!(&ev, EngineEvent::TurnFailed { .. });
                    let inference = ev.inference().cloned();
                    let mut error = match ev {
                        EngineEvent::TurnFailed { error, .. } => error,
                        _ => EngineError {
                            code: EngineErrorCode::Internal, message: message.clone(), cause: None,
                            request_id: None, provider_kind: None, retry_after_ms: None,
                        },
                    };
                    if already_failed {
                        error.message = error.message.concat(&RuntimeString::from("\n")).concat(&message);
                    }
                    let details = crate::runtime_values::runtime_codec::encode_value(&error).ok()
                        .and_then(|details| super::sanitize_turn_error_details(&details));
                    {
                        let mut index = this.turn_index.lock_recover();
                        index.turn_status.insert(turn_id.clone(), "failed".into());
                        index.turn_final_message.remove(&turn_id);
                        index.turn_errors.insert(turn_id.clone(), error.message.clone());
                        if let Some(details) = &details {
                            index.turn_error_details.insert(turn_id.clone(), details.clone());
                        }
                    }
                    if let Some(r) = this.persistence.rollout() {
                        let mut payload = terminal_payload.unwrap_or_default();
                        payload.insert("status", RuntimeJson::String("failed".into()));
                        payload.insert("error", RuntimeJson::String(error.message.clone()));
                        payload.insert("finalMessageId", RuntimeJson::Null);
                        if let Some(details) = details { payload.insert("errorDetails", details); }
                        r.append_event(TURN_LIFECYCLE_ROLLOUT_EVENT.into(), Some(AppendEventOptions {
                            turn_id: Some(turn_id.clone()), payload: Some(RuntimeJson::Object(payload)),
                        })).await;
                        if let Err(error) = r.flush().await {
                            tracing::warn!(reason = %error, "failed to persist the terminal storage failure");
                        }
                    }
                    ev = EngineEvent::TurnFailed { inference, error };
                }
                if terminal {
                    if let Some(o) = &this.observer {
                        o.lock_recover().on_event(&ev);
                    }
                    this.log_event(&ev);
                }
                if let EngineEvent::TurnCompleted { stop_reason, .. } = &ev {
                    if *stop_reason == TerminalReason::Completed {
                        // Providers without a native phase remain unclassified while streaming.
                        // The completed Turn's authoritative final identity settles them here.
                        let final_id = this.turn_index.lock_recover().turn_final_message.get(&turn_id).cloned();
                        if let Some(final_id) = final_id {
                            let final_item = this.history().into_iter().find_map(|message| {
                                let Message::Assistant(assistant) = message else { return None };
                                if assistant.uuid != final_id { return None; }
                                assistant.content.into_iter().filter_map(|block| match block {
                                    ContentBlock::Text(text) if text.phase.as_ref().is_none_or(|phase| phase != "commentary") => Some(text),
                                    _ => None,
                                }).max_by_key(|text| text.phase.as_ref().is_some_and(|phase| phase == "final_answer"))
                                    .map(|text| ThreadItem::AgentMessage {
                                        id: text.message_id.unwrap_or_else(|| final_id.clone()),
                                        text: text.text,
                                        phase: Some("final_answer".into()),
                                    })
                            });
                            if let Some(item) = final_item {
                                let inference = match &item {
                                    ThreadItem::AgentMessage { id, .. } => item_inference.get(id).cloned(),
                                    _ => None,
                                };
                                yield EngineEvent::ItemUpdated { item, inference };
                            }
                        }
                        this.maybe_extract_memories();
                        this.maybe_extract_session_memory();
                        this.maybe_auto_dream();
                    }
                }
                yield ev;
            }
        })
    }

    pub(crate) fn log_event(&self, ev: &EngineEvent) {
        let Some(log) = &self.logger else { return };
        match ev {
            EngineEvent::TurnFailed { error, .. } => {
                log.error(
                    json!({
                        "event": "turn.failed",
                        "error": {
                            "code": format!("{:?}", error.code),
                            "message": runtime_error_message_to_public_host(&error.message),
                            "providerStatus": error.provider_error().and_then(|provider| provider.status),
                            "providerCode": error.provider_error().and_then(|provider| provider.code.as_ref()).map(runtime_error_message_to_public_host),
                            "providerType": error.provider_error().and_then(|provider| provider.error_type.as_ref()).map(runtime_error_message_to_public_host),
                            "requestId": error.request_id.as_ref().map(runtime_error_message_to_public_host),
                            "recoveryReason": error.recovery_reason().map(runtime_error_message_to_public_host),
                        }
                    }),
                    "turn failed",
                );
            }
            EngineEvent::TurnCompleted {
                stop_reason, usage, ..
            } => {
                let usage = usage.as_ref().map(|usage| {
                    json!({
                        "inputTokens": usage.input_tokens,
                        "outputTokens": usage.output_tokens,
                        "cacheReadInputTokens": usage.cache_read_input_tokens,
                        "cacheCreationInputTokens": usage.cache_creation_input_tokens,
                        "totalTokens": usage.total_tokens,
                    })
                });
                log.debug(
                    json!({ "event": "turn.completed", "stopReason": stop_reason, "usage": usage }),
                    "turn completed",
                );
            }
            EngineEvent::Compaction { mode, freed_tokens } => {
                log.debug(
                    json!({ "event": "compaction", "mode": mode, "freedTokens": freed_tokens }),
                    "compaction",
                );
            }
            EngineEvent::Notification { level, message } => {
                let message = runtime_error_message_to_public_host(message);
                if matches!(level, NotificationLevel::Warn) {
                    log.warn(json!({ "event": "notification" }), &message);
                } else {
                    log.info(json!({ "event": "notification" }), &message);
                }
            }
            _ => {}
        }
    }

    /// One-time advisory when a cache-policy flag is set but the provider can't act.
    pub(crate) fn cache_policy_noop_warning(
        &self,
        model: &RuntimeString,
        bundle: &super::InferenceBundle,
    ) -> Option<EngineEvent> {
        if self.turn.cache_policy_warned() || !self.config.cache1h_ttl {
            return None;
        }
        if bundle.provider.capabilities(model).prompt_cache_control {
            return None;
        }
        let name = runtime_provider_name_to_log_host(&bundle.provider.info().name);
        Some(EngineEvent::Notification {
            level: NotificationLevel::Warn,
            message: format!(
                "config.cache1hTtl is set, but the active provider '{name}' does not support request-side prompt-cache control, so the flag has no effect (any caching is automatic and provider-managed). Disable cache1hTtl or use an Anthropic provider."
            )
            .into(),
        })
    }

    /// Detect `@`-mentions and produce their expansion blocks (files/dirs → contents,
    /// `@agent-name` → a delegation nudge). Errors never surface.
    pub(crate) async fn expand_at_mentions(
        &self,
        content: &[ContentBlock],
        ctx: &ToolContext,
        read_tool: Option<&AnyTool>,
    ) -> Vec<ContentBlock> {
        let text = join_runtime_strings(
            &content
                .iter()
                .filter_map(|b| {
                    if let ContentBlock::Text(t) = b {
                        Some(t.text.clone())
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>(),
            "\n",
        );
        let text = runtime_text_to_at_mention_host(&text);
        let file_mentions = extract_file_mentions(&text);
        let agent_mentions = extract_agent_mentions(&text);
        let mut added: Vec<ContentBlock> = Vec::new();
        for m in file_mentions {
            if let Some(blocks) = self.expand_file_mention(&m, ctx, read_tool).await {
                added.extend(blocks);
            }
        }
        for name in agent_mentions {
            let type_name = name.strip_prefix("agent-").unwrap_or(&name).to_string();
            if !self
                .current_agent_registry()
                .has(&RuntimeString::from(&type_name))
            {
                continue;
            }
            added.push(ContentBlock::Text(TextBlock {
                text: format!(
                    "The user referenced the @{name} agent. If it fits the task, invoke it via the task tool (subagent_type \"{type_name}\") with the needed context."
                )
                .into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            }));
        }
        added
    }

    /// Resolve explicit `<referenced-resources>` and inline `klaus:` resource links
    /// into capability cards, preloaded single-skill instructions, and auto-surfaced
    /// MCP tool names for the current turn.
    pub(crate) async fn expand_explicit_resource_references(
        self: &Arc<Self>,
        content: &[ContentBlock],
        tools: &[AnyTool],
        permission: crate::types::permission::PermissionContext,
        signal: crate::types::abort::AbortSignal,
        planning_read_only: bool,
        turn_id: &RuntimeString,
    ) -> (Vec<ContentBlock>, Vec<RuntimeString>) {
        use crate::extensions::resource_references::{
            collect_mcp_tools_for_servers, extract_explicit_resource_references,
            match_plugin_runtime_entry, skills_for_plugin, summarize_skill_line,
            ExplicitResourceKind, AUTO_SURFACE_PLUGIN_TOOLS_MAX,
        };
        use crate::extensions::runtime_snapshot::ExtensionSourceKind;
        use crate::extensions::skills::expand_skill::{
            expand_skill_body, ExpandSkillOptions, SkillBashOpts, SkillBashRunner,
        };
        use crate::extensions::skills::loader::{
            catalog_skill_name, is_model_invocable, resolve_skill_by_name, SkillContext,
        };

        let text = join_runtime_strings(
            &content
                .iter()
                .filter_map(|b| match b {
                    ContentBlock::Text(t) => Some(t.text.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            "\n",
        );
        let host_text = runtime_text_to_at_mention_host(&text);
        let references = extract_explicit_resource_references(&host_text);
        if references.is_empty() {
            return (Vec::new(), Vec::new());
        }

        let extension_snapshot = self.extension_runtime_snapshot();
        let plugin_entries = &extension_snapshot.plugin_runtime.entries;
        let gated_skills = self.gated_skills();
        // An explicit reference owns discovery of that namespace. Optional
        // servers not mentioned by this input remain asynchronous.
        let mut referenced_servers = std::collections::HashSet::new();
        for reference in &references {
            match reference.kind {
                ExplicitResourceKind::Plugin => {
                    if let Some(entry) = match_plugin_runtime_entry(plugin_entries, reference)
                        .filter(|entry| entry.enabled)
                    {
                        referenced_servers
                            .extend(entry.permission_scope.mcp_servers.iter().cloned());
                    }
                }
                ExplicitResourceKind::Skill => {
                    let requested = RuntimeString::from(reference.key());
                    if let Some(skill) =
                        resolve_skill_by_name(&gated_skills, &requested).or_else(|| {
                            reference.path.as_deref().and_then(|path| {
                                gated_skills.iter().find(|skill| skill.path == path)
                            })
                        })
                    {
                        if let Some(namespace) = &skill.plugin_namespace {
                            if let Some(entry) = plugin_entries.iter().find(|entry| {
                                entry.enabled
                                    && (&entry.plugin_namespace == namespace
                                        || &entry.name == namespace)
                            }) {
                                referenced_servers
                                    .extend(entry.permission_scope.mcp_servers.iter().cloned());
                            }
                        }
                    }
                }
                ExplicitResourceKind::Mcp => {
                    referenced_servers.insert(RuntimeString::from(reference.key()));
                }
            }
        }
        if !referenced_servers.is_empty() {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                let notified = self.mcp.clients_changed.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let pending = self.pending_mcp_namespaces().into_iter().any(|namespace| {
                    namespace.pending
                        && referenced_servers.iter().any(|server| {
                            namespace.name
                                == format!("mcp__{}", server.try_to_utf8().unwrap_or_default())
                        })
                });
                if !pending {
                    break;
                }
                tokio::select! {
                    biased;
                    _ = signal.cancelled() => return (Vec::new(), Vec::new()),
                    _ = tokio::time::sleep_until(deadline) => break,
                    _ = &mut notified => {},
                }
            }
        }
        let mut current_tools = tools.to_vec();
        for tool in Self::mcp_tools_from_clients(&self.plugin_mcp_clients_snapshot()) {
            if let Some(existing) = current_tools
                .iter_mut()
                .find(|entry| entry.name() == tool.name())
            {
                *existing = tool;
            } else {
                current_tools.push(tool);
            }
        }
        let tools = current_tools.as_slice();
        let invocable_skills: Vec<_> = gated_skills
            .iter()
            .filter(|s| is_model_invocable(s))
            .cloned()
            .collect();

        let make_run_bash = || -> SkillBashRunner {
            let this = self.clone();
            let permission = permission.clone();
            let signal = signal.clone();
            Arc::new(move |command: String, opts: SkillBashOpts| {
                let this = this.clone();
                let permission = permission.clone();
                let signal = signal.clone();
                Box::pin(async move {
                    let cwd = this.cwd_now();
                    this.run_skill_bash(
                        command,
                        permission,
                        runtime_path_to_skill_shell_host(&cwd),
                        signal,
                        Some(crate::types::tool::RunBashOptions {
                            shell: opts.shell,
                            allow_tools: opts.allow_tools,
                        }),
                        planning_read_only,
                    )
                    .await
                    .map_err(|e| e.to_string())
                })
            })
        };
        let session_vars = vec![(
            "KLAUS_SESSION_ID".to_string(),
            super::runtime_session_id_to_skill_env_host(&self.id),
        )];

        let mut sections: Vec<RuntimeString> = Vec::new();
        let mut surfaced: Vec<RuntimeString> = Vec::new();
        let mut surfaced_seen: std::collections::HashSet<RuntimeString> =
            std::collections::HashSet::new();

        let mut push_surfaced = |names: Vec<RuntimeString>| {
            for name in names {
                if surfaced_seen.insert(name.clone()) {
                    surfaced.push(name);
                }
            }
        };

        for reference in &references {
            match reference.kind {
                ExplicitResourceKind::Plugin => {
                    let Some(entry) = match_plugin_runtime_entry(plugin_entries, reference) else {
                        sections.push(RuntimeString::from(format!(
                            "Referenced plugin `{}` is not installed in this session.",
                            reference.display_label()
                        )));
                        continue;
                    };
                    let display_name = entry
                        .display_name
                        .as_ref()
                        .and_then(|d| d.try_to_utf8().ok())
                        .filter(|d| !d.trim().is_empty())
                        .unwrap_or_else(|| {
                            entry
                                .name
                                .try_to_utf8()
                                .unwrap_or_else(|_| reference.display_label().to_string())
                        });
                    let plugin_id = entry
                        .name
                        .try_to_utf8()
                        .unwrap_or_else(|_| display_name.clone());
                    if !entry.enabled {
                        sections.push(RuntimeString::from(format!(
                            "Referenced plugin `{display_name}` (`{plugin_id}`) is currently disabled in this session."
                        )));
                        continue;
                    }

                    let mut lines = vec![format!(
                        "Capabilities from the referenced `{display_name}` (`{plugin_id}`) plugin:"
                    )];

                    // 1. MCP tools & servers belonging to this plugin.
                    let declared_servers = &entry.permission_scope.mcp_servers;
                    let (matching_tools, deferred_tools) =
                        collect_mcp_tools_for_servers(tools, declared_servers);
                    if !matching_tools.is_empty() {
                        if matching_tools.len() <= AUTO_SURFACE_PLUGIN_TOOLS_MAX {
                            push_surfaced(deferred_tools);
                            let tool_list = matching_tools
                                .iter()
                                .filter_map(|t| t.try_to_utf8().ok())
                                .map(|t| format!("`{t}`"))
                                .collect::<Vec<_>>()
                                .join(", ");
                            lines.push(format!(
                                "- Active MCP tools for this turn (already loaded; call directly without `tool_search`): {tool_list}"
                            ));
                        } else {
                            let active_servers = declared_servers
                                .iter()
                                .filter_map(|s| s.try_to_utf8().ok())
                                .filter(|s| {
                                    let prefix = format!("mcp__{}__", s.trim());
                                    matching_tools.iter().any(|t| {
                                        t.try_to_utf8().is_ok_and(|u| u.starts_with(&prefix))
                                    })
                                })
                                .map(|s| format!("`{s}`"))
                                .collect::<Vec<_>>()
                                .join(", ");
                            lines.push(format!(
                                "- MCP servers from this plugin ({} tools kept deferred to fit context limits): {}. Use `tool_search` (for example `select:mcp__<server>__<tool>` or server keywords) to load only the tools you need.",
                                matching_tools.len(),
                                active_servers
                            ));
                        }
                    } else if !declared_servers.is_empty() {
                        let unavailable = declared_servers
                            .iter()
                            .filter_map(|s| s.try_to_utf8().ok())
                            .map(|s| format!("`{s}`"))
                            .collect::<Vec<_>>()
                            .join(", ");
                        lines.push(format!(
                            "- Declared MCP servers with no active tools in this session: {unavailable}"
                        ));
                    }

                    // 2. Skills contributed by this plugin.
                    let attributed_names: std::collections::HashSet<RuntimeString> =
                        extension_snapshot
                            .skills
                            .iter()
                            .filter(|row| {
                                row.source.kind == ExtensionSourceKind::Plugin
                                    && row.source.id.as_ref() == Some(&entry.name)
                            })
                            .map(|row| row.name.clone())
                            .collect();
                    let plugin_skills =
                        skills_for_plugin(&invocable_skills, entry, &attributed_names);

                    let mut preloaded_body: Option<(String, RuntimeString)> = None;
                    if plugin_skills.len() == 1
                        && plugin_skills[0].context != Some(SkillContext::Fork)
                    {
                        let skill = plugin_skills[0];
                        let qualified = catalog_skill_name(skill)
                            .try_to_utf8()
                            .unwrap_or_else(|_| String::from("skill"));
                        if self.has_invoked_skill_content(&skill.path) {
                            lines.push(format!(
                                "- Skill `{qualified}` is already loaded in this conversation; follow its instructions directly without calling `skill` again."
                            ));
                        } else if let Ok(expanded) = expand_skill_body(
                            skill,
                            &RuntimeString::default(),
                            ExpandSkillOptions {
                                run_bash: Some(make_run_bash()),
                                vars: Some(session_vars.clone()),
                            },
                        )
                        .await
                        {
                            self.record_invoked_skill_content(None, &skill.path, &expanded);
                            self.record_invoked_skill(None, turn_id, &skill.path);
                            lines.push(format!(
                                "- Skill `{qualified}` is preloaded below for this turn; follow its instructions directly without calling the `skill` tool again."
                            ));
                            preloaded_body = Some((qualified, expanded));
                        } else {
                            lines.push(format!(
                                "- Skill from this plugin: {}",
                                summarize_skill_line(skill)
                            ));
                        }
                    } else if !plugin_skills.is_empty() {
                        lines.push(
                            "- Skills from this plugin (load the relevant one with the `skill` tool):"
                                .to_string(),
                        );
                        for skill in &plugin_skills {
                            lines.push(format!("  - {}", summarize_skill_line(skill)));
                        }
                    }

                    let mut card = RuntimeString::from(lines.join("\n"));
                    if let Some((qualified, body)) = preloaded_body {
                        card = card
                            .concat(&RuntimeString::from(format!(
                                "\n\n<preloaded-skill name=\"{qualified}\">\n"
                            )))
                            .concat(&body)
                            .concat(&RuntimeString::from("\n</preloaded-skill>"));
                    }
                    sections.push(card);
                }
                ExplicitResourceKind::Skill => {
                    let requested = RuntimeString::from(reference.key());
                    let matched = resolve_skill_by_name(&gated_skills, &requested).or_else(|| {
                        reference.path.as_deref().and_then(|p| {
                            let target = RuntimeString::from(p);
                            gated_skills.iter().find(|s| s.path == target)
                        })
                    });
                    let Some(skill) = matched else {
                        continue;
                    };
                    if let Some(ns) = &skill.plugin_namespace {
                        if let Some(entry) = plugin_entries
                            .iter()
                            .find(|e| e.enabled && (&e.plugin_namespace == ns || &e.name == ns))
                        {
                            let (matching_tools, deferred_tools) = collect_mcp_tools_for_servers(
                                tools,
                                &entry.permission_scope.mcp_servers,
                            );
                            if !matching_tools.is_empty()
                                && matching_tools.len() <= AUTO_SURFACE_PLUGIN_TOOLS_MAX
                            {
                                push_surfaced(deferred_tools);
                            }
                        }
                    }
                    if skill.context == Some(SkillContext::Fork) {
                        continue;
                    }
                    let qualified = catalog_skill_name(skill)
                        .try_to_utf8()
                        .unwrap_or_else(|_| reference.display_label().to_string());
                    if self.has_invoked_skill_content(&skill.path) {
                        sections.push(RuntimeString::from(format!(
                            "Referenced skill `{qualified}` is already loaded in this conversation; follow its instructions directly without calling `skill` again."
                        )));
                    } else if let Ok(expanded) = expand_skill_body(
                        skill,
                        &RuntimeString::default(),
                        ExpandSkillOptions {
                            run_bash: Some(make_run_bash()),
                            vars: Some(session_vars.clone()),
                        },
                    )
                    .await
                    {
                        self.record_invoked_skill_content(None, &skill.path, &expanded);
                        self.record_invoked_skill(None, turn_id, &skill.path);
                        let block = RuntimeString::from(format!(
                            "Referenced skill `{qualified}` is preloaded below for this turn (do not call the `skill` tool again for `{qualified}`):\n<preloaded-skill name=\"{qualified}\">\n"
                        ))
                        .concat(&expanded)
                        .concat(&RuntimeString::from("\n</preloaded-skill>"));
                        sections.push(block);
                    }
                }
                ExplicitResourceKind::Mcp => {
                    let server_id = RuntimeString::from(reference.key());
                    let (matching_tools, deferred_tools) =
                        collect_mcp_tools_for_servers(tools, std::slice::from_ref(&server_id));
                    let label = reference.display_label();
                    let server_str = reference.key();
                    if matching_tools.is_empty() {
                        sections.push(RuntimeString::from(format!(
                            "Referenced MCP server `{label}` (`{server_str}`) has no active tools in this session."
                        )));
                    } else if matching_tools.len() <= AUTO_SURFACE_PLUGIN_TOOLS_MAX {
                        push_surfaced(deferred_tools);
                        let tool_list = matching_tools
                            .iter()
                            .filter_map(|t| t.try_to_utf8().ok())
                            .map(|t| format!("`{t}`"))
                            .collect::<Vec<_>>()
                            .join(", ");
                        sections.push(RuntimeString::from(format!(
                            "Active tools from referenced MCP server `{label}` (`{server_str}`) for this turn (call directly without `tool_search`): {tool_list}"
                        )));
                    } else {
                        sections.push(RuntimeString::from(format!(
                            "Referenced MCP server `{label}` (`{server_str}`) exposes {} tools via `tool_search`; search with `mcp__{server_str}__` or server keywords to load the specific tools needed.",
                            matching_tools.len()
                        )));
                    }
                }
            }
        }

        let blocks = sections
            .into_iter()
            .map(|text| {
                ContentBlock::Text(TextBlock {
                    text,
                    citations: None,
                    harness_envelope: None,
                    message_id: None,
                    phase: None,
                })
            })
            .collect();
        (blocks, surfaced)
    }

    /// Expand a single file/dir mention into content blocks, or `None` to drop it.
    pub(crate) async fn expand_file_mention(
        &self,
        m: &FileMention,
        ctx: &ToolContext,
        read_tool: Option<&AnyTool>,
    ) -> Option<Vec<ContentBlock>> {
        let read_tool = read_tool?;
        let expanded = if m.path == "~" {
            home_dir().unwrap_or_default()
        } else if let Some(rest) = m.path.strip_prefix("~/") {
            join_path(&home_dir().unwrap_or_default(), rest)
        } else {
            m.path.clone()
        };
        if is_unc_path(&expanded) {
            return None;
        }
        let mut input_map = RuntimeObject::new();
        input_map.insert("path", RuntimeJson::String(expanded.clone().into()));
        if let Some(start) = m.line_start {
            input_map.insert(
                "offset",
                RuntimeJson::Number(crate::runtime_values::RuntimeNumber::from(start)),
            );
            let end = m.line_end.unwrap_or(start);
            input_map.insert(
                "limit",
                RuntimeJson::Number(crate::runtime_values::RuntimeNumber::from(
                    (end.saturating_sub(start) + 1).max(1),
                )),
            );
        }
        let input = Json::Object(input_map);
        let decision = self
            .permission_engine
            .evaluate(read_tool.as_ref(), &input, ctx)
            .await;
        if matches!(
            decision,
            PermissionDecision::Deny { .. } | PermissionDecision::Fatal { .. }
        ) {
            return None;
        }
        let abs_path = resolve_runtime_join(&ctx.cwd, &RuntimeString::from(expanded.clone()));
        let abs = runtime_path_to_file_io_host(&abs_path);
        let meta = tokio::fs::metadata(&abs).await.ok()?;
        if meta.is_dir() {
            let mut rd = tokio::fs::read_dir(&abs).await.ok()?;
            let mut entries: Vec<String> = Vec::new();
            while let Ok(Some(e)) = rd.next_entry().await {
                if let Ok(name) = e.file_name().into_string() {
                    entries.push(name);
                }
            }
            const LIMIT: usize = 1000;
            let shown = entries
                .iter()
                .take(LIMIT)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n");
            let extra = if entries.len() > LIMIT {
                format!("\n… and {} more entries", entries.len() - LIMIT)
            } else {
                String::new()
            };
            return Some(vec![ContentBlock::Text(TextBlock {
                text: format!("Contents of directory @{}:\n{shown}{extra}", m.path).into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })]);
        }
        // A whole-file mention already read unchanged this session is NOT re-injected.
        if m.line_start.is_none() {
            if let Some(seen) = ctx.file_state.get(&abs_path) {
                let stat_mtime = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map(|d| d.as_secs_f64() * 1000.0)
                    .unwrap_or(0.0);
                if seen.content.is_some() && seen.mtime_ms.floor() == stat_mtime.floor() {
                    return Some(Vec::new());
                }
            }
        }
        let result = read_tool.call(input, ctx, None).await.ok()?;
        if result.serializable.is_error.unwrap_or(false) {
            return None;
        }
        let mut body: Vec<ContentBlock> = vec![ContentBlock::Text(TextBlock {
            text: format!("Contents of @{}:", m.raw).into(),
            citations: None,
            harness_envelope: None,
            message_id: None,
            phase: None,
        })];
        for b in result.serializable.model_content {
            body.push(output_to_content(b));
        }
        if let Some(extra) = result.serializable.extra_user_blocks {
            body.extend(extra);
        }
        Some(body)
    }
}

impl Session {
    /// Install or clear a trusted nonblocking adapter at the same boundary that
    /// orders snapshot registry mutation, rollout append, and event publication.
    pub async fn set_ordered_agent_memory_snapshot_decision_sink(
        &self,
        sink: Option<SnapshotDecisionOrderedSink>,
    ) {
        let _gate = self.snapshot.persistence.event_gate.lock().await;
        *self.snapshot.ordered_sink.lock_recover() = sink;
    }

    /// Run one trusted nonblocking adapter action under the snapshot event gate.
    pub async fn with_agent_memory_snapshot_order<R>(&self, action: impl FnOnce() -> R + Send) -> R
    where
        R: Send,
    {
        let _gate = self.snapshot.persistence.event_gate.lock().await;
        action()
    }

    /// Capture one authoritative decision and hand it to a trusted adapter while
    /// the event-order gate remains held.
    pub async fn with_agent_memory_snapshot_decision<R>(
        &self,
        request_id: &RuntimeString,
        action: impl FnOnce(Option<AgentMemorySnapshotDecisionAudit>) -> R + Send,
    ) -> Result<R, AgentMemorySnapshotApplyError>
    where
        R: Send,
    {
        self.await_current_snapshot_owner(request_id).await?;
        let _gate = self.snapshot.persistence.event_gate.lock().await;
        if let Some(error) = self.snapshot_fatal_apply_error() {
            return Err(error);
        }
        Ok(action(self.snapshot.decisions.query(request_id)))
    }

    /// Capture all authoritative decisions under the same ordered boundary.
    pub async fn with_agent_memory_snapshot_decisions<R>(
        &self,
        action: impl FnOnce(Vec<AgentMemorySnapshotDecisionAudit>) -> R + Send,
    ) -> Result<R, AgentMemorySnapshotApplyError>
    where
        R: Send,
    {
        self.await_all_snapshot_owners().await?;
        let _gate = self.snapshot.persistence.event_gate.lock().await;
        if let Some(error) = self.snapshot_fatal_apply_error() {
            return Err(error);
        }
        Ok(action(self.snapshot.decisions.all()))
    }
}
