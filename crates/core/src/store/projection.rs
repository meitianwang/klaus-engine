//! Rollout projection: rebuild the model-visible history (and the rewind
//! checkpoint ledger) from a rollout's raw item stream.

use crate::engine::session::message_uuid;
use crate::runtime_values::RuntimeString;
use crate::schemas::message::{CompactBoundaryMessage, Message};
use crate::schemas::rollout::{CompactedItem, RolloutItem};
use crate::store::history_rewind::{
    drop_last_n_user_turns_with_turns, user_turn_boundaries_with_turns, CheckpointEntry,
};
use std::collections::{HashMap, HashSet};

/// Reconstruct the model-visible message list from a rollout's items, applying
/// compaction records along the way.
///
/// The projection is produced by walking the rollout in order:
/// the raw on-disk history is replayed and
/// compaction is *projected away* so resume reconstructs the COMPACTED view the
/// model last saw — not the full untrimmed transcript.
///
/// Projection rules, applied as items are replayed oldest-to-newest:
///
///  - `message`     → appended to the running projection.
///  - `compacted`   → compaction. Two flavors:
///    • If `replacement_history` is present, it is an exact post-compaction
///    snapshot of the message list; the running projection is *replaced*
///    wholesale by it (the `replacement_history` path). Source-aware snapshots
///    preserve typed question answers that were admitted outside their source.
///    • Otherwise the half-open `replaced_range` `[start, end)` is interpreted
///    as indices into the running projection: those messages are dropped and
///    a single synthetic `compact_boundary` summary message is substituted in
///    their place (drop-and-substitute).
///  - `rollback`    → conversation rewind (`ThreadRolledBack` replay): the
///    last `num_turns` user turns are dropped from the running projection, so a
///    resumed session reconstructs the same truncated history the live rollback
///    produced.
///  - everything else (`session_meta`, `turn_context`, `event`) → ignored; these
///    are metadata/trace records, not model-visible content.
///
/// The function is total and never panics on malformed compaction ranges: an
/// out-of-bounds or inverted range is clamped, so a corrupt record degrades to a
/// best-effort projection rather than a crash.
pub fn project_for_prompt(items: &[RolloutItem]) -> Vec<Message> {
    project_for_prompt_with_initial_history(items, Vec::new())
}

/// Replay a child's own fork context before its local records. Compaction and
/// rollback operate on that entire context, so retired inherited history stays
/// retired across a restart.
pub(crate) fn project_for_prompt_with_initial_history(
    items: &[RolloutItem],
    history: Vec<Message>,
) -> Vec<Message> {
    let has_rollback = items
        .iter()
        .any(|item| matches!(item, RolloutItem::Rollback(_)));
    if has_rollback {
        let mut combined: Vec<RolloutItem> = Vec::with_capacity(history.len() + items.len());
        combined.extend(
            history
                .into_iter()
                .map(|message| RolloutItem::Message { message }),
        );
        combined.extend_from_slice(items);
        let visible_start = crate::store::thread_history::side_task_visible_start_index(&combined);
        let mut retained: Vec<RolloutItem> = Vec::with_capacity(combined.len());
        let mut tracker = crate::store::history_rewind::RolloutTurnBoundaryTracker::new();
        for (raw_index, item) in combined.into_iter().enumerate() {
            if raw_index < visible_start {
                retained.push(item);
                continue;
            }
            if matches!(item, RolloutItem::Rollback(_)) {
                if let Some(cut) = tracker.observe(&item, retained.len()) {
                    retained.truncate(cut);
                }
                continue;
            }
            tracker.observe(&item, retained.len());
            retained.push(item);
        }
        return project_retained_for_prompt(&retained, Vec::new());
    }
    project_retained_for_prompt(items, history)
}

fn project_retained_for_prompt(items: &[RolloutItem], mut history: Vec<Message>) -> Vec<Message> {
    let mut current_turn_id: Option<RuntimeString> = None;
    let mut message_turns: HashMap<RuntimeString, RuntimeString> = HashMap::new();
    for item in items {
        match item {
            RolloutItem::TurnContext { ctx } => {
                current_turn_id = ctx.turn_id.clone().filter(|id| !id.is_empty());
            }
            RolloutItem::Message { message } => {
                if let Some(turn_id) = &current_turn_id {
                    message_turns.insert(message_uuid(message).clone(), turn_id.clone());
                }
                history.push(message.clone());
            }
            RolloutItem::Compacted(compacted) => {
                current_turn_id = None;
                history = apply_compaction(history, compacted);
            }
            RolloutItem::Rollback(rollback) => {
                // Conversation rewind: drop the last N real user turns from the running
                // projection (ThreadRolledBack forward replay).
                history = drop_last_n_user_turns_with_turns(
                    &history,
                    f64::from(rollback.num_turns),
                    &message_turns,
                );
            }
            RolloutItem::SessionMeta { .. }
            | RolloutItem::Event(_)
            | RolloutItem::Checkpoint(_)
            | RolloutItem::UsageLedger(_)
            | RolloutItem::SubagentLifecycle(_)
            | RolloutItem::BackgroundProcessLifecycle(_) => {
                // Metadata / trace records are not part of the model-visible projection.
                // (`checkpoint` is the rewind file-ledger; reconstruct it with
                // `project_checkpoint_entries` / `project_checkpoints`.)
            }
        }
    }

    crate::goal::retained_context::preserve_instructions(
        history,
        &crate::goal::retained_context::instructions_from_rollout(items),
    )
}

/// Reconstruct the turn-anchored working-tree checkpoint ledger from a rollout.
///
/// New rollouts write `turnId` directly on each `checkpoint` record. Historical
/// rollouts without `turnId` are reconciled on read:
/// - a legacy `checkpoint` immediately preceding a `turn_context` (the normal
///   pre-turn capture order) binds to that turn's `turn_id`;
/// - a legacy `checkpoint` immediately following a fresh `turn_context` before
///   any assistant/tool output of that turn (the pending-resume order) binds to
///   that turn's `turn_id`;
/// - `rollback` records drop checkpoints belonging to the exact dropped real
///   user turns, keeping mid-turn steers, question answers, additional context,
///   and continuation turns from shifting snapshot alignment onto earlier kept
///   turns.
pub fn project_checkpoint_entries(items: &[RolloutItem]) -> Vec<CheckpointEntry> {
    replay_checkpoint_entries(items)
}

pub(super) fn replay_checkpoint_entries<'a>(
    items: impl IntoIterator<Item = &'a RolloutItem>,
) -> Vec<CheckpointEntry> {
    let mut entries: Vec<CheckpointEntry> = Vec::new();
    let mut pending_unanchored_idx: Option<usize> = None;
    let mut current_turn_id: Option<String> = None;
    let mut current_turn_has_checkpoint = false;
    let mut current_turn_has_output = false;
    let mut saw_any_message_or_context = false;
    let mut history: Vec<Message> = Vec::new();
    let mut message_turns: HashMap<RuntimeString, RuntimeString> = HashMap::new();
    let mut observed_turn_ids: HashSet<String> = HashSet::new();
    let mut real_turn_ids: HashSet<String> = HashSet::new();

    for item in items {
        match item {
            RolloutItem::Checkpoint(checkpoint) => {
                let hash = checkpoint
                    .hash
                    .as_ref()
                    .and_then(|hash| hash.try_to_utf8().ok());
                let explicit_turn_id = checkpoint
                    .turn_id
                    .as_ref()
                    .and_then(|id| id.try_to_utf8().ok())
                    .filter(|id| !id.is_empty());
                if let Some(turn_id) = explicit_turn_id {
                    pending_unanchored_idx = None;
                    if current_turn_id.as_deref() == Some(turn_id.as_str()) {
                        current_turn_has_checkpoint = true;
                    }
                    entries.push(CheckpointEntry {
                        turn_id: Some(turn_id),
                        hash,
                    });
                } else if let Some(turn_id) = current_turn_id
                    .as_ref()
                    .filter(|_| !current_turn_has_checkpoint && !current_turn_has_output)
                {
                    // Legacy pending-resume order: `TurnContext` preceded `Checkpoint`
                    // before any model output for the same turn.
                    pending_unanchored_idx = None;
                    current_turn_has_checkpoint = true;
                    entries.push(CheckpointEntry {
                        turn_id: Some(turn_id.clone()),
                        hash,
                    });
                } else {
                    entries.push(CheckpointEntry {
                        turn_id: None,
                        hash,
                    });
                    pending_unanchored_idx = Some(entries.len() - 1);
                }
            }
            RolloutItem::TurnContext { ctx } => {
                saw_any_message_or_context = true;
                let turn_id = ctx
                    .turn_id
                    .as_ref()
                    .and_then(|id| id.try_to_utf8().ok())
                    .filter(|id| !id.is_empty());
                current_turn_id = turn_id.clone();
                current_turn_has_checkpoint = false;
                current_turn_has_output = false;
                if let Some(turn_id) = turn_id {
                    observed_turn_ids.insert(turn_id.clone());
                    if let Some(idx) = pending_unanchored_idx.take() {
                        entries[idx].turn_id = Some(turn_id);
                        current_turn_has_checkpoint = true;
                    } else if entries
                        .iter()
                        .any(|entry| entry.turn_id.as_deref() == Some(turn_id.as_str()))
                    {
                        current_turn_has_checkpoint = true;
                    }
                } else {
                    pending_unanchored_idx = None;
                }
            }
            RolloutItem::Message { message } => {
                saw_any_message_or_context = true;
                pending_unanchored_idx = None;
                if matches!(message, Message::Assistant(_) | Message::ToolResult(_)) {
                    current_turn_has_output = true;
                }
                if let Some(turn_id) = &current_turn_id {
                    message_turns.insert(
                        message_uuid(message).clone(),
                        RuntimeString::from(turn_id.as_str()),
                    );
                }
                history.push(message.clone());
            }
            RolloutItem::Compacted(_) => {
                saw_any_message_or_context = true;
                pending_unanchored_idx = None;
                current_turn_id = None;
                current_turn_has_checkpoint = false;
                current_turn_has_output = false;
            }
            RolloutItem::Rollback(rollback) => {
                pending_unanchored_idx = None;
                let n = rollback.num_turns as usize;
                if !saw_any_message_or_context {
                    // Pure checkpoint-only stream (unit fixtures without messages).
                    let kept = entries.len().saturating_sub(n);
                    entries.truncate(kept);
                } else {
                    let boundaries = user_turn_boundaries_with_turns(&history, &message_turns);
                    let drop_count = n.min(boundaries.len());
                    if drop_count > 0 {
                        let cut_boundary_idx = boundaries.len() - drop_count;
                        let mut dropped_turn_ids: HashSet<String> = HashSet::new();
                        let mut dropped_unanchored = 0usize;
                        for boundary in &boundaries[cut_boundary_idx..] {
                            if let Some(tid) = boundary
                                .turn_id
                                .as_ref()
                                .and_then(|id| id.try_to_utf8().ok())
                                .filter(|id| !id.is_empty())
                            {
                                dropped_turn_ids.insert(tid);
                            } else {
                                dropped_unanchored += 1;
                            }
                        }
                        history.truncate(boundaries[cut_boundary_idx].message_index);
                        if !dropped_turn_ids.is_empty() {
                            entries.retain(|entry| {
                                entry
                                    .turn_id
                                    .as_deref()
                                    .is_none_or(|tid| !dropped_turn_ids.contains(tid))
                            });
                        }
                        while dropped_unanchored > 0 {
                            if let Some(pos) =
                                entries.iter().rposition(|entry| entry.turn_id.is_none())
                            {
                                entries.remove(pos);
                                dropped_unanchored -= 1;
                            } else {
                                break;
                            }
                        }
                    } else if boundaries.is_empty()
                        && entries.iter().all(|entry| entry.turn_id.is_none())
                    {
                        let kept = entries.len().saturating_sub(n);
                        entries.truncate(kept);
                    }
                    current_turn_id = None;
                    current_turn_has_checkpoint = false;
                    current_turn_has_output = false;
                }
            }
            _ => {}
        }
    }
    if saw_any_message_or_context && !observed_turn_ids.is_empty() {
        for boundary in user_turn_boundaries_with_turns(&history, &message_turns) {
            if let Some(tid) = boundary
                .turn_id
                .and_then(|id| id.try_to_utf8().ok())
                .filter(|id| !id.is_empty())
            {
                real_turn_ids.insert(tid);
            }
        }
        entries.retain(|entry| {
            entry
                .turn_id
                .as_deref()
                .is_none_or(|tid| !observed_turn_ids.contains(tid) || real_turn_ids.contains(tid))
        });
    }
    entries
}

/// Reconstruct the per-user-turn working-tree checkpoint hashes from a rollout.
pub fn project_checkpoints(items: &[RolloutItem]) -> Vec<Option<String>> {
    project_checkpoint_entries(items)
        .into_iter()
        .map(|entry| entry.hash)
        .collect()
}

/// Reconstruct the complete surviving real user-turn boundaries from a rollout
/// sequence, keeping turns across prompt compactions and folding rollbacks.
pub fn project_user_turn_boundaries(
    items: &[RolloutItem],
) -> Vec<crate::store::history_rewind::UserTurnBoundary> {
    replay_user_turn_boundaries(
        items,
        crate::store::thread_history::side_task_visible_start_index(items),
    )
}

pub(super) fn replay_user_turn_boundaries<'a>(
    items: impl IntoIterator<Item = &'a RolloutItem>,
    visible_start: usize,
) -> Vec<crate::store::history_rewind::UserTurnBoundary> {
    let mut tracker = crate::store::history_rewind::RolloutTurnBoundaryTracker::new();
    let mut retained_len = 0usize;
    for (raw_index, item) in items.into_iter().enumerate() {
        if raw_index < visible_start {
            retained_len += 1;
            continue;
        }
        if matches!(item, RolloutItem::Rollback(_)) {
            if let Some(cut) = tracker.observe(item, retained_len) {
                retained_len = cut;
            }
            continue;
        }
        tracker.observe(item, retained_len);
        retained_len += 1;
    }
    tracker.into_user_turn_boundaries()
}

/// Rebuild the per-message tool-result budget replacement records from a
/// rollout. Each `tool_result_budget` event carries this turn's fresh records;
/// later records for the same id win (a re-persist can only refine, never
/// contradict, an earlier body). Records whose turn a rollback dropped stay in
/// the set: their tool_use ids no longer appear in the projected history, so a
/// re-apply lookup cannot find them — harmless, exactly like a stale entry.
pub fn project_tool_result_budget_records(
    items: &[RolloutItem],
) -> Vec<(
    crate::runtime_values::RuntimeString,
    crate::runtime_values::RuntimeString,
)> {
    use std::collections::BTreeMap;
    let mut records: BTreeMap<
        crate::runtime_values::RuntimeString,
        crate::runtime_values::RuntimeString,
    > = BTreeMap::new();
    for item in items {
        let RolloutItem::Event(event) = item else {
            continue;
        };
        if event.event != "tool_result_budget" {
            continue;
        }
        let Some(crate::runtime_values::RuntimeJson::Object(payload)) = &event.payload else {
            continue;
        };
        let Some(crate::runtime_values::RuntimeJson::Array(entries)) = payload.get("records")
        else {
            continue;
        };
        for entry in entries {
            let crate::runtime_values::RuntimeJson::Array(pair) = entry else {
                continue;
            };
            if pair.len() != 2 {
                continue;
            }
            let (
                crate::runtime_values::RuntimeJson::String(id),
                crate::runtime_values::RuntimeJson::String(body),
            ) = (&pair[0], &pair[1])
            else {
                continue;
            };
            records.insert(id.clone(), body.clone());
        }
    }
    records.into_iter().collect()
}

/// Apply a single compaction record to the running projection.
///
/// Source-aware snapshots keep typed answers not covered by the summarized source.
/// Legacy exact snapshots (`replacement_history`) win; otherwise the `replaced_range` is
/// dropped and the summary is substituted as a `compact_boundary` message at the
/// range's start position. Indices are clamped so a malformed range can never
/// panic or splice outside the array.
fn apply_compaction(history: Vec<Message>, item: &CompactedItem) -> Vec<Message> {
    if let Some(replacement) = &item.replacement_history {
        return match &item.source_message_ids {
            Some(source) => {
                preserve_uncompacted_question_answers(replacement.clone(), &history, source)
            }
            None => replacement.clone(),
        };
    }

    let (raw_start, raw_end) = item.replaced_range;
    let start = clamp_index(raw_start, 0, history.len());
    let end = clamp_index(raw_end, start, history.len());

    let summary_message = Message::CompactBoundary(CompactBoundaryMessage {
        native_compaction: None,
        uuid: compaction_uuid(item),
        summary: item.summary.clone(),
    });

    let mut next: Vec<Message> = history[..start].to_vec();
    next.push(summary_message);
    next.extend_from_slice(&history[end..]);
    next
}

/// Keep only typed answers that were not part of the compacted source. An answer
/// can be enqueued durably before it reaches live history, so both live history
/// replacement and rollout projection must apply this same UUID watermark.
pub(crate) fn preserve_uncompacted_question_answers(
    mut replacement: Vec<Message>,
    previous: &[Message],
    source_message_ids: &[RuntimeString],
) -> Vec<Message> {
    let source: HashSet<_> = source_message_ids.iter().collect();
    let mut retained: HashSet<_> = replacement
        .iter()
        .map(|message| match message {
            Message::User(message) => message.uuid.clone(),
            Message::Assistant(message) => message.uuid.clone(),
            Message::ToolResult(message) => message.uuid.clone(),
            Message::System(message) => message.uuid.clone(),
            Message::CompactBoundary(message) => message.uuid.clone(),
        })
        .collect();
    for message in previous {
        if let Message::User(user) = message {
            if user.question_answer.is_some()
                && !source.contains(&user.uuid)
                && retained.insert(user.uuid.clone())
            {
                replacement.push(message.clone());
            }
        }
    }
    replacement
}

/// Derive a stable synthetic uuid for the substituted summary message. Resume is
/// deterministic, so the same compaction record always projects to the same
/// boundary message id (handy for diffing / idempotent re-projection). The RAW
/// (unclamped) range is used, so the id reflects the record as written.
fn compaction_uuid(item: &CompactedItem) -> crate::runtime_values::RuntimeString {
    let (start, end) = item.replaced_range;
    format!("compact-{start}-{end}").into()
}

/// Clamp a stored range endpoint into `[lo, hi]`. The persisted value is
/// already integral and non-negative (the schema enforces it); clamping keeps a
/// malformed range from splicing outside the projection.
fn clamp_index(value: u64, lo: usize, hi: usize) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX).clamp(lo, hi)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::RuntimeString;
    use crate::schemas::content::{ContentBlock, TextBlock};
    use crate::schemas::message::{AssistantMessage, UserMessage};
    use crate::schemas::rollout::{CheckpointItem, EventItem, RollbackItem};

    fn cp(hash: Option<&str>) -> RolloutItem {
        RolloutItem::Checkpoint(CheckpointItem {
            hash: hash.map(RuntimeString::from),
            turn_id: None,
        })
    }

    fn rb(num_turns: u32) -> RolloutItem {
        RolloutItem::Rollback(RollbackItem { num_turns })
    }

    fn user(id: &str) -> Message {
        Message::User(UserMessage {
            question_answer: None,
            uuid: id.into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: "x".into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            is_meta: None,
        })
    }

    fn asst(id: &str) -> Message {
        Message::Assistant(AssistantMessage {
            uuid: id.into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: "x".into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            model: "m".into(),
            usage: None,
        })
    }

    fn item(message: Message) -> RolloutItem {
        RolloutItem::Message { message }
    }

    fn msg() -> RolloutItem {
        item(user("u"))
    }

    /// The uuid of any message variant.
    fn uuid(m: &Message) -> &crate::runtime_values::RuntimeString {
        match m {
            Message::User(x) => &x.uuid,
            Message::Assistant(x) => &x.uuid,
            Message::ToolResult(x) => &x.uuid,
            Message::System(x) => &x.uuid,
            Message::CompactBoundary(x) => &x.uuid,
        }
    }

    fn uuids(msgs: &[Message]) -> Vec<crate::runtime_values::RuntimeString> {
        msgs.iter().map(|m| uuid(m).clone()).collect()
    }

    // project_checkpoints (rewind ledger reconstruction)

    #[test]
    fn replays_checkpoint_items_in_order_ignoring_non_checkpoint_records() {
        assert_eq!(
            project_checkpoints(&[cp(Some("a")), msg(), cp(Some("b")), msg(), cp(None)]),
            vec![Some("a".to_string()), Some("b".to_string()), None]
        );
    }

    #[test]
    fn truncates_the_last_n_entries_on_a_rollback_in_lockstep_with_its_turns() {
        // Three checkpoints, then a rollback of 2 → only the first survives.
        assert_eq!(
            project_checkpoints(&[cp(Some("a")), cp(Some("b")), cp(Some("c")), rb(2)]),
            vec![Some("a".to_string())]
        );
    }

    #[test]
    fn clamps_an_over_large_rollback_to_empty_never_negative_length() {
        assert_eq!(
            project_checkpoints(&[cp(Some("a")), rb(5)]),
            Vec::<Option<String>>::new()
        );
    }

    #[test]
    fn returns_an_empty_ledger_for_a_rollout_that_never_checkpointed() {
        assert_eq!(
            project_checkpoints(&[msg(), msg()]),
            Vec::<Option<String>>::new()
        );
    }

    // project_for_prompt (model-visible history reconstruction)

    #[test]
    fn projects_messages_and_ignores_metadata_records() {
        let items = vec![
            RolloutItem::Event(EventItem {
                event: "turn_started".into(),
                turn_id: None,
                payload: None,
            }),
            item(user("u1")),
            cp(Some("h")),
            item(user("u2")),
        ];
        assert_eq!(
            uuids(&project_for_prompt(&items)),
            vec![RuntimeString::from("u1"), RuntimeString::from("u2")]
        );
    }

    #[test]
    fn compaction_substitutes_a_boundary_summary_for_the_replaced_range() {
        let items = vec![
            item(user("u1")),
            item(user("u2")),
            item(user("u3")),
            RolloutItem::Compacted(CompactedItem {
                approval_parent_history: None,
                summary: "s".into(),
                replaced_range: (0, 2),
                source_message_ids: None,
                replacement_history: None,
            }),
        ];
        let projected = project_for_prompt(&items);
        assert_eq!(
            uuids(&projected),
            vec![
                RuntimeString::from("compact-0-2"),
                RuntimeString::from("u3")
            ]
        );
        let Message::CompactBoundary(boundary) = &projected[0] else {
            panic!("expected a compact_boundary message");
        };
        assert_eq!(boundary.summary, "s");
    }

    #[test]
    fn replacement_history_snapshot_wins_over_the_range() {
        let items = vec![
            item(user("u1")),
            item(user("u2")),
            RolloutItem::Compacted(CompactedItem {
                approval_parent_history: None,
                summary: "s".into(),
                replaced_range: (0, 1),
                source_message_ids: None,
                replacement_history: Some(vec![user("r1")]),
            }),
        ];
        assert_eq!(
            uuids(&project_for_prompt(&items)),
            vec![RuntimeString::from("r1")]
        );
    }

    #[test]
    fn malformed_compaction_ranges_are_clamped_not_fatal() {
        // An out-of-bounds range degrades to a best-effort projection: nothing is
        // dropped, the boundary is appended, and its uuid keeps the RAW range.
        let items = vec![
            item(user("u1")),
            item(user("u2")),
            RolloutItem::Compacted(CompactedItem {
                approval_parent_history: None,
                summary: "s".into(),
                replaced_range: (5, 99),
                source_message_ids: None,
                replacement_history: None,
            }),
        ];
        assert_eq!(
            uuids(&project_for_prompt(&items)),
            vec![
                RuntimeString::from("u1"),
                RuntimeString::from("u2"),
                RuntimeString::from("compact-5-99"),
            ]
        );
    }

    #[test]
    fn rollback_drops_the_last_user_turns_on_replay() {
        let items = vec![
            item(user("u1")),
            item(asst("a1")),
            item(user("u2")),
            item(asst("a2")),
            rb(1),
        ];
        assert_eq!(
            uuids(&project_for_prompt(&items)),
            vec![RuntimeString::from("u1"), RuntimeString::from("a1")]
        );
    }

    #[test]
    fn checkpoint_entries_anchor_by_turn_id_and_self_heal_legacy_rollouts() {
        use crate::engine::questions::QuestionAnswer;
        use crate::schemas::content::{ContentBlock, TextBlock};
        use crate::schemas::message::UserMessage;
        use crate::schemas::rollout::{CheckpointItem, TurnContextSnapshot};
        use crate::store::history_rewind::LEGACY_STEER_HISTORY_MARKER;
        use crate::types::permission::ExternalPermissionMode;

        let text_block = |text: &str| {
            ContentBlock::Text(TextBlock {
                text: text.into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })
        };
        let turn_ctx = |id: &str| RolloutItem::TurnContext {
            ctx: TurnContextSnapshot {
                cwd: "/tmp".into(),
                model: "m".into(),
                permission_mode: ExternalPermissionMode::Default,
                turn_id: Some(id.into()),
                started_at_ms: None,
                approval_policy: None,
                sandbox_mode: None,
                approvals_reviewer: None,
                network_allowed: None,
                writable_roots: None,
            },
        };
        let cp = |turn_id: Option<&str>, hash: &str| {
            RolloutItem::Checkpoint(CheckpointItem {
                hash: Some(hash.into()),
                turn_id: turn_id.map(RuntimeString::from),
            })
        };
        let steer = |id: &str| {
            item(Message::User(UserMessage {
                uuid: id.into(),
                content: vec![
                    text_block(LEGACY_STEER_HISTORY_MARKER),
                    text_block("steer body"),
                ],
                is_meta: None,
                question_answer: None,
            }))
        };
        let qa = |id: &str| {
            item(Message::User(UserMessage {
                uuid: id.into(),
                content: vec![text_block("answer")],
                is_meta: None,
                question_answer: Some(Box::new(QuestionAnswer {
                    request_id: "r1".into(),
                    turn_id: "t2".into(),
                    tool_call_id: "tc1".into(),
                    client_response_id: "resp1".into(),
                    questions: Vec::new(),
                    answers: crate::runtime_values::RuntimeMap::new(),
                    answered_by: None,
                })),
            }))
        };

        // Legacy rollout without turnId on CheckpointItem: turn 1 and turn 2 each
        // have a pre-turn checkpoint, turn 2 also has mid-turn question_answer
        // and steer, and a rollback(1) drops turn 2 completely while keeping turn 1.
        let legacy_items = vec![
            cp(None, "c1"),
            turn_ctx("t1"),
            item(user("u1")),
            item(asst("a1")),
            cp(None, "c2"),
            turn_ctx("t2"),
            item(user("u2")),
            item(asst("a2a")),
            qa("qa2"),
            steer("s2"),
            item(asst("a2b")),
        ];
        let healed = project_checkpoint_entries(&legacy_items);
        assert_eq!(
            healed,
            vec![
                CheckpointEntry {
                    turn_id: Some("t1".to_string()),
                    hash: Some("c1".to_string()),
                },
                CheckpointEntry {
                    turn_id: Some("t2".to_string()),
                    hash: Some("c2".to_string()),
                },
            ]
        );

        let mut with_rollback = legacy_items;
        with_rollback.push(rb(1));
        assert_eq!(
            uuids(&project_for_prompt(&with_rollback)),
            vec![RuntimeString::from("u1"), RuntimeString::from("a1")]
        );
        assert_eq!(
            project_checkpoint_entries(&with_rollback),
            vec![CheckpointEntry {
                turn_id: Some("t1".to_string()),
                hash: Some("c1".to_string()),
            }]
        );

        // Modern rollout with explicit turnId and a continuation turn (no real user
        // turn) that erroneously had a legacy checkpoint does not steal turn 1's slot.
        let modern_items = vec![
            cp(Some("t1"), "h1"),
            turn_ctx("t1"),
            item(user("u1")),
            item(asst("a1")),
            cp(None, "orphan-cont"),
            turn_ctx("t-cont"),
            item(asst("a-cont")),
            cp(Some("t2"), "h2"),
            turn_ctx("t2"),
            item(user("u2")),
            item(asst("a2")),
        ];
        let entries = project_checkpoint_entries(&modern_items);
        assert!(entries.contains(&CheckpointEntry {
            turn_id: Some("t1".to_string()),
            hash: Some("h1".to_string()),
        }));
        assert!(entries.contains(&CheckpointEntry {
            turn_id: Some("t2".to_string()),
            hash: Some("h2".to_string()),
        }));
        assert!(
            !entries
                .iter()
                .any(|e| e.turn_id.as_deref() == Some("t-cont")),
            "continuation turn without a real user opener must not own an anchored checkpoint"
        );
    }
}
