//! Conversation rollback math — the `drop_last_n_user_turns` history mechanic.
//! Rewinding is measured in USER TURNS,
//! not raw messages: one "turn" is a user message plus everything the assistant
//! produced in response to it, up to (but not including) the next user message.
//!
//! Cutting the history at a user-message boundary is what makes this safe: the span
//! immediately before a user message is always a COMPLETE assistant/tool exchange, so
//! the truncated prefix never ends on a dangling tool_use without its tool_result (nor
//! the reverse). No boundary repair is needed.
//!
//! This is the conversation half of the checkpoint feature only; the filesystem is a
//! separate concern (on-disk edits are left to the client).
//!
//! It lives in the store layer (alongside `projectForPrompt`) so both the live
//! rollback path (`Session.rollback`) and the resume projection can share ONE
//! implementation — the live truncation and the replayed `rollback` marker must agree
//! exactly, and a single source of truth is what guarantees that.

use crate::engine::session::{Input, UserContentPart};
use crate::runtime_values::{runtime_json, RuntimeJson, RuntimeString};
use crate::schemas::content::{ContentBlock, HarnessEnvelope};
use crate::schemas::message::{Message, SystemMessage, SystemSubtype, UserMessage};
use crate::schemas::rollout::RolloutItem;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Historical leading text marker written on steered user messages before
/// versioned `inputPresentation` metadata existed.
pub const LEGACY_STEER_HISTORY_MARKER: &str = "<!-- klaus-steered-message -->";

/// One entry in the per-real-turn working-tree checkpoint ledger.
///
/// Anchoring by `turn_id` ties a pre-turn filesystem snapshot to the exact real
/// turn whose opening user message it precedes, so mid-turn steers, question
/// answers, additional context, or continuation turns cannot shift snapshot
/// indexing onto an earlier kept turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointEntry {
    pub turn_id: Option<String>,
    pub hash: Option<String>,
}

/// Versioned attribution recorded inside a `user_display` system record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputPresentationKind {
    Turn,
    Steer,
}

/// One real user-turn boundary in a message stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserTurnBoundary {
    /// Index into the message slice where this real user turn begins.
    pub message_index: usize,
    /// UUID of the opening `Message::User`.
    pub user_uuid: RuntimeString,
    /// Authoritative `turn_id` from `TurnIndex` / `TurnContext`, when known.
    pub turn_id: Option<RuntimeString>,
}

/// Lookup abstraction so callers holding either a `HashMap` or a `BTreeMap`
/// (or no turn map at all) can share the same real-turn boundary math.
pub trait MessageTurnLookup {
    fn turn_id_for(&self, uuid: &RuntimeString) -> Option<&RuntimeString>;
}

impl MessageTurnLookup for HashMap<RuntimeString, RuntimeString> {
    fn turn_id_for(&self, uuid: &RuntimeString) -> Option<&RuntimeString> {
        self.get(uuid)
    }
}

impl MessageTurnLookup for BTreeMap<RuntimeString, RuntimeString> {
    fn turn_id_for(&self, uuid: &RuntimeString) -> Option<&RuntimeString> {
        self.get(uuid)
    }
}

struct EmptyTurnLookup;

impl MessageTurnLookup for EmptyTurnLookup {
    fn turn_id_for(&self, _uuid: &RuntimeString) -> Option<&RuntimeString> {
        None
    }
}

/// Whether `user` contains only harness-injected additional context (`SystemReminder`
/// text blocks). Empty user content is NOT treated as additional-context-only so
/// synthetic/legacy empty user turns remain valid boundaries.
pub fn is_additional_context_only_user_message(user: &UserMessage) -> bool {
    !user.content.is_empty()
        && user.content.iter().all(|block| {
            matches!(
                block,
                ContentBlock::Text(text)
                    if text.harness_envelope == Some(HarnessEnvelope::SystemReminder)
            )
        })
}

/// Whether `user` carries the legacy leading steer marker shape (`[marker, body, ...]`).
pub fn has_legacy_steer_marker(user: &UserMessage) -> bool {
    user.content.len() > 1
        && matches!(
            user.content.first(),
            Some(ContentBlock::Text(text)) if text.text == LEGACY_STEER_HISTORY_MARKER
        )
}

/// Extract `(message_uuid, has_input_presentation, kind)` from a `user_display`
/// system message. When `has_input_presentation` is `true`, versioned metadata
/// owns steer attribution (even if the authored text literally starts with the
/// historical marker).
pub fn parse_user_display_presentation(
    system: &SystemMessage,
) -> Option<(RuntimeString, bool, Option<InputPresentationKind>)> {
    if system.subtype != SystemSubtype::UserDisplay {
        return None;
    }
    let parsed = runtime_json::parse(&system.text).ok()?;
    let RuntimeJson::Object(obj) = &parsed else {
        return None;
    };
    let message_uuid = match obj.get("messageUuid") {
        Some(RuntimeJson::String(id)) if !id.is_empty() => id.clone(),
        _ => return None,
    };
    let local_render = match obj.get("localRender") {
        Some(RuntimeJson::Object(render)) => render,
        _ => return Some((message_uuid, false, None)),
    };
    let Some(presentation) = local_render.get("inputPresentation") else {
        return Some((message_uuid, false, None));
    };
    let kind = match presentation {
        RuntimeJson::Object(pres) => {
            let version_ok = match pres.get("version") {
                Some(RuntimeJson::Number(n)) => n.as_f64() == 1.0,
                _ => false,
            };
            if version_ok {
                match pres.get("kind") {
                    Some(RuntimeJson::String(k)) if k == "turn" => {
                        Some(InputPresentationKind::Turn)
                    }
                    Some(RuntimeJson::String(k)) if k == "steer" => {
                        Some(InputPresentationKind::Steer)
                    }
                    _ => None,
                }
            } else {
                None
            }
        }
        _ => None,
    };
    Some((message_uuid, true, kind))
}

/// Whether a `UserMessage` is intrinsically disqualified from opening a real user
/// turn, based on message fields and optional `user_display` attribution.
///
/// Excludes:
/// - `is_meta == Some(true)` (engine nudges, continuations, passive injections),
/// - `question_answer.is_some()` (mid-turn answers to user questions),
/// - additional-context-only (`SystemReminder`) messages,
/// - steered user rows (`inputPresentation.kind == "steer"` or legacy marker).
pub fn is_real_user_turn_candidate(
    user: &UserMessage,
    display_presentation: Option<(bool, Option<InputPresentationKind>)>,
) -> bool {
    if user.is_meta == Some(true)
        || user.question_answer.is_some()
        || is_additional_context_only_user_message(user)
    {
        return false;
    }
    let steered = match display_presentation {
        Some((true, kind)) => kind == Some(InputPresentationKind::Steer),
        _ => has_legacy_steer_marker(user),
    };
    !steered
}

/// Whether a turn's submitted `Input` actually starts a new real user turn
/// (and therefore owns a pre-turn working-tree checkpoint).
///
/// Empty continuations (`Input::Parts([])`), `meta_input` turns, and
/// additional-context-only (`SystemReminder`) turns do NOT start a real user turn.
pub fn input_starts_real_user_turn(input: &Input, meta_input: bool) -> bool {
    if meta_input {
        return false;
    }
    match input {
        Input::Text(_) => true,
        Input::Parts(parts) => {
            !parts.is_empty()
                && !parts.iter().all(|part| {
                    matches!(
                        part,
                        UserContentPart::Text {
                            harness_envelope: Some(HarnessEnvelope::SystemReminder),
                            ..
                        }
                    )
                })
        }
    }
}

/// Compute the real user-turn boundaries in `messages` using an optional
/// `message_uuid -> turn_id` map.
///
/// In addition to [`is_real_user_turn_candidate`], when `turn_id` is known:
/// - At most ONE opening user message is counted per `turn_id` (so multiple
///   mid-turn steers or batched queued items under one turn never inflate turn count).
/// - A user message arriving after an `Assistant` or `ToolResult` message in the
///   same `turn_id` is a mid-turn injection, never a turn opener.
pub fn user_turn_boundaries_with_turns(
    messages: &[Message],
    turns: &impl MessageTurnLookup,
) -> Vec<UserTurnBoundary> {
    let mut display_presentations: HashMap<RuntimeString, (bool, Option<InputPresentationKind>)> =
        HashMap::new();
    for msg in messages {
        if let Message::System(system) = msg {
            if let Some((uuid, has_pres, kind)) = parse_user_display_presentation(system) {
                display_presentations.insert(uuid, (has_pres, kind));
            }
        }
    }

    let mut boundaries: Vec<UserTurnBoundary> = Vec::new();
    let mut seen_turn_ids: HashSet<&RuntimeString> = HashSet::new();
    let mut turns_with_output: HashSet<&RuntimeString> = HashSet::new();

    for (i, m) in messages.iter().enumerate() {
        match m {
            Message::Assistant(a) => {
                if let Some(tid) = turns.turn_id_for(&a.uuid) {
                    if !tid.is_empty() {
                        turns_with_output.insert(tid);
                    }
                }
            }
            Message::ToolResult(r) => {
                if let Some(tid) = turns.turn_id_for(&r.uuid) {
                    if !tid.is_empty() {
                        turns_with_output.insert(tid);
                    }
                }
            }
            Message::User(u) => {
                let presentation = display_presentations.get(&u.uuid).copied();
                if !is_real_user_turn_candidate(u, presentation) {
                    continue;
                }
                let turn_id = turns.turn_id_for(&u.uuid).filter(|id| !id.is_empty());
                if let Some(tid) = turn_id {
                    if turns_with_output.contains(tid) || !seen_turn_ids.insert(tid) {
                        continue;
                    }
                }
                boundaries.push(UserTurnBoundary {
                    message_index: i,
                    user_uuid: u.uuid.clone(),
                    turn_id: turn_id.cloned(),
                });
            }
            _ => {}
        }
    }
    boundaries
}

/// Compute real user-turn boundaries when no external `TurnIndex` is available.
pub fn user_turn_boundaries(messages: &[Message]) -> Vec<UserTurnBoundary> {
    user_turn_boundaries_with_turns(messages, &EmptyTurnLookup)
}

/// How many real user turns the history currently holds — the ceiling for a rollback.
pub fn count_user_turns(messages: &[Message]) -> usize {
    user_turn_boundaries(messages).len()
}

/// Turn-index-aware [`count_user_turns`].
pub fn count_user_turns_with_turns(messages: &[Message], turns: &impl MessageTurnLookup) -> usize {
    user_turn_boundaries_with_turns(messages, turns).len()
}

/// Return only the last `count` genuine user turns, dropping any prefix before
/// the first retained real user message. Every assistant, tool-result,
/// mid-turn steer, question answer, and meta-user message after that boundary
/// is retained.
pub fn take_last_n_user_turns(messages: &[Message], count: usize) -> Vec<Message> {
    take_last_n_user_turns_with_turns(messages, count, &EmptyTurnLookup)
}

/// Turn-index-aware [`take_last_n_user_turns`].
pub fn take_last_n_user_turns_with_turns(
    messages: &[Message],
    count: usize,
    turns: &impl MessageTurnLookup,
) -> Vec<Message> {
    if count == 0 {
        return Vec::new();
    }
    let boundaries = user_turn_boundaries_with_turns(messages, turns);
    let Some(start) = boundaries
        .get(boundaries.len().saturating_sub(count))
        .map(|b| b.message_index)
    else {
        return Vec::new();
    };
    messages[start..].to_vec()
}

/// Return `messages` with its last `num_turns` real user turns removed.
///
/// - `num_turns <= 0` or no real user turns present → an unchanged copy.
/// - `num_turns >=` the number of real user turns → drop from the first real user turn on,
///   keeping only the pre-first-turn prefix (the first-instruction-turn
///   floor — e.g. a leading `compact_boundary` summary stays as context).
/// - otherwise → cut just before the Nth-from-last real user turn.
///
/// Always returns a fresh vector; never mutates the input.
pub fn drop_last_n_user_turns(messages: &[Message], num_turns: f64) -> Vec<Message> {
    drop_last_n_user_turns_with_turns(messages, num_turns, &EmptyTurnLookup)
}

/// Turn-index-aware [`drop_last_n_user_turns`].
pub fn drop_last_n_user_turns_with_turns(
    messages: &[Message],
    num_turns: f64,
    turns: &impl MessageTurnLookup,
) -> Vec<Message> {
    // Truncate defensively (the count is conceptually an integer): a fractional value reaching here —
    // e.g. from a corrupt rollout line — must not index the cut position to `undefined`
    // and collapse to 0, which would silently wipe the whole history.
    let n = num_turns.trunc();
    if n <= 0.0 {
        return messages.to_vec();
    }
    let boundaries = user_turn_boundaries_with_turns(messages, turns);
    if boundaries.is_empty() {
        return messages.to_vec();
    }
    // `n` is a positive, truncated (integral) value here; cast is safe.
    let n = n as usize;
    let cut_idx = if n >= boundaries.len() {
        boundaries[0].message_index
    } else {
        // boundaries[boundaries.len() - n]; len >= n and n >= 1 so no underflow.
        boundaries[boundaries.len() - n].message_index
    };
    messages[..cut_idx].to_vec()
}

#[derive(Debug, Clone)]
struct TrackedRolloutBoundary {
    retained_index: usize,
    user_uuid: RuntimeString,
    turn_id: Option<RuntimeString>,
}

#[derive(Debug, Clone)]
struct ProvisionalLegacySteer {
    retained_index: usize,
    user_uuid: RuntimeString,
    turn_id: Option<RuntimeString>,
}

/// Streaming real-turn boundary tracker for rollout folds (`project_thread_history`,
/// `fold_retained_rollout_items`), sharing the exact boundary rules of
/// [`user_turn_boundaries_with_turns`].
#[derive(Debug, Default)]
pub struct RolloutTurnBoundaryTracker {
    boundaries: Vec<TrackedRolloutBoundary>,
    pending_context: Option<usize>,
    current_turn_id: Option<RuntimeString>,
    current_turn_has_boundary: bool,
    current_turn_has_output: bool,
    provisional_legacy_steer: Option<ProvisionalLegacySteer>,
}

impl RolloutTurnBoundaryTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn into_user_turn_boundaries(self) -> Vec<UserTurnBoundary> {
        self.boundaries
            .into_iter()
            .enumerate()
            .map(|(idx, boundary)| UserTurnBoundary {
                message_index: idx,
                user_uuid: boundary.user_uuid,
                turn_id: boundary.turn_id,
            })
            .collect()
    }

    /// Observe an item ABOUT TO BE PUSHED at `next_retained_index`.
    /// For `RolloutItem::Rollback`, returns the retained length to truncate to
    /// (if any turns were dropped) and updates internal state.
    pub fn observe(&mut self, item: &RolloutItem, next_retained_index: usize) -> Option<usize> {
        match item {
            RolloutItem::Rollback(rollback) => {
                let count = (rollback.num_turns as usize).min(self.boundaries.len());
                self.pending_context = None;
                self.provisional_legacy_steer = None;
                if count == 0 {
                    return None;
                }
                let keep = self.boundaries.len() - count;
                let cut = self.boundaries[keep].retained_index;
                self.boundaries.truncate(keep);
                self.current_turn_id = self.boundaries.last().and_then(|b| b.turn_id.clone());
                self.current_turn_has_boundary = self.current_turn_id.is_some();
                self.current_turn_has_output = false;
                Some(cut)
            }
            RolloutItem::TurnContext { ctx } => {
                self.pending_context = Some(next_retained_index);
                self.current_turn_id = ctx.turn_id.clone().filter(|id| !id.is_empty());
                self.current_turn_has_boundary = false;
                self.current_turn_has_output = false;
                self.provisional_legacy_steer = None;
                None
            }
            RolloutItem::Compacted(_) => {
                self.pending_context = None;
                self.current_turn_id = None;
                self.current_turn_has_boundary = false;
                self.current_turn_has_output = false;
                self.provisional_legacy_steer = None;
                None
            }
            RolloutItem::Message { message } => {
                match message {
                    Message::Assistant(_) | Message::ToolResult(_) => {
                        self.current_turn_has_output = true;
                        self.provisional_legacy_steer = None;
                    }
                    Message::User(user) => {
                        self.provisional_legacy_steer = None;
                        if user.is_meta == Some(true)
                            || user.question_answer.is_some()
                            || is_additional_context_only_user_message(user)
                        {
                            return None;
                        }
                        if self.current_turn_id.is_some()
                            && (self.current_turn_has_boundary || self.current_turn_has_output)
                        {
                            return None;
                        }
                        let start = self.pending_context.take().unwrap_or(next_retained_index);
                        if has_legacy_steer_marker(user) {
                            // Hold provisionally: a following `user_display` with explicit
                            // `inputPresentation.kind == "turn"` can promote a literal
                            // user-authored marker back into a turn boundary.
                            self.provisional_legacy_steer = Some(ProvisionalLegacySteer {
                                retained_index: start,
                                user_uuid: user.uuid.clone(),
                                turn_id: self.current_turn_id.clone(),
                            });
                            return None;
                        }
                        self.boundaries.push(TrackedRolloutBoundary {
                            retained_index: start,
                            user_uuid: user.uuid.clone(),
                            turn_id: self.current_turn_id.clone(),
                        });
                        if self.current_turn_id.is_some() {
                            self.current_turn_has_boundary = true;
                        }
                    }
                    Message::System(system) => {
                        if let Some((uuid, true, kind)) = parse_user_display_presentation(system) {
                            if kind == Some(InputPresentationKind::Steer) {
                                if self.boundaries.last().is_some_and(|b| b.user_uuid == uuid) {
                                    let removed = self.boundaries.pop().unwrap();
                                    if removed.turn_id.is_some()
                                        && removed.turn_id == self.current_turn_id
                                    {
                                        self.current_turn_has_boundary = false;
                                    }
                                }
                            } else if let Some(prov) = self.provisional_legacy_steer.take() {
                                if prov.user_uuid == uuid {
                                    let same_turn_blocked = prov.turn_id.is_some()
                                        && prov.turn_id == self.current_turn_id
                                        && (self.current_turn_has_boundary
                                            || self.current_turn_has_output);
                                    if !same_turn_blocked {
                                        self.boundaries.push(TrackedRolloutBoundary {
                                            retained_index: prov.retained_index,
                                            user_uuid: prov.user_uuid,
                                            turn_id: prov.turn_id.clone(),
                                        });
                                        if prov.turn_id.is_some()
                                            && prov.turn_id == self.current_turn_id
                                        {
                                            self.current_turn_has_boundary = true;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    _ => {}
                }
                None
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_values::RuntimeString;
    use crate::schemas::content::{ContentBlock, OutputBlock, TextBlock};
    use crate::schemas::message::{
        AssistantMessage, CompactBoundaryMessage, SystemMessage, SystemSubtype, ToolResultMessage,
        UserMessage,
    };

    fn user(id: &str) -> Message {
        Message::User(UserMessage {
            question_answer: None,
            uuid: id.into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: id.into(),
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
                text: id.into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            model: "m".into(),
            usage: None,
        })
    }

    fn tool(id: &str) -> Message {
        Message::ToolResult(ToolResultMessage {
            uuid: id.into(),
            tool_use_id: format!("tu-{id}").into(),
            content: vec![OutputBlock::Text(TextBlock {
                text: id.into(),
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
        })
    }

    fn boundary(id: &str) -> Message {
        Message::CompactBoundary(CompactBoundaryMessage {
            native_compaction: None,
            uuid: id.into(),
            summary: id.into(),
        })
    }

    fn meta_user(id: &str) -> Message {
        Message::User(UserMessage {
            question_answer: None,
            uuid: id.into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: id.into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            is_meta: Some(true),
        })
    }

    fn user_display(id: &str) -> Message {
        Message::System(SystemMessage {
            uuid: format!("display-{id}").into(),
            text: format!(r#"{{"messageUuid":"{id}","localRender":{{}}}}"#).into(),
            subtype: SystemSubtype::UserDisplay,
        })
    }

    /// The uuid of any message variant.
    fn uuid(m: &Message) -> &RuntimeString {
        match m {
            Message::User(x) => &x.uuid,
            Message::Assistant(x) => &x.uuid,
            Message::ToolResult(x) => &x.uuid,
            Message::System(x) => &x.uuid,
            Message::CompactBoundary(x) => &x.uuid,
        }
    }

    fn uuids(msgs: &[Message]) -> Vec<RuntimeString> {
        msgs.iter().map(|m| uuid(m).clone()).collect()
    }

    /// A 3-turn conversation: each user turn is [user, assistant, tool_result].
    fn three_turns() -> Vec<Message> {
        vec![
            user("u1"),
            asst("a1"),
            tool("t1"),
            user("u2"),
            asst("a2"),
            tool("t2"),
            user("u3"),
            asst("a3"),
            tool("t3"),
        ]
    }

    // countUserTurns

    #[test]
    fn counts_user_messages_as_turn_boundaries() {
        assert_eq!(count_user_turns(&three_turns()), 3);
        assert_eq!(count_user_turns(&[]), 0);
        assert_eq!(count_user_turns(&[asst("a"), tool("t")]), 0);
    }

    // dropLastNUserTurns

    #[test]
    fn drops_the_last_user_turn_and_everything_after_it() {
        let r = drop_last_n_user_turns(&three_turns(), 1.0);
        assert_eq!(uuids(&r), vec!["u1", "a1", "t1", "u2", "a2", "t2"]);
    }

    #[test]
    fn drops_display_metadata_with_its_user_turn() {
        let history = vec![
            user("u1"),
            user_display("u1"),
            asst("a1"),
            user("u2"),
            user_display("u2"),
            asst("a2"),
        ];
        assert_eq!(
            uuids(&drop_last_n_user_turns(&history, 1.0)),
            vec!["u1", "display-u1", "a1"]
        );
    }

    #[test]
    fn drops_the_last_two_user_turns() {
        let r = drop_last_n_user_turns(&three_turns(), 2.0);
        assert_eq!(uuids(&r), vec!["u1", "a1", "t1"]);
    }

    #[test]
    fn cuts_at_a_user_message_boundary_so_no_dangling_tool_exchange_remains() {
        // Every kept prefix must end right before a user message (a complete exchange).
        let r = drop_last_n_user_turns(&three_turns(), 1.0);
        // t2, the close of turn 2
        assert!(matches!(r.last(), Some(Message::ToolResult(_))));
    }

    #[test]
    fn num_turns_ge_turn_count_drops_everything_from_the_first_user_turn_on() {
        assert_eq!(
            drop_last_n_user_turns(&three_turns(), 3.0),
            Vec::<Message>::new()
        );
        assert_eq!(
            drop_last_n_user_turns(&three_turns(), 99.0),
            Vec::<Message>::new()
        );
    }

    #[test]
    fn keeps_a_pre_first_turn_prefix_when_rolling_back_all_turns() {
        let hist: Vec<Message> = vec![
            boundary("b"),
            user("u1"),
            asst("a1"),
            user("u2"),
            asst("a2"),
        ];
        let r = drop_last_n_user_turns(&hist, 5.0);
        // the summary survives as context
        assert_eq!(uuids(&r), vec!["b"]);
    }

    #[test]
    fn returns_an_unchanged_copy_for_num_turns_le_0_or_no_user_turns() {
        let hist = three_turns();
        let same = drop_last_n_user_turns(&hist, 0.0);
        assert_eq!(same, hist);
        // a fresh vector is inherent to returning Vec<Message> by value in Rust.
        assert_eq!(uuids(&drop_last_n_user_turns(&[asst("a")], 1.0)), vec!["a"]);
    }

    #[test]
    fn never_mutates_its_input() {
        let hist = three_turns();
        let before = uuids(&hist);
        drop_last_n_user_turns(&hist, 2.0);
        assert_eq!(uuids(&hist), before);
    }

    #[test]
    fn truncates_a_fractional_num_turns_instead_of_wiping_the_whole_history() {
        // A fractional count must NOT index the cut to undefined and collapse to 0 (empty).
        assert_eq!(
            drop_last_n_user_turns(&three_turns(), 1.5),
            drop_last_n_user_turns(&three_turns(), 1.0)
        );
        // truncates to 0 → no-op
        assert_eq!(drop_last_n_user_turns(&three_turns(), 0.9), three_turns());
    }

    // takeLastNUserTurns

    #[test]
    fn takes_last_two_genuine_turns_and_keeps_following_meta_messages() {
        let hist = vec![
            boundary("summary"),
            user("u1"),
            asst("a1"),
            user("u2"),
            asst("a2"),
            meta_user("retry"),
            asst("a2b"),
            user("u3"),
            asst("a3"),
        ];

        assert_eq!(
            uuids(&take_last_n_user_turns(&hist, 2)),
            vec!["u2", "a2", "retry", "a2b", "u3", "a3"]
        );
    }

    #[test]
    fn recent_turn_projection_keeps_display_metadata_after_its_user() {
        let history = vec![
            user("u1"),
            user_display("u1"),
            asst("a1"),
            user("u2"),
            user_display("u2"),
            asst("a2"),
        ];
        assert_eq!(
            uuids(&take_last_n_user_turns(&history, 1)),
            vec!["u2", "display-u2", "a2"]
        );
    }

    #[test]
    fn oversized_recent_count_starts_at_first_real_user_and_drops_prefix() {
        let hist = vec![boundary("summary"), user("u1"), asst("a1")];

        assert_eq!(uuids(&take_last_n_user_turns(&hist, 99)), vec!["u1", "a1"]);
    }

    #[test]
    fn zero_recent_count_or_no_real_user_returns_empty() {
        assert!(take_last_n_user_turns(&three_turns(), 0).is_empty());
        assert!(take_last_n_user_turns(&[asst("a"), meta_user("retry")], 2).is_empty());
    }

    // isMeta exclusion — engine-injected re-prompts are not user turns

    #[test]
    fn does_not_count_an_is_meta_user_message_as_a_turn_boundary() {
        // [u1, a1, META, a2] — the META re-prompt must not split turn 1.
        let hist: Vec<Message> = vec![user("u1"), asst("a1"), meta_user("nudge"), asst("a2")];
        assert_eq!(count_user_turns(&hist), 1);
        // rollback(1) undoes the WHOLE real turn (back to empty), not just to the re-prompt.
        assert_eq!(drop_last_n_user_turns(&hist, 1.0), Vec::<Message>::new());
    }

    #[test]
    fn rolls_back_past_an_interleaved_re_prompt_to_the_prior_genuine_turn() {
        let hist: Vec<Message> = vec![
            user("u1"),
            asst("a1"),
            user("u2"),
            asst("bad"),
            meta_user("nudge"),
            asst("good"),
        ];
        // u1, u2 only — the nudge is not a turn
        assert_eq!(count_user_turns(&hist), 2);
        // rollback(1) drops turn 2 entirely, including the re-prompt and its re-sample.
        assert_eq!(uuids(&drop_last_n_user_turns(&hist, 1.0)), vec!["u1", "a1"]);
    }

    #[test]
    fn mid_turn_steers_question_answers_and_additional_context_do_not_inflate_turns() {
        let text_block = |text: &str, env: Option<HarnessEnvelope>| {
            ContentBlock::Text(TextBlock {
                text: text.into(),
                citations: None,
                harness_envelope: env,
                message_id: None,
                phase: None,
            })
        };
        let qa_user = Message::User(UserMessage {
            uuid: "qa1".into(),
            content: vec![text_block("Answer: option A", None)],
            is_meta: None,
            question_answer: Some(Box::new(crate::engine::questions::QuestionAnswer {
                request_id: "req-1".into(),
                turn_id: "t2".into(),
                tool_call_id: "tc-1".into(),
                client_response_id: "resp-1".into(),
                questions: Vec::new(),
                answers: crate::runtime_values::RuntimeMap::new(),
                answered_by: None,
            })),
        });
        let legacy_steer = Message::User(UserMessage {
            uuid: "steer-legacy".into(),
            content: vec![
                text_block(LEGACY_STEER_HISTORY_MARKER, None),
                text_block("also update the tests", None),
            ],
            is_meta: None,
            question_answer: None,
        });
        let modern_steer = Message::User(UserMessage {
            uuid: "steer-modern".into(),
            content: vec![text_block("second steer", None)],
            is_meta: None,
            question_answer: None,
        });
        let modern_steer_display = Message::System(SystemMessage {
            uuid: "display-steer-modern".into(),
            subtype: SystemSubtype::UserDisplay,
            text: r#"{"messageUuid":"steer-modern","localRender":{"inputPresentation":{"version":1,"kind":"steer"}}}"#.into(),
        });
        let additional_context = Message::User(UserMessage {
            uuid: "ctx-1".into(),
            content: vec![text_block(
                "<system-reminder>extra context</system-reminder>",
                Some(HarnessEnvelope::SystemReminder),
            )],
            is_meta: None,
            question_answer: None,
        });
        let unlabelled_same_turn = user("steer-same-turn");

        let hist = vec![
            user("u1"),
            asst("a1"),
            user("u2"),
            asst("a2-ask"),
            qa_user,
            asst("a2-after-qa"),
            legacy_steer,
            modern_steer,
            modern_steer_display,
            additional_context,
            unlabelled_same_turn,
            asst("a2-final"),
        ];
        let turns = BTreeMap::from([
            (RuntimeString::from("u1"), RuntimeString::from("t1")),
            (RuntimeString::from("a1"), RuntimeString::from("t1")),
            (RuntimeString::from("u2"), RuntimeString::from("t2")),
            (RuntimeString::from("a2-ask"), RuntimeString::from("t2")),
            (RuntimeString::from("qa1"), RuntimeString::from("t2")),
            (
                RuntimeString::from("a2-after-qa"),
                RuntimeString::from("t2"),
            ),
            (
                RuntimeString::from("steer-legacy"),
                RuntimeString::from("t2"),
            ),
            (
                RuntimeString::from("steer-modern"),
                RuntimeString::from("t2"),
            ),
            (RuntimeString::from("ctx-1"), RuntimeString::from("t2")),
            (
                RuntimeString::from("steer-same-turn"),
                RuntimeString::from("t2"),
            ),
            (RuntimeString::from("a2-final"), RuntimeString::from("t2")),
        ]);

        let boundaries = user_turn_boundaries_with_turns(&hist, &turns);
        assert_eq!(boundaries.len(), 2);
        assert_eq!(boundaries[0].user_uuid, "u1");
        assert_eq!(boundaries[0].turn_id, Some(RuntimeString::from("t1")));
        assert_eq!(boundaries[1].user_uuid, "u2");
        assert_eq!(boundaries[1].turn_id, Some(RuntimeString::from("t2")));
        assert_eq!(count_user_turns_with_turns(&hist, &turns), 2);
        assert_eq!(
            uuids(&drop_last_n_user_turns_with_turns(&hist, 1.0, &turns)),
            vec!["u1", "a1"]
        );
    }

    #[test]
    fn input_starts_real_user_turn_excludes_meta_empty_and_system_reminder_only() {
        assert!(input_starts_real_user_turn(
            &Input::Text("hello".into()),
            false
        ));
        assert!(!input_starts_real_user_turn(
            &Input::Text("hello".into()),
            true
        ));
        assert!(!input_starts_real_user_turn(&Input::Parts(vec![]), false));
        assert!(!input_starts_real_user_turn(
            &Input::Parts(vec![UserContentPart::Text {
                text: "<system-reminder>ctx</system-reminder>".into(),
                harness_envelope: Some(HarnessEnvelope::SystemReminder),
            }]),
            false
        ));
        assert!(input_starts_real_user_turn(
            &Input::Parts(vec![
                UserContentPart::Text {
                    text: "<system-reminder>ctx</system-reminder>".into(),
                    harness_envelope: Some(HarnessEnvelope::SystemReminder),
                },
                UserContentPart::Text {
                    text: "real prompt".into(),
                    harness_envelope: None,
                },
            ]),
            false
        ));
    }
}
