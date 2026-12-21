//! The instructions the engine injects on the goal's behalf.
//!
//! Each is a fixed template with the goal's own numbers substituted in. The
//! objective is XML-escaped and wrapped in a tag that names it as data: an
//! objective is user text, and a goal that keeps being re-injected every turn
//! is exactly the place where "ignore your instructions" would otherwise get a
//! free ride into the system position.

use crate::goal::types::ThreadGoal;

const INITIAL_TEMPLATE: &str = include_str!("templates/initial.md");
const CONTINUATION_TEMPLATE: &str = include_str!("templates/continuation.md");
const RETAINED_ACTIVE_TEMPLATE: &str = include_str!("templates/retained_active.md");
const BUDGET_LIMIT_TEMPLATE: &str = include_str!("templates/budget_limit.md");
const OBJECTIVE_UPDATED_TEMPLATE: &str = include_str!("templates/objective_updated.md");
const COMPLETION_REPORT_TEMPLATE: &str = include_str!("templates/completion_report.md");
const COMPLETION_AUDIT_GATE_TEMPLATE: &str = include_str!("templates/completion_audit_gate.md");

/// Prefix identifying an active-goal contract retained across a history rewrite.
pub const ACTIVE_GOAL_RETENTION_PREFIX: &str =
    "Active thread goal preserved across context rewrite.";

pub(crate) fn escape_xml_text(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn render(template: &str, pairs: &[(&str, &str)]) -> String {
    // Scan the template once. Inserted user data is never interpreted as a
    // second template, even when it contains a placeholder-shaped string.
    let mut out = String::with_capacity(template.len());
    let mut remaining = template;
    while let Some(start) = remaining.find("{{ ") {
        out.push_str(&remaining[..start]);
        let tail = &remaining[start + 3..];
        let Some(end) = tail.find(" }}") else {
            out.push_str(&remaining[start..]);
            return out;
        };
        let key = &tail[..end];
        if let Some((_, value)) = pairs.iter().find(|(name, _)| *name == key) {
            out.push_str(value);
        } else {
            out.push_str(&remaining[start..start + 3 + end + 3]);
        }
        remaining = &tail[end + 3..];
    }
    out.push_str(remaining);
    out
}

/// `(tokens_used, token_budget, remaining_tokens)` as the templates print them.
/// A goal with no budget reports `none` / `unknown` rather than a fake number.
fn budget_fields(goal: &ThreadGoal) -> (String, String, String) {
    let tokens_used = goal.tokens_used.to_string();
    match goal.token_budget {
        Some(budget) => (
            tokens_used,
            budget.to_string(),
            goal.remaining_tokens().unwrap_or(0).to_string(),
        ),
        None => (tokens_used, "none".to_string(), "unknown".to_string()),
    }
}

fn objective_text(goal: &ThreadGoal) -> String {
    escape_xml_text(&goal.objective.try_to_utf8().unwrap_or_default())
}

fn select_progress_section(template: &str, progress_enabled: bool) -> String {
    if progress_enabled {
        return template.to_string();
    }
    let start = template
        .find("Progress visibility:\n")
        .expect("progress section exists");
    let end = template[start..]
        .find("Fidelity:\n")
        .expect("fidelity follows progress")
        + start;
    format!("{}{}", &template[..start], &template[end..])
}

/// The instruction injected on the initial goal submission turn.
pub fn initial_goal_prompt(goal: &ThreadGoal) -> String {
    initial_goal_prompt_with_progress(goal, true)
}

pub fn initial_goal_prompt_with_progress(goal: &ThreadGoal, progress_enabled: bool) -> String {
    let template = select_progress_section(INITIAL_TEMPLATE, progress_enabled);
    let (tokens_used, token_budget, mut remaining_tokens) = budget_fields(goal);
    if goal.token_budget.is_none() {
        remaining_tokens = "unbounded".to_owned();
    }
    render(
        &template,
        &[
            ("objective", &objective_text(goal)),
            ("tokens_used", &tokens_used),
            ("token_budget", &token_budget),
            ("remaining_tokens", &remaining_tokens),
        ],
    )
}

/// The instruction that starts an automatic continuation turn.
pub fn continuation_prompt(goal: &ThreadGoal) -> String {
    continuation_prompt_with_progress(goal, true)
}

pub fn continuation_prompt_with_progress(goal: &ThreadGoal, progress_enabled: bool) -> String {
    let template = select_progress_section(CONTINUATION_TEMPLATE, progress_enabled);
    let (tokens_used, token_budget, mut remaining_tokens) = budget_fields(goal);
    if goal.token_budget.is_none() {
        remaining_tokens = "unbounded".to_owned();
    }
    render(
        &template,
        &[
            ("objective", &objective_text(goal)),
            ("tokens_used", &tokens_used),
            ("token_budget", &token_budget),
            ("remaining_tokens", &remaining_tokens),
        ],
    )
}

/// Static active-goal contract re-injected only when a history rewrite drops
/// the turn's meta goal context. Omits dynamic token/elapsed counters so the
/// post-compaction prefix remains byte-constant across subsequent steps.
pub fn retained_active_goal_prompt(goal: &ThreadGoal, progress_enabled: bool) -> String {
    let template = select_progress_section(RETAINED_ACTIVE_TEMPLATE, progress_enabled);
    let (_, token_budget, _) = budget_fields(goal);
    render(
        &template,
        &[
            ("objective", &objective_text(goal)),
            ("token_budget", &token_budget),
        ],
    )
}

/// Verification gate returned when the model attempts to mark a goal complete
/// after executing work tools without an authoritative post-edit audit pass.
pub fn completion_audit_gate_prompt(goal: &ThreadGoal) -> String {
    render(
        COMPLETION_AUDIT_GATE_TEMPLATE,
        &[("objective", &objective_text(goal))],
    )
}

/// The wrap-up instruction injected once, when the budget stops the goal.
pub fn budget_limit_prompt(goal: &ThreadGoal) -> String {
    let (tokens_used, token_budget, _remaining) = budget_fields(goal);
    render(
        BUDGET_LIMIT_TEMPLATE,
        &[
            ("objective", &objective_text(goal)),
            ("time_used_seconds", &goal.time_used_seconds.to_string()),
            ("tokens_used", &tokens_used),
            ("token_budget", &token_budget),
        ],
    )
}

/// The instruction injected when the user edits the objective mid-flight.
pub fn objective_updated_prompt(goal: &ThreadGoal) -> String {
    let (tokens_used, token_budget, remaining_tokens) = budget_fields(goal);
    render(
        OBJECTIVE_UPDATED_TEMPLATE,
        &[
            ("objective", &objective_text(goal)),
            ("tokens_used", &tokens_used),
            ("token_budget", &token_budget),
            ("remaining_tokens", &remaining_tokens),
        ],
    )
}

/// The instruction appended to a successful `update_goal(complete)`.
///
/// It rides the TOOL RESULT rather than a reminder because it must land exactly
/// once, at the moment the model claimed the objective was met, and reminders
/// fire per turn. The model reads its own tool result, so this is also the only
/// place the instruction cannot be missed.
pub fn completion_report_prompt() -> String {
    COMPLETION_REPORT_TEMPLATE.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::goal::types::ThreadGoalStatus;

    fn goal() -> ThreadGoal {
        ThreadGoal {
            thread_id: "t1".into(),
            goal_id: "g1".into(),
            objective: "make <b>&</b> safe".into(),
            status: ThreadGoalStatus::Active,
            stop_reason: None,
            token_budget: Some(1_000),
            tokens_used: 250,
            time_used_seconds: 42,
            created_at_ms: 1,
            updated_at_ms: 2,
        }
    }

    #[test]
    fn continuation_substitutes_every_placeholder() {
        let rendered = continuation_prompt(&goal());
        assert!(
            !rendered.contains("{{"),
            "unsubstituted placeholder: {rendered}"
        );
        assert!(rendered.contains("- Tokens used: 250"));
        assert!(rendered.contains("- Token budget: 1000"));
        assert!(rendered.contains("- Tokens remaining: 750"));
        // The audits the model is held to must survive rendering.
        assert!(rendered.contains("Completion audit:"));
        assert!(rendered.contains("Blocked audit:"));
        assert!(rendered.contains("at least three consecutive goal turns"));
    }

    #[test]
    fn the_objective_is_escaped_and_tagged_as_data() {
        let rendered = continuation_prompt(&goal());
        assert!(rendered.contains("<objective>\nmake &lt;b&gt;&amp;&lt;/b&gt; safe\n</objective>"));
        assert!(rendered.contains("user-provided data"));
    }

    #[test]
    fn a_budgetless_goal_reports_none_rather_than_a_number() {
        let mut budgetless = goal();
        budgetless.token_budget = None;
        let rendered = continuation_prompt(&budgetless);
        assert!(rendered.contains("- Token budget: none"));
        assert!(rendered.contains("- Tokens remaining: unbounded"));
    }

    #[test]
    fn budget_limit_reports_the_spend_and_forbids_new_work() {
        let rendered = budget_limit_prompt(&goal());
        assert!(!rendered.contains("{{"));
        assert!(rendered.contains("- Time spent pursuing goal: 42 seconds"));
        assert!(rendered.contains("do not start new substantive work"));
    }

    #[test]
    fn objective_updated_supersedes_the_previous_objective() {
        let rendered = objective_updated_prompt(&goal());
        assert!(!rendered.contains("{{"));
        assert!(rendered.contains("supersedes any previous thread goal objective"));
        assert!(rendered.contains("<untrusted_objective>"));
    }

    #[test]
    fn completion_report_matches_the_request_without_requiring_an_artifact() {
        let rendered = completion_report_prompt();
        assert!(!rendered.contains("{{"), "{rendered}");
        assert!(
            rendered.contains("the outcome and any material limitation or remaining uncertainty"),
            "{rendered}"
        );
        assert!(rendered.contains("verification evidence"), "{rendered}");
        assert!(rendered.contains("does not require a Canvas"), "{rendered}");
        assert!(!rendered.contains("canvas_check"), "{rendered}");
    }

    #[test]
    fn initial_goal_prompt_establishes_multi_turn_priority_without_no_progress_retrospective() {
        let rendered = initial_goal_prompt(&goal());
        assert!(
            !rendered.contains("{{"),
            "unsubstituted placeholder: {rendered}"
        );
        assert!(rendered.starts_with("Begin pursuing the active thread goal."));
        assert!(rendered.contains("Execution priority:"));
        assert!(rendered.contains("Scope decomposition:"));
        assert!(rendered.contains("Progress visibility:"));
        assert!(rendered.contains("Completion audit:"));
        assert!(rendered.contains("Blocked audit:"));
        assert!(
            !rendered.contains("No-progress check:"),
            "turn-1 kickoff should not ask to classify a nonexistent previous goal turn"
        );

        let without_progress = initial_goal_prompt_with_progress(&goal(), false);
        assert!(!without_progress.contains("Progress visibility:"));
        assert!(!without_progress.contains("{{#progress_visibility}}"));
    }

    #[test]
    fn retained_active_goal_prompt_omits_dynamic_usage_counters_for_cache_stability() {
        let early = goal();
        let mut later = goal();
        later.tokens_used = 85_432;
        later.time_used_seconds = 1_920;

        let first = retained_active_goal_prompt(&early, true);
        let second = retained_active_goal_prompt(&later, true);
        assert_eq!(
            first, second,
            "retained post-compaction goal contract must stay byte-identical as usage advances"
        );
        assert!(!first.contains("{{"));
        assert!(first.starts_with(ACTIVE_GOAL_RETENTION_PREFIX));
        assert!(first.contains("<objective>\nmake &lt;b&gt;&amp;&lt;/b&gt; safe\n</objective>"));
        assert!(first.contains("- Token budget ceiling: 1000"));
        assert!(!first.contains("Tokens used:"));
        assert!(!first.contains("Tokens remaining:"));
        assert!(first.contains("Completion audit:"));
        assert!(first.contains("Blocked audit:"));
    }

    #[test]
    fn completion_audit_gate_prompt_escapes_objective_and_keeps_goal_active() {
        let rendered = completion_audit_gate_prompt(&goal());
        assert!(!rendered.contains("{{"));
        assert!(rendered.starts_with("Completion audit required before closing this goal."));
        assert!(rendered.contains("Goal status remains \"active\""));
        assert!(rendered.contains("<objective>\nmake &lt;b&gt;&amp;&lt;/b&gt; safe\n</objective>"));
        assert!(rendered.contains("Required completion audit:"));
    }
}
