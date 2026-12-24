//! Command hook execution: spawn a shell command, feed it the hook input on
//! stdin, and translate its stdout JSON into a hook outcome.

use crate::hooks::types::{HookDecision, HookInput, HookOutcome, HookResult};
use crate::runtime_process::{RuntimeProcessContext, RuntimeSpawnRequest, RuntimeStdio};
use crate::runtime_values::{
    runtime_codec, runtime_json, RuntimeJson as Json, RuntimeObject, RuntimePath, RuntimeString,
    WhatwgUtf8,
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const MAX_HOOK_STDOUT_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_HOOK_STDERR_BYTES: usize = 4 * 1024;
pub const MAX_HOOK_ADDITIONAL_CONTEXT_CHARS: usize = 40_000;
pub const MAX_HOOK_MESSAGE_CHARS: usize = 40_000;

const STDERR_TRUNCATED_SUFFIX: &str = " [stderr truncated]";

async fn read_bounded_and_drain(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    max_bytes: usize,
) -> (Vec<u8>, bool) {
    let mut output = Vec::new();
    let mut overflowed = false;
    let mut chunk = [0; 8192];
    while let Ok(n @ 1..) = reader.read(&mut chunk).await {
        let keep = n.min(max_bytes - output.len());
        output.extend_from_slice(&chunk[..keep]);
        overflowed |= keep < n;
    }
    (output, overflowed)
}

/// Strip a trailing incomplete UTF-8 sequence left behind when a byte cap
/// cuts through a multi-byte character.
fn trim_incomplete_utf8_tail(bytes: &[u8]) -> &[u8] {
    let mut cont = 0usize;
    while cont < bytes.len()
        && cont < 3
        && (bytes[bytes.len() - 1 - cont] & 0b1100_0000) == 0b1000_0000
    {
        cont += 1;
    }
    if cont == bytes.len() {
        return bytes;
    }
    let lead_idx = bytes.len() - 1 - cont;
    let lead = bytes[lead_idx];
    let expected_len = if lead & 0b1000_0000 == 0 {
        1
    } else if lead & 0b1110_0000 == 0b1100_0000 {
        2
    } else if lead & 0b1111_0000 == 0b1110_0000 {
        3
    } else if lead & 0b1111_1000 == 0b1111_0000 {
        4
    } else {
        return bytes;
    };
    if cont + 1 < expected_len {
        &bytes[..lead_idx]
    } else {
        bytes
    }
}

/// Decode captured stderr bytes within `MAX_HOOK_STDERR_BYTES` without splitting
/// multi-byte UTF-8 characters. Returns `None` when empty or whitespace-only.
pub(crate) fn decode_bounded_stderr(bytes: &[u8], overflowed: bool) -> Option<RuntimeString> {
    let clean = if overflowed {
        trim_incomplete_utf8_tail(bytes)
    } else {
        bytes
    };
    let mut decoder = WhatwgUtf8::new();
    let decoded = decoder.feed(clean).concat(&decoder.finish());
    let trimmed = trim_hook_text(&decoded);
    if trimmed.is_empty() {
        return None;
    }
    if !overflowed {
        return Some(trimmed);
    }
    let text = trimmed
        .try_to_utf8()
        .expect("WhatwgUtf8 output contains only Unicode scalar values");
    let max_prefix_bytes = MAX_HOOK_STDERR_BYTES.saturating_sub(STDERR_TRUNCATED_SUFFIX.len());
    let prefix = if text.len() > max_prefix_bytes {
        let mut end = max_prefix_bytes;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        text[..end].trim_end()
    } else {
        text.as_str()
    };
    if prefix.is_empty() {
        return None;
    }
    Some(RuntimeString::from(format!(
        "{prefix}{STDERR_TRUNCATED_SUFFIX}"
    )))
}

fn format_exit_failure_detail(
    code: Option<i32>,
    signal: Option<i32>,
    stderr: Option<&RuntimeString>,
) -> RuntimeString {
    let base = match (code, signal) {
        (Some(code), _) => format!("hook exited with code {code}"),
        (None, Some(signal)) => format!("hook terminated by signal {signal}"),
        (None, None) => "hook exited abnormally".to_string(),
    };
    match stderr {
        Some(stderr) => RuntimeString::from(format!("{base}: ")).concat(stderr),
        None => RuntimeString::from(base),
    }
}

fn looks_like_json_object(text: &RuntimeString) -> bool {
    trim_hook_text(text).as_utf16().first() == Some(&(b'{' as u16))
}

pub(crate) fn truncate_hook_text(text: &RuntimeString, max_chars: usize) -> RuntimeString {
    let units = text.as_utf16();
    if units.len() <= max_chars {
        return text.clone();
    }
    let splits_pair = |index: usize| {
        index > 0
            && index < units.len()
            && (0xD800..=0xDBFF).contains(&units[index - 1])
            && (0xDC00..=0xDFFF).contains(&units[index])
    };
    let mut retained = max_chars;
    loop {
        let mut head = retained / 2;
        let mut tail = units.len() - (retained - head);
        head -= usize::from(splits_pair(head));
        tail += usize::from(splits_pair(tail));
        let omitted = tail - head;
        let marker: Vec<u16> = format!("\n…[{omitted} chars truncated]…\n")
            .encode_utf16()
            .collect();
        if marker.len() > max_chars {
            return RuntimeString::from_utf16(Vec::new());
        }
        if units.len() - omitted <= max_chars - marker.len() {
            let mut output = units[..head].to_vec();
            output.extend(marker);
            output.extend_from_slice(&units[tail..]);
            return RuntimeString::from_utf16(output);
        }
        retained = max_chars - marker.len();
    }
}

fn is_utf16_whitespace(unit: u16) -> bool {
    char::from_u32(u32::from(unit)).is_some_and(char::is_whitespace)
}

pub(crate) fn trim_hook_text(text: &RuntimeString) -> RuntimeString {
    let units = text.as_utf16();
    let Some(start) = units.iter().position(|unit| !is_utf16_whitespace(*unit)) else {
        return RuntimeString::default();
    };
    let end = units
        .iter()
        .rposition(|unit| !is_utf16_whitespace(*unit))
        .expect("start exists so at least one non-whitespace code unit exists")
        + 1;
    text.slice_utf16(start..end)
}

pub(crate) fn bound_hook_outcome(mut outcome: HookOutcome) -> HookOutcome {
    for (field, limit) in [
        (
            &mut outcome.additional_context,
            MAX_HOOK_ADDITIONAL_CONTEXT_CHARS,
        ),
        (&mut outcome.permission_reason, MAX_HOOK_MESSAGE_CHARS),
        (&mut outcome.continue_reason, MAX_HOOK_MESSAGE_CHARS),
        (&mut outcome.system_message, MAX_HOOK_MESSAGE_CHARS),
        (&mut outcome.failure_detail, MAX_HOOK_MESSAGE_CHARS),
    ] {
        if let Some(text) = field.as_mut().filter(|text| text.len_utf16() > limit) {
            *text = truncate_hook_text(text, limit);
        }
    }
    outcome
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HookCwdPlan {
    /// Bind the child process working directory to this verified local directory.
    Local(RuntimePath),
    /// Remote URI (such as `ssh://...`) or empty cwd: omit `with_cwd` so global
    /// hooks do not attempt to `chdir` into a non-local URI string.
    OmitLocalCwd,
}

/// Returns true when `cwd` carries a remote URI scheme (`scheme://...`, such as
/// `ssh://user@host/repo`). Single-character prefixes are excluded so Windows
/// drive paths (including `C://repo`) remain classified as local paths.
fn is_remote_cwd_uri(cwd: &str) -> bool {
    let Some((scheme, _)) = cwd.split_once("://") else {
        return false;
    };
    scheme.len() >= 2
        && scheme.bytes().enumerate().all(|(idx, byte)| match idx {
            0 => byte.is_ascii_alphabetic(),
            _ => byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'-' | b'.'),
        })
}

async fn resolve_hook_cwd(cwd: &RuntimeString) -> Result<HookCwdPlan, RuntimeString> {
    if cwd.is_empty() {
        return Ok(HookCwdPlan::OmitLocalCwd);
    }
    let text = cwd.try_to_utf8().map_err(|err| {
        RuntimeString::from(format!("hook working directory is not valid UTF-8: {err}"))
    })?;
    if text.contains('\0') {
        return Err(RuntimeString::from(
            "hook working directory contains an invalid NUL byte",
        ));
    }
    if is_remote_cwd_uri(&text) {
        return Ok(HookCwdPlan::OmitLocalCwd);
    }
    let metadata = tokio::fs::metadata(std::path::Path::new(&text))
        .await
        .map_err(|err| {
            RuntimeString::from(format!(
                "hook working directory does not exist or is inaccessible ({text}): {err}"
            ))
        })?;
    if !metadata.is_dir() {
        return Err(RuntimeString::from(format!(
            "hook working directory is not a directory: {text}"
        )));
    }
    Ok(HookCwdPlan::Local(RuntimePath::from(cwd.clone())))
}

/// Run a command hook: the HookInput JSON is written to the command's stdin, and
/// its stdout (if JSON) is translated into a HookOutcome.
///
/// The child working directory is bound to `input.cwd` when it is an existing
/// local directory. Remote URIs such as `ssh://...` omit the local `cwd` override
/// so user-level global hooks can still run without attempting to `chdir` into a
/// URI string. Missing or non-directory local paths refuse execution with
/// `failed_continue` instead of silently falling back to the engine process cwd.
///
/// Exit code 2 with non-empty stderr explicitly blocks the action using stderr
/// as the reason; execution errors and malformed JSON degrade to
/// `failed_continue` with diagnostic details rather than failing the turn.
pub async fn run_command_hook(
    process_context: &RuntimeProcessContext,
    command: &str,
    input: &HookInput,
    timeout_ms: Option<u64>,
) -> HookOutcome {
    let timeout_ms = timeout_ms.unwrap_or(30_000);
    let failed_continue = |detail: RuntimeString| HookOutcome {
        result: Some(HookResult::FailedContinue),
        failure_detail: Some(detail),
        ..HookOutcome::default()
    };

    let cwd_plan = match resolve_hook_cwd(&input.cwd).await {
        Ok(plan) => plan,
        Err(detail) => return failed_continue(detail),
    };

    let payload = match runtime_codec::encode_bytes(input) {
        Ok(payload) => payload,
        Err(err) => {
            return failed_continue(RuntimeString::from(format!(
                "failed to encode hook input: {err}"
            )));
        }
    };

    let spawner = process_context.spawner();
    let mut request = RuntimeSpawnRequest::new(RuntimeString::from("bash"))
        .with_args(vec![
            RuntimeString::from("-c"),
            RuntimeString::from(command),
        ])
        .with_stdio(RuntimeStdio::Pipe, RuntimeStdio::Pipe, RuntimeStdio::Pipe)
        .with_hard_kill_on_drop(true);
    if let HookCwdPlan::Local(cwd) = cwd_plan {
        request = request.with_cwd(cwd);
    }
    let mut child = match spawner.spawn(request).await {
        Ok(child) => child,
        // Spawn failure (no shell, resource limits) → degrade with OS diagnostics.
        Err(err) => {
            return failed_continue(RuntimeString::from(format!(
                "failed to spawn hook command: {err}"
            )));
        }
    };

    let stdin = child.take_stdin();
    let mut stdout = child.take_stdout();
    let mut stderr = child.take_stderr();

    // Feed stdin and collect stdout/stderr concurrently (so no pipe can stall
    // another), then wait for the exit status. Stdin write errors are tolerated
    // — a hook that exits without reading its input still gets judged on its
    // exit code, stderr, and stdout.
    let work = async {
        let write = async {
            if let Some(mut stdin) = stdin {
                let _ = stdin.write_all(&payload).await;
                let _ = stdin.shutdown().await;
            }
        };
        let read_stdout = async {
            if let Some(stdout) = stdout.as_mut() {
                read_bounded_and_drain(stdout, MAX_HOOK_STDOUT_BYTES).await
            } else {
                (Vec::new(), false)
            }
        };
        let read_stderr = async {
            if let Some(stderr) = stderr.as_mut() {
                read_bounded_and_drain(stderr, MAX_HOOK_STDERR_BYTES).await
            } else {
                (Vec::new(), false)
            }
        };
        let ((), out, err_out) = tokio::join!(write, read_stdout, read_stderr);
        let status = child.wait().await;
        (out, err_out, status)
    };
    let raced = tokio::time::timeout(Duration::from_millis(timeout_ms), work).await;
    let ((out, stdout_overflowed), (err_bytes, stderr_overflowed), status) = match raced {
        Ok(result) => result,
        Err(_) => {
            // Dropping the owned runtime child executes its closed hard-kill policy.
            drop(child);
            return failed_continue(RuntimeString::from(format!(
                "hook timed out after {timeout_ms}ms"
            )));
        }
    };
    let status = match status {
        Ok(status) => status,
        Err(err) => {
            return failed_continue(RuntimeString::from(format!(
                "failed to wait for hook process: {err}"
            )));
        }
    };

    let stderr_summary = decode_bounded_stderr(&err_bytes, stderr_overflowed);

    // Exit code 2 is an explicit blocking signal when paired with a non-empty
    // stderr reason; without a stderr message it degrades safely to
    // `failed_continue` with diagnostic context.
    if status.code() == Some(2) {
        if let Some(reason) = stderr_summary {
            return bound_hook_outcome(HookOutcome {
                result: Some(HookResult::Success),
                decision: Some(HookDecision::Block),
                permission_reason: Some(reason),
                ..HookOutcome::default()
            });
        }
        return failed_continue(RuntimeString::from(
            "hook exited with code 2 without stderr blocking reason",
        ));
    }

    // Base result comes from the exit code (a signal-killed hook has no code →
    // failed_continue); a parseable JSON object on stdout refines it.
    let base_result = if status.code() == Some(0) {
        HookResult::Success
    } else {
        HookResult::FailedContinue
    };
    let exit_failure = (base_result != HookResult::Success).then(|| {
        format_exit_failure_detail(status.code(), status.signal(), stderr_summary.as_ref())
    });

    if stdout_overflowed {
        let overflow_msg = format!("hook stdout exceeded {MAX_HOOK_STDOUT_BYTES} bytes");
        let detail = match exit_failure {
            Some(exit_detail) => exit_detail
                .concat(&RuntimeString::from("; "))
                .concat(&RuntimeString::from(overflow_msg)),
            None => RuntimeString::from(overflow_msg),
        };
        return HookOutcome {
            result: Some(base_result),
            failure_detail: Some(detail),
            ..HookOutcome::default()
        };
    }
    let mut decoder = WhatwgUtf8::new();
    let out = decoder.feed(&out).concat(&decoder.finish());
    match runtime_json::parse(&out) {
        Ok(parsed) if parsed.as_object().is_some() => {
            let mut outcome = translate_hook_wire_output(
                parsed
                    .as_object()
                    .expect("object presence was checked by the match guard"),
            );
            // An explicit result in the wire output wins; otherwise the exit code decides.
            if outcome.result.is_none() {
                outcome.result = Some(base_result);
            }
            if matches!(
                outcome.result,
                Some(HookResult::FailedContinue | HookResult::FailedAbort)
            ) && outcome.system_message.is_none()
                && outcome.permission_reason.is_none()
            {
                outcome.failure_detail = exit_failure.or(stderr_summary);
            }
            outcome
        }
        Ok(_) => HookOutcome {
            result: Some(base_result),
            failure_detail: exit_failure,
            ..HookOutcome::default()
        },
        Err(parse_err) => {
            if looks_like_json_object(&out) {
                let parse_msg =
                    RuntimeString::from(format!("hook returned invalid JSON output: {parse_err}"));
                let detail = match exit_failure {
                    Some(exit_detail) => exit_detail
                        .concat(&RuntimeString::from("; "))
                        .concat(&parse_msg),
                    None => match stderr_summary.as_ref() {
                        Some(stderr) => parse_msg
                            .concat(&RuntimeString::from("; stderr: "))
                            .concat(stderr),
                        None => parse_msg,
                    },
                };
                failed_continue(detail)
            } else {
                HookOutcome {
                    result: Some(base_result),
                    failure_detail: exit_failure,
                    ..HookOutcome::default()
                }
            }
        }
    }
}

/// The first non-empty string among the candidates, or `None`.
fn first_string(candidates: &[Option<&Json>]) -> Option<RuntimeString> {
    for candidate in candidates {
        if let Some(Json::String(s)) = candidate {
            if !s.is_empty() {
                return Some(s.clone());
            }
        }
    }
    None
}

/// Translate a hook command's stdout JSON into a HookOutcome. The documented hook
/// wire format differs field-for-field from the engine's HookOutcome, so a blind merge
/// silently dropped most of it. We map that wire shape AND still accept the engine's own
/// field names (a fn-hook can share this shape), so both formats work:
///
///  - `continue: false`            → `result: 'failed_abort'` (halt the turn), with
///    `stopReason` surfaced as the system message.
///  - top-level `decision`         → `approve` / `block` (legacy PreToolUse form).
///  - `hookSpecificOutput.permissionDecision` `allow`/`deny` → `approve`/`block`.
///  - `hookSpecificOutput.additionalContext` (or top-level) → `additionalContext`.
///  - `hookSpecificOutput.updatedInput` (or top-level)      → `updatedInput`.
///  - top-level `updatedToolOutput` (PostToolUse)        → `updatedToolOutput`.
///  - `permissionDecisionReason` / legacy `reason` (an ask/block explanation) → `permissionReason`,
///    a channel distinct from `additionalContext` so the reason
///    drives the prompt / block message without being appended twice.
pub fn translate_hook_wire_output(parsed: &RuntimeObject) -> HookOutcome {
    let empty = RuntimeObject::new();
    let hso = parsed
        .get("hookSpecificOutput")
        .and_then(Json::as_object)
        .unwrap_or(&empty);
    let mut out = HookOutcome::default();

    // result: an explicit engine value wins; otherwise `continue:false` halts the turn.
    let continue_false = parsed.get("continue") == Some(&Json::Bool(false));
    match parsed.get("result").and_then(Json::as_str) {
        Some(value) if value == "success" => out.result = Some(HookResult::Success),
        Some(value) if value == "failed_continue" => out.result = Some(HookResult::FailedContinue),
        Some(value) if value == "failed_abort" => out.result = Some(HookResult::FailedAbort),
        _ => {
            if continue_false {
                out.result = Some(HookResult::FailedAbort);
            }
        }
    }

    // decision: top-level approve/block (legacy + engine) or hso.permissionDecision.
    // hso `ask` ESCALATES to the user prompt; the reason flows via additionalContext below.
    // (`defer` is print-mode-only with no engine surface → left as a no-op passthrough.)
    match parsed.get("decision").and_then(Json::as_str) {
        Some(value) if value == "approve" => out.decision = Some(HookDecision::Approve),
        Some(value) if value == "block" => out.decision = Some(HookDecision::Block),
        _ => match hso.get("permissionDecision").and_then(Json::as_str) {
            Some(value) if value == "allow" => out.decision = Some(HookDecision::Approve),
            Some(value) if value == "deny" => out.decision = Some(HookDecision::Block),
            Some(value) if value == "ask" => out.decision = Some(HookDecision::Ask),
            _ => {}
        },
    }

    // updatedInput: nested (PreToolUse) or top-level (engine); a null nested
    // value falls through to the top-level one.
    let updated_input = match hso.get("updatedInput") {
        Some(v) if !v.is_null() => Some(v),
        _ => parsed.get("updatedInput"),
    };
    if let Some(updated_input) = updated_input {
        out.updated_input = Some(updated_input.clone());
    }

    // updatedToolOutput: top-level (PostToolUse + engine).
    if let Some(updated_tool_output) = parsed.get("updatedToolOutput") {
        out.updated_tool_output = Some(updated_tool_output.clone());
    }

    // additionalContext: nested or top-level (engine) — model-visible appended context ONLY.
    if let Some(additional_context) = first_string(&[
        hso.get("additionalContext"),
        parsed.get("additionalContext"),
    ]) {
        out.additional_context = Some(additional_context);
    }

    // The ask/block REASON (`permissionDecisionReason`, or a legacy top-level `reason`) is a
    // SEPARATE channel from additionalContext — it drives the prompt / block message, and is NOT
    // appended as context, so the reason is never surfaced twice.
    if let Some(permission_reason) =
        first_string(&[hso.get("permissionDecisionReason"), parsed.get("reason")])
    {
        out.permission_reason = Some(permission_reason);
    }

    // An explicit `continue: true` paired with a non-whitespace top-level `reason` carries
    // user-only feedback for `UserPromptSubmit` when the hook does not block.
    let continue_true = parsed.get("continue") == Some(&Json::Bool(true));
    if !continue_false && out.decision != Some(HookDecision::Block) {
        let candidate = if continue_true {
            parsed.get("reason").and_then(Json::as_str)
        } else {
            parsed.get("continueReason").and_then(Json::as_str)
        };
        if let Some(reason) = candidate.filter(|reason| !trim_hook_text(reason).is_empty()) {
            out.continue_reason = Some(reason.clone());
        }
    }

    // systemMessage: top-level; `stopReason` (the halt explanation) is surfaced here too.
    let system_message = first_string(&[
        parsed.get("systemMessage"),
        if continue_false {
            parsed.get("stopReason")
        } else {
            None
        },
    ]);
    if let Some(system_message) = system_message {
        out.system_message = Some(system_message);
    }

    if let Some(worktree_path) = parsed.get("worktreePath").and_then(Json::as_str) {
        out.worktree_path = Some(worktree_path.clone());
    }
    bound_hook_outcome(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hooks::types::HookEvent;

    #[tokio::test]
    async fn drains_oversized_stdout_and_stderr_without_losing_exit_status() {
        let outcome = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            "cat >/dev/null; head -c 4194304 /dev/zero && head -c 4194304 /dev/zero >&2",
            &input(),
            None,
        )
        .await;
        assert_eq!(outcome.result, Some(HookResult::Success));
    }

    #[test]
    fn bounds_wire_context_and_reason_without_splitting_emoji() {
        let text = format!("head{}tail", "😀".repeat(25_000));
        let outcome = translate_hook_wire_output(&exact_object(&format!(
            r#"{{"decision":"block","additionalContext":"{text}","hookSpecificOutput":{{"permissionDecisionReason":"{text}"}}}}"#
        )));
        assert_eq!(outcome.decision, Some(HookDecision::Block));
        for (bounded, limit) in [
            (
                outcome.additional_context.unwrap(),
                MAX_HOOK_ADDITIONAL_CONTEXT_CHARS,
            ),
            (outcome.permission_reason.unwrap(), MAX_HOOK_MESSAGE_CHARS),
        ] {
            assert!(bounded.len_utf16() <= limit);
            let decoded = String::from_utf16(bounded.as_utf16()).unwrap();
            assert!(decoded.starts_with("head😀"));
            assert!(decoded.ends_with("😀tail"));
            assert!(decoded.contains(" chars truncated]"));
        }
    }

    fn exact_json(source: &str) -> Json {
        runtime_json::parse(&RuntimeString::from(source)).expect("valid exact runtime JSON")
    }

    fn exact_object(source: &str) -> RuntimeObject {
        exact_json(source)
            .as_object()
            .expect("expected a JSON object")
            .clone()
    }

    #[test]
    fn maps_continue_false_to_a_turn_halting_result_with_the_stop_reason_message() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"continue":false,"stopReason":"policy violation"}"#,
            )),
            HookOutcome {
                result: Some(HookResult::FailedAbort),
                system_message: Some(RuntimeString::from("policy violation")),
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn unwraps_hook_specific_output_additional_context_and_updated_input() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"hookEventName":"PreToolUse","additionalContext":"note","updatedInput":{"path":"x"}}}"#,
            )),
            HookOutcome {
                additional_context: Some(RuntimeString::from("note")),
                updated_input: Some(exact_json(r#"{"path":"x"}"#)),
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn maps_hso_permission_decision_allow_deny_ask_to_approve_block_ask() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"permissionDecision":"allow"}}"#,
            ))
            .decision,
            Some(HookDecision::Approve)
        );
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"permissionDecision":"deny"}}"#,
            ))
            .decision,
            Some(HookDecision::Block)
        );
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"permissionDecision":"ask"}}"#,
            ))
            .decision,
            Some(HookDecision::Ask)
        );
    }

    #[test]
    fn carries_an_ask_reason_into_the_separate_permission_reason_channel() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"permissionDecision":"ask","permissionDecisionReason":"confirm?"}}"#,
            )),
            HookOutcome {
                decision: Some(HookDecision::Ask),
                permission_reason: Some(RuntimeString::from("confirm?")),
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn leaves_cc_defer_as_a_no_op_no_engine_surface() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"permissionDecision":"defer"}}"#,
            ))
            .decision,
            None
        );
    }

    #[test]
    fn reads_top_level_updated_tool_output_post_tool_use() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(r#"{"updatedToolOutput":"replaced"}"#))
                .updated_tool_output,
            Some(exact_json(r#""replaced""#))
        );
    }

    #[test]
    fn honors_the_legacy_top_level_decision_plus_reason_form() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(r#"{"decision":"block","reason":"no"}"#)),
            HookOutcome {
                decision: Some(HookDecision::Block),
                permission_reason: Some(RuntimeString::from("no")),
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn routes_permission_decision_reason_to_the_permission_reason_channel_not_additional_context() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"blocked path"}}"#,
            )),
            HookOutcome {
                decision: Some(HookDecision::Block),
                permission_reason: Some(RuntimeString::from("blocked path")),
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn keeps_additional_context_and_permission_decision_reason_as_distinct_channels() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"hookSpecificOutput":{"permissionDecision":"ask","permissionDecisionReason":"why","additionalContext":"note"}}"#,
            )),
            HookOutcome {
                decision: Some(HookDecision::Ask),
                additional_context: Some(RuntimeString::from("note")),
                permission_reason: Some(RuntimeString::from("why")),
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn still_accepts_direct_engine_hook_outcome_fields() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(
                r#"{"result":"failed_abort","additionalContext":"x","systemMessage":"m"}"#,
            )),
            HookOutcome {
                result: Some(HookResult::FailedAbort),
                additional_context: Some(RuntimeString::from("x")),
                system_message: Some(RuntimeString::from("m")),
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn returns_an_empty_outcome_for_an_empty_object() {
        assert_eq!(
            translate_hook_wire_output(&RuntimeObject::new()),
            HookOutcome::default()
        );
    }

    #[test]
    fn extracts_continue_true_reason_into_user_only_continue_reason_channel() {
        let outcome = translate_hook_wire_output(&exact_object(
            r#"{"continue":true,"reason":"Reminder: check logs","systemMessage":"Hook active"}"#,
        ));
        assert_eq!(
            outcome,
            HookOutcome {
                continue_reason: Some(RuntimeString::from("Reminder: check logs")),
                permission_reason: Some(RuntimeString::from("Reminder: check logs")),
                system_message: Some(RuntimeString::from("Hook active")),
                additional_context: None,
                ..HookOutcome::default()
            }
        );
    }

    #[test]
    fn ignores_allow_reason_without_explicit_continue_true_or_when_whitespace_only() {
        assert_eq!(
            translate_hook_wire_output(&exact_object(r#"{"reason":"missing continue"}"#))
                .continue_reason,
            None
        );
        assert_eq!(
            translate_hook_wire_output(&exact_object(r#"{"continue":true}"#)).continue_reason,
            None
        );
        assert_eq!(
            translate_hook_wire_output(&exact_object(r#"{"continue":true,"reason":"   \t\n"}"#))
                .continue_reason,
            None
        );
        assert_eq!(
            translate_hook_wire_output(&exact_object(r#"{"continue":"true","reason":"not bool"}"#))
                .continue_reason,
            None
        );
    }

    #[test]
    fn block_decision_supersedes_continue_true_reason() {
        let outcome = translate_hook_wire_output(&exact_object(
            r#"{"continue":true,"decision":"block","reason":"slow down"}"#,
        ));
        assert_eq!(outcome.decision, Some(HookDecision::Block));
        assert_eq!(
            outcome.permission_reason,
            Some(RuntimeString::from("slow down"))
        );
        assert_eq!(outcome.continue_reason, None);
    }

    #[test]
    fn bounds_oversized_continue_reason_to_hook_message_limit() {
        let text = format!("head{}tail", "x".repeat(50_000));
        let outcome = translate_hook_wire_output(&exact_object(&format!(
            r#"{{"continue":true,"reason":"{text}"}}"#
        )));
        let bounded = outcome.continue_reason.expect("bounded continue_reason");
        assert!(bounded.len_utf16() <= MAX_HOOK_MESSAGE_CHARS);
        assert!(bounded.contains(" chars truncated]"));
    }

    fn input_with_cwd(cwd: &str) -> HookInput {
        HookInput {
            event: HookEvent::PreToolUse,
            cwd: RuntimeString::from(cwd),
            session_id: RuntimeString::from("s"),
            tool_name: None,
            tool_input: None,
            tool_result: None,
            error: None,
            is_interrupt: None,
            prompt: None,
            attachments: Vec::new(),
            message: None,
            agent_type: None,
            agent_id: None,
            trigger: None,
        }
    }

    fn input() -> HookInput {
        let dir = std::env::temp_dir().to_string_lossy().into_owned();
        input_with_cwd(&dir)
    }

    #[tokio::test]
    async fn translates_a_cc_shaped_stdout_into_a_hook_outcome() {
        let json = r#"{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"nope"}}"#;
        let r = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            &format!("cat >/dev/null; echo '{json}'"),
            &input(),
            None,
        )
        .await;
        assert_eq!(r.decision, Some(HookDecision::Block));
        assert_eq!(
            r.permission_reason.as_ref(),
            Some(&RuntimeString::from("nope"))
        );
        assert_eq!(r.result, Some(HookResult::Success));
    }

    #[tokio::test]
    async fn halts_the_turn_on_a_cc_continue_false() {
        let json = r#"{"continue":false,"stopReason":"stop now"}"#;
        let r = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            &format!("cat >/dev/null; echo '{json}'"),
            &input(),
            None,
        )
        .await;
        assert_eq!(r.result, Some(HookResult::FailedAbort));
        assert_eq!(
            r.system_message.as_ref(),
            Some(&RuntimeString::from("stop now"))
        );
    }

    #[tokio::test]
    async fn hook_stdin_uses_javascript_json_stringify_number_projection() {
        let mut hook_input = input();
        hook_input.tool_input = Some(
            runtime_json::parse(&RuntimeString::from(
                r#"{"unsafe":9007199254740993,"negativeZero":-0,"overflow":1e400}"#,
            ))
            .expect("valid runtime hook input"),
        );
        let outcome = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            r#"IFS= read -r payload; printf '{"updatedInput":%s}\n' "$payload""#,
            &hook_input,
            None,
        )
        .await;

        assert_eq!(
            outcome.updated_input.expect("echoed hook input")["toolInput"],
            exact_json(r#"{"unsafe":9007199254740992,"negativeZero":0,"overflow":null}"#,)
        );
    }

    #[tokio::test]
    async fn hook_stdout_json_parse_uses_javascript_number_semantics() {
        let outcome = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            r#"printf '%s\n' '{"updatedInput":{"unsafe":9007199254740993,"negativeZero":-0,"overflow":1e400}}'"#,
            &input(),
            None,
        )
        .await;
        let updated = outcome.updated_input.expect("trusted hook updated input");

        assert_eq!(updated["unsafe"], exact_json("9007199254740992"));
        let negative_zero = updated["negativeZero"].as_f64().unwrap();
        assert_eq!(negative_zero, 0.0);
        assert!(negative_zero.is_sign_negative());
        assert!(updated["overflow"].is_number());
        assert_eq!(updated["overflow"].as_f64(), Some(f64::INFINITY));
        // JSON.stringify(Infinity) renders "null" in JavaScript.
        assert_eq!(
            runtime_json::stringify(&updated["overflow"]),
            RuntimeString::from("null")
        );
    }

    #[tokio::test]
    async fn falls_back_to_the_exit_code_result_on_non_json_output() {
        assert_eq!(
            run_command_hook(
                &crate::runtime_process::test_runtime_process_context(),
                "echo not-json",
                &input(),
                None,
            )
            .await
            .result,
            Some(HookResult::Success)
        );
        assert_eq!(
            run_command_hook(
                &crate::runtime_process::test_runtime_process_context(),
                "echo not-json; exit 1",
                &input(),
                None,
            )
            .await
            .result,
            Some(HookResult::FailedContinue)
        );
    }

    #[test]
    fn decode_bounded_stderr_trims_incomplete_multibyte_tail_and_caps_at_4kib() {
        // 3-byte UTF-8 character cut after 1 or 2 bytes must drop the partial sequence.
        let mut cut_one = b"ok:".to_vec();
        cut_one.extend_from_slice(&"中".as_bytes()[..1]);
        let decoded = decode_bounded_stderr(&cut_one, true)
            .expect("non-empty prefix")
            .try_to_utf8()
            .unwrap();
        assert_eq!(decoded, "ok: [stderr truncated]");
        assert!(!decoded.contains('\u{FFFD}'));

        let mut cut_two = b"ok:".to_vec();
        cut_two.extend_from_slice(&"中".as_bytes()[..2]);
        let decoded = decode_bounded_stderr(&cut_two, true)
            .expect("non-empty prefix")
            .try_to_utf8()
            .unwrap();
        assert_eq!(decoded, "ok: [stderr truncated]");
        assert!(!decoded.contains('\u{FFFD}'));

        // 4-byte emoji cut after 3 bytes must drop the partial sequence.
        let mut cut_emoji = b"warn:".to_vec();
        cut_emoji.extend_from_slice(&"😀".as_bytes()[..3]);
        let decoded = decode_bounded_stderr(&cut_emoji, true)
            .expect("non-empty prefix")
            .try_to_utf8()
            .unwrap();
        assert_eq!(decoded, "warn: [stderr truncated]");
        assert!(!decoded.contains('\u{FFFD}'));

        // Oversized multi-byte stderr stays within 4 KiB on a valid UTF-8 boundary.
        let oversized_cjk = "中".repeat(2000);
        let capped = &oversized_cjk.as_bytes()[..MAX_HOOK_STDERR_BYTES];
        let decoded = decode_bounded_stderr(capped, true)
            .expect("bounded cjk stderr")
            .try_to_utf8()
            .unwrap();
        assert!(decoded.len() <= MAX_HOOK_STDERR_BYTES);
        assert!(decoded.ends_with(STDERR_TRUNCATED_SUFFIX));
        assert!(!decoded.contains('\u{FFFD}'));

        let oversized_emoji = "😀".repeat(1500);
        let capped = &oversized_emoji.as_bytes()[..MAX_HOOK_STDERR_BYTES];
        let decoded = decode_bounded_stderr(capped, true)
            .expect("bounded emoji stderr")
            .try_to_utf8()
            .unwrap();
        assert!(decoded.len() <= MAX_HOOK_STDERR_BYTES);
        assert!(decoded.ends_with(STDERR_TRUNCATED_SUFFIX));
        assert!(!decoded.contains('\u{FFFD}'));

        // Pure whitespace overflow remains empty rather than synthesizing a truncation marker.
        let spaces = vec![b' '; MAX_HOOK_STDERR_BYTES];
        assert_eq!(decode_bounded_stderr(&spaces, true), None);
    }

    #[tokio::test]
    async fn exit_2_with_non_empty_stderr_blocks_and_passes_reason() {
        let outcome = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            "printf '  policy denied: unsafe command  \\n' >&2; exit 2",
            &input(),
            None,
        )
        .await;
        assert_eq!(outcome.result, Some(HookResult::Success));
        assert_eq!(outcome.decision, Some(HookDecision::Block));
        assert_eq!(
            outcome.permission_reason,
            Some(RuntimeString::from("policy denied: unsafe command"))
        );
        assert_eq!(outcome.system_message, None);
        assert_eq!(outcome.failure_detail, None);
    }

    #[tokio::test]
    async fn exit_2_with_empty_or_whitespace_stderr_degrades_to_failed_continue() {
        for command in [
            "exit 2",
            "printf '   \\t\\n  ' >&2; exit 2",
            r#"printf '{"decision":"block"}\n'; printf '  \n' >&2; exit 2"#,
        ] {
            let outcome = run_command_hook(
                &crate::runtime_process::test_runtime_process_context(),
                command,
                &input(),
                None,
            )
            .await;
            assert_eq!(outcome.result, Some(HookResult::FailedContinue));
            assert_eq!(outcome.decision, None);
            assert_eq!(outcome.permission_reason, None);
            assert_eq!(outcome.system_message, None);
            let detail = outcome
                .failure_detail
                .expect("exit 2 without stderr must record diagnostic detail")
                .try_to_utf8()
                .unwrap();
            assert!(
                detail.contains("code 2") && detail.contains("stderr"),
                "unexpected exit 2 diagnostic: {detail}"
            );
        }
    }

    #[tokio::test]
    async fn captures_bounded_multibyte_stderr_from_command_hook_exceeding_4kib() {
        let cjk_chunk = "中".repeat(2000);
        let cmd_fail = format!("printf '%s' '{cjk_chunk}' >&2; exit 1");
        let failed = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            &cmd_fail,
            &input(),
            None,
        )
        .await;
        assert_eq!(failed.result, Some(HookResult::FailedContinue));
        assert_eq!(failed.decision, None);
        let detail = failed
            .failure_detail
            .expect("exit 1 diagnostic detail")
            .try_to_utf8()
            .unwrap();
        let stderr_part = detail
            .strip_prefix("hook exited with code 1: ")
            .expect("exit code prefix");
        assert!(stderr_part.len() <= MAX_HOOK_STDERR_BYTES);
        assert!(stderr_part.ends_with(STDERR_TRUNCATED_SUFFIX));
        assert!(!stderr_part.contains('\u{FFFD}'));

        let cmd_block = format!("printf '%s' '{cjk_chunk}' >&2; exit 2");
        let blocked = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            &cmd_block,
            &input(),
            None,
        )
        .await;
        assert_eq!(blocked.result, Some(HookResult::Success));
        assert_eq!(blocked.decision, Some(HookDecision::Block));
        let reason = blocked
            .permission_reason
            .expect("exit 2 blocking reason")
            .try_to_utf8()
            .unwrap();
        assert!(reason.len() <= MAX_HOOK_STDERR_BYTES);
        assert!(reason.ends_with(STDERR_TRUNCATED_SUFFIX));
        assert!(!reason.contains('\u{FFFD}'));
    }

    #[tokio::test]
    async fn records_diagnostics_for_timeout_nonzero_exit_missing_command_and_invalid_json() {
        let ctx = crate::runtime_process::test_runtime_process_context();

        // Timeout
        let timed_out = run_command_hook(&ctx, "sleep 5", &input(), Some(100)).await;
        assert_eq!(timed_out.result, Some(HookResult::FailedContinue));
        assert_eq!(timed_out.decision, None);
        assert_eq!(timed_out.system_message, None);
        assert_eq!(
            timed_out.failure_detail,
            Some(RuntimeString::from("hook timed out after 100ms"))
        );

        // Non-zero exit with stderr
        let exited_with_stderr = run_command_hook(
            &ctx,
            "echo 'connection refused' >&2; exit 1",
            &input(),
            None,
        )
        .await;
        assert_eq!(exited_with_stderr.result, Some(HookResult::FailedContinue));
        assert_eq!(exited_with_stderr.decision, None);
        assert_eq!(exited_with_stderr.system_message, None);
        assert_eq!(
            exited_with_stderr.failure_detail,
            Some(RuntimeString::from(
                "hook exited with code 1: connection refused"
            ))
        );

        // Non-zero exit without stderr
        let exited_quiet = run_command_hook(&ctx, "exit 3", &input(), None).await;
        assert_eq!(exited_quiet.result, Some(HookResult::FailedContinue));
        assert_eq!(
            exited_quiet.failure_detail,
            Some(RuntimeString::from("hook exited with code 3"))
        );

        // Missing command inside shell (exit 127 + shell stderr)
        let missing =
            run_command_hook(&ctx, "definitely_missing_hook_cmd_9f8e7d6c", &input(), None).await;
        assert_eq!(missing.result, Some(HookResult::FailedContinue));
        let missing_detail = missing
            .failure_detail
            .expect("missing command diagnostic")
            .try_to_utf8()
            .unwrap();
        assert!(
            missing_detail.starts_with("hook exited with code 127: "),
            "expected exit 127 with stderr, got: {missing_detail}"
        );

        // Malformed JSON object on stdout with exit 0 degrades safely and reports parse error
        let bad_json = run_command_hook(
            &ctx,
            r#"printf '%s\n' '{"decision":"block"'"#,
            &input(),
            None,
        )
        .await;
        assert_eq!(bad_json.result, Some(HookResult::FailedContinue));
        assert_eq!(bad_json.decision, None);
        assert_eq!(bad_json.system_message, None);
        let bad_json_detail = bad_json
            .failure_detail
            .expect("malformed JSON diagnostic")
            .try_to_utf8()
            .unwrap();
        assert!(
            bad_json_detail.starts_with("hook returned invalid JSON output: "),
            "unexpected malformed JSON diagnostic: {bad_json_detail}"
        );

        // Malformed JSON combined with non-zero exit + stderr preserves both causes
        let bad_json_nonzero = run_command_hook(
            &ctx,
            r#"printf '{broken'; echo 'partial trace' >&2; exit 1"#,
            &input(),
            None,
        )
        .await;
        assert_eq!(bad_json_nonzero.result, Some(HookResult::FailedContinue));
        let combined_detail = bad_json_nonzero
            .failure_detail
            .expect("combined failure diagnostic")
            .try_to_utf8()
            .unwrap();
        assert!(
            combined_detail.contains("hook exited with code 1: partial trace")
                && combined_detail.contains("hook returned invalid JSON output:"),
            "unexpected combined diagnostic: {combined_detail}"
        );
    }

    #[tokio::test]
    async fn stdout_overflow_records_diagnostic_while_preserving_exit_status() {
        let outcome = run_command_hook(
            &crate::runtime_process::test_runtime_process_context(),
            "cat >/dev/null; head -c 2621440 /dev/zero; exit 1",
            &input(),
            None,
        )
        .await;
        assert_eq!(outcome.result, Some(HookResult::FailedContinue));
        let detail = outcome
            .failure_detail
            .expect("stdout overflow diagnostic")
            .try_to_utf8()
            .unwrap();
        assert!(
            detail.contains("hook exited with code 1") && detail.contains("hook stdout exceeded"),
            "unexpected overflow diagnostic: {detail}"
        );
    }

    #[test]
    fn remote_uri_classification_distinguishes_ssh_from_local_and_windows_paths() {
        assert!(is_remote_cwd_uri("ssh://user@host/workspace/repo"));
        assert!(is_remote_cwd_uri("SSH://host:2222/srv/app"));
        assert!(is_remote_cwd_uri("wsl://Ubuntu/home/dev/repo"));
        assert!(!is_remote_cwd_uri("/workspace/repo"));
        assert!(!is_remote_cwd_uri(r"C:\work\repo"));
        assert!(!is_remote_cwd_uri("C:/work/repo"));
        assert!(!is_remote_cwd_uri("C://work/repo"));
        assert!(!is_remote_cwd_uri(r"\\server\share\repo"));
        assert!(!is_remote_cwd_uri(r"\\?\C:\work\repo"));
        assert!(!is_remote_cwd_uri("relative/path"));
    }

    /// Normalizes a filesystem path string for cross-platform test assertions:
    /// strips Windows verbatim prefixes (`\\?\`, `\\?\UNC\`), unifies Windows
    /// separators to `/`, collapses duplicate separators, lowercases Windows
    /// drive letters, and trims non-root trailing slashes. POSIX paths keep
    /// their original case sensitivity.
    fn normalize_path_for_comparison(raw: &str) -> String {
        let trimmed = raw.trim_end_matches(['\r', '\n']);

        let (is_unc, rest) = if let Some(after) = trimmed
            .strip_prefix(r"\\?\")
            .or_else(|| trimmed.strip_prefix("//?/"))
        {
            let bytes = after.as_bytes();
            if bytes.len() >= 4
                && bytes[0..3].eq_ignore_ascii_case(b"UNC")
                && matches!(bytes[3], b'\\' | b'/')
            {
                (true, &after[4..])
            } else {
                (false, after)
            }
        } else if let Some(after) = trimmed.strip_prefix(r"\\") {
            (true, after)
        } else if let Some(after) = trimmed.strip_prefix("//") {
            if after.starts_with('/') {
                (false, trimmed)
            } else {
                (true, after)
            }
        } else {
            (false, trimmed)
        };

        if is_unc {
            let unified = rest.replace('\\', "/");
            let segments: Vec<&str> = unified.split('/').filter(|s| !s.is_empty()).collect();
            return if segments.is_empty() {
                "//".to_string()
            } else {
                format!("//{}", segments.join("/"))
            };
        }

        let bytes = rest.as_bytes();
        let is_drive_path = bytes.len() >= 2
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && (bytes.len() == 2 || matches!(bytes[2], b'\\' | b'/'));

        if is_drive_path {
            let drive = (bytes[0] as char).to_ascii_lowercase();
            let tail = rest[2..].replace('\\', "/");
            let segments: Vec<&str> = tail.split('/').filter(|s| !s.is_empty()).collect();
            return if segments.is_empty() {
                if tail.starts_with('/') {
                    format!("{drive}:/")
                } else {
                    format!("{drive}:")
                }
            } else {
                format!("{drive}:/{}", segments.join("/"))
            };
        }

        let is_abs = rest.starts_with('/');
        let segments: Vec<&str> = rest.split('/').filter(|s| !s.is_empty()).collect();
        if is_abs {
            if segments.is_empty() {
                "/".to_string()
            } else {
                format!("/{}", segments.join("/"))
            }
        } else {
            segments.join("/")
        }
    }

    #[test]
    fn normalize_path_for_comparison_handles_posix_windows_and_unc_variants() {
        // POSIX normalization preserves case sensitivity and collapses trailing/duplicate slashes.
        assert_eq!(normalize_path_for_comparison("/tmp/alpha"), "/tmp/alpha");
        assert_eq!(normalize_path_for_comparison("/tmp/alpha/"), "/tmp/alpha");
        assert_eq!(
            normalize_path_for_comparison("/tmp//alpha///beta/"),
            "/tmp/alpha/beta"
        );
        assert_eq!(normalize_path_for_comparison("/"), "/");
        assert_eq!(normalize_path_for_comparison("///"), "/");
        assert_ne!(
            normalize_path_for_comparison("/tmp/Alpha"),
            normalize_path_for_comparison("/tmp/alpha")
        );

        // Windows drive paths: verbatim prefix, slash direction, drive letter case, trailing slash.
        let expected_win = normalize_path_for_comparison(r"C:\work\repo");
        assert_eq!(expected_win, "c:/work/repo");
        assert_eq!(
            normalize_path_for_comparison(r"\\?\C:\work\repo"),
            expected_win
        );
        assert_eq!(normalize_path_for_comparison("C:/work/repo"), expected_win);
        assert_eq!(
            normalize_path_for_comparison(r"\\?\c:\work\repo\"),
            expected_win
        );
        assert_eq!(
            normalize_path_for_comparison("c:/work//repo/"),
            expected_win
        );
        assert_eq!(
            normalize_path_for_comparison("//?/C:/work/repo/"),
            expected_win
        );
        assert_eq!(normalize_path_for_comparison(r"C:\"), "c:/");
        assert_eq!(normalize_path_for_comparison(r"\\?\c:\"), "c:/");
        assert_eq!(normalize_path_for_comparison("C:/"), "c:/");
        assert_ne!(
            normalize_path_for_comparison(r"C:\work\alpha"),
            normalize_path_for_comparison(r"C:\work\beta")
        );

        // Windows UNC paths: standard UNC vs verbatim \\?\UNC\ prefix and forward-slash UNC.
        let expected_unc = normalize_path_for_comparison(r"\\server\share\repo");
        assert_eq!(expected_unc, "//server/share/repo");
        assert_eq!(
            normalize_path_for_comparison(r"\\?\UNC\server\share\repo"),
            expected_unc
        );
        assert_eq!(
            normalize_path_for_comparison(r"\\?\unc\server\share\repo\"),
            expected_unc
        );
        assert_eq!(
            normalize_path_for_comparison("//server/share/repo/"),
            expected_unc
        );
        assert_eq!(
            normalize_path_for_comparison("//?/UNC/server/share/repo"),
            expected_unc
        );
        assert_eq!(
            normalize_path_for_comparison(r"\\server\share\"),
            normalize_path_for_comparison(r"\\?\UNC\server\share")
        );
        assert_ne!(
            normalize_path_for_comparison(r"\\server\share\alpha"),
            normalize_path_for_comparison(r"\\server\share\beta")
        );
    }

    #[tokio::test]
    async fn command_hook_binds_session_cwd_concurrently_across_projects() {
        let dir_a = tempfile::tempdir().expect("tempdir a");
        let dir_b = tempfile::tempdir().expect("tempdir b");
        std::fs::write(dir_a.path().join("marker.txt"), "project-alpha").unwrap();
        std::fs::write(dir_b.path().join("marker.txt"), "project-beta").unwrap();

        let ctx = crate::runtime_process::test_runtime_process_context();
        let input_a = input_with_cwd(&dir_a.path().to_string_lossy());
        let input_b = input_with_cwd(&dir_b.path().to_string_lossy());
        let cmd = r#"cat >/dev/null; marker="$(cat ./marker.txt)"; printf '%s' "$marker" > ./observed.txt; cwd_out="$(pwd -W 2>/dev/null || pwd -P)"; printf '{"additionalContext":"%s|%s"}\n' "$marker" "$cwd_out""#;

        let (out_a, out_b) = tokio::join!(
            run_command_hook(&ctx, cmd, &input_a, None),
            run_command_hook(&ctx, cmd, &input_b, None),
        );

        assert_eq!(out_a.result, Some(HookResult::Success));
        assert_eq!(out_b.result, Some(HookResult::Success));
        let canon_a = std::fs::canonicalize(dir_a.path()).unwrap();
        let canon_b = std::fs::canonicalize(dir_b.path()).unwrap();

        let ctx_a = out_a.additional_context.unwrap().try_to_utf8().unwrap();
        let ctx_b = out_b.additional_context.unwrap().try_to_utf8().unwrap();
        let (marker_a, cwd_a) = ctx_a
            .split_once('|')
            .expect("alpha hook output must contain marker|cwd");
        let (marker_b, cwd_b) = ctx_b
            .split_once('|')
            .expect("beta hook output must contain marker|cwd");

        assert_eq!(marker_a, "project-alpha");
        assert_eq!(marker_b, "project-beta");
        assert_eq!(
            std::fs::read_to_string(dir_a.path().join("observed.txt")).unwrap(),
            "project-alpha"
        );
        assert_eq!(
            std::fs::read_to_string(dir_b.path().join("observed.txt")).unwrap(),
            "project-beta"
        );

        let reported_canon_a = std::fs::canonicalize(cwd_a)
            .unwrap_or_else(|err| panic!("alpha hook reported invalid cwd `{cwd_a}`: {err}"));
        let reported_canon_b = std::fs::canonicalize(cwd_b)
            .unwrap_or_else(|err| panic!("beta hook reported invalid cwd `{cwd_b}`: {err}"));
        let norm_a = normalize_path_for_comparison(&reported_canon_a.to_string_lossy());
        let norm_b = normalize_path_for_comparison(&reported_canon_b.to_string_lossy());
        assert_eq!(
            norm_a,
            normalize_path_for_comparison(&canon_a.to_string_lossy()),
            "alpha hook cwd mismatch: raw={cwd_a}"
        );
        assert_eq!(
            norm_b,
            normalize_path_for_comparison(&canon_b.to_string_lossy()),
            "beta hook cwd mismatch: raw={cwd_b}"
        );
        assert_ne!(norm_a, norm_b, "concurrent hooks must not share one cwd");
    }

    #[tokio::test]
    async fn command_hook_follows_switched_session_cwd() {
        let dir_1 = tempfile::tempdir().expect("tempdir 1");
        let dir_2 = tempfile::tempdir().expect("tempdir 2");
        std::fs::write(dir_1.path().join("branch.txt"), "main-wt").unwrap();
        std::fs::write(dir_2.path().join("branch.txt"), "feature-wt").unwrap();

        let ctx = crate::runtime_process::test_runtime_process_context();
        let cmd = r#"cat >/dev/null; printf '{"additionalContext":"%s"}\n' "$(cat ./branch.txt)""#;

        let first = run_command_hook(
            &ctx,
            cmd,
            &input_with_cwd(&dir_1.path().to_string_lossy()),
            None,
        )
        .await;
        let second = run_command_hook(
            &ctx,
            cmd,
            &input_with_cwd(&dir_2.path().to_string_lossy()),
            None,
        )
        .await;

        assert_eq!(first.result, Some(HookResult::Success));
        assert_eq!(second.result, Some(HookResult::Success));
        assert_eq!(
            first.additional_context.unwrap().try_to_utf8().unwrap(),
            "main-wt"
        );
        assert_eq!(
            second.additional_context.unwrap().try_to_utf8().unwrap(),
            "feature-wt"
        );
    }

    #[tokio::test]
    async fn command_hook_omits_local_cwd_for_ssh_uri_without_failing() {
        let ctx = crate::runtime_process::test_runtime_process_context();
        let ssh_cwd = "ssh://dev@remote.example/srv/project";
        assert_eq!(
            resolve_hook_cwd(&RuntimeString::from(ssh_cwd)).await,
            Ok(HookCwdPlan::OmitLocalCwd)
        );
        let outcome = run_command_hook(
            &ctx,
            r#"payload="$(cat)"; case "$payload" in *"ssh://dev@remote.example/srv/project"*) printf '{"additionalContext":"ssh-ok"}\n' ;; *) exit 1 ;; esac"#,
            &input_with_cwd(ssh_cwd),
            None,
        )
        .await;
        assert_eq!(outcome.result, Some(HookResult::Success));
        assert_eq!(
            outcome.additional_context.unwrap().try_to_utf8().unwrap(),
            "ssh-ok"
        );
    }

    #[tokio::test]
    async fn command_hook_refuses_missing_or_file_cwd_without_falling_back() {
        let parent = tempfile::tempdir().expect("tempdir parent");
        let deleted = parent.path().join("deleted-worktree");
        std::fs::create_dir(&deleted).unwrap();
        std::fs::remove_dir(&deleted).unwrap();
        let sentinel = parent.path().join("must-not-be-created");
        let regular_file = parent.path().join("not-a-dir.txt");
        std::fs::write(&regular_file, "file").unwrap();

        let ctx = crate::runtime_process::test_runtime_process_context();
        let cmd = format!("touch '{}'", sentinel.display());

        let missing = run_command_hook(
            &ctx,
            &cmd,
            &input_with_cwd(&deleted.to_string_lossy()),
            None,
        )
        .await;
        assert_eq!(missing.result, Some(HookResult::FailedContinue));
        let missing_detail = missing
            .failure_detail
            .expect("missing cwd diagnostic")
            .try_to_utf8()
            .unwrap();
        assert!(
            missing_detail.contains("does not exist or is inaccessible"),
            "unexpected missing cwd diagnostic: {missing_detail}"
        );
        assert!(
            !sentinel.exists(),
            "hook must not execute in the parent process cwd when target cwd is missing"
        );

        let not_dir = run_command_hook(
            &ctx,
            &cmd,
            &input_with_cwd(&regular_file.to_string_lossy()),
            None,
        )
        .await;
        assert_eq!(not_dir.result, Some(HookResult::FailedContinue));
        let not_dir_detail = not_dir
            .failure_detail
            .expect("non-dir cwd diagnostic")
            .try_to_utf8()
            .unwrap();
        assert!(
            not_dir_detail.contains("not a directory"),
            "unexpected non-dir cwd diagnostic: {not_dir_detail}"
        );
        assert!(
            !sentinel.exists(),
            "hook must not execute when target cwd is a regular file"
        );
    }
}
