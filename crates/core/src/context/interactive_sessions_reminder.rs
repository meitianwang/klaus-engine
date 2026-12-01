//! Request-time reminder surfacing live retained interactive terminal sessions
//! so the model can continue driving them with `write_stdin` even after earlier
//! `exec_command` tool results have scrolled away or been compacted.

use async_trait::async_trait;

use crate::command_runtime::interactive::SessionListEntry;
use crate::runtime_values::RuntimeString;
use crate::types::reminder::{ReminderContext, ReminderProvider, RequestReminder};

pub const INTERACTIVE_SHELL_SESSIONS_REMINDER_NAME: &str = "interactive-shell-sessions";
const MAX_COMMAND_PREVIEW_CHARS: usize = 120;
const MAX_LISTED_SESSIONS: usize = 16;

struct InteractiveSessionsReminderProvider<F> {
    list_sessions: F,
}

fn compact_command_preview(raw: &RuntimeString) -> String {
    let text = String::from_utf8_lossy(&raw.to_node_utf8()).into_owned();
    let single_line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.is_empty() {
        return "(interactive shell)".to_string();
    }
    let mut chars = single_line.chars();
    let head: String = chars.by_ref().take(MAX_COMMAND_PREVIEW_CHARS).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

pub fn format_interactive_sessions_reminder(entries: &[SessionListEntry]) -> Option<RuntimeString> {
    let live: Vec<&SessionListEntry> = entries.iter().filter(|entry| !entry.exited).collect();
    if live.is_empty() {
        return None;
    }
    let mut lines = Vec::with_capacity(live.len().min(MAX_LISTED_SESSIONS) + 2);
    lines.push(format!(
        "{} active interactive terminal session(s) retained in this session (interact or poll with `write_stdin` using `sessionId`):",
        live.len()
    ));
    for entry in live.iter().take(MAX_LISTED_SESSIONS) {
        let mode = match (entry.terminal, entry.terminal_size) {
            (true, Some(size)) => format!("tty {}x{}", size.cols, size.rows),
            (true, None) => "tty".to_string(),
            (false, _) => "pipe".to_string(),
        };
        let preview = compact_command_preview(&entry.command);
        let id = String::from_utf8_lossy(&entry.id.to_node_utf8()).into_owned();
        lines.push(format!("- sessionId={id} ({mode}): {preview}"));
    }
    if live.len() > MAX_LISTED_SESSIONS {
        lines.push(format!(
            "- …and {} more active session(s)",
            live.len() - MAX_LISTED_SESSIONS
        ));
    }
    Some(RuntimeString::from_utf8(&lines.join("\n")))
}

#[async_trait]
impl<F> ReminderProvider for InteractiveSessionsReminderProvider<F>
where
    F: Fn() -> Vec<SessionListEntry> + Send + Sync,
{
    fn request_refresh(&self) -> Option<RequestReminder> {
        Some(RequestReminder {
            name: INTERACTIVE_SHELL_SESSIONS_REMINDER_NAME,
            required_tool: "write_stdin",
            allow_deferred_tool: true,
        })
    }

    async fn reminder(&self, _ctx: &ReminderContext) -> Option<RuntimeString> {
        let entries = (self.list_sessions)();
        format_interactive_sessions_reminder(&entries)
    }
}

pub fn create_interactive_sessions_reminder_provider<F>(list_sessions: F) -> impl ReminderProvider
where
    F: Fn() -> Vec<SessionListEntry> + Send + Sync + 'static,
{
    InteractiveSessionsReminderProvider { list_sessions }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command_runtime::interactive::TerminalOptions;

    #[test]
    fn empty_or_exited_sessions_produce_no_reminder() {
        assert_eq!(format_interactive_sessions_reminder(&[]), None);
        assert_eq!(
            format_interactive_sessions_reminder(&[SessionListEntry {
                id: RuntimeString::from("sess-1"),
                command: RuntimeString::from("python3 -i"),
                exited: true,
                exit_code: Some(0),
                terminal: true,
                terminal_size: None,
            }]),
            None
        );
    }

    #[test]
    fn formats_live_sessions_with_mode_and_compact_command_preview() {
        let rendered = format_interactive_sessions_reminder(&[
            SessionListEntry {
                id: RuntimeString::from("sess-a"),
                command: RuntimeString::from("python3   -i\nprint('hi')"),
                exited: false,
                exit_code: None,
                terminal: true,
                terminal_size: Some(TerminalOptions {
                    cols: 120,
                    rows: 40,
                }),
            },
            SessionListEntry {
                id: RuntimeString::from("sess-b"),
                command: RuntimeString::from("cat"),
                exited: false,
                exit_code: None,
                terminal: false,
                terminal_size: None,
            },
        ])
        .expect("live sessions render");
        let text = String::from_utf8_lossy(&rendered.to_node_utf8()).into_owned();
        assert!(text.contains("2 active interactive terminal session(s)"));
        assert!(text.contains("- sessionId=sess-a (tty 120x40): python3 -i print('hi')"));
        assert!(text.contains("- sessionId=sess-b (pipe): cat"));
    }
}
