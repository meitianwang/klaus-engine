//! The Bash permission decision (legacy path). Splits a compound command into
//! subcommands and evaluates each
//! independently so a per-subcommand DENY beats a whole-command allow and a
//! whole-command allow cannot admit a trailing `&& rm -rf /`.

use crate::permission::bash::dangerous_removal::{
    check_dangerous_removal_in_cwd, expand_home, unquote,
};
use crate::permission::bash::match_rule::{
    match_bash_rule, strip_safe_wrappers, BashRuleEntry, RuleClass,
};
use crate::permission::bash::node_path;
use crate::permission::bash::split::{
    extract_output_redirections, is_unsafe_compound_command, literal_heredoc, split_bash_command,
};
use regex::Regex;
use std::sync::LazyLock;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BashDecision {
    Deny {
        rule: Option<BashRuleEntry>,
    },
    Allow {
        rule: Option<BashRuleEntry>,
    },
    Ask {
        from_rule: bool,
        dangerous_removal: bool,
    },
    Passthrough,
}

#[derive(Debug, Clone, Default)]
pub struct BashRuleSets {
    pub deny: Vec<BashRuleEntry>,
    pub allow: Vec<BashRuleEntry>,
    pub ask: Vec<BashRuleEntry>,
}

/// Options for [`evaluate_bash_command`]. The two probes are optional (`None` =
/// off).
pub struct BashDecisionOptions {
    pub cwd: String,
    pub writable_roots: Vec<String>,
    /// Absolute home directory, for the `~`/home check. Empty skips it.
    pub home_dir: Option<String>,
    /// Stage B read-only classifier: a subcommand known read-only → auto-allow.
    #[allow(clippy::type_complexity)]
    pub is_read_only_subcommand: Option<Box<dyn Fn(&str) -> bool + Send + Sync>>,
    /// True if the cwd looks like a bare/exploited git repo.
    pub is_cwd_bare_repo: Option<Box<dyn Fn() -> bool + Send + Sync>>,
}

impl BashDecisionOptions {
    pub fn new(cwd: impl Into<String>) -> Self {
        BashDecisionOptions {
            cwd: cwd.into(),
            writable_roots: Vec::new(),
            home_dir: None,
            is_read_only_subcommand: None,
            is_cwd_bare_repo: None,
        }
    }
}

/// Cap on subcommands analyzed by the security check (legacy path).
const MAX_SUBCOMMANDS: usize = 50;

/// Command-injection markers: their presence never auto-allows.
static INJECTION_MARKERS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\$\(|`|\$\{|<\(|>\(").unwrap());
static LEADING_WRAP: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[\s{`]+").unwrap());
static SINGLE_QUOTED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"'[^']*'").unwrap());
static BACKTICK_CMD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"`([^`]+)`").unwrap());
static LEADING_DOT_SLASH: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\.?/").unwrap());
static GIT_INTERNAL: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    vec![
        Regex::new(r"^HEAD$").unwrap(),
        Regex::new(r"^objects(?:/|$)").unwrap(),
        Regex::new(r"^refs(?:/|$)").unwrap(),
        Regex::new(r"^hooks(?:/|$)").unwrap(),
    ]
});

/// A delete action implies depth-first traversal, which disables pruning.
/// Match actions on the same invocation, not filenames, quoted text or siblings.
pub(crate) fn find_prunes_and_deletes(command: &str) -> bool {
    use crate::permission::bash::match_rule::strip_all_leading_env_vars;
    use crate::permission::shell_quote::{parse_with_env, ParseEntry};
    if !command.contains("find") {
        return false;
    }
    split_bash_command(command).into_iter().any(|part| {
        let stripped = strip_safe_wrappers(&strip_all_leading_env_vars(&part, None));
        let Ok(tokens) = parse_with_env(&stripped, &|name| Some(format!("${name}"))) else {
            return false;
        };
        let mut words = tokens.iter().filter_map(|entry| match entry {
            ParseEntry::Word(word) | ParseEntry::Glob(word) => Some(word.as_str()),
            _ => None,
        });
        for word in words.by_ref() {
            match word.rsplit('/').next() {
                Some("find" | "gfind") => break,
                Some("env" | "command" | "sudo" | "exec" | "--" | "!") => continue,
                _ if word.contains('=') || word.starts_with('-') => continue,
                _ => return false,
            }
        }
        let mut prune = false;
        let mut delete = false;
        while let Some(word) = words.next() {
            match word {
                "-prune" => prune = true,
                "-delete" => delete = true,
                "-name" | "-iname" | "-path" | "-ipath" | "-regex" | "-iregex" | "-lname"
                | "-ilname" | "-wholename" | "-iwholename" | "-printf" | "-fprint" | "-fprint0"
                | "-newer" | "-f" => {
                    words.next();
                }
                "-exec" | "-execdir" | "-ok" | "-okdir" => {
                    words.find(|arg| matches!(*arg, ";" | "+"));
                }
                _ => {}
            }
        }
        prune && delete
    })
}

pub fn evaluate_bash_command(
    command: &str,
    rules: &BashRuleSets,
    opts: &BashDecisionOptions,
) -> BashDecision {
    let home_dir = opts.home_dir.clone().unwrap_or_default();
    let projected = literal_heredoc(command);
    // Explicit restrictions on the original input operator still apply.
    let header = projected
        .as_ref()
        .and_then(|_| command.split_once('\n').map(|(line, _)| line));
    if let Some(rule) = header.and_then(|line| match_deny_ask(line, &rules.deny)) {
        return BashDecision::Deny { rule: Some(rule) };
    }
    let command = projected.as_deref().unwrap_or(command);

    // STEP A2: an unsafe compound cannot be safely SPLIT for auto-allow, but it
    // CAN be over-scanned for deny/ask (a conservative over-match is fail-safe).
    if is_unsafe_compound_command(command) {
        let subs = split_bash_command(command);
        let denied =
            match_deny_ask(command, &rules.deny).or_else(|| first_rule_match(&subs, &rules.deny));
        if let Some(rule) = denied {
            return BashDecision::Deny { rule: Some(rule) };
        }
        if header.is_some_and(|line| match_deny_ask(line, &rules.ask).is_some())
            || match_deny_ask(command, &rules.ask).is_some()
            || first_rule_match(&subs, &rules.ask).is_some()
        {
            return BashDecision::Ask {
                from_rule: true,
                dangerous_removal: false,
            };
        }
        if has_compound_dangerous_removal(&subs, &opts.cwd, &home_dir) {
            return BashDecision::Ask {
                from_rule: false,
                dangerous_removal: true,
            };
        }
        return BashDecision::Ask {
            from_rule: false,
            dangerous_removal: false,
        };
    }

    // STEP A3: injection markers anywhere auto-allow.
    let has_injection = INJECTION_MARKERS.is_match(command);

    // STEP D: split into subcommands; drop a `cd <cwd>` no-op.
    let subcommands: Vec<String> = split_bash_command(command)
        .into_iter()
        .filter(|s| !is_cd_to_cwd(s, &opts.cwd))
        .collect();
    if subcommands.is_empty() {
        return BashDecision::Passthrough;
    }

    // STEP D2: per-subcommand DENY scan over the FULL list.
    for sub in &subcommands {
        if let Some(rule) = match_deny_ask(sub, &rules.deny) {
            return BashDecision::Deny { rule: Some(rule) };
        }
    }

    if header.is_some_and(|line| match_deny_ask(line, &rules.ask).is_some()) {
        return BashDecision::Ask {
            from_rule: true,
            dangerous_removal: false,
        };
    }
    // STEP D2.5: a content-specific ASK rule forces ASK and is bypass-immune.
    for sub in &subcommands {
        if match_deny_ask(sub, &rules.ask).is_some() {
            return BashDecision::Ask {
                from_rule: true,
                dangerous_removal: false,
            };
        }
    }

    // STEP D2.7: catastrophic `rm`/`rmdir` forces ASK, ALLOW-RULE-immune.
    if has_compound_dangerous_removal(&subcommands, &opts.cwd, &home_dir) {
        return BashDecision::Ask {
            from_rule: false,
            dangerous_removal: true,
        };
    }

    // STEP D3: too many subcommands → unreliable analysis → ASK.
    if subcommands.len() > MAX_SUBCOMMANDS {
        return BashDecision::Ask {
            from_rule: false,
            dangerous_removal: false,
        };
    }

    // STEP E: structural cd gates.
    let cd_count = subcommands.iter().filter(|s| is_cd_command(s)).count();
    if cd_count > 1 {
        return BashDecision::Ask {
            from_rule: false,
            dangerous_removal: false,
        };
    }
    let compound_has_cd = cd_count > 0;
    let compound_has_git = subcommands.iter().any(|s| is_git_command(s));
    if compound_has_cd && compound_has_git {
        return BashDecision::Ask {
            from_rule: false,
            dangerous_removal: false,
        };
    }

    // STEP F: per-subcommand eval.
    let git_read_only_blocked =
        compound_has_git && opts.is_cwd_bare_repo.as_ref().map(|f| f()).unwrap_or(false);
    let is_read_only = |sub: &str| -> bool {
        if git_read_only_blocked && is_git_command(sub) {
            return false;
        }
        opts.is_read_only_subcommand
            .as_ref()
            .map(|f| f(sub))
            .unwrap_or(false)
    };
    let mut saw_ask = false;
    let mut saw_ask_from_rule = false;
    let mut saw_passthrough = false;
    for sub in &subcommands {
        match eval_subcommand(sub, rules, &is_read_only) {
            BashDecision::Deny { rule } => return BashDecision::Deny { rule },
            BashDecision::Ask { from_rule, .. } => {
                saw_ask = true;
                if from_rule {
                    saw_ask_from_rule = true;
                }
            }
            BashDecision::Passthrough => saw_passthrough = true,
            BashDecision::Allow { .. } => {}
        }
    }

    // STEP G: validate output-redirect targets on the ORIGINAL command.
    let redir = extract_output_redirections(command);
    let mut redirect_ask = redir.has_dangerous_redirection;
    if compound_has_cd && !redir.redirections.is_empty() {
        redirect_ask = true;
    }
    for r in &redir.redirections {
        if !is_inside_writable_roots(&r.target, &opts.cwd, &opts.writable_roots) {
            redirect_ask = true;
        }
        if compound_has_git && is_git_internal_path(&r.target) {
            redirect_ask = true;
        }
    }

    // STEP H: fold.
    // A following command could execute the data just written to disk.
    let writes_then_runs = projected.is_some()
        && subcommands.len() > 1
        && (!redir.redirections.is_empty()
            || command.split_ascii_whitespace().next() == Some("tee"));
    let block_allow = has_injection || redirect_ask || writes_then_runs;
    if !saw_ask && !saw_passthrough && !block_allow {
        return BashDecision::Allow { rule: None };
    }
    if saw_ask || saw_passthrough || block_allow {
        return BashDecision::Ask {
            from_rule: saw_ask_from_rule,
            dangerous_removal: false,
        };
    }
    BashDecision::Passthrough
}

/// Match `rule_set` against `s` directly OR after stripping a leading
/// brace-group / backtick / whitespace run.
fn match_unwrapped(s: &str, rule_set: &[BashRuleEntry]) -> Option<BashRuleEntry> {
    if let Some(rule) = match_bash_rule(s, rule_set, RuleClass::DenyAsk) {
        return Some(rule.clone());
    }
    let unwrapped = LEADING_WRAP.replace(s, "");
    if unwrapped.as_ref() != s {
        if let Some(rule) = match_bash_rule(&unwrapped, rule_set, RuleClass::DenyAsk) {
            return Some(rule.clone());
        }
    }
    None
}

/// Inner commands of backtick substitutions. Single-quoted spans are removed
/// first (a backtick inside single quotes is literal).
fn extract_backtick_commands(s: &str) -> Vec<String> {
    let unquoted = SINGLE_QUOTED.replace_all(s, " ");
    BACKTICK_CMD
        .captures_iter(&unquoted)
        .map(|c| c[1].trim().to_string())
        .collect()
}

/// Match a deny/ask rule set against `sub`, also trying a structurally-unwrapped
/// form and any backtick-substitution inner command.
fn match_deny_ask(sub: &str, rule_set: &[BashRuleEntry]) -> Option<BashRuleEntry> {
    if let Some(m) = match_unwrapped(sub, rule_set) {
        return Some(m);
    }
    for inner in extract_backtick_commands(sub) {
        if let Some(mi) = match_unwrapped(&inner, rule_set) {
            return Some(mi);
        }
    }
    None
}

/// First rule (deny or ask set) matching any of `subs`, or `None`.
fn first_rule_match(subs: &[String], rule_set: &[BashRuleEntry]) -> Option<BashRuleEntry> {
    subs.iter().find_map(|sub| match_deny_ask(sub, rule_set))
}

fn eval_subcommand(
    sub: &str,
    rules: &BashRuleSets,
    is_read_only: &dyn Fn(&str) -> bool,
) -> BashDecision {
    // Order is load-bearing: deny/ask BEFORE allow.
    if let Some(rule) = match_deny_ask(sub, &rules.deny) {
        return BashDecision::Deny { rule: Some(rule) };
    }
    if match_deny_ask(sub, &rules.ask).is_some() {
        return BashDecision::Ask {
            from_rule: true,
            dangerous_removal: false,
        };
    }
    if let Some(rule) = match_bash_rule(sub, &rules.allow, RuleClass::Allow) {
        return BashDecision::Allow {
            rule: Some(rule.clone()),
        };
    }
    if is_read_only(sub) {
        return BashDecision::Allow { rule: None };
    }
    BashDecision::Passthrough
}

fn normalized_tokens(sub: &str) -> Vec<String> {
    strip_safe_wrappers(sub.trim())
        .split_whitespace()
        .map(String::from)
        .collect()
}

fn is_cd_command(sub: &str) -> bool {
    let toks = normalized_tokens(sub);
    let w = toks.first().map(String::as_str).unwrap_or("");
    w == "cd" || w == "pushd" || w == "popd"
}

fn has_compound_dangerous_removal(subcommands: &[String], cwd: &str, home_dir: &str) -> bool {
    let mut effective_cwd = Some(cwd.to_string());
    for sub in subcommands {
        if check_dangerous_removal_in_cwd(sub, effective_cwd.as_deref(), cwd, home_dir).is_some() {
            return true;
        }
        if is_cd_command(sub) {
            effective_cwd = advance_effective_cwd(sub, effective_cwd.as_deref(), home_dir);
        }
    }
    false
}

fn advance_effective_cwd(sub: &str, current_cwd: Option<&str>, home_dir: &str) -> Option<String> {
    let toks = normalized_tokens(sub);
    let cmd = toks.first().map(String::as_str)?;
    if cmd == "popd" {
        return None;
    }
    let mut args = Vec::new();
    let mut positional_only = false;
    for tok in toks.iter().skip(1) {
        if !positional_only && tok == "--" {
            positional_only = true;
            continue;
        }
        if !positional_only && (tok == "-L" || tok == "-P") {
            continue;
        }
        if !positional_only && tok.starts_with('-') && tok != "-" {
            return None;
        }
        args.push(tok.as_str());
    }
    match (cmd, args.as_slice()) {
        ("cd", []) => (!home_dir.is_empty()).then(|| node_path::resolve(&[home_dir])),
        ("cd" | "pushd", ["-"]) => None,
        ("cd" | "pushd", [raw]) => {
            let unquoted = unquote(raw);
            if unquoted.is_empty() {
                return current_cwd.map(str::to_owned);
            }
            let expanded = expand_home(&unquoted, home_dir);
            if expanded.contains(['$', '`', '*', '?']) || expanded.starts_with('~') {
                return None;
            }
            if node_path::is_absolute(&expanded) {
                Some(node_path::resolve(&[&expanded]))
            } else {
                current_cwd.map(|base| node_path::resolve(&[base, &expanded]))
            }
        }
        _ => None,
    }
}

fn is_git_command(sub: &str) -> bool {
    let toks = normalized_tokens(sub);
    if toks.first().map(String::as_str) == Some("git") {
        return true;
    }
    toks.first().map(String::as_str) == Some("xargs") && toks.iter().any(|t| t == "git")
}

fn is_git_internal_path(path: &str) -> bool {
    let normalized = LEADING_DOT_SLASH.replace(path, "");
    GIT_INTERNAL.iter().any(|re| re.is_match(&normalized))
}

fn is_cd_to_cwd(sub: &str, cwd: &str) -> bool {
    let parts: Vec<&str> = sub.split_whitespace().collect();
    if parts.first() != Some(&"cd") || parts.len() != 2 {
        return false;
    }
    let target = parts[1];
    let abs = if node_path::is_absolute(target) {
        node_path::resolve(&[target])
    } else {
        node_path::resolve(&[cwd, target])
    };
    abs == node_path::resolve(&[cwd])
}

fn is_inside_writable_roots(target: &str, cwd: &str, writable_roots: &[String]) -> bool {
    let abs = if node_path::is_absolute(target) {
        node_path::resolve(&[target])
    } else {
        node_path::resolve(&[cwd, target])
    };
    let mut roots = vec![cwd.to_string()];
    roots.extend(writable_roots.iter().cloned());
    for root in roots {
        let r = node_path::resolve(&[&root]);
        // The separator has to come from the same dialect that produced `abs`, or the
        // prefix never matches on Windows and every root looks like it contains nothing.
        if abs == r || abs.starts_with(&format!("{r}{}", node_path::SEPARATOR)) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOME: &str = "/Users/alice";

    fn entry(content: &str) -> BashRuleEntry {
        BashRuleEntry {
            source: format!("Bash({content})"),
            content: Some(content.to_string()),
        }
    }

    fn sets(allow: &[&str], deny: &[&str], ask: &[&str]) -> BashRuleSets {
        BashRuleSets {
            allow: allow.iter().map(|c| entry(c)).collect(),
            deny: deny.iter().map(|c| entry(c)).collect(),
            ask: ask.iter().map(|c| entry(c)).collect(),
        }
    }

    fn opts() -> BashDecisionOptions {
        BashDecisionOptions {
            cwd: "/work".into(),
            writable_roots: Vec::new(),
            home_dir: Some(HOME.into()),
            is_read_only_subcommand: None,
            is_cwd_bare_repo: None,
        }
    }

    #[test]
    fn quoted_heredoc_data_is_not_a_command_or_an_output_target() {
        let mut options = opts();
        options.is_read_only_subcommand = Some(Box::new(
            crate::permission::bash::readonly::is_read_only_command,
        ));
        let rules = sets(&["git commit", "tee"], &["restricted"], &["review"]);
        for header in [
            "cat <<'END'",
            "cat <<-\"END\"",
            "cat > note <<'END'",
            "cat <<'END' >> note",
            "git commit -F - <<'END'",
            "tee note <<\\END",
        ] {
            let end = if header.contains("<<-") {
                "\tEND"
            } else {
                "END"
            };
            let command =
                format!("{header}\nrestricted\nreview\n$(text) > /outside\nrm -rf /\n{end}");
            assert!(
                matches!(
                    evaluate_bash_command(&command, &rules, &options),
                    BashDecision::Allow { .. }
                ),
                "{header}"
            );
            let tail = format!("{command}\nrestricted");
            assert!(matches!(
                evaluate_bash_command(&tail, &rules, &options),
                BashDecision::Deny { .. }
            ));
        }
        for command in [
            "cat <<EOF\ndata\nEOF",
            "cat <<'END'\ndata",
            "sh <<'END'\ndata\nEND",
            "cat <<'END' > /outside\ndata\nEND",
            "cat > file <<'END'\ndata\nEND\nsh file",
            "tee\tfile <<'END'\ndata\nEND\nsh file",
            "cat <<'A' <<'B'\nx\nA\ny\nB",
        ] {
            assert!(
                !matches!(
                    evaluate_bash_command(
                        command,
                        &sets(&["cat", "sh", "tee"], &[], &[]),
                        &options
                    ),
                    BashDecision::Allow { .. }
                ),
                "{command}"
            );
        }
    }

    #[test]
    fn indirect_prefix_grants_do_not_skip_normal_review() {
        let command = "xargs touch";
        assert_eq!(
            evaluate_bash_command(command, &sets(&["touch"], &[], &[]), &opts()),
            BashDecision::Ask {
                from_rule: false,
                dangerous_removal: false
            }
        );
        assert!(matches!(
            evaluate_bash_command(command, &sets(&["xargs"], &["touch"], &[]), &opts()),
            BashDecision::Deny { .. }
        ));
        assert!(matches!(
            evaluate_bash_command(command, &sets(&["xargs"], &[], &["touch"]), &opts()),
            BashDecision::Ask {
                from_rule: true,
                ..
            }
        ));
        assert!(matches!(
            evaluate_bash_command("xargs rm -rf /", &sets(&["xargs"], &[], &[]), &opts()),
            BashDecision::Ask {
                dangerous_removal: true,
                ..
            }
        ));
    }

    #[test]
    fn dangerous_removal_ask_even_with_allow_rule() {
        let d = evaluate_bash_command("rm -rf /", &sets(&["rm"], &[], &[]), &opts());
        assert_eq!(
            d,
            BashDecision::Ask {
                from_rule: false,
                dangerous_removal: true
            }
        );
    }

    #[test]
    fn deny_rule_wins_over_dangerous_removal() {
        let d = evaluate_bash_command("rm -rf /", &sets(&[], &["rm"], &[]), &opts());
        assert!(matches!(d, BashDecision::Deny { .. }));
    }

    #[test]
    fn dangerous_removal_inside_unsafe_compound() {
        let d = evaluate_bash_command("(rm -rf /)", &sets(&[], &[], &[]), &opts());
        assert_eq!(
            d,
            BashDecision::Ask {
                from_rule: false,
                dangerous_removal: true
            }
        );
    }

    #[test]
    fn safe_rm_allowed_by_rule() {
        let d = evaluate_bash_command("rm -rf ./build", &sets(&["rm"], &[], &[]), &opts());
        assert!(matches!(d, BashDecision::Allow { .. }));
    }

    #[test]
    fn compound_cd_tracks_effective_cwd_for_working_dir_removal_guard() {
        let mut deep_opts = opts();
        deep_opts.cwd = "/work/project/checkout".into();
        let allow_cd_rm = sets(&["cd *", "rm *"], &[], &[]);

        // `cd build && rm -rf ..` resolves `..` from `/work/project/checkout/build`
        // back to `/work/project/checkout` (the session's working directory itself)
        // and must prompt even when `cd *` and `rm *` are allowed.
        assert_eq!(
            evaluate_bash_command("cd build && rm -rf ..", &allow_cd_rm, &deep_opts),
            BashDecision::Ask {
                from_rule: false,
                dangerous_removal: true,
            }
        );

        // `rm -rf ..` or `cd .. && rm -rf .` removes an ancestor of the working
        // directory, destroying `/work/project/checkout` along with it.
        assert_eq!(
            evaluate_bash_command("rm -rf ..", &allow_cd_rm, &deep_opts),
            BashDecision::Ask {
                from_rule: false,
                dangerous_removal: true,
            }
        );
        assert_eq!(
            evaluate_bash_command("cd .. && rm -rf .", &allow_cd_rm, &deep_opts),
            BashDecision::Ask {
                from_rule: false,
                dangerous_removal: true,
            }
        );

        // Conversely, `cd build && rm -rf .` only cleans the child `build`
        // directory and must not misfire the working-directory guard.
        assert!(matches!(
            evaluate_bash_command("cd build && rm -rf .", &allow_cd_rm, &deep_opts),
            BashDecision::Allow { .. }
        ));

        // An unresolvable `cd -` followed by relative `rm` fails closed.
        assert_eq!(
            evaluate_bash_command("cd - && rm -rf .", &allow_cd_rm, &deep_opts),
            BashDecision::Ask {
                from_rule: false,
                dangerous_removal: true,
            }
        );
    }
}
