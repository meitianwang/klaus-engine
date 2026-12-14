//! Cross-platform shell invocation and process-tree termination.
//!
//! The engine runs a model-supplied shell command. On macOS/Linux that is
//! `bash -c <command>`; on Windows there is no bash, so the command runs through
//! PowerShell (preferred) or cmd:
//!
//!  - Windows shell preference: pwsh (PowerShell Core 7+) -> powershell (Windows
//!    PowerShell 5.1) -> cmd.exe. Overridable via `KLAUS_SHELL`.
//!  - PowerShell flags: `-NoProfile -NonInteractive -Command <command>` with the
//!    command passed as a SINGLE argv element (PowerShell parses it; no manual
//!    quoting). A UTF-8 console-encoding line is prepended so non-ASCII output is
//!    not mangled.
//!  - cmd fallback: `/c <command>`.
//!  - Tree kill: Windows has no POSIX process groups, so the whole tree is reaped
//!    with `taskkill /PID <pid> /T /F` (signal ignored). On Unix the detached
//!    process group is signalled (`kill(-pid)`), falling back to the child.
//!
//! These are all standard, documented OS idioms.

use crate::context::env_info::{current_platform, Platform};
use crate::runtime_process::{RuntimeEnv, RuntimeProcessController, RuntimeSignal};
use crate::runtime_values::RuntimeString;
use std::collections::HashMap;
use std::sync::Mutex;

/// A snapshot of environment variables (name -> value). Mirrors the shape used
/// by the OS environment; a missing key is simply an absent entry.
pub type Env = HashMap<String, String>;

/// Force UTF-8 console output (idempotent, best-effort). PowerShell 7+ (pwsh)
/// already defaults to UTF-8, but Windows PowerShell 5.1 emits in the legacy OEM
/// code page, so non-ASCII (e.g. CJK) output would be mojibake when decoded as
/// UTF-8. Setting `[Console]::OutputEncoding` makes PowerShell *emit* UTF-8 on
/// both editions. This single knob also governs how PowerShell decodes a native
/// command's stdout, so UTF-8-emitting tools come through correctly.
const POWERSHELL_UTF8_PREFIX: &str =
    "try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch {}\n";

/// PowerShell does NOT propagate a native command's non-zero exit code as the
/// process exit code unless the script explicitly `exit`s with it — so
/// `powershell -Command \"some-failing.exe\"` would otherwise exit 0. Append an
/// exit-code resolver that prefers the last native exit code, else maps the
/// success flag `$?` to 0/1, then exits with it (works around the 5.1 quirk where
/// a cmdlet error leaves `$LASTEXITCODE` stale).
const POWERSHELL_EXITCODE_SUFFIX: &str =
    "\n$__ae_ec = if ($null -ne $LASTEXITCODE) { $LASTEXITCODE } elseif ($?) { 0 } else { 1 }\nexit $__ae_ec";

/// Environment variable used on Windows to deliver a POSIX shell command to
/// native `bash.exe` (Git for Windows / MSYS / Cygwin) without crossing the
/// Cygwin runtime's ~8 KB quoted-argument truncation or newline word-splitting.
pub const WINDOWS_BASH_COMMAND_ENV_VAR: &str = "KLAUS_SHELL_COMMAND";

/// Runner passed via `-c` when [`WINDOWS_BASH_COMMAND_ENV_VAR`] carries the
/// command. `unset` shares the command's first line so `$LINENO` stays 1-based
/// and child processes do not inherit the variable; `--` prevents a leading `-`
/// in the command from being parsed as an `eval` option.
pub const WINDOWS_BASH_ENV_RUNNER: &str = ": \"${KLAUS_SHELL_COMMAND?klaus: missing KLAUS_SHELL_COMMAND}\"; eval -- \"unset KLAUS_SHELL_COMMAND; $KLAUS_SHELL_COMMAND\"";

/// Environment variable that disables PowerShell 7 (`pwsh`) startup telemetry.
pub const POWERSHELL_TELEMETRY_OPTOUT_ENV_VAR: &str = "POWERSHELL_TELEMETRY_OPTOUT";

/// Well-known absolute fallbacks when a shell is not found on PATH.
fn well_known(bin: &str) -> &'static [&'static str] {
    match bin {
        // Git for Windows ships a full MSYS bash with coreutils (ls/grep/sed/cat/…),
        // so the agent's POSIX commands run natively.
        "bash.exe" => &[
            "C:\\Program Files\\Git\\bin\\bash.exe",
            "C:\\Program Files\\Git\\usr\\bin\\bash.exe",
            "C:\\Program Files (x86)\\Git\\bin\\bash.exe",
        ],
        "pwsh.exe" => &["C:\\Program Files\\PowerShell\\7\\pwsh.exe"],
        "powershell.exe" => &["C:\\Windows\\System32\\WindowsPowerShell\\v1.0\\powershell.exe"],
        _ => &[],
    }
}

/// The classified kind of the resolved shell executable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellKind {
    Bash,
    Pwsh,
    Powershell,
    Cmd,
}

/// A resolved shell: the executable to run plus its classified kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShellResolution {
    /// Executable path (or bare name to be resolved by the OS at spawn time).
    pub path: String,
    pub kind: ShellKind,
}

/// Classify an override shell path by its basename.
fn classify_shell(p: &str) -> ShellKind {
    let lower = p.to_lowercase();
    let normalized = lower.replace('\\', "/");
    let base = normalized.rsplit('/').next().unwrap_or(lower.as_str());
    if base.starts_with("pwsh") {
        ShellKind::Pwsh
    } else if base.starts_with("powershell") {
        ShellKind::Powershell
    } else if base.starts_with("cmd") {
        ShellKind::Cmd
    } else {
        ShellKind::Bash
    }
}

/// A snapshot of the current process environment.
pub fn process_env() -> Env {
    std::env::vars().collect()
}

/// True when `env` already defines `name` under ASCII case-insensitive lookup.
pub(crate) fn env_has_key_ignore_ascii_case(env: &Env, name: &str) -> bool {
    env.keys().any(|key| key.eq_ignore_ascii_case(name))
}

/// True when `env` already defines `name` under ASCII case-insensitive lookup.
pub(crate) fn runtime_env_has_key_ignore_ascii_case(env: &RuntimeEnv, name: &str) -> bool {
    let target = name.as_bytes();
    env.entries().any(|(key, _)| {
        let units = key.as_utf16();
        units.len() == target.len()
            && units.iter().zip(target.iter()).all(|(&unit, &expected)| {
                unit <= u16::from(u8::MAX) && (unit as u8).eq_ignore_ascii_case(&expected)
            })
    })
}

/// Default shell environment variable to inject for `shell_kind` when the host
/// environment does not already define it (case-insensitively).
pub(crate) fn shell_default_env_var(
    shell_kind: ShellKind,
    host_env: &Env,
) -> Option<(&'static str, &'static str)> {
    if shell_kind == ShellKind::Pwsh
        && !env_has_key_ignore_ascii_case(host_env, POWERSHELL_TELEMETRY_OPTOUT_ENV_VAR)
    {
        Some((POWERSHELL_TELEMETRY_OPTOUT_ENV_VAR, "1"))
    } else {
        None
    }
}

/// Locate a native POSIX bash (Git for Windows / MSYS) on Windows, or `None`.
///
/// Inbox WSL launcher stubs (`System32\bash.exe`, `Sysnative\bash.exe`,
/// `SysWOW64\bash.exe`, and `Microsoft\WindowsApps\bash.exe` Store aliases) are
/// intentionally excluded: on hosts without an installed Linux distribution they
/// exit non-zero immediately, and on hosts with one they enter a separate Linux
/// guest filesystem instead of the Windows workspace environment.
pub fn find_windows_bash(env: &Env) -> Option<String> {
    find_windows_bash_with(env, bin_exists)
}

/// [`find_windows_bash`] with the presence probe supplied; see [`BinExists`].
pub(crate) fn find_windows_bash_with(env: &Env, exists: BinExists) -> Option<String> {
    which_windows_filtered(exists, "bash.exe", env, |path| !is_wsl_bash_stub(path, env))
}

/// True when `path` points to a Windows WSL launcher or Store execution alias
/// rather than a native Windows POSIX shell such as Git for Windows / MSYS.
pub(crate) fn is_wsl_bash_stub(path: &std::path::Path, env: &Env) -> bool {
    let raw = path.to_string_lossy();
    let normalized = raw
        .replace('\\', "/")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    let base = normalized.rsplit('/').next().unwrap_or("");
    if base != "bash.exe" && base != "bash" {
        return false;
    }
    if normalized.contains("/microsoft/windowsapps/") {
        return true;
    }
    for suffix in [
        "/windows/system32/bash.exe",
        "/windows/system32/bash",
        "/windows/syswow64/bash.exe",
        "/windows/syswow64/bash",
        "/windows/sysnative/bash.exe",
        "/windows/sysnative/bash",
    ] {
        if normalized.ends_with(suffix) {
            return true;
        }
    }
    let system_root = env
        .iter()
        .find_map(|(key, value)| {
            (key.eq_ignore_ascii_case("SystemRoot") || key.eq_ignore_ascii_case("windir"))
                .then_some(value.as_str())
        })
        .filter(|value| !value.is_empty());
    if let Some(root) = system_root {
        let root_norm = root
            .replace('\\', "/")
            .trim_end_matches('/')
            .to_ascii_lowercase();
        for sub in ["system32", "syswow64", "sysnative"] {
            if normalized == format!("{root_norm}/{sub}/bash.exe")
                || normalized == format!("{root_norm}/{sub}/bash")
            {
                return true;
            }
        }
    }
    false
}

/// Whether a candidate executable is present.
///
/// A seam, because the well-known fallbacks below are real absolute paths: on any Windows
/// box with Git for Windows installed, "nothing is installed anywhere" is unreachable
/// through the environment alone, and a test that only empties `Path` still resolves a
/// bash. Production always passes [`bin_exists`].
pub(crate) type BinExists = fn(&std::path::Path) -> bool;

pub(crate) fn bin_exists(path: &std::path::Path) -> bool {
    path.exists()
}

/// Locate `bin` on the Windows PATH (× known fallbacks). Pure, synchronous.
fn which_windows(exists: BinExists, bin: &str, env: &Env) -> Option<String> {
    which_windows_filtered(exists, bin, env, |_| true)
}

fn which_windows_filtered<F>(exists: BinExists, bin: &str, env: &Env, accept: F) -> Option<String>
where
    F: Fn(&std::path::Path) -> bool,
{
    let path_var = env
        .get("Path")
        .or_else(|| env.get("PATH"))
        .or_else(|| {
            env.iter()
                .find_map(|(key, value)| key.eq_ignore_ascii_case("Path").then_some(value))
        })
        .map(String::as_str)
        .unwrap_or("");
    for dir in path_var.split(';') {
        let dir = dir.trim().trim_matches('"');
        if dir.is_empty() {
            continue;
        }
        let full = std::path::Path::new(dir).join(bin);
        if exists(&full) && accept(&full) {
            return Some(full.to_string_lossy().into_owned());
        }
    }
    for wk in well_known(bin) {
        let full = std::path::Path::new(wk);
        if exists(full) && accept(full) {
            return Some((*wk).to_string());
        }
    }
    None
}

/// Memoized Windows-shell resolution (first call wins, until reset).
static CACHED_WINDOWS_SHELL: Mutex<Option<ShellResolution>> = Mutex::new(None);

/// Resolve the Windows shell. Order matters for FIDELITY: the model writes POSIX
/// shell (bash) for the `bash` tool, and bash/PowerShell are not interchangeable
/// (`&&`, `ls -la`, `grep`, `$(...)`, `export`, text-vs-object pipes all differ).
/// So native POSIX bash (Git for Windows / MSYS) is preferred while WSL launcher
/// stubs (`System32\bash.exe`, `WindowsApps\bash.exe`) are skipped. Only when no
/// native bash is installed does it fall back to PowerShell -> cmd, a DEGRADED
/// mode where bash-specific syntax may fail. A `KLAUS_SHELL` override wins over
/// all of it. Memoized.
pub fn resolve_windows_shell(env: &Env) -> ShellResolution {
    let mut guard = CACHED_WINDOWS_SHELL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if let Some(cached) = guard.as_ref() {
        return cached.clone();
    }
    let resolved = compute_windows_shell(bin_exists, env);
    *guard = Some(resolved.clone());
    resolved
}

/// The uncached resolution body.
fn compute_windows_shell(exists: BinExists, env: &Env) -> ShellResolution {
    if let Some(override_path) = env.get("KLAUS_SHELL") {
        if !override_path.is_empty() {
            return ShellResolution {
                path: override_path.clone(),
                kind: classify_shell(override_path),
            };
        }
    }
    // 1) Native Windows POSIX bash (git-bash / MSYS) — full POSIX fidelity.
    if let Some(bash) = find_windows_bash_with(env, exists) {
        return ShellResolution {
            path: bash,
            kind: ShellKind::Bash,
        };
    }
    // 2) PowerShell (degraded for bash syntax), preferring PS 7 (pwsh).
    if let Some(pwsh) = which_windows(exists, "pwsh.exe", env) {
        return ShellResolution {
            path: pwsh,
            kind: ShellKind::Pwsh,
        };
    }
    if let Some(powershell) = which_windows(exists, "powershell.exe", env) {
        return ShellResolution {
            path: powershell,
            kind: ShellKind::Powershell,
        };
    }
    // 3) Last resort: cmd.exe (always present). %ComSpec% points at it.
    let path = env
        .get("ComSpec")
        .cloned()
        .unwrap_or_else(|| "cmd.exe".to_string());
    ShellResolution {
        path,
        kind: ShellKind::Cmd,
    }
}

/// Reset the memoized Windows shell (tests).
pub fn reset_shell_cache() {
    *CACHED_WINDOWS_SHELL
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = None;
}

/// True when a Windows shell path refers to a native Windows POSIX `bash`/`sh`
/// (Git for Windows, MSYS2, Cygwin) whose command should travel in
/// [`WINDOWS_BASH_COMMAND_ENV_VAR`] rather than `argv`. WSL launcher stubs and
/// Store execution aliases do not forward arbitrary Windows environment
/// variables into the guest and therefore keep direct `-c` argv delivery.
pub fn uses_windows_bash_env_transport(shell_path: &str, env: &Env) -> bool {
    let normalized = shell_path
        .replace('\\', "/")
        .trim_end_matches('/')
        .to_ascii_lowercase();
    let base = normalized.rsplit('/').next().unwrap_or("");
    if !matches!(base, "bash.exe" | "bash" | "sh.exe" | "sh") {
        return false;
    }
    if normalized
        .split('/')
        .any(|segment| segment == "windowsapps")
    {
        return false;
    }
    !is_wsl_bash_stub(std::path::Path::new(shell_path), env)
}

/// Options for [`build_shell_invocation`] and [`build_shell_invocation_plan`].
#[derive(Default)]
pub struct BuildShellOptions {
    /// Defaults to the current process platform.
    pub platform: Option<Platform>,
    /// Override the Windows shell resolver (tests / custom shells).
    pub resolve_shell: Option<Box<dyn Fn() -> ShellResolution>>,
    /// Optional host environment snapshot used for WSL stub classification.
    pub env: Option<Env>,
}

/// Concrete shell argv plus any environment variable required for invocation
/// (such as command transport for native Windows bash or default flags like
/// `POWERSHELL_TELEMETRY_OPTOUT=1` for PowerShell 7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShellInvocationPlan {
    pub argv: Vec<String>,
    pub env_var: Option<(&'static str, String)>,
}

impl ShellInvocationPlan {
    /// Apply any planned environment variable to `env`.
    ///
    /// Command-transport variables always overwrite, while shell defaults such
    /// as [`POWERSHELL_TELEMETRY_OPTOUT_ENV_VAR`] preserve any existing entry
    /// under case-insensitive lookup.
    pub fn apply_to_runtime_env(&self, env: &mut RuntimeEnv) {
        if let Some((key, value)) = &self.env_var {
            if *key == POWERSHELL_TELEMETRY_OPTOUT_ENV_VAR
                && runtime_env_has_key_ignore_ascii_case(env, key)
            {
                return;
            }
            env.insert(
                RuntimeString::from(*key),
                RuntimeString::from(value.as_str()),
            );
        }
    }
}

/// Build the argv and optional environment payload that runs `command` through
/// the platform shell.
pub fn build_shell_invocation_plan(command: &str, opts: BuildShellOptions) -> ShellInvocationPlan {
    let platform = opts.platform.unwrap_or_else(current_platform);
    if platform != Platform::Win32 {
        return ShellInvocationPlan {
            argv: vec!["bash".to_string(), "-c".to_string(), command.to_string()],
            env_var: None,
        };
    }
    let host_env = opts.env.unwrap_or_else(process_env);
    let shell = match &opts.resolve_shell {
        Some(resolve) => resolve(),
        None => resolve_windows_shell(&host_env),
    };
    match shell.kind {
        ShellKind::Bash if uses_windows_bash_env_transport(&shell.path, &host_env) => {
            ShellInvocationPlan {
                argv: vec![
                    shell.path,
                    "-c".to_string(),
                    WINDOWS_BASH_ENV_RUNNER.to_string(),
                ],
                env_var: Some((WINDOWS_BASH_COMMAND_ENV_VAR, command.to_string())),
            }
        }
        ShellKind::Bash => ShellInvocationPlan {
            argv: vec![shell.path, "-c".to_string(), command.to_string()],
            env_var: None,
        },
        ShellKind::Cmd => ShellInvocationPlan {
            argv: vec![shell.path, "/c".to_string(), command.to_string()],
            env_var: None,
        },
        // PowerShell: command is a single argv element so PS parses it (no manual
        // quoting). Prepend the UTF-8 console line so output isn't mojibake, and
        // append the exit-code resolver so a failing command's code propagates.
        ShellKind::Pwsh | ShellKind::Powershell => {
            let script = format!("{POWERSHELL_UTF8_PREFIX}{command}{POWERSHELL_EXITCODE_SUFFIX}");
            let env_var = shell_default_env_var(shell.kind, &host_env)
                .map(|(key, value)| (key, value.to_string()));
            ShellInvocationPlan {
                argv: vec![
                    shell.path,
                    "-NoProfile".to_string(),
                    "-NonInteractive".to_string(),
                    "-Command".to_string(),
                    script,
                ],
                env_var,
            }
        }
    }
}

/// Build the argv that runs `command` through the platform shell. Callers that
/// spawn the returned command on Windows must prefer [`build_shell_invocation_plan`]
/// so [`ShellInvocationPlan::env_var`] is populated when native Windows bash is selected.
pub fn build_shell_invocation(command: &str, opts: BuildShellOptions) -> Vec<String> {
    build_shell_invocation_plan(command, opts).argv
}

/// True when `detached` (POSIX process-group) spawning applies. `None` means the
/// current process platform.
pub fn use_detached_process_group(platform: Option<Platform>) -> bool {
    let platform = platform.unwrap_or_else(current_platform);
    platform != Platform::Win32
}

/// A process signal to deliver to a tree. Ignored on Windows (the whole tree is
/// reaped with `taskkill` regardless of signal).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Hup,
    Int,
    Quit,
    Kill,
    Usr1,
    Usr2,
    Term,
}

impl Signal {
    /// Convert the legacy shell signal vocabulary into the unified runtime
    /// controller vocabulary. Windows intentionally ignores the requested
    /// signal and always uses the pinned hard tree-control action.
    fn runtime_signal(self) -> RuntimeSignal {
        #[cfg(windows)]
        {
            let _ = self;
            RuntimeSignal::Kill
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        match self {
            Signal::Hup => RuntimeSignal::Hangup,
            Signal::Int => RuntimeSignal::Interrupt,
            Signal::Quit => RuntimeSignal::Quit,
            Signal::Kill => RuntimeSignal::Kill,
            Signal::Usr1 => RuntimeSignal::User1,
            Signal::Usr2 => RuntimeSignal::User2,
            Signal::Term => RuntimeSignal::Terminate,
        }
    }
}

/// Terminate a runtime-owned child and its descendants through its committed
/// controller identity. The controller is created only by `RuntimeSpawner`, so
/// the Windows helper retains the target handle and Unix never signals a stale
/// reused PID.
#[allow(dead_code)]
pub(crate) fn kill_process_tree(controller: &RuntimeProcessController, signal: Signal) {
    controller.signal(signal.runtime_signal());
}

/// Terminate a detached process group after the wait owner has moved the child
/// facade into an async waiter. The owner retains this controller clone, whose
/// target identity remains generation-bound.
#[allow(dead_code)]
pub(crate) fn kill_process_group(controller: &RuntimeProcessController, signal: Signal) {
    controller.signal(signal.runtime_signal());
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serializes the tests that touch the shared shell cache (Rust runs tests in
    /// parallel, whereas the memoization is process-global).
    static TEST_GUARD: Mutex<()> = Mutex::new(());

    fn env(pairs: &[(&str, &str)]) -> Env {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn sv(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    fn bash_shell() -> ShellResolution {
        ShellResolution {
            path: "C:\\Program Files\\Git\\bin\\bash.exe".to_string(),
            kind: ShellKind::Bash,
        }
    }
    fn pwsh_shell() -> ShellResolution {
        ShellResolution {
            path: "C:\\pwsh.exe".to_string(),
            kind: ShellKind::Pwsh,
        }
    }
    fn powershell_51_shell() -> ShellResolution {
        ShellResolution {
            path: "C:\\Windows\\System32\\WindowsPowerShell\\v1.0\\powershell.exe".to_string(),
            kind: ShellKind::Powershell,
        }
    }
    fn cmd_shell() -> ShellResolution {
        ShellResolution {
            path: "C:\\Windows\\System32\\cmd.exe".to_string(),
            kind: ShellKind::Cmd,
        }
    }

    // ---- build_shell_invocation ----

    #[test]
    fn uses_bash_c_on_unix() {
        assert_eq!(
            build_shell_invocation(
                "echo hi",
                BuildShellOptions {
                    platform: Some(Platform::Linux),
                    ..Default::default()
                }
            ),
            sv(&["bash", "-c", "echo hi"])
        );
        assert_eq!(
            build_shell_invocation(
                "echo hi",
                BuildShellOptions {
                    platform: Some(Platform::Darwin),
                    ..Default::default()
                }
            ),
            sv(&["bash", "-c", "echo hi"])
        );
    }

    #[test]
    fn runs_command_through_real_bash_on_windows_via_env_var() {
        let plan = build_shell_invocation_plan(
            "grep -r foo . && echo $(date)",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(bash_shell)),
                env: Some(Env::new()),
            },
        );
        assert_eq!(
            plan.argv,
            sv(&[
                "C:\\Program Files\\Git\\bin\\bash.exe",
                "-c",
                WINDOWS_BASH_ENV_RUNNER,
            ])
        );
        assert_eq!(
            plan.env_var,
            Some((
                WINDOWS_BASH_COMMAND_ENV_VAR,
                "grep -r foo . && echo $(date)".to_string(),
            ))
        );
    }

    #[test]
    fn wsl_bash_override_on_windows_keeps_argv_delivery() {
        let plan = build_shell_invocation_plan(
            "echo wsl",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(|| ShellResolution {
                    path: "C:\\Windows\\System32\\bash.exe".to_string(),
                    kind: ShellKind::Bash,
                })),
                env: Some(env(&[("SystemRoot", "C:\\Windows")])),
            },
        );
        assert_eq!(
            plan.argv,
            sv(&["C:\\Windows\\System32\\bash.exe", "-c", "echo wsl"])
        );
        assert_eq!(plan.env_var, None);
    }

    #[test]
    fn uses_powershell_command_with_single_argv_element() {
        let argv = build_shell_invocation(
            "Get-ChildItem",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(pwsh_shell)),
                ..Default::default()
            },
        );
        assert_eq!(argv[0], "C:\\pwsh.exe");
        assert_eq!(
            &argv[1..4],
            &sv(&["-NoProfile", "-NonInteractive", "-Command"])[..]
        );
        // The command is a single trailing argv element (PowerShell parses it).
        assert_eq!(argv.len(), 5);
        assert!(argv[4].contains("Get-ChildItem"));
    }

    #[test]
    fn prepends_utf8_line_and_appends_exit_code_resolver() {
        let argv = build_shell_invocation(
            "echo x",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(pwsh_shell)),
                ..Default::default()
            },
        );
        let script = argv.get(4).cloned().unwrap_or_default();
        assert!(script.contains("[Console]::OutputEncoding")); // UTF-8 prefix
        assert!(script.contains("echo x")); // the user command, verbatim
                                            // Exit-code propagation so a failing native command's code isn't swallowed.
        assert!(script.contains("$LASTEXITCODE"));
        assert!(script.trim_end().ends_with("exit $__ae_ec"));
    }

    #[test]
    fn falls_back_to_cmd_c_when_only_cmd_is_available() {
        let argv = build_shell_invocation(
            "dir",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(cmd_shell)),
                ..Default::default()
            },
        );
        assert_eq!(argv, sv(&["C:\\Windows\\System32\\cmd.exe", "/c", "dir"]));
    }

    #[test]
    fn pwsh_sets_telemetry_optout_when_unset() {
        let plan = build_shell_invocation_plan(
            "Get-Date",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(pwsh_shell)),
                env: Some(Env::new()),
            },
        );
        assert_eq!(
            plan.env_var,
            Some((POWERSHELL_TELEMETRY_OPTOUT_ENV_VAR, "1".to_string()))
        );
    }

    #[test]
    fn pwsh_preserves_existing_telemetry_optout_across_casings() {
        for (key, value) in [
            ("POWERSHELL_TELEMETRY_OPTOUT", "0"),
            ("powershell_telemetry_optout", "0"),
            ("PowerShell_Telemetry_OptOut", "custom"),
            ("powershell_telemetry_optout", ""),
        ] {
            let plan = build_shell_invocation_plan(
                "Get-Date",
                BuildShellOptions {
                    platform: Some(Platform::Win32),
                    resolve_shell: Some(Box::new(pwsh_shell)),
                    env: Some(env(&[(key, value)])),
                },
            );
            assert_eq!(
                plan.env_var, None,
                "existing host var {key}={value} must not be overridden"
            );
        }

        // Explicit child RuntimeEnv entries must also survive case-insensitively.
        let plan = build_shell_invocation_plan(
            "Get-Date",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(pwsh_shell)),
                env: Some(Env::new()),
            },
        );
        let mut child_env = RuntimeEnv::new();
        child_env.insert(
            RuntimeString::from("powershell_telemetry_optout"),
            RuntimeString::from("0"),
        );
        plan.apply_to_runtime_env(&mut child_env);
        assert_eq!(
            child_env.get(&RuntimeString::from("powershell_telemetry_optout")),
            Some(&RuntimeString::from("0"))
        );
        assert_eq!(
            child_env.get(&RuntimeString::from(POWERSHELL_TELEMETRY_OPTOUT_ENV_VAR)),
            None
        );
    }

    #[test]
    fn non_pwsh_shells_do_not_inject_powershell_telemetry_optout() {
        let ps51 = build_shell_invocation_plan(
            "Get-Date",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(powershell_51_shell)),
                env: Some(Env::new()),
            },
        );
        assert_eq!(ps51.env_var, None);

        let cmd = build_shell_invocation_plan(
            "dir",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(cmd_shell)),
                env: Some(Env::new()),
            },
        );
        assert_eq!(cmd.env_var, None);

        let git_bash = build_shell_invocation_plan(
            "echo hi",
            BuildShellOptions {
                platform: Some(Platform::Win32),
                resolve_shell: Some(Box::new(bash_shell)),
                env: Some(Env::new()),
            },
        );
        assert_eq!(
            git_bash.env_var,
            Some((WINDOWS_BASH_COMMAND_ENV_VAR, "echo hi".to_string()))
        );

        for platform in [Platform::Darwin, Platform::Linux] {
            let unix = build_shell_invocation_plan(
                "echo hi",
                BuildShellOptions {
                    platform: Some(platform),
                    resolve_shell: Some(Box::new(pwsh_shell)),
                    env: Some(Env::new()),
                },
            );
            assert_eq!(unix.env_var, None);
        }
    }

    // ---- use_detached_process_group ----

    #[test]
    fn detaches_on_unix_not_on_windows() {
        assert!(use_detached_process_group(Some(Platform::Linux)));
        assert!(use_detached_process_group(Some(Platform::Darwin)));
        assert!(!use_detached_process_group(Some(Platform::Win32)));
    }

    #[test]
    fn shell_tree_kill_delegates_to_the_runtime_controller_signal_vocabulary() {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        assert_eq!(
            [
                Signal::Hup,
                Signal::Int,
                Signal::Quit,
                Signal::Kill,
                Signal::Usr1,
                Signal::Usr2,
                Signal::Term,
            ]
            .map(Signal::runtime_signal),
            [
                RuntimeSignal::Hangup,
                RuntimeSignal::Interrupt,
                RuntimeSignal::Quit,
                RuntimeSignal::Kill,
                RuntimeSignal::User1,
                RuntimeSignal::User2,
                RuntimeSignal::Terminate,
            ]
        );

        let source = include_str!("shell.rs");
        assert!(!source.contains("Command::new(\"taskkill\")"));
        assert!(source.contains("controller.signal(signal.runtime_signal())"));
    }

    // ---- resolve_windows_shell ----

    #[test]
    fn honors_the_klaus_shell_override_and_classifies_it() {
        let _g = TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        let r = resolve_windows_shell(&env(&[("KLAUS_SHELL", "D:\\tools\\pwsh.exe")]));
        assert_eq!(
            r,
            ShellResolution {
                path: "D:\\tools\\pwsh.exe".to_string(),
                kind: ShellKind::Pwsh,
            }
        );
        reset_shell_cache();
    }

    #[test]
    fn classifies_a_powershell_override() {
        let _g = TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        let r = resolve_windows_shell(&env(&[("KLAUS_SHELL", "powershell.exe")]));
        assert_eq!(r.kind, ShellKind::Powershell);
        reset_shell_cache();
    }

    #[test]
    fn classifies_a_bash_override_as_bash() {
        let _g = TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        let r = resolve_windows_shell(&env(&[(
            "KLAUS_SHELL",
            "C:\\Program Files\\Git\\bin\\bash.exe",
        )]));
        assert_eq!(
            r,
            ShellResolution {
                path: "C:\\Program Files\\Git\\bin\\bash.exe".to_string(),
                kind: ShellKind::Bash,
            }
        );
        reset_shell_cache();
    }

    #[test]
    fn falls_back_to_comspec_cmd_only_when_neither_bash_nor_powershell_is_found() {
        let _g = TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        // Empty PATH and nothing at the well-known locations → degraded cmd fallback via
        // ComSpec. The probe has to say "nothing exists": on a Windows host with Git for
        // Windows installed the well-known bash is really there, so emptying `Path` alone
        // still resolves a bash and this branch is unreachable.
        let r = compute_windows_shell(
            |_| false,
            &env(&[("Path", ""), ("ComSpec", "C:\\Windows\\System32\\cmd.exe")]),
        );
        assert_eq!(
            r,
            ShellResolution {
                path: "C:\\Windows\\System32\\cmd.exe".to_string(),
                kind: ShellKind::Cmd,
            }
        );
        reset_shell_cache();
    }

    #[test]
    fn skips_wsl_bash_stubs_in_system32_and_windowsapps_during_discovery() {
        let _g = TEST_GUARD.lock().unwrap_or_else(|e| e.into_inner());
        reset_shell_cache();
        let stubs_and_pwsh = env(&[
            (
                "Path",
                "C:\\Windows\\System32;C:\\Users\\fixture\\AppData\\Local\\Microsoft\\WindowsApps;C:\\Program Files\\PowerShell\\7",
            ),
            ("SystemRoot", "C:\\Windows"),
        ]);
        let r = compute_windows_shell(
            |p| {
                let s = p.to_string_lossy().replace('/', "\\");
                matches!(
                    s.as_str(),
                    "C:\\Windows\\System32\\bash.exe"
                        | "C:\\Users\\fixture\\AppData\\Local\\Microsoft\\WindowsApps\\bash.exe"
                        | "C:\\Program Files\\PowerShell\\7\\pwsh.exe"
                )
            },
            &stubs_and_pwsh,
        );
        assert_eq!(
            r,
            ShellResolution {
                path: std::path::Path::new("C:\\Program Files\\PowerShell\\7")
                    .join("pwsh.exe")
                    .to_string_lossy()
                    .into_owned(),
                kind: ShellKind::Pwsh,
            }
        );

        let r_with_well_known_git_bash = compute_windows_shell(
            |p| {
                let s = p.to_string_lossy().replace('/', "\\");
                matches!(
                    s.as_str(),
                    "C:\\Windows\\System32\\bash.exe"
                        | "C:\\Users\\fixture\\AppData\\Local\\Microsoft\\WindowsApps\\bash.exe"
                        | "C:\\Program Files\\Git\\bin\\bash.exe"
                )
            },
            &stubs_and_pwsh,
        );
        assert_eq!(
            r_with_well_known_git_bash,
            ShellResolution {
                path: "C:\\Program Files\\Git\\bin\\bash.exe".to_string(),
                kind: ShellKind::Bash,
            }
        );
        reset_shell_cache();
    }
}
