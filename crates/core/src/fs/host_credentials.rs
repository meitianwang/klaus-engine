//! Unconditional read/access protection for host authentication and
//! remote-control credential files stored under the Klaus configuration home.
//!
//! This narrow deny-list protects only Klaus's own OAuth tokens, encrypted
//! credential stores, signing keys, and local/exec control tokens inside
//! `$KLAUS_CONFIG_DIR` / `~/.klaus`. User system credentials (such as `~/.ssh`,
//! `~/.aws`, or `~/.git-credentials`) and non-credential Klaus directories
//! (`skills/`, `memory/`, `agents/`, `config.toml`, `settings.json`, etc.) are
//! intentionally excluded so normal developer and agent workflows continue
//! unimpeded.

use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};

use crate::fs::node_path::{project_runtime_path, runtime_path_from_native, simplify_host};
use crate::runtime_process::RuntimeEnv;
use crate::runtime_values::{RuntimePath, RuntimeString};

/// Error message surfaced when a tool or permission check denies access to a
/// protected host credential file.
pub const HOST_CREDENTIAL_DENIED_MESSAGE: &str =
    "Access to host authentication and remote-control credential files is unconditionally denied.";

/// Static basenames of host OAuth, API-plan, encrypted-store, and
/// remote-control credential files stored in the Klaus configuration root.
pub const STATIC_HOST_CREDENTIAL_FILENAMES: &[&str] = &[
    "antigravity-auth.json",
    "claude-subscription-oauth.json",
    "cursor-subscription-oauth.json",
    "openai-subscription-oauth.json",
    "kimi-subscription-oauth.json",
    "qoder-subscription-oauth.json",
    "qoderwork-subscription-oauth.json",
    "qwenwork-subscription-oauth.json",
    "workbuddy-subscription-oauth.json",
    "klaus-auth.json",
    "kiro-auth.json",
    "trae-auth.json",
    "google-oauth-desktop.json",
    "ark-codingplan.json",
    "bailian-tokenplan.json",
    "minimax-mplan.json",
    "zhipu-codingplan.json",
    "cred.key",
    "credentials.enc",
    ".credentials.enc",
    ".credentials.json",
    ".mcp-credentials.enc",
    "mcp-secrets.bin",
    "exec.token",
    "local.token",
    "entitlement-signing-key.txt",
    "chrome-extension-crx.pem",
    "desktop-direct-tls.json",
];

/// Auth JSON basenames whose timestamped/backup siblings (e.g.
/// `antigravity-auth.json.bak-20261210`) must also be denied.
const BACKUP_SENSITIVE_JSON_PREFIXES: &[&str] = &[
    "antigravity-auth.json.",
    "claude-subscription-oauth.json.",
    "cursor-subscription-oauth.json.",
    "openai-subscription-oauth.json.",
    "kimi-subscription-oauth.json.",
    "qoder-subscription-oauth.json.",
    "qoderwork-subscription-oauth.json.",
    "qwenwork-subscription-oauth.json.",
    "workbuddy-subscription-oauth.json.",
    "klaus-auth.json.",
    "kiro-auth.json.",
    "trae-auth.json.",
    "google-oauth-desktop.json.",
    "ark-codingplan.json.",
    "bailian-tokenplan.json.",
    "minimax-mplan.json.",
    "zhipu-codingplan.json.",
    "credentials.enc.",
    ".credentials.enc.",
    ".credentials.json.",
    ".mcp-credentials.enc.",
    "cred.key.",
    "exec.token.",
    "local.token.",
    "desktop-direct-tls.json.",
];

/// Ripgrep `--glob` exclusion patterns matching the narrow host credential
/// filenames. Used only when a search target overlaps a Klaus configuration
/// directory, paired with post-filtering for symlink defense.
pub const HOST_CREDENTIAL_RG_EXCLUDE_GLOBS: &[&str] = &[
    "!antigravity-auth.json",
    "!antigravity-auth.json.*",
    "!*-subscription-oauth.json",
    "!*-subscription-oauth.json.*",
    "!klaus-auth.json",
    "!klaus-auth.json.*",
    "!kiro-auth.json",
    "!kiro-auth.json.*",
    "!trae-auth.json",
    "!trae-auth.json.*",
    "!google-oauth-desktop.json",
    "!google-oauth-desktop.json.*",
    "!ark-codingplan.json",
    "!ark-codingplan.json.*",
    "!bailian-tokenplan.json",
    "!bailian-tokenplan.json.*",
    "!minimax-mplan.json",
    "!minimax-mplan.json.*",
    "!zhipu-codingplan.json",
    "!zhipu-codingplan.json.*",
    "!cred.key",
    "!cred.key.*",
    "!credentials.enc",
    "!credentials.enc.*",
    "!.credentials.enc",
    "!.credentials.enc.*",
    "!.credentials.json",
    "!.credentials.json.*",
    "!.mcp-credentials.enc",
    "!.mcp-credentials.enc.*",
    "!mcp-secrets.bin",
    "!exec.token",
    "!exec.token.*",
    "!local.token",
    "!local.token.*",
    "!*-auth-key.p8",
    "!entitlement-signing-key.txt",
    "!chrome-extension-crx.pem",
    "!desktop-direct-tls.json",
    "!desktop-direct-tls.json.*",
];

/// Return `true` when `basename` matches the narrow host credential filename
/// deny-list (case-insensitive).
pub fn is_protected_host_credential_basename(basename: &str) -> bool {
    let lower = basename.to_ascii_lowercase();
    if STATIC_HOST_CREDENTIAL_FILENAMES
        .iter()
        .any(|exact| *exact == lower)
    {
        return true;
    }
    if BACKUP_SENSITIVE_JSON_PREFIXES
        .iter()
        .any(|prefix| lower.starts_with(prefix))
    {
        return true;
    }
    if lower.ends_with("-subscription-oauth.json")
        || lower.contains("-subscription-oauth.json.")
        || lower.ends_with("-auth-key.p8")
    {
        return true;
    }
    false
}

fn is_credential_backup_subdir(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    lower == "backups" || lower.starts_with("pre-subscription-restore-")
}

/// Normalize a path lexically (resolving `.` and `..` without touching the
/// filesystem) so comparisons work even for non-existent paths.
fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn path_comparison_key(path: &Path) -> String {
    let simplified = simplify_host(normalize_lexical(path));
    let mut text = simplified.to_string_lossy().replace('\\', "/");
    while text.len() > 1 && text.ends_with('/') {
        text.pop();
    }
    if cfg!(any(target_os = "macos", target_os = "windows")) {
        text.to_ascii_lowercase()
    } else {
        text
    }
}

fn env_var_from_runtime(env: &RuntimeEnv, key: &str) -> Option<String> {
    if let Some(value) = env.get(&RuntimeString::from(key)) {
        let s = String::from_utf8_lossy(&value.to_node_utf8()).into_owned();
        if !s.trim().is_empty() {
            return Some(s);
        }
    }
    if cfg!(target_os = "windows") {
        let target = key.to_ascii_lowercase();
        for (k, v) in env.entries() {
            if String::from_utf8_lossy(&k.to_node_utf8()).to_ascii_lowercase() == target {
                let s = String::from_utf8_lossy(&v.to_node_utf8()).into_owned();
                if !s.trim().is_empty() {
                    return Some(s);
                }
            }
        }
    }
    None
}

fn push_dir_with_canonical(out: &mut Vec<PathBuf>, seen: &mut HashSet<String>, dir: PathBuf) {
    let lex = simplify_host(normalize_lexical(&dir));
    let lex_key = path_comparison_key(&lex);
    if !lex_key.is_empty() && seen.insert(lex_key) {
        out.push(lex.clone());
    }
    if let Ok(canon) = std::fs::canonicalize(&lex).map(simplify_host) {
        let canon_key = path_comparison_key(&canon);
        if !canon_key.is_empty() && seen.insert(canon_key) {
            out.push(canon);
        }
    }
}

/// Collect active Klaus configuration root directories from `env` (or the
/// current process environment when `env` is `None`).
///
/// Includes both `$KLAUS_CONFIG_DIR` (when set) and `$HOME/.klaus` /
/// `$USERPROFILE/.klaus`, together with their symlink-resolved canonical forms.
pub fn host_credential_config_dirs(env: Option<&RuntimeEnv>) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut seen = HashSet::new();

    match env {
        Some(runtime_env) => {
            if let Some(config_dir) = env_var_from_runtime(runtime_env, "KLAUS_CONFIG_DIR") {
                push_dir_with_canonical(&mut dirs, &mut seen, PathBuf::from(config_dir));
            }
            if let Some(home) = env_var_from_runtime(runtime_env, "HOME") {
                push_dir_with_canonical(&mut dirs, &mut seen, PathBuf::from(home).join(".klaus"));
            }
            if let Some(profile) = env_var_from_runtime(runtime_env, "USERPROFILE") {
                push_dir_with_canonical(
                    &mut dirs,
                    &mut seen,
                    PathBuf::from(profile).join(".klaus"),
                );
            }
        }
        None => {
            if let Ok(config_dir) = std::env::var("KLAUS_CONFIG_DIR") {
                if !config_dir.trim().is_empty() {
                    push_dir_with_canonical(&mut dirs, &mut seen, PathBuf::from(config_dir));
                }
            }
            if let Ok(home) = std::env::var("HOME") {
                if !home.trim().is_empty() {
                    push_dir_with_canonical(
                        &mut dirs,
                        &mut seen,
                        PathBuf::from(home).join(".klaus"),
                    );
                }
            }
            if let Ok(profile) = std::env::var("USERPROFILE") {
                if !profile.trim().is_empty() {
                    push_dir_with_canonical(
                        &mut dirs,
                        &mut seen,
                        PathBuf::from(profile).join(".klaus"),
                    );
                }
            }
        }
    }

    dirs
}

/// Resolve `path` and its symlink-resolved real path (or nearest canonical
/// ancestor + unresolved tail when the leaf does not exist yet).
fn candidate_os_paths(path: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let lex = simplify_host(normalize_lexical(path));
    out.push(lex.clone());

    if let Ok(canon) = std::fs::canonicalize(&lex).map(simplify_host) {
        if canon != lex {
            out.push(canon);
        }
        return out;
    }

    // Dangling symlink or not-yet-created file: follow a direct symlink target
    // when present, and also canonicalize the nearest existing ancestor.
    if let Ok(link_target) = std::fs::read_link(&lex) {
        let resolved_link = if link_target.is_absolute() {
            link_target
        } else if let Some(parent) = lex.parent() {
            parent.join(link_target)
        } else {
            link_target
        };
        let resolved_link = simplify_host(normalize_lexical(&resolved_link));
        if !out.contains(&resolved_link) {
            out.push(resolved_link.clone());
        }
        if let Ok(canon) = std::fs::canonicalize(&resolved_link).map(simplify_host) {
            if !out.contains(&canon) {
                out.push(canon);
            }
        }
    }

    let mut cur = lex.as_path();
    let mut tail = Vec::new();
    while let (Some(parent), Some(name)) = (cur.parent(), cur.file_name()) {
        tail.push(name.to_os_string());
        if let Ok(canon_parent) = std::fs::canonicalize(parent).map(simplify_host) {
            let mut rebuilt = canon_parent;
            for seg in tail.iter().rev() {
                rebuilt.push(seg);
            }
            if !out.contains(&rebuilt) {
                out.push(rebuilt);
            }
            break;
        }
        cur = parent;
    }

    out
}

fn matches_config_dir(parent: &Path, config_dir_keys: &HashSet<String>) -> bool {
    let key = path_comparison_key(parent);
    if config_dir_keys.contains(&key) {
        return true;
    }
    if let (Some(grandparent), Some(dir_name)) =
        (parent.parent(), parent.file_name().and_then(|n| n.to_str()))
    {
        if is_credential_backup_subdir(dir_name)
            && config_dir_keys.contains(&path_comparison_key(grandparent))
        {
            return true;
        }
    }
    false
}

/// Return `true` if `path` (directly or through symlinks) refers to a protected
/// host OAuth or remote-control credential file under a Klaus configuration
/// directory.
pub fn is_protected_host_credential_os_path_with_env(
    path: &Path,
    env: Option<&RuntimeEnv>,
) -> bool {
    let config_dirs = host_credential_config_dirs(env);
    if config_dirs.is_empty() {
        return false;
    }
    let config_dir_keys: HashSet<String> =
        config_dirs.iter().map(|d| path_comparison_key(d)).collect();

    for candidate in candidate_os_paths(path) {
        let Some(basename) = candidate.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !is_protected_host_credential_basename(basename) {
            continue;
        }
        let Some(parent) = candidate.parent() else {
            continue;
        };
        if matches_config_dir(parent, &config_dir_keys) {
            return true;
        }
    }
    false
}

/// Return `true` if `path` (directly or through symlinks) refers to a protected
/// host credential file under the active process Klaus configuration home.
pub fn is_protected_host_credential_os_path(path: &Path) -> bool {
    is_protected_host_credential_os_path_with_env(path, None)
}

/// RuntimePath wrapper for [`is_protected_host_credential_os_path`].
pub fn is_protected_host_credential_path(path: &RuntimePath) -> bool {
    let Ok(os_path) = project_runtime_path(path, "path") else {
        return false;
    };
    is_protected_host_credential_os_path(&os_path)
}

/// Return `true` when `target` is equal to, an ancestor of, or contained within
/// any active Klaus configuration directory. Used to decide whether directory
/// ripgrep invocations should attach narrow host-credential exclusion globs.
pub fn path_overlaps_host_config_dir(target: &RuntimePath) -> bool {
    let Ok(os_target) = project_runtime_path(target, "path") else {
        return false;
    };
    let config_dirs = host_credential_config_dirs(None);
    if config_dirs.is_empty() {
        return false;
    }
    let config_keys: Vec<String> = config_dirs.iter().map(|d| path_comparison_key(d)).collect();
    for candidate in candidate_os_paths(&os_target) {
        let cand_key = path_comparison_key(&candidate);
        for cfg_key in &config_keys {
            if cand_key == *cfg_key
                || cfg_key.starts_with(&format!("{cand_key}/"))
                || cand_key.starts_with(&format!("{cfg_key}/"))
                || cand_key == "/"
            {
                return true;
            }
        }
    }
    false
}

fn push_deny_path(out: &mut Vec<RuntimeString>, seen: &mut HashSet<String>, path: PathBuf) {
    let key = path_comparison_key(&path);
    if !seen.insert(key) {
        return;
    }
    let rt = runtime_path_from_native(&path).into_runtime_string();
    if !rt.is_empty() {
        out.push(rt);
    }
}

fn scan_dir_for_credentials(dir: &Path, out: &mut Vec<RuntimeString>, seen: &mut HashSet<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut matched_files: Vec<PathBuf> = Vec::new();
    let mut backup_subdirs: Vec<PathBuf> = Vec::new();
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let path = entry.path();
        if is_protected_host_credential_basename(name) {
            matched_files.push(path);
        } else if is_credential_backup_subdir(name) && path.is_dir() {
            backup_subdirs.push(path);
        }
    }
    matched_files.sort();
    for path in matched_files {
        if let Ok(canon) = std::fs::canonicalize(&path).map(simplify_host) {
            push_deny_path(out, seen, canon);
        }
        push_deny_path(out, seen, path);
    }
    backup_subdirs.sort();
    for subdir in backup_subdirs {
        if let Ok(sub_entries) = std::fs::read_dir(&subdir) {
            let mut sub_files: Vec<PathBuf> = Vec::new();
            for entry in sub_entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if is_protected_host_credential_basename(name) {
                        sub_files.push(entry.path());
                    }
                }
            }
            sub_files.sort();
            for path in sub_files {
                if let Ok(canon) = std::fs::canonicalize(&path).map(simplify_host) {
                    push_deny_path(out, seen, canon);
                }
                push_deny_path(out, seen, path);
            }
        }
    }
}

/// Collect the absolute paths of protected host credential files to inject into
/// sandbox `deny_read_subpaths` for `env`.
///
/// Includes all static credential filenames under each resolved configuration
/// directory in `env`, plus any dynamically-named matching backup/key files
/// currently present on disk (e.g. `antigravity-auth.json.bak-*`,
/// `apple-auth-key.p8`). Never includes `~/.ssh`, `~/.aws`, `~/.git-credentials`,
/// or non-credential Klaus directories such as `skills/` or `memory/`.
pub fn collect_host_credential_deny_paths(env: &RuntimeEnv) -> Vec<RuntimeString> {
    let config_dirs = host_credential_config_dirs(Some(env));
    if config_dirs.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for dir in &config_dirs {
        for name in STATIC_HOST_CREDENTIAL_FILENAMES {
            push_deny_path(&mut out, &mut seen, dir.join(name));
        }
        scan_dir_for_credentials(dir, &mut out, &mut seen);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime_env(pairs: &[(&str, &str)]) -> RuntimeEnv {
        let mut env = RuntimeEnv::new();
        for (k, v) in pairs {
            env.insert(RuntimeString::from(*k), RuntimeString::from(*v));
        }
        env
    }

    #[test]
    fn narrow_basename_matcher_covers_oauth_keys_and_backups_without_overblocking() {
        for blocked in [
            "antigravity-auth.json",
            "antigravity-auth.json.bak-20261210-155438",
            "antigravity-auth.json.pre-restore-2026-12-10",
            "claude-subscription-oauth.json",
            "cursor-subscription-oauth.json",
            "openai-subscription-oauth.json",
            "future-provider-subscription-oauth.json",
            "future-provider-subscription-oauth.json.bak",
            "klaus-auth.json",
            "kiro-auth.json",
            "trae-auth.json",
            "google-oauth-desktop.json",
            "cred.key",
            "credentials.enc",
            ".credentials.enc",
            ".credentials.json",
            ".mcp-credentials.enc",
            "mcp-secrets.bin",
            "exec.token",
            "local.token",
            "apple-auth-key.p8",
            "entitlement-signing-key.txt",
            "chrome-extension-crx.pem",
            "desktop-direct-tls.json",
            "ark-codingplan.json",
            "bailian-tokenplan.json",
            "minimax-mplan.json",
            "zhipu-codingplan.json",
        ] {
            assert!(
                is_protected_host_credential_basename(blocked),
                "expected {blocked} to be protected"
            );
        }

        for allowed in [
            "config.toml",
            "settings.json",
            "AGENTS.md",
            "SKILL.md",
            "MEMORY.md",
            "keybindings.json",
            "antigravity-model-catalog.json",
            "cursor-model-catalog.json",
            "known_hosts",
            "id_ed25519",
            "notes.md",
        ] {
            assert!(
                !is_protected_host_credential_basename(allowed),
                "expected {allowed} to remain readable"
            );
        }
    }

    #[test]
    fn symlink_and_backup_paths_are_blocked_while_skills_memory_and_ssh_stay_open() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let klaus = home.join(".klaus");
        let ssh = home.join(".ssh");
        let skills = klaus.join("skills").join("demo");
        let memory = klaus.join("memory");
        let workspace = root.path().join("workspace");
        std::fs::create_dir_all(&skills).unwrap();
        std::fs::create_dir_all(&memory).unwrap();
        std::fs::create_dir_all(&ssh).unwrap();
        std::fs::create_dir_all(&workspace).unwrap();

        let auth = klaus.join("antigravity-auth.json");
        let backup = klaus.join("antigravity-auth.json.bak-20261231");
        let cred_key = klaus.join("cred.key");
        let exec_token = klaus.join("exec.token");
        std::fs::write(&auth, r#"{"access_token":"secret"}"#).unwrap();
        std::fs::write(&backup, r#"{"access_token":"old"}"#).unwrap();
        std::fs::write(&cred_key, "raw-key").unwrap();
        std::fs::write(&exec_token, "tok").unwrap();

        let skill_file = skills.join("SKILL.md");
        let memory_file = memory.join("MEMORY.md");
        let config_file = klaus.join("config.toml");
        let ssh_config = ssh.join("config");
        let unrelated_cred = workspace.join("cred.key");
        std::fs::write(&skill_file, "# demo skill").unwrap();
        std::fs::write(&memory_file, "# memory").unwrap();
        std::fs::write(&config_file, "model = \"x\"").unwrap();
        std::fs::write(&ssh_config, "Host *").unwrap();
        std::fs::write(&unrelated_cred, "workspace fixture").unwrap();

        let env = runtime_env(&[("HOME", home.to_str().unwrap())]);

        assert!(is_protected_host_credential_os_path_with_env(
            &auth,
            Some(&env)
        ));
        assert!(is_protected_host_credential_os_path_with_env(
            &backup,
            Some(&env)
        ));
        assert!(is_protected_host_credential_os_path_with_env(
            &cred_key,
            Some(&env)
        ));
        assert!(is_protected_host_credential_os_path_with_env(
            &exec_token,
            Some(&env)
        ));

        #[cfg(unix)]
        {
            let link = workspace.join("innocent.txt");
            std::os::unix::fs::symlink(&auth, &link).unwrap();
            assert!(
                is_protected_host_credential_os_path_with_env(&link, Some(&env)),
                "symlink to protected credential must be blocked"
            );
        }

        assert!(!is_protected_host_credential_os_path_with_env(
            &skill_file,
            Some(&env)
        ));
        assert!(!is_protected_host_credential_os_path_with_env(
            &memory_file,
            Some(&env)
        ));
        assert!(!is_protected_host_credential_os_path_with_env(
            &config_file,
            Some(&env)
        ));
        assert!(!is_protected_host_credential_os_path_with_env(
            &ssh_config,
            Some(&env)
        ));
        assert!(!is_protected_host_credential_os_path_with_env(
            &unrelated_cred,
            Some(&env)
        ));

        let denies = collect_host_credential_deny_paths(&env);
        let joined: Vec<String> = denies
            .iter()
            .map(|p| String::from_utf8_lossy(&p.to_node_utf8()).into_owned())
            .collect();
        assert!(joined.iter().any(|p| p.ends_with("antigravity-auth.json")));
        assert!(joined
            .iter()
            .any(|p| p.ends_with("antigravity-auth.json.bak-20261231")));
        assert!(joined.iter().any(|p| p.ends_with("cred.key")));
        assert!(joined.iter().any(|p| p.ends_with("exec.token")));
        assert!(!joined.iter().any(|p| p.contains(".ssh")));
        assert!(!joined.iter().any(|p| p.contains("skills")));
        assert!(!joined.iter().any(|p| p.contains("memory")));
        assert!(!joined.iter().any(|p| p.ends_with("config.toml")));
    }
}
