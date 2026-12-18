//! Git worktree lifecycle — the engine-relevant core: slug validation,
//! branch/path derivation, create-or-resume, fail-closed change counting,
//! removal, and canonical-root resolution. The on-disk layout
//! (`.klaus/worktrees/<slug>` directories and `worktree-<slug>` branches) is
//! chosen for interop, so a worktree created by one tool can be resumed by
//! another. Interactive/product machinery (terminal-multiplexer sessions,
//! repo-hook copying, PR-reference resume, sparse paths, include-file copying,
//! UI) is out of scope — that is host/REPL layer, not engine behavior, and a
//! host adds it via hooks. The process-wide working directory is never
//! switched: the cwd switch is a per-Session mutation, so it never leaks to
//! the host process or sibling sessions.

use crate::fs::node_path::{
    dirname_runtime, host_path_dialect, project_runtime_path, resolve_runtime,
    runtime_path_from_native,
};
use crate::git::git::run_git;
use crate::runtime_process::{path_join, RuntimeProcessContext};
use crate::runtime_values::{
    runtime_codec, RuntimeCodecError, RuntimeDecode, RuntimeEncode, RuntimeEncoder, RuntimeJson,
    RuntimeObjectEncoder, RuntimePath, RuntimeString,
};
use crate::sync_ext::MutexExt;
use regex::Regex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};

// A conservative safe-filename charset for each path segment, plus a length cap.
static VALID_SLUG_SEGMENT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z0-9._-]+$").unwrap());
const MAX_SLUG_LENGTH: usize = 64;

/// A worktree this Session entered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeSession {
    /// The cwd before entering (restored on exit).
    pub original_cwd: RuntimePath,
    pub worktree_path: RuntimePath,
    pub worktree_name: RuntimeString,
    pub worktree_branch: Option<RuntimeString>,
    pub original_branch: Option<RuntimeString>,
    /// HEAD at creation — the baseline for counting new commits (fail-closed if absent).
    pub original_head_commit: Option<RuntimeString>,
    /// True when created via a WorktreeCreate hook (non-git VCS) rather than git.
    pub hook_based: Option<bool>,
}

impl RuntimeEncode for WorktreeSession {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("originalCwd", &self.original_cwd)?;
        object.field("worktreePath", &self.worktree_path)?;
        object.field("worktreeName", &self.worktree_name)?;
        if let Some(value) = &self.worktree_branch {
            object.field("worktreeBranch", value)?;
        }
        if let Some(value) = &self.original_branch {
            object.field("originalBranch", value)?;
        }
        if let Some(value) = &self.original_head_commit {
            object.field("originalHeadCommit", value)?;
        }
        if let Some(value) = self.hook_based {
            object.field("hookBased", &value)?;
        }
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for WorktreeSession {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                original_cwd: object.required("originalCwd", &[])?,
                worktree_path: object.required("worktreePath", &[])?,
                worktree_name: object.required("worktreeName", &[])?,
                worktree_branch: object.optional("worktreeBranch", &[])?,
                original_branch: object.optional("originalBranch", &[])?,
                original_head_commit: object.optional("originalHeadCommit", &[])?,
                hook_based: object.optional("hookBased", &[])?,
            })
        })
    }
}

/// Reject slugs that could escape `.klaus/worktrees/<slug>` via path joining or
/// that contain unexpected characters — the first line of defense against path
/// traversal in a caller-supplied worktree name.
pub fn validate_worktree_slug(slug: &str) -> Result<(), String> {
    if slug.encode_utf16().count() > MAX_SLUG_LENGTH {
        return Err(format!(
            "Invalid worktree name: must be {MAX_SLUG_LENGTH} characters or fewer"
        ));
    }
    for segment in slug.split('/') {
        if segment == "." || segment == ".." {
            return Err(format!(
                "Invalid worktree name \"{slug}\": must not contain \".\" or \"..\" segments"
            ));
        }
        if !VALID_SLUG_SEGMENT.is_match(segment) {
            return Err(format!(
                "Invalid worktree name \"{slug}\": each \"/\"-separated segment must be non-empty and contain only letters, digits, dots, underscores, and dashes"
            ));
        }
    }
    Ok(())
}

/// Flatten nested slugs (`user/feature` → `user+feature`) for the branch + dir.
/// `+` is valid in git refs and paths but excluded from the slug allowlist, so
/// the mapping is injective.
pub fn flatten_slug(slug: &str) -> String {
    slug.replace('/', "+")
}

pub fn worktree_branch_name(slug: &str) -> String {
    format!("worktree-{}", flatten_slug(slug))
}

pub fn worktrees_dir(repo_root: &RuntimePath) -> RuntimePath {
    path_join(
        host_path_dialect(),
        &[
            repo_root.clone(),
            RuntimePath::from(".klaus"),
            RuntimePath::from("worktrees"),
        ],
    )
}

pub fn worktree_path_for(repo_root: &RuntimePath, slug: &str) -> RuntimePath {
    path_join(
        host_path_dialect(),
        &[
            worktrees_dir(repo_root),
            RuntimePath::from(flatten_slug(slug)),
        ],
    )
}

/// Lexically resolve a path: relative inputs are anchored at the process cwd,
/// and `.`/`..` segments are collapsed without touching the filesystem.
fn resolve_path(path: &RuntimePath) -> Option<RuntimePath> {
    let process_cwd = std::env::current_dir().ok()?;
    resolve_runtime(
        &runtime_path_from_native(&process_cwd),
        std::slice::from_ref(path),
    )
    .ok()
}

/// The parent directory of `p`, or `p` itself when it has no parent (e.g. a
/// filesystem root).
fn dirname(path: &RuntimePath) -> RuntimePath {
    let parent = dirname_runtime(path);
    if parent.as_runtime_string().is_empty() {
        path.clone()
    } else {
        parent
    }
}

/// The MAIN repository root, resolved even from inside a linked worktree, so a
/// worktree can be created from within another. Uses the common git dir (shared
/// across all worktrees of a repo); its parent is the main worktree root.
pub async fn find_canonical_git_root(
    process: &RuntimeProcessContext,
    cwd: &RuntimePath,
) -> Option<RuntimePath> {
    let r = run_git(
        process,
        &runtime_args(&["rev-parse", "--path-format=absolute", "--git-common-dir"]),
        cwd,
        None,
    )
    .await?;
    if r.code != 0 {
        return None;
    }
    let common_dir = trim_runtime(&r.stdout);
    if common_dir.is_empty() {
        return None;
    }
    // `<root>/.git` → `<root>`; a bare/worktree common dir → its parent.
    Some(dirname(&resolve_path(&RuntimePath::from(common_dir))?))
}

/// Both git roots for `cwd` — see [`find_git_roots`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitRoots {
    pub toplevel: RuntimePath,
    pub canonical: RuntimePath,
}

impl RuntimeEncode for GitRoots {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("toplevel", &self.toplevel)?;
        object.field("canonical", &self.canonical)?;
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for GitRoots {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                toplevel: object.required("toplevel", &[])?,
                canonical: object.required("canonical", &[])?,
            })
        })
    }
}

/// Both git roots for `cwd` in ONE `git rev-parse` (cheaper than two calls): `toplevel` is the
/// working tree `cwd` is in — for a LINKED worktree, the worktree's own root — and `canonical` is the
/// MAIN repo root (shared across all worktrees). When they differ and the toplevel sits inside the
/// canonical root, `cwd` is a nested worktree; a memory walk uses that to skip the main repo's
/// checked-in files (the worktree has its own copy). `None` outside a repo.
pub async fn find_git_roots(
    process: &RuntimeProcessContext,
    cwd: &RuntimePath,
) -> Option<GitRoots> {
    let r = run_git(
        process,
        &runtime_args(&[
            "rev-parse",
            "--path-format=absolute",
            "--show-toplevel",
            "--git-common-dir",
        ]),
        cwd,
        None,
    )
    .await?;
    if r.code != 0 {
        return None;
    }
    let lines = split_runtime(&r.stdout, u16::from(b'\n'));
    let toplevel = lines.first().map(trim_runtime).unwrap_or_default();
    let common_dir = lines.get(1).map(trim_runtime).unwrap_or_default();
    if toplevel.is_empty() || common_dir.is_empty() {
        return None;
    }
    // `<root>/.git` → `<root>`; but a BARE repo's common dir (e.g. `/repo.git`, basename ≠ `.git`) IS
    // the canonical identity — using its parent would be one level too high.
    let cd = resolve_path(&RuntimePath::from(common_dir))?;
    let canonical = if crate::fs::node_path::basename_runtime(&cd).as_runtime_string()
        == &RuntimeString::from(".git")
    {
        dirname(&cd)
    } else {
        cd
    };
    Some(GitRoots {
        toplevel: resolve_path(&RuntimePath::from(toplevel))?,
        canonical,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatedWorktree {
    pub worktree_path: RuntimePath,
    pub worktree_branch: RuntimeString,
    pub head_commit: Option<RuntimeString>,
    pub existed: bool,
}

impl RuntimeEncode for CreatedWorktree {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let mut object = RuntimeObjectEncoder::new();
        object.field("worktreePath", &self.worktree_path)?;
        object.field("worktreeBranch", &self.worktree_branch)?;
        if let Some(value) = &self.head_commit {
            object.field("headCommit", value)?;
        }
        object.field("existed", &self.existed)?;
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for CreatedWorktree {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                worktree_path: object.required("worktreePath", &[])?,
                worktree_branch: object.required("worktreeBranch", &[])?,
                head_commit: object.optional("headCommit", &[])?,
                existed: object.required("existed", &[])?,
            })
        })
    }
}

/// Fold a string so two spellings of one host path compare equal.
///
/// `git worktree list --porcelain` prints `C:/Users/…` on Windows while the engine builds
/// `C:\Users\…`, so the literal match this feeds never fired: the engine asked git to add a
/// worktree it already had and git refused with "already used by worktree at …", leaving
/// the feature unusable on that platform. The separator is folded on every host, and case
/// only where the filesystem itself ignores it.
fn fold_host_path(value: &RuntimeString) -> RuntimeString {
    const BACKSLASH: u16 = b'\\' as u16;
    const SLASH: u16 = b'/' as u16;
    let units = value
        .as_utf16()
        .iter()
        .map(|unit| match *unit {
            BACKSLASH => SLASH,
            other if cfg!(windows) && (0x41..=0x5a).contains(&other) => other + 0x20,
            other => other,
        })
        .collect::<Vec<_>>();
    RuntimeString::from_utf16(units)
}

/// Create a git worktree for `slug`, or resume it if the directory already exists.
/// Uses `git worktree add -B` (not `-b`) so it also resets any orphan branch left
/// behind by a previously-removed worktree dir, instead of failing on conflict.
/// `base_ref` defaults to `HEAD`.
pub async fn get_or_create_worktree(
    process: &RuntimeProcessContext,
    repo_root: &RuntimePath,
    slug: &str,
    base_ref: Option<&str>,
) -> Result<CreatedWorktree, String> {
    let base_ref = base_ref.unwrap_or("HEAD");
    validate_worktree_slug(slug)?;
    let worktree_path = worktree_path_for(repo_root, slug);
    let worktree_branch = RuntimeString::from(worktree_branch_name(slug));

    // Already registered? Resume it.
    let list = run_git(
        process,
        &runtime_args(&["worktree", "list", "--porcelain"]),
        repo_root,
        None,
    )
    .await;
    let existed = list
        .map(|l| {
            let needle = RuntimeString::from("worktree ")
                .concat(worktree_path.as_runtime_string())
                .concat(&RuntimeString::from("\n"));
            l.code == 0 && contains_runtime(&fold_host_path(&l.stdout), &fold_host_path(&needle))
        })
        .unwrap_or(false);
    if existed {
        let head = run_git(
            process,
            &runtime_args(&["rev-parse", "HEAD"]),
            &worktree_path,
            None,
        )
        .await;
        let head_commit = match head {
            Some(h) if h.code == 0 => Some(trim_runtime(&h.stdout)),
            _ => None,
        };
        return Ok(CreatedWorktree {
            worktree_path,
            worktree_branch,
            head_commit,
            existed: true,
        });
    }

    let native_worktrees = project_runtime_path(&worktrees_dir(repo_root), "worktree root")
        .map_err(|error| format!("{error:?}"))?;
    tokio::fs::create_dir_all(native_worktrees)
        .await
        .map_err(|error: std::io::Error| error.to_string())?;
    let add = run_git(
        process,
        &[
            "worktree".into(),
            "add".into(),
            "-B".into(),
            worktree_branch.clone(),
            worktree_path.as_runtime_string().clone(),
            RuntimeString::from(base_ref),
        ],
        repo_root,
        None,
    )
    .await;
    let ok = add.as_ref().map(|a| a.code == 0).unwrap_or(false);
    if !ok {
        let detail = add
            .as_ref()
            .map(|a| runtime_scalar(&trim_runtime(&a.stderr)))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "git unavailable".to_string());
        return Err(format!("git worktree add failed: {detail}"));
    }
    let head = run_git(
        process,
        &runtime_args(&["rev-parse", "HEAD"]),
        &worktree_path,
        None,
    )
    .await;
    let head_commit = match head {
        Some(h) if h.code == 0 => Some(trim_runtime(&h.stdout)),
        _ => None,
    };
    Ok(CreatedWorktree {
        worktree_path,
        worktree_branch,
        head_commit,
        existed: false,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeSummary {
    pub changed_files: usize,
    pub commits: usize,
}

impl RuntimeEncode for ChangeSummary {
    fn encode_runtime(&self, out: &mut RuntimeEncoder) -> Result<(), RuntimeCodecError> {
        let Self {
            changed_files,
            commits,
        } = self;
        let mut object = RuntimeObjectEncoder::new();
        object.field("changedFiles", changed_files)?;
        object.field("commits", commits)?;
        out.emit(RuntimeJson::Object(object.finish()))
    }
}

impl RuntimeDecode for ChangeSummary {
    fn decode_runtime(value: &RuntimeJson) -> Result<Self, RuntimeCodecError> {
        runtime_codec::decode_object(value, false, |object| {
            Ok(Self {
                changed_files: object.required("changedFiles", &[])?,
                commits: object.required("commits", &[])?,
            })
        })
    }
}

/// Count uncommitted files + new/unique commits in a worktree, or return `None`
/// when the state can't be reliably determined. Callers MUST treat `None` as
/// "unknown, assume unsafe" (fail-closed) — a silent 0/0 would let removal
/// destroy real work.
pub async fn count_worktree_changes(
    process: &RuntimeProcessContext,
    worktree_path: &RuntimePath,
    original_head_commit: Option<&RuntimeString>,
) -> Option<ChangeSummary> {
    count_worktree_changes_with_branch(process, worktree_path, original_head_commit, None).await
}

/// Same as [`count_worktree_changes`], while also checking whether the worktree
/// (and its named branch, if supplied) holds commits not reachable from any
/// other local branch, remote tracking branch, tag, or the main checkout `HEAD`.
///
/// Resuming an existing worktree resets `original_head_commit` to that tree's
/// current `HEAD`, so `original_head_commit..HEAD` alone reports 0 even when
/// earlier unpushed commits live only on the worktree branch. Taking the max of
/// both counts keeps automatic teardown and `ExitWorktree(remove)` from wiping
/// those commits.
pub async fn count_worktree_changes_with_branch(
    process: &RuntimeProcessContext,
    worktree_path: &RuntimePath,
    original_head_commit: Option<&RuntimeString>,
    worktree_branch: Option<&RuntimeString>,
) -> Option<ChangeSummary> {
    let status = run_git(
        process,
        &[
            "-C".into(),
            worktree_path.as_runtime_string().clone(),
            "status".into(),
            "--porcelain".into(),
        ],
        worktree_path,
        None,
    )
    .await?;
    if status.code != 0 {
        return None;
    }
    let changed_files = status
        .stdout
        .as_utf16()
        .split(|unit| *unit == u16::from(b'\n'))
        .filter(|line| line.iter().any(|unit| !is_ascii_space(*unit)))
        .count();

    // Without a baseline commit we can see it's a git tree but can't count commits.
    let base = match original_head_commit {
        Some(value) if !value.is_empty() => value,
        _ => return None,
    };

    let range = base.concat(&RuntimeString::from("..HEAD"));
    let rev_list = run_git(
        process,
        &[
            "-C".into(),
            worktree_path.as_runtime_string().clone(),
            "rev-list".into(),
            "--count".into(),
            range,
        ],
        worktree_path,
        None,
    )
    .await?;
    if rev_list.code != 0 {
        return None;
    }
    let baseline_commits = runtime_scalar(&trim_runtime(&rev_list.stdout))
        .parse::<usize>()
        .ok()?;
    let unique_commits =
        count_unique_branch_commits(process, worktree_path, worktree_branch).await?;
    Some(ChangeSummary {
        changed_files,
        commits: baseline_commits.max(unique_commits),
    })
}

/// Escape git glob metacharacters so `--exclude=<pattern>` matches one literal
/// branch name even if the caller checked out a branch containing `*`, `?`, or `[`.
fn escape_git_glob(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if matches!(ch, '*' | '?' | '[' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Count commits reachable from `HEAD` (and `worktree_branch` when it still
/// exists as a local branch) that are not referenced by any other local branch,
/// remote tracking branch, tag, or the main repository's `HEAD`.
///
/// Returns `None` if git cannot determine reachability (fail-closed).
pub async fn count_unique_branch_commits(
    process: &RuntimeProcessContext,
    worktree_path: &RuntimePath,
    worktree_branch: Option<&RuntimeString>,
) -> Option<usize> {
    let named_branch = worktree_branch
        .and_then(|value| value.try_to_utf8().ok())
        .map(|value| {
            value
                .trim()
                .strip_prefix("refs/heads/")
                .unwrap_or(value.trim())
                .to_string()
        })
        .filter(|value| !value.is_empty());

    // When no branch name is supplied, check whether the worktree is on a local
    // branch so `--branches` does not count that very branch as an external ref.
    let excluded_branch = match named_branch.clone() {
        Some(branch) => Some(branch),
        None => {
            let sym = run_git(
                process,
                &[
                    "-C".into(),
                    worktree_path.as_runtime_string().clone(),
                    "symbolic-ref".into(),
                    "-q".into(),
                    "--short".into(),
                    "HEAD".into(),
                ],
                worktree_path,
                None,
            )
            .await?;
            if sym.code == 0 {
                let short = runtime_scalar(&trim_runtime(&sym.stdout));
                (!short.is_empty()).then_some(short)
            } else {
                None
            }
        }
    };

    let mut args: Vec<RuntimeString> = vec![
        "-C".into(),
        worktree_path.as_runtime_string().clone(),
        "rev-list".into(),
        "--count".into(),
        "HEAD".into(),
    ];

    // If the worktree branch still exists locally, include it as a positive tip
    // even when HEAD was detached or switched elsewhere, because `remove_worktree`
    // deletes that branch with `git branch -D`.
    if let Some(branch) = &named_branch {
        let full_ref = format!("refs/heads/{branch}");
        let verify = run_git(
            process,
            &[
                "-C".into(),
                worktree_path.as_runtime_string().clone(),
                "rev-parse".into(),
                "-q".into(),
                "--verify".into(),
                format!("{full_ref}^{{commit}}").into(),
            ],
            worktree_path,
            None,
        )
        .await?;
        if verify.code == 0 {
            args.push(full_ref.into());
        }
    }

    args.push("--not".into());
    if let Some(branch) = &excluded_branch {
        // `--branches` strips `refs/heads/` before applying `--exclude`.
        args.push(format!("--exclude={}", escape_git_glob(branch)).into());
    }
    args.push("--branches".into());
    args.push("--remotes".into());
    args.push("--tags".into());

    // Preserve the detached main-checkout case: a freshly branched worktree off a
    // detached main repo has no other local branch pointing at its base commit,
    // yet that commit is still held by the main repo's own `HEAD`. Only apply
    // this when `worktree_path` is a linked worktree (`git_dir != common_dir`),
    // so running against a main checkout never excludes its own `HEAD`.
    let dirs = run_git(
        process,
        &[
            "-C".into(),
            worktree_path.as_runtime_string().clone(),
            "rev-parse".into(),
            "--path-format=absolute".into(),
            "--git-dir".into(),
            "--git-common-dir".into(),
        ],
        worktree_path,
        None,
    )
    .await?;
    if dirs.code == 0 {
        let lines = split_runtime(&dirs.stdout, u16::from(b'\n'));
        let git_dir = lines.first().map(trim_runtime).unwrap_or_default();
        let common = lines.get(1).map(trim_runtime).unwrap_or_default();
        if !git_dir.is_empty()
            && !common.is_empty()
            && fold_host_path(&git_dir) != fold_host_path(&common)
        {
            if let Some(main_head) = run_git(
                process,
                &[
                    "--git-dir".into(),
                    common,
                    "rev-parse".into(),
                    "-q".into(),
                    "--verify".into(),
                    "HEAD^{commit}".into(),
                ],
                worktree_path,
                None,
            )
            .await
            {
                if main_head.code == 0 {
                    let sha = trim_runtime(&main_head.stdout);
                    if !sha.is_empty() {
                        args.push(sha);
                    }
                }
            }
        }
    }

    let rev_list = run_git(process, &args, worktree_path, None).await?;
    if rev_list.code != 0 {
        return None;
    }
    runtime_scalar(&trim_runtime(&rev_list.stdout))
        .parse::<usize>()
        .ok()
}

/// Process-wide ledger of the live sessions and spawned agents that currently
/// stand in an engine-managed git worktree, keyed by the worktree path.
/// Worktrees are created-or-resumed by slug, so two holders can share one
/// checkout, and removal is forced: without this ledger a holder that exits
/// first would yank the tree out from under a sibling mid-turn. Callers that
/// enter, resume, or spawn into a worktree register here; callers that remove
/// one consult the ledger first and keep the tree while anyone else holds it.
static WORKTREE_HOLDERS: LazyLock<Mutex<HashMap<String, HashSet<String>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static NEXT_WORKTREE_HOLDER_SEQ: AtomicU64 = AtomicU64::new(1);

fn holder_key(path: &RuntimePath) -> String {
    let raw = path.as_runtime_string().try_to_utf8().unwrap_or_default();
    let trimmed = raw.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() {
        raw
    } else {
        trimmed.to_string()
    }
}

/// Allocate a process-unique holder token with a human-readable prefix so two
/// concurrent claims under the same session or sub-agent slug never alias into
/// one `HashSet` entry.
pub fn next_worktree_holder_token(prefix: &str) -> String {
    let seq = NEXT_WORKTREE_HOLDER_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{prefix}:{seq}")
}

/// RAII claim in [`WORKTREE_HOLDERS`]. Releases its holder entry automatically
/// when dropped (covering `ExitWorktree(keep)`, session shutdown/drop, early
/// initialization errors, and cancelled or panicking sub-agent tasks) and also
/// supports explicit early release before querying [`worktree_has_other_holders`].
#[derive(Debug)]
pub struct WorktreeHolderGuard {
    path: RuntimePath,
    holder: String,
    released: bool,
}

impl WorktreeHolderGuard {
    pub fn acquire(path: RuntimePath, holder: impl Into<String>) -> Self {
        let holder = holder.into();
        register_worktree_holder(&path, &holder);
        Self {
            path,
            holder,
            released: false,
        }
    }

    pub fn acquire_unique(path: RuntimePath, prefix: &str) -> Self {
        Self::acquire(path, next_worktree_holder_token(prefix))
    }

    pub fn release(&mut self) {
        if !self.released {
            self.released = true;
            release_worktree_holder(&self.path, &self.holder);
        }
    }
}

impl Drop for WorktreeHolderGuard {
    fn drop(&mut self) {
        self.release();
    }
}

/// Record `holder` (a session id or a spawn-scoped agent tag) as standing in
/// the worktree at `path`. Idempotent per holder.
pub fn register_worktree_holder(path: &RuntimePath, holder: &str) {
    if holder.is_empty() {
        return;
    }
    let key = holder_key(path);
    if key.is_empty() {
        return;
    }
    WORKTREE_HOLDERS
        .lock_recover()
        .entry(key)
        .or_default()
        .insert(holder.to_string());
}

/// Drop `holder` from the worktree's holder set; the entry disappears when the
/// last holder leaves.
pub fn release_worktree_holder(path: &RuntimePath, holder: &str) {
    let key = holder_key(path);
    let mut ledger = WORKTREE_HOLDERS.lock_recover();
    if let Some(set) = ledger.get_mut(&key) {
        set.remove(holder);
        if set.is_empty() {
            ledger.remove(&key);
        }
    }
}

/// Whether any holder OTHER than `holder` is still registered for the worktree
/// at `path`. A removal caller uses its own token here: `true` means someone
/// else is standing in the tree and it must not be removed.
pub fn worktree_has_other_holders(path: &RuntimePath, holder: &str) -> bool {
    let key = holder_key(path);
    WORKTREE_HOLDERS
        .lock_recover()
        .get(&key)
        .is_some_and(|set| set.iter().any(|other| other != holder))
}

/// Keep filesystem traversal off the async executor. Always check after waiting for Git or a holder.
pub(crate) async fn checked_removal_path(path: &RuntimePath) -> Result<RuntimePath, String> {
    const REFUSAL: &str = "Cannot safely remove the worktree. Check the path and manually unmount any volumes in or on it before retrying.";
    let native = project_runtime_path(path, "worktree").map_err(|_| REFUSAL)?;
    let root = tokio::task::spawn_blocking(move || super::mounts::checked_root(&native))
        .await
        .map_err(|_| REFUSAL)?
        .map_err(|_| REFUSAL)?;
    Ok(runtime_path_from_native(&root))
}

/// Delete the branch only after Git has successfully removed the checked tree.
pub async fn remove_worktree(
    process: &RuntimeProcessContext,
    repo_root: &RuntimePath,
    worktree_path: &RuntimePath,
    worktree_branch: Option<&RuntimeString>,
) -> Result<(), String> {
    let checked = checked_removal_path(worktree_path).await?;
    if worktree_has_other_holders(worktree_path, "") || worktree_has_other_holders(&checked, "") {
        return Err("another session is still working in it.".to_string());
    }
    let removed = run_git(
        process,
        &[
            "worktree".into(),
            "remove".into(),
            "--force".into(),
            checked.into_runtime_string(),
        ],
        repo_root,
        None,
    )
    .await;
    if removed.is_none_or(|result| result.code != 0) {
        return Err("Git could not remove the worktree. Its branch was retained.".to_string());
    }
    if let Some(branch) = worktree_branch.filter(|branch| !branch.is_empty()) {
        let _ = run_git(
            process,
            &["branch".into(), "-D".into(), branch.clone()],
            repo_root,
            None,
        )
        .await;
    }
    Ok(())
}

/// The notice injected into a worktree-isolated sub-agent so it understands its environment.
/// Conveys the behavioral facts: it runs in a separate working copy of the
/// same repo at `worktree_path`; any paths in inherited parent context refer to `parent_cwd` and must
/// be translated to the worktree root; re-read files before editing (the parent may have changed
/// them); and its edits stay isolated and never touch the parent's tree.
pub fn build_worktree_notice(
    parent_cwd: &RuntimePath,
    worktree_path: &RuntimePath,
) -> RuntimeString {
    RuntimeString::from("You are running in an isolated git worktree at ")
        .concat(worktree_path.as_runtime_string())
        .concat(&RuntimeString::from(
            " — a separate working copy of the same repository (same relative file layout, independent checkout). Any file paths in context inherited from the parent agent refer to its working directory (",
        ))
        .concat(parent_cwd.as_runtime_string())
        .concat(&RuntimeString::from(
            "); translate them to your worktree root before acting on them. Re-read a file before editing if the parent may have modified it since it appeared in context. Your changes stay in this worktree and do not affect the parent's files.",
        ))
}

fn runtime_args(values: &[&str]) -> Vec<RuntimeString> {
    values.iter().copied().map(RuntimeString::from).collect()
}

fn trim_runtime(value: &RuntimeString) -> RuntimeString {
    let units = value.as_utf16();
    let mut start = 0;
    let mut end = units.len();
    while start < end && is_ascii_space(units[start]) {
        start += 1;
    }
    while end > start && is_ascii_space(units[end - 1]) {
        end -= 1;
    }
    value.slice_utf16(start..end)
}

fn is_ascii_space(unit: u16) -> bool {
    matches!(unit, 0x09..=0x0d | 0x20)
}

fn split_runtime(value: &RuntimeString, separator: u16) -> Vec<RuntimeString> {
    let units = value.as_utf16();
    let mut output = Vec::new();
    let mut start = 0;
    for (index, unit) in units.iter().copied().enumerate() {
        if unit == separator {
            output.push(value.slice_utf16(start..index));
            start = index + 1;
        }
    }
    output.push(value.slice_utf16(start..));
    output
}

fn contains_runtime(value: &RuntimeString, needle: &RuntimeString) -> bool {
    needle.is_empty()
        || value
            .as_utf16()
            .windows(needle.len_utf16())
            .any(|window| window == needle.as_utf16())
}

fn runtime_scalar(value: &RuntimeString) -> String {
    String::from_utf8(value.to_node_utf8()).expect("Node UTF-8 projection is valid UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};
    use std::process::Command as StdCommand;

    fn git(args: &[&str], cwd: &Path) {
        StdCommand::new("git")
            .args(args)
            .current_dir(cwd)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("git runs");
    }

    fn git_out(args: &[&str], cwd: &Path) -> String {
        let out = StdCommand::new("git")
            .args(args)
            .current_dir(cwd)
            .output()
            .expect("git runs");
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn host_path(path: &RuntimePath) -> PathBuf {
        project_runtime_path(path, "worktree test path").unwrap()
    }

    fn realpath(path: &RuntimePath) -> PathBuf {
        crate::fs::node_path::canonicalize_host(host_path(path)).unwrap()
    }

    fn unique_dir(prefix: &str, tag: &str) -> PathBuf {
        let uniq = format!(
            "{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        std::env::temp_dir().join(format!("{prefix}-{uniq}"))
    }

    struct TempRepo {
        _external: tokio::sync::MutexGuard<'static, ()>,
        dir: PathBuf,
    }

    impl TempRepo {
        async fn new(tag: &str) -> Self {
            let external = crate::test_support::external_process_lock().await;
            let dir = unique_dir("ae-wt", tag);
            std::fs::create_dir_all(&dir).unwrap();
            git(&["init", "-q"], &dir);
            git(&["checkout", "-q", "-b", "work"], &dir);
            git(&["config", "user.email", "a@b.c"], &dir);
            git(&["config", "user.name", "T"], &dir);
            std::fs::write(dir.join("a.txt"), "hello\n").unwrap();
            git(&["add", "."], &dir);
            git(&["commit", "-q", "-m", "first"], &dir);
            TempRepo {
                _external: external,
                dir,
            }
        }
        fn dir(&self) -> String {
            self.dir.to_string_lossy().into_owned()
        }

        fn runtime_dir(&self) -> RuntimePath {
            runtime_path_from_native(&self.dir)
        }
    }

    impl Drop for TempRepo {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    /// A fresh repo plus its canonical root (the shared per-test setup).
    async fn setup(tag: &str) -> (TempRepo, RuntimePath, RuntimeProcessContext) {
        let process = crate::runtime_process::test_runtime_process_context();
        let repo = TempRepo::new(tag).await;
        let root = find_canonical_git_root(&process, &repo.runtime_dir())
            .await
            .unwrap_or_else(|| repo.runtime_dir());
        (repo, root, process)
    }

    // -- build_worktree_notice --

    #[test]
    fn notice_names_the_worktree_path_and_parent_cwd_and_states_changes_stay_isolated() {
        let notice = build_worktree_notice(
            &RuntimePath::from("/repo"),
            &RuntimePath::from("/repo/.klaus/worktrees/wt-abc"),
        );
        assert!(notice.contains("/repo/.klaus/worktrees/wt-abc"));
        assert!(notice.contains("/repo"));
        let lower = runtime_scalar(&notice).to_lowercase();
        assert!(lower.contains("worktree"));
        assert!(lower.contains("do not affect") || lower.contains("stay in this worktree"));
    }

    // -- validate_worktree_slug --

    #[test]
    fn accepts_plain_dotted_and_nested_slugs() {
        assert!(validate_worktree_slug("feature").is_ok());
        assert!(validate_worktree_slug("a.b-c_d").is_ok());
        assert!(validate_worktree_slug("user/feature").is_ok());
    }

    #[test]
    fn rejects_traversal_segments_and_unexpected_characters() {
        assert!(validate_worktree_slug("..").is_err());
        assert!(validate_worktree_slug("a/..").is_err());
        assert!(validate_worktree_slug(".").is_err());
        assert!(validate_worktree_slug("a/./b").is_err());
        assert!(validate_worktree_slug("a b").is_err()); // space
        assert!(validate_worktree_slug("a+b").is_err()); // "+" is reserved for flattening
        assert!(validate_worktree_slug("a//b").is_err()); // empty segment
    }

    #[test]
    fn rejects_slugs_over_the_length_cap() {
        assert!(validate_worktree_slug(&"a".repeat(65)).is_err());
        assert!(validate_worktree_slug(&"a".repeat(64)).is_ok());
    }

    // -- path/branch derivation --

    #[test]
    fn flattens_nested_slugs_injectively_with_plus() {
        assert_eq!(flatten_slug("user/feature"), "user+feature");
        assert_eq!(
            worktree_branch_name("user/feature"),
            "worktree-user+feature"
        );
        // The worktree path is joined for the real filesystem, so the separator is the
        // host's; the layout under the repo is the same on every platform.
        let expected = if cfg!(windows) {
            r"\repo\.klaus\worktrees\user+feature"
        } else {
            "/repo/.klaus/worktrees/user+feature"
        };
        assert_eq!(
            worktree_path_for(&RuntimePath::from("/repo"), "user/feature"),
            RuntimePath::from(expected)
        );
    }

    // -- find_canonical_git_root --

    #[tokio::test]
    async fn resolves_the_main_repo_root() {
        let process = crate::runtime_process::test_runtime_process_context();
        let repo = TempRepo::new("root").await;
        let found = find_canonical_git_root(&process, &repo.runtime_dir()).await;
        assert!(found.is_some());
        assert_eq!(realpath(&found.unwrap()), realpath(&repo.runtime_dir()));
    }

    #[tokio::test]
    async fn returns_none_outside_a_repo() {
        let process = crate::runtime_process::test_runtime_process_context();
        let plain = unique_dir("ae-plain", "plain");
        std::fs::create_dir_all(&plain).unwrap();
        let result = find_canonical_git_root(&process, &runtime_path_from_native(&plain)).await;
        let _ = std::fs::remove_dir_all(&plain);
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn resolves_the_main_root_even_from_inside_a_linked_worktree() {
        let (_repo, root, process) = setup("inside").await;
        let c = get_or_create_worktree(&process, &root, "inner", None)
            .await
            .unwrap();
        let from_inside = find_canonical_git_root(&process, &c.worktree_path).await;
        assert_eq!(realpath(&from_inside.unwrap()), realpath(&root));
    }

    // -- get_or_create_worktree --

    #[tokio::test]
    async fn creates_an_isolated_worktree_on_a_b_branch_writes_do_not_touch_the_main_tree() {
        let (repo, root, process) = setup("feat").await;
        let c = get_or_create_worktree(&process, &root, "feat", None)
            .await
            .unwrap();
        assert!(!c.existed);
        assert!(host_path(&c.worktree_path).exists());
        assert_eq!(c.worktree_branch, "worktree-feat");
        let sha_re = Regex::new(r"^[0-9a-f]{40}$").unwrap();
        assert!(sha_re.is_match(&runtime_scalar(c.head_commit.as_ref().unwrap())));

        std::fs::write(host_path(&c.worktree_path).join("wt-only.txt"), "x\n").unwrap();
        // The new file lives only in the worktree, never the main checkout.
        assert!(host_path(&c.worktree_path).join("wt-only.txt").exists());
        assert!(!Path::new(&repo.dir()).join("wt-only.txt").exists());
    }

    #[tokio::test]
    async fn resumes_an_existing_worktree_instead_of_recreating_it() {
        let (_repo, root, process) = setup("resume").await;
        let first = get_or_create_worktree(&process, &root, "feat", None)
            .await
            .unwrap();
        let second = get_or_create_worktree(&process, &root, "feat", None)
            .await
            .unwrap();
        assert!(second.existed);
        assert_eq!(second.worktree_path, first.worktree_path);
    }

    // -- count_worktree_changes (fail-closed) --

    #[tokio::test]
    async fn reports_a_clean_worktree_as_zero_zero() {
        let (_repo, root, process) = setup("cln").await;
        let c = get_or_create_worktree(&process, &root, "cln", None)
            .await
            .unwrap();
        assert_eq!(
            count_worktree_changes(&process, &c.worktree_path, c.head_commit.as_ref()).await,
            Some(ChangeSummary {
                changed_files: 0,
                commits: 0,
            })
        );
    }

    #[tokio::test]
    async fn counts_uncommitted_files() {
        let (_repo, root, process) = setup("dirty").await;
        let c = get_or_create_worktree(&process, &root, "dirty", None)
            .await
            .unwrap();
        std::fs::write(host_path(&c.worktree_path).join("new.txt"), "x\n").unwrap();
        let ch = count_worktree_changes(&process, &c.worktree_path, c.head_commit.as_ref()).await;
        assert!(ch.unwrap().changed_files > 0);
    }

    #[tokio::test]
    async fn counts_new_commits_past_the_baseline() {
        let (_repo, root, process) = setup("committed").await;
        let c = get_or_create_worktree(&process, &root, "committed", None)
            .await
            .unwrap();
        let worktree_host = host_path(&c.worktree_path);
        std::fs::write(worktree_host.join("b.txt"), "y\n").unwrap();
        git(&["add", "."], &worktree_host);
        git(&["commit", "-q", "-m", "work commit"], &worktree_host);
        let ch = count_worktree_changes(&process, &c.worktree_path, c.head_commit.as_ref()).await;
        assert_eq!(ch.unwrap().commits, 1);
    }

    #[tokio::test]
    async fn protects_unpushed_unique_commits_when_resuming_an_unchanged_worktree() {
        let (_repo, root, process) = setup("resume-unique").await;
        let first = get_or_create_worktree(&process, &root, "resume-unique", None)
            .await
            .unwrap();
        let worktree_host = host_path(&first.worktree_path);
        std::fs::write(worktree_host.join("only-here.txt"), "keep me\n").unwrap();
        git(&["add", "."], &worktree_host);
        git(
            &["commit", "-q", "-m", "unpushed branch commit"],
            &worktree_host,
        );

        // Resuming resets `head_commit` to the branch's current HEAD. Even with
        // zero new commits since resume, the branch still owns an unpushed commit
        // unreachable from any other ref.
        let resumed = get_or_create_worktree(&process, &root, "resume-unique", None)
            .await
            .unwrap();
        assert!(resumed.existed);
        let ch = count_worktree_changes_with_branch(
            &process,
            &resumed.worktree_path,
            resumed.head_commit.as_ref(),
            Some(&resumed.worktree_branch),
        )
        .await;
        assert_eq!(
            ch,
            Some(ChangeSummary {
                changed_files: 0,
                commits: 1,
            })
        );

        // Pushing the branch to a remote protects the commit via the remote
        // tracking ref, so a clean resumed worktree becomes safe to clean up.
        let bare = unique_dir("ae-wt-bare", "resume-unique");
        std::fs::create_dir_all(&bare).unwrap();
        git(&["init", "-q", "--bare"], &bare);
        git(
            &["remote", "add", "origin", bare.to_str().unwrap()],
            &host_path(&root),
        );
        git(
            &["push", "-q", "origin", "worktree-resume-unique"],
            &worktree_host,
        );
        let after_push = count_worktree_changes_with_branch(
            &process,
            &resumed.worktree_path,
            resumed.head_commit.as_ref(),
            Some(&resumed.worktree_branch),
        )
        .await;
        let _ = std::fs::remove_dir_all(&bare);
        assert_eq!(
            after_push,
            Some(ChangeSummary {
                changed_files: 0,
                commits: 0,
            })
        );
    }

    #[tokio::test]
    async fn protects_unique_branch_commit_even_when_worktree_head_is_detached_to_main() {
        let (_repo, root, process) = setup("detached-wt").await;
        let first = get_or_create_worktree(&process, &root, "detached-wt", None)
            .await
            .unwrap();
        let worktree_host = host_path(&first.worktree_path);
        std::fs::write(worktree_host.join("only-branch.txt"), "data\n").unwrap();
        git(&["add", "."], &worktree_host);
        git(&["commit", "-q", "-m", "branch tip"], &worktree_host);

        // Detach HEAD back to the main branch while `worktree-detached-wt` still
        // points to the unpushed commit.
        git(&["checkout", "-q", "--detach", "work"], &worktree_host);
        let resumed = get_or_create_worktree(&process, &root, "detached-wt", None)
            .await
            .unwrap();
        let ch = count_worktree_changes_with_branch(
            &process,
            &resumed.worktree_path,
            resumed.head_commit.as_ref(),
            Some(&resumed.worktree_branch),
        )
        .await;
        assert_eq!(
            ch,
            Some(ChangeSummary {
                changed_files: 0,
                commits: 1,
            })
        );
    }

    #[tokio::test]
    async fn handles_detached_main_repo_without_false_positives() {
        let (repo, root, process) = setup("detached-main").await;
        let main_dir_str = repo.dir();
        let main_dir = Path::new(&main_dir_str);
        let base_sha = git_out(&["rev-parse", "HEAD"], main_dir);
        git(&["checkout", "-q", "--detach", &base_sha], main_dir);
        git(&["branch", "-D", "work"], main_dir);

        let created = get_or_create_worktree(&process, &root, "detached-main", None)
            .await
            .unwrap();
        assert_eq!(
            count_worktree_changes_with_branch(
                &process,
                &created.worktree_path,
                created.head_commit.as_ref(),
                Some(&created.worktree_branch),
            )
            .await,
            Some(ChangeSummary {
                changed_files: 0,
                commits: 0,
            })
        );

        let worktree_host = host_path(&created.worktree_path);
        std::fs::write(worktree_host.join("new.txt"), "hello\n").unwrap();
        git(&["add", "."], &worktree_host);
        git(&["commit", "-q", "-m", "only on wt"], &worktree_host);
        let resumed = get_or_create_worktree(&process, &root, "detached-main", None)
            .await
            .unwrap();
        assert_eq!(
            count_worktree_changes_with_branch(
                &process,
                &resumed.worktree_path,
                resumed.head_commit.as_ref(),
                Some(&resumed.worktree_branch),
            )
            .await,
            Some(ChangeSummary {
                changed_files: 0,
                commits: 1,
            })
        );
    }

    #[tokio::test]
    async fn returns_none_unknown_unsafe_without_a_baseline_commit() {
        let (_repo, root, process) = setup("nobase").await;
        let c = get_or_create_worktree(&process, &root, "nobase", None)
            .await
            .unwrap();
        assert_eq!(
            count_worktree_changes(&process, &c.worktree_path, None).await,
            None
        );
    }

    #[tokio::test]
    async fn returns_none_for_a_non_git_path() {
        let (repo, _root, process) = setup("nonpath").await;
        let missing = Path::new(&repo.dir()).join("does-not-exist");
        assert_eq!(
            count_worktree_changes(
                &process,
                &runtime_path_from_native(&missing),
                Some(&RuntimeString::from("deadbeef")),
            )
            .await,
            None
        );
    }

    // -- remove_worktree --

    #[tokio::test]
    async fn deletes_the_worktree_directory_and_its_branch() {
        let (repo, root, process) = setup("gone").await;
        let c = get_or_create_worktree(&process, &root, "gone", None)
            .await
            .unwrap();
        assert!(host_path(&c.worktree_path).exists());
        remove_worktree(&process, &root, &c.worktree_path, Some(&c.worktree_branch))
            .await
            .unwrap();
        assert!(!host_path(&c.worktree_path).exists());
        assert_eq!(
            git_out(
                &["branch", "--list", "worktree-gone"],
                Path::new(&repo.dir())
            ),
            ""
        );
    }

    // -- worktree holder ledger --

    #[test]
    fn holder_ledger_tracks_and_releases_per_path() {
        let path = RuntimePath::from("/tmp/klaus-ledger-test/tree-a");
        register_worktree_holder(&path, "session-a");
        register_worktree_holder(&path, "session-a"); // idempotent per holder
        assert!(!worktree_has_other_holders(&path, "session-a"));
        register_worktree_holder(&path, "session-b");
        assert!(
            worktree_has_other_holders(&path, "session-a"),
            "a second holder must block the first holder's removal"
        );
        assert!(worktree_has_other_holders(&path, "session-b"));
        release_worktree_holder(&path, "session-b");
        assert!(!worktree_has_other_holders(&path, "session-a"));
        release_worktree_holder(&path, "session-a");
        // An unknown holder never sees ghosts.
        assert!(!worktree_has_other_holders(&path, "session-c"));
    }

    #[test]
    fn holder_ledger_keys_tolerate_trailing_slash_and_stay_per_path() {
        let plain = RuntimePath::from("/tmp/klaus-ledger-test/tree-b");
        let slashed = RuntimePath::from("/tmp/klaus-ledger-test/tree-b/");
        let backslashed = RuntimePath::from(r"C:\tmp\klaus-ledger-test\tree-win\");
        let win_plain = RuntimePath::from(r"C:\tmp\klaus-ledger-test\tree-win");
        register_worktree_holder(&plain, "session-d");
        assert!(worktree_has_other_holders(&slashed, "session-e"));
        let sibling = RuntimePath::from("/tmp/klaus-ledger-test/tree-c");
        assert!(!worktree_has_other_holders(&sibling, "session-e"));
        release_worktree_holder(&slashed, "session-d");
        assert!(!worktree_has_other_holders(&plain, "session-e"));

        let g1 = WorktreeHolderGuard::acquire_unique(backslashed.clone(), "subagent:shared-slug");
        let g2 = WorktreeHolderGuard::acquire_unique(win_plain.clone(), "subagent:shared-slug");
        drop(g1);
        assert!(
            worktree_has_other_holders(&win_plain, ""),
            "concurrent claims sharing a prefix must hold distinct tokens until every guard drops"
        );
        drop(g2);
        assert!(!worktree_has_other_holders(&backslashed, ""));
    }
}
