//! Filesystem policy translation for the embedded Linux namespace launcher.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use crate::fs::node_path::project_runtime_path;
use crate::runtime_process::RuntimeEnv;
use crate::runtime_values::{RuntimePath, RuntimeString};
use crate::types::sandbox::{ExecRequest, SandboxPolicy};

use super::policy::{
    compute_read_denies, compute_read_only_subpaths, compute_readable_roots,
    compute_writable_roots, has_full_disk_read_access, has_unconfined_writes,
    protected_metadata_names,
};

pub struct BwrapPlan {
    pub arguments: Vec<RuntimeString>,
    pub missing_protected_paths: Vec<RuntimeString>,
    pub denied_read_files: Vec<RuntimeString>,
    pub synthetic_protected_paths: Vec<RuntimeString>,
}

pub(super) fn lossless_utf8_runtime_string(path: &Path) -> Result<RuntimeString, String> {
    let utf8 = path.to_str().ok_or_else(|| {
        format!(
            "Linux sandbox path cannot be represented as lossless UTF-8: {}",
            path.display()
        )
    })?;
    Ok(RuntimeString::from_utf8(utf8))
}

fn native(path: &RuntimeString) -> Result<PathBuf, String> {
    path.try_to_utf8()
        .map_err(|_| "Linux sandbox path cannot be represented as lossless UTF-8".to_string())?;
    project_runtime_path(&RuntimePath::from(path.clone()), "Linux sandbox path")
        .map_err(|error| format!("invalid Linux sandbox path: {error:?}"))
}

fn runtime(path: &Path) -> Result<RuntimeString, String> {
    lossless_utf8_runtime_string(path)
}

fn push(arguments: &mut Vec<RuntimeString>, operation: &str, path: &Path) -> Result<(), String> {
    let encoded = runtime(path)?;
    arguments.extend([RuntimeString::from(operation), encoded.clone(), encoded]);
    Ok(())
}

fn validate_path_and_symlinks_utf8(path: &Path) -> Result<(), String> {
    let _ = lossless_utf8_runtime_string(path)?;
    for ancestor in path.ancestors() {
        if ancestor
            .symlink_metadata()
            .is_ok_and(|metadata| metadata.file_type().is_symlink())
        {
            let target = std::fs::read_link(ancestor).map_err(|error| error.to_string())?;
            let _ = lossless_utf8_runtime_string(&target)?;
        }
    }
    Ok(())
}

fn remap_writable_alias(path: &Path, aliases: &[(PathBuf, PathBuf)]) -> PathBuf {
    aliases
        .iter()
        .filter(|(raw, canonical)| raw != canonical && path.starts_with(raw))
        .max_by_key(|(raw, _)| raw.components().count())
        .and_then(|(raw, canonical)| path.strip_prefix(raw).ok().map(|rel| canonical.join(rel)))
        .unwrap_or_else(|| path.to_path_buf())
}

/// A readable bind exposes its source at a second pathname inside the namespace.
/// Project each physical mask onto every such destination, including overlapping
/// grants. Do this before ordering mounts or deciding which descendants are sealed.
fn project_read_denies(denied: &mut Vec<PathBuf>, aliases: &[(PathBuf, PathBuf)]) {
    for index in 0..denied.len() {
        for (destination, source) in aliases {
            let Ok(relative) = denied[index].strip_prefix(source) else {
                continue;
            };
            let target = if relative.as_os_str().is_empty() {
                destination.clone()
            } else {
                destination.join(relative)
            };
            if !denied.contains(&target) {
                denied.push(target);
            }
        }
    }
}

fn canonicalize_existing_or_parent(path: &Path) -> Result<Option<PathBuf>, String> {
    validate_path_and_symlinks_utf8(path)?;
    if !path.exists() {
        return Ok(None);
    }
    let canonical = std::fs::canonicalize(path).map_err(|error| error.to_string())?;
    let _ = lossless_utf8_runtime_string(&canonical)?;
    Ok(Some(canonical))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum MountStepKind {
    ReadableBind,
    WritableBind,
    ReadOnlyBind,
    DenyDir,
}

/// Produce a mount policy before the helper installs any namespace or filter.
/// Missing protected paths are supervised by the outer helper; existing paths
/// become read-only mounts after every writable grant has been applied.
pub fn build_bwrap_plan(
    request: &ExecRequest,
    policy: &SandboxPolicy,
    environment: &RuntimeEnv,
) -> Result<BwrapPlan, String> {
    if request.argv.is_empty() {
        return Err("sandbox request has no executable".into());
    }
    if !policy.network_allowed
        && policy.allow_all_unix_sockets != Some(true)
        && policy
            .allow_unix_sockets
            .as_ref()
            .is_some_and(|paths| !paths.is_empty())
    {
        return Err("This Linux executor cannot enforce a path-specific Unix-socket exception; the requested policy was not executed.".into());
    }
    if !policy.network_allowed
        && policy.allow_all_unix_sockets == Some(true)
        && policy
            .allow_loopback_ports
            .as_ref()
            .is_none_or(|ports| ports.is_empty())
    {
        return Err("Unix-socket exceptions require the managed routing scope on this Linux executor; the requested policy was not executed.".into());
    }
    if policy.external_network_only == Some(true) && policy.network_allowed {
        return Err("The task's external-only network scope requires a filtered routing bridge; unrestricted host networking cannot represent it.".into());
    }
    let mut arguments: Vec<RuntimeString> = [
        "--die-with-parent",
        "--new-session",
        "--unshare-user",
        "--unshare-pid",
        "--unshare-ipc",
        "--unshare-uts",
        "--cap-drop",
        "ALL",
    ]
    .into_iter()
    .map(RuntimeString::from)
    .collect();
    if !policy.network_allowed {
        arguments.push(RuntimeString::from("--unshare-net"));
    }

    let mut writable_aliases = Vec::new();
    let mut roots = Vec::new();
    for root in compute_writable_roots(policy, &request.cwd, "linux", environment) {
        let raw_path = native(&root)?;
        if let Some(canonical) = canonicalize_existing_or_parent(&raw_path)? {
            writable_aliases.push((raw_path, canonical.clone()));
            if !roots.contains(&canonical) {
                roots.push(canonical);
            }
        }
    }
    roots.sort_by_key(|path| path.components().count());

    let mut readable_mounts = Vec::new();
    let mut readable_aliases = Vec::new();
    if !has_full_disk_read_access(policy) {
        let mut readable = compute_readable_roots(policy);
        if policy.include_platform_defaults == Some(true) {
            readable.extend(
                [
                    "/bin",
                    "/sbin",
                    "/usr",
                    "/etc",
                    "/lib",
                    "/lib64",
                    "/nix/store",
                    "/run/current-system/sw",
                ]
                .into_iter()
                .map(RuntimeString::from),
            );
        }
        for root in readable {
            let root = native(&root)?;
            validate_path_and_symlinks_utf8(&root)?;
            if !root.exists() {
                continue;
            }
            let canonical = std::fs::canonicalize(&root).map_err(|error| error.to_string())?;
            let _ = lossless_utf8_runtime_string(&canonical)?;
            // Keep standalone readable roots at their logical path so usrmerge
            // links (`/bin`, `/lib`, `/lib64`) and symlinked read grants exist
            // at the exact path expected inside `--tmpfs /`; the outer helper
            // opens the source with `O_PATH` and verifies the bound inode.
            // Readable roots under a writable root align with the canonical
            // writable mount below.
            let mount_root = if writable_aliases.iter().any(|(raw, canonical_root)| {
                root.starts_with(raw) || root.starts_with(canonical_root)
            }) {
                canonical
            } else {
                if root != canonical {
                    readable_aliases.push((root.clone(), canonical));
                }
                root
            };
            if !readable_mounts.contains(&mount_root) {
                readable_mounts.push(mount_root);
            }
        }
        readable_mounts.sort_by_key(|path| path.components().count());
    }

    let restricted_reads = !has_full_disk_read_access(policy)
        && !readable_mounts.iter().any(|path| path == Path::new("/"));
    let mut synthetic_roots = Vec::new();
    if !restricted_reads {
        push(&mut arguments, "--ro-bind", Path::new("/"))?;
    } else {
        arguments.extend([RuntimeString::from("--tmpfs"), RuntimeString::from("/")]);
        synthetic_roots.extend([PathBuf::from("/dev"), PathBuf::from("/")]);
    }
    arguments.extend([RuntimeString::from("--dev"), RuntimeString::from("/dev")]);
    if restricted_reads {
        // Keep POSIX shared memory private and writable when /dev is sealed.
        // Install it before policy mounts so explicit masks still win.
        arguments.extend([
            RuntimeString::from("--perms"),
            RuntimeString::from("1777"),
            RuntimeString::from("--tmpfs"),
            RuntimeString::from("/dev/shm"),
        ]);
    }

    if !has_unconfined_writes(policy) {
        for root in &roots {
            let dot_git = root.join(".git");
            if dot_git
                .symlink_metadata()
                .is_ok_and(|metadata| metadata.file_type().is_file())
            {
                if let Ok(bytes) = std::fs::read(&dot_git) {
                    if std::str::from_utf8(&bytes).is_err() {
                        return Err(format!(
                            "Linux sandbox gitdir pointer contains non-UTF-8 bytes: {}",
                            dot_git.display()
                        ));
                    }
                }
            }
        }
    }

    let explicit_read_only_paths: Vec<PathBuf> = compute_read_only_subpaths(policy)
        .iter()
        .map(native)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|path| remap_writable_alias(&path, &writable_aliases))
        .collect();
    let mut protected = explicit_read_only_paths.clone();
    let names = protected_metadata_names(policy);
    for root in &roots {
        for name in &names {
            let name = native(name)?;
            if name.components().count() != 1 || name.is_absolute() {
                return Err("protected metadata name must be one path component".into());
            }
            protected.push(root.join(name));
        }
    }
    let mut seen = HashSet::new();
    let mut existing_read_only = Vec::new();
    let mut missing_protected_paths = Vec::new();
    let mut synthetic_protected_paths = Vec::new();
    for path in protected {
        if !seen.insert(path.clone()) {
            continue;
        }
        validate_path_and_symlinks_utf8(&path)?;
        if let Some(symlink) = path.ancestors().find(|ancestor| {
            roots.iter().any(|root| ancestor.starts_with(root))
                && ancestor
                    .symlink_metadata()
                    .is_ok_and(|metadata| metadata.file_type().is_symlink())
        }) {
            return Err(format!(
                "protected metadata crosses a writable symlink: {}",
                symlink.display()
            ));
        }
        if let Ok(canonical) = std::fs::canonicalize(&path) {
            let _ = lossless_utf8_runtime_string(&canonical)?;
            // A protected path reached through a mutable symlink can be replaced
            // after startup. Refuse the ambiguous policy instead of pinning only
            // the target that happened to exist during this transform.
            if path
                .symlink_metadata()
                .is_ok_and(|metadata| metadata.file_type().is_symlink())
            {
                return Err(format!(
                    "protected metadata path is a mutable symlink: {}",
                    path.display()
                ));
            }
            if !existing_read_only.contains(&canonical) {
                existing_read_only.push(canonical);
            }
        } else {
            let mut missing = path.as_path();
            while let Some(parent) = missing.parent() {
                if parent.exists() {
                    break;
                }
                missing = parent;
            }
            let missing_native = missing.to_path_buf();
            let missing = runtime(&missing_native)?;
            let targets = if explicit_read_only_paths
                .iter()
                .any(|explicit| explicit.starts_with(&missing_native))
            {
                &mut synthetic_protected_paths
            } else {
                &mut missing_protected_paths
            };
            if !targets.contains(&missing) {
                targets.push(missing);
            }
        }
    }

    let mut existing_denied_dirs = Vec::new();
    let mut raw_denied_files = Vec::new();
    for path in compute_read_denies(policy, environment) {
        let raw_path = native(&path)?;
        let remapped = remap_writable_alias(&raw_path, &writable_aliases);
        for candidate in [raw_path, remapped] {
            let Some(canonical) = canonicalize_existing_or_parent(&candidate)? else {
                continue;
            };
            if canonical.is_dir() {
                if !existing_denied_dirs.contains(&canonical) {
                    existing_denied_dirs.push(canonical);
                }
            } else if !raw_denied_files.contains(&canonical) {
                raw_denied_files.push(canonical);
            }
        }
    }

    if restricted_reads {
        project_read_denies(&mut existing_denied_dirs, &readable_aliases);
        project_read_denies(&mut raw_denied_files, &readable_aliases);
        // An exact deny replaces the grant. Binding first would leave an FD
        // verifier expecting the source inode at a deliberately masked path.
        readable_mounts.retain(|mount| {
            !existing_denied_dirs.contains(mount) && !raw_denied_files.contains(mount)
        });
    }

    // A deny replaces an exact writable grant too. Only final, visible binds
    // may participate in descriptor verification or reopen a denied ancestor.
    roots.retain(|root| !existing_denied_dirs.contains(root) && !raw_denied_files.contains(root));
    let mut granted_mounts = roots.clone();
    if restricted_reads {
        for mount in &readable_mounts {
            if !granted_mounts.contains(mount) {
                granted_mounts.push(mount.clone());
            }
        }
    }

    let under_narrower_grant = |denied: &Path, target: &Path| {
        granted_mounts
            .iter()
            .any(|grant| grant != denied && grant.starts_with(denied) && target.starts_with(grant))
    };
    let is_hidden_by_sealed_deny = |target: &Path| -> bool {
        existing_denied_dirs.iter().any(|denied| {
            target != denied && target.starts_with(denied) && !under_narrower_grant(denied, target)
        })
    };

    let denied_read_files: Vec<RuntimeString> = raw_denied_files
        .into_iter()
        .filter(|file| !is_hidden_by_sealed_deny(file))
        .map(|file| runtime(&file))
        .collect::<Result<Vec<_>, _>>()?;

    let mut steps: Vec<(PathBuf, MountStepKind)> = Vec::new();
    if restricted_reads {
        for mount in &readable_mounts {
            steps.push((mount.clone(), MountStepKind::ReadableBind));
        }
    }
    for root in &roots {
        steps.push((root.clone(), MountStepKind::WritableBind));
    }
    for ro in &existing_read_only {
        if !existing_denied_dirs.contains(ro) && !is_hidden_by_sealed_deny(ro) {
            steps.push((ro.clone(), MountStepKind::ReadOnlyBind));
        }
    }
    for denied in &existing_denied_dirs {
        if !is_hidden_by_sealed_deny(denied) {
            steps.push((denied.clone(), MountStepKind::DenyDir));
        }
    }
    steps.sort_by(|(left_path, left_kind), (right_path, right_kind)| {
        left_path
            .components()
            .count()
            .cmp(&right_path.components().count())
            .then_with(|| left_kind.cmp(right_kind))
    });

    let mut active_traversable_masks: Vec<PathBuf> = Vec::new();
    let mut traversable_chmod_targets: Vec<PathBuf> = Vec::new();
    let ensure_traversable_parents = |arguments: &mut Vec<RuntimeString>,
                                      chmod_targets: &mut Vec<PathBuf>,
                                      active_masks: &[PathBuf],
                                      target: &Path|
     -> Result<(), String> {
        if let Some(mask) = active_masks
            .iter()
            .filter(|mask| target != *mask && target.starts_with(mask))
            .max_by_key(|mask| mask.components().count())
        {
            // Only directories on the synthetic mask need chmod. Once a child
            // bind has reopened the path, its descendants belong to the source.
            if target
                .parent()
                .is_some_and(|parent| under_narrower_grant(mask, parent))
            {
                return Ok(());
            }
            let mut intermediates: Vec<PathBuf> = target
                .ancestors()
                .skip(1)
                .take_while(|ancestor| *ancestor != mask.as_path())
                .map(Path::to_path_buf)
                .collect();
            intermediates.reverse();
            for dir in intermediates {
                arguments.extend([
                    RuntimeString::from("--perms"),
                    RuntimeString::from("0311"),
                    RuntimeString::from("--dir"),
                    runtime(&dir)?,
                ]);
                if !chmod_targets.contains(&dir) {
                    chmod_targets.push(dir);
                }
            }
        }
        Ok(())
    };

    for (path, kind) in steps {
        match kind {
            MountStepKind::ReadableBind => {
                ensure_traversable_parents(
                    &mut arguments,
                    &mut traversable_chmod_targets,
                    &active_traversable_masks,
                    &path,
                )?;
                synthetic_roots.retain(|root| !root.starts_with(&path));
                // Open the same physical source used to derive the masks, while
                // preserving the logical destination required by the program.
                let source = readable_aliases
                    .iter()
                    .find(|(destination, _)| *destination == path)
                    .map_or(&path, |(_, source)| source);
                arguments.extend([
                    RuntimeString::from("--ro-bind"),
                    runtime(source)?,
                    runtime(&path)?,
                ]);
            }
            MountStepKind::WritableBind => {
                ensure_traversable_parents(
                    &mut arguments,
                    &mut traversable_chmod_targets,
                    &active_traversable_masks,
                    &path,
                )?;
                synthetic_roots.retain(|root| !root.starts_with(&path));
                push(&mut arguments, "--bind", &path)?;
                if path == Path::new("/") {
                    arguments.extend([RuntimeString::from("--dev"), RuntimeString::from("/dev")]);
                }
            }
            MountStepKind::ReadOnlyBind => {
                ensure_traversable_parents(
                    &mut arguments,
                    &mut traversable_chmod_targets,
                    &active_traversable_masks,
                    &path,
                )?;
                synthetic_roots.retain(|root| !root.starts_with(&path));
                push(&mut arguments, "--ro-bind", &path)?;
            }
            MountStepKind::DenyDir => {
                let has_narrower_grant = granted_mounts
                    .iter()
                    .any(|grant| grant != &path && grant.starts_with(&path));
                if has_narrower_grant {
                    ensure_traversable_parents(
                        &mut arguments,
                        &mut traversable_chmod_targets,
                        &active_traversable_masks,
                        &path,
                    )?;
                    arguments.extend([
                        RuntimeString::from("--perms"),
                        RuntimeString::from("0311"),
                        RuntimeString::from("--tmpfs"),
                        runtime(&path)?,
                    ]);
                    if !active_traversable_masks.contains(&path) {
                        active_traversable_masks.push(path.clone());
                    }
                    if !traversable_chmod_targets.contains(&path) {
                        traversable_chmod_targets.push(path.clone());
                    }
                    if !synthetic_roots.contains(&path) {
                        synthetic_roots.push(path);
                    }
                } else {
                    ensure_traversable_parents(
                        &mut arguments,
                        &mut traversable_chmod_targets,
                        &active_traversable_masks,
                        &path,
                    )?;
                    synthetic_roots.retain(|root| !root.starts_with(&path));
                    let encoded = runtime(&path)?;
                    arguments.extend([
                        RuntimeString::from("--perms"),
                        RuntimeString::from("000"),
                        RuntimeString::from("--tmpfs"),
                        encoded.clone(),
                        RuntimeString::from("--remount-ro"),
                        encoded,
                    ]);
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    {
        let alias = Path::new("/mnt/wslg/distro");
        if super::linux::wslg::is_duplicate_root(alias).map_err(|error| error.to_string())? {
            super::linux::wslg::ensure_supported_path(&native(request.cwd.as_runtime_string())?)?;
            for root in roots.iter().chain(
                policy
                    .readable_roots
                    .iter()
                    .flatten()
                    .map(native)
                    .collect::<Result<Vec<_>, _>>()?
                    .iter(),
            ) {
                super::linux::wslg::ensure_supported_path(root)?;
            }
            arguments.extend([RuntimeString::from("--tmpfs"), runtime(alias)?]);
            if restricted_reads && !synthetic_roots.iter().any(|root| root == alias) {
                synthetic_roots.push(alias.to_path_buf());
            }
        }
        let interop = Path::new("/run/WSL");
        if interop.is_dir() {
            arguments.extend([RuntimeString::from("--tmpfs"), runtime(interop)?]);
            if restricted_reads && !synthetic_roots.iter().any(|root| root == interop) {
                synthetic_roots.push(interop.to_path_buf());
            }
        }
    }

    arguments.extend([RuntimeString::from("--proc"), RuntimeString::from("/proc")]);

    traversable_chmod_targets.sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    for path in &traversable_chmod_targets {
        arguments.extend([
            RuntimeString::from("--chmod"),
            RuntimeString::from("0111"),
            runtime(path)?,
        ]);
    }

    synthetic_roots.sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    for path in &synthetic_roots {
        arguments.extend([RuntimeString::from("--remount-ro"), runtime(path)?]);
    }

    let cwd_native = native(request.cwd.as_runtime_string())?;
    let _ = canonicalize_existing_or_parent(&cwd_native)?;
    let effective_cwd = remap_writable_alias(&cwd_native, &writable_aliases);
    arguments.extend([RuntimeString::from("--chdir"), runtime(&effective_cwd)?]);
    Ok(BwrapPlan {
        arguments,
        missing_protected_paths,
        denied_read_files,
        synthetic_protected_paths,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runtime(path: &Path) -> RuntimeString {
        super::runtime(path).expect("test path must be lossless UTF-8")
    }

    #[test]
    fn read_only_has_no_writable_temp_or_command_directory_mount() {
        let request = ExecRequest {
            argv: vec!["true".into()],
            cwd: "/tmp".into(),
            env: None,
            timeout_ms: None,
        };
        let mut policy = SandboxPolicy::default();
        policy.enforce_filesystem_read_only();
        let plan = build_bwrap_plan(&request, &policy, &RuntimeEnv::new()).unwrap();
        assert!(!plan.arguments.iter().any(|argument| argument == "--bind"));
        assert!(!plan
            .arguments
            .windows(2)
            .any(|pair| pair[0] == "--tmpfs" && pair[1] == "/tmp"));
        assert!(plan
            .arguments
            .iter()
            .any(|argument| argument == "--unshare-net"));
    }

    #[test]
    fn network_grant_preserves_filesystem_read_only_mounts() {
        let request = ExecRequest {
            argv: vec!["true".into()],
            cwd: "/tmp".into(),
            env: None,
            timeout_ms: None,
        };
        let mut policy = SandboxPolicy {
            network_allowed: true,
            ..Default::default()
        };
        policy.enforce_filesystem_read_only();
        let plan = build_bwrap_plan(&request, &policy, &RuntimeEnv::new()).unwrap();
        assert!(!plan
            .arguments
            .iter()
            .any(|argument| argument == "--unshare-net"));
        assert!(!plan.arguments.iter().any(|argument| argument == "--bind"));
        assert!(plan
            .arguments
            .windows(3)
            .any(|part| part[0] == "--ro-bind" && part[1] == "/" && part[2] == "/"));
    }

    #[test]
    fn restricted_reads_seal_synthetic_root_and_dev_after_mounts() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let source = temp.path().join("sources");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&source).unwrap();
        let approved = source.join("approved.txt");
        std::fs::write(&approved, "ok").unwrap();

        let workspace_canonical = std::fs::canonicalize(&workspace).unwrap();
        let approved_canonical = std::fs::canonicalize(&approved).unwrap();

        let request = ExecRequest {
            argv: vec!["true".into()],
            cwd: runtime(&workspace_canonical).into(),
            env: None,
            timeout_ms: None,
        };
        let policy = SandboxPolicy {
            readable_roots: Some(vec![
                runtime(&workspace_canonical),
                runtime(&approved_canonical),
            ]),
            writable_roots: vec![runtime(&workspace_canonical)],
            exclude_tmpdir_env_var: Some(true),
            exclude_slash_tmp: Some(true),
            include_platform_defaults: Some(true),
            ..Default::default()
        };
        let plan = build_bwrap_plan(&request, &policy, &RuntimeEnv::new()).unwrap();
        let owned_args: Vec<String> = plan
            .arguments
            .iter()
            .map(|s| s.try_to_utf8().unwrap())
            .collect();
        let args: Vec<&str> = owned_args.iter().map(String::as_str).collect();

        assert!(args.windows(2).any(|w| w == ["--tmpfs", "/"]));
        assert!(args.windows(2).any(|w| w == ["--dev", "/dev"]));
        assert!(args
            .windows(4)
            .any(|w| w == ["--perms", "1777", "--tmpfs", "/dev/shm"]));
        let proc_idx = args
            .windows(2)
            .position(|w| w == ["--proc", "/proc"])
            .expect("--proc /proc present");
        let dev_seal_idx = args
            .windows(2)
            .position(|w| w == ["--remount-ro", "/dev"])
            .expect("--remount-ro /dev present");
        let root_seal_idx = args
            .windows(2)
            .position(|w| w == ["--remount-ro", "/"])
            .expect("--remount-ro / present");
        let chdir_idx = args
            .iter()
            .position(|arg| *arg == "--chdir")
            .expect("--chdir present");

        assert!(proc_idx < dev_seal_idx);
        assert!(dev_seal_idx < root_seal_idx);
        assert!(root_seal_idx < chdir_idx);
    }

    #[test]
    fn explicit_root_readable_grant_skips_synthetic_root_sealing() {
        let request = ExecRequest {
            argv: vec!["true".into()],
            cwd: "/tmp".into(),
            env: None,
            timeout_ms: None,
        };
        let mut policy = SandboxPolicy {
            readable_roots: Some(vec!["/".into()]),
            ..Default::default()
        };
        policy.enforce_filesystem_read_only();
        let plan = build_bwrap_plan(&request, &policy, &RuntimeEnv::new()).unwrap();
        let owned_args: Vec<String> = plan
            .arguments
            .iter()
            .map(|s| s.try_to_utf8().unwrap())
            .collect();
        let args: Vec<&str> = owned_args.iter().map(String::as_str).collect();
        assert!(args.windows(3).any(|w| w == ["--ro-bind", "/", "/"]));
        assert!(!args.windows(2).any(|w| w == ["--remount-ro", "/"]));
        assert!(!args.windows(2).any(|w| w == ["--remount-ro", "/dev"]));
    }

    #[test]
    fn deny_replaces_exact_writable_bind_without_an_obsolete_verifier() {
        let temp = tempfile::tempdir().unwrap();
        let denied = temp.path().join("hidden");
        std::fs::create_dir(&denied).unwrap();
        let denied = runtime(&denied.canonicalize().unwrap());
        let request = ExecRequest {
            argv: vec!["true".into()],
            cwd: runtime(temp.path()).into(),
            env: None,
            timeout_ms: None,
        };
        for readable_roots in [None, Some(vec![denied.clone()])] {
            let policy = SandboxPolicy {
                readable_roots,
                writable_roots: vec![denied.clone()],
                deny_read_subpaths: Some(vec![denied.clone()]),
                ..Default::default()
            };
            let plan = build_bwrap_plan(&request, &policy, &RuntimeEnv::new()).unwrap();
            assert!(!plan
                .arguments
                .windows(3)
                .any(|w| (w[0] == "--bind" || w[0] == "--ro-bind") && w[2] == denied));
            assert!(plan
                .arguments
                .windows(2)
                .any(|w| w[0] == "--tmpfs" && w[1] == denied));
        }
    }

    #[test]
    fn narrower_writable_child_reopens_denied_parent_and_seals_mask_traversable() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let blocked = workspace.join("blocked");
        let mid = blocked.join("nested");
        let allowed = mid.join("allowed");
        std::fs::create_dir_all(&allowed).unwrap();
        std::fs::write(blocked.join("secret.txt"), "secret").unwrap();

        let workspace_canonical = std::fs::canonicalize(&workspace).unwrap();
        let blocked_canonical = std::fs::canonicalize(&blocked).unwrap();
        let mid_canonical = std::fs::canonicalize(&mid).unwrap();
        let allowed_canonical = std::fs::canonicalize(&allowed).unwrap();

        let request = ExecRequest {
            argv: vec!["true".into()],
            cwd: runtime(&workspace_canonical).into(),
            env: None,
            timeout_ms: None,
        };
        let policy = SandboxPolicy {
            writable_roots: vec![runtime(&workspace_canonical), runtime(&allowed_canonical)],
            deny_read_subpaths: Some(vec![runtime(&blocked_canonical)]),
            exclude_tmpdir_env_var: Some(true),
            exclude_slash_tmp: Some(true),
            ..Default::default()
        };
        let plan = build_bwrap_plan(&request, &policy, &RuntimeEnv::new()).unwrap();
        let owned_args: Vec<String> = plan
            .arguments
            .iter()
            .map(|s| s.try_to_utf8().unwrap())
            .collect();
        let args: Vec<&str> = owned_args.iter().map(String::as_str).collect();

        let blocked_str = runtime(&blocked_canonical).try_to_utf8().unwrap();
        let mid_str = runtime(&mid_canonical).try_to_utf8().unwrap();
        let allowed_str = runtime(&allowed_canonical).try_to_utf8().unwrap();

        let mask_idx = args
            .windows(4)
            .position(|w| w == ["--perms", "0311", "--tmpfs", blocked_str.as_str()])
            .expect("traversable tmpfs mask emitted before child mount");
        let mid_dir_idx = args
            .windows(4)
            .position(|w| w == ["--perms", "0311", "--dir", mid_str.as_str()])
            .expect("intermediate dir created before child mount");
        let allowed_bind_idx = args
            .windows(3)
            .position(|w| w == ["--bind", allowed_str.as_str(), allowed_str.as_str()])
            .expect("child writable bind emitted");
        let mid_chmod_idx = args
            .windows(3)
            .position(|w| w == ["--chmod", "0111", mid_str.as_str()])
            .expect("intermediate dir stripped of write bit");
        let blocked_chmod_idx = args
            .windows(3)
            .position(|w| w == ["--chmod", "0111", blocked_str.as_str()])
            .expect("mask dir stripped of write bit");
        let blocked_seal_idx = args
            .windows(2)
            .position(|w| w == ["--remount-ro", blocked_str.as_str()])
            .expect("mask tmpfs sealed read-only");

        assert!(mask_idx < mid_dir_idx);
        assert!(mid_dir_idx < allowed_bind_idx);
        assert!(allowed_bind_idx < mid_chmod_idx);
        assert!(mid_chmod_idx < blocked_chmod_idx);
        assert!(blocked_chmod_idx < blocked_seal_idx);
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_writable_root_remaps_read_only_and_deny_subpaths() {
        let temp = tempfile::tempdir().unwrap();
        let real_root = temp.path().join("real");
        let locked_link_target = temp.path().join("outside-target");
        std::fs::create_dir_all(&real_root).unwrap();
        std::fs::write(&locked_link_target, "outside").unwrap();
        let alias_root = temp.path().join("alias");
        std::os::unix::fs::symlink(&real_root, &alias_root).unwrap();
        std::os::unix::fs::symlink(&locked_link_target, real_root.join("escape-link")).unwrap();

        let request = ExecRequest {
            argv: vec!["true".into()],
            cwd: runtime(&alias_root).into(),
            env: None,
            timeout_ms: None,
        };
        let policy = SandboxPolicy {
            writable_roots: vec![runtime(&alias_root)],
            read_only_subpaths: Some(vec![runtime(&alias_root.join("escape-link"))]),
            exclude_tmpdir_env_var: Some(true),
            exclude_slash_tmp: Some(true),
            ..Default::default()
        };
        let err = build_bwrap_plan(&request, &policy, &RuntimeEnv::new())
            .err()
            .expect("mutable symlink under symlinked writable root must be rejected");
        assert!(err.contains("symlink"), "unexpected error: {err}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_live_restricted_reads_seal_synthetic_mounts_and_preserve_carveouts() {
        use crate::types::sandbox::SandboxBackend;
        use std::process::Command;

        let sandbox = crate::sandbox::LinuxSandbox::new();
        if !sandbox.is_available() {
            // In unit test binaries without the adjacent helper built yet, locate target/<profile>/klaus-sandbox-linux if present.
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let blocked = workspace.join("blocked");
        let reopened = blocked.join("allowed");
        let sources = temp.path().join("sources");
        std::fs::create_dir_all(&reopened).unwrap();
        std::fs::create_dir_all(&sources).unwrap();
        std::fs::write(blocked.join("secret.txt"), "top-secret").unwrap();
        let approved = sources.join("approved.txt");
        std::fs::write(&approved, "approved-payload").unwrap();

        let script = r#"
            set -eu
            test "$(cat "$1")" = "approved-payload"
            printf ok > /dev/null
            if mv "$2" "$2.renamed" 2>/dev/null; then exit 21; fi
            if mkdir /dev/ungranted 2>/dev/null; then exit 22; fi
            if mkdir /ungranted-root-dir 2>/dev/null; then exit 23; fi
            if ls "$3" >/dev/null 2>&1; then exit 24; fi
            if cat "$3/secret.txt" >/dev/null 2>&1; then exit 25; fi
            printf carved > "$4/out.txt"
        "#;
        let request = ExecRequest {
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                script.into(),
                "probe".into(),
                runtime(&approved),
                runtime(&sources),
                runtime(&blocked),
                runtime(&reopened),
            ],
            cwd: runtime(&workspace).into(),
            env: None,
            timeout_ms: None,
        };
        let policy = SandboxPolicy {
            readable_roots: Some(vec![runtime(&workspace), runtime(&approved)]),
            writable_roots: vec![runtime(&workspace), runtime(&reopened)],
            deny_read_subpaths: Some(vec![runtime(&blocked)]),
            exclude_tmpdir_env_var: Some(true),
            exclude_slash_tmp: Some(true),
            include_platform_defaults: Some(true),
            ..Default::default()
        };
        let spec = sandbox.transform(&request, &policy);
        let file = spec.file.try_to_utf8().unwrap();
        let spec_args: Vec<String> = spec.args.iter().map(|s| s.try_to_utf8().unwrap()).collect();
        let cwd = spec.cwd.as_runtime_string().try_to_utf8().unwrap();
        let output = Command::new(&file)
            .args(&spec_args)
            .current_dir(&cwd)
            .output()
            .unwrap();
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("namespace")
                    || stderr.contains("unshare")
                    || stderr.contains("Operation not permitted"),
                "live Linux sandbox failed unexpectedly (status {:?}): {stderr}",
                output.status.code()
            );
            return;
        }
        assert_eq!(
            std::fs::read_to_string(reopened.join("out.txt")).unwrap(),
            "carved"
        );
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_native_path_is_rejected_without_replacement_char() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let raw = PathBuf::from(OsString::from_vec(b"/tmp/bwrap-bad-\xff-dir".to_vec()));
        let err =
            lossless_utf8_runtime_string(&raw).expect_err("non-UTF-8 native path must be rejected");
        assert!(
            err.contains("UTF-8"),
            "expected UTF-8 error message, got: {err}"
        );
    }

    #[test]
    fn direct_non_lossless_runtime_paths_are_rejected_across_mount_roles() {
        let bad = RuntimeString::from_utf16(vec![
            u16::from(b'/'),
            u16::from(b't'),
            u16::from(b'm'),
            u16::from(b'p'),
            u16::from(b'/'),
            0xd800,
        ]);
        let valid_cwd = RuntimePath::from("/tmp");

        let cases: Vec<(&str, ExecRequest, SandboxPolicy, RuntimeEnv)> = vec![
            (
                "cwd",
                ExecRequest {
                    argv: vec!["true".into()],
                    cwd: RuntimePath::from(bad.clone()),
                    env: None,
                    timeout_ms: None,
                },
                SandboxPolicy {
                    exclude_tmpdir_env_var: Some(true),
                    exclude_slash_tmp: Some(true),
                    ..Default::default()
                },
                RuntimeEnv::new(),
            ),
            (
                "writable_root",
                ExecRequest {
                    argv: vec!["true".into()],
                    cwd: valid_cwd.clone(),
                    env: None,
                    timeout_ms: None,
                },
                SandboxPolicy {
                    writable_roots: vec![bad.clone()],
                    exclude_tmpdir_env_var: Some(true),
                    exclude_slash_tmp: Some(true),
                    ..Default::default()
                },
                RuntimeEnv::new(),
            ),
            (
                "readable_root",
                ExecRequest {
                    argv: vec!["true".into()],
                    cwd: valid_cwd.clone(),
                    env: None,
                    timeout_ms: None,
                },
                SandboxPolicy {
                    readable_roots: Some(vec![bad.clone()]),
                    exclude_tmpdir_env_var: Some(true),
                    exclude_slash_tmp: Some(true),
                    ..Default::default()
                },
                RuntimeEnv::new(),
            ),
            (
                "read_only_subpath",
                ExecRequest {
                    argv: vec!["true".into()],
                    cwd: valid_cwd.clone(),
                    env: None,
                    timeout_ms: None,
                },
                SandboxPolicy {
                    read_only_subpaths: Some(vec![bad.clone()]),
                    exclude_tmpdir_env_var: Some(true),
                    exclude_slash_tmp: Some(true),
                    ..Default::default()
                },
                RuntimeEnv::new(),
            ),
            (
                "deny_read_subpath",
                ExecRequest {
                    argv: vec!["true".into()],
                    cwd: valid_cwd.clone(),
                    env: None,
                    timeout_ms: None,
                },
                SandboxPolicy {
                    deny_read_subpaths: Some(vec![bad.clone()]),
                    exclude_tmpdir_env_var: Some(true),
                    exclude_slash_tmp: Some(true),
                    ..Default::default()
                },
                RuntimeEnv::new(),
            ),
            (
                "tmpdir_env",
                ExecRequest {
                    argv: vec!["true".into()],
                    cwd: valid_cwd,
                    env: None,
                    timeout_ms: None,
                },
                SandboxPolicy {
                    exclude_slash_tmp: Some(true),
                    ..Default::default()
                },
                {
                    let mut env = RuntimeEnv::new();
                    env.insert(RuntimeString::from("TMPDIR"), bad);
                    env
                },
            ),
        ];

        for (label, request, policy, env) in cases {
            let err = build_bwrap_plan(&request, &policy, &env)
                .err()
                .unwrap_or_else(|| panic!("{label}: non-lossless path must be rejected"));
            assert!(
                err.contains("UTF-8"),
                "{label}: expected UTF-8 rejection, got: {err}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn utf8_symlink_targeting_non_utf8_path_is_rejected_without_replacement() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();

        let mut target_bytes = temp.path().as_os_str().as_encoded_bytes().to_vec();
        target_bytes.extend_from_slice(b"/bad-\xff-target");
        let non_utf8_target = PathBuf::from(OsString::from_vec(target_bytes));
        // Creating a real non-UTF-8 directory succeeds on Linux ext4/tmpfs and
        // may return EINVAL on APFS; either way the symlink carries raw invalid
        // UTF-8 bytes in its target and must be rejected without U+FFFD fallback.
        let _ = std::fs::create_dir_all(&non_utf8_target);

        let link = temp.path().join("utf8-link");
        std::os::unix::fs::symlink(&non_utf8_target, &link).unwrap();

        let base_request = ExecRequest {
            argv: vec!["true".into()],
            cwd: runtime(&workspace).into(),
            env: None,
            timeout_ms: None,
        };

        // 1. Writable root symlink -> non-UTF-8 target
        let writable_err = build_bwrap_plan(
            &base_request,
            &SandboxPolicy {
                writable_roots: vec![runtime(&link)],
                exclude_tmpdir_env_var: Some(true),
                exclude_slash_tmp: Some(true),
                ..Default::default()
            },
            &RuntimeEnv::new(),
        )
        .err()
        .expect("writable symlink targeting non-UTF-8 path must be rejected");
        assert!(writable_err.contains("UTF-8"), "{writable_err}");

        // 2. Standalone readable root symlink -> non-UTF-8 target
        let readable_err = build_bwrap_plan(
            &base_request,
            &SandboxPolicy {
                readable_roots: Some(vec![runtime(&workspace), runtime(&link)]),
                writable_roots: vec![runtime(&workspace)],
                exclude_tmpdir_env_var: Some(true),
                exclude_slash_tmp: Some(true),
                ..Default::default()
            },
            &RuntimeEnv::new(),
        )
        .err()
        .expect("readable symlink targeting non-UTF-8 path must be rejected");
        assert!(readable_err.contains("UTF-8"), "{readable_err}");

        // 3. Denied read subpath symlink -> non-UTF-8 target
        let deny_err = build_bwrap_plan(
            &base_request,
            &SandboxPolicy {
                writable_roots: vec![runtime(&workspace)],
                deny_read_subpaths: Some(vec![runtime(&link)]),
                exclude_tmpdir_env_var: Some(true),
                exclude_slash_tmp: Some(true),
                ..Default::default()
            },
            &RuntimeEnv::new(),
        )
        .err()
        .expect("deny-read symlink targeting non-UTF-8 path must be rejected");
        assert!(deny_err.contains("UTF-8"), "{deny_err}");

        // 4. CWD symlink -> non-UTF-8 target even in read-only mode with exclude_cwd
        let mut ro_policy = SandboxPolicy {
            exclude_cwd: Some(true),
            exclude_tmpdir_env_var: Some(true),
            exclude_slash_tmp: Some(true),
            ..Default::default()
        };
        ro_policy.enforce_filesystem_read_only();
        let cwd_err = build_bwrap_plan(
            &ExecRequest {
                argv: vec!["true".into()],
                cwd: runtime(&link).into(),
                env: None,
                timeout_ms: None,
            },
            &ro_policy,
            &RuntimeEnv::new(),
        )
        .err()
        .expect("cwd symlink targeting non-UTF-8 path must be rejected");
        assert!(cwd_err.contains("UTF-8"), "{cwd_err}");
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_gitdir_pointer_in_writable_root_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::write(workspace.join(".git"), b"gitdir: /tmp/bad-\xff-gitdir\n").unwrap();

        let err = build_bwrap_plan(
            &ExecRequest {
                argv: vec!["true".into()],
                cwd: runtime(&workspace).into(),
                env: None,
                timeout_ms: None,
            },
            &SandboxPolicy {
                writable_roots: vec![runtime(&workspace)],
                exclude_tmpdir_env_var: Some(true),
                exclude_slash_tmp: Some(true),
                ..Default::default()
            },
            &RuntimeEnv::new(),
        )
        .err()
        .expect("non-UTF-8 gitdir pointer must be rejected");
        assert!(err.contains("UTF-8"), "{err}");
    }
}
