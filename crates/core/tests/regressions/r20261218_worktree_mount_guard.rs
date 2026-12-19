//! Work item 20261218-6: forced Git removal could cross a mount or a
//! substituted checkout root. Validate the directory before handing it to Git.

#[cfg(unix)]
#[tokio::test]
async fn removal_requires_a_real_checkout_root_but_leaves_nested_links_alone() {
    use klaus_agent_core::runtime_process::RuntimeProcessContext;
    use klaus_agent_core::runtime_values::RuntimePath;
    use klaus_agent_core::worktree::worktree::{get_or_create_worktree, remove_worktree};
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().canonicalize().unwrap();
    let git = |args: &[&str]| {
        let result = std::process::Command::new("git")
            .current_dir(&repo)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
    };
    git(&["init", "-b", "main"]);
    git(&[
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.invalid",
        "commit",
        "--allow-empty",
        "-m",
        "base",
    ]);
    let process = RuntimeProcessContext::initialize(
        super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor(),
    )
    .unwrap();
    let root = RuntimePath::from(repo.to_str().unwrap());
    let created = get_or_create_worktree(&process, &root, "sample", None)
        .await
        .unwrap();
    let tree = std::path::PathBuf::from(
        created
            .worktree_path
            .as_runtime_string()
            .try_to_utf8()
            .unwrap(),
    );
    let alias = repo.join("alias");
    symlink(&tree, &alias).unwrap();
    let target = repo.join("outside");
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("marker"), "unchanged").unwrap();
    symlink(&target, tree.join("nested")).unwrap();
    let reason = remove_worktree(
        &process,
        &root,
        &RuntimePath::from(alias.to_str().unwrap()),
        Some(&created.worktree_branch),
    )
    .await
    .unwrap_err();
    assert!(reason.contains("manually unmount"));
    assert!(tree.join(".git").is_file());
    // A failed forced removal must not delete the old branch of a detached checkout.
    git(&["-C", tree.to_str().unwrap(), "checkout", "--detach"]);
    git(&["worktree", "lock", tree.to_str().unwrap()]);
    remove_worktree(
        &process,
        &root,
        &created.worktree_path,
        Some(&created.worktree_branch),
    )
    .await
    .unwrap_err();
    assert!(tree.join(".git").is_file());
    git(&["worktree", "unlock", tree.to_str().unwrap()]);
    git(&[
        "show-ref",
        "--verify",
        &format!(
            "refs/heads/{}",
            created.worktree_branch.try_to_utf8().unwrap()
        ),
    ]);
    remove_worktree(
        &process,
        &root,
        &created.worktree_path,
        Some(&created.worktree_branch),
    )
    .await
    .unwrap();
    assert!(!tree.exists());
    assert_eq!(
        std::fs::read_to_string(target.join("marker")).unwrap(),
        "unchanged"
    );
    process.shutdown().await.unwrap();
}

#[cfg(windows)]
#[tokio::test]
async fn removal_rejects_substituted_and_nested_ntfs_junctions_without_touching_targets() {
    use klaus_agent_core::runtime_process::RuntimeProcessContext;
    use klaus_agent_core::runtime_values::RuntimePath;
    use klaus_agent_core::worktree::worktree::{get_or_create_worktree, remove_worktree};
    use std::path::{Path, PathBuf};

    fn create_ntfs_junction(target: &Path, link: &Path) {
        let output = std::process::Command::new("cmd")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(link)
            .arg(target)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    let temp = tempfile::tempdir().unwrap();
    let canonical = temp.path().canonicalize().unwrap();
    let canonical_str = canonical.to_str().unwrap();
    let repo = PathBuf::from(canonical_str.strip_prefix(r"\\?\").unwrap_or(canonical_str));
    let git = |args: &[&str]| {
        let result = std::process::Command::new("git")
            .current_dir(&repo)
            .env("GIT_CONFIG_GLOBAL", "NUL")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .args(args)
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
    };
    git(&["init", "-b", "main"]);
    git(&[
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.invalid",
        "commit",
        "--allow-empty",
        "-m",
        "base",
    ]);
    let process = RuntimeProcessContext::initialize(
        super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor(),
    )
    .unwrap();
    let root = RuntimePath::from(repo.to_str().unwrap());
    let created = get_or_create_worktree(&process, &root, "sample", None)
        .await
        .unwrap();
    let tree = PathBuf::from(
        created
            .worktree_path
            .as_runtime_string()
            .try_to_utf8()
            .unwrap(),
    );

    let alias = repo.join("alias");
    create_ntfs_junction(&tree, &alias);
    let alias_reason = remove_worktree(
        &process,
        &root,
        &RuntimePath::from(alias.to_str().unwrap()),
        Some(&created.worktree_branch),
    )
    .await
    .unwrap_err();
    assert!(alias_reason.contains("manually unmount"), "{alias_reason}");
    assert!(tree.join(".git").is_file());

    let target = repo.join("outside");
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("marker"), "unchanged").unwrap();
    let nested_parent = tree.join("deep").join("sub");
    std::fs::create_dir_all(&nested_parent).unwrap();
    let nested_junction = nested_parent.join("mounted");
    create_ntfs_junction(&target, &nested_junction);

    // Detach first so branch preservation on failed removal is verified too.
    git(&["-C", tree.to_str().unwrap(), "checkout", "--detach"]);
    let nested_reason = remove_worktree(
        &process,
        &root,
        &created.worktree_path,
        Some(&created.worktree_branch),
    )
    .await
    .unwrap_err();
    assert!(
        nested_reason.contains("manually unmount"),
        "{nested_reason}"
    );
    assert!(tree.join(".git").is_file());
    assert_eq!(
        std::fs::read_to_string(target.join("marker")).unwrap(),
        "unchanged"
    );

    std::fs::remove_dir(&nested_junction).unwrap();
    assert_eq!(
        std::fs::read_to_string(target.join("marker")).unwrap(),
        "unchanged"
    );

    git(&["worktree", "lock", tree.to_str().unwrap()]);
    remove_worktree(
        &process,
        &root,
        &created.worktree_path,
        Some(&created.worktree_branch),
    )
    .await
    .unwrap_err();
    assert!(tree.join(".git").is_file());
    git(&["worktree", "unlock", tree.to_str().unwrap()]);
    git(&[
        "show-ref",
        "--verify",
        &format!(
            "refs/heads/{}",
            created.worktree_branch.try_to_utf8().unwrap()
        ),
    ]);

    remove_worktree(
        &process,
        &root,
        &created.worktree_path,
        Some(&created.worktree_branch),
    )
    .await
    .unwrap();
    assert!(!tree.exists());
    assert_eq!(
        std::fs::read_to_string(target.join("marker")).unwrap(),
        "unchanged"
    );
    process.shutdown().await.unwrap();
}
