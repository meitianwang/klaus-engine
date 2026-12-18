//! Work item 20261218-4: standalone readable mounts retained their logical
//! names but only physical paths received directory and file read masks.

#[cfg(unix)]
#[test]
fn readable_bind_destinations_replay_denies_after_narrower_grants() {
    use klaus_agent_core::runtime_process::RuntimeEnv;
    use klaus_agent_core::runtime_values::RuntimeString;
    use klaus_agent_core::sandbox::bubblewrap::build_bwrap_plan;
    use klaus_agent_core::types::sandbox::{ExecRequest, SandboxPolicy};
    use std::fs;
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let path = |name: &str| RuntimeString::from(root.join(name).to_str().unwrap());
    fs::create_dir_all(root.join("physical/private/grant/closed")).unwrap();
    fs::create_dir_all(root.join("physical-other")).unwrap();
    fs::write(root.join("physical/private/grant/hidden"), "fixture").unwrap();
    fs::write(root.join("physical/private/covered"), "fixture").unwrap();
    symlink("physical", root.join("alias")).unwrap();
    symlink("alias", root.join("second")).unwrap();
    symlink("physical/private/grant", root.join("separate")).unwrap();
    symlink("physical-other", root.join("neighbor")).unwrap();
    let request = ExecRequest {
        argv: vec!["true".into()],
        cwd: path("alias").into(),
        env: None,
        timeout_ms: None,
    };
    let policy = SandboxPolicy {
        readable_roots: Some(vec![
            path("physical"),
            path("alias"),
            path("second"),
            path("neighbor"),
            path("alias/private/grant"),
            path("separate"),
        ]),
        deny_read_subpaths: Some(vec![
            path("physical/private"),
            path("second/private"),
            path("alias/private/covered"),
            path("physical/private/grant/closed"),
            path("second/private/grant/hidden"),
        ]),
        exclude_cwd: Some(true),
        exclude_slash_tmp: Some(true),
        exclude_tmpdir_env_var: Some(true),
        filesystem_read_only: true,
        ..Default::default()
    };
    let plan = build_bwrap_plan(&request, &policy, &RuntimeEnv::new()).unwrap();
    let args = &plan.arguments;
    let step = |op: &str, target: &str| {
        args.windows(2)
            .position(|pair| pair == [RuntimeString::from(op), path(target)])
            .unwrap_or_else(|| panic!("missing {op} on {target}"))
    };
    let bind = |source: &str, target: &str| {
        args.windows(3)
            .position(|triple| {
                triple == [RuntimeString::from("--ro-bind"), path(source), path(target)]
            })
            .unwrap_or_else(|| panic!("missing read grant {source} at {target}"))
    };
    let parent = step("--tmpfs", "alias/private");
    let grant = bind("physical/private/grant", "alias/private/grant");
    assert!(bind("physical", "alias") < parent && parent < grant);
    assert!(grant < step("--tmpfs", "alias/private/grant/closed"));
    assert!(grant < step("--remount-ro", "alias/private"));
    assert!(!args
        .windows(3)
        .any(|triple| { triple[0] == "--chmod" && triple[2] == path("alias/private/grant") }));
    assert!(bind("physical/private/grant", "separate") < step("--tmpfs", "separate/closed"));
    for sealed in ["physical/private", "second/private"] {
        assert!(step("--tmpfs", sealed) < step("--remount-ro", sealed));
    }
    assert!(!args.contains(&path("neighbor/private")));
    assert_eq!(plan.denied_read_files.len(), 2);
    assert!(plan
        .denied_read_files
        .contains(&path("alias/private/grant/hidden")));
    assert!(plan.denied_read_files.contains(&path("separate/hidden")));
}
