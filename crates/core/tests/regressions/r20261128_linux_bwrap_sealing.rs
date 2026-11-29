//! Defect: under read-restricted Linux Bubblewrap policies (`--tmpfs /` +
//! `--dev /dev`), synthetic backing directories stayed writable inside the
//! namespace, standalone symlinked read grants (including usrmerge `/bin` and
//! `/lib`) were canonicalized away from their logical paths, and denied
//! directory masks wiped out narrower writable submounts.
//! Root cause: `build_bwrap_plan` and the outer helper did not seal synthetic
//! backing mounts after setup, canonicalized standalone readable roots, and
//! emitted all directory deny masks after writable binds instead of depth-
//! ordering and sealing traversable masks.

#[cfg(target_os = "linux")]
mod linux_live {
    use std::fs;
    use std::path::Path;
    use std::process::Command;

    use klaus_agent_core::runtime_values::RuntimeString;
    use klaus_agent_core::sandbox::LinuxSandbox;
    use klaus_agent_core::types::sandbox::{ExecRequest, SandboxBackend, SandboxPolicy};

    fn rt(path: &Path) -> RuntimeString {
        RuntimeString::from(path.to_str().unwrap())
    }

    #[test]
    fn linux_sandbox_end_to_end_seals_synthetic_mounts_and_preserves_nested_carveouts() {
        let sandbox = LinuxSandbox::new();
        assert!(
            sandbox.is_available(),
            "klaus-sandbox-linux helper must sit beside the test binary directory"
        );

        let temp = tempfile::tempdir().unwrap();
        let real_workspace = temp.path().join("real-workspace");
        let alias_workspace = temp.path().join("alias-workspace");
        let blocked = real_workspace.join("blocked");
        let reopened = blocked.join("nested").join("allowed");
        let sources = temp.path().join("sources");
        let outside = temp.path().join("outside");

        fs::create_dir_all(&reopened).unwrap();
        fs::create_dir_all(&sources).unwrap();
        fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&real_workspace, &alias_workspace).unwrap();

        fs::write(blocked.join("secret.txt"), "top-secret").unwrap();
        let outside_target = outside.join("target.txt");
        fs::write(&outside_target, "approved-symlink-payload").unwrap();
        let approved_link = sources.join("approved.txt");
        std::os::unix::fs::symlink(&outside_target, &approved_link).unwrap();

        let script = concat!(
            "set -eu; ",
            "test \"$(cat \"$1\")\" = 'approved-symlink-payload'; ",
            "if test -e \"$2\"; then exit 40; fi; ",
            "printf ok > /dev/null; ",
            "if mv \"$3\" \"$3.renamed\" 2>/dev/null; then exit 41; fi; ",
            "if mkdir /dev/ungranted 2>/dev/null; then exit 42; fi; ",
            "if mkdir /ungranted-root-dir 2>/dev/null; then exit 43; fi; ",
            "if ls \"$5\" >/dev/null 2>&1; then exit 45; fi; ",
            "if cat \"$5/secret.txt\" >/dev/null 2>&1; then exit 46; fi; ",
            "if touch \"$5/nested/probe\" 2>/dev/null; then exit 47; fi; ",
            "printf end-to-end-ok > \"$6/out.txt\""
        );

        let policy = SandboxPolicy {
            readable_roots: Some(vec![rt(&alias_workspace), rt(&approved_link)]),
            writable_roots: vec![
                rt(&alias_workspace),
                rt(&alias_workspace.join("blocked/nested/allowed")),
            ],
            deny_read_subpaths: Some(vec![rt(&alias_workspace.join("blocked"))]),
            exclude_tmpdir_env_var: Some(true),
            exclude_slash_tmp: Some(true),
            include_platform_defaults: Some(true),
            ..Default::default()
        };

        let request = ExecRequest {
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                script.into(),
                "probe".into(),
                rt(&approved_link),
                rt(&outside_target),
                rt(&sources),
                rt(&real_workspace),
                rt(&blocked),
                rt(&reopened),
            ],
            cwd: rt(&alias_workspace).into(),
            env: None,
            timeout_ms: None,
        };

        let spec = sandbox.transform(&request, &policy);
        let file = spec.file.try_to_utf8().unwrap();
        let args: Vec<String> = spec.args.iter().map(|s| s.try_to_utf8().unwrap()).collect();
        let cwd = spec.cwd.as_runtime_string().try_to_utf8().unwrap();

        let output = Command::new(&file)
            .args(&args)
            .current_dir(&cwd)
            .output()
            .unwrap();

        let stderr = String::from_utf8_lossy(&output.stderr);
        if !output.status.success()
            && (stderr.contains("namespace")
                || stderr.contains("unshare")
                || stderr.contains("Operation not permitted"))
        {
            eprintln!("namespace unavailable on host: {stderr}");
            return;
        }
        assert!(
            output.status.success(),
            "end-to-end Linux sandbox command failed (code {:?}): {stderr}",
            output.status.code()
        );
        assert_eq!(
            fs::read_to_string(reopened.join("out.txt")).unwrap(),
            "end-to-end-ok"
        );

        // Also verify `--protect-missing` supervision still works when `/` is sealed read-only.
        let git_probe = ExecRequest {
            argv: vec![
                "/bin/sh".into(),
                "-c".into(),
                "mkdir \"$1/.git\"".into(),
                "probe".into(),
                rt(&real_workspace),
            ],
            cwd: rt(&alias_workspace).into(),
            env: None,
            timeout_ms: None,
        };
        let git_spec = sandbox.transform(&git_probe, &policy);
        let git_out = Command::new(git_spec.file.try_to_utf8().unwrap())
            .args(git_spec.args.iter().map(|s| s.try_to_utf8().unwrap()))
            .current_dir(git_spec.cwd.as_runtime_string().try_to_utf8().unwrap())
            .output()
            .unwrap();
        assert!(
            !git_out.status.success(),
            "creating missing .git under writable root must fail"
        );
        assert!(
            !real_workspace.join(".git").exists(),
            "missing .git must be removed by supervisor"
        );
    }
}
