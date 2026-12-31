//! Regression tests for unconditional read protection of host OAuth and
//! remote-control credential files across PermissionEngine (including
//! DangerFullAccess), ReadTool, GrepTool (direct, symlink, and directory scan),
//! GlobTool, and sandbox read-deny policy generation.

use super::r20261015_browser_diagnostics_and_targets::make_ctx;
use super::r7c876d49_spec_restores_latest_permission_policy::process_supervisor;
use klaus_agent_core::fs::host_credentials::HOST_CREDENTIAL_DENIED_MESSAGE;
use klaus_agent_core::permission::engine::{
    PermissionDecision, PermissionEngine, StaticPermissionEngine,
};
use klaus_agent_core::runtime_process::{RuntimeEnv, RuntimeProcessContext};
use klaus_agent_core::runtime_values::{RuntimeJson, RuntimeObject, RuntimePath, RuntimeString};
use klaus_agent_core::sandbox::policy::compute_read_denies;
use klaus_agent_core::sandbox::seatbelt::build_seatbelt_profile;
use klaus_agent_core::schemas::config::default_config;
use klaus_agent_core::schemas::content::OutputBlock;
use klaus_agent_core::tools::builtins::glob::create_glob_tool;
use klaus_agent_core::tools::builtins::grep::create_grep_tool;
use klaus_agent_core::tools::builtins::read::create_read_tool;
use klaus_agent_core::types::permission::{ApprovalPolicy, SandboxMode};
use klaus_agent_core::types::sandbox::SandboxPolicy;
use klaus_agent_core::types::tool::ToolResult;

struct ConfigDirEnvGuard {
    prev: Option<std::ffi::OsString>,
}

impl ConfigDirEnvGuard {
    fn set(path: &std::path::Path) -> Self {
        let prev = std::env::var_os("KLAUS_CONFIG_DIR");
        // SAFETY: integration tests run isolated under nextest or serialized per test binary.
        unsafe {
            std::env::set_var("KLAUS_CONFIG_DIR", path);
        }
        Self { prev }
    }
}

impl Drop for ConfigDirEnvGuard {
    fn drop(&mut self) {
        // SAFETY: restore prior environment value on drop.
        unsafe {
            match &self.prev {
                Some(v) => std::env::set_var("KLAUS_CONFIG_DIR", v),
                None => std::env::remove_var("KLAUS_CONFIG_DIR"),
            }
        }
    }
}

fn json_obj(entries: &[(&str, &str)]) -> RuntimeJson {
    let mut obj = RuntimeObject::new();
    for (k, v) in entries {
        obj.insert(*k, RuntimeJson::String(RuntimeString::from(*v)));
    }
    RuntimeJson::Object(obj)
}

fn model_text(res: &ToolResult) -> String {
    res.serializable
        .model_content
        .iter()
        .filter_map(|b| match b {
            OutputBlock::Text(t) => {
                Some(String::from_utf8_lossy(&t.text.to_node_utf8()).into_owned())
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn host_credentials_are_unconditionally_blocked_even_under_danger_full_access() {
    let root = tempfile::tempdir().unwrap();
    let config_dir = root.path().join("klaus-home");
    let skills_dir = config_dir.join("skills").join("demo");
    let memory_dir = config_dir.join("memory");
    let workspace = root.path().join("workspace");
    std::fs::create_dir_all(&skills_dir).unwrap();
    std::fs::create_dir_all(&memory_dir).unwrap();
    std::fs::create_dir_all(&workspace).unwrap();

    // Isolated config directory; never touches real ~/.klaus.
    let _guard = ConfigDirEnvGuard::set(&config_dir);

    let secret_marker = "SUPER_SECRET_OAUTH_TOKEN_20261231";
    let antigravity = config_dir.join("antigravity-auth.json");
    let antigravity_bak = config_dir.join("antigravity-auth.json.bak-20261231");
    let claude_oauth = config_dir.join("claude-subscription-oauth.json");
    let cursor_oauth = config_dir.join("cursor-subscription-oauth.json");
    let cred_key = config_dir.join("cred.key");
    let cred_enc = config_dir.join("credentials.enc");
    let exec_token = config_dir.join("exec.token");

    for file in [
        &antigravity,
        &antigravity_bak,
        &claude_oauth,
        &cursor_oauth,
        &cred_key,
        &cred_enc,
        &exec_token,
    ] {
        std::fs::write(file, format!("token={secret_marker}\n")).unwrap();
    }

    let skill_file = skills_dir.join("SKILL.md");
    let memory_file = memory_dir.join("MEMORY.md");
    let config_file = config_dir.join("config.toml");
    std::fs::write(&skill_file, format!("skill_ref={secret_marker}\n")).unwrap();
    std::fs::write(&memory_file, format!("memory_ref={secret_marker}\n")).unwrap();
    std::fs::write(&config_file, format!("config_ref={secret_marker}\n")).unwrap();

    #[cfg(unix)]
    let symlink_in_workspace = {
        let link = workspace.join("alias.json");
        std::os::unix::fs::symlink(&antigravity, &link).unwrap();
        link
    };

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut ctx = make_ctx(workspace.to_str().unwrap(), process);
    ctx.sandbox_mode = Some(SandboxMode::DangerFullAccess);
    ctx.approval_policy = Some(ApprovalPolicy::Never);

    let read_tool = create_read_tool();
    let grep_tool = create_grep_tool();
    let glob_tool = create_glob_tool();
    let engine = StaticPermissionEngine::new(&default_config());

    // 1. PermissionEngine denies direct credential reads even under DangerFullAccess.
    for blocked in [
        &antigravity,
        &antigravity_bak,
        &claude_oauth,
        &cursor_oauth,
        &cred_key,
        &cred_enc,
        &exec_token,
    ] {
        let decision = engine
            .evaluate(
                read_tool.as_ref(),
                &json_obj(&[("path", blocked.to_str().unwrap())]),
                &ctx,
            )
            .await;
        assert!(
            matches!(decision, PermissionDecision::Deny { ref message, .. } if message.contains("unconditionally denied")),
            "expected DangerFullAccess PermissionEngine to deny {}, got {decision:?}",
            blocked.display()
        );
    }

    // 2. PermissionEngine denies symlink indirection into host credentials.
    #[cfg(unix)]
    {
        let decision = engine
            .evaluate(
                read_tool.as_ref(),
                &json_obj(&[("path", symlink_in_workspace.to_str().unwrap())]),
                &ctx,
            )
            .await;
        assert!(
            matches!(decision, PermissionDecision::Deny { .. }),
            "expected symlink to credential file to be denied under DangerFullAccess, got {decision:?}"
        );
    }

    // 3. Normal ~/.klaus files remain allowed by PermissionEngine and readable by ReadTool.
    for allowed in [&skill_file, &memory_file, &config_file] {
        let input = json_obj(&[("path", allowed.to_str().unwrap())]);
        let decision = engine.evaluate(read_tool.as_ref(), &input, &ctx).await;
        assert!(
            matches!(decision, PermissionDecision::Allow { .. }),
            "expected normal config file {} to remain allowed, got {decision:?}",
            allowed.display()
        );
        let read_res = read_tool.call(input, &ctx, None).await.unwrap();
        assert_ne!(read_res.serializable.is_error, Some(true));
    }

    // 4. ReadTool itself rejects direct & symlink credential reads even if called directly.
    let direct_err = match read_tool
        .call(
            json_obj(&[("path", antigravity.to_str().unwrap())]),
            &ctx,
            None,
        )
        .await
    {
        Ok(_) => panic!("expected direct credential read to fail"),
        Err(err) => err,
    };
    assert!(
        direct_err.message.contains(HOST_CREDENTIAL_DENIED_MESSAGE),
        "unexpected direct read error: {}",
        String::from_utf8_lossy(&direct_err.message.to_node_utf8())
    );
    #[cfg(unix)]
    {
        let symlink_err = match read_tool
            .call(
                json_obj(&[("path", symlink_in_workspace.to_str().unwrap())]),
                &ctx,
                None,
            )
            .await
        {
            Ok(_) => panic!("expected symlink credential read to fail"),
            Err(err) => err,
        };
        assert!(symlink_err.message.contains(HOST_CREDENTIAL_DENIED_MESSAGE));
    }

    // 5. GrepTool rejects direct credential path, symlink path, and omits
    //    credential hits when scanning the whole config directory.
    let grep_direct_err = match grep_tool
        .call(
            json_obj(&[
                ("pattern", secret_marker),
                ("path", claude_oauth.to_str().unwrap()),
            ]),
            &ctx,
            None,
        )
        .await
    {
        Ok(_) => panic!("expected direct credential grep to fail"),
        Err(err) => err,
    };
    assert!(grep_direct_err
        .message
        .contains(HOST_CREDENTIAL_DENIED_MESSAGE));

    #[cfg(unix)]
    {
        let grep_link_err = match grep_tool
            .call(
                json_obj(&[
                    ("pattern", secret_marker),
                    ("path", symlink_in_workspace.to_str().unwrap()),
                ]),
                &ctx,
                None,
            )
            .await
        {
            Ok(_) => panic!("expected symlink credential grep to fail"),
            Err(err) => err,
        };
        assert!(grep_link_err
            .message
            .contains(HOST_CREDENTIAL_DENIED_MESSAGE));
    }

    for mode in ["files_with_matches", "content", "count"] {
        let grep_dir = grep_tool
            .call(
                json_obj(&[
                    ("pattern", secret_marker),
                    ("path", config_dir.to_str().unwrap()),
                    ("output_mode", mode),
                ]),
                &ctx,
                None,
            )
            .await
            .unwrap();
        let text = model_text(&grep_dir);
        for forbidden in [
            "antigravity-auth.json",
            "claude-subscription-oauth.json",
            "cursor-subscription-oauth.json",
            "cred.key",
            "credentials.enc",
            "exec.token",
        ] {
            assert!(
                !text.contains(forbidden),
                "grep ({mode}) on config dir leaked {forbidden}: {text}"
            );
        }
        assert!(
            text.contains("SKILL.md") && text.contains("MEMORY.md") && text.contains("config.toml"),
            "grep ({mode}) on config dir should still find normal skills/memory/config files: {text}"
        );
    }

    // 6. GlobTool omits protected credential files while returning normal files.
    let glob_res = glob_tool
        .call(
            json_obj(&[("pattern", "**/*"), ("path", config_dir.to_str().unwrap())]),
            &ctx,
            None,
        )
        .await
        .unwrap();
    let glob_text = model_text(&glob_res);
    assert!(!glob_text.contains("antigravity-auth.json"), "{glob_text}");
    assert!(!glob_text.contains("cred.key"), "{glob_text}");
    assert!(!glob_text.contains("exec.token"), "{glob_text}");
    assert!(glob_text.contains("SKILL.md"), "{glob_text}");
    assert!(glob_text.contains("config.toml"), "{glob_text}");

    // 7. Sandbox policy & Seatbelt profile deny the isolated config dir's
    //    credential files (including dynamic backups) without touching ~/.ssh.
    let mut env = RuntimeEnv::new();
    env.insert(
        RuntimeString::from("KLAUS_CONFIG_DIR"),
        RuntimeString::from(config_dir.to_str().unwrap()),
    );
    let denies = compute_read_denies(&SandboxPolicy::default(), &env);
    assert!(denies
        .iter()
        .any(|p| p.ends_with("antigravity-auth.json.bak-20261231")));
    assert!(denies.iter().any(|p| p.ends_with("exec.token")));
    assert!(!denies.iter().any(|p| p.contains(".ssh")));
    assert!(!denies.iter().any(|p| p.contains("skills")));

    let (profile, params) = build_seatbelt_profile(
        &SandboxPolicy::default(),
        &RuntimePath::from(workspace.to_str().unwrap()),
        &env,
    );
    assert!(profile.contains("deny file-read*"));
    assert!(params
        .iter()
        .any(|(k, v)| k.starts_with("DENY_READ_") && v.ends_with("antigravity-auth.json")));
    assert!(params.iter().any(|(k, v)| {
        k.starts_with("DENY_READ_") && v.ends_with("antigravity-auth.json.bak-20261231")
    }));
}
