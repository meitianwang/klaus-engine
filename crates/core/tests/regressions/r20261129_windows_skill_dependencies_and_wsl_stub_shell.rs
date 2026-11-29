//! Defect: opening the desktop Skills Market or searching for a skill with `requires.bins`
//! on Windows failed with `app-server rpc error -32000: The skill dependency probe failed`
//! when `C:\Windows\System32\bash.exe` or `Microsoft\WindowsApps\bash.exe` (inbox WSL launcher
//! stubs without an installed Linux distribution) preceded or replaced Git for Windows on `Path`.
//! Root cause: `tools::shell` accepted WSL `bash.exe` stubs during automatic Windows shell
//! discovery, and `tools::skill_dependencies` spawned a shell subprocess on Windows even though
//! Windows dependency checks use the parent process `Path` + `PATHEXT` environment directly.
//! Fixed by: 2026-11-29 native Windows `Path`/`PATHEXT` dependency resolution and WSL `bash.exe`
//! stub exclusion in automatic Windows shell discovery.

use std::collections::HashMap;
use std::path::PathBuf;

use klaus_agent_core::runtime_process::RuntimeEnv;
use klaus_agent_core::tools::shell::{
    find_windows_bash, reset_shell_cache, resolve_windows_shell, ShellKind,
};
use klaus_agent_core::tools::shell_setup::needs_windows_bash;
use klaus_agent_core::tools::skill_dependencies::check_windows_with_environment;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("klaus-win-skill-deps-reg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).ok();
    }
}

#[test]
fn windows_shell_discovery_skips_wsl_stubs_in_system32_and_windowsapps() {
    let root = TempDir::new();
    let system32 = root.0.join("Windows/System32");
    let windows_apps = root
        .0
        .join("Users/fixture/AppData/Local/Microsoft/WindowsApps");
    let git_bin = root.0.join("Program Files/Git/bin");
    let pwsh_dir = root.0.join("Program Files/PowerShell/7");

    std::fs::create_dir_all(&system32).unwrap();
    std::fs::create_dir_all(&windows_apps).unwrap();
    std::fs::create_dir_all(&git_bin).unwrap();
    std::fs::create_dir_all(&pwsh_dir).unwrap();

    std::fs::write(system32.join("bash.exe"), "wsl-stub").unwrap();
    std::fs::write(windows_apps.join("bash.exe"), "store-wsl-alias").unwrap();
    let real_git_bash = git_bin.join("bash.exe");
    std::fs::write(&real_git_bash, "msys-bash").unwrap();
    let pwsh_exe = pwsh_dir.join("pwsh.exe");
    std::fs::write(&pwsh_exe, "pwsh").unwrap();

    // When WSL stubs appear before Git Bash on Path, discovery must skip both stubs and pick Git Bash.
    let mut with_git_bash = HashMap::new();
    with_git_bash.insert(
        "Path".to_string(),
        format!(
            "{};{};{}",
            system32.display(),
            windows_apps.display(),
            git_bin.display()
        ),
    );
    with_git_bash.insert(
        "SystemRoot".to_string(),
        root.0.join("Windows").to_string_lossy().into_owned(),
    );
    assert_eq!(
        find_windows_bash(&with_git_bash),
        Some(real_git_bash.to_string_lossy().into_owned())
    );
    assert!(!needs_windows_bash("win32", &with_git_bash));

    // When only WSL stubs and PowerShell exist (and no global Git Bash is installed on this host),
    // discovery must not select the broken WSL stub.
    if !std::path::Path::new("C:\\Program Files\\Git\\bin\\bash.exe").exists()
        && !std::path::Path::new("C:\\Program Files\\Git\\usr\\bin\\bash.exe").exists()
        && !std::path::Path::new("C:\\Program Files (x86)\\Git\\bin\\bash.exe").exists()
    {
        let mut stubs_only = HashMap::new();
        stubs_only.insert(
            "Path".to_string(),
            format!(
                "{};{};{}",
                system32.display(),
                windows_apps.display(),
                pwsh_dir.display()
            ),
        );
        stubs_only.insert(
            "SystemRoot".to_string(),
            root.0.join("Windows").to_string_lossy().into_owned(),
        );
        assert_eq!(find_windows_bash(&stubs_only), None);
        assert!(needs_windows_bash("win32", &stubs_only));

        reset_shell_cache();
        let resolved = resolve_windows_shell(&stubs_only);
        reset_shell_cache();
        assert_eq!(resolved.kind, ShellKind::Pwsh);
        assert_eq!(resolved.path, pwsh_exe.to_string_lossy());
    }
}

#[test]
fn windows_skill_dependency_check_resolves_ssh_curl_python3_without_shell_probe() {
    let root = TempDir::new();
    let system32 = root.0.join("Windows/System32");
    let openssh = system32.join("OpenSSH");
    let windows_apps = root
        .0
        .join("Users/fixture/AppData/Local/Microsoft/WindowsApps");
    std::fs::create_dir_all(&openssh).unwrap();
    std::fs::create_dir_all(&windows_apps).unwrap();

    // Even with broken WSL bash stubs in System32 and WindowsApps, checking `vps-vpn-setup`
    // requirements (`ssh`, `curl`, `python3`) succeeds deterministically from Path + PATHEXT.
    std::fs::write(system32.join("bash.exe"), "wsl-stub").unwrap();
    std::fs::write(windows_apps.join("bash.exe"), "store-wsl-alias").unwrap();
    std::fs::write(openssh.join("ssh.exe"), "openssh").unwrap();
    std::fs::write(system32.join("curl.exe"), "curl").unwrap();

    let mut env = RuntimeEnv::new();
    env.insert(
        "Path".into(),
        format!(
            "\"{}\";{};{}",
            openssh.display(),
            system32.display(),
            windows_apps.display()
        )
        .into(),
    );
    env.insert("PATHEXT".into(), ".COM;.EXE;.BAT;.CMD".into());
    env.insert(
        "SystemRoot".into(),
        root.0.join("Windows").to_str().unwrap().into(),
    );

    let result = check_windows_with_environment(
        root.0.to_str().unwrap(),
        &["ssh".into(), "curl".into(), "python3".into(), "bash".into()],
        &[],
        &[],
        &env,
    )
    .expect("Windows dependency resolution must not spawn or fail on a WSL bash stub");

    assert_eq!(result.missing_bins, vec!["python3", "bash"]);
    assert!(result.missing_env.is_empty());
    assert!(!result.unsupported);
}
