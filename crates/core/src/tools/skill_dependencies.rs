//! Read-only dependency probes use the same recovered environment and command
//! resolver as shell tools. Only missing requirement names leave this module.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
#[cfg(not(windows))]
use std::sync::Arc;
#[cfg(not(windows))]
use std::time::Duration;

#[cfg(not(windows))]
use tokio::sync::Mutex;

#[cfg(not(windows))]
use super::shell::BuildShellOptions;
#[cfg(not(windows))]
use super::shell_env_snapshot::{capture_login_shell_env, CaptureShellEnvOptions};
use crate::runtime_process::{ParentEnvSnapshot, RuntimeEnv, RuntimeProcessContext};
#[cfg(not(windows))]
use crate::runtime_process::{RuntimeCompletedProcessRequest, RuntimeCompletedProcessSurface};
#[cfg(not(windows))]
use crate::runtime_values::{RuntimePath, RuntimeString};

/// Endpoint-scoped, single-flight cache. Failed captures are retried.
#[derive(Default)]
pub struct SkillDependencyChecker {
    #[cfg(not(windows))]
    environments: Mutex<HashMap<String, CapturedEnvironment>>,
    #[cfg(all(test, not(windows)))]
    shell: Option<String>,
}

#[cfg(not(windows))]
type CapturedEnvironment = Arc<Mutex<Option<RuntimeEnv>>>;

#[derive(Debug, PartialEq, Eq)]
pub struct SkillDependencyResult {
    pub missing_bins: Vec<String>,
    pub missing_env: Vec<String>,
    pub unsupported: bool,
}

impl SkillDependencyChecker {
    pub async fn check(
        &self,
        context: &RuntimeProcessContext,
        cwd: &str,
        bins: &[String],
        env: &[String],
        os: &[String],
    ) -> Result<SkillDependencyResult, String> {
        #[cfg(windows)]
        {
            let _ = context;
            let parent = ParentEnvSnapshot::capture();
            let environment = crate::sandbox::process::scrub_env(&parent, &RuntimeEnv::new());
            check_windows_with_environment(cwd, bins, env, os, &environment)
        }
        #[cfg(not(windows))]
        {
            validate_requirements(cwd, bins, env, os)?;
            if bins.is_empty() && env.is_empty() {
                return Ok(SkillDependencyResult {
                    missing_bins: Vec::new(),
                    missing_env: Vec::new(),
                    unsupported: !os.is_empty() && !os.iter().any(|value| value == platform()),
                });
            }
            let cell = {
                let mut environments = self.environments.lock().await;
                if environments.len() >= 64 && !environments.contains_key(cwd) {
                    environments.clear();
                }
                environments.entry(cwd.to_owned()).or_default().clone()
            };
            let recovered = {
                let mut captured = cell.lock().await;
                if let Some(existing) = captured.as_ref() {
                    existing.clone()
                } else {
                    #[cfg(test)]
                    let shell = self.shell.clone();
                    #[cfg(not(test))]
                    let shell = None;
                    let recovered = capture_login_shell_env(
                        context,
                        &CaptureShellEnvOptions {
                            shell,
                            cwd: RuntimePath::from(cwd),
                            timeout_ms: None,
                        },
                    )
                    .await
                    .filter(|environment| {
                        environment
                            .get(&RuntimeString::from("PATH"))
                            .is_some_and(|value| !value.is_empty())
                    })
                    .ok_or("Unable to recover the login-shell PATH for dependency checks")?;
                    *captured = Some(recovered.clone());
                    recovered
                }
            };
            check_with_environment(context, cwd, bins, env, os, recovered).await
        }
    }
}

/// Validate the bounded, data-only facade inputs before starting any shell.
pub fn validate_requirements(
    cwd: &str,
    bins: &[String],
    env: &[String],
    os: &[String],
) -> Result<(), String> {
    if cwd.contains('\0') || !Path::new(cwd).is_absolute() || !Path::new(cwd).is_dir() {
        return Err("cwd must be an existing absolute directory".into());
    }
    if [bins, env, os].iter().any(|values| {
        values.len() > 256
            || values.iter().any(|value| {
                value.is_empty() || value.len() > 1024 || value.chars().any(char::is_control)
            })
    }) {
        return Err("dependency requirements must contain at most 256 bounded names".into());
    }
    if env.iter().any(|key| {
        !key.bytes().enumerate().all(|(index, byte)| {
            byte == b'_' || byte.is_ascii_alphabetic() || (index > 0 && byte.is_ascii_digit())
        })
    }) {
        return Err("env entries must be shell variable names".into());
    }
    Ok(())
}

/// Resolve skill dependency requirements against a scrubbed Windows environment
/// directly on the filesystem without spawning a shell subprocess.
pub fn check_windows_with_environment(
    cwd: &str,
    bins: &[String],
    env: &[String],
    os: &[String],
    environment: &RuntimeEnv,
) -> Result<SkillDependencyResult, String> {
    validate_requirements(cwd, bins, env, os)?;
    let unsupported = !os.is_empty() && !os.iter().any(|value| value == "win32");
    if bins.is_empty() && env.is_empty() {
        return Ok(SkillDependencyResult {
            missing_bins: Vec::new(),
            missing_env: Vec::new(),
            unsupported,
        });
    }
    let missing_env = env
        .iter()
        .filter(|key| {
            !environment.entries().any(|(name, _)| {
                name.try_to_utf8()
                    .is_ok_and(|name| name.eq_ignore_ascii_case(key))
            })
        })
        .cloned()
        .collect();
    let missing_bins = if bins.is_empty() {
        Vec::new()
    } else {
        missing_windows_bins(cwd, bins, environment)
    };
    Ok(SkillDependencyResult {
        missing_bins,
        missing_env,
        unsupported,
    })
}

fn missing_windows_bins(cwd: &str, bins: &[String], environment: &RuntimeEnv) -> Vec<String> {
    let mut env_map = HashMap::new();
    let mut path_dirs = Vec::new();
    let mut raw_pathext: Option<String> = None;

    for (key, value) in environment.entries() {
        let key_text = String::from_utf8_lossy(&key.to_node_utf8()).into_owned();
        let value_text = String::from_utf8_lossy(&value.to_node_utf8()).into_owned();
        if key_text.eq_ignore_ascii_case("PATH") {
            for entry in value_text.split(';') {
                let trimmed = entry.trim().trim_matches('"');
                if !trimmed.is_empty() {
                    path_dirs.push(trimmed.to_owned());
                }
            }
        } else if key_text.eq_ignore_ascii_case("PATHEXT")
            && raw_pathext.is_none()
            && !value_text.trim().is_empty()
        {
            raw_pathext = Some(value_text.clone());
        }
        env_map.insert(key_text, value_text);
    }

    let pathext_source = raw_pathext.as_deref().unwrap_or(".COM;.EXE;.BAT;.CMD;.PS1");
    let mut pathext: Vec<String> = pathext_source
        .split(';')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            if entry.starts_with('.') {
                entry.to_owned()
            } else {
                format!(".{entry}")
            }
        })
        .collect();
    if pathext.is_empty() {
        pathext.extend(
            [".COM", ".EXE", ".BAT", ".CMD", ".PS1"]
                .into_iter()
                .map(str::to_owned),
        );
    } else if !pathext.iter().any(|ext| ext.eq_ignore_ascii_case(".ps1")) {
        pathext.push(".PS1".to_owned());
    }

    bins.iter()
        .filter(|bin| !windows_bin_exists(cwd, bin, &path_dirs, &pathext, &env_map))
        .cloned()
        .collect()
}

fn windows_bin_exists(
    cwd: &str,
    bin: &str,
    path_dirs: &[String],
    pathext: &[String],
    env_map: &HashMap<String, String>,
) -> bool {
    let is_explicit_path = bin.contains('/') || bin.contains('\\') || bin.contains(':');
    if is_explicit_path {
        let candidate = Path::new(bin);
        let base = if candidate.is_absolute() {
            candidate.to_path_buf()
        } else {
            Path::new(cwd).join(candidate)
        };
        return windows_base_has_executable(&base, bin, pathext, env_map);
    }
    path_dirs
        .iter()
        .any(|dir| windows_base_has_executable(&Path::new(dir).join(bin), bin, pathext, env_map))
}

fn windows_base_has_executable(
    base: &Path,
    raw_bin: &str,
    pathext: &[String],
    env_map: &HashMap<String, String>,
) -> bool {
    let raw_bytes = raw_bin.as_bytes();
    let has_known_ext = pathext.iter().any(|ext| {
        let ext_bytes = ext.as_bytes();
        raw_bytes.len() > ext_bytes.len()
            && raw_bytes[raw_bytes.len() - ext_bytes.len()..].eq_ignore_ascii_case(ext_bytes)
    });
    if has_known_ext && is_runnable_windows_file(base, env_map) {
        return true;
    }
    for ext in pathext {
        if is_runnable_windows_file(&with_appended_suffix(base, ext), env_map) {
            return true;
        }
        #[cfg(not(windows))]
        {
            let lower = ext.to_ascii_lowercase();
            if lower != *ext
                && is_runnable_windows_file(&with_appended_suffix(base, &lower), env_map)
            {
                return true;
            }
        }
    }
    false
}

fn with_appended_suffix(base: &Path, suffix: &str) -> PathBuf {
    let mut os = OsString::from(base.as_os_str());
    os.push(suffix);
    PathBuf::from(os)
}

fn is_runnable_windows_file(candidate: &Path, env_map: &HashMap<String, String>) -> bool {
    std::fs::metadata(candidate).is_ok_and(|meta| meta.is_file())
        && !super::shell::is_wsl_bash_stub(candidate, env_map)
}

#[cfg(any(not(windows), test))]
fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(any(not(windows), test))]
fn probe_script(bins: &[String]) -> String {
    let mut script = String::new();
    for (index, bin) in bins.iter().enumerate() {
        // The resolver can return a non-executable fallback, so check its mode.
        script.push_str(&format!(
            "resolved=$(type -P -- {} 2>/dev/null) && [ -f \"$resolved\" ] && [ -x \"$resolved\" ] || printf 'b{index}\\n';\n",
            quote(bin)
        ));
    }
    script.push_str("printf 'done\\n'\n");
    script
}

#[cfg(not(windows))]
async fn check_with_environment(
    context: &RuntimeProcessContext,
    cwd: &str,
    bins: &[String],
    env: &[String],
    os: &[String],
    recovered: RuntimeEnv,
) -> Result<SkillDependencyResult, String> {
    let parent = ParentEnvSnapshot::capture();
    let mut environment = crate::sandbox::process::scrub_env(&parent, &recovered);
    let missing_env = env
        .iter()
        .filter(|key| {
            let key = RuntimeString::from(key.as_str());
            !environment.contains_key(&key)
        })
        .cloned()
        .collect();
    if bins.is_empty() {
        return Ok(SkillDependencyResult {
            missing_bins: Vec::new(),
            missing_env,
            unsupported: !os.is_empty() && !os.iter().any(|value| value == platform()),
        });
    }
    let plan = super::shell::build_shell_invocation_plan(
        &probe_script(bins),
        BuildShellOptions::default(),
    );
    if let Some((key, value)) = &plan.env_var {
        environment.insert(
            RuntimeString::from(*key),
            RuntimeString::from(value.as_str()),
        );
    }
    let invocation = plan.argv;
    let output = context
        .exec_completed(
            RuntimeCompletedProcessRequest::new(
                RuntimeCompletedProcessSurface::SkillDependencyCheck,
                RuntimeString::from(invocation[0].as_str()),
            )
            .with_args(
                invocation[1..]
                    .iter()
                    .map(|value| RuntimeString::from(value.as_str()))
                    .collect(),
            )
            .with_cwd(RuntimePath::from(cwd))
            .with_environment(environment)
            .with_timeout(Duration::from_secs(10))
            .with_max_stdout_bytes(64 * 1024),
        )
        .await
        .map_err(|_| "Unable to execute the skill dependency probe".to_owned())?;
    if !output.status.success() {
        return Err("The skill dependency probe failed".into());
    }
    let mut result = parse_result(&output.stdout, bins, os)?;
    result.missing_env = missing_env;
    Ok(result)
}

#[cfg(any(not(windows), test))]
fn parse_result(
    output: &[u8],
    bins: &[String],
    os: &[String],
) -> Result<SkillDependencyResult, String> {
    let text = std::str::from_utf8(output).map_err(|_| "Invalid skill dependency probe output")?;
    let mut lines = text.lines().collect::<Vec<_>>();
    if lines.pop() != Some("done") {
        return Err("Incomplete skill dependency probe output".into());
    }
    let mut result = SkillDependencyResult {
        missing_bins: Vec::new(),
        missing_env: Vec::new(),
        unsupported: !os.is_empty() && !os.iter().any(|value| value == platform()),
    };
    for line in lines {
        let (prefix, number) = line
            .split_at_checked(1)
            .ok_or("Invalid skill dependency probe output")?;
        let index = number
            .parse::<usize>()
            .map_err(|_| "Invalid skill dependency probe output")?;
        match prefix {
            "b" if index < bins.len() => result.missing_bins.push(bins[index].clone()),
            _ => return Err("Invalid skill dependency probe output".into()),
        }
    }
    Ok(result)
}

#[cfg(any(not(windows), test))]
fn platform() -> &'static str {
    if cfg!(windows) {
        "win32"
    } else if cfg!(target_os = "macos") {
        "darwin"
    } else {
        std::env::consts::OS
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let path =
                std::env::temp_dir().join(format!("klaus-skill-deps-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).ok();
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dependency_probe_uses_recovered_path_without_running_dependencies() {
        use std::os::unix::fs::PermissionsExt;
        let root = TempDir::new();
        let executable = root.path().join("skill-fixture");
        std::fs::write(&executable, "#!/bin/sh\nexit 99\n").unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::write(root.path().join("not-executable"), "data").unwrap();
        let mut recovered = RuntimeEnv::new();
        recovered.insert(
            "PATH".into(),
            format!("{}:/bin:/usr/bin", root.path().display()).into(),
        );
        recovered.insert("SKILL_FIXTURE_ENV".into(), "private-value".into());
        let bins = vec![
            "skill-fixture".into(),
            "missing-skill-fixture".into(),
            "printf".into(),
            "not-executable".into(),
        ];
        let env = vec![
            "SKILL_FIXTURE_ENV".into(),
            "MISSING_SKILL_FIXTURE_ENV".into(),
        ];
        let result = check_with_environment(
            &crate::runtime_process::test_runtime_process_context(),
            root.path().to_str().unwrap(),
            &bins,
            &env,
            &["other-platform".into()],
            recovered,
        )
        .await
        .unwrap();
        assert_eq!(
            result.missing_bins,
            vec!["missing-skill-fixture", "not-executable"]
        );
        assert_eq!(result.missing_env, vec!["MISSING_SKILL_FIXTURE_ENV"]);
        assert!(result.unsupported);
    }

    #[test]
    fn windows_dependency_check_resolves_pathext_without_spawning_a_shell() {
        let root = TempDir::new();
        let tools = root.path().join("tools");
        let wsl_stub = root.path().join("Windows/System32");
        std::fs::create_dir_all(&tools).unwrap();
        std::fs::create_dir_all(&wsl_stub).unwrap();
        std::fs::write(tools.join("ssh.exe"), "pe").unwrap();
        std::fs::write(tools.join("npm.cmd"), "@echo off").unwrap();
        std::fs::write(tools.join("helper.ps1"), "Write-Host ok").unwrap();
        std::fs::write(tools.join("not-executable"), "plain-data").unwrap();
        std::fs::write(wsl_stub.join("bash.exe"), "wsl-stub").unwrap();

        let mut env = RuntimeEnv::new();
        env.insert(
            "Path".into(),
            format!("{};{}", wsl_stub.display(), tools.display()).into(),
        );
        env.insert("PATHEXT".into(), ".COM;.EXE;.BAT;.CMD".into());
        env.insert(
            "SystemRoot".into(),
            root.path().join("Windows").to_str().unwrap().into(),
        );
        env.insert("Skill_Mixed_Case".into(), "".into());

        let result = check_windows_with_environment(
            root.path().to_str().unwrap(),
            &[
                "ssh".into(),
                "npm".into(),
                "helper".into(),
                "ssh.exe".into(),
                "not-executable".into(),
                "bash".into(),
                "python3".into(),
            ],
            &["SKILL_MIXED_CASE".into(), "MISSING_SKILL_ENV".into()],
            &["win32".into()],
            &env,
        )
        .unwrap();

        assert_eq!(
            result.missing_bins,
            vec!["not-executable", "bash", "python3"]
        );
        assert_eq!(result.missing_env, vec!["MISSING_SKILL_ENV"]);
        assert!(!result.unsupported);
    }

    #[test]
    fn dependency_probe_rejects_incomplete_and_unexpected_output() {
        for output in [
            b"".as_slice(),
            b"b0\n",
            b"secret-value\ndone\n",
            b"b99\ndone\n",
        ] {
            assert!(parse_result(output, &["node".into()], &[]).is_err());
        }
    }

    #[test]
    fn dependency_probe_quotes_binary_names_as_data() {
        let script = probe_script(&["tool'; touch /tmp/forbidden; '".into()]);
        assert!(script.contains("'tool'\\''; touch /tmp/forbidden; '\\'''"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dependency_checker_retries_failed_capture_and_reuses_successful_capture() {
        use std::os::unix::fs::PermissionsExt;
        let root = TempDir::new();
        let shell = root.path().join("capture-shell");
        std::fs::write(&shell, "#!/bin/sh\nexit 1\n").unwrap();
        std::fs::set_permissions(&shell, std::fs::Permissions::from_mode(0o755)).unwrap();
        let checker = SkillDependencyChecker {
            shell: Some(shell.to_str().unwrap().to_owned()),
            ..Default::default()
        };
        let context = crate::runtime_process::test_runtime_process_context();
        let bins = vec!["missing-skill-fixture".into()];
        let cwd = root.path().to_str().unwrap();
        assert!(checker.check(&context, cwd, &bins, &[], &[]).await.is_err());
        let capture_log = root.path().join("capture-count");
        std::fs::write(
            &shell,
            format!(
                "#!/bin/sh\nprintf 'capture\\n' >> {}\nprintf 'PATH=/bin:/usr/bin\\000'\n",
                quote(capture_log.to_str().unwrap())
            ),
        )
        .unwrap();
        let (first, second) = tokio::join!(
            checker.check(&context, cwd, &bins, &[], &[]),
            checker.check(&context, cwd, &bins, &[], &[]),
        );
        assert_eq!(first.unwrap().missing_bins, bins);
        assert_eq!(second.unwrap().missing_bins, bins);
        assert_eq!(std::fs::read_to_string(&capture_log).unwrap(), "capture\n");
        std::fs::write(&shell, "#!/bin/sh\nexit 1\n").unwrap();
        assert_eq!(
            checker
                .check(&context, cwd, &bins, &[], &[])
                .await
                .unwrap()
                .missing_bins,
            bins
        );
    }
}
