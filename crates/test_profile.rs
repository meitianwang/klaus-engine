//! Process-wide defaults for engine test binaries. Integration tests link a
//! normal library, so a cfg(test) branch in config_home would miss them.

use klaus_agent_core::runtime_process::{
    remove_process_environment_var, set_process_environment_var,
};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use tempfile::TempDir;

static PROFILE: Mutex<Option<TempDir>> = Mutex::new(None);

/// A re-executed worker may only share a named fixture directly under the
/// temporary directory. Reject links and paths redirected outside that root.
pub(crate) fn checked_temp_dir(path: impl AsRef<Path>, prefix: &str) -> PathBuf {
    let path = path.as_ref();
    assert!(path.is_absolute());
    let name = path.file_name().unwrap();
    assert!(name.to_str().unwrap().starts_with(prefix));
    let temp = std::env::temp_dir().canonicalize().unwrap();
    assert_eq!(path.parent().unwrap().canonicalize().unwrap(), temp);
    assert!(path.symlink_metadata().unwrap().is_dir());
    assert_eq!(path.canonicalize().unwrap(), temp.join(name));
    path.to_owned()
}

extern "C" fn cleanup() {
    if let Ok(mut profile) = PROFILE.lock() {
        drop(profile.take());
    }
}

// SAFETY: install the profile before libtest starts any threads or a runtime
// captures its parent environment. Never run this in a production library,
// including builds that happen to enable the testing feature.
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn isolate_profile() {
        let mut builder = tempfile::Builder::new();
        builder.prefix("klaus-test-home-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let profile = builder.tempdir().expect("cannot isolate the test home");
        let home = checked_temp_dir(profile.path(), "klaus-test-home-");
        let config = home.join(".klaus");
        std::fs::create_dir(&config).expect("cannot isolate the test profile");

        // Some stores resolve ~/.klaus independently of KLAUS_CONFIG_DIR.
        // Redirect both routes, including for non-test executables we spawn.
        for key in ["HOME", "USERPROFILE"] {
            set_process_environment_var(key, &home);
        }
        for (key, relative) in [
            ("APPDATA", "AppData/Roaming"),
            ("LOCALAPPDATA", "AppData/Local"),
            ("XDG_CONFIG_HOME", ".config"),
            ("XDG_DATA_HOME", ".local/share"),
            ("XDG_STATE_HOME", ".local/state"),
            ("XDG_CACHE_HOME", ".cache"),
            ("KLAUS_CONFIG_DIR", ".klaus"),
            ("KLAUS_SESSION_DIR", ".klaus/sessions"),
            ("KLAUS_PLUGIN_HOME", ".klaus/plugins"),
        ] {
            set_process_environment_var(key, home.join(relative));
        }
        for key in [
            "KLAUS_HOME", "KLAUS_AGENT_CONFIG_JSON", "KLAUS_DIAGNOSTICS_DIR",
            "KLAUS_KIRO_LOCAL_HOME", "KLAUS_CODEX_LOCAL_AUTH_PATH",
            "KLAUS_PLUGIN_CATALOG_DIR", "KLAUS_RIPGREP_CACHE_DIR",
            "KLAUS_CHROME_USER_DATA_DIR", "KLAUS_CHROME_PREFERENCES_PATH",
            "KLAUS_BROWSER_ARTIFACT_DIR", "KLAUS_CHROME_NATIVE_HOST_MANIFEST_PATH",
            "KLAUS_BROWSER_EXTENSION_BRIDGE_PATH", "KLAUS_BROWSER_NATIVE_BRIDGE_SOCKET",
            "KLAUS_BROWSER_EXTENSION_BRIDGE_TOKEN", "KLAUS_PLUGIN_ROOT", "KLAUS_SKILL_DIR",
            "KLAUS_PROFILE_MEASURE_ROOT", "KLAUS_CURSOR_HISTORY_PROBE_ROOT",
            "KLAUS_NATIVE_LIVE_AUTH", "CODEX_HOME", "CLAUDE_CONFIG_DIR",
        ] {
            remove_process_environment_var(key);
        }

        // Statics are not dropped on exit. Keep ownership separate from the
        // mutable environment so cleanup can only remove the directory we made.
        *PROFILE.lock().unwrap() = Some(profile);
        // SAFETY: cleanup is a static C callback and retains no borrowed data.
        assert_eq!(unsafe { libc::atexit(cleanup) }, 0);
    }
}
