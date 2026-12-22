//! 20261222: direct test runs migrated the user's goal database because only
//! the gate launcher isolated profile paths. Exercise real stores in a fresh
//! copy of this integration binary with and without inherited overrides.

use klaus_agent_core::{fs::paths::config_home, goal::store};
use std::path::PathBuf;
use std::process::Command;

#[test]
fn workers_reject_profile_paths_outside_their_fixture() {
    let fixture = tempfile::tempdir().unwrap();
    let nested = fixture.path().join("klaus-profile-probe-nested");
    std::fs::create_dir(&nested).unwrap();
    let rejected = |path: &std::path::Path| {
        std::panic::catch_unwind(|| {
            crate::test_profile::checked_temp_dir(path, "klaus-profile-probe-")
        })
        .is_err()
    };
    assert!(rejected(fixture.path()));
    assert!(rejected(&nested));
    #[cfg(unix)]
    {
        let link =
            std::env::temp_dir().join(format!("klaus-profile-probe-{}", uuid::Uuid::new_v4()));
        std::os::unix::fs::symlink(&nested, &link).unwrap();
        let refused = rejected(&link);
        std::fs::remove_file(link).unwrap();
        assert!(refused);
    }
}

#[test]
fn test_process_never_opens_the_callers_profile() {
    let module = module_path!().split_once("::").unwrap().1;
    for inherit in [false, true] {
        let fixture = tempfile::Builder::new()
            .prefix("klaus-profile-probe-")
            .tempdir()
            .unwrap();
        let home = fixture.path().join("home");
        let config = fixture.path().join("live");
        let record = fixture.path().join("isolated-home");
        std::fs::create_dir(&home).unwrap();
        std::fs::create_dir(&config).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                &format!("{module}::profile_probe"),
                "--ignored",
                "--nocapture",
            ])
            .env("HOME", &home)
            .env("USERPROFILE", &home)
            .env("KLAUS_BROWSER_NATIVE_BRIDGE_SOCKET", config.join("socket"))
            .env("KLAUS_PROFILE_PROBE_DIR", fixture.path());
        for key in ["KLAUS_CONFIG_DIR", "KLAUS_SESSION_DIR", "KLAUS_PLUGIN_HOME"] {
            if inherit {
                child.env(key, &config);
            } else {
                child.env_remove(key);
            }
        }
        assert!(child.status().unwrap().success());
        let isolated = PathBuf::from(std::fs::read_to_string(record).unwrap());
        assert!(!isolated.exists(), "profile not cleaned up: {isolated:?}");
        for path in [&home, &config] {
            assert!(
                path.read_dir().unwrap().next().is_none(),
                "wrote to {path:?}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "only invoked with a synthetic home by the parent test"]
async fn profile_probe() {
    let fixture = crate::test_profile::checked_temp_dir(
        std::env::var_os("KLAUS_PROFILE_PROBE_DIR").unwrap(),
        "klaus-profile-probe-",
    );
    let record = fixture.join("isolated-home");
    let home = std::env::home_dir().unwrap();
    let config = home.join(".klaus");
    assert_eq!(PathBuf::from(config_home()), config);
    for (name, dir) in [
        ("KLAUS_SESSION_DIR", "sessions"),
        ("KLAUS_PLUGIN_HOME", "plugins"),
    ] {
        assert_eq!(
            PathBuf::from(std::env::var_os(name).unwrap()),
            config.join(dir)
        );
    }
    assert!(std::env::var_os("KLAUS_BROWSER_NATIVE_BRIDGE_SOCKET").is_none());
    store::set_thread_goal_eligibility("isolated", true)
        .await
        .unwrap();
    assert_eq!(
        store::thread_goal_eligibility("isolated").await.unwrap(),
        Some(true)
    );
    assert!(config.join("goals.sqlite3").is_file());
    std::fs::write(record, home.to_str().unwrap()).unwrap();
}
