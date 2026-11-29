#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "klaus-native-helper-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn error_text(&self) -> String {
        let mut text = String::new();
        File::open(self.0.join("stderr"))
            .unwrap()
            .take(8192)
            .read_to_string(&mut text)
            .unwrap();
        text
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn published_helper_installs_no_new_privileges_before_the_command() {
    let fixture = Fixture::new();
    let status = Command::new(env!("CARGO_BIN_EXE_klaus-sandbox-linux"))
        .args([
            "--klaus-linux-sandbox",
            "--network-allowed",
            "--",
            "/bin/sh",
            "-c",
            "grep -q '^NoNewPrivs:[[:space:]]*1$' /proc/self/status",
        ])
        .stderr(Stdio::from(File::create(fixture.0.join("stderr")).unwrap()))
        .status()
        .unwrap();
    assert!(
        status.success(),
        "native syscall helper failed: {}",
        fixture.error_text()
    );
}

#[test]
fn published_helper_confines_workspace_or_reports_namespace_setup_failure() {
    let fixture = Fixture::new();
    let workspace = fixture.0.join("workspace");
    let outside = fixture.0.join("outside");
    fs::create_dir(&workspace).unwrap();
    fs::create_dir(&outside).unwrap();
    let helper = env!("CARGO_BIN_EXE_klaus-sandbox-linux");
    let status = Command::new(helper)
        .args(["--klaus-bubblewrap", "--", "--die-with-parent", "--new-session",
            "--unshare-user", "--unshare-pid", "--unshare-ipc", "--unshare-net",
            "--ro-bind", "/", "/", "--bind"])
        .arg(&workspace).arg(&workspace)
        .args(["--proc", "/proc", "--", helper, "--klaus-linux-sandbox", "--network-restricted",
            "--", "/bin/sh", "-c", "printf allowed > \"$1/allowed\" || exit 10; if printf denied > \"$2/denied\" 2>/dev/null; then exit 11; fi",
            "fixture"])
        .arg(&workspace).arg(&outside)
        .stderr(Stdio::from(File::create(fixture.0.join("stderr")).unwrap()))
        .status().unwrap();
    assert!(
        !outside.join("denied").exists(),
        "a setup failure must never fall back to an unrestricted command"
    );
    if status.success() {
        assert_eq!(fs::read(workspace.join("allowed")).unwrap(), b"allowed");
    } else {
        let error = fixture.error_text();
        assert!(
            !workspace.join("allowed").exists(),
            "the command ran and then failed: {error}"
        );
        assert!(
            error.contains("namespace")
                || error.contains("unshare")
                || error.contains("Operation not permitted"),
            "unexpected helper failure: {error}"
        );
        eprintln!("The namespace setup was unavailable and failed closed: {error}");
    }
}

#[test]
fn published_helper_seals_synthetic_root_and_dev_while_keeping_approved_mounts_and_carveouts() {
    let fixture = Fixture::new();
    let workspace = fixture.0.join("workspace");
    let blocked = workspace.join("blocked");
    let reopened = blocked.join("nested").join("allowed");
    let sources = fixture.0.join("sources");
    let real_file = fixture.0.join("outside").join("target.txt");
    fs::create_dir_all(&reopened).unwrap();
    fs::create_dir_all(&sources).unwrap();
    fs::create_dir_all(real_file.parent().unwrap()).unwrap();
    fs::write(blocked.join("secret.txt"), b"secret").unwrap();
    fs::write(&real_file, b"approved-via-symlink").unwrap();
    let approved_link = sources.join("approved.txt");
    std::os::unix::fs::symlink(&real_file, &approved_link).unwrap();

    let helper = env!("CARGO_BIN_EXE_klaus-sandbox-linux");
    let mut cmd = Command::new(helper);
    cmd.args(["--klaus-bubblewrap", "--protect-missing"])
        .arg(workspace.join(".git"))
        .args([
            "--",
            "--die-with-parent",
            "--new-session",
            "--unshare-user",
            "--unshare-pid",
            "--unshare-ipc",
            "--unshare-uts",
            "--cap-drop",
            "ALL",
            "--unshare-net",
            "--tmpfs",
            "/",
            "--dev",
            "/dev",
        ]);
    for sys_dir in ["/bin", "/sbin", "/usr", "/etc", "/lib", "/lib64"] {
        let p = std::path::Path::new(sys_dir);
        if p.exists() {
            cmd.arg("--ro-bind").arg(p).arg(p);
        }
    }
    cmd.arg("--bind")
        .arg(&workspace)
        .arg(&workspace)
        .arg("--ro-bind")
        .arg(&approved_link)
        .arg(&approved_link)
        .args(["--perms", "0311", "--tmpfs"])
        .arg(&blocked)
        .args(["--perms", "0311", "--dir"])
        .arg(blocked.join("nested"))
        .arg("--bind")
        .arg(&reopened)
        .arg(&reopened)
        .args(["--proc", "/proc", "--chmod", "0111"])
        .arg(blocked.join("nested"))
        .args(["--chmod", "0111"])
        .arg(&blocked)
        .arg("--remount-ro")
        .arg(&blocked)
        .args(["--remount-ro", "/dev", "--remount-ro", "/", "--chdir"])
        .arg(&workspace)
        .args([
            "--",
            helper,
            "--klaus-linux-sandbox",
            "--network-restricted",
            "--",
            "/bin/sh",
            "-c",
            concat!(
                "set -eu; ",
                "test \"$(cat \"$1\")\" = 'approved-via-symlink'; ",
                "if test -e \"$6\"; then exit 30; fi; ",
                "printf ok > /dev/null; ",
                "if mv \"$2\" \"$2.moved\" 2>/dev/null; then exit 31; fi; ",
                "if mkdir /dev/ungranted 2>/dev/null; then exit 32; fi; ",
                "if mkdir /root-ungranted 2>/dev/null; then exit 33; fi; ",
                "if ls \"$4\" >/dev/null 2>&1; then exit 35; fi; ",
                "if cat \"$4/secret.txt\" >/dev/null 2>&1; then exit 36; fi; ",
                "if touch \"$4/nested/probe\" 2>/dev/null; then exit 37; fi; ",
                "printf carved > \"$5/carved.txt\""
            ),
            "probe",
        ])
        .arg(&approved_link)
        .arg(&sources)
        .arg(&workspace)
        .arg(&blocked)
        .arg(&reopened)
        .arg(&real_file)
        .stderr(Stdio::from(File::create(fixture.0.join("stderr")).unwrap()));

    let status = cmd.status().unwrap();
    if status.success() {
        assert_eq!(fs::read(reopened.join("carved.txt")).unwrap(), b"carved");
    } else {
        let error = fixture.error_text();
        assert!(
            error.contains("namespace")
                || error.contains("unshare")
                || error.contains("Operation not permitted"),
            "unexpected helper failure (code {:?}): {error}",
            status.code()
        );
    }
}
