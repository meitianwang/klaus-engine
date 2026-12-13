//! A successful stdio close owns the whole server group, including a wrapper's descendants.

use super::transports::{StdioTransport, Transport};
use std::time::{Duration, Instant};

#[cfg(unix)]
fn alive(pid: i32) -> bool {
    let present = unsafe { libc::kill(pid, 0) == 0 };
    if !present {
        return false;
    }
    // A terminated orphan can remain a zombie until its parent reaps it; it is
    // no longer executable and does not keep the server's descriptors open.
    let output = std::process::Command::new("ps")
        .args(["-o", "stat=", "-p", &pid.to_string()])
        .output()
        .unwrap();
    !String::from_utf8_lossy(&output.stdout)
        .trim()
        .starts_with('Z')
}

/// Wait until `pid` is gone (or a zombie), proving the teardown reached it.
#[cfg(unix)]
async fn wait_gone(pid: i32, budget: Duration) {
    let deadline = Instant::now() + budget;
    while alive(pid) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !alive(pid),
        "process {pid} was still running within {budget:?}"
    );
}

/// Assert `pid` survived the whole `hold` window: proof that a group-scoped
/// teardown never signaled a process that left the owned group via setsid
/// (a new session leader lives in its own process group by definition).
#[cfg(unix)]
async fn assert_survives(pid: i32, hold: Duration) {
    let deadline = Instant::now() + hold;
    while Instant::now() < deadline {
        assert!(
            alive(pid),
            "process {pid} died before the observation window closed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(unix)]
struct ChildCleanup(i32);
#[cfg(unix)]
impl Drop for ChildCleanup {
    fn drop(&mut self) {
        unsafe {
            libc::kill(self.0, libc::SIGKILL);
        }
    }
}

/// Harness-side safety net for every PID a fixture published. The transport is
/// expected to reap them itself; this only prevents leaks past the test.
#[cfg(unix)]
struct ChildrenCleanup(Vec<i32>);
#[cfg(unix)]
impl Drop for ChildrenCleanup {
    fn drop(&mut self) {
        for pid in std::mem::take(&mut self.0) {
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
    }
}

#[cfg(unix)]
async fn wrapper_fixture(wrapper_stays: bool) -> (StdioTransport, tempfile::TempDir, ChildCleanup) {
    let dir = tempfile::tempdir().unwrap();
    let child_path = dir.path().join("descendant.pid");
    let command = format!(
        "sh -c 'trap \"\" TERM; while :; do sleep 1; done' & echo $! > '{}'; {}",
        child_path.display(),
        if wrapper_stays { "wait" } else { "exit 0" }
    );
    let transport = StdioTransport::new(
        crate::runtime_process::test_runtime_process_context(),
        "/bin/sh".into(),
        vec!["-c".into(), command],
        None,
    );
    let (sink, _events) = tokio::sync::mpsc::unbounded_channel();
    transport.start(sink).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let pid = loop {
        if let Ok(text) = std::fs::read_to_string(&child_path) {
            if let Ok(pid) = text.trim().parse::<i32>() {
                break pid;
            }
        }
        assert!(
            Instant::now() < deadline,
            "server wrapper never published descendant PID"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    (transport, dir, ChildCleanup(pid))
}

/// Read every named PID file once all exist.
#[cfg(unix)]
async fn read_pids(dir: &std::path::Path, names: &[&str]) -> Vec<i32> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut pids = Vec::new();
        let mut complete = true;
        for name in names {
            match std::fs::read_to_string(dir.join(name)) {
                Ok(text) => match text.trim().parse::<i32>() {
                    Ok(pid) => pids.push(pid),
                    Err(_) => complete = false,
                },
                Err(_) => complete = false,
            }
        }
        if complete && pids.len() == names.len() {
            return pids;
        }
        assert!(
            Instant::now() < deadline,
            "fixture never published all PID files"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stdio_close_waits_for_term_ignoring_descendant_after_wrapper_exit() {
    let (transport, _dir, child) = wrapper_fixture(false).await;
    assert!(alive(child.0));
    transport.close().await.unwrap();
    let deadline = Instant::now() + Duration::from_millis(100);
    while alive(child.0) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        !alive(child.0),
        "close returned before its server descendant exited"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn dropping_stdio_transport_transfers_group_cleanup() {
    let (transport, _dir, child) = wrapper_fixture(false).await;
    drop(transport);
    let deadline = Instant::now() + Duration::from_secs(4);
    while alive(child.0) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !alive(child.0),
        "dropping the transport stranded its owned server descendant"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn stdio_close_is_bounded_with_a_wrapper_and_inherited_pipes() {
    let (transport, _dir, child) = wrapper_fixture(true).await;
    let started = Instant::now();
    transport.close().await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(9));
    let deadline = Instant::now() + Duration::from_millis(100);
    while alive(child.0) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!alive(child.0));
    transport.close().await.unwrap();
}

/// A TERM-ignoring wrapper that never exits on its own forces the full
/// escalation path: EOF, SIGTERM (ignored), forced Kill of the leader, then
/// the bounded group sweep for the same-group TERM-ignoring survivor. Close
/// must report real success — the verdict may not be swallowed — and must
/// have actually killed the survivor inside the bounded budget.
#[cfg(unix)]
#[tokio::test]
async fn stdio_close_kills_same_group_survivor_when_wrapper_never_exits() {
    let dir = tempfile::tempdir().unwrap();
    let survivor_path = dir.path().join("survivor.pid");
    // Outer shell ignores TERM and waits forever; the backgrounded inner shell
    // inherits the outer shell's process group and also ignores TERM.
    let command = format!(
        "trap '' TERM; sh -c 'trap \"\" TERM; while :; do sleep 1; done' & echo $! > '{}'; wait",
        survivor_path.display(),
    );
    let transport = StdioTransport::new(
        crate::runtime_process::test_runtime_process_context(),
        "/bin/sh".into(),
        vec!["-c".into(), command],
        None,
    );
    let (sink, _events) = tokio::sync::mpsc::unbounded_channel();
    transport.start(sink).await.unwrap();
    let survivor = read_pids(dir.path(), &["survivor.pid"]).await.remove(0);
    let _cleanup = ChildrenCleanup(vec![survivor]);
    assert!(alive(survivor));

    let started = Instant::now();
    let result = transport.close().await;
    let elapsed = started.elapsed();
    assert!(
        result.is_ok(),
        "close reported failure after escalation: {result:?}"
    );
    assert!(elapsed < Duration::from_secs(12), "close took {elapsed:?}");
    wait_gone(survivor, Duration::from_millis(200)).await;
}

/// A descendant that leaves the owned group via setsid starts a fresh process
/// group and session. Group-scoped teardown must stop at the group boundary:
/// close settles quickly (no waiting on the escapee) and never signals it.
#[cfg(unix)]
#[tokio::test]
async fn stdio_close_does_not_touch_setsid_escapes() {
    let dir = tempfile::tempdir().unwrap();
    let wrapper_path = dir.path().join("wrapper.pid");
    let escape_path = dir.path().join("escape.pid");
    // Wrapper publishes its own PID (harness cleanup anchor), spawns a
    // setsid'd grandchild via python3 (macOS ships no `setsid` command),
    // publishes that PID, then cooperatively exits on EOF.
    let escape_script = dir.path().join("escape.py");
    std::fs::write(
        &escape_script,
        format!(
            "import os, sys, time\nos.setsid()\nopen('{}', 'w').write(str(os.getpid()))\nwhile True: time.sleep(1)\n",
            escape_path.display(),
        ),
    )
    .unwrap();
    let command = format!(
        "echo $$ > '{}'; trap '' TERM; /usr/bin/python3 '{}' & exit 0",
        wrapper_path.display(),
        escape_script.display(),
    );
    let transport = StdioTransport::new(
        crate::runtime_process::test_runtime_process_context(),
        "/bin/sh".into(),
        vec!["-c".into(), command],
        None,
    );
    let (sink, _events) = tokio::sync::mpsc::unbounded_channel();
    transport.start(sink).await.unwrap();
    let pids = read_pids(dir.path(), &["wrapper.pid", "escape.pid"]).await;
    let (wrapper, escape_pid) = (pids[0], pids[1]);
    // Cleanup anchors: the wrapper's group and the escapee itself. The
    // escapee must normally survive the close (that is what this test proves);
    // reaping it here only guards a failing run from leaking.
    let _cleanup = ChildrenCleanup(vec![wrapper, escape_pid]);
    assert!(alive(escape_pid), "setsid descendant never started");

    let started = Instant::now();
    transport.close().await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        transport.readers.is_empty(),
        "close joins stdout and stderr readers even when an escaped child keeps descriptors"
    );
    // Cooperative leader with no same-group survivors: close must settle well
    // below the escalation budget, i.e. it did not chase the escapee.
    assert!(
        elapsed < Duration::from_secs(6),
        "close waited on an escaped process: {elapsed:?}"
    );
    assert_survives(escape_pid, Duration::from_millis(300)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_stdio_close_callers_share_real_child_and_reader_completion() {
    let (transport, _dir, child) = wrapper_fixture(true).await;
    let (first, second) = tokio::join!(transport.close(), transport.close());
    assert!(first.is_ok() && second.is_ok(), "{first:?} {second:?}");
    assert!(
        !alive(child.0),
        "neither caller may return before the owned descendant exits"
    );
    assert!(transport.readers.is_empty(), "all pipe readers have exited");
}

/// Dropping without closing when the wrapper ignores TERM and keeps waiting:
/// the deferred Kill from the terminate escalation thread must reach the whole
/// group, including a same-group TERM-ignoring descendant.
#[cfg(unix)]
#[tokio::test]
async fn dropping_stdio_transport_with_stubborn_wrapper_kills_group_survivor() {
    let dir = tempfile::tempdir().unwrap();
    let survivor_path = dir.path().join("survivor.pid");
    let command = format!(
        "trap '' TERM; sh -c 'trap \"\" TERM; while :; do sleep 1; done' & echo $! > '{}'; wait",
        survivor_path.display(),
    );
    let transport = StdioTransport::new(
        crate::runtime_process::test_runtime_process_context(),
        "/bin/sh".into(),
        vec!["-c".into(), command],
        None,
    );
    let (sink, _events) = tokio::sync::mpsc::unbounded_channel();
    transport.start(sink).await.unwrap();
    let survivor = read_pids(dir.path(), &["survivor.pid"]).await.remove(0);
    let _cleanup = ChildrenCleanup(vec![survivor]);
    assert!(alive(survivor));

    drop(transport);
    wait_gone(survivor, Duration::from_secs(5)).await;
}

#[cfg(unix)]
#[tokio::test]
async fn cooperative_stdio_close_finishes_well_below_termination_grace_period() {
    let transport = StdioTransport::new(
        crate::runtime_process::test_runtime_process_context(),
        "/bin/sh".into(),
        vec!["-c".into(), "exec sleep 30".into()],
        None,
    );
    let (sink, _events) = tokio::sync::mpsc::unbounded_channel();
    transport.start(sink).await.unwrap();

    let started = Instant::now();
    transport.close().await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(1200),
        "cooperative close should not stall for the 2s escalation grace period: {elapsed:?}"
    );
    assert!(transport.readers.is_empty(), "all pipe readers have exited");
}
