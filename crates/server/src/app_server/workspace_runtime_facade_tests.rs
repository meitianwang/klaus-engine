//! End-to-end tests for the app-server workspace filesystem, command execution,
//! fuzzy file search, and interactive process/PTY methods.

use super::*;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;

async fn start_workspace_client() -> (TestClient, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    std::fs::write(&cfg_path, "").unwrap();
    let create: CreateSession =
        Arc::new(|_| Box::pin(async { panic!("workspace surface must not create a session") }));
    let mut client = TestClient::start_full_with_credentials(create, Some(cfg_path), None);
    client.initialize().await;
    (client, dir)
}

#[tokio::test]
async fn workspace_filesystem_roundtrip_over_facade() {
    let (mut client, temp) = start_workspace_client().await;
    let ws = temp.path().join("repo");
    let ws_str = ws.to_string_lossy().into_owned();

    client
        .send(json!({
            "id": 10,
            "method": "fs/createDirectory",
            "params": { "path": ws_str, "recursive": true }
        }))
        .await;
    let (r10, _) = client.response_for(10).await;
    assert_eq!(r10["result"], json!({ "ok": true }), "{r10}");

    let file_path = ws.join("src").join("hello.ts");
    let file_str = file_path.to_string_lossy().into_owned();
    let payload = b"export const answer = 42;\n";
    client
        .send(json!({
            "id": 11,
            "method": "fs/writeFile",
            "params": {
                "path": file_str,
                "dataBase64": BASE64.encode(payload),
                "createParents": true
            }
        }))
        .await;
    let (r11, _) = client.response_for(11).await;
    assert_eq!(r11["result"]["bytesWritten"], payload.len(), "{r11}");

    client
        .send(json!({
            "id": 12,
            "method": "fs/getMetadata",
            "params": { "path": file_str }
        }))
        .await;
    let (r12, _) = client.response_for(12).await;
    assert_eq!(r12["result"]["exists"], true, "{r12}");
    assert_eq!(r12["result"]["isFile"], true, "{r12}");
    assert_eq!(r12["result"]["size"], payload.len() as u64, "{r12}");

    client
        .send(json!({
            "id": 13,
            "method": "fs/readFile",
            "params": { "path": file_str, "offset": 7, "maxBytes": 5 }
        }))
        .await;
    let (r13, _) = client.response_for(13).await;
    assert_eq!(
        BASE64
            .decode(r13["result"]["dataBase64"].as_str().unwrap())
            .unwrap(),
        b"const"
    );
    assert_eq!(r13["result"]["truncated"], true, "{r13}");

    let src_str = ws.join("src").to_string_lossy().into_owned();
    client
        .send(json!({
            "id": 14,
            "method": "fs/readDirectory",
            "params": { "path": src_str }
        }))
        .await;
    let (r14, _) = client.response_for(14).await;
    let entries = r14["result"]["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["fileName"], "hello.ts");
    assert_eq!(entries[0]["isFile"], true);

    let renamed = ws.join("src").join("renamed.ts");
    let renamed_str = renamed.to_string_lossy().into_owned();
    client
        .send(json!({
            "id": 15,
            "method": "fs/rename",
            "params": { "fromPath": file_str, "toPath": renamed_str }
        }))
        .await;
    let (r15, _) = client.response_for(15).await;
    assert_eq!(r15["result"], json!({ "ok": true }), "{r15}");

    client
        .send(json!({
            "id": 16,
            "method": "fs/remove",
            "params": { "path": renamed_str }
        }))
        .await;
    let (r16, _) = client.response_for(16).await;
    assert_eq!(r16["result"], json!({ "ok": true }), "{r16}");

    client
        .send(json!({
            "id": 17,
            "method": "fs/getMetadata",
            "params": { "path": renamed_str }
        }))
        .await;
    let (r17, _) = client.response_for(17).await;
    assert_eq!(r17["result"]["exists"], false, "{r17}");

    // Relative paths must be rejected with INVALID_PARAMS.
    client
        .send(json!({
            "id": 18,
            "method": "fs/readFile",
            "params": { "path": "relative/path.txt" }
        }))
        .await;
    let (r18, _) = client.response_for(18).await;
    assert_eq!(
        r18["error"]["code"],
        super::super::wire::INVALID_PARAMS,
        "{r18}"
    );

    client.close().await;
}

#[tokio::test]
async fn command_exec_and_workspace_search_over_facade() {
    let (mut client, temp) = start_workspace_client().await;
    let ws = temp.path().join("project");
    std::fs::create_dir_all(ws.join("src/components")).unwrap();
    std::fs::write(ws.join("src/components/ButtonPanel.tsx"), "export {};\n").unwrap();
    std::fs::write(ws.join("README.md"), "# Demo\n").unwrap();
    let ws_str = ws.to_string_lossy().into_owned();

    // Initialize a git repository through command/exec and inspect status.
    client
        .send(json!({
            "id": 20,
            "method": "command/exec",
            "params": {
                "command": ["git", "init"],
                "cwd": ws_str
            }
        }))
        .await;
    let (r20, _) = client.response_for(20).await;
    assert_eq!(r20["result"]["exitCode"], 0, "{r20}");

    // One-shot fuzzy search.
    client
        .send(json!({
            "id": 21,
            "method": "workspace/fileSearch",
            "params": {
                "roots": [ws_str],
                "query": "btnpnl",
                "limit": 10
            }
        }))
        .await;
    let (r21, _) = client.response_for(21).await;
    let hits = r21["result"]["hits"].as_array().unwrap();
    assert!(
        hits.iter()
            .any(|h| h["rel"] == "src/components/ButtonPanel.tsx"),
        "expected fuzzy hit in {hits:?}"
    );

    // Persistent search session start -> query -> owner isolation -> releaseOwner.
    client
        .send(json!({
            "id": 22,
            "method": "workspace/fileSearchSessionStart",
            "params": {
                "ownerTag": "peer-a",
                "roots": [ws_str]
            }
        }))
        .await;
    let (r22, _) = client.response_for(22).await;
    let search_id = r22["result"]["searchSessionId"]
        .as_str()
        .unwrap()
        .to_string();

    client
        .send(json!({
            "id": 23,
            "method": "workspace/fileSearchSessionQuery",
            "params": {
                "ownerTag": "peer-a",
                "searchSessionId": search_id,
                "query": "readme",
                "limit": 5
            }
        }))
        .await;
    let (r23, _) = client.response_for(23).await;
    assert_eq!(r23["result"]["hits"][0]["rel"], "README.md", "{r23}");

    // Another owner cannot query peer-a's search session.
    client
        .send(json!({
            "id": 24,
            "method": "workspace/fileSearchSessionQuery",
            "params": {
                "ownerTag": "peer-b",
                "searchSessionId": search_id,
                "query": "readme",
                "limit": 5
            }
        }))
        .await;
    let (r24, _) = client.response_for(24).await;
    assert!(r24.get("error").is_some(), "{r24}");

    client
        .send(json!({
            "id": 25,
            "method": "process/releaseOwner",
            "params": { "ownerTag": "peer-a" }
        }))
        .await;
    let (r25, _) = client.response_for(25).await;
    assert_eq!(r25["result"]["closedSearches"], 1, "{r25}");

    client.close().await;
}

#[tokio::test]
async fn interactive_pty_process_streams_output_resizes_and_releases_owner() {
    let (mut client, temp) = start_workspace_client().await;
    let cwd_str = temp.path().to_string_lossy().into_owned();

    #[cfg(unix)]
    let (cmd, args) = (
        "/bin/sh",
        vec!["-c", "read line; printf 'ECHO:%s\\n' \"$line\""],
    );
    #[cfg(windows)]
    let (cmd, args) = ("cmd.exe", vec!["/C", "set /p line= & echo ECHO:%line%"]);

    client
        .send(json!({
            "id": 30,
            "method": "process/spawn",
            "params": {
                "processId": "term-1",
                "ownerTag": "remote-peer-1",
                "command": cmd,
                "args": args,
                "cwd": cwd_str,
                "cols": 100,
                "rows": 30,
                "tty": true
            }
        }))
        .await;
    let (r30, _) = client.response_for(30).await;
    assert_eq!(r30["result"]["processId"], "term-1", "{r30}");

    client
        .send(json!({
            "id": 31,
            "method": "process/resizePty",
            "params": {
                "processId": "term-1",
                "ownerTag": "remote-peer-1",
                "cols": 120,
                "rows": 40
            }
        }))
        .await;
    let (r31, notes31) = client.response_for(31).await;
    assert_eq!(r31["result"], json!({ "ok": true }), "{r31}");

    client
        .send(json!({
            "id": 32,
            "method": "process/writeStdin",
            "params": {
                "processId": "term-1",
                "ownerTag": "remote-peer-1",
                "dataBase64": BASE64.encode(b"hello-pty\n")
            }
        }))
        .await;
    let (r32, notes32) = client.response_for(32).await;
    assert_eq!(r32["result"], json!({ "ok": true }), "{r32}");

    let mut combined = Vec::new();
    let mut saw_exit = false;
    fn inspect(msg: &Value, combined: &mut Vec<u8>, saw_exit: &mut bool) {
        match msg["method"].as_str() {
            Some("process/output") if msg["params"]["processId"] == "term-1" => {
                let bytes = BASE64
                    .decode(msg["params"]["dataBase64"].as_str().unwrap())
                    .unwrap();
                combined.extend_from_slice(&bytes);
            }
            Some("process/exited") if msg["params"]["processId"] == "term-1" => {
                assert_eq!(msg["params"]["outputComplete"], true, "{msg}");
                *saw_exit = true;
            }
            _ => {}
        }
    }
    for m in notes31.iter().chain(notes32.iter()) {
        inspect(m, &mut combined, &mut saw_exit);
    }
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !saw_exit && tokio::time::Instant::now() < deadline {
        let msg = client.next_message().await;
        inspect(&msg, &mut combined, &mut saw_exit);
    }
    assert!(saw_exit, "expected process/exited notification");
    let output_text = String::from_utf8_lossy(&combined);
    assert!(
        output_text.contains("ECHO:hello-pty"),
        "expected PTY echo in output, got: {output_text:?}"
    );

    // Spawn a long-lived process and verify process/releaseOwner kills it cleanly.
    #[cfg(unix)]
    let (sleep_cmd, sleep_args) = ("/bin/sh", vec!["-c", "sleep 60"]);
    #[cfg(windows)]
    let (sleep_cmd, sleep_args) = ("cmd.exe", vec!["/C", "ping -n 60 127.0.0.1 >NUL"]);

    client
        .send(json!({
            "id": 33,
            "method": "process/spawn",
            "params": {
                "processId": "term-sleep",
                "ownerTag": "remote-peer-2",
                "command": sleep_cmd,
                "args": sleep_args,
                "cwd": cwd_str,
                "tty": true
            }
        }))
        .await;
    let (r33, _) = client.response_for(33).await;
    assert_eq!(r33["result"]["processId"], "term-sleep", "{r33}");

    client
        .send(json!({
            "id": 34,
            "method": "process/releaseOwner",
            "params": { "ownerTag": "remote-peer-2" }
        }))
        .await;
    let (r34, _) = client.response_for(34).await;
    assert_eq!(r34["result"]["killedProcesses"], 1, "{r34}");

    client.close().await;
}
