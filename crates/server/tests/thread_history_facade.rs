//! Full saved-history facade contract. These source-owned records pin display
//! fidelity without provider activation, continuation locks, or archive writes.

use super::*;
use crate::app_server::wire;
use klaus_agent_core::runtime_process::{
    remove_process_environment_var, set_process_environment_var,
};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::rollout::parse_rollout_line;
use klaus_agent_core::store::session_store::SessionStore;
use std::sync::atomic::{AtomicUsize, Ordering};

static HISTORY_CONFIG_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct HistoryConfigGuard(Option<std::ffi::OsString>);
impl HistoryConfigGuard {
    fn new(path: &std::path::Path) -> Self {
        let previous = std::env::var_os("KLAUS_CONFIG_DIR");
        set_process_environment_var("KLAUS_CONFIG_DIR", path);
        Self(previous)
    }
}
impl Drop for HistoryConfigGuard {
    fn drop(&mut self) {
        match self.0.take() {
            Some(previous) => set_process_environment_var("KLAUS_CONFIG_DIR", previous),
            None => remove_process_environment_var("KLAUS_CONFIG_DIR"),
        }
    }
}

#[tokio::test]
async fn paged_history_hook_errors_never_retry_the_whole_file() {
    for kind in [
        std::io::ErrorKind::InvalidInput,
        std::io::ErrorKind::InvalidData,
    ] {
        let mut lifecycle =
            crate::lifecycle::protocol_lifecycle(make_agent_for_tests(vec![]), None);
        let reads = Arc::new(AtomicUsize::new(0));
        let full_reads = reads.clone();
        lifecycle.read_thread = Some(Arc::new(move |_| {
            full_reads.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err("whole-file fallback must not execute".into()) })
        }));
        lifecycle.read_thread_page = Some(Arc::new(move |_, request| {
            if request.turn_id.is_some() {
                assert_eq!(request.cursor.as_deref(), Some("cursor"));
                assert_eq!(request.limit, Some(1));
                assert_eq!(request.sort_direction.as_deref(), Some("asc"));
            }
            Box::pin(async move {
                Err(Box::new(std::io::Error::new(kind, "index read refused"))
                    as crate::lifecycle::BoxError)
            })
        }));
        let create: CreateSession =
            Arc::new(|_| Box::pin(async { Err("must not activate".into()) }));
        let mut client = TestClient::start_with(create, Some(lifecycle));
        client.initialize().await;
        for (id, method, params) in [
            (
                901,
                "engine/readThreadHistory",
                json!({"threadId":"saved","cursor":"cursor","limit":1}),
            ),
            (
                902,
                "engine/readThreadItems",
                json!({"threadId":"saved","turnId":"turn","cursor":"cursor","limit":1,"sortDirection":"asc"}),
            ),
        ] {
            let response = read(&mut client, id, method, params).await;
            assert_eq!(
                response["error"]["code"],
                if kind == std::io::ErrorKind::InvalidInput {
                    wire::INVALID_PARAMS
                } else {
                    wire::ENGINE_ERROR
                },
                "{response}"
            );
            assert!(
                response["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("index read refused"),
                "{response}"
            );
        }
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        client.close().await;
    }
}

#[tokio::test]
async fn paged_history_message_windows_keep_projection_dependencies_and_file_changes() {
    let dir = tempfile::tempdir().unwrap();
    let source = fixture();
    let mut rows = source["items"].as_array().unwrap().clone();
    rows.push(json!({"kind":"event","event":"file_change","turnId":"three","payload":{"path":"/tmp/retained.txt","kind":"modify","added":3,"removed":1,"turnDiff":"complete saved diff"}}));
    write_rows(&dir.path().join("1700000000000-history.jsonl"), &rows);
    let mut client = read_only_client(dir.path(), Arc::new(AtomicUsize::new(0)));
    client.initialize().await;
    let response = read(
        &mut client,
        910,
        "engine/readThreadHistory",
        json!({"threadId":"history","itemsView":"notLoaded","limit":100}),
    )
    .await;
    assert_eq!(response["result"]["history"], json!([]), "{response}");
    assert_eq!(
        response["result"]["fileChanges"][0]["files"][0]["turnDiff"], "complete saved diff",
        "{response}"
    );
    let expected = klaus_agent_core::store::thread_history::project_thread_history(
        rows.iter()
            .filter_map(|row| parse_rollout_line(&row.to_string()))
            .collect(),
    );
    for turn in response["result"]["turns"].as_array().unwrap() {
        let turn_id = turn["id"].as_str().unwrap();
        let mut cursor = None;
        let mut actual = Vec::new();
        loop {
            let reply=read(&mut client,911,"engine/readThreadItems",json!({"threadId":"history","turnId":turn_id,"cursor":cursor,"limit":1,"sortDirection":"asc"})).await;
            let result = &reply["result"];
            assert!(reply.get("error").is_none(), "{reply}");
            for row in result["history"].as_array().unwrap() {
                if row["uuid"] == "user-one" {
                    assert_eq!(
                        result["presentationRecords"][0]["uuid"], "display-one",
                        "{reply}"
                    );
                } else if row["type"] != "user" {
                    assert!(result.get("presentationRecords").is_none(), "{reply}");
                }
            }
            actual.extend(result["history"].as_array().unwrap().iter().cloned());
            cursor = result["page"]["nextCursor"].as_str().map(str::to_string);
            if result["page"]["hasMore"] == false {
                break;
            }
        }
        let encoded =
            klaus_agent_core::runtime_values::runtime_codec::encode_value(&expected).unwrap();
        let value = serde_json::from_str::<Value>(
            &klaus_agent_core::runtime_values::runtime_json::stringify(&encoded)
                .try_to_utf8()
                .unwrap(),
        )
        .unwrap();
        let wanted = value["history"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| value["historyTurnIds"][row["uuid"].as_str().unwrap()] == turn_id)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(actual, wanted, "turn {turn_id}");
    }
    client.close().await;
}

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../core/tests/fixtures/complete_thread_history.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn saved_history_head_matches_item_pages_without_provider_activation() {
    let dir = tempfile::tempdir().unwrap();
    let source = fixture();
    write_rows(
        &dir.path().join("1700000000000-history.jsonl"),
        source["items"].as_array().unwrap(),
    );
    let activations = Arc::new(AtomicUsize::new(0));
    let mut client = read_only_client(dir.path(), activations.clone());
    client.initialize().await;
    let page = read(
        &mut client,
        930,
        "engine/readThreadHistory",
        json!({"threadId":"history","itemsView":"full","limit":100}),
    )
    .await;
    let revision = page["result"]["itemsRevision"]
        .as_str()
        .expect("materialized item revision")
        .to_owned();
    let head = read(
        &mut client,
        931,
        "engine/readThreadHistoryHead",
        json!({"threadId":"history"}),
    )
    .await;
    assert_eq!(head["result"]["itemsRevision"], revision);
    assert_eq!(head["result"]["threadId"], "history");
    assert!(
        head["result"].get("history").is_none(),
        "head does not transfer item bodies"
    );
    assert!(head["result"]["turnsBackwardsCursor"].is_string());
    let metadata = read(
        &mut client,
        932,
        "engine/readThreadHistory",
        json!({"threadId":"history","itemsView":"notLoaded","limit":100}),
    )
    .await;
    assert_eq!(metadata["result"]["itemsRevision"], revision);
    assert_eq!(metadata["result"]["history"], json!([]));
    assert_eq!(activations.load(Ordering::SeqCst), 0);
    let invalid = read(
        &mut client,
        933,
        "engine/readThreadHistoryHead",
        json!({"threadId":""}),
    )
    .await;
    assert_eq!(invalid["error"]["code"], wire::INVALID_PARAMS);
    client.close().await;
}

#[tokio::test]
async fn paged_history_large_image_references_are_substituted_before_the_page_guard() {
    use std::io::Write;
    let _lock = HISTORY_CONFIG_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let _config_guard = HistoryConfigGuard::new(dir.path());

    let image = dir.path().join("saved.png");
    std::fs::write(&image, b"source bytes").unwrap();
    let path = dir.path().join("1700000000000-history.jsonl");
    let mut file = std::fs::File::create(&path).unwrap();
    writeln!(file, "{}", fixture()["items"][0]).unwrap();
    writeln!(file, "{}", fixture()["items"][2]).unwrap();
    file.write_all(b"{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"large-image\",\"content\":[{\"type\":\"image\",\"mimeType\":\"image/png\",\"base64\":\"").unwrap();
    let chunk = vec![b'a'; 64 * 1024];
    for _ in 0..257 {
        file.write_all(&chunk).unwrap();
    }
    writeln!(
        file,
        "\",\"sourcePath\":{}}}]}}}}",
        json!(image.to_string_lossy())
    )
    .unwrap();
    file.flush().unwrap();
    let before = std::fs::metadata(&path).unwrap().len();
    let mut client = read_only_client(dir.path(), Arc::new(AtomicUsize::new(0)));
    client.initialize().await;
    let request = json!({"threadId":"history","turnId":"one","limit":1});
    let reply = read(&mut client, 920, "engine/readThreadItems", request.clone()).await;
    assert_eq!(
        reply["result"]["history"][0]["content"][0],
        json!({"type":"image","mimeType":"image/png","path":image.to_string_lossy()}),
        "{reply}"
    );
    // When the original source file is gone, display projection pools the inline
    // base64 payload into the shared media directory instead of hitting the 16 MiB guard.
    std::fs::remove_file(&image).unwrap();
    let reply = read(&mut client, 921, "engine/readThreadItems", request).await;
    assert!(reply.get("error").is_none(), "{reply}");
    let pooled_path = reply["result"]["history"][0]["content"][0]["path"]
        .as_str()
        .expect("pooled path");
    assert!(
        pooled_path.starts_with(dir.path().join("media").to_string_lossy().as_ref()),
        "{pooled_path}"
    );
    assert!(std::path::Path::new(pooled_path).is_file());
    assert!(reply["result"]["history"][0]["content"][0]
        .get("base64")
        .is_none());
    assert_eq!(std::fs::metadata(&path).unwrap().len(), before);

    // An unpoolable >16 MiB message (non-base64 payload) still hits the page guard.
    let mut bad_file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    bad_file
        .write_all(b"{\"kind\":\"message\",\"message\":{\"type\":\"user\",\"uuid\":\"bad-image\",\"content\":[{\"type\":\"image\",\"mimeType\":\"image/png\",\"base64\":\"")
        .unwrap();
    let invalid_chunk = vec![b'!'; 64 * 1024];
    for _ in 0..257 {
        bad_file.write_all(&invalid_chunk).unwrap();
    }
    writeln!(bad_file, "\"}}]}}}}").unwrap();
    bad_file.flush().unwrap();
    let reply = read(
        &mut client,
        922,
        "engine/readThreadItems",
        json!({"threadId":"history","turnId":"one","limit":1}),
    )
    .await;
    assert_eq!(reply["error"]["code"], wire::INVALID_PARAMS, "{reply}");
    assert!(
        reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("decoded message length too large"),
        "{reply}"
    );
    client.close().await;
}

#[tokio::test]
async fn paged_history_bounds_oversized_mcp_inputs_errors_and_images_without_mutating_rollout() {
    use base64::Engine as _;

    let _lock = HISTORY_CONFIG_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let _config_guard = HistoryConfigGuard::new(dir.path());

    let mut raw_png = Vec::with_capacity(64 * 1024);
    raw_png.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
    raw_png.resize(64 * 1024, 0x5A);
    let large_png = base64::engine::general_purpose::STANDARD.encode(&raw_png);
    let huge_mcp_arg = "m".repeat(17 * 1024 * 1024);
    let huge_err = format!(
        "{}{}",
        "错误前缀🔥".repeat(8_000),
        "结尾追踪🎯".repeat(8_000)
    );
    let data_url = format!("data:image/png;base64,{large_png}");
    let rows = vec![
        json!({"kind":"session_meta","schemaVersion":2,"meta":{"id":"bounded","createdAt":1700000000000i64,"cwd":"/tmp","model":"fixture-model","title":"Bounded"}}),
        json!({"kind":"turn_context","ctx":{"cwd":"/tmp","model":"fixture-model","permissionMode":"default","turnId":"t1","startedAtMs":1700000000100i64}}),
        json!({"kind":"message","message":{"type":"user","uuid":"u1","content":[{"type":"image","mimeType":"image/png","base64":large_png}]}}),
        json!({"kind":"message","message":{"type":"assistant","uuid":"a1","model":"fixture-model","usage":{"inputTokens":1,"outputTokens":1,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"totalTokens":2},"content":[{"type":"tool_use","id":"call-1","name":"mcp__demo__bulk","input":{"blob":huge_mcp_arg}}]}}),
        json!({"kind":"message","message":{"type":"tool_result","uuid":"r1","toolUseId":"call-1","isError":true,"content":[{"type":"text","text":huge_err}]}}),
        json!({"kind":"event","event":"tool_result_output","turnId":"t1","payload":{"toolUseId":"call-1","output":{"ok":true,"contentItems":[{"type":"input_image","image_url":data_url}]}}}),
    ];
    let rollout_path = dir.path().join("1700000000000-bounded.jsonl");
    write_rows(&rollout_path, &rows);
    let raw_bytes_before = std::fs::read(&rollout_path).unwrap();

    let mut client = read_only_client(dir.path(), Arc::new(AtomicUsize::new(0)));
    client.initialize().await;

    let page_reply = read(
        &mut client,
        940,
        "engine/readThreadHistory",
        json!({"threadId":"bounded","limit":10,"itemsView":"full"}),
    )
    .await;
    assert!(page_reply.get("error").is_none(), "{page_reply}");
    let history = page_reply["result"]["history"].as_array().unwrap();
    assert_eq!(history.len(), 3);
    let user_img_path = history[0]["content"][0]["path"].as_str().unwrap();
    assert!(std::path::Path::new(user_img_path).is_file());
    assert!(history[0]["content"][0].get("base64").is_none());
    assert_eq!(history[1]["content"][0]["input"]["_truncated"], json!(true));
    assert!(
        history[1]["content"][0]["input"]["_originalBytes"]
            .as_u64()
            .unwrap()
            > 17 * 1024 * 1024
    );
    let err_text = history[2]["content"][0]["text"].as_str().unwrap();
    assert!(err_text.len() <= 64 * 1024);
    assert!(err_text.starts_with("错误前缀🔥"));
    assert!(err_text.ends_with("结尾追踪🎯"));
    assert!(err_text.contains("[... truncated "));
    assert_eq!(
        history[2]["output"]["contentItems"][0]["path"]
            .as_str()
            .unwrap(),
        user_img_path,
        "same image bytes deduplicate to one media-pool file"
    );

    let items_reply = read(
        &mut client,
        941,
        "engine/readThreadItems",
        json!({"threadId":"bounded","turnId":"t1","limit":10}),
    )
    .await;
    assert!(items_reply.get("error").is_none(), "{items_reply}");
    assert_eq!(
        items_reply["result"]["history"].as_array().unwrap().len(),
        3
    );

    // Rollout file on disk and full session reload (resume path) stay untouched.
    assert_eq!(std::fs::read(&rollout_path).unwrap(), raw_bytes_before);
    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.path().to_string_lossy().into_owned()),
        archive_dir: None,
    });
    let loaded = store.read_thread("bounded").await.unwrap();
    let assistant_raw = loaded
        .raw_items
        .iter()
        .find_map(|item| match item {
            klaus_agent_core::schemas::rollout::RolloutItem::Message {
                message: klaus_agent_core::schemas::message::Message::Assistant(msg),
            } => Some(msg),
            _ => None,
        })
        .unwrap();
    let assistant_json = klaus_agent_core::runtime_values::runtime_json::stringify(
        &klaus_agent_core::runtime_values::runtime_codec::encode_value(assistant_raw).unwrap(),
    )
    .try_to_utf8()
    .unwrap();
    assert!(
        assistant_json.len() > 17 * 1024 * 1024,
        "raw rollout read retains the complete uncropped tool input"
    );
    let resumed = store.resume("bounded").await.unwrap();
    let resumed_assistant = resumed
        .messages
        .iter()
        .find_map(|msg| match msg {
            klaus_agent_core::schemas::message::Message::Assistant(msg) => Some(msg),
            _ => None,
        })
        .unwrap();
    let resumed_json = klaus_agent_core::runtime_values::runtime_json::stringify(
        &klaus_agent_core::runtime_values::runtime_codec::encode_value(resumed_assistant).unwrap(),
    )
    .try_to_utf8()
    .unwrap();
    assert!(
        resumed_json.len() > 17 * 1024 * 1024,
        "model resume context retains the complete uncropped tool input"
    );
    client.close().await;
}

#[tokio::test]
async fn unindexed_history_fallback_enforces_page_byte_guard() {
    let dir = tempfile::tempdir().unwrap();
    let giant_text = "x".repeat(17 * 1024 * 1024);
    let rows = vec![
        json!({"kind":"session_meta","schemaVersion":2,"meta":{"id":"unindexed","createdAt":1700000000000i64,"cwd":"/tmp","model":"fixture-model","title":"Unindexed"}}),
        json!({"kind":"turn_context","ctx":{"cwd":"/tmp","model":"fixture-model","permissionMode":"default","turnId":"t1","startedAtMs":1700000000100i64}}),
        json!({"kind":"message","message":{"type":"user","uuid":"u1","content":[{"type":"text","text":giant_text}]}}),
    ];
    write_rows(&dir.path().join("1700000000000-unindexed.jsonl"), &rows);
    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.path().to_string_lossy().into_owned()),
        archive_dir: None,
    }));
    let mut lifecycle =
        crate::lifecycle::protocol_lifecycle(make_agent_for_tests(vec![]), Some(store));
    // Simulate an unindexed fallback where read_thread_page is unavailable.
    lifecycle.read_thread_page = None;
    let create: CreateSession = Arc::new(|_| Box::pin(async { Err("must not activate".into()) }));
    let mut client = TestClient::start_with(create, Some(lifecycle));
    client.initialize().await;

    let reply = read(
        &mut client,
        950,
        "engine/readThreadHistory",
        json!({"threadId":"unindexed","limit":10,"itemsView":"full"}),
    )
    .await;
    assert_eq!(reply["error"]["code"], wire::INVALID_PARAMS, "{reply}");
    assert!(
        reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("decoded message length too large"),
        "{reply}"
    );
    client.close().await;
}

#[tokio::test]
async fn paged_history_pools_oversized_native_video_and_pdf_messages_below_page_guard() {
    use base64::Engine as _;

    let _lock = HISTORY_CONFIG_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let _config_guard = HistoryConfigGuard::new(dir.path());

    // ~14.25 MiB raw MP4 -> ~19.0 MiB base64 (> 16 MiB MAX_DECODED_ITEMS_PAGE_BYTES).
    let mut raw_mp4 = vec![0x4D; 14_250_000];
    raw_mp4[..12].copy_from_slice(b"\x00\x00\x00\x18ftypmp42");
    let huge_mp4_b64 = base64::engine::general_purpose::STANDARD.encode(&raw_mp4);
    assert!(huge_mp4_b64.len() > 18 * 1024 * 1024);

    let mut raw_pdf = Vec::with_capacity(96 * 1024);
    raw_pdf.extend_from_slice(b"%PDF-1.7\n");
    raw_pdf.resize(96 * 1024, 0x25);
    let large_pdf_b64 = base64::engine::general_purpose::STANDARD.encode(&raw_pdf);

    let rows = vec![
        json!({"kind":"session_meta","schemaVersion":2,"meta":{"id":"media-bounded","createdAt":1700000000000i64,"cwd":"/tmp","model":"fixture-model","title":"Media Bounded"}}),
        json!({"kind":"turn_context","ctx":{"cwd":"/tmp","model":"fixture-model","permissionMode":"default","turnId":"t-media","startedAtMs":1700000000100i64}}),
        json!({"kind":"message","message":{"type":"user","uuid":"u-video","content":[
            {"type":"text","text":"Check clip"},
            {"type":"media","mimeType":"video/mp4","filename":"demo.mp4","base64":huge_mp4_b64}
        ]}}),
        json!({"kind":"message","message":{"type":"system","uuid":"sys-display","subtype":"user_display","text":"{\"messageUuid\":\"u-video\",\"localRender\":{\"displayText\":\"Check clip\",\"attachments\":[{\"type\":\"file\",\"name\":\"demo.mp4\",\"path\":\"/tmp/demo.mp4\",\"mimeType\":\"video/mp4\"}]}}"}}),
        json!({"kind":"message","message":{"type":"assistant","uuid":"a-read","model":"fixture-model","content":[{"type":"tool_use","id":"call-pdf","name":"Read","input":{"path":"/tmp/report.pdf"}}]}}),
        json!({"kind":"message","message":{"type":"tool_result","uuid":"r-pdf","toolUseId":"call-pdf","isError":false,"content":[{"type":"text","text":"Loaded PDF"}],"extraUserBlocks":[{"type":"document","mimeType":"application/pdf","filename":"report.pdf","base64":large_pdf_b64}]}}),
        json!({"kind":"message","message":{"type":"assistant","uuid":"a-final","model":"fixture-model","content":[{"type":"text","text":"Reviewed video and PDF."}]}}),
    ];
    let rollout_path = dir.path().join("1700000000000-media-bounded.jsonl");
    write_rows(&rollout_path, &rows);
    let file_len_before = std::fs::metadata(&rollout_path).unwrap().len();
    assert!(file_len_before > 18 * 1024 * 1024);

    let mut client = read_only_client(dir.path(), Arc::new(AtomicUsize::new(0)));
    client.initialize().await;

    for view in ["full", "summary"] {
        let reply = read(
            &mut client,
            960,
            "engine/readThreadHistory",
            json!({"threadId":"media-bounded","limit":5,"itemsView":view,"sortDirection":"desc"}),
        )
        .await;
        assert!(reply.get("error").is_none(), "view={view}: {reply}");
        let history = reply["result"]["history"].as_array().unwrap();
        let media_block = &history[0]["content"][1];
        let media_path = media_block["path"].as_str().unwrap();
        assert!(media_path.ends_with(".mp4"), "{media_block}");
        assert!(std::path::Path::new(media_path).is_file());
        assert_eq!(media_block["mimeType"], "video/mp4");
        assert_eq!(media_block["filename"], "demo.mp4");
        assert!(media_block.get("base64").is_none());
    }

    let items_reply = read(
        &mut client,
        961,
        "engine/readThreadItems",
        json!({"threadId":"media-bounded","turnId":"t-media","limit":10}),
    )
    .await;
    assert!(items_reply.get("error").is_none(), "{items_reply}");
    let item_rows = items_reply["result"]["history"].as_array().unwrap();
    let tool_pdf_row = item_rows
        .iter()
        .find(|row| row["uuid"] == "r-pdf")
        .expect("tool_result row r-pdf");
    let pdf_block = &tool_pdf_row["extraUserBlocks"][0];
    let pdf_path = pdf_block["path"].as_str().unwrap();
    assert!(pdf_path.ends_with(".pdf"), "{pdf_block}");
    assert!(std::path::Path::new(pdf_path).is_file());
    assert_eq!(pdf_block["filename"], "report.pdf");
    assert!(pdf_block.get("base64").is_none());

    assert_eq!(
        std::fs::metadata(&rollout_path).unwrap().len(),
        file_len_before
    );
    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.path().to_string_lossy().into_owned()),
        archive_dir: None,
    });
    let resumed = store.resume("media-bounded").await.unwrap();
    let resumed_user_json = klaus_agent_core::runtime_values::runtime_json::stringify(
        &klaus_agent_core::runtime_values::runtime_codec::encode_value(&resumed.messages[0])
            .unwrap(),
    )
    .try_to_utf8()
    .unwrap();
    assert!(
        resumed_user_json.len() > 17 * 1024 * 1024,
        "model resume context retains the complete inline video payload"
    );
    client.close().await;
}

fn write_rows(path: &std::path::Path, rows: &[Value]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    for row in rows {
        assert!(
            parse_rollout_line(&row.to_string()).is_some(),
            "valid source-owned record: {row}"
        );
    }
    std::fs::write(
        path,
        rows.iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )
    .unwrap();
}

fn read_only_client(dir: &std::path::Path, activations: Arc<AtomicUsize>) -> TestClient {
    let store: Arc<dyn SessionStore> = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));
    let lifecycle = crate::lifecycle::protocol_lifecycle(make_agent_for_tests(vec![]), Some(store));
    let create: CreateSession = Arc::new(move |_| {
        activations.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("saved history must not initialize a provider".into()) })
    });
    TestClient::start_with(create, Some(lifecycle))
}

fn source_entry_count(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        // A pooled index keeps its WAL and shared-memory sidecar open.
        // Count every other entry, including unexpected rollout artifacts.
        .filter(|name| {
            !matches!(
                name.to_str(),
                Some(
                    "threads-index.sqlite3"
                        | "threads-index.sqlite3.lock"
                        | "threads-index.sqlite3-wal"
                        | "threads-index.sqlite3-shm"
                )
            )
        })
        .count()
}

async fn read(client: &mut TestClient, id: u64, method: &str, params: Value) -> Value {
    client
        .send(json!({"id":id,"method":method,"params":params}))
        .await;
    client.response_for(id).await.0
}

fn assert_complete_history(result: &Value, source: &Value) {
    let history = result["history"].as_array().expect("full message array");
    for (key, expected) in source["expected"].as_object().unwrap() {
        if key == "messageIds" {
            assert_eq!(
                json!(history
                    .iter()
                    .map(|message| &message["uuid"])
                    .collect::<Vec<_>>()),
                *expected
            );
        } else {
            assert_eq!(result[key], *expected, "saved history field {key}");
        }
    }
    let rows = source["items"].as_array().unwrap();
    for uuid in ["display-one", "user-one", "assistant-one"] {
        assert_eq!(
            history
                .iter()
                .find(|message| message["uuid"] == uuid)
                .unwrap(),
            &rows
                .iter()
                .find(|row| row["message"]["uuid"] == uuid)
                .unwrap()["message"],
            "complete original message {uuid}",
        );
    }
    let result = history
        .iter()
        .find(|message| message["uuid"] == "result-one")
        .unwrap();
    assert_eq!(
        result["output"],
        json!({"exit_code":130,"stdout":"Stopped","fixture":"structured"})
    );
    assert_eq!(result["nativeToolOutput"], json!({"fixture":"native"}));
    assert_eq!(result["extraUserBlocks"][0]["filename"], "tool.pdf");
}

#[tokio::test]
async fn full_saved_history_facade_preserves_content_and_never_activates_archived_parent() {
    let dir = tempfile::tempdir().unwrap();
    let source = fixture();
    let rows = source["items"].as_array().unwrap();
    let archived = dir.path().join("archived");
    let parent = archived.join("1700000000000-history.jsonl");
    let child_dir = parent.with_extension("").join("subagents");
    let child = child_dir.join("agent-reviewer.jsonl");
    write_rows(&parent, rows);
    let mut child_rows = rows.clone();
    child_rows.push(json!({"kind":"event","event":"tools_surfaced","payload":{"names":["Read"]}}));
    write_rows(&child, &child_rows);
    let meta = json!({"agentType":"reviewer","model":"fixture-model","permissionMode":"default","effort":"high","createdAt":1700000000000_i64});
    let sidecar = child_dir.join("agent-reviewer.meta.json");
    std::fs::write(&sidecar, meta.to_string()).unwrap();
    let before: Vec<_> = [&parent, &child, &sidecar]
        .into_iter()
        .map(|path| std::fs::read(path).unwrap())
        .collect();
    let activations = Arc::new(AtomicUsize::new(0));
    let mut client = read_only_client(dir.path(), activations.clone());
    client.initialize().await;

    let main = read(
        &mut client,
        10,
        "engine/readThreadHistory",
        json!({"threadId":"history"}),
    )
    .await;
    assert_complete_history(&main["result"], &source);
    assert_eq!(main["result"]["threadId"], "history");
    let child_reply = read(
        &mut client,
        11,
        "engine/readSubagentHistory",
        json!({"threadId":"history","agentId":"reviewer"}),
    )
    .await;
    assert_complete_history(&child_reply["result"], &source);
    assert_eq!(child_reply["result"]["threadId"], "history");
    assert_eq!(child_reply["result"]["agentId"], "reviewer");
    assert_eq!(child_reply["result"]["meta"], meta);
    assert_eq!(child_reply["result"]["surfacedTools"], json!(["Read"]));
    let missing_child = read(
        &mut client,
        12,
        "engine/readSubagentHistory",
        json!({"threadId":"history","agentId":"missing"}),
    )
    .await;
    assert_eq!(missing_child["result"]["history"], json!([]));
    assert_eq!(missing_child["result"]["meta"], Value::Null);
    assert_eq!(missing_child["result"]["surfacedTools"], json!([]));
    assert_eq!(missing_child["result"]["agentNotifications"], json!([]));
    assert_eq!(activations.load(Ordering::SeqCst), 0);
    assert_eq!(
        [&parent, &child, &sidecar]
            .into_iter()
            .map(|path| std::fs::read(path).unwrap())
            .collect::<Vec<_>>(),
        before
    );
    assert_eq!(source_entry_count(dir.path()), 1);
    assert_eq!(std::fs::read_dir(&archived).unwrap().count(), 2);
    assert_eq!(std::fs::read_dir(&child_dir).unwrap().count(), 2);
    client.close().await;
}

#[tokio::test]
async fn full_saved_history_facade_validates_ids_and_preserves_large_single_messages() {
    let dir = tempfile::tempdir().unwrap();
    let mut source = fixture();
    let long = "完整记录🦀".repeat(70000);
    source["items"][4]["message"]["content"][0]["text"] = json!(long);
    let path = dir.path().join("1700000000000-history.jsonl");
    write_rows(&path, source["items"].as_array().unwrap());
    let activations = Arc::new(AtomicUsize::new(0));
    let mut client = read_only_client(dir.path(), activations.clone());
    client.initialize().await;
    let reply = read(
        &mut client,
        10,
        "engine/readThreadHistory",
        json!({"threadId":"history"}),
    )
    .await;
    assert_complete_history(&reply["result"], &source);
    for (index, method, params) in [
        (11, "engine/readThreadHistory", json!({"threadId":""})),
        (
            12,
            "engine/readThreadHistory",
            json!({"threadId":"history","itemsView":"bogus"}),
        ),
        (
            13,
            "engine/readSubagentHistory",
            json!({"threadId":"history","agentId":" "}),
        ),
        (
            14,
            "engine/readSubagentHistory",
            json!({"threadId":"history"}),
        ),
    ] {
        assert_eq!(
            read(&mut client, index, method, params).await["error"]["code"],
            wire::INVALID_PARAMS
        );
    }
    for (index, method, params) in [
        (
            15,
            "engine/readThreadHistory",
            json!({"threadId":"missing"}),
        ),
        (
            16,
            "engine/readSubagentHistory",
            json!({"threadId":"missing","agentId":"reviewer"}),
        ),
    ] {
        assert_eq!(
            read(&mut client, index, method, params).await["error"]["code"],
            wire::UNKNOWN_SESSION
        );
    }
    assert_eq!(activations.load(Ordering::SeqCst), 0);
    assert_eq!(source_entry_count(dir.path()), 1);
    client.close().await;
}

#[tokio::test]
async fn paged_history_pages_by_turn_and_refuses_unknown_cursors() {
    let dir = tempfile::tempdir().unwrap();
    let source = fixture();
    let rows = source["items"].as_array().unwrap();
    let parent = dir.path().join("1700000000000-history.jsonl");
    write_rows(&parent, rows);
    let mut client = read_only_client(dir.path(), Arc::new(AtomicUsize::new(0)));
    client.initialize().await;

    let first = read(
        &mut client,
        20,
        "engine/readThreadHistory",
        json!({"threadId":"history","limit":1}),
    )
    .await;
    let page = &first["result"]["page"];
    assert_eq!(page["order"], "newest_first");
    assert_eq!(page["hasMore"], true);
    let newest = first["result"]["history"].as_array().unwrap();
    assert!(!newest.is_empty(), "the newest turn carries its rows");
    let cursor = page["nextCursor"].as_str().unwrap().to_string();

    let second = read(
        &mut client,
        21,
        "engine/readThreadHistory",
        json!({"threadId":"history","limit":1,"cursor":cursor}),
    )
    .await;
    let older = second["result"]["history"].as_array().unwrap();
    assert!(
        !older.is_empty(),
        "the cursor page carries the previous turn"
    );
    let newest_uuids: Vec<_> = newest.iter().map(|row| row["uuid"].clone()).collect();
    let older_uuids: Vec<_> = older.iter().map(|row| row["uuid"].clone()).collect();
    assert!(
        older_uuids.iter().all(|uuid| !newest_uuids.contains(uuid)),
        "pages do not overlap"
    );

    let whole = read(
        &mut client,
        22,
        "engine/readThreadHistory",
        json!({"threadId":"history"}),
    )
    .await;
    let all = whole["result"]["history"].as_array().unwrap().len();
    assert!(
        all > newest.len() + older.len(),
        "the unpaged read still carries the turns the two pages left out"
    );

    let unknown = read(
        &mut client,
        23,
        "engine/readThreadHistory",
        json!({"threadId":"history","cursor":"no-such-turn"}),
    )
    .await;
    assert_eq!(unknown["error"]["code"], wire::INVALID_PARAMS);
    let bad_view = read(
        &mut client,
        24,
        "engine/readThreadHistory",
        json!({"threadId":"history","itemsView":"bogus"}),
    )
    .await;
    assert_eq!(bad_view["error"]["code"], wire::INVALID_PARAMS);

    let summary = read(
        &mut client,
        25,
        "engine/readThreadHistory",
        json!({"threadId":"history","itemsView":"summary"}),
    )
    .await;
    let summary_rows = summary["result"]["history"].as_array().unwrap();
    let whole_rows = whole["result"]["history"].as_array().unwrap();
    assert!(
        summary_rows.len() < whole_rows.len(),
        "summary keeps only the first user and last assistant row per turn"
    );
    assert!(
        summary_rows
            .iter()
            .all(|row| row["type"] == "user" || row["type"] == "assistant"),
        "summary rows are messages only"
    );
    assert_eq!(
        summary["result"]["presentationRecords"][0]["uuid"],
        "display-one"
    );
    assert_eq!(
        summary["result"]["presentationRecords"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let empty = read(
        &mut client,
        26,
        "engine/readThreadHistory",
        json!({"threadId":"history","itemsView":"notLoaded"}),
    )
    .await;
    assert_eq!(empty["result"]["history"], json!([]));
    assert!(
        empty["result"]["page"]["nextCursor"].is_string()
            || empty["result"]["page"]["hasMore"] == false
    );
}

#[tokio::test]
async fn history_rows_carry_source_paths_instead_of_bytes_when_the_file_survives() {
    let dir = tempfile::tempdir().unwrap();
    let source = fixture();
    let mut rows = source["items"].as_array().unwrap().clone();
    let image = dir.path().join("shot.png");
    std::fs::write(&image, b"hello").unwrap();
    let gone = dir.path().join("gone.png");
    for row in rows.iter_mut() {
        if row["kind"] != "message" {
            continue;
        }
        for block in row["message"]["content"]
            .as_array_mut()
            .into_iter()
            .flatten()
        {
            if block["type"] == "image" {
                block
                    .as_object_mut()
                    .unwrap()
                    .insert("sourcePath".into(), json!(image.to_string_lossy()));
            }
        }
    }
    // A second image row whose source file never existed keeps its bytes.
    rows.push(json!({"kind":"message","message":{"type":"user","uuid":"user-gone","content":[{"type":"text","text":"lost"},{"type":"image","mimeType":"image/png","base64":"aGVsbG8=","sourcePath":gone.to_string_lossy()}]}}));
    let parent = dir.path().join("1700000000000-history.jsonl");
    write_rows(&parent, &rows);
    let mut client = read_only_client(dir.path(), Arc::new(AtomicUsize::new(0)));
    client.initialize().await;

    let reply = read(
        &mut client,
        30,
        "engine/readThreadHistory",
        json!({"threadId":"history"}),
    )
    .await;
    let history = reply["result"]["history"].as_array().unwrap();
    let kept = history
        .iter()
        .find(|row| row["uuid"] == "user-one")
        .unwrap();
    let kept_image = kept["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["type"] == "image")
        .unwrap();
    assert_eq!(kept_image["path"], json!(image.to_string_lossy()));
    assert!(
        kept_image["base64"].is_null(),
        "the bytes stay off the wire"
    );
    let lost = history
        .iter()
        .find(|row| row["uuid"] == "user-gone")
        .unwrap();
    let lost_image = lost["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["type"] == "image")
        .unwrap();
    assert_eq!(
        lost_image["base64"],
        json!("aGVsbG8="),
        "a missing file keeps the inline copy"
    );
    assert!(lost_image["path"].is_null());
}

#[tokio::test]
async fn stable_item_anchors_restore_older_items_without_a_storage_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let source = fixture();
    write_rows(
        &dir.path().join("1700000000000-history.jsonl"),
        source["items"].as_array().unwrap(),
    );
    let activations = Arc::new(AtomicUsize::new(0));
    let mut client = read_only_client(dir.path(), activations.clone());
    client.initialize().await;
    let before = read(&mut client, 940, "engine/readThreadItems", json!({"threadId":"history","turnId":"one","beforeItemId":"result-one","limit":1,"sortDirection":"desc"})).await;
    assert!(before.get("error").is_none(), "{before}");
    assert_eq!(before["result"]["supportsItemAnchors"], true);
    assert_eq!(before["result"]["history"][0]["uuid"], "assistant-one");
    assert!(before["result"]["page"]["hasMore"].as_bool().unwrap());
    let cursor = before["result"]["page"]["nextCursor"].clone();
    let previous = read(&mut client, 941, "engine/readThreadItems", json!({"threadId":"history","turnId":"one","cursor":cursor,"limit":1,"sortDirection":"desc"})).await;
    assert_eq!(previous["result"]["history"][0]["uuid"], "user-one");
    for (id, extra) in [
        (942, json!({"beforeItemId":"missing"})),
        (943, json!({"beforeItemId":"user-three"})),
        (
            944,
            json!({"beforeItemId":"result-one","cursor":"user-one"}),
        ),
        (
            945,
            json!({"beforeItemId":"result-one","sortDirection":"asc"}),
        ),
        (946, json!({"beforeItemId":""})),
    ] {
        let mut params = json!({"threadId":"history","turnId":"one","limit":1});
        params
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let reply = read(&mut client, id, "engine/readThreadItems", params).await;
        assert_eq!(reply["error"]["code"], wire::INVALID_PARAMS, "{reply}");
    }
    assert_eq!(activations.load(Ordering::SeqCst), 0);
    client.close().await;
}

#[tokio::test]
async fn saved_file_change_facade_reads_complete_metadata_without_activation() {
    let dir = tempfile::tempdir().unwrap();
    let mut rows = fixture()["items"].as_array().unwrap().clone();
    rows.push(json!({"kind":"event","event":"file_change","turnId":"one","payload":{"path":"/tmp/a","kind":"modify","added":3,"removed":1,"turnDiff":"complete diff"}}));
    rows.push(json!({"kind":"event","event":"file_change","turnId":"three","payload":{"path":"/tmp/b","kind":"create","added":null,"removed":null,"turnDiff":null}}));
    write_rows(&dir.path().join("1700000000000-history.jsonl"), &rows);
    let activations = Arc::new(AtomicUsize::new(0));
    let mut client = read_only_client(dir.path(), activations.clone());
    client.initialize().await;
    let result = read(
        &mut client,
        950,
        "engine/readThreadFileChanges",
        json!({"threadId":"history"}),
    )
    .await;
    assert!(result.get("error").is_none(), "{result}");
    assert_eq!(result["result"]["threadId"], "history");
    assert_eq!(result["result"]["fileChanges"].as_array().unwrap().len(), 2);
    assert_eq!(
        result["result"]["fileChanges"][0]["files"][0]["turnDiff"],
        "complete diff"
    );
    assert!(result["result"].get("history").is_none());
    for (id, thread) in [(951, ""), (952, "unknown")] {
        let reply = read(
            &mut client,
            id,
            "engine/readThreadFileChanges",
            json!({"threadId":thread}),
        )
        .await;
        assert_eq!(
            reply["error"]["code"],
            if thread.is_empty() {
                wire::INVALID_PARAMS
            } else {
                wire::UNKNOWN_SESSION
            },
            "{reply}"
        );
    }
    assert_eq!(activations.load(Ordering::SeqCst), 0);
    client.close().await;
}
