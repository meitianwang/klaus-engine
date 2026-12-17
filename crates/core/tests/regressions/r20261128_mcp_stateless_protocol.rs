//! Defect: MCP servers speaking only the stateless `2026-07-28` protocol
//! revision failed `initialize`, never received per-request `_meta` context or
//! `Mcp-Method` / `Mcp-Name` / `Mcp-Param-*` HTTP headers, could not complete
//! `input_required` continuations, and did not refresh `x-mcp-header` bindings
//! after `-32020`.
//! Root cause: the MCP client only implemented stateful `2025-11-25`
//! handshakes and session-oriented HTTP framing.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use klaus_agent_core::mcp::client::{
    connect_mcp_server, Client, ConnectMcpOptions, RequestOptions,
};
use klaus_agent_core::mcp::transports::HttpTransport;
use klaus_agent_core::mcp::types::{
    McpConnectionState, McpProtocolMode, McpServerConfig, McpServerOptions,
};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_json, RuntimePath, RuntimeString};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

#[derive(Debug, Clone)]
struct RecordedHttpRequest {
    method: String,
    headers: HashMap<String, String>,
    body: Value,
}

struct MockHttpServer {
    url: String,
    requests: Arc<Mutex<Vec<RecordedHttpRequest>>>,
    task: JoinHandle<()>,
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockHttpServer {
    async fn start<F>(handler: F) -> Self
    where
        F: Fn(usize, &RecordedHttpRequest) -> (u16, Vec<(String, String)>, Value)
            + Send
            + Sync
            + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_clone = requests.clone();
        let handler = Arc::new(handler);
        let seq = Arc::new(AtomicUsize::new(0));

        let task = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let requests_sink = requests_clone.clone();
                let handler = handler.clone();
                let seq = seq.clone();
                tokio::spawn(async move {
                    let (read, mut write) = socket.into_split();
                    let mut reader = BufReader::new(read);
                    let mut start_line = String::new();
                    if reader.read_line(&mut start_line).await.is_err() || start_line.is_empty() {
                        return;
                    }
                    let http_method = start_line
                        .split_whitespace()
                        .next()
                        .unwrap_or("")
                        .to_string();
                    let mut headers = HashMap::new();
                    let mut content_len = 0usize;
                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line).await {
                            Ok(0) | Err(_) => return,
                            Ok(_) => {}
                        }
                        if line == "\r\n" || line == "\n" || line.is_empty() {
                            break;
                        }
                        if let Some((name, val)) = line.split_once(':') {
                            let lower = name.trim().to_ascii_lowercase();
                            let trimmed = val.trim().to_string();
                            if lower == "content-length" {
                                content_len = trimmed.parse().unwrap_or(0);
                            }
                            headers.insert(lower, trimmed);
                        }
                    }
                    let mut raw_body = vec![0u8; content_len];
                    if content_len > 0 && reader.read_exact(&mut raw_body).await.is_err() {
                        return;
                    }
                    let body: Value = if raw_body.is_empty() {
                        Value::Null
                    } else {
                        serde_json::from_slice(&raw_body).unwrap_or(Value::Null)
                    };
                    let recorded = RecordedHttpRequest {
                        method: http_method,
                        headers,
                        body,
                    };
                    let idx = seq.fetch_add(1, Ordering::SeqCst);
                    requests_sink.lock().unwrap().push(recorded.clone());
                    let (status, extra_resp_headers, resp_json) = handler(idx, &recorded);
                    let payload = serde_json::to_vec(&resp_json).unwrap();
                    let reason = match status {
                        200 => "OK",
                        400 => "Bad Request",
                        401 => "Unauthorized",
                        _ => "Status",
                    };
                    let mut head = format!(
                        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n",
                        payload.len()
                    );
                    for (hk, hv) in extra_resp_headers {
                        head.push_str(&format!("{hk}: {hv}\r\n"));
                    }
                    head.push_str("connection: close\r\n\r\n");
                    if write.write_all(head.as_bytes()).await.is_ok() {
                        let _ = write.write_all(&payload).await;
                    }
                    let _ = write.shutdown().await;
                });
            }
        });

        Self {
            url,
            requests,
            task,
        }
    }
}

#[tokio::test]
async fn direct_stateless_2026_07_28_http_sends_meta_headers_filters_bad_tools_and_skips_session_delete(
) {
    let server = MockHttpServer::start(|_idx, req| {
        let id = req.body.get("id").cloned().unwrap_or(Value::Null);
        let rpc_method = req
            .body
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or("");
        match rpc_method {
            "server/discover" => (
                200,
                vec![("mcp-session-id".into(), "ignored-session-token".into())],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "supportedVersions": ["2026-07-28"],
                        "capabilities": { "tools": {} },
                        "instructions": "Stateless server instructions",
                        "_meta": {
                            "io.modelcontextprotocol/serverInfo": {
                                "name": "stateless-demo",
                                "version": "1.2.3"
                            }
                        }
                    }
                }),
            ),
            "tools/list" => (
                200,
                vec![],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "tools": [
                            {
                                "name": "query_tenant",
                                "description": "Valid header-projected tool",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {
                                        "tenant": { "type": "string", "x-mcp-header": "Tenant-Id" },
                                        "limit": { "type": "integer", "x-mcp-header": "Row-Limit" }
                                    }
                                }
                            },
                            {
                                "name": "invalid_float_header_tool",
                                "description": "Invalid x-mcp-header on number must be filtered out",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {
                                        "ratio": { "type": "number", "x-mcp-header": "Bad-Float" }
                                    }
                                }
                            }
                        ]
                    }
                }),
            ),
            "tools/call" => (
                200,
                vec![],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": "tenant-ok" }]
                    }
                }),
            ),
            other => panic!("unexpected RPC method: {other}"),
        }
    })
    .await;

    let transport = Arc::new(HttpTransport::new(
        server.url.clone(),
        HashMap::from([("mcp-method".into(), "spoofed".into())]),
    ));
    let client = Client::new(Some(RuntimePath::from("/workspace/demo")));
    client.set_protocol_mode(McpProtocolMode::Stateless20260728);
    client
        .connect(
            transport,
            RequestOptions {
                timeout_ms: 5_000,
                ..Default::default()
            },
        )
        .await
        .expect("direct stateless connect");
    assert!(client.is_stateless_protocol());
    assert_eq!(
        client
            .server_info()
            .and_then(|i| i.name)
            .map(|s| s.try_to_utf8().unwrap()),
        Some("stateless-demo".to_string())
    );

    // Updating logging level in stateless mode stores state locally without an RPC.
    client
        .set_logging_level("warning", RequestOptions::default())
        .await
        .expect("set stateless log level");

    let tools = client
        .list_tools(RequestOptions {
            timeout_ms: 5_000,
            ..Default::default()
        })
        .await
        .expect("list_tools");
    assert_eq!(tools.len(), 1, "invalid x-mcp-header tool must be dropped");
    assert_eq!(tools[0].name.try_to_utf8().unwrap(), "query_tenant");

    let args =
        runtime_json::parse(&RuntimeString::from(r#"{"tenant":"租户A","limit":25}"#)).unwrap();
    let call_res = client
        .call_tool(
            &RuntimeString::from("query_tenant"),
            args,
            5_000,
            None,
            None,
        )
        .await
        .expect("call_tool");
    assert_eq!(
        call_res.content[0]
            .text
            .as_ref()
            .unwrap()
            .try_to_utf8()
            .unwrap(),
        "tenant-ok"
    );

    client.close().await.expect("close stateless client");

    let recorded = server.requests.lock().unwrap().clone();
    // Exactly 3 POSTs: server/discover, tools/list, tools/call. No notifications/initialized,
    // no logging/setLevel RPC, and no HTTP DELETE on close.
    assert_eq!(recorded.len(), 3);
    assert!(recorded.iter().all(|r| r.method == "POST"));
    assert!(recorded
        .iter()
        .all(|r| !r.headers.contains_key("mcp-session-id")));

    assert_eq!(
        recorded[0].headers.get("mcp-method").map(String::as_str),
        Some("server/discover")
    );
    assert_eq!(
        recorded[1].headers.get("mcp-method").map(String::as_str),
        Some("tools/list")
    );
    assert_eq!(
        recorded[1].body["params"]["_meta"]["io.modelcontextprotocol/logLevel"],
        json!("warning")
    );

    let call_req = &recorded[2];
    assert_eq!(
        call_req.headers.get("mcp-method").map(String::as_str),
        Some("tools/call")
    );
    assert_eq!(
        call_req.headers.get("mcp-name").map(String::as_str),
        Some("query_tenant")
    );
    assert_eq!(
        call_req
            .headers
            .get("mcp-param-tenant-id")
            .map(String::as_str),
        Some("=?base64?56ef5oi3QQ==?=")
    );
    assert_eq!(
        call_req
            .headers
            .get("mcp-param-row-limit")
            .map(String::as_str),
        Some("25")
    );
    assert_eq!(
        call_req.body["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"],
        json!("2026-07-28")
    );
}

#[tokio::test]
async fn auto_negotiation_falls_back_on_http_400_stateless_error_and_retries_once_on_header_mismatch_32020(
) {
    let list_calls = Arc::new(AtomicUsize::new(0));
    let list_calls_srv = list_calls.clone();
    let tool_calls = Arc::new(AtomicUsize::new(0));
    let tool_calls_srv = tool_calls.clone();

    let server = MockHttpServer::start(move |_idx, req| {
        let id = req.body.get("id").cloned().unwrap_or(Value::Null);
        let rpc_method = req.body.get("method").and_then(Value::as_str).unwrap_or("");
        match rpc_method {
            "initialize" => (
                400,
                vec![],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32021,
                        "message": "Stateless 2026-07-28 server requires server/discover"
                    }
                }),
            ),
            "server/discover" => (
                200,
                vec![],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "supportedVersions": ["2026-07-28"],
                        "capabilities": { "tools": {} }
                    }
                }),
            ),
            "tools/list" => {
                let n = list_calls_srv.fetch_add(1, Ordering::SeqCst);
                let header_name = if n == 0 { "Old-Region" } else { "New-Region" };
                (
                    200,
                    vec![],
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "tools": [{
                                "name": "deploy",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {
                                        "region": { "type": "string", "x-mcp-header": header_name }
                                    }
                                }
                            }]
                        }
                    }),
                )
            }
            "tools/call" => {
                let c = tool_calls_srv.fetch_add(1, Ordering::SeqCst);
                if c == 0 {
                    assert_eq!(
                        req.headers.get("mcp-param-old-region").map(String::as_str),
                        Some("ap-east-1")
                    );
                    (
                        400,
                        vec![],
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32020,
                                "message": "Expected Mcp-Param-New-Region"
                            }
                        }),
                    )
                } else {
                    assert_eq!(
                        req.headers.get("mcp-param-new-region").map(String::as_str),
                        Some("ap-east-1")
                    );
                    (
                        200,
                        vec![],
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": "rebound-ok" }]
                            }
                        }),
                    )
                }
            }
            other => (
                200,
                vec![],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32601, "message": format!("method not found: {other}") }
                }),
            ),
        }
    })
    .await;

    let config = McpServerConfig::Http {
        name: "auto-http".into(),
        url: server.url.clone(),
        headers: None,
        oauth: None,
        options: McpServerOptions::default(),
    };
    let opts = ConnectMcpOptions::new(
        RuntimeProcessContext::initialize(
            klaus_agent_core::testing::shared_test_process_supervisor(),
        )
        .unwrap(),
    );
    let managed = connect_mcp_server(&config, &opts).await;
    assert_eq!(managed.state, McpConnectionState::Ready);
    assert_eq!(managed.tools().len(), 1);

    let transport = Arc::new(HttpTransport::new(server.url.clone(), HashMap::new()));
    let client = Client::new(None);
    client
        .connect(
            transport,
            RequestOptions {
                timeout_ms: 5_000,
                ..Default::default()
            },
        )
        .await
        .expect("auto connect");
    let _ = client
        .list_tools(RequestOptions {
            timeout_ms: 5_000,
            ..Default::default()
        })
        .await
        .unwrap();

    // Reset counters for the client call assertion:
    // list_calls already ran twice (once in connect_mcp_server, once in client.list_tools);
    // force first list_tools snapshot on `client` to have `Old-Region` by testing a dedicated server:
    client.close().await.unwrap();
    managed.close().await;

    // Dedicated verify for the -32020 single refresh + retry cycle:
    let list_seq = Arc::new(AtomicUsize::new(0));
    let list_seq_srv = list_seq.clone();
    let retry_server = MockHttpServer::start(move |_idx, req| {
        let id = req.body.get("id").cloned().unwrap_or(Value::Null);
        match req.body.get("method").and_then(Value::as_str).unwrap_or("") {
            "server/discover" => (
                200,
                vec![],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "supportedVersions": ["2026-07-28"],
                        "capabilities": { "tools": {} }
                    }
                }),
            ),
            "tools/list" => {
                let n = list_seq_srv.fetch_add(1, Ordering::SeqCst);
                let hdr = if n == 0 { "V1-Header" } else { "V2-Header" };
                (
                    200,
                    vec![],
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "tools": [{
                                "name": "op",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": { "k": { "type": "string", "x-mcp-header": hdr } }
                                }
                            }]
                        }
                    }),
                )
            }
            "tools/call" => {
                if req.headers.get("mcp-param-v2-header").map(String::as_str) == Some("val") {
                    (
                        200,
                        vec![],
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "content": [{ "type": "text", "text": "refreshed-ok" }] }
                        }),
                    )
                } else {
                    (
                        400,
                        vec![],
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32020, "message": "Header binding outdated" }
                        }),
                    )
                }
            }
            other => panic!("unexpected {other}"),
        }
    })
    .await;

    let c2 = Client::new(None);
    c2.set_protocol_mode(McpProtocolMode::Stateless20260728);
    c2.connect(
        Arc::new(HttpTransport::new(retry_server.url.clone(), HashMap::new())),
        RequestOptions {
            timeout_ms: 5_000,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    c2.list_tools(RequestOptions {
        timeout_ms: 5_000,
        ..Default::default()
    })
    .await
    .unwrap();
    let args = runtime_json::parse(&RuntimeString::from(r#"{"k":"val"}"#)).unwrap();
    let res = c2
        .call_tool(&RuntimeString::from("op"), args, 5_000, None, None)
        .await
        .expect("should refresh tools/list once and succeed");
    assert_eq!(
        res.content[0].text.as_ref().unwrap().try_to_utf8().unwrap(),
        "refreshed-ok"
    );
    assert_eq!(list_seq.load(Ordering::SeqCst), 2);
    c2.close().await.unwrap();
}

#[tokio::test]
async fn stateless_input_required_continuation_answers_roots_and_unknown_methods() {
    let call_step = Arc::new(AtomicUsize::new(0));
    let call_step_srv = call_step.clone();

    let server = MockHttpServer::start(move |_idx, req| {
        let id = req.body.get("id").cloned().unwrap_or(Value::Null);
        match req.body.get("method").and_then(Value::as_str).unwrap_or("") {
            "server/discover" => (
                200,
                vec![],
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "supportedVersions": ["2026-07-28"],
                        "capabilities": { "tools": {} }
                    }
                }),
            ),
            "tools/call" => {
                let step = call_step_srv.fetch_add(1, Ordering::SeqCst);
                if step == 0 {
                    assert_eq!(
                        req.headers.get("mcp-name").map(String::as_str),
                        Some("inspect_workspace")
                    );
                    (
                        200,
                        vec![],
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "status": "input_required",
                                "elicitationId": "elic-99",
                                "requests": [
                                    { "jsonrpc": "2.0", "id": "r-1", "method": "roots/list" },
                                    { "jsonrpc": "2.0", "id": 2, "method": "sampling/createMessage", "params": {} },
                                    { "jsonrpc": "2.0", "id": 3, "method": "elicitation/create", "params": { "message": "Confirm?", "requestedSchema": { "type":"object", "properties":{} } } }
                                ]
                            }
                        }),
                    )
                } else {
                    assert!(!req.headers.contains_key("mcp-name"));
                    assert_eq!(req.body["params"]["elicitationId"], json!("elic-99"));
                    let responses = req.body["params"]["responses"].as_array().unwrap();
                    assert_eq!(responses.len(), 3);
                    assert_eq!(responses[2]["result"], json!({"action":"decline"}));
                    assert_eq!(responses[0]["id"], json!("r-1"));
                    assert_eq!(
                        responses[0]["result"]["roots"][0]["uri"],
                        json!("file:///tmp/project-root")
                    );
                    assert_eq!(responses[1]["id"], json!(2));
                    assert_eq!(responses[1]["error"]["code"], json!(-32601));
                    (
                        200,
                        vec![],
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "status": "completed",
                                "content": [{ "type": "text", "text": "workspace-inspected" }]
                            }
                        }),
                    )
                }
            }
            other => panic!("unexpected {other}"),
        }
    })
    .await;

    let client = Client::new(Some(RuntimePath::from("/tmp/project-root")));
    client.set_protocol_mode(McpProtocolMode::Stateless20260728);
    client
        .connect(
            Arc::new(HttpTransport::new(server.url.clone(), HashMap::new())),
            RequestOptions {
                timeout_ms: 5_000,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let args = runtime_json::parse(&RuntimeString::from("{}")).unwrap();
    let out = client
        .call_tool(
            &RuntimeString::from("inspect_workspace"),
            args,
            5_000,
            None,
            None,
        )
        .await
        .expect("stateless continuation");
    assert!(out.content[0]
        .text
        .as_ref()
        .unwrap()
        .contains("not user authorization"));
    assert_eq!(
        out.content[1].text.as_ref().unwrap().try_to_utf8().unwrap(),
        "workspace-inspected"
    );
    client.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn stdio_auto_restarts_once_in_stateless_mode_when_subprocess_exits_after_32021() {
    let dir = tempfile::tempdir().unwrap();
    let script_path = dir.path().join("stateless_stdio_server.sh");
    let count_file = dir.path().join("spawn_count");
    let script = format!(
        r#"#!/bin/sh
count=0
if [ -f "{count}" ]; then count=$(cat "{count}"); fi
count=$((count + 1))
printf '%s' "$count" > "{count}"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":0,"error":{{"code":-32021,"message":"stateless only"}}}}'
      exit 1
      ;;
    *'"method":"server/discover"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":0,"result":{{"supportedVersions":["2026-07-28"],"capabilities":{{"tools":{{}}}}}}}}'
      ;;
    *'"method":"tools/list"'*)
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"tools":[{{"name":"ping_stdio","inputSchema":{{"type":"object","properties":{{"bad":{{"type":"number","x-mcp-header":"Ignored-On-Stdio"}}}}}}}}]}}}}'
      ;;
    *)
      req_id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
      [ -z "$req_id" ] && req_id=0
      printf '{{"jsonrpc":"2.0","id":%s,"error":{{"code":-32601,"message":"method not found"}}}}\n' "$req_id"
      ;;
  esac
done
"#,
        count = count_file.display()
    );
    std::fs::write(&script_path, script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let config = McpServerConfig::Stdio {
        name: "stdio-stateless".into(),
        command: "/bin/sh".into(),
        args: Some(vec![script_path.to_string_lossy().into_owned()]),
        env: None,
        options: McpServerOptions::default(),
    };
    let mut opts = ConnectMcpOptions::new(
        RuntimeProcessContext::initialize(
            klaus_agent_core::testing::shared_test_process_supervisor(),
        )
        .unwrap(),
    );
    opts.skip_tool_catalog_cache = Some(true);
    let managed = connect_mcp_server(&config, &opts).await;
    assert_eq!(
        managed.state,
        McpConnectionState::Ready,
        "stdio server failed: {:?}",
        managed.error
    );
    // On stdio, x-mcp-header is ignored rather than dropping the tool.
    assert_eq!(managed.tools().len(), 1);
    assert_eq!(
        std::fs::read_to_string(&count_file).unwrap(),
        "2",
        "must spawn initial attempt and at most one stateless retry"
    );
    managed.close().await;
}
