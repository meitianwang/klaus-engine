//! Defect 1: Cancelling a turn while `exec_command` or resumable `bash` waited in its
//! initial observation window left an orphaned live OS process or unreturned session.
//! Defect 2: OpenAI-compatible Chat SSE failed fast on status-less `upstream_error:
//! upstream SSE stream failed` disconnects and treated empty `finish_reason: "stop"`
//! with `native_finish_reason: "MALFORMED_RESPONSE"` as a completed empty reply.

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::provider::openai::{OpenAIProvider, OpenAIProviderOptions, OpenAiApi};
use klaus_agent_core::provider::retry::RetryOptions;
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::RuntimeString;
use klaus_agent_core::schemas::message::Usage;
use klaus_agent_core::tools::builtins::bash::create_bash_tool;
use klaus_agent_core::tools::builtins::interactive_shell::create_exec_command_tool;
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::TerminalReason;
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn spawn_sse_sequence_server(
    bodies: Vec<String>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let server_hits = Arc::clone(&hits);
    let handle = tokio::spawn(async move {
        for body in bodies {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            server_hits.fetch_add(1, Ordering::SeqCst);
            let mut request_bytes = Vec::new();
            loop {
                let mut chunk = [0_u8; 4096];
                let read = socket.read(&mut chunk).await.unwrap_or(0);
                if read == 0 {
                    break;
                }
                request_bytes.extend_from_slice(&chunk[..read]);
                if let Some(end) = request_bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request_bytes[..end]);
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    if request_bytes.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });
    (base_url, hits, handle)
}

#[tokio::test]
async fn agent_turn_retries_openai_chat_upstream_sse_disconnect_and_empty_malformed_stop() {
    let bodies = vec![
        "data: {\"error\":{\"type\":\"upstream_error\",\"message\":\"upstream_error: upstream SSE stream failed\"}}\n\n".to_string(),
        concat!(
            "data: {\"id\":\"chatcmpl-malformed\",\"model\":\"fixture-chat\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"checking\",\"content\":\"   \\n\"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"chatcmpl-malformed\",\"model\":\"fixture-chat\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\",\"native_finish_reason\":\"MALFORMED_RESPONSE\"}]}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string(),
        concat!(
            "data: {\"id\":\"chatcmpl-ok\",\"model\":\"fixture-chat\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Recovered after transient faults\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string(),
    ];
    let (base_url, hits, server) = spawn_sse_sequence_server(bodies).await;

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process);
    options.provider = Arc::new(OpenAIProvider::new(OpenAIProviderOptions {
        base_url: Some(base_url),
        api_key: Some("fixture-key".into()),
        default_model: Some("fixture-chat".into()),
        api: Some(OpenAiApi::Chat),
        retry: Some(RetryOptions {
            max_attempts: Some(3),
            base_delay_ms: Some(1),
            jitter: Some(0.0),
            congestion_hold_ms: Some(0),
            unbounded_network_retries: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    }));
    options
        .config
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .extend(
            json!({
                "model": "fixture-chat",
                "prewarm": false,
                "autoMemory": false,
                "agentMemory": false,
                "idleMicrocompact": false,
                "earlyMicrocompact": false,
                "speculativeCompaction": false,
                "loopDetection": false,
                "goal": false
            })
            .as_object()
            .unwrap()
            .clone(),
        );

    let dir = std::env::temp_dir().join(format!("klaus-retry-reg-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let dir_str = dir.to_string_lossy().into_owned();
    let session = Agent::new(options).start_session(StartSessionOptions {
        cwd: Some(dir_str.clone().into()),
        user_config_dir: Some(dir_str.into()),
        ..Default::default()
    });

    let turn = tokio::time::timeout(
        Duration::from_secs(15),
        session.run(Input::Text("Ping".into()), TurnOptions::default()),
    )
    .await
    .expect("turn completes within timeout");
    server.await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(hits.load(Ordering::SeqCst), 3);
    assert_eq!(turn.stop_reason, TerminalReason::Completed);
    assert_eq!(
        turn.final_text,
        RuntimeString::from("Recovered after transient faults")
    );
}

#[tokio::test]
async fn agent_turn_stops_immediately_on_upstream_quota_error_without_retrying() {
    let bodies = vec![
        "data: {\"error\":{\"type\":\"upstream_error\",\"message\":\"upstream_error: You exceeded your current quota, please check your plan.\"}}\n\n".to_string(),
        "data: {\"id\":\"chatcmpl-never\",\"model\":\"fixture-chat\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Should not run\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_string(),
    ];
    let (base_url, hits, server) = spawn_sse_sequence_server(bodies).await;

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process);
    options.provider = Arc::new(OpenAIProvider::new(OpenAIProviderOptions {
        base_url: Some(base_url),
        api_key: Some("fixture-key".into()),
        default_model: Some("fixture-chat".into()),
        api: Some(OpenAiApi::Chat),
        retry: Some(RetryOptions {
            max_attempts: Some(3),
            base_delay_ms: Some(1),
            jitter: Some(0.0),
            congestion_hold_ms: Some(0),
            unbounded_network_retries: Some(false),
            ..Default::default()
        }),
        ..Default::default()
    }));
    options
        .config
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .extend(
            json!({
                "model": "fixture-chat",
                "prewarm": false,
                "autoMemory": false,
                "agentMemory": false,
                "idleMicrocompact": false,
                "earlyMicrocompact": false,
                "speculativeCompaction": false,
                "loopDetection": false,
                "goal": false
            })
            .as_object()
            .unwrap()
            .clone(),
        );

    let dir = std::env::temp_dir().join(format!("klaus-quota-reg-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let dir_str = dir.to_string_lossy().into_owned();
    let session = Agent::new(options).start_session(StartSessionOptions {
        cwd: Some(dir_str.clone().into()),
        user_config_dir: Some(dir_str.into()),
        ..Default::default()
    });

    let turn = tokio::time::timeout(
        Duration::from_secs(10),
        session.run(Input::Text("Ping".into()), TurnOptions::default()),
    )
    .await
    .expect("turn fails fast on quota");
    server.abort();
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "quota errors must not retry"
    );
    assert_ne!(turn.stop_reason, TerminalReason::Completed);
}

#[cfg(unix)]
struct SingleToolCallProvider {
    info: ProviderInfo,
    tool_name: String,
    tool_args: String,
}

#[cfg(unix)]
impl ModelProvider for SingleToolCallProvider {
    fn info(&self) -> &ProviderInfo {
        &self.info
    }

    fn capabilities(&self, _model: &RuntimeString) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_image_detail_original: false,
            streaming: true,
            tools: true,
            thinking: false,
            structured_output: false,
            web_search: false,
            prompt_cache_control: false,
            context_window: 200_000,
            max_output_tokens: 8_192,
            native_pdf: true,
            vision: true,
            image_limits: None,
            max_media_blocks: None,
        }
    }

    fn stream(&self, _req: ModelRequest, _signal: AbortSignal) -> ModelStream {
        let events = vec![
            ModelStreamEvent::MessageStart {
                model: "tool-cancel-fixture".into(),
            },
            ModelStreamEvent::ToolUseStart {
                id: "call_1".into(),
                name: self.tool_name.clone().into(),
                thought_signature: None,
                tool_kind: None,
                input_format: None,
            },
            ModelStreamEvent::ToolUseInputDelta {
                id: "call_1".into(),
                partial_json: self.tool_args.clone().into(),
            },
            ModelStreamEvent::ToolUseStop {
                id: "call_1".into(),
            },
            ModelStreamEvent::MessageStop {
                stop_reason: ModelStopReason::ToolUse,
                usage: Usage {
                    input_tokens: 10,
                    output_tokens: 5,
                    cache_read_input_tokens: 0,
                    cache_creation_input_tokens: 0,
                    total_tokens: None,
                },
            },
        ];
        Box::pin(futures::stream::iter(events))
    }
}

#[cfg(unix)]
async fn assert_turn_abort_kills_startup_command(use_exec_command: bool) {
    let dir = std::env::temp_dir().join(format!("klaus-turn-cancel-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let pid_file = dir.join("spawned.pid");
    let command = format!(
        "printf '%s\\n' \"$$\" > '{}'; exec sleep 30",
        pid_file.display()
    );
    let (tool_name, tool_args, tool): (
        &str,
        serde_json::Value,
        Arc<dyn klaus_agent_core::types::tool::Tool>,
    ) = if use_exec_command {
        (
            "exec_command",
            json!({ "command": command, "yieldMs": 10_000 }),
            klaus_agent_core::tools::builtins::tool_search::ExposureOverrideTool::wrap(
                create_exec_command_tool(),
                klaus_agent_core::types::tool::ToolExposure::Direct,
            ),
        )
    } else {
        (
            "bash",
            json!({ "command": command, "runInBackground": true, "yieldMs": 10_000 }),
            create_bash_tool(),
        )
    };

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let mut options = agent_options(process);
    options.provider = Arc::new(SingleToolCallProvider {
        info: ProviderInfo {
            name: "tool-cancel-fixture".into(),
            base_url: None,
            env_key: None,
            default_model: "tool-cancel-fixture".into(),
        },
        tool_name: tool_name.to_string(),
        tool_args: tool_args.to_string(),
    });
    options.tools = Some(vec![tool]);
    options.include_default_agents = Some(false);
    options
        .config
        .as_mut()
        .unwrap()
        .as_object_mut()
        .unwrap()
        .extend(
            json!({
                "model": "tool-cancel-fixture",
                "prewarm": false,
                "autoMemory": false,
                "agentMemory": false,
                "idleMicrocompact": false,
                "earlyMicrocompact": false,
                "speculativeCompaction": false,
                "loopDetection": false,
                "goal": false
            })
            .as_object()
            .unwrap()
            .clone(),
        );

    let dir_str = dir.to_string_lossy().into_owned();
    let session = Agent::new(options).start_session(StartSessionOptions {
        cwd: Some(dir_str.clone().into()),
        user_config_dir: Some(dir_str.into()),
        ..Default::default()
    });

    let signal = AbortSignal::new();
    let cancel_signal = signal.clone();
    let cancel_pid_file = pid_file.clone();
    let cancel_task = tokio::spawn(async move {
        for _ in 0..1_000 {
            if cancel_pid_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel_signal.cancel();
    });

    let turn = tokio::time::timeout(
        Duration::from_secs(10),
        session.run(
            Input::Text("Start long command".into()),
            TurnOptions {
                signal: Some(signal),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("aborted turn settles promptly");
    cancel_task.await.unwrap();

    assert_ne!(turn.stop_reason, TerminalReason::Completed);
    let pid: i32 = std::fs::read_to_string(&pid_file)
        .expect("child recorded pid before cancellation")
        .trim()
        .parse()
        .expect("valid pid");
    let mut dead = false;
    for _ in 0..100 {
        let alive = unsafe { libc::kill(pid, 0) == 0 };
        if !alive {
            dead = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let snapshot = session.background_process_snapshot();
    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        dead,
        "aborted {tool_name} child pid {pid} must be terminated"
    );
    if use_exec_command {
        assert!(
            snapshot.processes.is_empty(),
            "aborted exec_command must not adopt a background session: {:?}",
            snapshot.processes
        );
    } else {
        assert!(
            snapshot
                .processes
                .iter()
                .all(|record| record.status.is_terminal()),
            "aborted resumable bash must leave no active background process: {:?}",
            snapshot.processes
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn turn_abort_during_exec_command_startup_window_kills_child_and_leaves_no_live_session() {
    assert_turn_abort_kills_startup_command(true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn turn_abort_during_resumable_bash_startup_window_kills_child_without_leaking_background_shell(
) {
    assert_turn_abort_kills_startup_command(false).await;
}
