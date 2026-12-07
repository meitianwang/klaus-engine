//! Defect: high-frequency stderr/stdout bursts from foreground shell commands
//! flooded live IPC with unthrottled progress frames, appended millions of
//! transient `tool_lifecycle` `progress` records to `.jsonl` rollouts, bloated
//! `threads-index.sqlite3` `history_control_projection`, and forced runtime
//! resume to decode and clone every transient progress row into memory.
//! Root cause: `run_shell` invoked `on_chunk` per raw pipe read with no
//! coalescing or per-command cap, `tool_lifecycle_rollout_writer` persisted
//! `ToolLifecyclePhase::Progress` rows to disk, `thread_index` projected
//! non-cancelled `tool_lifecycle` rows into `history_control_projection`, and
//! `runtime_resume::load` decoded and retained non-cancelled `tool_lifecycle`
//! and `tool_result_output` events.
//! Work item: 20261207 bounded shell progress streaming, transient progress
//! non-persistence, and sparse control projection/resume scanning.

use std::collections::VecDeque;
use std::io::Write;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use klaus_agent_core::command_runtime::foreground::MAX_PROGRESS_CHUNK_BYTES;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions};
use klaus_agent_core::provider::gemini::{
    generate_content_request, GeminiAdapterPolicy, GeminiApiError, GeminiChunkStream, GeminiClient,
    GeminiProvider, GeminiProviderOptions, GenerateContentParameters, GenerateContentResponse,
};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_codec, runtime_json, RuntimeString};
use klaus_agent_core::schemas::content::{ContentBlock, TextBlock};
use klaus_agent_core::schemas::message::{AssistantMessage, Message, UserMessage};
use klaus_agent_core::schemas::rollout::{EventItem, RolloutItem};
use klaus_agent_core::store::jsonl_store::{JsonlSessionStore, JsonlSessionStoreOptions};
use klaus_agent_core::store::rollout::{parse_rollout_line, serialize_rollout_item};
use klaus_agent_core::store::session_store::SessionStore;
use klaus_agent_core::tools::builtins::bash::create_bash_tool;
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::events::{EngineEvent, ToolDomainEvent};
use klaus_agent_core::types::provider::{AuthHeaders, ModelCapabilities};
use rusqlite::Connection;
use serde_json::{json, Value};

use super::r7c876d49_spec_restores_latest_permission_policy::{agent_options, process_supervisor};

const FIXTURE_MODEL: &str = "gemini-progress-flood-guard";

#[derive(Clone)]
enum ScriptedReply {
    Text(&'static str),
    ToolCall {
        id: &'static str,
        name: &'static str,
        args: Value,
    },
}

struct ScriptedGeminiClient {
    replies: Mutex<VecDeque<ScriptedReply>>,
}

impl ScriptedGeminiClient {
    fn new(replies: Vec<ScriptedReply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
        })
    }
}

#[async_trait::async_trait]
impl GeminiClient for ScriptedGeminiClient {
    async fn generate_content_stream(
        &self,
        params: GenerateContentParameters,
        _: Option<AuthHeaders>,
        _: Vec<(String, String)>,
        _: AbortSignal,
    ) -> Result<GeminiChunkStream, GeminiApiError> {
        let _ = generate_content_request(&params);
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(ScriptedReply::Text("done"));
        let parts = match reply {
            ScriptedReply::Text(text) => json!([{ "text": text }]),
            ScriptedReply::ToolCall { id, name, args } => json!([{
                "functionCall": {
                    "id": id,
                    "name": name,
                    "args": args,
                }
            }]),
        };
        let response: GenerateContentResponse = runtime_codec::decode_text(&RuntimeString::from(
            json!({
                "modelVersion": params.model.try_to_utf8().unwrap(),
                "candidates": [{
                    "content": { "role": "model", "parts": parts },
                    "finishReason": "STOP"
                }],
                "usageMetadata": {
                    "promptTokenCount": 64,
                    "candidatesTokenCount": 8,
                    "totalTokenCount": 72
                }
            })
            .to_string(),
        ))
        .unwrap();
        Ok(Box::pin(futures::stream::iter(vec![Ok(response)])))
    }
}

#[tokio::test]
async fn live_shell_output_burst_coalesces_stream_and_keeps_progress_out_of_rollout_and_sqlite() {
    let directory = tempfile::tempdir().unwrap();
    let sessions_dir = directory.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let store = Arc::new(JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    }));

    let client = ScriptedGeminiClient::new(vec![
        ScriptedReply::ToolCall {
            id: "bash-flood-1",
            name: "bash",
            args: json!({
                "command": "i=0; while [ $i -lt 2000 ]; do printf 'SCRIPT ERROR: frame %d\\n' \"$i\" >&2; i=$((i + 1)); done"
            }),
        },
        ScriptedReply::Text("completed burst"),
    ]);

    let provider = GeminiProvider::new(GeminiProviderOptions {
        default_model: Some(FIXTURE_MODEL.into()),
        client: Some(client),
        capabilities: Some(ModelCapabilities {
            context_window: Some(200_000),
            max_output_tokens: Some(1_024),
            tools: Some(true),
            ..Default::default()
        }),
        adapter_policy: GeminiAdapterPolicy {
            replay_signed_parts: true,
            scope_signatures_to_model: true,
            honor_tools_capability: true,
            model_tool_budget: true,
        },
        ..Default::default()
    });

    let mut options =
        agent_options(RuntimeProcessContext::initialize(process_supervisor()).unwrap());
    options.provider = Arc::new(provider);
    options.config = Some(json!({
        "model": FIXTURE_MODEL,
        "modelSource": {
            "source": "antigravity",
            "selection": format!("antigravity:{FIXTURE_MODEL}")
        },
        "prewarm": false,
        "autoMemory": false,
        "autoDream": false,
        "memoryRecall": false,
        "memory": { "enabled": false },
        "checkpointing": false,
        "speculativeCompaction": false,
        "earlyMicrocompact": false,
        "idleMicrocompact": false,
        "compactionSelfCheck": false,
        "loopDetection": false,
        "autoCompaction": true,
        "contextWindow": 200_000,
        "maxRetries": 1,
        "unboundedNetworkRetries": false,
        "totalTokensReminder": "off",
        "approval_policy": "never",
        "sandbox_mode": "danger-full-access"
    }));
    options.tools = Some(vec![create_bash_tool()]);
    options.include_default_agents = Some(false);

    let root = directory.path().to_string_lossy().into_owned();
    let session = Agent::new(options)
        .open_session(
            store.clone(),
            StartSessionOptions {
                cwd: Some(root.clone().into()),
                user_config_dir: Some(root.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let thread_id = session.id.try_to_utf8().unwrap();
    let events = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        session
            .run_streamed(
                Input::Text("run noisy diagnostic".into()),
                TurnOptions::default(),
            )
            .events
            .collect::<Vec<_>>(),
    )
    .await
    .expect("turn completes within timeout");
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EngineEvent::TurnCompleted { .. })),
        "turn must complete cleanly: {events:?}"
    );
    session.flush_rollout().await.unwrap();
    drop(session);

    let mut stderr_chunks = Vec::new();
    for event in events {
        if let EngineEvent::ToolEvent {
            tool_use_id,
            event: ToolDomainEvent::Stderr { chunk },
            ..
        } = event
        {
            assert_eq!(tool_use_id, "bash-flood-1");
            let utf8 = chunk.to_node_utf8();
            assert!(
                utf8.len() <= MAX_PROGRESS_CHUNK_BYTES,
                "coalesced progress chunk exceeded cap: {} > {}",
                utf8.len(),
                MAX_PROGRESS_CHUNK_BYTES
            );
            stderr_chunks.push(chunk);
        }
    }

    assert!(
        !stderr_chunks.is_empty(),
        "live stderr streaming must still reach active listeners"
    );
    assert!(
        stderr_chunks.len() <= 64,
        "2000 rapid lines must coalesce instead of emitting per line: got {}",
        stderr_chunks.len()
    );

    let rollout_path = std::fs::read_dir(&sessions_dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.extension()
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| ext == "jsonl")
        })
        .expect("persisted rollout file");
    let raw_text = std::fs::read_to_string(&rollout_path).unwrap();
    let mut phases = Vec::new();
    for line in raw_text.lines() {
        let parsed: Value = serde_json::from_str(line).unwrap();
        if parsed.get("event").and_then(Value::as_str) == Some("tool_lifecycle") {
            if let Some(phase) = parsed.pointer("/payload/phase").and_then(Value::as_str) {
                phases.push(phase.to_string());
            }
        }
    }
    assert_eq!(
        phases,
        vec!["requested", "started", "completed"],
        "transient tool progress chunks must never be persisted to the rollout: {phases:?}"
    );

    let page = store
        .paged_thread_history(&thread_id, None, Some(10), Some("full"), Some("desc"))
        .await
        .unwrap()
        .expect("materialized history page");
    let real_turns: Vec<_> = page
        .shells
        .iter()
        .filter(|shell| !shell.id.ends_with("-preamble"))
        .collect();
    assert_eq!(real_turns.len(), 1);

    let index_db = Connection::open(sessions_dir.join("threads-index.sqlite3")).unwrap();
    let non_cancelled_controls: i64 = index_db
        .query_row(
            "SELECT COUNT(*) FROM history_control_projection c
             JOIN page_records_v2 r ON r.thread = c.thread AND r.offset = c.byte_offset
             WHERE r.thread = ?1 AND r.event = 'tool_lifecycle'",
            [&thread_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        non_cancelled_controls, 0,
        "completed tool lifecycle records must not populate history_control_projection"
    );
}

#[tokio::test]
async fn legacy_rollout_with_progress_flood_skips_transient_rows_on_resume_and_index() {
    let directory = tempfile::tempdir().unwrap();
    let sessions_dir = directory.path().join("sessions");
    std::fs::create_dir_all(&sessions_dir).unwrap();
    let thread_id = "legacy-progress-flood";
    let rollout_path = sessions_dir.join(format!("1700000000000-{thread_id}.jsonl"));

    let mut file = std::fs::File::create(&rollout_path).unwrap();
    writeln!(
        file,
        r#"{{"kind":"session_meta","schemaVersion":3,"meta":{{"id":"{thread_id}","createdAt":1700000000000,"cwd":"/tmp","model":"fixture"}}}}"#
    )
    .unwrap();
    let ctx = parse_rollout_line(
        r#"{"kind":"turn_context","ctx":{"cwd":"/tmp","model":"fixture","permissionMode":"default","turnId":"turn-1","startedAtMs":100}}"#,
    )
    .unwrap();
    writeln!(file, "{}", serialize_rollout_item(&ctx)).unwrap();

    let user = RolloutItem::Message {
        message: Message::User(UserMessage {
            uuid: "u-1".into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: "run check".into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            is_meta: None,
            question_answer: None,
        }),
    };
    writeln!(file, "{}", serialize_rollout_item(&user)).unwrap();

    let assistant = RolloutItem::Message {
        message: Message::Assistant(AssistantMessage {
            uuid: "a-1".into(),
            model: "fixture".into(),
            content: vec![ContentBlock::Text(TextBlock {
                text: "checked".into(),
                citations: None,
                harness_envelope: None,
                message_id: None,
                phase: None,
            })],
            usage: None,
        }),
    };
    writeln!(file, "{}", serialize_rollout_item(&assistant)).unwrap();

    for index in 0..5_000 {
        let progress = RolloutItem::Event(EventItem {
            event: "tool_lifecycle".into(),
            turn_id: Some("turn-1".into()),
            payload: Some(
                runtime_json::parse(
                    &format!(
                        r#"{{"turnId":"turn-1","toolUseId":"noisy-tool","toolName":"bash","phase":"progress","event":{{"type":"stderr","chunk":"SCRIPT ERROR: {index}\n"}}}}"#
                    )
                    .into(),
                )
                .unwrap(),
            ),
        });
        writeln!(file, "{}", serialize_rollout_item(&progress)).unwrap();
    }

    let cancelled = RolloutItem::Event(EventItem {
        event: "tool_lifecycle".into(),
        turn_id: Some("turn-1".into()),
        payload: Some(
            runtime_json::parse(
                &r#"{"turnId":"turn-1","toolUseId":"cancelled-shell","toolName":"bash","phase":"cancelled"}"#.into(),
            )
            .unwrap(),
        ),
    });
    writeln!(file, "{}", serialize_rollout_item(&cancelled)).unwrap();

    let tool_output = RolloutItem::Event(EventItem {
        event: "tool_result_output".into(),
        turn_id: Some("turn-1".into()),
        payload: Some(
            runtime_json::parse(
                &json!({
                    "turnId": "turn-1",
                    "toolUseId": "noisy-tool",
                    "output": { "stdout": "x".repeat(32_768) }
                })
                .to_string()
                .into(),
            )
            .unwrap(),
        ),
    });
    writeln!(file, "{}", serialize_rollout_item(&tool_output)).unwrap();

    let turn_done = RolloutItem::Event(EventItem {
        event: "turn_lifecycle".into(),
        turn_id: Some("turn-1".into()),
        payload: Some(
            runtime_json::parse(
                &r#"{"status":"interrupted","startedAtMs":100,"finishedAtMs":250}"#.into(),
            )
            .unwrap(),
        ),
    });
    writeln!(file, "{}", serialize_rollout_item(&turn_done)).unwrap();
    file.sync_all().unwrap();
    drop(file);

    let store = JsonlSessionStore::new(JsonlSessionStoreOptions {
        dir: Some(sessions_dir.to_string_lossy().into_owned()),
        archive_dir: None,
    });

    let page = store
        .paged_thread_history(thread_id, None, Some(10), Some("full"), Some("desc"))
        .await
        .unwrap()
        .expect("materialized legacy history");
    let turn_shell = page
        .shells
        .iter()
        .find(|shell| shell.id == "turn-1")
        .expect("materialized turn-1 shell");
    assert_eq!(
        turn_shell.cancelled_tools,
        vec!["cancelled-shell".to_string()]
    );

    let index_db = Connection::open(sessions_dir.join("threads-index.sqlite3")).unwrap();
    let total_controls: i64 = index_db
        .query_row(
            "SELECT COUNT(*) FROM history_control_projection WHERE thread = ?1",
            [thread_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        total_controls, 3,
        "only turn_context, cancelled tool_lifecycle, and turn_lifecycle should materialize control rows"
    );

    let runtime = store.resume_runtime_for_write(thread_id).await.unwrap();
    assert_eq!(
        runtime
            .resume
            .turn_index
            .turn_cancelled_tools
            .get(&RuntimeString::from("turn-1")),
        Some(&vec![RuntimeString::from("cancelled-shell")])
    );
    assert!(
        !runtime.resume.recovery_items.iter().any(|item| matches!(
            item,
            RolloutItem::Event(event)
                if event.event == "tool_lifecycle" || event.event == "tool_result_output"
        )),
        "runtime continuation must not retain transient tool_lifecycle or tool_result_output rows in memory"
    );
    runtime.rollout.shutdown().await.unwrap();
}
