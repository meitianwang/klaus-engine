//! Defect: eight runtime hardening gaps uncovered during audit:
//! 1. Plugin archive extraction accepted normal components containing `:` under
//!    Windows semantics (`package/C:../evil`, NTFS alternate data streams).
//! 2. Windows Git Bash / MSYS2 commands rode argv `-c <cmd>`, hitting Windows
//!    command-line limits and splitting multiline scripts at newlines.
//! 3. Odd-length UTF-16LE files decoded via `read_text_file` silently dropped
//!    their trailing odd byte during `Edit` / `Write(append: true)` round-trips.
//! 4. Cancelling `write_stdin` could still send queued bytes or record a failure
//!    that blocked a healthy interactive session; retained interactive sessions
//!    were also invisible to the model after earlier tool outputs compacted away.
//! 5. Permanently rejected media blocks (HTTP 400 image/PDF rejections) were
//!    re-uploaded on every subsequent tool step and later turn because canonical
//!    history rebuilt unstripped blocks after each retry.
//! 6. Bedrock token-throttling messages (`ThrottlingException: Too many tokens`)
//!    matched `PROMPT_TOO_LONG_RE` ahead of rate-limit classification; nested
//!    `spend_limit_reached` codes and `decoded body exceeds N bytes` 400s missed
//!    `Quota` / `RequestTooLarge`, and non-2xx error bodies buffered unboundedly.
//! 7. Broad `Grep` / `Glob` walks from `$HOME` or `/` on macOS descended into
//!    `~/Library/Containers` and `~/Library/Group Containers`, triggering TCC prompts.
//!
//! Root cause: missing platform/protocol boundary guards across archive, shell,
//! UTF-16 round-trip, interactive terminal, media recovery, error classification,
//! and ripgrep root exclusions.
//! Fixed by: 2026-12-01 runtime hardening suite.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use klaus_agent_core::context::env_info::Platform;
use klaus_agent_core::engine::agent::{Agent, StartSessionOptions};
use klaus_agent_core::engine::session::{Input, TurnOptions, UserContentPart};
use klaus_agent_core::extensions::plugins::archive::{
    checked_output_path_for_platform, PluginArchiveError,
};
use klaus_agent_core::fs::ripgrep::macos_container_exclude_args_for_paths;
use klaus_agent_core::provider::classify::{classify_error, RawProviderError};
use klaus_agent_core::provider::{
    extract_nested_error_code, read_bounded_body_stream, MAX_ERROR_BODY_BYTES,
};
use klaus_agent_core::runtime_process::RuntimeProcessContext;
use klaus_agent_core::runtime_values::{runtime_json, RuntimePath, RuntimeString};
#[cfg(unix)]
use klaus_agent_core::sandbox::ProcessSandbox;
use klaus_agent_core::schemas::content::ContentBlock;
use klaus_agent_core::schemas::message::{Message, Usage};
use klaus_agent_core::tools::builtins::edit::create_edit_tool;
#[cfg(unix)]
use klaus_agent_core::tools::builtins::interactive_shell::{
    create_exec_command_tool, create_write_stdin_tool,
};
use klaus_agent_core::tools::builtins::read::create_read_tool;
#[cfg(unix)]
use klaus_agent_core::tools::builtins::tool_search::create_tool_search_tool;
use klaus_agent_core::tools::builtins::write::create_write_tool;
use klaus_agent_core::tools::shell::{
    build_shell_invocation_plan, BuildShellOptions, Env, ShellKind, ShellResolution,
    WINDOWS_BASH_COMMAND_ENV_VAR, WINDOWS_BASH_ENV_RUNNER,
};
#[cfg(unix)]
use klaus_agent_core::tools::shell_session::{
    ExecCommandParams, ShellSessionManager, WriteStdinErrorCode, WriteStdinParams,
};
use klaus_agent_core::types::abort::AbortSignal;
use klaus_agent_core::types::errors::{ProviderError, ProviderErrorKind, ProviderMediaOrigin};
use klaus_agent_core::types::provider::{
    ModelProvider, ModelRequest, ModelStopReason, ModelStream, ModelStreamEvent,
    ProviderCapabilities, ProviderInfo,
};
use serde_json::{json, Value};

use super::r7c876d49_spec_restores_latest_permission_policy::{
    agent_options, process_supervisor, supervisor_runtime,
};

fn zero_usage() -> Usage {
    Usage {
        input_tokens: 0,
        output_tokens: 0,
        cache_read_input_tokens: 0,
        cache_creation_input_tokens: 0,
        total_tokens: Some(0),
    }
}

fn helper_title_stream(model: &str) -> ModelStream {
    Box::pin(futures::stream::iter([
        ModelStreamEvent::MessageStart {
            model: model.into(),
        },
        ModelStreamEvent::TextDelta {
            text: "Test Session".into(),
        },
        ModelStreamEvent::MessageStop {
            stop_reason: ModelStopReason::EndTurn,
            usage: zero_usage(),
        },
    ]))
}

#[test]
fn plugin_archive_rejects_windows_colon_components_and_keeps_clean_paths() {
    let dest = Path::new("/tmp/plugin-dest");
    for bad in [
        "package/C:../escape.dll",
        r"package\d:\escape.dll",
        "package/readme.md:Zone.Identifier",
    ] {
        assert!(
            matches!(
                checked_output_path_for_platform(dest, Path::new(bad), true),
                Err(PluginArchiveError::PathEscapesRoot { .. })
            ),
            "expected `{bad}` to be rejected under Windows path rules"
        );
    }
    assert!(checked_output_path_for_platform(dest, Path::new("package/plugin.json"), true).is_ok());

    #[cfg(windows)]
    supervisor_runtime().block_on(async {
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use klaus_agent_core::extensions::plugins::archive::unpack_tar_gz_file;
        use std::io::Write;

        let tmp = tempfile::tempdir().unwrap();
        let archive_path = tmp.path().join("bad-ads.tar.gz");
        let extract_dir = tmp.path().join("unpacked");

        let mut tar_bytes = vec![0u8; 1536];
        let name = b"package/readme.md:Zone.Identifier";
        tar_bytes[..name.len()].copy_from_slice(name);
        tar_bytes[100..108].copy_from_slice(b"0000644\0");
        tar_bytes[108..116].copy_from_slice(b"0000000\0");
        tar_bytes[116..124].copy_from_slice(b"0000000\0");
        tar_bytes[124..136].copy_from_slice(b"00000000004\0");
        tar_bytes[136..148].copy_from_slice(b"00000000000\0");
        tar_bytes[148..156].fill(b' ');
        tar_bytes[156] = b'0';
        tar_bytes[257..263].copy_from_slice(b"ustar\0");
        tar_bytes[263..265].copy_from_slice(b"00");
        let checksum: u32 = tar_bytes[..512].iter().map(|&b| u32::from(b)).sum();
        let chk = format!("{checksum:06o}\0 ");
        tar_bytes[148..156].copy_from_slice(chk.as_bytes());
        tar_bytes[512..516].copy_from_slice(b"evil");

        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&tar_bytes).unwrap();
        std::fs::write(&archive_path, gz.finish().unwrap()).unwrap();

        let err = unpack_tar_gz_file(&archive_path, &extract_dir, 1024 * 1024)
            .await
            .expect_err("NTFS ADS tar entry must fail extraction on Windows");
        assert!(
            err.to_string().contains("escapes extraction root"),
            "unexpected error: {err}"
        );
    });
}

#[test]
fn windows_bash_uses_env_transport_while_wsl_stub_stays_on_argv() {
    let long_multiline_cmd = format!("true\nfalse\necho {}", "x".repeat(12_000));
    let git_bash_plan = build_shell_invocation_plan(
        &long_multiline_cmd,
        BuildShellOptions {
            platform: Some(Platform::Win32),
            resolve_shell: Some(Box::new(|| ShellResolution {
                path: r"C:\Program Files\Git\bin\bash.exe".to_string(),
                kind: ShellKind::Bash,
            })),
            env: Some(Env::new()),
        },
    );
    assert_eq!(
        git_bash_plan.argv,
        vec![
            r"C:\Program Files\Git\bin\bash.exe".to_string(),
            "-c".to_string(),
            WINDOWS_BASH_ENV_RUNNER.to_string(),
        ]
    );
    assert_eq!(
        git_bash_plan.env_var,
        Some((WINDOWS_BASH_COMMAND_ENV_VAR, long_multiline_cmd))
    );

    let wsl_plan = build_shell_invocation_plan(
        "echo ok",
        BuildShellOptions {
            platform: Some(Platform::Win32),
            resolve_shell: Some(Box::new(|| ShellResolution {
                path: r"C:\Windows\System32\bash.exe".to_string(),
                kind: ShellKind::Bash,
            })),
            env: Some(Env::new()),
        },
    );
    assert_eq!(
        wsl_plan.argv,
        vec![
            r"C:\Windows\System32\bash.exe".to_string(),
            "-c".to_string(),
            "echo ok".to_string(),
        ]
    );
    assert_eq!(wsl_plan.env_var, None);
}

#[cfg(windows)]
#[test]
fn windows_real_git_bash_executes_multiline_oversized_command_and_scrubs_env() {
    supervisor_runtime().block_on(async {
        use klaus_agent_core::tools::builtins::bash::create_bash_tool;

    struct WinBashProvider {
        info: ProviderInfo,
        requests: Mutex<Vec<ModelRequest>>,
        script: String,
    }

    impl ModelProvider for WinBashProvider {
        fn info(&self) -> &ProviderInfo {
            &self.info
        }

        fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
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
                native_pdf: false,
                vision: false,
                image_limits: None,
                max_media_blocks: None,
            }
        }

        fn stream(&self, request: ModelRequest, _: AbortSignal) -> ModelStream {
            if request.tools.is_empty() || request.skip_cache_write == Some(true) {
                return helper_title_stream("win-bash-model");
            }
            let idx = {
                let mut guard = self.requests.lock().unwrap();
                let n = guard.len();
                guard.push(request);
                n
            };
            let mut events = vec![ModelStreamEvent::MessageStart {
                model: "win-bash-model".into(),
            }];
            let stop = if idx == 0 {
                let input = json!({ "command": self.script });
                events.extend([
                    ModelStreamEvent::ToolUseStart {
                        id: "bash-1".into(),
                        name: "bash".into(),
                        thought_signature: None,
                        tool_kind: None,
                        input_format: None,
                    },
                    ModelStreamEvent::ToolUseInputDelta {
                        id: "bash-1".into(),
                        partial_json: input.to_string().into(),
                    },
                    ModelStreamEvent::ToolUseStop { id: "bash-1".into() },
                ]);
                ModelStopReason::ToolUse
            } else {
                events.push(ModelStreamEvent::TextDelta {
                    text: "done".into(),
                });
                ModelStopReason::EndTurn
            };
            events.push(ModelStreamEvent::MessageStop {
                stop_reason: stop,
                usage: zero_usage(),
            });
            Box::pin(futures::stream::iter(events))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let big_payload = "Z".repeat(10_500);
    let script = format!(
        "FIRST=line_one\nSECOND=line_two\nBIG='{big_payload}'\nprintf 'LEN=%d FIRST=%s SECOND=%s LEAK=%s\\n' \"${{#BIG}}\" \"$FIRST\" \"$SECOND\" \"${{KLAUS_SHELL_COMMAND:-UNSET}}\""
    );

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let provider = Arc::new(WinBashProvider {
        info: ProviderInfo {
            name: "anthropic".into(),
            default_model: "win-bash-model".into(),
            base_url: Some("https://api.anthropic.com".into()),
            env_key: None,
        },
        requests: Mutex::new(Vec::new()),
        script,
    });
    {
        let mut opts = agent_options(process.clone());
        opts.provider = provider.clone();
        opts.tools = Some(vec![create_bash_tool()]);
        let agent = Agent::new(opts);
        let session = agent.start_session(StartSessionOptions {
            cwd: Some(RuntimePath::from(RuntimeString::from(
                tmp.path().to_string_lossy().as_ref(),
            ))),
            config: Some(json!({
                "prewarm": false,
                "autoMemory": false,
                "autoDream": false,
                "memoryRecall": false,
                "speculativeCompaction": false
            })),
            ..Default::default()
        });

        let _: Vec<_> = session
            .run_streamed(Input::Text("run win bash check".into()), TurnOptions::default())
            .events
            .collect()
            .await;
    }
    let _ = process.shutdown().await;

    let requests = provider.requests.lock().unwrap();
    let rendered = format!("{:?}", requests[1].messages);
    assert!(
        rendered.contains("LEN=10500 FIRST=line_one SECOND=line_two LEAK=UNSET"),
        "expected oversized multiline bash output with scrubbed env, got: {rendered}"
    );
    });
}

#[test]
fn odd_length_utf16le_allows_read_and_full_overwrite_but_blocks_truncating_edit_and_append() {
    supervisor_runtime().block_on(async {
    struct Utf16ToolsProvider {
        info: ProviderInfo,
        requests: Mutex<Vec<ModelRequest>>,
        calls: Mutex<VecDeque<(&'static str, Value)>>,
    }

    impl ModelProvider for Utf16ToolsProvider {
        fn info(&self) -> &ProviderInfo {
            &self.info
        }

        fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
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
                native_pdf: false,
                vision: false,
                image_limits: None,
                max_media_blocks: None,
            }
        }

        fn stream(&self, request: ModelRequest, _: AbortSignal) -> ModelStream {
            if request.tools.is_empty() || request.skip_cache_write == Some(true) {
                return helper_title_stream("utf16-test-model");
            }
            let idx = {
                let mut guard = self.requests.lock().unwrap();
                let n = guard.len();
                guard.push(request);
                n
            };
            let mut events = vec![ModelStreamEvent::MessageStart {
                model: "utf16-test-model".into(),
            }];
            let stop = if let Some((name, input)) = self.calls.lock().unwrap().pop_front() {
                let id: RuntimeString = format!("utf16-call-{idx}").into();
                events.extend([
                    ModelStreamEvent::ToolUseStart {
                        id: id.clone(),
                        name: name.into(),
                        thought_signature: None,
                        tool_kind: None,
                        input_format: None,
                    },
                    ModelStreamEvent::ToolUseInputDelta {
                        id: id.clone(),
                        partial_json: input.to_string().into(),
                    },
                    ModelStreamEvent::ToolUseStop { id },
                ]);
                ModelStopReason::ToolUse
            } else {
                events.push(ModelStreamEvent::TextDelta {
                    text: "done".into(),
                });
                ModelStopReason::EndTurn
            };
            events.push(ModelStreamEvent::MessageStop {
                stop_reason: stop,
                usage: zero_usage(),
            });
            Box::pin(futures::stream::iter(events))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let target = tmp.path().join("odd.txt");
    // BOM (FF FE) + 'a' (61 00) + 'b' (62 00) + dangling byte (99) = 7 bytes.
    let raw = [0xFFu8, 0xFE, b'a', 0x00, b'b', 0x00, 0x99];
    std::fs::write(&target, raw).unwrap();
    let path_str = target.to_string_lossy().to_string();

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let provider = Arc::new(Utf16ToolsProvider {
        info: ProviderInfo {
            name: "anthropic".into(),
            default_model: "utf16-test-model".into(),
            base_url: Some("https://api.anthropic.com".into()),
            env_key: None,
        },
        requests: Mutex::new(Vec::new()),
        calls: Mutex::new(VecDeque::from([
            ("read", json!({ "path": path_str })),
            (
                "edit",
                json!({ "path": path_str, "oldString": "ab", "newString": "ac" }),
            ),
            (
                "write",
                json!({
                    "path": path_str,
                    "content": "c",
                    "append": true,
                    "continuation_context": "ab"
                }),
            ),
        ])),
    });
    {
        let mut opts = agent_options(process.clone());
        opts.provider = provider.clone();
        opts.tools = Some(vec![
            create_read_tool(),
            create_edit_tool(),
            create_write_tool(),
        ]);
        let agent = Agent::new(opts);
        let session = agent.start_session(StartSessionOptions {
            cwd: Some(RuntimePath::from(RuntimeString::from(
                tmp.path().to_string_lossy().as_ref(),
            ))),
            config: Some(json!({
                "prewarm": false,
                "autoMemory": false,
                "autoDream": false,
                "memoryRecall": false,
                "speculativeCompaction": false
            })),
            ..Default::default()
        });

        let _: Vec<_> = session
            .run_streamed(
                Input::Text("inspect and try editing odd.txt".into()),
                TurnOptions::default(),
            )
            .events
            .collect()
            .await;

        // After Read + rejected Edit + rejected Write(append: true), all 7 bytes on disk must stay intact!
        assert_eq!(
            std::fs::read(&target).unwrap(),
            raw,
            "disk bytes must stay untouched when Edit and Write(append: true) refuse odd-length UTF-16LE"
        );
        {
            let requests = provider.requests.lock().unwrap();
            let has_error_result = |req: &ModelRequest| {
                req.messages.iter().rev().find_map(|m| match m {
                    Message::ToolResult(tr) => Some(tr.is_error),
                    _ => None,
                })
            };
            assert_eq!(
                has_error_result(&requests[1]),
                Some(false),
                "Read must succeed on odd-length UTF-16LE"
            );
            assert_eq!(
                has_error_result(&requests[2]),
                Some(true),
                "Edit must fail on odd-length UTF-16LE"
            );
            assert_eq!(
                has_error_result(&requests[3]),
                Some(true),
                "Write(append: true) must fail on odd-length UTF-16LE"
            );
        }

        // Now prove full overwrite (`append: false`) repairs the file cleanly!
        provider.calls.lock().unwrap().push_back((
            "write",
            json!({
                "path": path_str,
                "content": "repaired\n"
            }),
        ));
        let _: Vec<_> = session
            .run_streamed(
                Input::Text("repair odd.txt with full overwrite".into()),
                TurnOptions::default(),
            )
            .events
            .collect()
            .await;
        let repaired_bytes = std::fs::read(&target).unwrap();
        assert_eq!(
            repaired_bytes.len() % 2,
            0,
            "full overwrite must leave clean even-length UTF-16LE bytes; requests={:?}",
            provider.requests.lock().unwrap().last().map(|r| &r.messages)
        );
        let tf = klaus_agent_core::fs::text_file::read_text_file(&target)
            .await
            .unwrap();
        assert_eq!(tf.content, RuntimeString::from("\u{FEFF}repaired\n"));
    }
    let _ = process.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn cancelled_write_stdin_drops_queued_input_without_poisoning_live_session() {
    supervisor_runtime().block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
        {
            let mgr = ShellSessionManager::new();
            let live_signal = AbortSignal::new();
            let started = mgr
                .exec(
                    process.clone(),
                    ExecCommandParams {
                        command: "cat".into(),
                        cwd: RuntimePath::from(RuntimeString::from(
                            tmp.path().to_string_lossy().as_ref(),
                        )),
                        sandbox: Arc::new(ProcessSandbox),
                        env: None,
                        network_allowed: None,
                        managed_network: None,
                        writable_roots: None,
                        unconfined_writes: true,
                        yield_ms: Some(150),
                        max_output_bytes: Some(16 * 1024),
                        signal: Some(live_signal.clone()),
                        terminal: None,
                    },
                )
                .await;
            let session_id = started
                .session_id
                .unwrap_or_else(|| panic!("cat must stay alive, got output={:?}", started.output));

            // Pre-cancelled write_stdin must not send `POISON\n` and must not block the session.
            let cancelled = AbortSignal::new();
            cancelled.cancel();
            let err = mgr
                .write_stdin_classified(WriteStdinParams {
                    session_id: session_id.clone(),
                    input: Some("POISON\n".into()),
                    yield_ms: Some(100),
                    signal: Some(cancelled),
                    resize: None,
                    tail_bytes: None,
                })
                .await
                .expect_err("cancelled write must return Cancelled error");
            assert_eq!(err.code, WriteStdinErrorCode::Cancelled);

            // Follow-up live write must still work cleanly and observe only `CLEAN`.
            let ok = mgr
                .write_stdin_classified(WriteStdinParams {
                    session_id: session_id.clone(),
                    input: Some("CLEAN\n".into()),
                    yield_ms: Some(250),
                    signal: Some(live_signal),
                    resize: None,
                    tail_bytes: None,
                })
                .await
                .expect("live session remains healthy after cancelled write");
            let text = String::from_utf8_lossy(&ok.output.to_node_utf8()).into_owned();
            assert!(text.contains("CLEAN"), "expected CLEAN echo, got: {text}");
            assert!(
                !text.contains("POISON"),
                "cancelled input leaked into stdin: {text}"
            );
            mgr.dispose_all();
        }
        let _ = process.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn retained_interactive_session_appears_in_requests_and_clears_after_exit() {
    supervisor_runtime().block_on(async {
    struct InteractiveReminderProvider {
        info: ProviderInfo,
        requests: Mutex<Vec<ModelRequest>>,
        step: AtomicUsize,
    }

    impl ModelProvider for InteractiveReminderProvider {
        fn info(&self) -> &ProviderInfo {
            &self.info
        }

        fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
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
                native_pdf: false,
                vision: false,
                image_limits: None,
                max_media_blocks: None,
            }
        }

        fn stream(&self, request: ModelRequest, _: AbortSignal) -> ModelStream {
            if request.tools.is_empty() || request.skip_cache_write == Some(true) {
                return helper_title_stream("interactive-test-model");
            }
            self.requests.lock().unwrap().push(request.clone());
            let idx = self.step.fetch_add(1, Ordering::SeqCst);
            let mut events = vec![ModelStreamEvent::MessageStart {
                model: "interactive-test-model".into(),
            }];
            let stop = match idx {
                0 => {
                    let input = json!({ "query": "select:exec_command" });
                    events.extend([
                        ModelStreamEvent::ToolUseStart {
                            id: "call-search".into(),
                            name: "tool_search".into(),
                            thought_signature: None,
                            tool_kind: None,
                            input_format: None,
                        },
                        ModelStreamEvent::ToolUseInputDelta {
                            id: "call-search".into(),
                            partial_json: input.to_string().into(),
                        },
                        ModelStreamEvent::ToolUseStop {
                            id: "call-search".into(),
                        },
                    ]);
                    ModelStopReason::ToolUse
                }
                1 => {
                    let input = json!({ "command": "cat", "tty": false, "yieldMs": 250 });
                    events.extend([
                        ModelStreamEvent::ToolUseStart {
                            id: "call-exec".into(),
                            name: "exec_command".into(),
                            thought_signature: None,
                            tool_kind: None,
                            input_format: None,
                        },
                        ModelStreamEvent::ToolUseInputDelta {
                            id: "call-exec".into(),
                            partial_json: input.to_string().into(),
                        },
                        ModelStreamEvent::ToolUseStop {
                            id: "call-exec".into(),
                        },
                    ]);
                    ModelStopReason::ToolUse
                }
                2 => {
                    let combined = format!("{:?} {:?}", request.system, request.messages);
                    let marker = "sessionId=";
                    let pos = combined.find(marker).unwrap_or_else(|| {
                        panic!(
                            "expected sessionId= in interactive-shell-sessions reminder; tools={:?} messages={:?}",
                            request.tools.iter().map(|t| &t.name).collect::<Vec<_>>(),
                            request.messages
                        )
                    });
                    let tail = &combined[pos + marker.len()..];
                    let sid: String = tail
                        .chars()
                        .take_while(|c| !c.is_whitespace() && *c != '(')
                        .collect();
                    let input = json!({ "sessionId": sid, "input": "\u{0004}", "yieldMs": 250 });
                    events.extend([
                        ModelStreamEvent::ToolUseStart {
                            id: "call-eof".into(),
                            name: "write_stdin".into(),
                            thought_signature: None,
                            tool_kind: None,
                            input_format: None,
                        },
                        ModelStreamEvent::ToolUseInputDelta {
                            id: "call-eof".into(),
                            partial_json: input.to_string().into(),
                        },
                        ModelStreamEvent::ToolUseStop {
                            id: "call-eof".into(),
                        },
                    ]);
                    ModelStopReason::ToolUse
                }
                _ => {
                    events.push(ModelStreamEvent::TextDelta {
                        text: "done".into(),
                    });
                    ModelStopReason::EndTurn
                }
            };
            events.push(ModelStreamEvent::MessageStop {
                stop_reason: stop,
                usage: zero_usage(),
            });
            Box::pin(futures::stream::iter(events))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let provider = Arc::new(InteractiveReminderProvider {
        info: ProviderInfo {
            name: "anthropic".into(),
            default_model: "interactive-test-model".into(),
            base_url: Some("https://api.anthropic.com".into()),
            env_key: None,
        },
        requests: Mutex::new(Vec::new()),
        step: AtomicUsize::new(0),
    });
    {
        let mut opts = agent_options(process.clone());
        opts.provider = provider.clone();
        opts.tools = Some(vec![
            create_tool_search_tool(None),
            create_exec_command_tool(),
            create_write_stdin_tool(),
        ]);
        let agent = Agent::new(opts);
        let session = agent.start_session(StartSessionOptions {
            cwd: Some(RuntimePath::from(RuntimeString::from(
                tmp.path().to_string_lossy().as_ref(),
            ))),
            config: Some(json!({
                "prewarm": false,
                "autoMemory": false,
                "autoDream": false,
                "memoryRecall": false,
                "speculativeCompaction": false
            })),
            ..Default::default()
        });

        let events: Vec<_> = session
            .run_streamed(
                Input::Text("start interactive cat and close it".into()),
                TurnOptions::default(),
            )
            .events
            .collect()
            .await;
        assert!(
            events.iter().any(|ev| matches!(
                ev,
                klaus_agent_core::types::events::EngineEvent::TurnCompleted { .. }
            )),
            "turn must complete cleanly"
        );
    }
    let _ = process.shutdown().await;

    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    let has_reminder = |req: &ModelRequest| {
        format!("{:?} {:?}", req.system, req.messages).contains("active interactive terminal session(s)")
    };
    assert!(
        !has_reminder(&requests[0]),
        "initial request before tool_search must have no interactive-shell-sessions reminder"
    );
    assert!(
        !has_reminder(&requests[1]),
        "request before exec_command must have no interactive-shell-sessions reminder"
    );
    assert!(
        has_reminder(&requests[2]),
        "request while cat is alive must carry interactive-shell-sessions reminder"
    );
    assert!(
        !has_reminder(&requests[3]),
        "request after EOT exited cat must clear interactive-shell-sessions reminder"
    );
    });
}

#[test]
fn permanently_rejected_media_is_stripped_across_steps_and_turns_without_mutating_history() {
    supervisor_runtime().block_on(async {
    enum MediaStep {
        RejectFirstImageThenCallRead(Value),
        AssertNoImageAndFinish(&'static str),
    }

    struct MediaMemoryProvider {
        info: ProviderInfo,
        image_sightings: AtomicUsize,
        requests_seen: AtomicUsize,
        steps: Mutex<VecDeque<MediaStep>>,
    }

    impl ModelProvider for MediaMemoryProvider {
        fn info(&self) -> &ProviderInfo {
            &self.info
        }

        fn capabilities(&self, _: &RuntimeString) -> ProviderCapabilities {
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

        fn stream(&self, request: ModelRequest, _: AbortSignal) -> ModelStream {
            if request.tools.is_empty() || request.skip_cache_write == Some(true) {
                return helper_title_stream("vision-model");
            }
            self.requests_seen.fetch_add(1, Ordering::SeqCst);
            let mut image_location = None;
            for (msg_idx, msg) in request.messages.iter().enumerate() {
                if let Message::User(u) = msg {
                    for (blk_idx, blk) in u.content.iter().enumerate() {
                        if matches!(blk, ContentBlock::Image(_)) {
                            image_location = Some((msg_idx, blk_idx));
                        }
                    }
                }
            }
            if let Some((msg_idx, blk_idx)) = image_location {
                self.image_sightings.fetch_add(1, Ordering::SeqCst);
                let err = ProviderError {
                    kind: ProviderErrorKind::InvalidRequest,
                    status: Some(400),
                    message: format!(
                        "messages.{msg_idx}.content.{blk_idx}.image: Could not process image"
                    )
                    .into(),
                    code: None,
                    error_type: Some("invalid_request_error".into()),
                    media_origins: Some(vec![ProviderMediaOrigin {
                        wire_message_index: msg_idx,
                        wire_content_index: blk_idx,
                        wire_output_index: None,
                        message_index: msg_idx,
                        content_index: Some(blk_idx),
                        output_index: None,
                        extra_user_blocks: false,
                    }]),
                    media_repair_complete: false,
                    credential_recovery: None,
                    retry_after_ms: None,
                    request_id: None,
                };
                return Box::pin(futures::stream::iter([ModelStreamEvent::Error {
                    error: err,
                }]));
            }

            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| {
                    panic!(
                        "unexpected extra request #{}: messages={:?}",
                        self.requests_seen.load(Ordering::SeqCst),
                        request.messages
                    )
                });
            let mut events = vec![ModelStreamEvent::MessageStart {
                model: "vision-model".into(),
            }];
            let stop = match step {
                MediaStep::RejectFirstImageThenCallRead(input) => {
                    events.extend([
                        ModelStreamEvent::ToolUseStart {
                            id: "read-1".into(),
                            name: "read".into(),
                            thought_signature: None,
                            tool_kind: None,
                            input_format: None,
                        },
                        ModelStreamEvent::ToolUseInputDelta {
                            id: "read-1".into(),
                            partial_json: input.to_string().into(),
                        },
                        ModelStreamEvent::ToolUseStop { id: "read-1".into() },
                    ]);
                    ModelStopReason::ToolUse
                }
                MediaStep::AssertNoImageAndFinish(reply) => {
                    events.push(ModelStreamEvent::TextDelta {
                        text: reply.into(),
                    });
                    ModelStopReason::EndTurn
                }
            };
            events.push(ModelStreamEvent::MessageStop {
                stop_reason: stop,
                usage: zero_usage(),
            });
            Box::pin(futures::stream::iter(events))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let note_path = tmp.path().join("note.txt");
    std::fs::write(&note_path, "local fallback content\n").unwrap();

    let process = RuntimeProcessContext::initialize(process_supervisor()).unwrap();
    let provider = Arc::new(MediaMemoryProvider {
        info: ProviderInfo {
            name: "anthropic".into(),
            default_model: "vision-model".into(),
            base_url: Some("https://api.anthropic.com".into()),
            env_key: None,
        },
        image_sightings: AtomicUsize::new(0),
        requests_seen: AtomicUsize::new(0),
        steps: Mutex::new(VecDeque::from([
            MediaStep::RejectFirstImageThenCallRead(json!({
                "path": note_path.to_string_lossy().to_string()
            })),
            MediaStep::AssertNoImageAndFinish("turn-1-complete"),
            MediaStep::AssertNoImageAndFinish("turn-2-complete"),
        ])),
    });
    {
        let mut opts = agent_options(process.clone());
        opts.provider = provider.clone();
        opts.tools = Some(vec![create_read_tool()]);
        let agent = Agent::new(opts);
        let session = agent.start_session(StartSessionOptions {
            cwd: Some(RuntimePath::from(RuntimeString::from(
                tmp.path().to_string_lossy().as_ref(),
            ))),
            config: Some(json!({
                "prewarm": false,
                "autoMemory": false,
                "autoDream": false,
                "memoryRecall": false,
                "speculativeCompaction": false
            })),
            ..Default::default()
        });

        // Turn 1: user attaches a corrupt/oversized image; step 1 retries once, calls Read, then step 2 runs.
        let _: Vec<_> = session
            .run_streamed(
                Input::Parts(vec![
                    UserContentPart::Image {
                        mime_type: "image/png".into(),
                        base64: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=".into(),
                        source_path: None,
                    },
                    UserContentPart::Text {
                        text: "inspect this image and read note.txt".into(),
                        harness_envelope: None,
                    },
                ]),
                TurnOptions::default(),
            )
            .events
            .collect()
            .await;

        // Turn 2: follow-up turn on the same session must NOT re-upload the rejected image!
        let turn2_events: Vec<_> = session
            .run_streamed(
                Input::Text("follow up question".into()),
                TurnOptions::default(),
            )
            .events
            .collect()
            .await;
        assert!(turn2_events.iter().any(|ev| matches!(
            ev,
            klaus_agent_core::types::events::EngineEvent::TurnCompleted { .. }
        )));

        assert_eq!(
            provider.image_sightings.load(Ordering::SeqCst),
            1,
            "rejected image must be sent only once across step 2 and turn 2"
        );
        // 1 failed attempt + 1 healed step-1 attempt + 1 step-2 attempt + 1 turn-2 attempt = 4 total calls.
        assert_eq!(provider.requests_seen.load(Ordering::SeqCst), 4);
        assert!(
            session.visible_history().iter().any(|msg| matches!(
                msg,
                Message::User(u) if u.content.iter().any(|b| matches!(b, ContentBlock::Image(_)))
            )),
            "durable user history must retain the original ImageBlock"
        );
    }
    let _ = process.shutdown().await;
    });
}

#[tokio::test]
async fn provider_error_classification_and_bounded_error_body_stream() {
    // 1. Bedrock throttling outranks `too many tokens` prompt-length regex on HTTP 400.
    let bedrock = classify_error(&RawProviderError {
        status: Some(400),
        message: "ThrottlingException: Too many tokens, please wait before trying again.".into(),
        ..Default::default()
    });
    assert_eq!(bedrock.kind, ProviderErrorKind::RateLimit);

    let prefixed_throttle = classify_error(&RawProviderError {
        status: Some(400),
        message: "InvokeModel failed: throttling error: Too many tokens per minute".into(),
        ..Default::default()
    });
    assert_eq!(prefixed_throttle.kind, ProviderErrorKind::RateLimit);

    // 2. Nested `error.details.error_code = spend_limit_reached` extracts and classifies as terminal Quota even on HTTP 429.
    let nested_payload = runtime_json::parse(&RuntimeString::from(
        json!({
            "error": {
                "type": "rate_limit_error",
                "message": "Monthly spend limit reached for this workspace.",
                "details": {
                    "error_code": "spend_limit_reached"
                }
            }
        })
        .to_string(),
    ))
    .unwrap();
    let extracted = extract_nested_error_code(&nested_payload);
    assert_eq!(extracted.as_deref(), Some("spend_limit_reached"));
    let spend_err = classify_error(&RawProviderError {
        status: Some(429),
        code: extracted,
        body_type: Some("rate_limit_error".into()),
        message: "Monthly spend limit reached for this workspace.".into(),
        ..Default::default()
    });
    assert_eq!(spend_err.kind, ProviderErrorKind::Quota);

    // 3. `decoded body exceeds N bytes` on HTTP 400 classifies as RequestTooLarge.
    let decoded_exceeds = classify_error(&RawProviderError {
        status: Some(400),
        body_type: Some("invalid_request_error".into()),
        message: "invalid_request_error: decoded body exceeds 10485760 bytes".into(),
        ..Default::default()
    });
    assert_eq!(decoded_exceeds.kind, ProviderErrorKind::RequestTooLarge);

    // 4. Non-2xx error body reader stops pulling chunks after 64 KiB.
    let pulled = Arc::new(AtomicUsize::new(0));
    let pulled_ref = pulled.clone();
    let huge_stream = futures::stream::iter((0..32usize).map(move |_| {
        pulled_ref.fetch_add(1, Ordering::SeqCst);
        Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(vec![b'A'; 16 * 1024]))
    }));
    let bounded: String = read_bounded_body_stream(huge_stream, MAX_ERROR_BODY_BYTES).await;
    assert!(
        bounded.len() <= MAX_ERROR_BODY_BYTES + 64,
        "bounded error body exceeded cap: {}",
        bounded.len()
    );
    assert!(bounded.ends_with("…[error body truncated]"));
    assert!(
        pulled.load(Ordering::SeqCst) <= 5,
        "stream should stop reading right after 64 KiB instead of draining all 32 chunks"
    );
}

#[test]
fn macos_container_exclusions_apply_only_to_broad_ancestor_searches() {
    let home = Path::new("/Users/alice");
    assert_eq!(
        macos_container_exclude_args_for_paths(&[home], Some(home), true),
        vec![
            RuntimeString::from("--glob"),
            RuntimeString::from("!**/Library/Containers/"),
            RuntimeString::from("--glob"),
            RuntimeString::from("!**/Library/Group Containers/"),
        ]
    );
    assert_eq!(
        macos_container_exclude_args_for_paths(&[Path::new("/")], Some(home), true).len(),
        4
    );
    assert!(
        macos_container_exclude_args_for_paths(
            &[Path::new("/Users/alice/workspace/project")],
            Some(home),
            true,
        )
        .is_empty(),
        "ordinary project searches must not add container exclusions"
    );
    assert!(
        macos_container_exclude_args_for_paths(
            &[Path::new("/Users/alice/Library/Containers")],
            Some(home),
            true,
        )
        .is_empty(),
        "explicit container directory searches must not exclude themselves"
    );
    assert!(
        macos_container_exclude_args_for_paths(&[home], Some(home), false).is_empty(),
        "non-macOS platforms must not add macOS container exclusions"
    );
}
