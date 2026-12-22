//! 20261222: a failed goal read after turn/submit left the client running and
//! the idle guard immediately scheduled the same read again. Exercise the
//! named facade here because the core regression suite cannot link the server.

use super::*;
use klaus_agent_core::goal::store;

#[tokio::test]
async fn goal_read_failure_settles_the_accepted_turn_once_and_allows_resend() {
    let _serial = GOAL_CONFIG_LOCK.lock().await;
    let root = tempfile::tempdir().unwrap();
    let _config = ConfigGuard::new(root.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let agent = make_agent_with_call_model_and_config(
        Box::new(move |_, _| {
            observed.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures::stream::iter(text_turn("recovered")))
        }),
        Some(json!({"goal":true,"prewarm":false,"autoMemory":false,"autoDream":false})),
    );
    let (mut client, _store, _agent, session) = controlled_goal_client_with_agent_events(
        root.path(),
        Arc::new(InstructionFlushControl::new()),
        agent,
        true,
    )
    .await;
    for (id, method) in [(3, "session/prepare"), (4, "session/subscribe")] {
        client
            .send(json!({"id":id,"method":method,"params":{"sessionId":session}}))
            .await;
        let (reply, _) = client.response_for(id).await;
        assert!(reply.get("error").is_none(), "{reply}");
    }
    let submit = |id: u64, submission: &str| {
        json!({
            "id":id,"method":"turn/submit","params":{"sessionId":session,
            "submissionId":submission,"mode":"start-if-idle","input":"hello"}
        })
    };
    let db = root.path().join("goals.sqlite3");
    store::testing_execute("PRAGMA user_version = 999999")
        .await
        .unwrap();
    for (id, submission, reason) in [
        (5, "incompatible", "Update Klaus"),
        (6, "unavailable", "Restart Klaus"),
    ] {
        client.send(submit(id, submission)).await;
        let mut acknowledged = false;
        let mut failed = false;
        let mut idle = false;
        for _ in 0..32 {
            let frame = client.next_message().await;
            if frame["id"] == id {
                assert_eq!(frame["result"]["status"], "started", "{frame}");
                acknowledged = true;
            }
            match frame["method"].as_str() {
                Some("session/statusChanged") if frame["params"]["status"]["type"] == "idle" => {
                    idle = true
                }
                Some("turn/failed") => {
                    assert!(!failed);
                    assert_eq!(frame["params"]["submissionId"], submission);
                    let error = &frame["params"]["detail"]["error"];
                    assert_eq!(error["code"], "internal");
                    let text = error["message"].as_str().unwrap();
                    assert!(text.contains(reason), "{text}");
                    assert!(!text.contains(root.path().to_str().unwrap()));
                    failed = true;
                }
                Some("turn/started" | "turn/completed") => panic!("unexpected turn: {frame}"),
                _ => {}
            }
            if acknowledged && failed && idle {
                break;
            }
        }
        assert!(acknowledged && failed && idle);
        // Any retry storm, including an untracked automatic submission, fails
        // promptly without accumulating an unbounded event backlog.
        let until = tokio::time::Instant::now() + Duration::from_millis(150);
        while let Ok(frame) = tokio::time::timeout_at(until, client.next_message()).await {
            assert_ne!(frame["method"], "turn/failed", "{frame}");
            assert!(frame.pointer("/params/event/error").is_none(), "{frame}");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        if id == 5 {
            std::fs::rename(&db, root.path().join("future.sqlite3")).unwrap();
            std::fs::create_dir(&db).unwrap();
        }
    }
    std::fs::remove_dir(&db).unwrap();
    client.send(submit(7, "retry")).await;
    let (reply, frames) = client.response_for(7).await;
    assert_eq!(reply["result"]["status"], "started", "{reply}");
    wait_for_goal_completion(&mut client, frames, "recovered").await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    client.close().await;
}
