//! A steer admitted by the summary callback must be present in the next provider request.
use super::*;

#[tokio::test]
async fn unexpected_compaction_panic_reports_one_safe_terminal_error() {
    let mut deps = deps_with(scripted_call_model(vec![]));
    deps.compactor = Arc::new(ReviewBudgetCompactor {
        mode: 0,
        attempts: Arc::new(AtomicUsize::new(0)),
    });
    let mut params = mk_params(overflow_history(), Vec::new());
    params.config.auto_compact_window = Some(32);
    params.on_compaction = Some(immediate_compaction_observer(|_| {
        panic!("private diagnostic from the compaction observer")
    }));
    let events: Vec<_> = crate::engine::query::query_isolated(params, deps)
        .collect()
        .await;
    let failures: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            EngineEvent::TurnFailed { error, .. } => Some(error),
            _ => None,
        })
        .collect();
    assert_eq!(failures.len(), 1);
    assert_eq!(
        failures[0].message,
        "An internal error interrupted this turn."
    );
    assert!(failures[0].cause.is_none());
}

#[tokio::test]
async fn user_input_arriving_during_compaction_is_in_the_first_following_request() {
    check_compaction_inputs(false).await;
}

#[tokio::test]
async fn shell_completion_and_user_input_survive_compaction_without_tool_results() {
    check_compaction_inputs(true).await;
}

async fn check_compaction_inputs(with_completion: bool) {
    let queue = Arc::new(MessageQueue::new());
    let requests = Arc::new(Mutex::new(Vec::<ModelRequest>::new()));
    let mut deps = deps_with(Box::new({
        let requests = requests.clone();
        move |request: ModelRequest, _signal: AbortSignal| -> ModelStream {
            requests.lock().unwrap().push(request);
            Box::pin(futures::stream::iter(vec![
                ev::message_start(None),
                ev::text("done"),
                ev::stop(None, None),
            ]))
        }
    }));
    deps.compactor = Arc::new(ReviewBudgetCompactor {
        mode: 0,
        attempts: Arc::new(AtomicUsize::new(0)),
    });
    let mut history = overflow_history();
    if with_completion {
        for i in 0..100 {
            let mut pair = overflow_history();
            if let [Message::User(user), Message::Assistant(reply), _] = &mut pair[..] {
                user.uuid = format!("user-{i}").into();
                reply.uuid = format!("reply-{i}").into();
            }
            history.splice(0..0, pair.into_iter().take(2));
        }
    }
    let mut params = mk_params(history, Vec::new());
    let persisted = Arc::new(Mutex::new(Vec::new()));
    let sink = persisted.clone();
    params.on_message = Some(immediate_message_observer(move |message| {
        sink.lock().unwrap().push(message);
    }));
    params.config.auto_compact_window = Some(32);
    params.message_queue = Some(queue.clone());
    params.on_compaction = Some(immediate_compaction_observer({
        let queue = queue.clone();
        move |_record| {
            if with_completion {
                queue
                    .enqueue_pending_notification(QueuedMessage {
                        trigger_turn: None,
                        value: QueuedValue::Blocks(vec![ContentBlock::Text(TextBlock {
                            text: "Background shell finished".into(),
                            citations: None,
                            harness_envelope: Some(
                                crate::schemas::content::HarnessEnvelope::SystemReminder,
                            ),
                            message_id: None,
                            phase: None,
                        })]),
                        mode: "task-notification".into(),
                        priority: Some(QueuePriority::Next),
                        uuid: Some("shell-completion".into()),
                        session_id: Some("thread-queue-test".into()),
                        is_meta: Some(true),
                        origin: Some("background-shell".into()),
                        agent_id: None,
                        correlation_id: None,
                        pdf_bytes: 0,
                        pdf_documents: 0,
                        delivery: None,
                        display_metadata: None,
                    })
                    .unwrap();
            }
            queue
                .enqueue(QueuedMessage {
                    trigger_turn: None,
                    value: QueuedValue::Text("NEW_USER_STEER".into()),
                    mode: "prompt".into(),
                    priority: Some(QueuePriority::Next),
                    uuid: Some("during-compact".into()),
                    session_id: Some("thread-queue-test".into()),
                    is_meta: None,
                    origin: Some("user".into()),
                    agent_id: None,
                    correlation_id: Some("compact-steer".into()),
                    pdf_bytes: 0,
                    pdf_documents: 0,
                    delivery: Some(crate::engine::message_queue::SteerDelivery::User),
                    display_metadata: None,
                })
                .unwrap();
        }
    }));
    let events: Vec<_> = crate::engine::query::query_isolated(params, deps)
        .collect()
        .await;
    assert!(
        events
            .iter()
            .any(|event| matches!(event, EngineEvent::Compaction { .. })),
        "{events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, EngineEvent::TurnFailed { .. })),
        "{events:?}"
    );
    let requests = requests.lock().unwrap();
    let first = requests.first().expect("request after compaction");
    if with_completion {
        for messages in [&first.messages[..], &persisted.lock().unwrap()[..]] {
            let inputs: Vec<_> = messages
                .iter()
                .filter_map(|message| match message {
                    Message::User(user)
                        if user.uuid == "shell-completion" || user.uuid == "during-compact" =>
                    {
                        Some(user)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(inputs.len(), 2);
            assert_eq!(inputs[0].uuid, "shell-completion");
            assert_eq!(inputs[0].is_meta, Some(true));
            assert!(
                matches!(&inputs[0].content[..], [ContentBlock::Text(text)] if text.harness_envelope == Some(crate::schemas::content::HarnessEnvelope::SystemReminder) && text.text == "Background shell finished")
            );
            assert_eq!(inputs[1].uuid, "during-compact");
        }
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, EngineEvent::InputApplied { .. }))
                .count(),
            2
        );
    }
    assert!(
        first
            .messages
            .iter()
            .any(|message| matches!(message, Message::User(user) if user.uuid == "during-compact")),
        "the first request omitted the newly admitted steer"
    );
    assert_eq!(
        first
            .messages
            .iter()
            .filter(
                |message| matches!(message,Message::User(user) if user.uuid == "during-compact")
            )
            .count(),
        1
    );
    assert!(
        queue.admitted_snapshot().is_empty(),
        "the applied input was not durably consumed"
    );
}
