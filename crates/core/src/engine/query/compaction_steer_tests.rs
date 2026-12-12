//! A steer admitted by the summary callback must be present in the next provider request.
use super::*;

#[tokio::test]
async fn user_input_arriving_during_compaction_is_in_the_first_following_request() {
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
    let mut params = mk_params(overflow_history(), Vec::new());
    params.config.auto_compact_window = Some(32);
    params.message_queue = Some(queue.clone());
    params.on_compaction = Some(immediate_compaction_observer({
        let queue = queue.clone();
        move |_record| {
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
    let requests = requests.lock().unwrap();
    let first = requests.first().expect("request after compaction");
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
