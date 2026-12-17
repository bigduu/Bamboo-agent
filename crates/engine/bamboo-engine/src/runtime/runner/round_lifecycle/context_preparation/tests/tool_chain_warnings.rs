use super::*;
use crate::session_app::truncation::unresolved_tool_call_ids;
use bamboo_compression::MessageSegmenter;
use bamboo_domain::pending_permission_occurrence;
use tracing::instrument::WithSubscriber;

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn call(id: &str, name: &str) -> ToolCall {
    ToolCall {
        id: id.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: r#"{"path":"private-argument"}"#.into(),
        },
    }
}

fn reload(session: &Session) -> Session {
    serde_json::from_slice(&serde_json::to_vec(session).unwrap()).unwrap()
}

async fn prepare(session: &mut Session) -> Vec<Message> {
    let id = session.id.clone();
    let config = AgentLoopConfig {
        model_name: Some("test-model".into()),
        ..Default::default()
    };
    prepare_round_context(session, &config, "test-model", &id, &[], &noop_llm(), None)
        .await
        .unwrap()
        .prepared_context
        .messages
}

#[tokio::test]
async fn historical_gap_warns_once_across_segmentation_preparation_and_reload() {
    // With a single registered dispatch, tracing-core can cache the default
    // of an unrelated thread. Keep a second disabled dispatch alive for the
    // capture without installing a global subscriber.
    let _inactive = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || writer.clone())
        .finish();
    async {
        tracing::callsite::rebuild_interest_cache();
        for (session_id, second_id, reverse) in [
            ("gap-a", "missing-2", false),
            ("gap-a", "missing-2", true),
            ("gap-b", "missing-2", false),
            ("gap-a", "missing-3", false),
        ] {
            let mut session = Session::new(session_id, "test-model");
            let mut calls = vec![
                call("known", "Read"),
                call("missing-1", "Write"),
                call(second_id, "Edit"),
            ];
            if reverse {
                calls.swap(1, 2);
            }
            session.messages = vec![
                Message::user("please inspect"),
                Message::assistant("keep this", Some(calls)),
                Message::tool_result("known", "result one"),
                Message::assistant("next", Some(vec![call("later", "Lookup")])),
                Message::tool_result("later", "result two"),
                Message::assistant("finished", None),
            ];
            if reverse {
                // Rebuild from a thread without this test's subscriber after
                // the first gap has registered the shared warning callsite.
                std::thread::spawn(tracing::callsite::rebuild_interest_cache)
                    .join()
                    .unwrap();
                // An unrelated orphan result must not re-arm the same missing calls.
                session
                    .messages
                    .push(Message::tool_result("orphan-id", "private-result"));
            }
            for _ in 0..3 {
                let mut saved = reload(&session);
                let original = serde_json::to_vec(&saved.messages).unwrap();
                let segments = MessageSegmenter::new().segment(saved.messages.clone());
                assert_eq!(segments[1].get_missing_results().len(), 2);
                let wire = prepare(&mut saved).await;
                let ids: Vec<_> = wire
                    .iter()
                    .flat_map(|m| m.tool_calls.iter().flatten())
                    .map(|c| c.id.as_str())
                    .collect();
                assert_eq!(ids, ["known", "later"]);
                let results: Vec<_> = wire
                    .iter()
                    .filter_map(|m| m.tool_call_id.as_deref())
                    .collect();
                assert_eq!(results, ids);
                for content in ["keep this", "result one", "next", "result two", "finished"] {
                    assert!(wire.iter().any(|m| m.content == content));
                }
                assert_eq!(serde_json::to_vec(&saved.messages).unwrap(), original);
            }
        }
    }
    .with_subscriber(subscriber)
    .await;

    let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let warnings: Vec<_> = output
        .lines()
        .filter(|line| line.contains("missing-") || line.contains("malformed tool chains"))
        .collect();
    assert_eq!(warnings.len(), 3, "{output}");
    assert!(warnings[0].contains("gap-a") && warnings[0].contains("missing-2"));
    assert!(warnings[1].contains("gap-b") && warnings[1].contains("missing-2"));
    assert!(warnings[2].contains("gap-a") && warnings[2].contains("missing-3"));
    for line in warnings {
        assert!(line.contains("missing-1") && line.contains("Write") && line.contains("Edit"));
        assert!(!line.contains("Lookup") && !line.contains("Read"));
    }
    assert_eq!(output.matches("orphan-id").count(), 1, "{output}");
    assert!(!output.contains("private-argument"));
    assert!(!output.contains("private-result"));
}

#[tokio::test]
async fn preparation_preserves_live_approval_and_unresolved_mutation_on_reload() {
    let mut session = Session::new("gap-pending", "test-model");
    session.messages = vec![
        Message::user("update"),
        Message::assistant(
            "waiting",
            Some(vec![call("approval", "Write"), call("interrupted", "Edit")]),
        ),
        Message::tool_result(
            "approval",
            r#"{"permission_request":{"request_generation":"gen-1"}}"#,
        ),
    ];
    session.set_pending_question(
        "approval".into(),
        "Write".into(),
        "Allow?".into(),
        vec!["yes".into(), "no".into()],
        false,
    );
    let owner = pending_permission_occurrence(&session).unwrap();
    let mut saved = reload(&session);
    for _ in 0..2 {
        let wire = prepare(&mut saved).await;
        assert!(unresolved_tool_call_ids(&wire).is_empty());
        saved = reload(&saved);
        assert_eq!(saved.pending_question, session.pending_question);
        assert_eq!(pending_permission_occurrence(&saved).as_ref(), Some(&owner));
        assert_eq!(
            unresolved_tool_call_ids(&saved.messages),
            ["interrupted".to_owned()].into()
        );
        assert_eq!(
            serde_json::to_vec(&saved.messages).unwrap(),
            serde_json::to_vec(&session.messages).unwrap()
        );
    }
}
