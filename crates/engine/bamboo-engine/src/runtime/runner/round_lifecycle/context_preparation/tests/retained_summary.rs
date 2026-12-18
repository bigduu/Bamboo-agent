use super::*;
use bamboo_domain::{CompressionEvent, CompressionEventKind, ConversationSummary};

fn supervisor_with_gap() -> Session {
    let mut session = retrieval_window_session(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID);
    session.authority_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
        incarnation_id: uuid::Uuid::new_v4(),
    };
    let event = CompressionEvent::new(
        3,
        1,
        85.,
        40.,
        12,
        CompressionTriggerType::Auto,
        2.,
        None,
        0,
    );
    for row in &mut session.messages[1..3] {
        row.compressed = true;
        row.compressed_by_event_id = Some(event.id.clone());
    }
    session.compression_events.push(event);
    session.conversation_summary = Some(ConversationSummary::new(
        "Keep supervisor decision A17",
        3,
        12,
    ));
    assert_eq!(
        session.validate_compaction_correlations(),
        Err("incomplete source history")
    );
    session
}

#[tokio::test]
async fn retrieval_window_retains_supervisor_summary_across_archives_and_reload() {
    use super::super::super::stream_execution::{execute_llm_stream, LlmStreamFrame};
    let mut session = supervisor_with_gap();
    let id = session.id.clone();
    let original = serde_json::to_value(&session.conversation_summary).unwrap();
    let prefix = serde_json::to_value(&session.messages[..3]).unwrap();
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    let config = retrieval_window_config(persistence);
    let tools = [retrieval_history_tool_schema()];
    let (llm, requests) = prompt_capture_llm();
    for round in 1..=2 {
        session.add_message(Message::user(format!("Continue with request {round}")));
        // Dispatch also checkpoints provider continuity between these rounds.
        let prior_saves = checkpoints.lock().unwrap().len();
        let prepared =
            prepare_round_context(&mut session, &config, "test-model", &id, &tools, &llm, None)
                .await
                .expect("an incomplete old summary must not stop Supervisor dispatch");
        assert!(!prepared.prepared_context.truncation_occurred);
        assert_eq!(checkpoints.lock().unwrap().len(), prior_saves + 1);
        assert_eq!(session.compression_events.len(), round + 1);
        let event = session.compression_events.last().unwrap();
        assert_eq!(event.kind, CompressionEventKind::RetrievalWindow);
        assert!(!event.rebuilt_from_history);
        assert!(event.messages_compressed > 0);
        assert_eq!(
            session
                .messages
                .iter()
                .filter(|row| row.compressed_by_event_id.as_ref() == Some(&event.id))
                .count(),
            event.messages_compressed
        );
        assert_eq!(
            serde_json::to_value(&session.conversation_summary).unwrap(),
            original
        );
        assert_eq!(
            serde_json::to_value(&session.messages[..3]).unwrap(),
            prefix
        );
        assert!(session.reopened_compaction_history().is_err());
        let (event_tx, _event_rx) = mpsc::channel(32);
        execute_llm_stream(
            &mut session,
            &config,
            &llm,
            &prepared.prepared_context,
            &tools,
            &LlmStreamFrame {
                event_tx: &event_tx,
                cancel_token: &CancellationToken::new(),
                session_id: &id,
                model: "test-model",
                provider_name: None,
                provider_type: None,
                reasoning_effort: None,
                output_limit_recovery: None,
                budget: &prepared.budget,
                observation_progress_hint: None,
                prompt_memory_exposure: None,
            },
        )
        .await
        .unwrap();
        {
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), round);
            let wire = requests.last().unwrap();
            assert_eq!(
                wire.iter()
                    .filter(|row| row.content.contains("Keep supervisor decision A17"))
                    .count(),
                1
            );
            assert!(wire
                .iter()
                .any(|row| row.id == session.messages.last().unwrap().id));
            assert!(!wire.iter().any(|row| row.id == session.messages[1].id));
        }
        session = serde_json::from_value(serde_json::to_value(&session).unwrap()).unwrap();
        if round == 1 {
            session.messages.extend(
                retrieval_window_session("next")
                    .messages
                    .into_iter()
                    .skip(1),
            );
        }
    }
}

#[tokio::test]
async fn retrieval_window_retains_summary_without_writing_below_pressure() {
    let mut session = supervisor_with_gap();
    session.messages.truncate(3);
    session.add_message(Message::user("continue"));
    let before = serde_json::to_value(&session).unwrap();
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    let config = retrieval_window_config(persistence);
    let (llm, calls) = recording_llm();
    let id = session.id.clone();
    let prepared = prepare_round_context(
        &mut session,
        &config,
        "test-model",
        &id,
        &[retrieval_history_tool_schema()],
        &llm,
        None,
    )
    .await
    .unwrap();
    assert!(prepared
        .prepared_context
        .messages
        .iter()
        .any(|row| row.content.contains("Keep supervisor decision A17")));
    assert_eq!(serde_json::to_value(&session).unwrap(), before);
    assert!(checkpoints.lock().unwrap().is_empty());
    assert!(calls.lock().unwrap().is_empty());
}

#[test]
fn retrieval_window_retains_only_an_identifiable_summary_with_a_count_gap() {
    let mut session = supervisor_with_gap();
    assert!(session.can_retain_summary_for_retrieval());
    session.compression_events[0].kind = CompressionEventKind::MessageSummary;
    assert!(session.can_retain_summary_for_retrieval());
    session.messages[1].compressed_by_event_id = None;
    assert!(!session.can_retain_summary_for_retrieval());
    session.messages[1].compressed_by_event_id = Some("unknown".into());
    assert!(!session.can_retain_summary_for_retrieval());
    session.messages[1].compressed_by_event_id = Some(session.compression_events[0].id.clone());
    session.compression_events[0].messages_compressed = 2;
    assert!(!session.can_retain_summary_for_retrieval());
    session.conversation_summary.as_mut().unwrap().message_count = 2;
    assert!(!session.can_retain_summary_for_retrieval());
    assert!(session.reopened_compaction_history().is_ok());
    session.messages.remove(1);
    assert!(session.can_retain_summary_for_retrieval());
    session
        .conversation_summary
        .as_mut()
        .unwrap()
        .content
        .clear();
    assert!(!session.can_retain_summary_for_retrieval());
}

#[tokio::test]
async fn retrieval_window_manual_switch_keeps_incomplete_summary_but_reopens_complete_history() {
    for complete in [false, true] {
        let mut session = supervisor_with_gap();
        if complete {
            session.compression_events[0].messages_compressed = 2;
            session.conversation_summary.as_mut().unwrap().message_count = 2;
        }
        let (persistence, _) = RetrievalCheckpointPersistence::succeeding();
        let mut config = retrieval_window_config(persistence);
        config.persistence = None;
        let (llm, calls) = recording_llm();
        assert!(super::super::stage_user_context_compaction(
            &mut session,
            &config,
            "test-model",
            &[retrieval_history_tool_schema()],
            &llm
        )
        .await
        .unwrap());
        assert_eq!(session.conversation_summary.is_none(), complete);
        assert_eq!(
            session
                .compression_events
                .last()
                .unwrap()
                .rebuilt_from_history,
            complete
        );
        assert_eq!(session.reopened_compaction_history().is_ok(), complete);
        assert!(calls.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn project_manager_uses_default_retrieval_window_with_an_incomplete_summary() {
    let mut manager = supervisor_with_gap();
    manager.id = "project-manager".into();
    manager.authority_identity = Default::default();
    manager.set_project_id_meta(bamboo_domain::ProjectId::new().to_string());
    manager.metadata.insert(
        bamboo_domain::session::PROJECT_MANAGER_SESSION_HINT.into(),
        manager.id.clone(),
    );
    assert!(manager.is_project_manager_session());
    assert!(manager.allows_model_tool_execution("session_history_current"));
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    let mut config = retrieval_window_config(persistence);
    config.context_management = ContextManagementConfig::default();
    assert_eq!(
        config.context_management.strategy,
        ContextManagementStrategy::RetrievalWindow
    );
    let (llm, calls) = recording_llm();
    let id = manager.id.clone();
    manager.add_message(Message::user("Continue managing the project"));
    let prepared = prepare_round_context(
        &mut manager,
        &config,
        "test-model",
        &id,
        &[retrieval_history_tool_schema()],
        &llm,
        None,
    )
    .await
    .unwrap();
    assert_eq!(checkpoints.lock().unwrap().len(), 1);
    assert_eq!(
        manager.compression_events.last().unwrap().kind,
        CompressionEventKind::RetrievalWindow
    );
    assert!(prepared
        .prepared_context
        .messages
        .iter()
        .any(|row| row.content.contains("Keep supervisor decision A17")));
    assert!(calls.lock().unwrap().is_empty());
}
