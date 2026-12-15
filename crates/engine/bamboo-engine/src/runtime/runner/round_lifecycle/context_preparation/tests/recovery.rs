use super::*;
use crate::runtime::context_compaction::{BackgroundMessageSummaries, ContextCompactions};
use std::time::Duration;

#[test]
fn summary_reasoning_rejections_require_a_specific_diagnostic() {
    use super::super::super::summary_reasoning_rejected;
    use bamboo_compression::BudgetError;

    let rejected = |message: &str| {
        summary_reasoning_rejected(&BudgetError::SummaryGenerationError(message.into()))
    };
    assert!(rejected("Gemini does not support reasoning effort none"));
    assert!(rejected(
        r#"API error 400: {"error":{"param":"reasoning.effort","code":"unsupported_value"}}"#
    ));
    assert!(rejected("Unsupported parameter: 'reasoning_effort'"));
    assert!(!rejected(
        r#"{"error":{"param":"messages","message":"invalid value for messages with reasoning_effort=low"}}"#
    ));
    for param in [
        "thinking.type",
        "output_config.effort",
        "generationConfig.thinkingConfig.thinkingLevel",
    ] {
        assert!(rejected(
            &serde_json::json!({"error":{"param":param,"code":"unsupported_value"}}).to_string()
        ));
    }
    assert!(!rejected("provider timeout for reasoning_effort=none"));
    assert!(!rejected("invalid value for temperature"));
}

fn statuses(rx: &mut mpsc::Receiver<AgentEvent>) -> Vec<String> {
    std::iter::from_fn(|| rx.try_recv().ok())
        .filter_map(|event| match event {
            AgentEvent::ContextCompressionStatus { status, .. } => Some(status),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn full_automatic_summary_stops_at_the_round_deadline() {
    let started = Arc::new(tokio::sync::Notify::new());
    let provider = Arc::new(PendingSummaryProvider {
        started: started.clone(),
        dropped: Arc::new(tokio::sync::Notify::new()),
        failure: None,
    });
    let mut config = bounded_compression_config(provider);
    let compactions = ContextCompactions::default();
    config.context_compactions = Some(compactions.clone());
    let id = "review-full";
    let mut session = bounded_compression_session(id);
    session.force_manual_compression = None;
    let before = archive_state(&session);
    let cancel = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(32);
    let main = noop_llm();
    {
        let round = prepare_round_context(
            &mut session,
            &config,
            "main-model-763",
            id,
            &[],
            &main,
            Some((&tx, &cancel)),
        );
        tokio::pin!(round);
        tokio::select! {
            result = &mut round => panic!("round ended early {:?} {:?}",result.err(),statuses(&mut rx)),
            result = tokio::time::timeout(Duration::from_secs(10),started.notified()) => result.unwrap()
        }
        tokio::time::pause();
        let _ = tokio::time::timeout(Duration::from_secs(301), &mut round)
            .await
            .expect("automatic full summary must not wait past five minutes");
        assert!(compactions.current(id).is_none());
        let events = statuses(&mut rx);
        assert_eq!(
            events.last().map(String::as_str),
            Some("failed_summary_deadline")
        );
    }
    assert_eq!(archive_state(&session), before);
}

#[tokio::test]
async fn automatic_model_failure_keeps_a_fitting_request() {
    for failure in [
        BoundedFailureMode::Call(1),
        BoundedFailureMode::Empty,
        BoundedFailureMode::Reduce,
    ] {
        let (provider, _) = bounded_compression_llm(failure);
        let config = message_summary_config(provider);
        let mut session = automatic_message_summary_session();
        let before = archive_state(&session);
        let (tx, mut rx) = mpsc::channel(128);
        for _ in 1..=2 {
            let result = prepare_round_context(
                &mut session,
                &config,
                "test-model",
                "message-summary-1827",
                &[],
                &noop_llm(),
                Some((&tx, &CancellationToken::new())),
            )
            .await;
            let prepared = result.expect("a complete original request can proceed");
            assert!(!prepared.prepared_context.truncation_occurred);
            let events = statuses(&mut rx);
            if events.last().is_some_and(|s| s.starts_with("failed")) {
                assert_eq!(archive_state(&session), before);
            }
        }
    }
}

#[tokio::test]
async fn background_failure_is_visible_without_blocking_chat() {
    let summary = Arc::new(GatedBackgroundSummary {
        output: "",
        ..Default::default()
    });
    let mut config = message_summary_config(summary.clone());
    let jobs = BackgroundMessageSummaries::default();
    let compactions = ContextCompactions::default();
    let (persistence, _) = RetrievalCheckpointPersistence::succeeding();
    config.background_message_summaries = Some(jobs.clone());
    config.context_compactions = Some(compactions.clone());
    config.persistence = Some(persistence);
    let mut session = automatic_message_summary_session();
    let before = archive_state(&session);
    let (tx, mut rx) = mpsc::channel(128);
    let (llm, _) = prompt_capture_llm();
    let cancel = CancellationToken::new();
    let id = session.id.clone();
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        &id,
        &[],
        &llm,
        Some((&tx, &cancel)),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(8), summary.started.notified())
        .await
        .unwrap();
    let active = compactions.current(&id).is_some();
    let start = statuses(&mut rx);
    summary.release.add_permits(10);
    wait_for_background_result(&jobs, &session).await;
    prepare_round_context(
        &mut session,
        &config,
        "test-model",
        &id,
        &[],
        &llm,
        Some((&tx, &cancel)),
    )
    .await
    .unwrap();
    assert!(active);
    assert!(start.iter().any(|s| s == "background_started"));
    assert!(statuses(&mut rx).iter().any(|s| s == "failed_background"));
    assert!(compactions.current(&id).is_none());
    assert_eq!(
        serde_json::to_value(compactions.last(&session)).unwrap()["outcome"],
        "background_failed"
    );
    assert_eq!(archive_state(&session), before);
    assert_eq!(summary.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn retry_resumes_only_unchanged_successful_parts() {
    for edit in [false, true] {
        let (provider, calls) = bounded_compression_llm(BoundedFailureMode::Call(3));
        let mut config = bounded_compression_config(provider);
        config.context_compactions = Some(Default::default());
        let mut session = bounded_compression_session("review-retry");
        let (tx, mut rx) = mpsc::channel(256);
        for attempt in 1..=2 {
            let result = maybe_apply_host_context_compression(
                &mut session,
                &config,
                "main-model-763",
                "review-retry",
                &[],
                &noop_llm(),
                Some(&tx),
                "pre-turn",
            )
            .await;
            let events = statuses(&mut rx);
            if attempt == 1 {
                assert!(result.is_err());
                assert!(session.compression_events.is_empty());
                assert_eq!(calls.lock().unwrap().len(), 3);
                if edit {
                    session.messages[1].content.push_str(" changed");
                }
            } else {
                assert!(result.unwrap());
                assert_eq!(session.compression_events.len(), 1);
                let first = events.iter().find(|s| s.starts_with("map:")).unwrap();
                assert!(
                    first.starts_with(if edit { "map:1/" } else { "map:3/" }),
                    "{first}"
                );
            }
        }
    }
}

#[tokio::test]
async fn failed_checkpoint_is_terminal_and_never_publishes_a_candidate() {
    for mode in ["rebase_message", "fail_message", "fail_full"] {
        let (provider, _) = bounded_compression_llm(BoundedFailureMode::None);
        let mut config = if mode == "fail_full" {
            bounded_compression_config(provider)
        } else {
            message_summary_config(provider)
        };
        let mut session = if mode == "fail_full" {
            bounded_compression_session("review-save")
        } else {
            automatic_message_summary_session()
        };
        let id = session.id.clone();
        let rebase = RebaseOnceRetrievalPersistence::fixture();
        let (failing, checkpoints) = RetrievalCheckpointPersistence::failing();
        config.persistence = Some(if mode == "rebase_message" {
            rebase.persistence
        } else {
            failing
        });
        let (tx, mut rx) = mpsc::channel(128);
        let budget = session.token_budget.clone().unwrap();
        for pass in 1..=if mode == "rebase_message" { 2 } else { 1 } {
            let mut prepared = None;
            let result = maybe_apply_summary_context_compression_with_budget(
                &mut session,
                &config,
                "test-model",
                &id,
                &[],
                &noop_llm(),
                &budget,
                Some(&tx),
                "pre-turn",
                None,
                Some(&mut prepared),
                Some(&CancellationToken::new()),
                &Default::default(),
            )
            .await;
            let saved = if mode == "rebase_message" {
                rebase.checkpoints.lock().unwrap().len()
            } else {
                checkpoints.lock().unwrap().len()
            };
            let events = statuses(&mut rx);
            let last = events.last().unwrap();
            if mode == "rebase_message" {
                assert_eq!(result.unwrap(), pass == 2);
                assert_eq!(saved, pass - 1);
                assert_eq!(last, if pass == 1 { "skipped" } else { "completed" });
            } else {
                assert!(result.is_err());
                assert!(last.starts_with("failed"), "{events:?}");
                assert_eq!(saved, 0);
                assert!(!events.iter().any(|s| s == "completed"));
            }
            assert_eq!(session.compression_events.len(), saved);
        }
    }
}

#[tokio::test]
async fn automatic_switch_rebuilds_the_window_without_losing_recent_turns() {
    for short in [false, true] {
        let id = "existing-summary-window";
        let mut session = retrieval_window_session(id);
        if short {
            session.messages.truncate(5);
        }
        let archived = session.messages.len() - 2;
        let event = bamboo_domain::CompressionEvent::new(
            archived,
            1,
            82.0,
            12.0,
            10,
            CompressionTriggerType::Auto,
            0.0,
            None,
            0,
        );
        for message in &mut session.messages[1..=archived] {
            message.compressed = true;
            message.compressed_by_event_id = Some(event.id.clone());
        }
        session.compression_events.push(event);
        session.conversation_summary =
            Some(bamboo_domain::ConversationSummary::new("old", archived, 10));
        session
            .metadata
            .insert("responses.previous_response_id".into(), "stale".into());
        let source = session.clone();
        let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
        let config = retrieval_window_config(persistence);
        let (llm, calls) = recording_llm();
        let tools = [retrieval_history_tool_schema()];
        prepare_round_context(&mut session, &config, "test-model", id, &tools, &llm, None)
            .await
            .expect("eligible old summary must not block a new turn");
        assert_eq!(checkpoints.lock().unwrap().len(), 1);
        assert!(calls.lock().unwrap().is_empty());
        assert!(session.conversation_summary.is_none());
        assert!(!session
            .metadata
            .contains_key("responses.previous_response_id"));
        assert!(session.messages.iter().rev().take(4).all(|m| !m.compressed));
        assert_eq!(session.messages.iter().any(|m| m.compressed), !short);
        let reopened = session.reopened_compaction_history().unwrap();
        assert_eq!(
            serde_json::to_value(&reopened.messages).unwrap(),
            serde_json::to_value(&source.reopened_compaction_history().unwrap().messages).unwrap()
        );
        let mut damaged = source.clone();
        damaged.messages.remove(1);
        assert!(damaged.reopened_compaction_history().is_err());
        let (failing, _) = RetrievalCheckpointPersistence::failing();
        let mut unchanged = source.clone();
        let result = prepare_round_context(
            &mut unchanged,
            &retrieval_window_config(failing),
            "test-model",
            id,
            &tools,
            &llm,
            None,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(archive_state(&unchanged), archive_state(&source));
    }
}
