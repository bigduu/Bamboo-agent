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
    check_background_failure(false).await;
}

#[tokio::test]
async fn background_summary_deadline_is_distinct_from_provider_failure() {
    check_background_failure(true).await;
}

async fn check_background_failure(timeout: bool) {
    let summary = Arc::new(GatedBackgroundSummary {
        output: String::new(),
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
    if timeout {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(301)).await;
        tokio::time::resume();
    } else {
        summary.release.add_permits(10);
    }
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
    let (status, outcome) = if timeout {
        ("failed_summary_deadline", "timed_out")
    } else {
        ("failed_background", "background_failed")
    };
    assert!(statuses(&mut rx).iter().any(|s| s == status));
    assert!(compactions.current(&id).is_none());
    assert_eq!(
        serde_json::to_value(compactions.last(&session)).unwrap()["outcome"],
        outcome
    );
    if timeout {
        let receipt = serde_json::to_value(compactions.last(&session)).unwrap();
        assert_eq!(receipt["recovery"]["phase"], "background");
        assert_eq!(receipt["recovery"]["can_compress_less"], false);
        assert_eq!(receipt["recovery"]["dispatch"], "unconfirmed");
    }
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
        let before = serde_json::to_vec(&damaged).unwrap();
        prepare_round_context(&mut damaged, &config, "test-model", id, &tools, &llm, None)
            .await
            .expect("keep an intact summary when the active suffix already fits");
        assert_eq!(serde_json::to_vec(&damaged).unwrap(), before);
        assert_eq!(checkpoints.lock().unwrap().len(), 1);

        // Without usable summary text, neither form of history is available.
        damaged
            .conversation_summary
            .as_mut()
            .unwrap()
            .content
            .clear();
        let before = serde_json::to_vec(&damaged).unwrap();
        let error =
            prepare_round_context(&mut damaged, &config, "test-model", id, &tools, &llm, None)
                .await
                .expect_err("a damaged archive cannot be reopened")
                .to_string();
        assert!(
            error.contains("incomplete source history") && error.contains("new session"),
            "{error}"
        );
        assert_eq!(serde_json::to_vec(&damaged).unwrap(), before);
        assert_eq!(checkpoints.lock().unwrap().len(), 1);
        assert!(calls.lock().unwrap().is_empty());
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

#[derive(Default)]
struct SlowSummary {
    maps: AtomicUsize,
    reduces: AtomicUsize,
    started: tokio::sync::Notify,
    stall_reduce: AtomicBool,
    announce: AtomicBool,
    immediate_maps: bool,
}

#[async_trait::async_trait]
impl LLMProvider for SlowSummary {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> bamboo_llm::provider::Result<LLMStream> {
        let reduce = messages
            .iter()
            .any(|m| m.content.contains("final reduce stage"));
        let seconds = if reduce {
            self.reduces.fetch_add(1, Ordering::Relaxed);
            if self.stall_reduce.load(Ordering::Relaxed) {
                400
            } else {
                60
            }
        } else {
            self.maps.fetch_add(1, Ordering::Relaxed);
            let input = TiktokenTokenCounter::default().count_messages(messages);
            assert!(input <= 32 * 1024, "unbounded prose map: {input}");
            85
        };
        if (reduce || !self.immediate_maps) && self.announce.swap(false, Ordering::Relaxed) {
            self.started.notify_one();
        }
        if reduce || !self.immediate_maps {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
        }
        Ok(Box::pin(stream::iter([
            Ok(LLMChunk::Token("Verified the batch.".into())),
            Ok(LLMChunk::Done),
        ])))
    }
}

pub(super) fn interruption_log() -> (
    tempfile::NamedTempFile,
    impl tracing::Subscriber + Send + Sync + 'static,
) {
    let logs = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(logs.reopen().unwrap())
        .with_max_level(tracing::Level::WARN)
        .finish();
    (logs, subscriber)
}

async fn timed_pass(
    session: &mut Session,
    config: &AgentLoopConfig,
    provider: &SlowSummary,
    expect_start: bool,
) -> bool {
    let (tx, mut rx) = mpsc::channel(32);
    let id = session.id.clone();
    let llm = noop_llm();
    use tracing::instrument::WithSubscriber;
    provider.announce.store(true, Ordering::Relaxed);
    let (logs, subscriber) = interruption_log();
    let pass = maybe_apply_host_context_compression(
        session,
        config,
        "test-model",
        &id,
        &[],
        &llm,
        Some(&tx),
        "mid-turn",
    )
    .with_subscriber(subscriber);
    tokio::pin!(pass);
    // Keep the clock live while the map packer is on the blocking pool.
    tokio::select! {
        result = &mut pass => {
            assert!(!expect_start,"summary did not start: {result:?} {:?}",statuses(&mut rx));
            return result.unwrap()
        }
        _ = provider.started.notified() => assert!(expect_start),
    }
    tokio::time::pause();
    let applied = tokio::time::timeout(Duration::from_secs(301), &mut pass)
        .await
        .expect("one foreground deadline")
        .unwrap();
    tokio::time::resume();
    if !applied {
        assert!(statuses(&mut rx)
            .iter()
            .any(|s| s == "failed_summary_deadline"));
        let logs = std::fs::read_to_string(logs.path()).unwrap();
        let terminal = logs
            .lines()
            .find(|line| line.contains("Context summary interrupted"))
            .unwrap();
        for field in [
            "logical_pass_id=",
            "mid-turn",
            "stage=final_reduce",
            "elapsed_ms=",
            "failed_summary_deadline",
        ] {
            assert!(terminal.contains(field), "{terminal}");
        }
        assert!(!terminal.contains(&id));
    }
    applied
}

#[tokio::test]
async fn summary_deadline_resumes_a_completed_map_without_repeating_a_stalled_reduce() {
    // Retry identity includes the fixed projection cost. Keep concurrent
    // environment fixtures from changing that input between the passes.
    let _env = isolate_prompt_safe_env_cache().await;
    for (stalled, evict) in [(false, false), (true, false), (false, true)] {
        let provider = Arc::new(SlowSummary::default());
        provider.stall_reduce.store(stalled, Ordering::Relaxed);
        let mut config = message_summary_config(provider.clone());
        config.context_compactions = Some(ContextCompactions::default());
        config.persistence = Some(RetrievalCheckpointPersistence::succeeding().0);
        let mut session = Session::new("deadline-resume", "test-model");
        session.token_budget = Some(TokenBudget::with_safety_margin(
            170_000,
            1_000,
            BudgetStrategy::default(),
            0,
        ));
        session.add_message(Message::assistant(" evidence".repeat(145_000), None));
        session.add_message(Message::user("Continue the original work."));
        let before = archive_state(&session);
        assert!(!timed_pass(&mut session, &config, &provider, true).await);
        let maps = provider.maps.load(Ordering::Relaxed);
        assert!((5..=6).contains(&maps));
        assert_eq!(provider.reduces.load(Ordering::Relaxed), 1);
        assert!(session.compression_events.is_empty());
        assert_eq!(archive_state(&session), before);
        if evict {
            config.context_compactions = Some(ContextCompactions::default());
            assert!(!timed_pass(&mut session, &config, &provider, false).await);
            assert_eq!(provider.maps.load(Ordering::Relaxed), maps);
            assert_eq!(archive_state(&session), before);
            continue;
        }
        // Three pairs of maps consumed 255 seconds. A new boundary can
        // finish reduction without repeating any of the paid maps.
        assert_eq!(
            timed_pass(&mut session, &config, &provider, true).await,
            !stalled
        );
        if stalled {
            assert!(!timed_pass(&mut session, &config, &provider, false).await);
            assert_eq!(archive_state(&session), before);
            assert!(session.compression_events.is_empty());
        } else {
            assert_eq!(session.compression_events.len(), 1);
            let event = &session.compression_events[0];
            assert_eq!(event.summary_parts.len(), maps);
            assert!(event.summary_parts.iter().all(|p| p.reused));
            assert!(session.messages[0].compressed);
            assert!(!session.messages[1].compressed);
        }
        assert_eq!(provider.maps.load(Ordering::Relaxed), maps);
        assert_eq!(provider.reduces.load(Ordering::Relaxed), 2);
    }
}

#[tokio::test]
async fn summary_deadline_reuses_verified_prefix_after_an_appended_turn() {
    use bamboo_domain::storage::Storage;
    let home = tempfile::tempdir().unwrap();
    let store = Arc::new(
        bamboo_storage::SessionStoreV2::new(home.path().into())
            .await
            .unwrap(),
    );
    let mut session = Session::new("deadline-growth", "test-model");
    session.token_budget = Some(TokenBudget::with_safety_margin(
        50_000,
        1_000,
        BudgetStrategy::default(),
        0,
    ));
    session.add_message(Message::assistant(" evidence".repeat(42_000), None));
    session.add_message(Message::user("Which batch?"));
    store.save_session(&session).await.unwrap();
    let provider = Arc::new(SlowSummary {
        immediate_maps: true,
        ..Default::default()
    });
    provider.stall_reduce.store(true, Ordering::Relaxed);
    let mut config = message_summary_config(provider.clone());
    config.storage = Some(store.clone());
    let route = provider.clone();
    config.auxiliary_model_resolver = Some(Arc::new(move || AuxiliaryModelConfig {
        summarization_model_name: Some("summary-model-763".into()),
        summarization_model_provider: Some(route.clone()),
        summarization_route_digest: Some([42; 32]),
        ..Default::default()
    }));
    config.context_compactions = Some(ContextCompactions::default());
    config.persistence = Some(RetrievalCheckpointPersistence::succeeding().0);
    assert!(!timed_pass(&mut session, &config, &provider, true).await);
    let maps = provider.maps.load(Ordering::Relaxed);
    assert!(maps >= 2);
    assert!(session.compression_events.is_empty());
    session.add_message(Message::assistant("The fourth batch.", None));
    session.add_message(Message::user("Continue the original work."));
    store.save_session(&session).await.unwrap();
    // The previous attempt no longer matches. Only verified durable segments
    // can save work on the enlarged candidate.
    config.context_compactions = Some(ContextCompactions::default());
    provider.stall_reduce.store(false, Ordering::Relaxed);
    assert!(timed_pass(&mut session, &config, &provider, true).await);
    let receipts = &session.compression_events[0].summary_parts;
    assert_eq!(receipts.iter().filter(|part| part.reused).count(), maps);
    assert_eq!(provider.maps.load(Ordering::Relaxed), receipts.len());
    assert!(session.messages[0].compressed);
    assert!(!session.messages.last().unwrap().compressed);
}

#[tokio::test]
async fn interrupted_final_reduce_explains_why_the_original_request_cannot_fit() {
    use super::super::super::{prepare_round_context_with_summary_deadline, RoundPreparation};
    let _env = isolate_prompt_safe_env_cache().await;
    let id = "over-limit-summary-deadline";
    let mut session = Session::new(id, "test-model");
    session.token_budget = Some(TokenBudget::with_safety_margin(
        40_000,
        1_000,
        BudgetStrategy::default(),
        0,
    ));
    session.add_message(Message::assistant(" evidence".repeat(52_000), None));
    session.add_message(Message::user("Continue the original work."));
    let before = archive_state(&session);
    let provider = Arc::new(SlowSummary {
        immediate_maps: true,
        ..Default::default()
    });
    let mut config = message_summary_config(provider.clone());
    let registry = ContextCompactions::default();
    config.context_compactions = Some(registry.clone());
    let (persistence, checkpoints) = RetrievalCheckpointPersistence::succeeding();
    config.persistence = Some(persistence);
    let cancel = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(64);
    let main = noop_llm();
    for retry in [false, true] {
        let round = RoundPreparation::default();
        provider.stall_reduce.store(!retry, Ordering::Relaxed);
        provider.announce.store(true, Ordering::Relaxed);
        let maps_before = provider.maps.load(Ordering::Relaxed);
        let result = {
            let prepare = prepare_round_context_with_summary_deadline(
                &mut session,
                &config,
                "test-model",
                id,
                &[],
                &main,
                Some((&tx, &cancel)),
                &round,
            );
            tokio::pin!(prepare);
            tokio::select! {
                result = &mut prepare => panic!("expected final reduction, got {result:?} {:?}", statuses(&mut rx)),
                result = tokio::time::timeout(Duration::from_secs(10), provider.started.notified()) => result.unwrap(),
            }
            tokio::time::pause();
            tokio::time::timeout(Duration::from_secs(301), &mut prepare)
                .await
                .expect("one shared five-minute deadline")
        };
        tokio::time::resume();
        if retry {
            assert!(!result.unwrap().prepared_context.truncation_occurred);
            assert_eq!(provider.reduces.load(Ordering::Relaxed), 2);
            assert!(maps_before > 0);
            assert_eq!(provider.maps.load(Ordering::Relaxed), maps_before);
            assert_eq!(session.compression_events.len(), 1);
            assert_eq!(checkpoints.lock().unwrap().len(), 1);
            continue;
        }
        let error = result.unwrap_err();
        assert_eq!(provider.reduces.load(Ordering::Relaxed), 1);
        assert_eq!(archive_state(&session), before);
        assert!(checkpoints.lock().unwrap().is_empty());
        assert_eq!(
            statuses(&mut rx).last().map(String::as_str),
            Some("failed_summary_deadline")
        );
        let last = serde_json::to_value(registry.last(&session)).unwrap();
        assert_eq!(last["recovery"]["stage"], "final_reduce", "{last}");
        assert_eq!(last["recovery"]["dispatch"], "cannot_fit", "{last}");
        let AgentError::Budget(message) = error else {
            panic!("{error:?}")
        };
        assert!(
            message.contains("Context summary interrupted")
                && message.contains("Retry")
                && !message.contains("declined"),
            "{message}"
        );

        // A refit keeps the same diagnosis without a receipt or a second call.
        config.context_compactions = None;
        let again = prepare_round_context_with_summary_deadline(
            &mut session,
            &config,
            "test-model",
            id,
            &[],
            &main,
            Some((&tx, &cancel)),
            &round,
        )
        .await
        .unwrap_err();
        assert!(matches!(again, AgentError::Budget(detail) if detail == message));
        assert_eq!(provider.reduces.load(Ordering::Relaxed), 1);
        assert!(statuses(&mut rx).is_empty());
        // The next boundary can reuse the verified maps in the same registry.
        config.context_compactions = Some(registry.clone());
    }
}
