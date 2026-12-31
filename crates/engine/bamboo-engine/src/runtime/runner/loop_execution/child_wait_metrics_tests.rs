async fn run_child_wait_metrics_round(
    session: &mut Session,
    storage: Arc<dyn Storage>,
    metrics: &bamboo_metrics::MetricsService,
    buffered: bool,
    execution: &str,
    reply: CanonicalUsageProvider,
) -> bool {
    let mut config = config_with_storage(storage);
    config.model_name = Some("model".into());
    config.prompt_memory_flags = canonical_usage_pipeline_config().prompt_memory_flags;
    config.features_final_evidence_check = buffered;
    config.metrics_collector = Some(metrics.collector());
    let mut state = e2e_loop_state(&session.id);
    state.execution_id = execution.into();
    state.runtime_state = session.agent_runtime_state.clone().unwrap();
    state.metrics_collector = Some(metrics.collector());
    let (tx, _rx) = tokio::sync::mpsc::channel(64);
    let complete = super::run_pipeline(
        session,
        &tx,
        Arc::new(reply),
        Arc::new(AlwaysOkExecutor),
        &CancellationToken::new(),
        &mut config,
        &mut state,
    )
    .await
    .unwrap();
    metrics.shutdown().await.unwrap();
    complete
}

async fn check_child_wait_metrics(inherited: bool, buffered: bool) {
    use bamboo_metrics::MetricsService;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("metrics.db");
    let metrics = MetricsService::new(&db).await.unwrap();
    let inner = Arc::new(TestStorage::default());
    let storage = Arc::new(ChildIndexStorage {
        inner: inner.clone(),
        children: vec![("child".into(), Some("running".into()))],
    });
    let mut session = Session::new("child-wait-metrics", "model");
    session.add_message(Message::user("report the result"));
    let mut runtime = AgentRuntimeState::new(&session.id);
    if inherited {
        runtime.waiting_for_children = Some(WaitingForChildrenState::for_children(
            vec!["child".into()],
            ChildWaitPolicy::All,
            Utc::now(),
        ));
    }
    session.agent_runtime_state = Some(runtime);
    storage.save_session(&session).await.unwrap();
    crate::runtime::runner::metrics_lifecycle::record_session_started(
        Some(&metrics.collector()),
        &session.id,
        "model",
        session.created_at,
        1,
    );

    let complete = run_child_wait_metrics_round(
        &mut session,
        storage,
        &metrics,
        buffered,
        "initial",
        CanonicalUsageProvider {
            prompt_tokens: 11,
            completion_tokens: 7,
            content: Some("initial answer"),
        },
    )
    .await;
    assert!(!complete);
    assert_eq!(
        session
            .messages
            .iter()
            .any(|m| m.content == "initial answer"),
        inherited
    );
    let runtime = session.agent_runtime_state.as_ref().unwrap();
    assert_eq!(runtime.status, AgentStatusState::Suspended);
    assert_eq!(
        runtime
            .waiting_for_children
            .as_ref()
            .unwrap()
            .child_session_ids,
        ["child"]
    );
    let before = metrics.session_detail(&session.id).await.unwrap().unwrap();
    drop(metrics);
    let metrics = MetricsService::new(&db).await.unwrap();
    metrics
        .reconcile_startup_sessions([session.clone()], &[])
        .await
        .unwrap();
    let after = metrics.session_detail(&session.id).await.unwrap().unwrap();
    assert_eq!(before.rounds.len(), 1);
    let first = &before.rounds[0];
    assert_eq!(
        first.status,
        MetricsRoundStatus::Success,
        "{first:?} -> {:?}",
        after.rounds
    );
    assert!(first.completed_at.unwrap() >= first.started_at);
    assert_eq!(first.token_usage, MetricsTokenUsage::from_counts(11, 7));
    assert_eq!(before.session.total_token_usage, first.token_usage);
    assert_eq!(after.rounds, before.rounds);
    assert_eq!(after.session.total_token_usage, first.token_usage);

    // Model the child completion coordinator clearing the durable wait before resume.
    let mut runtime = session.agent_runtime_state.take().unwrap();
    super::reconcile_child_wait_at_suspend(&mut session, &mut runtime, None);
    session.agent_runtime_state = Some(runtime);
    let mut outcome = Message::user("child finished");
    outcome.metadata = Some(serde_json::json!({"runtime_kind": "child_completion_resume"}));
    session.add_message(outcome);
    inner.save_session(&session).await.unwrap();
    let complete = run_child_wait_metrics_round(
        &mut session,
        inner,
        &metrics,
        buffered,
        "resumed",
        CanonicalUsageProvider {
            prompt_tokens: 5,
            completion_tokens: 3,
            content: Some("final answer"),
        },
    )
    .await;
    assert!(complete);
    let resumed = metrics.session_detail(&session.id).await.unwrap().unwrap();
    assert_eq!(resumed.rounds.len(), 2);
    assert!(resumed.rounds.contains(first));
    let last = resumed
        .rounds
        .iter()
        .find(|r| r.round_id.contains("-run-resumed-"))
        .unwrap();
    assert_eq!(last.status, MetricsRoundStatus::Success);
    assert_eq!(last.token_usage, MetricsTokenUsage::from_counts(5, 3));
    assert_eq!(resumed.session.total_rounds, 2);
    assert_eq!(
        resumed.session.total_token_usage,
        MetricsTokenUsage::from_counts(16, 10)
    );
}

#[tokio::test]
async fn fresh_child_wait_metrics_survive_restart_and_resume() {
    check_child_wait_metrics(false, false).await;
}

#[tokio::test]
async fn buffered_fresh_child_wait_metrics_survive_restart_and_resume() {
    check_child_wait_metrics(false, true).await;
}

#[tokio::test]
async fn inherited_child_wait_metrics_survive_restart_and_resume() {
    for buffered in [false, true] {
        check_child_wait_metrics(true, buffered).await;
    }
}
