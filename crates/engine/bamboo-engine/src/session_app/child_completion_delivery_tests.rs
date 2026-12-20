#[tokio::test]
async fn goal_resume_rejects_withdrawal_during_ticket_recheck() {
    use crate::runtime::goal_state::ensure_goal_state;
    use bamboo_domain::{ConditionWait, Observation, TaskItem, TaskList};
    use bamboo_orchestration::delivery_targets as targets;

    struct Owner(Arc<bamboo_storage::SessionStoreV2>);
    #[async_trait::async_trait]
    impl HostConditions for Owner {
        async fn observe(
            &self,
            session: &Session,
            _: &ConditionWait,
            values: &mut [Observation],
            _: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
        ) {
            let mut updated = self.0.load_session(&session.id).await.unwrap().unwrap();
            updated.metadata.remove(GOAL_STATE_METADATA_KEY);
            updated.metadata.remove(GOLD_CONFIG_METADATA_KEY);
            updated.add_message(bamboo_domain::Message::user("Retire this Goal"));
            self.0.save_session(&updated).await.unwrap();
            values.fill(Observation::RevisionChanged);
        }
    }

    let home = tempfile::tempdir().unwrap();
    let (store, _, coordinator, _, launches) =
        open_completion_inbox_fixture(home.path(), Default::default()).await;
    let host: Arc<dyn HostConditions> = Arc::new(Owner(store.clone()));
    let coordinator = (*coordinator)
        .clone()
        .with_conditions(Arc::downgrade(&host));
    let mut session = Session::new("goal-withdrawal", "test-model");
    session.set_last_run_status("completed");
    let now = Utc::now();
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        created_at: now,
        updated_at: now,
        title: "Acceptance".into(),
        items: vec![TaskItem {
            id: "submit".into(),
            ..Default::default()
        }],
    });
    let plan = serde_json::from_value(serde_json::json!({
        "delivery":true,"delivery_task":"submit","deadline_ms":5000,
        "delivery_v3":{"id":"acceptance","revision":1,
            "source":{"provider":"ticket","submission":"submit-1"}},
        "conditions":[{"kind":"ticket_accepted","target":"t-1"}]
    }))
    .unwrap();
    targets::register(&mut session, &plan, now).unwrap();
    let mut receipt = targets::read(&session).unwrap().pop().unwrap().receipt;
    receipt.satisfied = true;
    receipt.observations.fill(Observation::Satisfied);
    targets::record(&mut session, receipt).unwrap();
    let objective = "Get the submission accepted";
    session.metadata.insert(
        GOLD_CONFIG_METADATA_KEY.into(),
        serde_json::json!({
            "enabled":true, "auto_continue_enabled":true, "goal":objective
        })
        .to_string(),
    );
    let mut goal = ensure_goal_state(&session, objective);
    goal.status = GoalRuntimeStatus::Complete;
    write_goal_state(&mut session, goal);
    store.save_session(&session).await.unwrap();
    let observed = store.load_session(&session.id).await.unwrap().unwrap();
    let result = coordinator
        .resume_requested_goal(&observed, bamboo_domain::Message::user("stale resume"))
        .await;
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    assert!(read_goal_state(&saved).is_none());
    assert_eq!(saved.messages.last().unwrap().content, "Retire this Goal");
    let error = result.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{error}");
    assert_eq!(launches.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn delivery_watch_reopens_two_independent_targets_and_never_waits_for_the_third() {
    use bamboo_domain::{ConditionWait, Observation, TaskItem, TaskList};
    use bamboo_orchestration::delivery_targets as targets;
    struct Host;
    #[async_trait::async_trait]
    impl HostConditions for Host {
        async fn observe(
            &self,
            _: &Session,
            plan: &ConditionWait,
            values: &mut [Observation],
            evidence: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
        ) {
            let pending = plan.conditions[0].target == "3";
            values.fill(if pending {
                Observation::Pending
            } else {
                Observation::Satisfied
            });
            evidence.insert(
                0,
                bamboo_domain::ForgeProof {
                    url: format!(
                        "https://github.com/team/app/pull/{}",
                        plan.conditions[0].target
                    ),
                    deployment: None,
                    detail: pending.then_some(bamboo_domain::DeliveryDetail::RateLimited),
                    merged_at: None,
                    merge_commit: None,
                    closed_at: None,
                },
            );
        }
    }
    let temp = tempfile::tempdir().unwrap();
    let now = Utc::now();
    let mut session = Session::new("delivery-restart", "model");
    session.set_last_run_status("completed");
    session.task_list = Some(TaskList {
        session_id: session.id.clone(),
        created_at: now,
        updated_at: now,
        title: "Publish".into(),
        items: vec![TaskItem {
            id: "task".into(),
            ..Default::default()
        }],
    });
    for n in 1..=3 {
        let request:ConditionWait=serde_json::from_value(serde_json::json!({
            "delivery":true,"delivery_task":"task","deadline_ms":30000,
            "base":"dev","head":"a".repeat(40),"repository":"team/app",
            "delivery_v3":{"id":format!("change-{n}"),"revision":1,"background":true,"source":{"provider":"github"}},
            "conditions":[{"kind":"change_created","target":n.to_string()}]
        })).unwrap();
        targets::register(&mut session, &request, now).unwrap();
    }
    {
        let store = bamboo_storage::SessionStoreV2::new(temp.path().to_owned())
            .await
            .unwrap();
        store.save_session(&session).await.unwrap();
        assert_eq!(
            store.delivery_watch_candidates().await.unwrap(),
            vec![session.id.clone()]
        );
    }
    let (store, inbox, coordinator, _, _) =
        open_completion_inbox_fixture(temp.path(), Default::default()).await;
    let host: Arc<dyn HostConditions> = Arc::new(Host);
    let coordinator = Arc::new(
        (*coordinator)
            .clone()
            .with_conditions(Arc::downgrade(&host)),
    );
    assert!(coordinator.supports_delivery_watch());
    assert_eq!(
        store.delivery_watch_candidates().await.unwrap(),
        vec![session.id.clone()]
    );
    let mut current = store
        .load_runtime_control_plane(&session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(targets::pending(&current).len(), 3);
    coordinator.reconcile_orphans_at_boot().await;
    tokio::time::timeout(Duration::from_secs(6), async {
        loop {
            current = store
                .load_runtime_control_plane(&session.id)
                .await
                .unwrap()
                .unwrap();
            let rows = targets::read(&current).unwrap();
            if inbox.inspect(&session.id).await.unwrap().pending == 2
                && rows[2].receipt.evidence.get(&0).and_then(|p| p.detail)
                    == Some(bamboo_domain::DeliveryDetail::RateLimited)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!current.has_runtime_wait());
    for claim in inbox.claim(&session.id, 2).await.unwrap() {
        assert!(claim.envelope.to_provider_message().is_ok());
        targets::accept_notice(&mut current, &claim.envelope);
        targets::accept_notice(&mut current, &claim.envelope);
    }
    let pending = targets::pending(&current);
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request.conditions[0].target, "3");
    assert_eq!(pending[0].registered_at, now);
    assert_eq!(
        targets::read(&current)
            .unwrap()
            .iter()
            .filter(|t| t.receipt.satisfied)
            .count(),
        2
    );
}

#[cfg(unix)]
#[tokio::test]
async fn delivery_host_command_wakes_the_owner_without_making_a_business_decision() {
    use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};
    use bamboo_domain::{ConditionWait, Observation, TaskItem, TaskList};
    use bamboo_orchestration::delivery_targets as targets;
    use bamboo_tools::tools::{ExecCommandTool, WriteStdinTool};
    use serde_json::json;
    let now = Utc::now();
    let mut session = Session::new("host-proof", "model");
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        title: "Export".into(),
        items: vec![TaskItem {
            id: "export".into(),
            completion_criteria: vec!["Human review".into()],
            ..Default::default()
        }],
        created_at: now,
        updated_at: now,
    });
    let context = || {
        let mut c = ToolCtx::none("export-check");
        c.session_id = Some(Arc::from("host-proof"));
        c
    };
    for (status, expected) in [(0, Observation::Satisfied), (3, Observation::Failed)] {
        let temp = tempfile::tempdir().unwrap();
        let (store, inbox, coordinator, _, _) =
            open_completion_inbox_fixture(temp.path(), Default::default()).await;
        session.set_last_run_status("completed");
        let ToolOutcome::Completed(shell)=ExecCommandTool::new().invoke(
            json!({"cmd":format!("sleep 1; printf checked; exit {status}"),"yield_time_ms":250}),context()).await.unwrap() else {panic!()};
        let output: serde_json::Value = serde_json::from_str(&shell.result).unwrap();
        let handle = output["session_id"].as_str().unwrap();
        let plan:ConditionWait=serde_json::from_value(json!({
            "delivery":true,"delivery_task":"export","deadline_ms":15000,
            "delivery_v3":{"id":format!("check-{status}"),"revision":1,"background":true,"source":{"provider":"host"}},
            "conditions":[{"kind":"process_succeeded","target":handle}]
        })).unwrap();
        targets::register(&mut session, &plan, Utc::now()).unwrap();
        assert_eq!(
            crate::session_app::delivery::process_observation("other", handle, true).await,
            Observation::Unavailable
        );
        store.save_session(&session).await.unwrap();
        let watch = targets::pending(&session).pop().unwrap();
        // Block sampling until terminal output has already been collected.
        let slots = &coordinator.delivery_slots;
        let hold = slots
            .acquire_many(slots.available_permits() as u32)
            .await
            .unwrap();
        coordinator.arrange_delivery_watch(&session, watch.clone());
        coordinator.arrange_delivery_watch(&session, watch);
        assert!(!session.has_runtime_wait());
        let ToolOutcome::Completed(terminal) = WriteStdinTool::new()
            .invoke(
                json!({"session_id":handle,"chars":"","yield_time_ms":5000}),
                context(),
            )
            .await
            .unwrap()
        else {
            panic!()
        };
        assert!(terminal.result.contains("checked"));
        assert!(
            bamboo_tools::tools::exec_command::exec_wait_target(&session.id, handle)
                .await
                .is_none()
        );
        drop(hold);
        tokio::time::timeout(Duration::from_secs(8), async {
            while inbox.inspect(&session.id).await.unwrap().pending == 0 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        let rows = inbox.claim(&session.id, 2).await.unwrap();
        assert_eq!(rows.len(), 1);
        targets::accept_notice(&mut session, &rows[0].envelope);
        assert!(targets::pending(&session).is_empty());
        assert_eq!(
            targets::read(&session)
                .unwrap()
                .last()
                .unwrap()
                .receipt
                .observations,
            [expected]
        );
        let view = crate::session_app::delivery::snapshot(&session).await;
        assert!(targets::refreshable(&session, Utc::now()).is_empty());
        // The watcher runs after the parent has finished its turn. The
        // same unmet criteria remain visible when the parent resumes.
        assert_eq!(view["delivery_status"], "completed_with_open_loops");
        let rows = view["delivery_targets"].as_array().unwrap();
        assert_eq!(rows.last().unwrap()["satisfied"], status == 0);
        let mut reviewed = session.clone();
        reviewed.set_last_run_status("running");
        assert_eq!(
            crate::session_app::delivery::snapshot(&reviewed).await["delivery_status"],
            "awaiting_evidence"
        );
        reviewed.task_list.as_mut().unwrap().items[0].status =
            bamboo_domain::TaskItemStatus::Completed;
        let checked = crate::session_app::delivery::snapshot(&reviewed).await;
        assert_eq!(
            checked["delivery_status"],
            if status == 0 {
                "verified"
            } else {
                "awaiting_evidence"
            }
        );
        assert_eq!(view["process_v1"]["steps"][0]["completed"], false);
        assert_eq!(view["process_v1"]["steps"][0]["criteria"], 1);
    }
}

#[tokio::test]
async fn flapping_conditions_back_off_and_time_out_with_the_last_sample() {
    use bamboo_domain::{ConditionSuspension, ConditionWait, ForgeProof, Observation, WaitReceipt};
    use bamboo_orchestration::conditions::LAST_WAIT;
    use tokio::time::Instant;

    #[derive(Default)]
    struct AlternatingChecks(std::sync::Mutex<Vec<Instant>>);

    #[async_trait::async_trait]
    impl HostConditions for AlternatingChecks {
        async fn observe(
            &self,
            _: &Session,
            _: &ConditionWait,
            values: &mut [Observation],
            evidence: &mut std::collections::BTreeMap<usize, ForgeProof>,
        ) {
            let mut probes = self.0.lock().unwrap();
            let passed = probes.len() % 2;
            probes.push(Instant::now());
            // Both checks pass at some point, but never in the same sample.
            values.fill(Observation::Pending);
            values[passed] = Observation::Satisfied;
            evidence.insert(
                passed,
                ForgeProof {
                    url: format!("https://github.com/team/app/pull/9#sample-{}", probes.len()),
                    deployment: None,
                    detail: None,
                    merged_at: None,
                    merge_commit: None,
                    closed_at: None,
                },
            );
        }
    }

    let (_temp, store, _inbox, coordinator, _, _) = completion_inbox_fixture().await;
    let checks = Arc::new(AlternatingChecks::default());
    let host: Arc<dyn HostConditions> = checks.clone();
    let coordinator = (*coordinator)
        .clone()
        .with_conditions(Arc::downgrade(&host));
    let mut session = Session::new("flapping-checks", "model");
    let wait = ConditionSuspension {
        request: serde_json::from_value(serde_json::json!({
            "mode":"all", "deadline_ms":10000,
            "repository":"team/app", "head":"a".repeat(40), "base":"dev",
            "conditions":[
                {"kind":"ci_passed","target":"9"},
                {"kind":"review_passed","target":"9"}
            ]
        }))
        .unwrap(),
        registered_at: Utc::now(),
    };
    let mut runtime = AgentRuntimeState::new("waiting-for-checks");
    runtime.status = AgentStatusState::Suspended;
    runtime.suspension = Some(SuspensionState {
        reason: "waiting_for_conditions".into(),
        suspended_at: wait.registered_at,
        resumable: true,
        hook_point: Some("AfterToolExecution".into()),
    });
    runtime.waiting_for_conditions = Some(Box::new(wait.clone()));
    write_runtime_state(&mut session, &runtime);
    session.set_last_run_status("suspended");
    session.metadata.insert(
        "runtime.suspend_reason".into(),
        "waiting_for_conditions".into(),
    );
    store.save_session(&session).await.unwrap();

    tokio::time::timeout(
        Duration::from_secs(20),
        coordinator.monitor_conditions(session.id.clone(), session.created_at, wait.clone()),
    )
    .await
    .expect("coordinator must finish the saved wait");

    // The first two gaps are 2s and 4s. The original deadline cuts the
    // next 8s gap short, even though the last sample changed again.
    let saved = store.load_session(&session.id).await.unwrap().unwrap();
    let probes = checks.0.lock().unwrap();
    assert_eq!(probes.len(), 3, "{probes:?}");
    assert!(probes[1] - probes[0] >= Duration::from_secs(2));
    assert!(probes[2] - probes[1] >= Duration::from_secs(4));
    assert!(!saved.has_runtime_wait());
    let receipt: WaitReceipt = serde_json::from_str(&saved.metadata[LAST_WAIT]).unwrap();
    assert_eq!(receipt.request, wait.request);
    assert!(receipt.timed_out && !receipt.satisfied);
    assert!(receipt.observed_at >= wait.deadline());
    assert!(receipt.observed_at < wait.deadline() + chrono::Duration::seconds(4));
    assert_eq!(
        receipt.observations,
        [Observation::Satisfied, Observation::Pending]
    );
    assert_eq!(receipt.evidence.len(), 1);
    assert_eq!(
        receipt.evidence[&0].url,
        "https://github.com/team/app/pull/9#sample-3"
    );
}
