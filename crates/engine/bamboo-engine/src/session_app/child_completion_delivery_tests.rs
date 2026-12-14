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
            if plan.conditions[0].target == "3" {
                values.fill(Observation::Pending);
                return;
            }
            values.fill(Observation::Satisfied);
            evidence.insert(
                0,
                bamboo_domain::ForgeProof {
                    url: "https://github.com/team/app/pull/1".into(),
                    detail: None,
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
        while inbox.inspect(&session.id).await.unwrap().pending != 2 {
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
    assert_eq!(
        targets::read(&current)
            .unwrap()
            .iter()
            .filter(|t| t.receipt.satisfied)
            .count(),
        2
    );
}
