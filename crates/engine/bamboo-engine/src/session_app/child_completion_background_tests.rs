tokio::task_local! {
    pub(super) static BEFORE_CHILD_PUBLICATION: (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>);
}

mod background_outcomes {
    use super::*;
    use crate::runtime::runner::state_bridge::refresh_turn_boundary_with_inbox_for_run;
    use bamboo_domain::RuntimeSessionPersistence;

    async fn active_parent(
        store: &bamboo_storage::SessionStoreV2,
        supervisor: bool,
        ultra: bool,
    ) -> Session {
        let mut parent = if supervisor {
            let reference = store
                .get_or_create_default_supervisor("model")
                .await
                .unwrap();
            store
                .load_session(&reference.session_id)
                .await
                .unwrap()
                .unwrap()
        } else {
            Session::new("background-parent", "model")
        };
        parent.set_root_orchestration_only(ultra).unwrap();
        parent.add_message(Message::user(
            "Read the assigned fixture and report its evidence",
        ));
        let mut runtime = AgentRuntimeState::new("active-parent-run");
        runtime.status = AgentStatusState::Running;
        write_runtime_state(&mut parent, &runtime);
        store.save_session(&parent).await.unwrap();
        parent
    }

    async fn admit_at_safe_point(
        coordinator: &ChildCompletionCoordinator,
        inbox: &Arc<dyn SessionInboxPort>,
        parent: &mut Session,
        run_id: &str,
    ) -> u64 {
        admit_outcomes_at_safe_point(coordinator, inbox, parent, run_id, 1).await
    }

    async fn admit_outcomes_at_safe_point(
        coordinator: &ChildCompletionCoordinator,
        inbox: &Arc<dyn SessionInboxPort>,
        parent: &mut Session,
        run_id: &str,
        expected: usize,
    ) -> u64 {
        let refresh = refresh_turn_boundary_with_inbox_for_run(
            parent,
            Some(coordinator.agent.storage()),
            Some(coordinator.agent.persistence()),
            Some(inbox),
            Some(run_id),
        )
        .await;
        assert!(refresh.admission_error.is_none(), "{refresh:?}");
        assert_eq!(
            refresh.merged, expected,
            "the next safe point must receive this outcome"
        );
        parent
            .session_inbox_admission()
            .unwrap()
            .last_admitted_sequence
    }

    #[tokio::test]
    async fn background_completion_is_consumed_before_summary_without_a_successor() {
        for supervisor in [false, true] {
            for ultra in [false, true] {
                for prose in [false, true] {
                    let (_home, store, inbox, coordinator, reservations, launches) =
                        completion_inbox_fixture().await;
                    let mut parent = active_parent(&store, supervisor, ultra).await;
                    let report = if prose {
                        "The fixture names apple and pear.".to_string()
                    } else {
                        typed_test_report().to_string()
                    };
                    let child = typed_test_child(&parent, "background-child", &report);
                    store.save_session(&child).await.unwrap();
                    let completion = typed_test_completion(&child);
                    let router = coordinator.agent.activation_router().unwrap();
                    router.set_inbox(inbox.clone());
                    let mut owner = router
                        .register_run(&parent.id, "parent-turn")
                        .await
                        .unwrap();

                    coordinator.on_child_completed(completion.clone()).await;
                    let pending = inbox
                        .pending_child_outcomes(&parent.id, &child.id)
                        .await
                        .unwrap();
                    assert_eq!(pending.len(), 1);
                    let envelope = pending[0].clone();
                    assert!(!envelope.child_outcome_waits_for_run("parent-turn"));
                    let generation =
                        admit_at_safe_point(&coordinator, &inbox, &mut parent, "parent-turn").await;
                    let notice = parent.messages.last().unwrap();
                    assert!(bamboo_domain::is_matching_session_message(
                        notice, &envelope
                    ));
                    let projection: serde_json::Value = serde_json::from_str(
                        notice
                            .content
                            .split_once("Child typed result:\n")
                            .unwrap()
                            .1
                            .lines()
                            .next()
                            .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(projection["available"], true);
                    if prose {
                        assert_eq!(projection["format"], "unstructured");
                        assert_eq!(projection["child_text"], report);
                        assert!(projection.get("child_report").is_none());
                    } else {
                        assert_eq!(projection["child_report"], typed_test_report());
                    }
                    assert!(inbox.was_admitted(&parent.id, &envelope.id).await.unwrap());
                    parent.add_message(Message::assistant("Summary after the child outcome", None));
                    coordinator
                        .persistence
                        .save_runtime_session(&mut parent)
                        .await
                        .unwrap();

                    // A repeated callback after durable admission cannot recreate
                    // the notification or schedule an otherwise empty successor.
                    coordinator.on_child_completed(completion.clone()).await;
                    owner.begin_finalization().await;
                    assert!(owner.finish(generation).await.unwrap().is_none());
                    assert!(router.current_run_id(&parent.id).await.is_none());
                    coordinator.on_child_completed(completion).await;
                    assert_eq!(inbox.inspect(&parent.id).await.unwrap().pending, 0);
                    assert_eq!(reservations.load(Ordering::SeqCst), 0);
                    assert_eq!(launches.load(Ordering::SeqCst), 0);
                    let saved = store.load_session(&parent.id).await.unwrap().unwrap();
                    assert_eq!(
                        saved
                            .messages
                            .iter()
                            .filter(|message| bamboo_domain::is_matching_session_message(
                                message, &envelope
                            ))
                            .count(),
                        1
                    );
                    assert_eq!(
                        saved.messages.last().unwrap().content,
                        "Summary after the child outcome"
                    );
                    assert_eq!(saved.supervisor_incarnation_id().is_some(), supervisor);
                    assert_eq!(saved.root_orchestration_only_enabled(), ultra);
                }
            }
        }
    }

    #[tokio::test]
    async fn background_completion_remains_deliverable_after_inbox_reopen() {
        let (home, store, inbox, coordinator, reservations, launches) =
            completion_inbox_fixture().await;
        let mut parent = active_parent(&store, false, false).await;
        let completion =
            save_completion_test_child(&store, &parent.id, "reopened-child", "completed").await;
        let router = coordinator.agent.activation_router().unwrap();
        router.set_inbox(inbox.clone());
        let mut owner = router
            .register_run(&parent.id, "parent-turn")
            .await
            .unwrap();
        coordinator.on_child_completed(completion.clone()).await;

        let reopened_store = Arc::new(
            bamboo_storage::SessionStoreV2::new(home.path().to_path_buf())
                .await
                .unwrap(),
        );
        let reopened: Arc<dyn SessionInboxPort> = Arc::new(bamboo_storage::FileSessionInbox::new(
            reopened_store,
            Default::default(),
        ));
        let generation =
            admit_at_safe_point(&coordinator, &reopened, &mut parent, "parent-turn").await;
        coordinator.on_child_completed(completion).await;
        owner.begin_finalization().await;
        assert!(owner.finish(generation).await.unwrap().is_none());
        assert_eq!(reopened.inspect(&parent.id).await.unwrap().pending, 0);
        assert_eq!(reservations.load(Ordering::SeqCst), 0);
        assert_eq!(launches.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn background_completion_after_last_safe_point_still_gets_one_successor() {
        let (_home, store, inbox, coordinator, reservations, launches) =
            completion_inbox_fixture().await;
        let mut parent = active_parent(&store, false, false).await;
        parent.add_message(Message::assistant("Earlier work is complete", None));
        store.save_session(&parent).await.unwrap();
        let completion =
            save_completion_test_child(&store, &parent.id, "late-background-child", "completed")
                .await;
        let router = coordinator.agent.activation_router().unwrap();
        router.set_inbox(inbox.clone());
        let mut owner = router
            .register_run(&parent.id, "parent-turn")
            .await
            .unwrap();
        owner.begin_finalization().await;

        coordinator.on_child_completed(completion.clone()).await;
        assert_eq!(reservations.load(Ordering::SeqCst), 0);
        owner.finish(0).await.unwrap();
        assert_eq!(reservations.load(Ordering::SeqCst), 1);
        assert_eq!(launches.load(Ordering::SeqCst), 1);
        let successor = router.current_run_id(&parent.id).await.unwrap();
        let generation = admit_at_safe_point(&coordinator, &inbox, &mut parent, &successor).await;
        assert!(parent
            .messages
            .last()
            .unwrap()
            .content
            .contains("late-background-child"));
        coordinator.on_child_completed(completion).await;
        router.begin_finalization(&parent.id, &successor).await;
        assert!(router
            .finish_finalization(&parent.id, &successor, generation)
            .await
            .unwrap()
            .is_none());
        assert_eq!(reservations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn background_outcome_does_not_steal_an_unrelated_child_wait() {
        for policy in [
            ChildWaitPolicy::All,
            ChildWaitPolicy::Any,
            ChildWaitPolicy::FirstError,
        ] {
            let (_home, store, inbox, coordinator, reservations, launches) =
                completion_inbox_fixture().await;
            let parent_id = "unrelated-wait-parent";
            save_waiting_test_parent(
                &store,
                parent_id,
                vec!["still-running-child".into()],
                policy,
            )
            .await;
            save_completion_test_child(&store, parent_id, "still-running-child", "running").await;
            let completion =
                save_completion_test_child(&store, parent_id, "background-child", "completed")
                    .await;
            let before = store.load_session(parent_id).await.unwrap().unwrap();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router.register_run(parent_id, "parent-turn").await.unwrap();

            coordinator.on_child_completed(completion).await;
            assert!(inbox
                .claim_for_turn(parent_id, 8, Some("parent-turn"))
                .await
                .unwrap()
                .is_empty());
            let after = store.load_session(parent_id).await.unwrap().unwrap();
            assert_eq!(read_runtime_state(&before), read_runtime_state(&after));
            assert_eq!(after.updated_at, before.updated_at);
            owner.begin_finalization().await;
            owner.finish(0).await.unwrap();
            assert_eq!(reservations.load(Ordering::SeqCst), 1);
            assert_eq!(launches.load(Ordering::SeqCst), 1);
            let successor = router.current_run_id(parent_id).await.unwrap();
            let claims = inbox
                .claim_for_turn(parent_id, 8, Some(&successor))
                .await
                .unwrap();
            assert_eq!(claims.len(), 1);
            assert_eq!(
                read_runtime_state(&store.load_session(parent_id).await.unwrap().unwrap()),
                read_runtime_state(&before)
            );
        }
    }

    #[tokio::test]
    async fn followup_wait_retains_old_delivery_until_the_same_child_finishes_again() {
        for mode in [
            "completed",
            "cancelled",
            "steering",
            "expired",
            "terminal",
            "next",
            "unchanged",
            "different",
            "approval",
            "legacy",
        ] {
            let (_home, store, inbox, coordinator, _, _) = completion_inbox_fixture().await;
            let id = "followup-parent";
            let target = "reused-child";
            save_waiting_test_parent(&store, id, vec![target.into()], ChildWaitPolicy::All).await;
            let mut parent = store.load_session(id).await.unwrap().unwrap();
            parent.add_message(Message::user("First assignment"));
            store.save_session(&parent).await.unwrap();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router
                .register_session_run(&parent, "root-turn")
                .await
                .unwrap();
            let mut child = typed_test_child(&parent, target, "First report");
            child.parent_created_at = Some(parent.created_at);
            if mode != "legacy" {
                child.advance_child_launch_generation().unwrap();
            }
            ChildCompletionSource::prepare(&mut child, "first-run", &Default::default());
            store.save_session(&child).await.unwrap();
            coordinator
                .on_child_completed(typed_test_completion(&child))
                .await;
            let prior = inbox.pending_child_outcomes(id, target).await.unwrap();
            assert_eq!(prior.len(), 1);
            assert!(prior[0].child_outcome_waits_for_run("root-turn"));
            assert!(inbox
                .claim_for_turn(id, 8, Some("root-turn"))
                .await
                .unwrap()
                .is_empty());

            // The previous answer was available via inspect before the turn
            // yielded. Reuse the original member and explicitly wait again.
            let mut peer = SessionMessageEnvelope::user_input(target, "Second assignment");
            peer.kind = SessionMessageKind::PeerMessage;
            peer.source = SessionMessageSource::Session {
                session_id: id.into(),
            };
            if mode != "next" {
                child.add_message(peer.to_provider_message().unwrap());
            }
            if mode == "legacy" {
                child.advance_child_launch_generation().unwrap();
            }
            if mode != "unchanged" {
                child.advance_child_launch_generation().unwrap();
            }
            child.set_last_run_status(if mode == "next" { "pending" } else { "running" });
            store.save_session(&child).await.unwrap();
            let mut parent = store.load_session(id).await.unwrap().unwrap();
            let mut runtime = read_runtime_state(&parent);
            assert!(runtime.waiting_for_children.is_none());
            let mut wait = WaitingForChildrenState::for_children(
                vec![target.into()],
                ChildWaitPolicy::All,
                Utc::now(),
            );
            if mode == "different" {
                wait.child_session_ids = vec!["another-child".into()];
            }
            wait.registered_by_tool_call_id = Some("second-wait".into());
            if mode == "expired" {
                wait.timeout_at = Some(Utc::now());
            }
            runtime.status = AgentStatusState::Suspended;
            runtime.suspension = Some(SuspensionState {
                reason: if mode == "approval" {
                    "awaiting_parent_approval"
                } else {
                    "waiting_for_children"
                }
                .into(),
                suspended_at: Utc::now(),
                resumable: true,
                hook_point: Some("AfterToolExecution".into()),
            });
            runtime.waiting_for_children = Some(wait.clone());
            write_runtime_state(&mut parent, &runtime);
            parent.metadata.insert(
                "runtime.suspend_reason".into(),
                "waiting_for_children".into(),
            );
            store.save_session(&parent).await.unwrap();
            if mode == "steering" {
                let user = SessionMessageEnvelope::user_input(id, "Human steering");
                inbox
                    .deliver_with_activation_intent(
                        &user,
                        SessionActivationPolicy::InterruptSpecificWait,
                        None,
                    )
                    .await
                    .unwrap();
            }
            if mode == "terminal" {
                child.set_last_run_status("cancelled");
                store.save_session(&child).await.unwrap();
            }
            let backlog = inbox.inspect(id).await.unwrap();
            assert!(backlog.interrupt_pending());
            assert_eq!(
                coordinator
                    .defer_prior_child_interrupt(inbox.as_ref(), id, backlog)
                    .await,
                matches!(mode, "completed" | "cancelled" | "next"),
                "{mode}",
            );
            if !matches!(mode, "completed" | "cancelled") {
                continue;
            }
            router.set_spawner(coordinator.clone()).await;
            owner.begin_finalization().await;
            owner.finish(0).await.unwrap();
            assert!(router.current_run_id(id).await.is_none());
            assert_eq!(inbox.inspect(id).await.unwrap(), backlog);
            assert_eq!(
                read_runtime_state(&store.load_session(id).await.unwrap().unwrap())
                    .waiting_for_children,
                Some(wait)
            );

            // Use the fixture's non-executing spawner for the new grant, then
            // admit both actual inbox messages at its first safe boundary.
            let launches = Arc::new(AtomicUsize::new(0));
            router
                .set_spawner(Arc::new(CountingActivationSpawner {
                    reservations: Arc::new(AtomicUsize::new(0)),
                    launches: launches.clone(),
                }))
                .await;
            child.add_message(Message::assistant("Second report", None));
            child.set_last_run_status(mode);
            ChildCompletionSource::prepare(&mut child, "second-run", &Default::default());
            store.save_session(&child).await.unwrap();
            let current = typed_test_completion(&child);
            coordinator.on_child_completed(current.clone()).await;
            coordinator.on_child_completed(current).await;
            assert_eq!(launches.load(Ordering::SeqCst), 1);
            let pending = inbox.pending_child_outcomes(id, target).await.unwrap();
            assert_eq!(pending.len(), 2);
            assert_eq!(pending[0].id, prior[0].id);
            assert_ne!(pending[1].id, prior[0].id);
            let mut resumed = store.load_session(id).await.unwrap().unwrap();
            assert!(read_runtime_state(&resumed).waiting_for_children.is_none());
            let successor = router.current_run_id(id).await.unwrap();
            let refresh = refresh_turn_boundary_with_inbox_for_run(
                &mut resumed,
                Some(coordinator.agent.storage()),
                Some(coordinator.agent.persistence()),
                Some(&inbox),
                Some(&successor),
            )
            .await;
            assert!(refresh.admission_error.is_none(), "{refresh:?}");
            assert_eq!(refresh.merged, 2);
            assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
            for envelope in pending {
                assert_eq!(
                    resumed
                        .messages
                        .iter()
                        .filter(|m| bamboo_domain::is_matching_session_message(m, &envelope))
                        .count(),
                    1
                );
            }
            if mode == "completed" {
                assert!(resumed
                    .messages
                    .last()
                    .unwrap()
                    .content
                    .contains("Second report"));
            }
        }
    }

    #[tokio::test]
    async fn last_sibling_joins_a_live_root_only_when_admitted_before_its_last_safe_point() {
        for consume in [true, false] {
            let (_home, store, inbox, coordinator, reservations, launches) =
                completion_inbox_fixture().await;
            let id = "sibling-parent";
            save_waiting_test_parent(
                &store,
                id,
                vec!["first".into(), "second".into()],
                ChildWaitPolicy::All,
            )
            .await;
            let mut parent = store.load_session(id).await.unwrap().unwrap();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router
                .register_session_run(&parent, "root-turn")
                .await
                .unwrap();
            save_completion_test_child(&store, id, "second", "running").await;
            let first = save_completion_test_child(&store, id, "first", "completed").await;
            coordinator.on_child_completed(first.clone()).await;
            let mut generation =
                admit_at_safe_point(&coordinator, &inbox, &mut parent, "root-turn").await;
            let second = save_completion_test_child(&store, id, "second", "completed").await;
            coordinator.on_child_completed(second.clone()).await;
            let pending = inbox.pending_child_outcomes(id, "second").await.unwrap();
            assert_eq!(pending.len(), 1);
            assert!(!pending[0].child_outcome_waits_for_run("root-turn"));
            assert!(
                read_runtime_state(&store.load_session(id).await.unwrap().unwrap())
                    .waiting_for_children
                    .is_none()
            );
            if consume {
                generation =
                    admit_at_safe_point(&coordinator, &inbox, &mut parent, "root-turn").await;
            }
            // The second callback may race the final model response. A
            // notification alone never advances the owner's admitted sequence.
            coordinator.on_child_completed(first).await;
            coordinator.on_child_completed(second).await;
            owner.begin_finalization().await;
            owner.finish(generation).await.unwrap();
            assert_eq!(reservations.load(Ordering::SeqCst), usize::from(!consume));
            assert_eq!(launches.load(Ordering::SeqCst), usize::from(!consume));
            if !consume {
                let successor = router.current_run_id(id).await.unwrap();
                admit_at_safe_point(&coordinator, &inbox, &mut parent, &successor).await;
            }
            assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
            let saved = store.load_session(id).await.unwrap().unwrap();
            assert_eq!(
                saved
                    .messages
                    .iter()
                    .filter(|message| bamboo_domain::is_matching_session_message(
                        message,
                        &pending[0]
                    ))
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn sibling_ack_between_parent_snapshot_and_inbox_lookup_joins_the_live_root() {
        for rearmed in [false, true] {
            let (_home, store, inbox, mut coordinator, _, launches) =
                completion_inbox_fixture().await;
            let id = "sibling-ack-race";
            save_waiting_test_parent(
                &store,
                id,
                vec!["first".into(), "second".into()],
                ChildWaitPolicy::All,
            )
            .await;
            let mut parent = store.load_session(id).await.unwrap().unwrap();
            let storage = Arc::new(CountingCompletionStorage::new(store.clone()));
            Arc::get_mut(&mut coordinator).unwrap().storage = storage.clone();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router
                .register_session_run(&parent, "root-turn")
                .await
                .unwrap();
            save_completion_test_child(&store, id, "second", "running").await;
            let first = save_completion_test_child(&store, id, "first", "completed").await;
            coordinator.on_child_completed(first).await;
            let before_ack = store.load_session(id).await.unwrap().unwrap();
            let mut generation =
                admit_at_safe_point(&coordinator, &inbox, &mut parent, "root-turn").await;
            if rearmed {
                let mut current = store.load_session(id).await.unwrap().unwrap();
                let mut state = read_runtime_state(&current);
                state.waiting_for_children.as_mut().unwrap().registered_at = Utc::now();
                write_runtime_state(&mut current, &state);
                store.save_session(&current).await.unwrap();
            }

            // The second callback's first read missed the first sibling's ACK.
            // Later reads see both the durable message and its permanent receipt.
            let second = save_completion_test_child(&store, id, "second", "completed").await;
            storage.return_once(before_ack, true);
            coordinator.on_child_completed(second).await;
            let pending = inbox.pending_child_outcomes(id, "second").await.unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].child_outcome_waits_for_run("root-turn"), rearmed);
            if !rearmed {
                generation =
                    admit_at_safe_point(&coordinator, &inbox, &mut parent, "root-turn").await;
            }
            owner.begin_finalization().await;
            owner.finish(generation).await.unwrap();
            assert_eq!(launches.load(Ordering::SeqCst), usize::from(rearmed));
            if rearmed {
                let next = router.current_run_id(id).await.unwrap();
                admit_at_safe_point(&coordinator, &inbox, &mut parent, &next).await;
            }
            assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
        }
    }

    #[tokio::test]
    async fn sibling_committed_during_partial_delivery_joins_before_activation() {
        for relaunched in [false, true] {
            let (_home, store, inbox, mut coordinator, _, launches) =
                completion_inbox_fixture().await;
            let id = "sibling-commit-race";
            save_waiting_test_parent(
                &store,
                id,
                vec!["first".into(), "second".into()],
                ChildWaitPolicy::All,
            )
            .await;
            save_completion_test_child(&store, id, "second", "running").await;
            let storage = Arc::new(CountingCompletionStorage::new(store.clone()));
            storage.return_once(store.load_session("second").await.unwrap().unwrap(), false);
            Arc::get_mut(&mut coordinator).unwrap().storage = storage.clone();
            let first = save_completion_test_child(&store, id, "first", "completed").await;
            let second = save_completion_test_child(&store, id, "second", "completed").await;
            if relaunched {
                // The callback initially sees its sealed generation. A retry must
                // re-read the same ID and reject that source after a relaunch.
                let mut new_run = store.load_session("first").await.unwrap().unwrap();
                storage.return_once(new_run.clone(), false);
                storage.return_once(new_run.clone(), true);
                new_run.advance_child_launch_generation().unwrap();
                new_run.set_last_run_status("running");
                store.save_session(&new_run).await.unwrap();
            }
            coordinator.on_child_completed(first).await;
            let parent = store.load_session(id).await.unwrap().unwrap();
            if relaunched {
                assert!(read_runtime_state(&parent).waiting_for_children.is_some());
                assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
                assert_eq!(launches.load(Ordering::SeqCst), 0);
                continue;
            }
            assert!(read_runtime_state(&parent).waiting_for_children.is_none());
            assert_eq!(inbox.inspect(id).await.unwrap().pending, 2);
            coordinator.on_child_completed(second).await;
            for child in ["first", "second"] {
                let pending = inbox.pending_child_outcomes(id, child).await.unwrap();
                assert_eq!(pending.len(), 1);
                let message = pending[0].to_provider_message().unwrap();
                assert!(message.content.contains("Remaining child sessions: 0."));
            }
            assert_eq!(launches.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn resumed_provider_snapshot_includes_the_sibling_already_being_published() {
        tokio::time::timeout(
            Duration::from_secs(15),
            publishing_sibling_at_startup("pair"),
        )
        .await
        .expect("publication, provider observation and owner finalization must finish");
    }

    #[tokio::test]
    async fn publishing_sibling_timeout_admits_the_first_result_before_producer_release() {
        tokio::time::timeout(
            Duration::from_secs(15),
            publishing_sibling_at_startup("timeout"),
        )
        .await
        .expect("parked producer blocked the first outcome");
    }

    #[tokio::test]
    async fn publishing_sibling_never_delays_steering_cancellation_or_other_waits() {
        for case in [
            "queued", "steering", "cancel", "abort", "targeted", "changed", "failure", "running",
        ] {
            tokio::time::timeout(Duration::from_secs(15), publishing_sibling_at_startup(case))
                .await
                .unwrap_or_else(|_| panic!("{case}: provider observation stalled"));
        }
    }

    fn named_wait_pair(parent: &mut Session, runtime: &mut AgentRuntimeState, targets: [&str; 2]) {
        use bamboo_agent_core::{FunctionCall, ToolCall};
        use serde_json::json;

        let ids = ["wait-a", "wait-b"];
        let calls = ids
            .into_iter()
            .zip(targets)
            .map(|(id, target)| ToolCall {
                id: id.into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "SubAgent".into(),
                    arguments: json!({"intent":"wait","target":target}).to_string(),
                },
            })
            .collect();
        parent.add_message(Message::assistant("", Some(calls)));
        let wait = runtime.waiting_for_children.as_mut().unwrap();
        wait.registered_by_tool_call_id = Some(ids[0].into());
        wait.registered_at = Utc::now();
        for id in ids {
            let mut receipt = Message::tool_result(
                id,
                json!({
                    "status":"waiting","waiting_on":1,"already_terminal_count":0,
                    "wait_for":"all","runtime_control":"waiting_for_children",
                })
                .to_string(),
            );
            receipt.metadata = Some(json!({
                "tool_name":"SubAgent","success":true,(PARENT_WAIT_ALL):false,
            }));
            parent.add_message(receipt);
        }
    }

    #[tokio::test]
    async fn two_named_waits_join_only_for_the_exact_publishing_pair() {
        for case in ["named", "reversed", "duplicate", "named_queued"] {
            tokio::time::timeout(Duration::from_secs(15), publishing_sibling_at_startup(case))
                .await
                .unwrap_or_else(|_| panic!("{case}: provider observation stalled"));
        }
    }

    #[test]
    fn two_named_waits_require_matching_calls_and_host_receipts() {
        let mut parent = Session::new("ordinary", "model");
        let mut runtime = AgentRuntimeState::new("waiting");
        runtime.waiting_for_children = Some(WaitingForChildrenState::for_children(
            vec!["first".into(), "second".into()],
            ChildWaitPolicy::All,
            Utc::now(),
        ));
        named_wait_pair(&mut parent, &mut runtime, ["first", "second"]);
        write_runtime_state(&mut parent, &runtime);
        let pair = explicit_pair_wait(&parent).expect("two registered waits");
        assert!(!parent_work::permits_progress_check(&parent, pair));

        let reject = |alter: fn(&mut Session)| {
            let mut changed = parent.clone();
            alter(&mut changed);
            assert!(explicit_pair_wait(&changed).is_none());
        };
        reject(|p| p.messages[1].tool_success = Some(false));
        reject(|p| p.messages[2].tool_success = Some(false));
        reject(|p| p.messages[2].metadata = None);
        reject(|p| p.messages[1].metadata.as_mut().unwrap()["tool_name"] = "Other".into());
        reject(|p| p.messages[1].content = "waiting".into());
        reject(|p| {
            let receipt = &mut p.messages[1].content;
            receipt.insert_str(1, r#""unexpected":true,"#);
        });
        reject(|p| p.messages[1].metadata.as_mut().unwrap()["success"] = false.into());
        reject(|p| p.messages[2].tool_call_id = Some("wait-a".into()));
        reject(|p| p.messages.swap(1, 2));
        reject(|p| p.messages[0].tool_calls = None);
        reject(|p| p.messages[0].tool_calls.as_mut().unwrap()[0].function.name = "Read".into());
        let mut expired = parent.clone();
        let mut expired_runtime = runtime.clone();
        let wait = expired_runtime.waiting_for_children.as_mut().unwrap();
        wait.timeout_at = Some(wait.registered_at);
        write_runtime_state(&mut expired, &expired_runtime);
        assert!(explicit_pair_wait(&expired).is_none());

        for tag in [None, Some("wait-b".into())] {
            let mut changed = parent.clone();
            let mut stale = runtime.clone();
            stale
                .waiting_for_children
                .as_mut()
                .unwrap()
                .registered_by_tool_call_id = tag;
            write_runtime_state(&mut changed, &stale);
            assert!(explicit_pair_wait(&changed).is_none());
        }
        for args in [
            r#"{"intent":"wait","target":"other"}"#,
            r#"{"intent":"wait","target":"first","until":{}}"#,
            r#"{"intent":"wait","target":"second","target":"first"}"#,
        ] {
            let mut changed = parent.clone();
            changed.messages[0].tool_calls.as_mut().unwrap()[0]
                .function
                .arguments = args.into();
            assert!(explicit_pair_wait(&changed).is_none(), "{args}");
        }
    }

    async fn publishing_sibling_at_startup(case: &str) {
        use crate::runtime::config::AgentLoopConfig;
        use crate::runtime::runner::round_prelude::refresh_round_boundary_with_observation;
        let (_home, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
        let id = "pair-publication";
        save_waiting_test_parent(
            &store,
            id,
            vec!["first".into(), "second".into()],
            ChildWaitPolicy::All,
        )
        .await;
        let mut parent = store.load_session(id).await.unwrap().unwrap();
        let mut runtime = read_runtime_state(&parent);
        let joins = matches!(case, "pair" | "named" | "reversed");
        parent.set_root_orchestration_prompt_enabled(true);
        match case {
            "named" | "named_queued" => {
                save_completion_test_child(&store, id, "third", "running").await;
                named_wait_pair(&mut parent, &mut runtime, ["first", "second"]);
            }
            "reversed" => named_wait_pair(&mut parent, &mut runtime, ["second", "first"]),
            "duplicate" => named_wait_pair(&mut parent, &mut runtime, ["first", "first"]),
            _ => {
                runtime
                    .waiting_for_children
                    .as_mut()
                    .unwrap()
                    .registered_by_tool_call_id = Some("launch".into());
                let mut receipt = Message::tool_result("wait", "waiting");
                receipt.metadata = Some(serde_json::json!({
                    (PARENT_WAIT_ALL): case != "targeted",
                    (PARENT_WORK_CONSIDERED): true,
                }));
                parent.add_message(receipt);
            }
        }
        write_runtime_state(&mut parent, &runtime);
        store.save_session(&parent).await.unwrap();
        let router = coordinator.agent.activation_router().unwrap();
        router.set_inbox(inbox.clone());
        let run = "resumed";
        let mut owner = router.register_session_run(&parent, run).await.unwrap();
        save_completion_test_child(&store, id, "second", "running").await;
        let status = if case == "failure" {
            "error"
        } else {
            "completed"
        };
        let first = save_completion_test_child(&store, id, "first", status).await;
        coordinator.on_child_completed(first).await;
        let messenger = coordinator.agent.session_messenger().unwrap().clone();
        let config = AgentLoopConfig {
            storage: Some(coordinator.agent.storage().clone()),
            persistence: Some(coordinator.agent.persistence().clone()),
            session_inbox: Some(inbox.clone()),
            guidance_active_run_id: Some(run.into()),
            session_update_router: Some(router.clone()),
            session_activation_notifications: Some(Arc::new(parking_lot::Mutex::new(
                router.subscribe(id).await,
            ))),
            ..Default::default()
        };
        // The running control parks before the second child finishes.
        // Other cases park only its callback, after the coordinator has
        // chosen the live owner and before Inbox delivery.
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let publisher = if case == "running" {
            let (entered, release) = (entered.clone(), release.clone());
            tokio::spawn(async move {
                entered.notify_one();
                release.notified().await;
                let second = save_completion_test_child(&store, id, "second", "completed").await;
                coordinator.on_child_completed(second).await
            })
        } else {
            let second = save_completion_test_child(&store, id, "second", "completed").await;
            tokio::spawn(
                BEFORE_CHILD_PUBLICATION.scope((entered.clone(), release.clone()), async move {
                    coordinator.on_child_completed(second).await
                }),
            )
        };
        entered.notified().await;
        let steering = SessionMessageEnvelope::user_input(id, "Human steering");
        if matches!(case, "queued" | "named_queued") {
            messenger.send(steering.clone()).await.unwrap();
        } else if case == "changed" {
            runtime
                .waiting_for_children
                .as_mut()
                .unwrap()
                .registered_by_tool_call_id = Some("new-launch".into());
            write_runtime_state(&mut parent, &runtime);
        }
        let cancel = tokio_util::sync::CancellationToken::new();
        // Do not charge test-machine scheduling or blocking file I/O against
        // the publication budget. The ordinary Tokio timer drives the timeout.
        tokio::time::pause();
        if case == "timeout" {
            let before = inbox.inspect(id).await.unwrap();
            let observing = Arc::new(tokio::sync::Notify::new());
            // Drop an in-flight observation. It owns neither the delivery nor
            // the wake, and retrying the provider boundary must still work.
            tokio::select! {
                _ = observing.notified() => (),
                _ = OBSERVING_CHILD_PUBLICATION.scope(observing.clone(),
                    refresh_round_boundary_with_observation(
                        &mut parent, &mut runtime, &config, None, &cancel, None, "abandoned", false,
                    )) => panic!("producer should still be parked"),
            }
            assert_eq!(inbox.inspect(id).await.unwrap(), before);
            assert_eq!(parent.messages.last().unwrap().role, Role::Tool);
        }
        {
            let refresh = refresh_round_boundary_with_observation(
                &mut parent,
                &mut runtime,
                &config,
                None,
                &cancel,
                None,
                "execution",
                false,
            );
            let observing = Arc::new(tokio::sync::Notify::new());
            let refresh = OBSERVING_CHILD_PUBLICATION.scope(observing.clone(), refresh);
            tokio::pin!(refresh);
            // Release on a real observation or an actual premature snapshot.
            // A slow filesystem cannot stand in for a joined publication.
            let premature = tokio::select! {
                result = &mut refresh => Some(result),
                _ = observing.notified() => None,
            };
            assert_eq!(
                premature.is_none(),
                joins || matches!(case, "steering" | "cancel" | "abort" | "timeout"),
                "{case}"
            );
            // Steering or cancellation must progress while the producer is
            // still parked. An aborted producer must release the observer too.
            let observed = tokio::time::Instant::now();
            let before_release = match case {
                "timeout" => {
                    let first = tokio::time::timeout(Duration::from_millis(30), refresh.as_mut())
                        .await
                        .expect("first result missed the publication budget");
                    assert!(!publisher.is_finished());
                    assert_eq!(first.as_ref().unwrap().2.len(), 1);
                    assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
                    Some(first)
                }
                "steering" => {
                    messenger.send(steering.clone()).await.unwrap();
                    Some(refresh.as_mut().await)
                }
                "cancel" => {
                    cancel.cancel();
                    Some(refresh.as_mut().await)
                }
                "abort" => {
                    publisher.abort();
                    Some(refresh.as_mut().await)
                }
                _ => premature,
            };
            let budget = Duration::from_millis(20);
            match case {
                "timeout" => assert!(observed.elapsed() >= budget),
                "cancel" | "steering" | "abort" => assert!(observed.elapsed() < budget, "{case}"),
                _ => {}
            }
            tokio::time::resume();
            release.notify_one();
            if case == "abort" {
                assert!(publisher.await.unwrap_err().is_cancelled());
            } else {
                publisher.await.unwrap();
            }
            let result = match before_release {
                Some(result) => result,
                None => refresh.await,
            };
            if case == "cancel" {
                assert!(matches!(
                    result,
                    Err(bamboo_agent_core::AgentError::Cancelled)
                ));
            } else {
                let (_, _, mut admitted) = result.unwrap();
                if matches!(case, "queued" | "named_queued" | "steering") {
                    assert!(bamboo_domain::is_matching_session_message(
                        admitted.last().unwrap(),
                        &steering
                    ));
                    admitted.pop();
                }
                assert_eq!(admitted.len(), if joins { 2 } else { 1 }, "{case}");
                for (message, expected) in admitted.iter().zip(["first", "second"]) {
                    let envelope = child_completion_recovery::inbox_envelope(message).unwrap();
                    let SessionMessageBody::ChildOutcome(outcome) = envelope.body else {
                        panic!("expected a ChildOutcome");
                    };
                    assert_eq!(outcome.child_session_id, expected);
                }
            }
        }
        owner.begin_finalization().await;
        owner
            .finish(
                parent
                    .session_inbox_admission()
                    .unwrap()
                    .last_admitted_sequence,
            )
            .await
            .unwrap();
        let successor = usize::from(!joins && case != "abort");
        assert_eq!(
            inbox.inspect(id).await.unwrap().pending,
            successor,
            "{case}"
        );
        assert_eq!(launches.load(Ordering::SeqCst), successor, "{case}");
    }

    // Stop at the real Chat provider boundary, after request preparation and
    // before any reply. Only count synthetic report markers in the lowered IR.
    struct ReportProbe {
        sent: tokio::sync::mpsc::Sender<[usize; 2]>,
        reply: tokio::sync::Notify,
    }

    #[async_trait]
    impl bamboo_llm::LLMProvider for ReportProbe {
        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[bamboo_agent_core::tools::ToolSchema],
            limit: Option<u32>,
            model: &str,
        ) -> bamboo_llm::provider::Result<bamboo_llm::LLMStream> {
            let counts = ["result-first", "result-second"].map(|report| {
                messages
                    .iter()
                    .map(|m| m.content.matches(report).count())
                    .sum()
            });
            self.sent.send(counts).await.unwrap();
            self.reply.notified().await;
            bamboo_llm::LLMProvider::chat_stream(
                &CompletedTestProvider,
                messages,
                tools,
                limit,
                model,
            )
            .await
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum SecondPublication {
        BeforeObservation,
        BeforeRequest,
        DuringRequest,
    }

    #[tokio::test]
    async fn broad_wait_provider_visibility_tracks_the_admitted_batch() {
        use SecondPublication::*;
        for phase in [BeforeObservation, BeforeRequest, DuringRequest] {
            tokio::time::timeout(Duration::from_secs(30), observe_pair_dispatch(phase))
                .await
                .unwrap_or_else(|_| panic!("{phase:?}: dispatch stalled"));
        }
    }

    async fn observe_pair_dispatch(phase: SecondPublication) {
        use crate::runtime::config::AgentLoopConfig;
        use crate::runtime::runner::{
            round_lifecycle::execute_llm_round,
            round_prelude::refresh_round_boundary_with_observation,
        };
        use bamboo_agent_core::{FunctionCall, ToolCall};
        use SecondPublication::*;

        let (_home, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
        let (id, run) = ("pair-dispatch", "resumed");
        save_waiting_test_parent(
            &store,
            id,
            vec!["first".into(), "second".into()],
            ChildWaitPolicy::All,
        )
        .await;
        let mut parent = store.load_session(id).await.unwrap().unwrap();
        parent.set_root_orchestration_prompt_enabled(true);
        parent.add_message(Message::user("Summarize both reports."));
        parent.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "wait".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "SubAgent".into(),
                    arguments: r#"{"intent":"wait"}"#.into(),
                },
            }]),
        ));
        let mut receipt = Message::tool_result("wait", r#"{"status":"waiting"}"#);
        receipt.metadata = Some(serde_json::json!({
            "tool_name":"SubAgent", (PARENT_WAIT_ALL): true, (PARENT_WORK_CONSIDERED): true,
        }));
        parent.add_message(receipt);
        store.save_session(&parent).await.unwrap();
        assert!(explicit_pair_wait(&parent).is_some());
        let router = coordinator.agent.activation_router().unwrap();
        router.set_inbox(inbox.clone());
        let mut owner = router.register_session_run(&parent, run).await.unwrap();
        let config = AgentLoopConfig {
            model_name: Some("model".into()),
            storage: Some(coordinator.agent.storage().clone()),
            persistence: Some(coordinator.agent.persistence().clone()),
            session_inbox: Some(inbox.clone()),
            guidance_active_run_id: Some(run.into()),
            session_update_router: Some(router.clone()),
            session_activation_notifications: Some(Arc::new(parking_lot::Mutex::new(
                router.subscribe(id).await,
            ))),
            ..Default::default()
        };
        save_completion_test_child(&store, id, "second", "running").await;
        let publish = async |child: &str| {
            let completion = save_completion_test_child(&store, id, child, "completed").await;
            coordinator.on_child_completed(completion).await;
            let mut pending = inbox.pending_child_outcomes(id, child).await.unwrap();
            assert_eq!(pending.len(), 1);
            let outcome = pending.pop().unwrap();
            assert!(!outcome.child_outcome_waits_for_run(run));
            assert!(!inbox.was_admitted(id, &outcome.id).await.unwrap());
            outcome
        };
        let first = publish("first").await;
        let mut second = None;
        if phase == BeforeObservation {
            second = Some(publish("second").await);
        }

        let cancel = tokio_util::sync::CancellationToken::new();
        let mut runtime = read_runtime_state(&parent);
        let (_, _, admitted) = refresh_round_boundary_with_observation(
            &mut parent,
            &mut runtime,
            &config,
            None,
            &cancel,
            None,
            "execution",
            false,
        )
        .await
        .unwrap();
        let together = phase == BeforeObservation;
        assert_eq!(admitted.len(), 1 + usize::from(together));
        assert!(inbox.was_admitted(id, &first.id).await.unwrap());
        if phase == BeforeRequest {
            second = Some(publish("second").await);
            let backlog = inbox.inspect(id).await.unwrap();
            assert_eq!((backlog.pending, backlog.claimed), (1, 0));
            assert_eq!(backlog.oldest_generation, Some(2));
        }

        // As in the normal pipeline, render from this turn's session, without
        // reloading the transcript. A final model reply gives no further turn.
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let probe = Arc::new(ReportProbe {
            sent: tx,
            reply: Default::default(),
        });
        let provider: Arc<dyn bamboo_llm::LLMProvider> = probe.clone();
        let (events, _receiver) = tokio::sync::mpsc::channel(128);
        {
            let round = execute_llm_round(
                &mut parent,
                &config,
                &provider,
                &events,
                &cancel,
                id,
                "model",
                &[],
                None,
                None,
                None,
            );
            tokio::pin!(round);
            tokio::select! {
                result = &mut round => panic!("no provider request: {:?}", result.err()),
                counts = rx.recv() => assert_eq!(counts, Some([1, usize::from(together)]), "{phase:?}"),
            }
            if phase == DuringRequest {
                second = Some(publish("second").await);
            }
            probe.reply.notify_one();
            assert_eq!(round.await.unwrap().stream_output.content, "done");
        }
        let second = second.unwrap();
        assert_eq!(inbox.was_admitted(id, &second.id).await.unwrap(), together);
        owner.begin_finalization().await;
        let cursor = parent.session_inbox_admission().unwrap();
        owner.finish(cursor.last_admitted_sequence).await.unwrap();
        assert_eq!(launches.load(Ordering::SeqCst), usize::from(!together));
        if !together {
            let next = router.current_run_id(id).await.unwrap();
            parent = store.load_session(id).await.unwrap().unwrap();
            admit_at_safe_point(&coordinator, &inbox, &mut parent, &next).await;
        }
        let saved = store.load_session(id).await.unwrap().unwrap();
        let cursor = saved.session_inbox_admission().unwrap();
        for (outcome, generation) in [(first, 1), (second, 2)] {
            let receipt = cursor.receipt_for(outcome.id.as_str()).unwrap();
            assert_eq!(receipt.generation, generation);
            assert!(inbox.was_admitted(id, &outcome.id).await.unwrap());
            assert_eq!(
                saved
                    .messages
                    .iter()
                    .filter(|m| bamboo_domain::is_matching_session_message(m, &outcome))
                    .count(),
                1
            );
        }
        let backlog = inbox.inspect(id).await.unwrap();
        assert_eq!((backlog.pending, backlog.claimed), (0, 0));
    }

    #[tokio::test]
    async fn ready_sibling_pair_joins_only_at_an_actual_safe_point() {
        for consume in [true, false] {
            let (home, store, inbox, coordinator, reservations, launches) =
                completion_inbox_fixture().await;
            let id = "ready-pair";
            save_waiting_test_parent(
                &store,
                id,
                vec!["first".into(), "second".into()],
                ChildWaitPolicy::All,
            )
            .await;
            let mut parent = store.load_session(id).await.unwrap().unwrap();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router
                .register_session_run(&parent, "root-turn")
                .await
                .unwrap();
            save_completion_test_child(&store, id, "second", "running").await;
            let first = save_completion_test_child(&store, id, "first", "completed").await;
            coordinator.on_child_completed(first).await;
            let second = save_completion_test_child(&store, id, "second", "completed").await;
            coordinator.on_child_completed(second.clone()).await;
            coordinator.on_child_completed(second).await;
            let mut outcomes = Vec::new();
            for child in ["first", "second"] {
                let mut pending = inbox.pending_child_outcomes(id, child).await.unwrap();
                assert_eq!(pending.len(), 1);
                let outcome = pending.pop().unwrap();
                assert!(!inbox.was_admitted(id, &outcome.id).await.unwrap());
                outcomes.push(outcome);
            }
            let mut generation = 0;
            if consume {
                generation =
                    admit_outcomes_at_safe_point(&coordinator, &inbox, &mut parent, "root-turn", 2)
                        .await;
            }
            owner.begin_finalization().await;
            owner.finish(generation).await.unwrap();
            assert_eq!(reservations.load(Ordering::SeqCst), usize::from(!consume));
            assert_eq!(launches.load(Ordering::SeqCst), usize::from(!consume));
            if !consume {
                // Even after reopening the Inbox under a new run both deliveries
                // remain claimable when the previous owner missed its safe point.
                let next = router.current_run_id(id).await.unwrap();
                let (reopened, inbox, coordinator, _, _) =
                    open_completion_inbox_fixture(home.path(), Default::default()).await;
                parent = reopened.load_session(id).await.unwrap().unwrap();
                admit_outcomes_at_safe_point(&coordinator, &inbox, &mut parent, &next, 2).await;
            }
            assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
            for outcome in outcomes {
                assert!(inbox.was_admitted(id, &outcome.id).await.unwrap());
                assert_eq!(
                    parent
                        .messages
                        .iter()
                        .filter(|message| bamboo_domain::is_matching_session_message(
                            message, &outcome
                        ))
                        .count(),
                    1
                );
            }
        }
    }

    #[tokio::test]
    async fn targeted_wait_joins_only_the_root_resumed_by_a_current_sibling() {
        check_targeted_wait(AgentStatusState::Running).await;
    }

    #[tokio::test]
    async fn targeted_wait_joins_during_the_first_resumed_provider_turn() {
        check_targeted_wait(AgentStatusState::Initializing).await;
    }

    async fn check_targeted_wait(status: AgentStatusState) {
        for case in [
            "admit",
            "no_turn",
            "rearmed",
            "replaced",
            "new_owner",
            "steering",
            "finalizing",
        ] {
            let (_home, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
            let id = "targeted-parent";
            save_waiting_test_parent(&store, id, vec!["target".into()], ChildWaitPolicy::All).await;
            let mut parent = store.load_session(id).await.unwrap().unwrap();
            parent.add_message(Message::user("Compare both reports"));
            let mut state = read_runtime_state(&parent);
            state
                .waiting_for_children
                .as_mut()
                .unwrap()
                .registered_by_tool_call_id = Some("wait".into());
            write_runtime_state(&mut parent, &state);
            let mut receipt = Message::tool_result(
                "wait",
                r#"{"status":"waiting","waiting_on":1,"wait_for":"all","runtime_control":"waiting_for_children"}"#,
            );
            receipt.metadata = Some(
                serde_json::json!({"tool_name":"SubAgent","success":true,(PARENT_WAIT_ALL):false}),
            );
            parent.add_message(receipt);
            store.save_session(&parent).await.unwrap();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());

            // A different Child interrupts the single-target wait. Adopt the
            // actual reservation, then commit and ACK its typed outcome.
            let mut first = typed_test_child(&parent, "first", "First report");
            first.parent_created_at = Some(parent.created_at);
            store.save_session(&first).await.unwrap();
            let mut target = Session::new_child_of("target", &parent, "model", "Child");
            target.set_last_run_status("running");
            store.save_session(&target).await.unwrap();
            coordinator
                .on_child_completed(typed_test_completion(&first))
                .await;
            let mut run = router.current_run_id(id).await.unwrap();
            let mut owner = router.register_session_run(&parent, &run).await.unwrap();
            let mut state = read_runtime_state(&parent);
            // Startup checkpoints Initializing before only the in-memory runner
            // advances to Running. The previous run's label can still be suspended.
            state.status = status;
            if status == AgentStatusState::Initializing {
                parent.set_last_run_status("suspended");
            }
            state.suspension = None;
            write_runtime_state(&mut parent, &state);
            parent.metadata.remove("runtime.suspend_reason");
            store.save_session(&parent).await.unwrap();
            let mut generation = admit_at_safe_point(&coordinator, &inbox, &mut parent, &run).await;
            if status == AgentStatusState::Initializing {
                let saved = store.load_session(id).await.unwrap().unwrap();
                let runtime = read_runtime_state(&saved);
                assert_eq!(runtime.status, status);
                assert!(runtime.suspension.is_none() && runtime.waiting_for_children.is_some());
                assert_eq!(saved.last_run_status().as_deref(), Some("suspended"));
            }
            match case {
                "rearmed" => {
                    let mut state = read_runtime_state(&parent);
                    state.waiting_for_children.as_mut().unwrap().registered_at = Utc::now();
                    write_runtime_state(&mut parent, &state);
                    store.save_session(&parent).await.unwrap();
                }
                "replaced" => {
                    // The same answer from another generation is not proof.
                    ChildCompletionSource::prepare(&mut first, "new-run", &Default::default());
                    store.save_session(&first).await.unwrap();
                }
                "new_owner" => {
                    owner.begin_finalization().await;
                    owner.finish(generation).await.unwrap();
                    run = "manual-owner".into();
                    owner = router.register_session_run(&parent, &run).await.unwrap();
                }
                "steering" => {
                    let user = SessionMessageEnvelope::user_input(id, "Recheck the scope");
                    inbox
                        .deliver_with_activation_intent(
                            &user,
                            SessionActivationPolicy::InterruptSpecificWait,
                            None,
                        )
                        .await
                        .unwrap();
                }
                "finalizing" => owner.begin_finalization().await,
                _ => {}
            }
            let mut second = typed_test_child(&parent, "target", "Second report");
            second.created_at = target.created_at;
            second.parent_created_at = Some(parent.created_at);
            ChildCompletionSource::prepare(&mut second, "target-run", &Default::default());
            store.save_session(&second).await.unwrap();
            let completion = typed_test_completion(&second);
            coordinator.on_child_completed(completion.clone()).await;
            let pending = inbox.pending_child_outcomes(id, "target").await.unwrap();
            assert_eq!(pending.len(), 1, "{case}");
            let joined = matches!(case, "admit" | "no_turn");
            assert_eq!(
                pending[0].child_outcome_waits_for_run(&run),
                !joined,
                "{case}"
            );
            if case == "admit" {
                generation = admit_at_safe_point(&coordinator, &inbox, &mut parent, &run).await;
                let message = parent.messages.last().unwrap();
                assert!(bamboo_domain::is_matching_session_message(
                    message,
                    &pending[0]
                ));
                assert_eq!(
                    message.metadata.as_ref().unwrap()["child_typed_result_included"],
                    true
                );
                assert!(message.content.contains("Second report"));
                assert!(inbox.was_admitted(id, &pending[0].id).await.unwrap());
                coordinator.on_child_completed(completion).await;
                assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
            }
            if case != "finalizing" {
                owner.begin_finalization().await;
            }
            owner.finish(generation).await.unwrap();
            assert_eq!(
                launches.load(Ordering::SeqCst),
                if case == "admit" { 1 } else { 2 },
                "{case}"
            );
        }
    }

    #[tokio::test]
    async fn last_sibling_keeps_a_successor_for_ineligible_pairs() {
        for (mode, status) in [
            ("staged", "completed"),
            ("rearmed", "completed"),
            ("finalizing", "completed"),
            ("admitted", "cancelled"),
            ("admitted", "error"),
        ] {
            let (_home, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
            let id = "protected-sibling-parent";
            save_waiting_test_parent(
                &store,
                id,
                vec!["first".into(), "second".into()],
                ChildWaitPolicy::All,
            )
            .await;
            let mut parent = store.load_session(id).await.unwrap().unwrap();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router
                .register_session_run(&parent, "root-turn")
                .await
                .unwrap();
            save_completion_test_child(&store, id, "second", "running").await;
            let first = save_completion_test_child(&store, id, "first", "completed").await;
            if mode == "staged" {
                let presentation = runtime_resume_message(&first, 1, Some("result-first"));
                let wait = read_runtime_state(&parent).waiting_for_children.unwrap();
                let staged = child_completion_envelope(
                    &first,
                    wait.registered_at,
                    Some("result-first".into()),
                    &presentation,
                );
                inbox.deliver(&staged).await.unwrap();
                assert!(inbox
                    .inspect_wake_readiness(id, Utc::now())
                    .await
                    .unwrap()
                    .ready
                    .is_none());
            } else {
                coordinator.on_child_completed(first).await;
            }
            if mode == "rearmed" {
                let mut current = store.load_session(id).await.unwrap().unwrap();
                let mut state = read_runtime_state(&current);
                state.waiting_for_children.as_mut().unwrap().registered_at = Utc::now();
                write_runtime_state(&mut current, &state);
                store.save_session(&current).await.unwrap();
            }
            if mode == "finalizing" {
                owner.begin_finalization().await;
            }
            let admit_first = mode == "admitted";
            let generation = if admit_first {
                admit_at_safe_point(&coordinator, &inbox, &mut parent, "root-turn").await
            } else {
                0
            };
            let second = save_completion_test_child(&store, id, "second", status).await;
            coordinator.on_child_completed(second).await;
            let pending = inbox.pending_child_outcomes(id, "second").await.unwrap();
            assert_eq!(pending.len(), 1);
            assert!(
                pending[0].child_outcome_waits_for_run("root-turn"),
                "{mode}"
            );
            if mode != "finalizing" {
                owner.begin_finalization().await;
            }
            owner.finish(generation).await.unwrap();
            assert_eq!(launches.load(Ordering::SeqCst), 1);
            let successor = router.current_run_id(id).await.unwrap();
            let claims = inbox.claim_for_turn(id, 8, Some(&successor)).await.unwrap();
            assert_eq!(claims.len(), if admit_first { 1 } else { 2 });
        }
    }

    #[tokio::test]
    async fn waited_completion_keeps_its_successor_fence_after_clearing_wait() {
        for (policy, status) in [
            (ChildWaitPolicy::All, "completed"),
            (ChildWaitPolicy::Any, "completed"),
            (ChildWaitPolicy::FirstError, "error"),
        ] {
            let (_home, store, inbox, coordinator, reservations, launches) =
                completion_inbox_fixture().await;
            let parent_id = "waited-parent";
            save_waiting_test_parent(&store, parent_id, vec!["waited-child".into()], policy).await;
            let completion =
                save_completion_test_child(&store, parent_id, "waited-child", status).await;
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router.register_run(parent_id, "parent-turn").await.unwrap();

            coordinator.on_child_completed(completion.clone()).await;
            // Retrying after the wait was cleared reuses the original durable
            // envelope; the new no-wait observation cannot remove its fence.
            coordinator.on_child_completed(completion).await;
            assert!(
                read_runtime_state(&store.load_session(parent_id).await.unwrap().unwrap())
                    .waiting_for_children
                    .is_none()
            );
            assert!(inbox
                .claim_for_turn(parent_id, 8, Some("parent-turn"))
                .await
                .unwrap()
                .is_empty());
            owner.begin_finalization().await;
            owner.finish(0).await.unwrap();
            assert_eq!(reservations.load(Ordering::SeqCst), 1);
            assert_eq!(launches.load(Ordering::SeqCst), 1);
            let successor = router.current_run_id(parent_id).await.unwrap();
            let claims = inbox
                .claim_for_turn(parent_id, 8, Some(&successor))
                .await
                .unwrap();
            assert_eq!(claims.len(), 1);
            assert!(claims[0]
                .envelope
                .child_outcome_waits_for_run("parent-turn"));
        }
    }

    #[tokio::test]
    async fn released_wait_keeps_late_siblings_on_the_same_owners_successor() {
        for (policy, first_status) in [
            (ChildWaitPolicy::Any, "completed"),
            (ChildWaitPolicy::FirstError, "error"),
        ] {
            let (_home, store, inbox, coordinator, reservations, launches) =
                completion_inbox_fixture().await;
            let parent_id = "released-wait-parent";
            save_waiting_test_parent(
                &store,
                parent_id,
                vec!["first-child".into(), "late-sibling".into()],
                policy,
            )
            .await;
            save_completion_test_child(&store, parent_id, "late-sibling", "running").await;
            let first =
                save_completion_test_child(&store, parent_id, "first-child", first_status).await;
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router.register_run(parent_id, "parent-turn").await.unwrap();

            coordinator.on_child_completed(first).await;
            assert!(
                read_runtime_state(&store.load_session(parent_id).await.unwrap().unwrap())
                    .waiting_for_children
                    .is_none()
            );
            // The durable wait is gone, but the current reasoning owner still
            // predates its release. A later sibling must not overtake the first
            // outcome merely because a fresh control-plane read now says None.
            let late =
                save_completion_test_child(&store, parent_id, "late-sibling", "completed").await;
            coordinator.on_child_completed(late).await;
            assert!(inbox
                .claim_for_turn(parent_id, 8, Some("parent-turn"))
                .await
                .unwrap()
                .is_empty());
            owner.begin_finalization().await;
            owner.finish(0).await.unwrap();
            assert_eq!(reservations.load(Ordering::SeqCst), 1);
            assert_eq!(launches.load(Ordering::SeqCst), 1);
            let successor = router.current_run_id(parent_id).await.unwrap();
            let claims = inbox
                .claim_for_turn(parent_id, 8, Some(&successor))
                .await
                .unwrap();
            assert_eq!(claims.len(), 2);
            assert!(claims
                .iter()
                .all(|claim| claim.envelope.child_outcome_waits_for_run("parent-turn")));
        }
    }

    #[tokio::test]
    async fn guardian_control_without_a_child_wait_still_waits_for_successor() {
        let (_home, store, inbox, coordinator, reservations, launches) =
            completion_inbox_fixture().await;
        let mut parent = active_parent(&store, false, false).await;
        let mut guardian = crate::runtime::guardian_state::ensure_guardian_state(&parent);
        guardian.record_spawn("guardian-child");
        write_guardian_state(&mut parent, guardian);
        store.save_session(&parent).await.unwrap();
        let mut child = Session::new_child("guardian-child", &parent.id, "model", "Guardian");
        child
            .metadata
            .insert("subagent_type".into(), "guardian".into());
        child.add_message(Message::assistant(
            r#"{"approve":true,"findings":[]}"#,
            None,
        ));
        child.set_last_run_status("completed");
        save_sourced_test_child(&store, &child).await;
        let completion = ChildCompletion {
            source: test_child_source(&store, &child.id).await,
            ..typed_test_completion(&child)
        };
        let router = coordinator.agent.activation_router().unwrap();
        router.set_inbox(inbox.clone());
        let mut owner = router
            .register_run(&parent.id, "parent-turn")
            .await
            .unwrap();

        coordinator.on_child_completed(completion).await;
        assert!(
            read_guardian_state(&store.load_session(&parent.id).await.unwrap().unwrap())
                .unwrap()
                .phase
                .is_reviewed()
        );
        assert!(inbox
            .claim_for_turn(&parent.id, 8, Some("parent-turn"))
            .await
            .unwrap()
            .is_empty());
        let background =
            save_completion_test_child(&store, &parent.id, "after-guardian-child", "completed")
                .await;
        coordinator.on_child_completed(background).await;
        assert!(inbox
            .claim_for_turn(&parent.id, 8, Some("parent-turn"))
            .await
            .unwrap()
            .is_empty());
        owner.begin_finalization().await;
        owner.finish(0).await.unwrap();
        assert_eq!(reservations.load(Ordering::SeqCst), 1);
        assert_eq!(launches.load(Ordering::SeqCst), 1);
        let successor = router.current_run_id(&parent.id).await.unwrap();
        let claims = inbox
            .claim_for_turn(&parent.id, 8, Some(&successor))
            .await
            .unwrap();
        assert_eq!(claims.len(), 2);
        assert!(claims
            .iter()
            .all(|claim| claim.envelope.child_outcome_waits_for_run("parent-turn")));
    }

    #[tokio::test]
    async fn rejected_guardian_resumes_supervisor_once_across_duplicate_and_reopen() {
        let (home, store, inbox, coordinator, reservations, launches) =
            completion_inbox_fixture().await;
        let mut parent = active_parent(&store, true, false).await;
        let mut state = crate::runtime::guardian_state::ensure_guardian_state(&parent);
        state.record_spawn("rejecting-guardian");
        write_guardian_state(&mut parent, state);
        store.save_session(&parent).await.unwrap();
        let mut child = Session::new_child("rejecting-guardian", &parent.id, "model", "Guardian");
        child.set_subagent_type("guardian");
        child.add_message(Message::assistant(
            r#"{"approve":false,"findings":["missing check"]}"#,
            None,
        ));
        child.set_last_run_status("completed");
        save_sourced_test_child(&store, &child).await;
        let completion = ChildCompletion {
            source: test_child_source(&store, &child.id).await,
            ..typed_test_completion(&child)
        };
        let router = coordinator.agent.activation_router().unwrap();
        router.set_inbox(inbox.clone());
        let mut owner = router
            .register_run(&parent.id, "parent-turn")
            .await
            .unwrap();
        coordinator.on_child_completed(completion.clone()).await;
        coordinator.on_child_completed(completion.clone()).await;
        assert_eq!(launches.load(Ordering::SeqCst), 0);
        owner.begin_finalization().await;
        owner.finish(0).await.unwrap();
        assert_eq!(reservations.load(Ordering::SeqCst), 1);
        assert_eq!(launches.load(Ordering::SeqCst), 1);
        let next = router.current_run_id(&parent.id).await.unwrap();
        let claims = inbox
            .claim_for_turn(&parent.id, 8, Some(&next))
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        acknowledge_replay_outcome(&store, inbox.as_ref(), &claims[0]).await;
        drop((coordinator, inbox, store));

        let (store, inbox, coordinator, reservations, launches) =
            open_completion_inbox_fixture(home.path(), Default::default()).await;
        coordinator.on_child_completed(completion).await;
        assert_eq!(inbox.inspect(&parent.id).await.unwrap().pending, 0);
        assert_eq!(reservations.load(Ordering::SeqCst), 0);
        assert_eq!(launches.load(Ordering::SeqCst), 0);
        let restored = store
            .load_runtime_control_plane(&parent.id)
            .await
            .unwrap()
            .unwrap();
        let view = crate::session_app::delivery::snapshot(&restored).await;
        assert_eq!(view["guardian_review_v1"]["last_verdict"], "rejected");
        assert_eq!(view["guardian_review_v1"]["last_finding_count"], 1);
        assert_eq!(view["delivery_status"], "untracked");
    }

    #[tokio::test]
    async fn background_source_rejection_has_no_delivery_or_parent_state_effect() {
        for foreign in [false, true] {
            let (_home, store, inbox, coordinator, reservations, launches) =
                completion_inbox_fixture().await;
            let parent = active_parent(&store, false, false).await;
            let child_parent = if foreign {
                "foreign-parent"
            } else {
                &parent.id
            };
            if foreign {
                store
                    .save_session(&Session::new(child_parent, "model"))
                    .await
                    .unwrap();
            }
            let mut completion =
                save_completion_test_child(&store, child_parent, "rejected-child", "completed")
                    .await;
            completion.parent_session_id = parent.id.clone();
            if !foreign {
                let mut successor = store.load_session("rejected-child").await.unwrap().unwrap();
                successor.add_message(Message::assistant("Newer child result", None));
                ChildCompletionSource::prepare(
                    &mut successor,
                    "newer-child-run",
                    &Default::default(),
                );
                store.save_session(&successor).await.unwrap();
            }
            let before =
                serde_json::to_value(store.load_session(&parent.id).await.unwrap().unwrap())
                    .unwrap();
            let router = coordinator.agent.activation_router().unwrap();
            router.set_inbox(inbox.clone());
            let mut owner = router
                .register_run(&parent.id, "parent-turn")
                .await
                .unwrap();

            coordinator.on_child_completed(completion).await;
            assert_eq!(inbox.inspect(&parent.id).await.unwrap().pending, 0);
            assert_eq!(
                serde_json::to_value(store.load_session(&parent.id).await.unwrap().unwrap())
                    .unwrap(),
                before
            );
            owner.begin_finalization().await;
            assert!(owner.finish(0).await.unwrap().is_none());
            assert_eq!(reservations.load(Ordering::SeqCst), 0);
            assert_eq!(launches.load(Ordering::SeqCst), 0);
        }
    }
}
