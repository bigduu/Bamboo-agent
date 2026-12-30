// Exercise the real Child finalizer and file-backed Inbox. Use a previously
// admitted report so the owner has actually seen its assignment complete.
mod peer_completion_tests {
    use super::*;
    use crate::execution::runner_lifecycle::finalize_runner;
    use bamboo_domain::{session_peer_message_id, ToolCall};
    use serde_json::json;

    fn report(child: &mut Session, run: &str) -> ChildCompletion {
        child.add_message(Message::assistant(format!("done {run}"), None));
        child.set_host_run_id(run);
        child.set_last_run_status("completed");
        child.synchronize_terminal_runtime_status();
        ChildCompletionSource::prepare(child, run, &Default::default());
        ChildCompletion {
            parent_session_id: child.parent_session_id.clone().unwrap(),
            child_session_id: child.id.clone(),
            status: "completed".into(),
            error: None,
            completed_at: child.updated_at,
            source: ChildCompletionSource::from_committed_session(child),
        }
    }

    fn exchange(child: &mut Session, peer: &Session) {
        let mut q = SessionMessageEnvelope::user_input(&child.id, "question");
        q.kind = SessionMessageKind::PeerMessage;
        q.source = SessionMessageSource::Session {
            session_id: peer.id.clone(),
        };
        q.id = session_peer_message_id(
            &peer.id,
            peer.created_at,
            &child.id,
            child.created_at,
            "ask",
        );
        q.thread_id = Some(q.id.to_string());
        q.correlation_id = Some("ask".into());
        child.add_message(q.to_provider_message().unwrap());
        child.session_inbox_admission_mut().record(q.id.clone(), 1);
        let reply=ToolCall::function("reply","session_message",json!({
            "action":"reply","scope":"current_user","target_session_id":peer.id,
            "reply_to":q.id,"operation_id":"answer","delivery_intent":"trigger_turn","message":"answer"
        }).to_string());
        child.add_message(Message::assistant("", Some(vec![reply])));
        let mut receipt=Message::tool_result("reply",json!({
            "accepted":true,"admitted":true,"message_id":session_peer_message_id(&child.id,child.created_at,&peer.id,peer.created_at,"answer"),
            "inbox_generation":1,"activation":"activation_reserved","activation_error":null,"terminal":"not_observed"
        }).to_string());
        receipt.metadata = Some(json!({"success":true,"tool_name":"session_message"}));
        child.add_message(receipt);
    }

    #[derive(Clone, Copy)]
    enum Rearm {
        None,
        Same,
        Other,
    }

    #[tokio::test]
    async fn peer_completion_survives_replay_and_reopen_without_waking_the_parent() {
        exercise_delivery(Rearm::None).await;
    }

    #[tokio::test]
    async fn peer_completion_can_release_a_later_explicit_wait() {
        exercise_delivery(Rearm::Same).await;
    }

    #[tokio::test]
    async fn duplicate_peer_completion_keeps_a_different_child_wait_quiet() {
        exercise_delivery(Rearm::Other).await;
    }

    async fn exercise_delivery(rearm: Rearm) {
        let (home, store, inbox, coordinator, reservations, launches) =
            completion_inbox_fixture().await;
        let mut parent = active_parent(&store, false, false).await;
        let mut child = Session::new_child_of("member", &parent, "model", "Member");
        child.set_subagent_type("worker");
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        child.add_message(Message::user("assignment"));
        let initial = report(&mut child, "first");
        store.save_session(&child).await.unwrap();
        let router = coordinator.agent.activation_router().unwrap();
        router.set_inbox(inbox.clone());
        let mut owner = router.register_run(&parent.id, "owner").await.unwrap();
        coordinator.on_child_completed(initial).await;
        let generation = admit_at_safe_point(&coordinator, &inbox, &mut parent, "owner").await;
        parent.add_message(Message::assistant("received", None));
        parent.set_last_run_status("completed");
        parent.synchronize_terminal_runtime_status();
        coordinator
            .persistence
            .save_runtime_session(&mut parent)
            .await
            .unwrap();
        owner.begin_finalization().await;
        assert!(owner.finish(generation).await.unwrap().is_none());

        let previous = peer_completion::predecessor(&child).unwrap();
        assert!(
            coordinator
                .prior_result_accounted_for(&parent, &previous)
                .await
        );
        let mut reassigned = child.clone();
        reassigned.add_message(Message::user("another parent task"));
        let unseen = report(&mut reassigned, "not-notified").source.unwrap();
        // A previous task's ACK cannot cover a later task by this member.
        assert!(
            !coordinator
                .prior_result_accounted_for(&parent, &unseen)
                .await
        );
        let peer = Session::new("other", "model");
        store.save_session(&peer).await.unwrap();
        // A completed Child has a fenced Host writer. Take the same pending
        // launch and bind the next run before saving the second result.
        let mut predecessor = None;
        let (pending, eligible) = prepare_session_inbox_activation(
            &coordinator.persistence,
            &child.id,
            false,
            None,
            true,
            |latest| {
                predecessor = peer_completion::predecessor(latest);
                true
            },
        )
        .await
        .unwrap()
        .unwrap();
        assert!(eligible);
        assert_eq!(predecessor.as_ref(), Some(&previous));
        assert_eq!(pending.last_run_status().as_deref(), Some("pending"));
        store.begin_host_run(&pending, "second").await.unwrap();
        child = store.expect_session(&child.id).await;
        assert_eq!(child.host_run_id(), Some("second"));
        exchange(&mut child, &peer);
        let completion = report(&mut child, "second");
        store.save_session(&child).await.unwrap();
        let mut runner = AgentRunner::new();
        runner.run_id = "second".into();
        runner.inbox_predecessor = predecessor.map(Arc::new);
        let publisher = runner.retain_child_completion_publication(child.created_at);
        coordinator
            .agent_runners
            .write()
            .await
            .insert(child.id.clone(), runner);
        finalize_runner(&coordinator.agent_runners, &child.id, &Ok(())).await;
        assert!(
            coordinator
                .independent_peer_completion(&parent, &child, &completion)
                .await
        );
        let mut active = parent.clone();
        active.set_last_run_status("running");
        assert!(
            !coordinator
                .independent_peer_completion(&active, &child, &completion)
                .await
        );
        let mut other_owner = parent.clone();
        other_owner.messages.clear();
        assert!(
            !coordinator
                .independent_peer_completion(&other_owner, &child, &completion)
                .await
        );

        coordinator.on_child_completed(completion.clone()).await;
        drop(publisher);
        // A subsequent peer exchange can continue from a queued result.
        assert!(
            coordinator
                .prior_result_accounted_for(&parent, completion.source.as_ref().unwrap())
                .await
        );
        assert!(
            !coordinator
                .independent_peer_completion(&parent, &child, &completion)
                .await
        );
        coordinator.on_child_completed(completion.clone()).await;
        assert_eq!(reservations.load(Ordering::SeqCst), 0);
        assert_eq!(launches.load(Ordering::SeqCst), 0);
        let reopened_store = bamboo_storage::SessionStoreV2::shared_for_test(home.path()).await;
        let reopened: Arc<dyn SessionInboxPort> = Arc::new(bamboo_storage::FileSessionInbox::new(
            reopened_store,
            Default::default(),
        ));
        let backlog = reopened.inspect(&parent.id).await.unwrap();
        assert_eq!(backlog.pending, 1);
        assert!(!backlog.activation_pending());
        let pending = reopened
            .pending_child_outcomes(&parent.id, &child.id)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        if let Rearm::Same | Rearm::Other = rearm {
            let target = match rearm {
                Rearm::Other => {
                    let id = "still-running-child";
                    save_completion_test_child(&store, &parent.id, id, "running").await;
                    id.to_owned()
                }
                _ => child.id.clone(),
            };
            let mut state = read_runtime_state(&parent);
            state.status = AgentStatusState::Suspended;
            state.waiting_for_children = Some(WaitingForChildrenState::for_children(
                vec![target],
                ChildWaitPolicy::All,
                Utc::now(),
            ));
            parent.set_last_run_status("suspended");
            write_runtime_state(&mut parent, &state);
            coordinator
                .persistence
                .save_runtime_session(&mut parent)
                .await
                .unwrap();
            coordinator.on_child_completed(completion).await;
            let saved = store.expect_session(&parent.id).await;
            let ready = reopened.inspect(&parent.id).await.unwrap();
            assert_eq!(ready.pending, 1);
            if matches!(rearm, Rearm::Other) {
                assert_eq!(read_runtime_state(&saved), read_runtime_state(&parent));
                assert!(!ready.activation_pending());
                assert_eq!(reservations.load(Ordering::SeqCst), 0);
                assert_eq!(launches.load(Ordering::SeqCst), 0);
                return;
            }
            assert!(read_runtime_state(&saved).waiting_for_children.is_none());
            assert!(ready.activation_pending());
            assert_eq!(reservations.load(Ordering::SeqCst), 1);
            assert_eq!(launches.load(Ordering::SeqCst), 1);
            return;
        }
        let mut next = router.register_run(&parent.id, "later").await.unwrap();
        let generation = admit_at_safe_point(&coordinator, &reopened, &mut parent, "later").await;
        assert!(reopened
            .was_admitted(&parent.id, &pending[0].id)
            .await
            .unwrap());
        assert_eq!(reopened.inspect(&parent.id).await.unwrap().pending, 0);
        next.begin_finalization().await;
        assert!(next.finish(generation).await.unwrap().is_none());
        assert_eq!(reservations.load(Ordering::SeqCst), 0);
    }
}
