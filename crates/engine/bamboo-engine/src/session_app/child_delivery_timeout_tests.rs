mod delivery_timeout {
    use super::*;
    use crate::runtime::execution::spawn::{ExternalChildRunner, SpawnJob};

    struct DelayedProof {
        store: Arc<bamboo_storage::SessionStoreV2>,
        calls: AtomicUsize,
        delay: Duration,
    }

    #[async_trait]
    impl ExternalChildRunner for DelayedProof {
        async fn should_handle(&self, _: &Session) -> bool {
            true
        }

        async fn execute_external_child(
            &self,
            _: &mut Session,
            _: &SpawnJob,
            _: tokio::sync::mpsc::Sender<bamboo_agent_core::AgentEvent>,
            _: tokio_util::sync::CancellationToken,
        ) -> crate::runtime::runner::Result<()> {
            unreachable!()
        }

        async fn commit_durable_child_delivery(
            &self,
            session: &Session,
            run: &str,
        ) -> Result<(), String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            let mut published = session.clone();
            assert!(ChildCompletionSource::publish_after_durable_delivery(
                &mut published,
                run
            )?);
            self.store.save_session(&published).await.unwrap();
            Ok(())
        }
    }

    #[tokio::test]
    async fn late_local_proof_delivers_only_revision_two() {
        rework(Case::Late).await;
    }

    #[tokio::test]
    async fn expired_local_proof_wakes_once_without_accepting_either_answer() {
        rework(Case::Expired).await;
    }

    #[tokio::test]
    async fn pending_broker_or_changed_local_checkpoint_gets_no_extension() {
        for case in [Case::Broker, Case::ChangedInput, Case::Successor] {
            rework(case).await;
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Case {
        Late,
        Expired,
        Broker,
        ChangedInput,
        Successor,
    }

    async fn rework(case: Case) {
        let late = case == Case::Late;
        let expires = case == Case::Expired;
        let (_temp, store, inbox, coordinator, _, launches) = completion_inbox_fixture().await;
        let id = "rework-manager";
        save_waiting_test_parent(&store, id, vec!["child-j".into()], ChildWaitPolicy::All).await;
        let mut parent = store.expect_session(id).await;
        let mut runtime = read_runtime_state(&parent);
        runtime.waiting_for_children.as_mut().unwrap().registered_at =
            Utc::now() - chrono::Duration::seconds(61);
        write_runtime_state(&mut parent, &runtime);
        parent.set_last_run_status("suspended");
        store.save_session(&parent).await.unwrap();
        let wait = read_runtime_state(&parent).waiting_for_children.unwrap();
        let mut child = Session::new_child_of("child-j", &parent, "model", "J");
        child.set_host_run_id("original");
        child.add_message(Message::assistant("619", None));
        child.set_last_run_status("completed");
        ChildCompletionSource::prepare(&mut child, "original", &Default::default());
        let original = ChildCompletionSource::from_committed_session(&child).unwrap();
        let prior = child.messages.iter().map(|m| m.id.clone()).collect();
        child.advance_child_launch_generation().unwrap();
        child.set_host_run_id("rework");
        child.add_message(Message::user("sum 298 and 409"));
        child.add_message(Message::assistant("707", None));
        child.set_last_run_status("completed");
        child.set_raw_metadata("runtime.local_task.state", "stopped");
        child.set_raw_metadata("runtime.local_task.run_id", "rework");
        child.set_raw_metadata(
            "runtime.local_task.child_birth",
            child.created_at.to_rfc3339(),
        );
        child.set_raw_metadata(
            "runtime.local_task.instance",
            uuid::Uuid::new_v4().to_string(),
        );
        child.set_raw_metadata("runtime.local_task.observed_at", Utc::now().to_rfc3339());
        ChildCompletionSource::prepare(&mut child, "rework", &prior);
        let revised = ChildCompletionSource::from_committed_session(&child).unwrap();
        assert!(ChildCompletionSource::defer_for_durable_delivery(&mut child, "rework").unwrap());
        let mut staged = child.clone();
        staged.set_last_run_status("running");
        match case {
            Case::ChangedInput => {
                staged.add_message(Message::user("new instructions"));
            }
            Case::Successor => {
                staged.advance_child_launch_generation().unwrap();
                staged.set_host_run_id("successor");
            }
            _ => {}
        }
        store.save_session(&staged).await.unwrap();

        let runner = DelayedProof {
            store: store.clone(),
            calls: AtomicUsize::new(0),
            delay: Duration::from_secs(if expires { 60 } else { 6 }),
        };
        // Cross the first deadline while the canonical record is still pending.
        // Drive timers explicitly so filesystem latency cannot advance the clock.
        tokio::time::pause();
        let result = {
            let proof = crate::sdk::spawn::commit_child_delivery(
                &runner,
                store.as_ref(),
                &child,
                "rework",
                true,
                case != Case::Broker,
            );
            tokio::pin!(proof);
            assert!(futures::poll!(&mut proof).is_pending());
            tokio::time::advance(Duration::from_millis(5100)).await;
            match futures::poll!(&mut proof) {
                std::task::Poll::Ready(result) => {
                    tokio::time::resume();
                    result
                }
                std::task::Poll::Pending => {
                    tokio::time::advance(Duration::from_secs(if expires { 6 } else { 1 })).await;
                    tokio::time::resume();
                    tokio::time::timeout(Duration::from_secs(5), proof)
                        .await
                        .unwrap()
                }
            }
        };
        assert_eq!(runner.calls.load(Ordering::SeqCst), 1);
        if late {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            assert_eq!(error, "Host child delivery proof commitment timed out");
            if !expires {
                let retained = store.expect_session(&child.id).await;
                assert_eq!(retained.host_run_id(), staged.host_run_id());
                assert_eq!(retained.last_run_status().as_deref(), Some("running"));
                assert!(ChildCompletionSource::from_committed_session(&retained).is_none());
                return;
            }
            child.set_last_run_status("error");
            child.set_last_run_error(error);
            child.synchronize_terminal_runtime_status();
            store.save_session(&child).await.unwrap();
        }
        let current = store.expect_session(&child.id).await;
        assert_eq!(
            ChildCompletionSource::from_committed_session(&current),
            late.then_some(revised)
        );
        assert!(original.result(&current, &parent).is_none());
        let mut states = HashMap::new();
        for _ in 0..2 {
            coordinator.sweep_child_waits(&mut states).await;
        }
        let claims = inbox.claim(id, 8).await.unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(launches.load(Ordering::SeqCst), 1);
        let remaining = read_runtime_state(&store.expect_session(id).await).waiting_for_children;
        match &claims[0].envelope.body {
            SessionMessageBody::ChildOutcome(outcome) if late => {
                assert_eq!(outcome.result.as_deref(), Some("707"));
                assert!(remaining.is_none());
            }
            SessionMessageBody::RuntimeInstruction(instruction) if !late => {
                let text = &instruction.provider_message.as_ref().unwrap().content;
                let notice = serde_json::to_string(text).unwrap();
                assert!(notice.contains("child-j") && notice.contains("timed out"));
                assert!(!notice.contains("619") && !notice.contains("707"));
                assert_eq!(remaining, Some(wait));
            }
            _ => panic!("unexpected delivery for revision two"),
        }
        inbox.ack(id, &claims[0]).await.unwrap();
        coordinator.sweep_child_waits(&mut HashMap::new()).await;
        assert_eq!(inbox.inspect(id).await.unwrap().pending, 0);
        assert_eq!(launches.load(Ordering::SeqCst), 1);
    }
}
