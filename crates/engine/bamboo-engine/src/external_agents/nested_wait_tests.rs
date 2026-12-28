mod nested_wait_tests {
    use super::*;
    use bamboo_agent_core::tools::{Tool, ToolCtx, ToolError, ToolOutcome, ToolResult};
    use bamboo_storage::SessionStoreV2;

    // Exercise the same terminal check as SubAgent.wait without depending on
    // the server's tool crate. Registration owns a fresh read under the writer.
    struct HostWait<'a> {
        store: &'a SessionStoreV2,
        caller: &'a Session,
        sibling_store: Option<&'a SessionStoreV2>,
    }

    #[async_trait]
    impl Tool for HostWait<'_> {
        fn name(&self) -> &str {
            "SubAgent"
        }
        fn description(&self) -> &str {
            "Register the Host's nested wait"
        }
        fn parameters_schema(&self) -> serde_json::Value {
            serde_json::json!({})
        }

        async fn invoke(
            &self,
            args: serde_json::Value,
            ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            assert_eq!(ctx.session_id(), Some(self.caller.id.as_str()));
            assert_eq!(
                args,
                serde_json::json!({"action":"wait","child_session_ids":["budget"]})
            );
            let (_, count) = self
                .store
                .register_child_wait_control_plane(
                    self.caller,
                    &[("budget".into(), Some(ctx.tool_call_id.to_string()))],
                    bamboo_domain::ChildWaitPolicy::All,
                    true,
                    Arc::new(|_| {}),
                )
                .await
                .unwrap();
            assert_eq!(count, 0, "the peer cancelled this reservation");
            if let Some(writer) = self.sibling_store {
                let live = Session::new_child_of("late", self.caller, "model", "new work");
                writer.save_session(&live).await.unwrap();
            }
            Ok(ToolOutcome::Completed(ToolResult::text(
                true,
                serde_json::json!({"status":"already_satisfied"}).to_string(),
            )))
        }
    }

    #[derive(Clone, Copy)]
    enum Sibling {
        None,
        Host,
        Peer,
    }

    #[tokio::test]
    async fn retry_accepts_peer_cancelled_reservation() {
        check_wait(Sibling::None).await;
    }

    #[tokio::test]
    async fn retry_preserves_a_new_local_child() {
        check_wait(Sibling::Host).await;
    }

    #[tokio::test]
    async fn retry_preserves_a_new_peer_child() {
        check_wait(Sibling::Peer).await;
    }

    async fn check_wait(sibling: Sibling) {
        let home = tempfile::tempdir().unwrap();
        let host = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let root = Session::new("root", "model");
        let child = Session::new_child_of("remote", &root, "model", "task");
        let budget = Session::new_child_of("budget", &child, "model", "reserve");
        for session in [&root, &child, &budget] {
            host.save_session(session).await.unwrap();
        }

        // A second store releases the Root budget. Do not wait for filesystem
        // notifications or refresh the Host's cached child status.
        let peer = SessionStoreV2::new(home.path().into()).await.unwrap();
        let now = chrono::Utc::now();
        let reservation = peer
            .claim_activation(&ActorActivationClaim {
                actor_id: budget.id.clone(),
                run_id: "budget-run".into(),
                lease_owner: "other-host".into(),
                lease_expires_at: now + chrono::Duration::minutes(2),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        peer.finish_activation_observed(
            &reservation.fence(),
            chrono::Utc::now(),
            ActorActivationFinish::Cancelled,
        )
        .await
        .unwrap();
        assert_eq!(
            host.list_child_run_statuses(&child.id).await.unwrap(),
            vec![(budget.id.clone(), None)]
        );

        let binding = actor_binding(
            host.clone(),
            Arc::new(bamboo_storage::FileSessionInbox::new(
                host.clone(),
                Default::default(),
            )),
            Arc::new(bamboo_storage::LockedSessionStore::new(host.clone())),
        );
        let _owner = binding
            .router
            .register_run(&child.id, "retry")
            .await
            .unwrap();
        let creation = bamboo_subagent::proto::ChildCreationIdentity {
            created_at: child.created_at,
            spawn_depth: child.spawn_depth,
        };
        let sibling_store = match sibling {
            Sibling::None => None,
            Sibling::Host => Some(host.as_ref()),
            Sibling::Peer => Some(&peer),
        };
        let result = ensure_active_nested_wait(
            &HostWait {
                store: &host,
                caller: &child,
                sibling_store,
            },
            &host,
            &binding,
            "retry",
            &child.id,
            &root.id,
            &child,
            &creation,
            None,
        )
        .await;
        if sibling_store.is_some() {
            assert!(matches!(result, Err(AgentError::LLM(reason))
                    if reason == "nested child remains active without a durable parent wait"));
        } else {
            assert!(!result.unwrap(), "the retry has no work left to wait for");
        }
    }
}
