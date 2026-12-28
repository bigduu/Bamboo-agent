//! Delivery ownership lasts from the first claim through the last actor frame.
//! The caller orders detach relative to lease rollback and worker retirement.
use super::*;

pub(super) struct Owner<'a> {
    runtime: Option<&'a SessionInboxRuntimeBinding>,
    job: &'a SpawnJob,
    run_id: Option<String>,
}

impl<'a> Owner<'a> {
    pub(super) async fn attach(
        runtime: Option<&'a SessionInboxRuntimeBinding>,
        job: &'a SpawnJob,
    ) -> (Self, mpsc::UnboundedReceiver<u64>) {
        let (delivery_tx, delivery_rx) = mpsc::unbounded_channel::<u64>();
        let run_id = match runtime {
            Some(binding) => {
                let run_id = binding
                    .router
                    .attach_delivery_sink(&job.child_session_id, delivery_tx.clone())
                    .await;
                if run_id.is_none() {
                    tracing::debug!(
                        session_id = %job.child_session_id,
                        "actor driver had no current SessionInbox activation owner to bind"
                    );
                }
                run_id
            }
            None => None,
        };
        tracing::Span::current()
            .record("activation_run_id", run_id.as_deref().unwrap_or("unbound"));
        drop(delivery_tx);

        (
            Self {
                runtime,
                job,
                run_id,
            },
            delivery_rx,
        )
    }

    pub(super) fn id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    pub(super) async fn detach(&self) {
        if let (Some(binding), Some(run_id)) = (self.runtime, self.id()) {
            binding
                .router
                .detach_delivery_sink(&self.job.child_session_id, run_id)
                .await;
        }
    }

    pub(super) async fn claim_local(
        &self,
        session: &mut Session,
    ) -> Result<Vec<(SessionInboxClaim, SessionMessageDelivery)>, AgentError> {
        match (self.runtime, self.id()) {
            (Some(binding), Some(run_id)) => {
                claim_canonical_deliveries(binding, session, run_id, usize::MAX, None).await
            }
            _ => Ok(Vec::new()),
        }
    }

    pub(super) async fn verify_remote(
        &self,
        session: &Session,
        lineage: &[bamboo_domain::ActorSession],
        cancel_token: &CancellationToken,
    ) -> Result<(), AgentError> {
        let runtime = self.runtime.ok_or_else(remote_broker_unavailable)?;
        let current = remote_canonical_lineage(runtime, session).await;
        if current.as_deref().ok() != Some(lineage)
            || self.id().is_none_or(str::is_empty)
            || cancel_token.is_cancelled()
        {
            self.detach().await;
            return Err(if cancel_token.is_cancelled() {
                AgentError::Cancelled
            } else {
                remote_broker_unavailable()
            });
        }

        Ok(())
    }

    pub(super) async fn admit_ticket(
        &self,
        session: &mut Session,
        service: Option<&Arc<bamboo_tickets::TicketService>>,
    ) -> Result<(), AgentError> {
        if !session
            .metadata
            .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
        {
            return Ok(());
        }
        let service =
            service.ok_or_else(|| AgentError::LLM("Ticket authority unavailable".into()))?;
        let runtime = self
            .runtime
            .ok_or_else(|| AgentError::LLM("Ticket activation runtime unavailable".into()))?;
        let run_id = self
            .id()
            .ok_or_else(|| AgentError::LLM("Ticket activation owner missing".into()))?;
        crate::ticket_runtime::admit_ticket_run(service, runtime, session, run_id)
            .await
            .map_err(|e| AgentError::LLM(e.to_string()))
    }

    pub(super) async fn remote_policy(
        &self,
        session: &Session,
        permission_policy: Option<PermissionPolicyContext>,
        execution_epoch: u64,
    ) -> Result<Option<PermissionPolicyContext>, AgentError> {
        let mut policy = permission_policy.ok_or_else(|| {
            AgentError::LLM("remote_environment_permission_policy_missing".into())
        })?;
        let workspace = session
            .workspace
            .as_deref()
            .ok_or_else(|| AgentError::LLM("remote_environment_workspace_missing".into()))?;
        let run_id = self
            .id()
            .ok_or_else(|| AgentError::LLM("remote_environment_activation_missing".into()))?;
        let lease = bamboo_subagent::environment::EnvironmentLease::capture(
            workspace,
            &session.id,
            run_id,
            execution_epoch,
        )
        .await
        .map_err(|error| AgentError::LLM(error.into()))?;
        policy.workspace_path = None;
        policy.environment_lease = Some(lease);
        Ok::<_, AgentError>(Some(policy))
    }

    pub(super) async fn seed_remote(
        &self,
        session: &mut Session,
        lease: &ActivePlacementLease,
        required_context: Option<&bamboo_domain::ChildContextBinding>,
        run_spec: &mut RunSpec,
    ) -> Result<VecDeque<SessionInboxClaim>, AgentError> {
        let binding = self.runtime.ok_or_else(remote_broker_unavailable)?;
        let run_id = self.id().ok_or_else(remote_broker_unavailable)?;
        let pairs = claim_canonical_deliveries(
            binding,
            session,
            run_id,
            usize::MAX,
            Some((lease.actor_store.as_ref(), &lease.fence)),
        )
        .await?;
        if let Some(binding) = required_context {
            binding
                .validate_messages(&session.id, &session.messages)
                .map_err(|error| AgentError::Budget(error.to_string()))?;
        }
        run_spec.messages = session
            .messages
            .iter()
            .map(serde_json::to_value)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| remote_broker_unavailable())?;

        let (claims, deliveries) = pairs.into_iter().unzip();
        run_spec.initial_session_messages = deliveries;
        Ok(claims)
    }

    pub(super) async fn start_plain(
        &self,
        runner: &ActorChildRunner,
        store: &Arc<bamboo_storage::SessionStoreV2>,
        session: &mut Session,
        spec: &ProvisionSpec,
        permission_policy: Option<&PermissionPolicyContext>,
        readonly_actor: bool,
        mailbox: &str,
    ) -> Result<(PlainActorActivation, Option<PlainInitialBatch>), AgentError> {
        // The Run posture was resolved from Host configuration
        // before provisioning. Bind that exact revision and the
        // Host-selected local placement before claiming authority;
        // a worker event or display placement cannot supply either.
        let policy = permission_policy.ok_or_else(|| plain_actor_unsupported())?;
        let config = runner
            .permission_config
            .as_ref()
            .ok_or_else(|| plain_actor_unsupported())?;
        if config.policy_revision() != policy.revision
            || !matches!(spec.placement, Placement::Local)
        {
            return Err(plain_actor_unsupported());
        }
        store
            .bind_control_plane(
                &session.id,
                bamboo_domain::ActorControlPlaneBinding {
                    policy_revision: Some(policy.revision),
                    placement_intent: Some(bamboo_domain::ActorPlacementIntent::Local),
                },
            )
            .await
            .map_err(|error| AgentError::LLM(error.to_string()))?;
        PlainActorActivation::start_and_prepare(
            store.clone(),
            session,
            self.runtime.ok_or_else(|| plain_actor_unsupported())?,
            self.id(),
            runner.permission_config.clone(),
            !readonly_actor,
            spec.capabilities
                .initial_input_release_required
                .then_some(mailbox),
        )
        .await
    }
}

pub(super) fn messages(
    session: &Session,
    required_context: Option<&bamboo_domain::ChildContextBinding>,
) -> Result<Vec<serde_json::Value>, AgentError> {
    if let Some(binding) = required_context {
        binding
            .validate_messages(&session.id, &session.messages)
            .map_err(|error| AgentError::Budget(error.to_string()))?;
        session
            .messages
            .iter()
            .map(serde_json::to_value)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| {
                AgentError::Budget(bamboo_domain::ChildContextPacketError::Invalid.to_string())
            })
    } else {
        Ok(session
            .messages
            .iter()
            .filter_map(|message| serde_json::to_value(message).ok())
            .collect())
    }
}

// Recover an older Run's already Host-checkpointed Event/Outcome
// receipts before dispatching a successor. The private V2 ledger
// binds exact Child birth, Run, transcript prefix and broker
// Maildir identity. A different broker or an unproven final save
// blocks this activation instead of deleting the wrong mailbox.

pub(super) async fn recover(
    store: &bamboo_storage::SessionStoreV2,
    session: &Session,
    client: &mut dyn bamboo_subagent::ChildLink,
) -> Result<(), String> {
    let receipts = store
        .recover_broker_terminal_receipts(session)
        .await
        .map_err(|error| format!("Host broker receipt recovery blocked: {error}"))?;
    for receipt in receipts {
        // This path already owns a successor Run and its public
        // running marker. Old committed receipts authorize ACK
        // only; never publish the predecessor over that owner.
        if client.broker_parent_mailbox() != Some(receipt.parent_mailbox.as_str()) {
            return Err("old Child broker parent mailbox changed before ACK".to_string());
        }
        client
            .acknowledge_recovered_durable_frames(&receipt.broker_identity, &receipt.message_ids)
            .await
            .map_err(|error| format!("old Child broker ACK unconfirmed: {error}"))?;
        store
            .clear_acknowledged_broker_terminal_receipt(
                &receipt.session_id,
                receipt.created_at,
                &receipt.activation_run_id,
                &receipt.parent_mailbox,
            )
            .await
            .map_err(|error| format!("old Child broker ACK cleanup failed: {error}"))?;
    }
    Ok::<(), String>(())
}
