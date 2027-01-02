//! Server Host adapter for the independent orchestration policy crate.
use super::*;
use bamboo_orchestration::{ReadyDispatch, ReadyWorkHost};

impl TicketApplication {
    pub async fn install_ready_work_policy(&self, policy: ReadyWorkPolicy) -> Result<()> {
        self.install_observed_ready_work_policy(policy)
            .await
            .map(drop)
    }

    pub(super) async fn install_observed_ready_work_policy(
        &self,
        policy: ReadyWorkPolicy,
    ) -> Result<bamboo_orchestration::ReadyPolicyObserver> {
        self.record_update_dispatch().await?;
        self.ready_scheduler.install_observed(self, policy).await
    }

    pub async fn revoke_ready_work_policy(&self) {
        self.ready_scheduler.revoke().await;
    }

    pub fn wake_ready_work(&self) {
        self.ready_scheduler.wake();
    }

    pub async fn reconcile_ready_work(&self) -> Result<ReadyReconcile> {
        self.ready_scheduler.reconcile(self).await
    }

    pub(in crate::app_state) fn spawn_ready_worker(
        self: &Arc<Self>,
        shutdown: tokio_util::sync::CancellationToken,
    ) {
        let host: Arc<dyn ReadyWorkHost> = self.clone();
        self.ready_scheduler.spawn(Arc::downgrade(&host), shutdown);
    }

    pub(in crate::app_state) async fn shutdown_ready_worker(&self) {
        self.work_reviews.stop_admission();
        self.ready_scheduler.shutdown().await;
        if let Err(error) = self.patrol_calls.quiesce().await {
            tracing::warn!(?error, "Patrol calls did not quiesce");
        }
        let work_review_drain = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (service, authority) = self.authority(Principal::Runtime).await?;
            self.work_reviews
                .drain_accounting(&service, &authority)
                .await
        })
        .await;
        if !matches!(work_review_drain, Ok(Ok(()))) && self.service().is_ok() {
            tracing::warn!("Work Review shutdown could not confirm accounting drained");
        }
        if self.patrol_calls.needs_accounting() {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let (service, authority) = self.authority(Principal::Runtime).await?;
                self.reconcile_semantic_accounting(&service, &authority)
                    .await
            })
            .await;
        }
        if self.patrol_calls.needs_accounting() {
            tracing::warn!("Patrol shutdown left unsettled Work token reservations");
        }
    }
}

#[async_trait::async_trait]
impl ReadyWorkHost for TicketApplication {
    async fn authority(&self) -> Result<(Arc<TicketService>, Authority)> {
        TicketApplication::authority(
            self,
            Principal::Supervisor {
                session_id: DEFAULT_SUPERVISOR_SESSION_ID.into(),
            },
        )
        .await
    }

    async fn work_dispatch_capacity(&self) -> Option<std::num::NonZeroU32> {
        self.config
            .read()
            .await
            .features
            .work_execution
            .max_parallel
    }

    async fn check_budget(&self, max_rounds: u32) -> Result<()> {
        Error::deny_if(
            self.adapter
                .get()
                .is_some_and(|adapter| !adapter.supports_native_ticket_budget()),
            "Ready Work requires the assembled native Tokio backend",
        )?;
        let config = self.config.read().await;
        Error::unavailable_if(
            !config.features.ticket_mutation || !config.features.ticket_dispatch,
            "Ticket scheduling features are disabled",
        )?;
        Error::block_if(
            !config
                .run_budget
                .max_rounds
                .is_some_and(|n| n > 0 && n <= max_rounds),
            "a finite configured run round ceiling is required",
        )?;
        Ok(())
    }

    async fn reconcile_program_patrol(
        &self,
        selection: &bamboo_orchestration::patrol::program::ProgramSelection<'_>,
        fence: &bamboo_orchestration::ReadyAdmissionFence,
    ) -> Result<()> {
        self.reconcile_ready_program_patrol(selection, fence).await
    }

    async fn preflight(&self, command: &Command) -> Result<()> {
        let service = self.service()?;
        let (_, snapshot) = service.published()?;
        let bamboo_orchestration::dispatch::Admission::Prepare(starts) =
            bamboo_orchestration::dispatch::decide(&snapshot, command)?
        else {
            return Ok(());
        };
        self.validate_project_snapshot_operations(&snapshot, &command.operations)?;
        self.preflight_ticket_starts(starts).await
    }

    async fn ensure(
        &self,
        key: &str,
        spec: &DispatchSpec,
        max_rounds: u32,
    ) -> Result<ReadyDispatch> {
        self.ensure_ready_dispatch(key, spec, max_rounds, None)
            .await
    }
    async fn dispatch(&self, command: &Command, max_rounds: u32) -> Result<ReadyDispatch> {
        self.dispatch_ready_command(command, max_rounds, None).await
    }
    async fn ensure_fenced(
        &self,
        key: &str,
        spec: &DispatchSpec,
        max_rounds: u32,
        fence: &bamboo_orchestration::ReadyAdmissionFence,
    ) -> Result<ReadyDispatch> {
        fence.check()?;
        self.ensure_ready_dispatch(key, spec, max_rounds, Some(fence))
            .await
    }
    async fn dispatch_fenced(
        &self,
        command: &Command,
        max_rounds: u32,
        fence: &bamboo_orchestration::ReadyAdmissionFence,
    ) -> Result<ReadyDispatch> {
        fence.check()?;
        self.dispatch_ready_command(command, max_rounds, Some(fence))
            .await
    }
}

impl TicketApplication {
    async fn ensure_ready_dispatch(
        &self,
        key: &str,
        spec: &DispatchSpec,
        max_rounds: u32,
        fence: Option<&bamboo_orchestration::ReadyAdmissionFence>,
    ) -> Result<ReadyDispatch> {
        match self
            .ensure_with_round_ceiling(key, spec, Some(max_rounds), fence)
            .await?
        {
            ticket_runtime::DispatchObservation::OutcomeUnknown { reason, .. } => {
                Ok(ReadyDispatch::Blocked {
                    kind: ReadyBlockKind::OutcomeUnknown,
                    reason,
                })
            }
            _ => Ok(ReadyDispatch::Observed {
                dispatch_key: key.into(),
            }),
        }
    }

    async fn dispatch_ready_command(
        &self,
        command: &Command,
        max_rounds: u32,
        fence: Option<&bamboo_orchestration::ReadyAdmissionFence>,
    ) -> Result<ReadyDispatch> {
        let response = self
            .dispatch_with_round_ceiling(
                Principal::Supervisor {
                    session_id: DEFAULT_SUPERVISOR_SESSION_ID.into(),
                },
                command,
                Some(max_rounds),
                fence,
            )
            .await?;
        if response["errors"]
            .as_array()
            .is_some_and(|errors| !errors.is_empty())
        {
            let kind = match response["errors"][0]["status_code"].as_u64() {
                Some(403) => ReadyBlockKind::Permission,
                Some(409 | 422) => ReadyBlockKind::Configuration,
                Some(423) => ReadyBlockKind::Resource,
                _ => ReadyBlockKind::Transient,
            };
            return Ok(ReadyDispatch::Blocked {
                kind,
                reason: response["errors"].to_string(),
            });
        }
        if response["runtime"].as_array().is_some_and(|observations| {
            observations
                .iter()
                .any(|o| o["observation"]["status"] == "outcome_unknown")
        }) {
            return Ok(ReadyDispatch::Blocked {
                kind: ReadyBlockKind::OutcomeUnknown,
                reason: "runtime admission outcome is unknown; retained the same intent".into(),
            });
        }
        let (_, snapshot) = self.service()?.published()?;
        let Some(Operation::Start { work_id, .. }) = command.operations.last() else {
            return Err(Error::IdempotencyConflict);
        };
        let assignment =
            bamboo_orchestration::dispatch::published(&snapshot, &command.operation_id, work_id)?
                .filter(|a| response["receipt"]["ids"]["assignment"] == a.id)
                .ok_or_else(|| Error::unavailable("claimed Assignment missing"))?;
        Ok(ReadyDispatch::Observed {
            dispatch_key: assignment.dispatch_key.clone(),
        })
    }
}
