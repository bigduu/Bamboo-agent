//! A local process can be reaped, parked or retried. A remote mailbox
//! stays owned by its registry even if the broker connection fails.
use super::*;
use crate::external_agents::pool_decision::Attempt;
type Connection = (PooledWorker, Box<dyn bamboo_subagent::ChildLink>);

/// The same scoped requirements must drive both worker selection and reservation.
pub(super) struct RemotePlacement<'a> {
    route: &'a ScopedPlacementRoute,
    registry: bamboo_storage::v2::FileHostRegistry,
    store: &'a Arc<bamboo_storage::SessionStoreV2>,
    project_id: Option<bamboo_domain::ProjectId>,
    tools: BTreeSet<String>,
}

enum Registration<'a> {
    Fixed { child_id: &'a str },
    Pool { endpoint: &'a str },
}

impl Registration<'_> {
    fn worker(self, mailbox_id: String, role: &str) -> PooledWorker {
        let (agent_id, endpoint) = match self {
            Self::Fixed { child_id } => (child_id.to_owned(), String::new()),
            Self::Pool { endpoint } => (mailbox_id.clone(), endpoint.to_owned()),
        };
        let record = AgentRecord {
            agent_id,
            role: role.to_owned(),
            labels: Vec::new(),
            endpoint,
            pid: 0,
            version: String::new(),
            started_at: chrono::Utc::now(),
            lease_expires_at: chrono::Utc::now(),
        };

        PooledWorker {
            worker: SpawnedChild::remote(record),
            mailbox_id,
            parked_at: None,
        }
    }
}

impl<'a> RemotePlacement<'a> {
    pub(super) async fn open(
        route: &'a ScopedPlacementRoute,
        store: Option<&'a Arc<bamboo_storage::SessionStoreV2>>,
        spec: &ProvisionSpec,
        project_id: Option<bamboo_domain::ProjectId>,
    ) -> Result<Self, AgentError> {
        let store = store.ok_or_else(remote_broker_unavailable)?;
        let registry =
            bamboo_storage::v2::FileHostRegistry::new(store.bamboo_home_dir().to_path_buf())
                .await
                .map_err(|_| remote_broker_unavailable())?;
        let mut tools = route.requirements.required_tools.clone();
        if let Some(ceiling) = &spec.capabilities.native_tool_ceiling {
            tools.extend(ceiling.tools.iter().cloned());
        }

        Ok(Self {
            route,
            store,
            registry,
            project_id,
            tools,
        })
    }

    pub(super) async fn connect(
        &self,
        runner: &ActorChildRunner,
        spec: &ProvisionSpec,
        session: &Session,
        job: &SpawnJob,
        decision: Option<&mut Attempt<'_>>,
        cancel_token: &CancellationToken,
    ) -> Result<Connection, AgentError> {
        let route = self.route;
        let (mailbox_id, registration) = match &spec.placement {
            Placement::Remote { .. } => (
                route
                    .pinned_mailbox
                    .clone()
                    .ok_or_else(remote_broker_unavailable)?,
                Registration::Fixed {
                    child_id: &job.child_session_id,
                },
            ),
            Placement::Schedulable { .. } => (
                runner
                    .select_scoped_worker(
                        route,
                        &self.registry,
                        &session.id,
                        self.project_id.clone(),
                        &self.tools,
                        decision.ok_or_else(remote_broker_unavailable)?,
                    )
                    .await?,
                Registration::Pool {
                    endpoint: &route.endpoint,
                },
            ),
            Placement::Local => return Err(remote_broker_unavailable()),
        };
        let tls = bamboo_broker::client_config_trusting_cert(&route.ca_cert_file)
            .map_err(|_| remote_broker_unavailable())?;
        let connect = bamboo_broker::BrokerChildLink::connect_strict_with_tls_environment_lease(
            &route.endpoint,
            route.parent.clone(),
            &route.token,
            bamboo_subagent::AgentRef {
                session_id: mailbox_id.clone(),
                role: Some(route.worker_role.clone()),
            },
            tls,
        );
        let link = tokio::select! { biased;
            _ = cancel_token.cancelled() => return Err(AgentError::Cancelled),
            result = tokio::time::timeout(Duration::from_secs(30), connect) =>
                result.map_err(|_| remote_broker_unavailable())?.map_err(|_| remote_broker_unavailable())?,
        };

        Ok((
            registration.worker(mailbox_id, &spec.identity.role),
            Box::new(link),
        ))
    }

    pub(super) async fn reserve(
        &self,
        mailbox: &str,
        session: &Session,
        run_id: &str,
        cancel: &CancellationToken,
    ) -> Result<ActivePlacementLease, AgentError> {
        ActivePlacementLease::reserve(
            self.registry.clone(),
            self.store.clone(),
            self.route.clone(),
            mailbox.to_owned(),
            session.id.clone(),
            run_id.to_owned(),
            self.project_id.clone(),
            self.tools.clone(),
            cancel,
        )
        .await
    }
}

impl ActorChildRunner {
    pub(super) async fn connect_local(
        &self,
        pool_key: &str,
        spec: &ProvisionSpec,
        job: &SpawnJob,
    ) -> Result<Connection, AgentError> {
        // LOCAL = the mailbox bus (the unified transport): check out a warm
        // pooled worker (reuse a live parked one, else spawn fresh) and
        // drive it by mailbox id — no listen socket, no file discovery, no
        // respawn-on-connect-miss (the broker queues the Run until the
        // worker handles it). The legacy direct-WS path was retired; the bus
        // is required.
        let bus = self.bus.as_ref().ok_or_else(|| {
            AgentError::LLM(
                "local sub-agents require a mailbox bus (subagents.broker); none is \
     configured and the bus could not be embedded"
                    .to_string(),
            )
        })?;
        let actor = self.acquire_bus_worker(pool_key, spec).await?;
        let parent = bamboo_subagent::AgentRef {
            session_id: format!("p-{}", job.child_session_id),
            role: None,
        };
        let link = bamboo_broker::BrokerChildLink::connect_on(
            bamboo_broker::BrokerTarget::new(&bus.endpoint, bus.tls_ca_cert.as_deref()),
            parent,
            &bus.token,
            actor.mailbox_id.clone(),
        )
        .await
        .map_err(|e| AgentError::LLM(format!("broker child link connect failed: {e}")))?;

        Ok((actor, Box::new(link)))
    }

    pub(super) async fn retire_worker(
        &self,
        actor: PooledWorker,
        session: &mut Session,
        spec: &ProvisionSpec,
        pool_key: &str,
        completed: bool,
    ) {
        // Park the warm worker for reuse on a clean run, or kill it on
        // error/cancel (a wedged worker must not be reused). Remote / schedulable
        // workers are registry-managed — never ours to pool/kill, just drop.
        if !matches!(spec.placement, Placement::Local) {
            drop(actor);
        } else if spec.capabilities.required_child_context {
            if session
                .metadata
                .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            {
                let service = self.ticket_service.lock().recover_poison().clone();
                let runtime = self.session_inbox_runtime.lock().recover_poison().clone();
                let owned_run_id = crate::ticket_runtime::read_dispatch(session)
                    .ok()
                    .flatten()
                    .and_then(|dispatch| dispatch.receipt.map(|receipt| receipt.run_id));
                match actor.worker.kill_confirmed().await {
                    Ok(proof) => {
                        if let (Some(service), Some(runtime), Some(run_id)) =
                            (service, runtime, owned_run_id.as_deref())
                        {
                            if let Err(error) = crate::ticket_runtime::checkpoint_owned_ticket_stop(
                                &service, &runtime, session, run_id, &proof, completed,
                            )
                            .await
                            {
                                // The canonical terminal save can retain output
                                // and retry this stop fact before broker ACK.
                                tracing::warn!(child_id = %session.id, %error, "Ticket owned-process stop publication retained for reconciliation");
                            }
                        }
                    }
                    Err(error) => {
                        tracing::warn!(child_id = %session.id, %error, "Ticket process stop remains unconfirmed; resources retained");
                    }
                }
            } else {
                actor.worker.kill().await;
            }
        } else if completed {
            self.release_bus_worker(pool_key, actor).await;
        } else {
            actor.worker.kill().await;
        }
    }
}

pub(super) fn retry_unresponsive(
    placement: &Placement,
    required_context: bool,
    attempt: u8,
    result: &crate::runtime::runner::Result<Option<String>>,
) -> bool {
    !required_context
        && attempt == 0
        && matches!(placement, Placement::Local)
        && matches!(result, Err(AgentError::WorkerUnresponsive(_)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_registration_keeps_mailbox_and_logical_child_distinct() {
        let fixed = Registration::Fixed { child_id: "child" }.worker("box".into(), "role");
        let scheduled = Registration::Pool { endpoint: "broker" }.worker("box".into(), "role");
        for worker in [&fixed, &scheduled] {
            assert_eq!(worker.mailbox_id, "box");
            assert_eq!(worker.worker.record.role, "role");
            assert!(worker.parked_at.is_none());
            assert_eq!(worker.worker.record.pid, 0);
        }
        assert_eq!(fixed.worker.record.agent_id, "child");
        assert!(fixed.worker.record.endpoint.is_empty());
        assert_eq!(scheduled.worker.record.agent_id, "box");
        assert_eq!(scheduled.worker.record.endpoint, "broker");
    }

    #[test]
    fn only_the_first_silent_reusable_local_worker_can_be_replaced() {
        for placement in [
            Placement::Local,
            Placement::Remote {
                endpoint: "broker".into(),
            },
            Placement::Schedulable {
                pool: "pool".into(),
            },
        ] {
            for strict in [false, true] {
                for attempt in [0, 1, 2] {
                    let retry = |result| retry_unresponsive(&placement, strict, attempt, &result);
                    assert_eq!(
                        retry(Err(AgentError::WorkerUnresponsive("silent".into()))),
                        matches!(placement, Placement::Local) && !strict && attempt == 0
                    );
                    assert!(!retry(Ok(None)));
                    assert!(!retry(Err(AgentError::Cancelled)));
                    assert!(!retry(Err(AgentError::LLM("silent".into()))));
                }
            }
        }
    }
}
