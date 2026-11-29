//! One immutable Root execution's actual per-session/account publication.

use super::{account_sink::ReservedAccountEvent, AccountEventSink};
use crate::execution::AgentRunner;
use bamboo_agent_core::AgentEvent;
use bamboo_domain::{RootActorRuntimeWrite, SessionAuthorityConflict, Storage};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{oneshot, RwLock};

#[derive(Clone)]
pub struct RootActorEventPublication {
    storage: Arc<dyn Storage>,
    account_sink: Arc<AccountEventSink>,
    owner: RootActorRuntimeWrite,
}

pub struct PreparedRootActorEvent {
    storage: Arc<dyn Storage>,
    owner: RootActorRuntimeWrite,
    account: Option<(ReservedAccountEvent, oneshot::Receiver<bool>)>,
}

impl RootActorEventPublication {
    pub fn new(
        storage: Arc<dyn Storage>,
        account_sink: Arc<AccountEventSink>,
        owner: RootActorRuntimeWrite,
    ) -> Self {
        Self {
            storage,
            account_sink,
            owner,
        }
    }

    pub fn matches_execution(&self, session_id: &str, run_id: &str) -> bool {
        self.owner.fence.actor_id == session_id && self.owner.fence.run_id == run_id
    }

    /// Numeric observations and a process-local opaque identifier, never the
    /// owner capability or lease-owner value.
    pub(crate) fn diagnostic_identity(&self) -> (u64, u64, String) {
        (
            self.owner.fence.lease_epoch,
            self.owner.fence.attempt,
            crate::execution::workspace_diagnostics::fence_fingerprint(&self.owner.fence),
        )
    }

    pub async fn publish(
        &self,
        session_id: &str,
        event: &AgentEvent,
        publish: Box<dyn FnOnce() -> bool + Send>,
    ) -> std::io::Result<()> {
        self.prepare(session_id, event)
            .await?
            .publish(publish)
            .await
    }

    /// Reserve account capacity before taking any local or physical publication guard.
    pub async fn prepare(
        &self,
        session_id: &str,
        event: &AgentEvent,
    ) -> std::io::Result<PreparedRootActorEvent> {
        let account = match self
            .account_sink
            .reserve_root_actor_event(self.storage.clone(), self.owner.clone(), session_id, event)
            .await
        {
            Ok(account) => account,
            Err(error) => {
                return Err(authority_conflict(self.storage.as_ref(), &self.owner)
                    .await
                    .unwrap_or(error));
            }
        };
        Ok(PreparedRootActorEvent {
            storage: self.storage.clone(),
            owner: self.owner.clone(),
            account,
        })
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the runner registry is busy")]
struct RunnerRegistryBusy;

impl PreparedRootActorEvent {
    pub async fn publish(self, publish: Box<dyn FnOnce() -> bool + Send>) -> std::io::Result<()> {
        let Self {
            storage,
            owner,
            account,
        } = self;
        let (reservation, confirmation) = account.unzip();
        storage
            .publish_root_actor_runtime_event(
                &owner,
                Box::new(move |check_current| {
                    check_current()?;
                    if !publish() {
                        return Err(std::io::Error::other(
                            "Root per-session event publication was retired",
                        ));
                    }
                    check_current()?;
                    if let Some(reservation) = reservation {
                        reservation.enqueue();
                    }
                    Ok(())
                }),
            )
            .await?;
        confirm_account_publication(storage.as_ref(), &owner, confirmation).await
    }

    /// Perform the registry mutation and broadcast together after the durable
    /// Root check. If the registry is busy, let the storage guards go before
    /// waiting so no registry holder can be blocked on our physical writer.
    pub async fn publish_to_runner(
        self,
        runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
        session_id: &str,
        run_id: &str,
        update: impl FnOnce(&mut AgentRunner) -> bool + Send + 'static,
    ) -> std::io::Result<()> {
        let Self {
            storage,
            owner,
            account,
        } = self;
        let (reservation, confirmation) = account.unzip();
        let pending = Arc::new(Mutex::new(Some((update, reservation))));
        loop {
            let registry = runners.clone();
            let candidate = pending.clone();
            let session_id = session_id.to_owned();
            let run_id = run_id.to_owned();
            let result = storage
                .publish_root_actor_runtime_event(
                    &owner,
                    Box::new(move |check_current| {
                        check_current()?;
                        let mut registry = registry
                            .try_write()
                            .map_err(|_| std::io::Error::other(RunnerRegistryBusy))?;
                        let runner = registry
                            .get_mut(&session_id)
                            .filter(|runner| runner.run_id == run_id)
                            .ok_or_else(|| {
                                std::io::Error::other(
                                    "Root per-session event publication was retired",
                                )
                            })?;
                        let (update, reservation) = candidate
                            .lock()
                            .unwrap()
                            .take()
                            .expect("only the successful registry attempt consumes the event");
                        let sent = update(runner);
                        drop(registry);
                        if !sent {
                            return Err(std::io::Error::other(
                                "Root per-session event publication was retired",
                            ));
                        }
                        check_current()?;
                        if let Some(reservation) = reservation {
                            reservation.enqueue();
                        }
                        Ok(())
                    }),
                )
                .await;
            if result
                .as_ref()
                .err()
                .and_then(std::io::Error::get_ref)
                .is_some_and(|error| error.is::<RunnerRegistryBusy>())
            {
                // Neither the event nor the ordered account reservation was
                // consumed. Wait for the live registry and try the same event.
                drop(runners.write().await);
                continue;
            }
            result?;
            break;
        }
        confirm_account_publication(storage.as_ref(), &owner, confirmation).await
    }
}

async fn confirm_account_publication(
    storage: &dyn Storage,
    owner: &RootActorRuntimeWrite,
    confirmation: Option<oneshot::Receiver<bool>>,
) -> std::io::Result<()> {
    // The account writer needs the same physical Root guards. Await only
    // after the per-session publication job has released those guards.
    if let Some(confirmation) = confirmation {
        if !tokio::time::timeout(std::time::Duration::from_secs(30), confirmation)
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or(false)
        {
            return Err(authority_conflict(storage, owner).await.unwrap_or_else(|| {
                std::io::Error::other("Root account final publication was not confirmed")
            }));
        }
    }
    Ok(())
}

/// Queue and receipt failures can mask an ownership change. Revalidate
/// without publishing or writing after the queue wait has ended so the
/// forwarder can interrupt the stale execution's exact transport.
async fn authority_conflict(
    storage: &dyn Storage,
    owner: &RootActorRuntimeWrite,
) -> Option<std::io::Error> {
    storage
        .publish_root_actor_runtime_event(owner, Box::new(|check_current| check_current()))
        .await
        .err()
        .filter(|error| {
            error
                .get_ref()
                .is_some_and(|cause| cause.is::<SessionAuthorityConflict>())
        })
}
