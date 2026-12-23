//! Shared adapter implementing `ChildSessionPort` for server-side child session tools.
//!
//! The unified `SubAgentTool` delegates to this adapter instead of
//! duplicating `ChildSessionPort` implementations.

mod write_scope;
use std::collections::HashMap;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use chrono::Utc;
use serde_json::json;
use tokio::sync::{broadcast, RwLock};
use tokio::time::{sleep, Duration, Instant};

use crate::app_state::{AgentRunner, AgentStatus};
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::{AgentEvent, Session, SessionKind};
use bamboo_domain::session::runtime_state::{AgentRuntimeState, ChildWaitPolicy};
use bamboo_domain::{
    ActorSnapshotLimits, ActorSnapshotPort, ActorSnapshotPrincipal, ChildSteeringInput,
    ChildSteeringRecord, PublicLocalTaskState, SessionInboxAdministrationPrincipal,
    SessionInboxLimits, SessionInboxPort,
};
use bamboo_engine::execution::spawn::{SpawnJob, SpawnScheduler};
use bamboo_engine::session_app::child_session::{
    apply_child_session_update, ChildRunnerInfo, ChildSessionEntry, ChildSessionError,
    ChildSessionMessageDelivery, ChildSessionPort, ChildSessionUpdate, DeleteChildResult,
    ResidentIdleAssignment, SubagentResolutionPort,
};
use bamboo_llm::Config;
use bamboo_storage::{LockedSessionStore, SessionIndexEntry, SessionStoreV2};

mod steering;
#[cfg(test)]
pub(crate) use steering::ChildSteeringTestBoundary;

/// Standalone adapters own their scheduler. Installed Host callbacks borrow
/// it because the scheduler routes back through those same callbacks.
#[derive(Clone)]
pub(crate) enum SchedulerBinding {
    Standalone(Arc<SpawnScheduler>),
    Host(Weak<SpawnScheduler>),
}

impl SchedulerBinding {
    pub(crate) fn acquire(&self) -> Option<Arc<SpawnScheduler>> {
        match self {
            Self::Standalone(scheduler) => Some(scheduler.clone()),
            Self::Host(scheduler) => scheduler.upgrade(),
        }
    }
}

/// Server-side adapter that bridges domain `ChildSessionPort` to infrastructure.
///
/// Holds all shared state needed by `SubAgentTool`.
/// Implements the full `ChildSessionPort` trait with real methods (no stubs).
#[derive(Clone)]
pub struct ChildSessionAdapter {
    pub(crate) session_store: Arc<SessionStoreV2>,
    pub(crate) storage: Arc<dyn Storage>,
    /// Server adapters share AppState's exact manager. A standalone worker
    /// has no owned browser and retains the existing storage-only path.
    pub(crate) browser: Option<Arc<crate::browser::BrowserManager>>,
    pub(crate) persistence: Arc<LockedSessionStore>,
    pub(crate) session_messenger: Option<Arc<bamboo_engine::SessionMessenger>>,
    pub(crate) scheduler: SchedulerBinding,
    pub(crate) sessions_cache: bamboo_engine::SessionCache,
    pub(crate) agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    pub(crate) session_event_senders: Arc<RwLock<HashMap<String, broadcast::Sender<AgentEvent>>>>,
    /// Optional subagent model resolver: maps subagent_type → provider+model ref.
    pub(crate) subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
    /// Application config for resolving subagent routing and external agent profiles.
    pub(crate) config: Arc<RwLock<Config>>,
    /// Authoritative Project registry for child workspace ownership checks.
    /// Out-of-process worker embeddings may omit it and retain confinement-only
    /// validation; the server always supplies it.
    pub(crate) project_store: Option<Arc<bamboo_projects::ProjectStore>>,
    pub(crate) workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    /// Coalesces concurrent parent-wait registrations for the same parent that
    /// arrive in one spawn round (the LLM emitting several `SubAgent.create`
    /// calls at once → `join_all`) into a single parent persist. See
    /// [`ChildSessionAdapter::register_parent_wait_for_child`].
    pub(crate) parent_wait_slots: Arc<dashmap::DashMap<String, Arc<ParentWaitSlot>>>,
    /// A boot reconciliation pass may be repeated while its first enqueue is
    /// still pending. Retain one queue admission per child/generation in this
    /// process; a new process reconstructs it from durable intent.
    pub(crate) recovered_launches: Arc<dashmap::DashMap<String, u64>>,
}

/// Per-parent coalescing slot for batched wait registration.
///
/// `flush_lock` is a barrier distinct from the persistence per-session lock
/// (using the latter here would deadlock, since the flush itself takes it). The
/// first registration to win the barrier drains `pending` and persists the whole
/// batch once; concurrent registrations that find `pending` already drained were
/// persisted by that holder before it released the barrier, so they return
/// without an extra write.
#[derive(Default)]
pub(crate) struct ParentWaitSlot {
    flush_lock: tokio::sync::Mutex<()>,
    pending: parking_lot::Mutex<Vec<(String, Option<String>)>>,
}

const AGENT_RUNTIME_STATE_METADATA_KEY: &str = "agent.runtime.state";

/// Terminal child run statuses, as mirrored into the session index. A child not
/// in one of these states is considered active (still pending/running).
fn is_terminal_child_status(status: &str) -> bool {
    matches!(
        status,
        "completed" | "error" | "timeout" | "cancelled" | "skipped"
    )
}

fn read_runtime_state(session: &Session) -> AgentRuntimeState {
    session
        .agent_runtime_state
        .clone()
        .or_else(|| {
            session
                .metadata
                .get(AGENT_RUNTIME_STATE_METADATA_KEY)
                .and_then(|raw| serde_json::from_str::<AgentRuntimeState>(raw).ok())
        })
        .unwrap_or_else(|| AgentRuntimeState::new(format!("{}-wait", session.id)))
}

fn write_runtime_state(session: &mut Session, runtime_state: &AgentRuntimeState) {
    session.agent_runtime_state = Some(runtime_state.clone());
    if let Ok(serialized) = serde_json::to_string(runtime_state) {
        session
            .metadata
            .insert(AGENT_RUNTIME_STATE_METADATA_KEY.to_string(), serialized);
    }
}

impl ChildSessionAdapter {
    fn scheduler(&self) -> Result<Arc<SpawnScheduler>, ChildSessionError> {
        self.scheduler
            .acquire()
            .ok_or_else(|| ChildSessionError::Execution("Child scheduler is unavailable".into()))
    }

    /// Carry a live Host check through durable launch preparation and scheduler
    /// capacity waits. The scheduler checks it inside the actual queue commit.
    pub(crate) async fn admit_child_run_checked(
        &self,
        parent: &Session,
        child: &Session,
        gate: Option<&bamboo_domain::AdmissionGate>,
        admission_check: Option<&bamboo_engine::execution::spawn::QueueAdmissionCheck>,
    ) -> Result<bamboo_domain::AdmissionCommit<()>, ChildSessionError> {
        self.admit_child_run_revalidated(
            parent,
            child,
            gate,
            admission_check,
            Box::pin(async { Ok(()) }),
        )
        .await
    }

    pub(crate) async fn admit_child_run_revalidated(
        &self,
        parent: &Session,
        child: &Session,
        gate: Option<&bamboo_domain::AdmissionGate>,
        admission_check: Option<&bamboo_engine::execution::spawn::QueueAdmissionCheck>,
        preflight: futures::future::BoxFuture<'_, Result<(), String>>,
    ) -> Result<bamboo_domain::AdmissionCommit<()>, ChildSessionError> {
        let scheduler = self.scheduler()?;
        let child = self.claim_child_launch(child).await?;
        let reservation = match scheduler
            .reserve_queue_capacity(gate)
            .await
            .map_err(ChildSessionError::Execution)?
        {
            bamboo_domain::AdmissionCommit::Committed(reservation) => reservation,
            bamboo_domain::AdmissionCommit::AlreadyCommitted => {
                return Ok(bamboo_domain::AdmissionCommit::AlreadyCommitted)
            }
            bamboo_domain::AdmissionCommit::Cancelled => {
                return Ok(bamboo_domain::AdmissionCommit::Cancelled)
            }
        };
        if let Some(terminal) = reservation.terminal_state() {
            return Ok(terminal);
        }
        // A cancelled or dropped caller releases this permit without a queue
        // entry. The preflight result is arbitrated inside the original gate
        // so an AlreadyCommitted result cannot be overwritten by an I/O error.
        let preflight = match gate {
            Some(gate) => tokio::select! {
                biased;
                _ = gate.cancelled() => return Ok(bamboo_domain::AdmissionCommit::Cancelled),
                result = preflight => result,
            },
            None => preflight.await,
        };
        let reservation = if admission_check.is_none() {
            reservation.with_child_startup(&child)
        } else {
            reservation
        };
        reservation
            .enqueue_announced_for_generation_revalidated(
                Self::child_spawn_job(parent, &child)?,
                Some(child.title.clone()),
                Some(child.child_launch_generation()),
                admission_check,
                preflight,
            )
            .await
            .map_err(ChildSessionError::Execution)
    }

    fn validate_configured_child_model(
        config: &Config,
        child: &Session,
    ) -> Result<(), ChildSessionError> {
        // Standalone embeddings may supply providers directly without a
        // configuration-managed catalog. Their own routing policy still owns
        // admission; configured server/worker adapters always check it here.
        if config.provider_instances.is_empty()
            && bamboo_config::synthesize_legacy_instances(config).is_empty()
        {
            return Ok(());
        }
        let provider = match child.model_ref.as_ref() {
            Some(reference) => {
                if reference.model.trim() != child.model.trim() {
                    return Err(ChildSessionError::InvalidArguments(
                        "child model does not match its provider/model reference".into(),
                    ));
                }
                reference.provider.clone()
            }
            None => child
                .provider_name()
                .unwrap_or_else(|| config.effective_default_provider().to_string()),
        };
        let routing_key = bamboo_config::configured_provider_routing_key(config, &provider);
        let exact_provider = provider.trim();
        let unavailable_hybrid_alias = !config.provider_instances.is_empty()
            && !config.provider_instances.contains_key(exact_provider)
            && config.effective_default_provider() != exact_provider;
        if child.model_ref.is_some() && (routing_key != exact_provider || unavailable_hybrid_alias)
        {
            // Managed hybrid registries contain instance IDs and only the
            // effective legacy default, not arbitrary provider-type aliases.
            // Do not validate against one key and later route another.
            return Err(ChildSessionError::InvalidArguments(format!(
                "Provider '{provider}' is not admitted as an exact child routing key"
            )));
        }
        let provider = routing_key;
        let model = child.model.trim();
        let admitted = bamboo_config::provider_runtime_models(config, &provider)
            .map_err(ChildSessionError::InvalidArguments)?;
        if model.is_empty() || !admitted.iter().any(|candidate| candidate == model) {
            return Err(ChildSessionError::InvalidArguments(format!(
                "Model '{model}' is not admitted to runtime for provider '{provider}'"
            )));
        }
        Ok(())
    }

    fn child_spawn_job(parent: &Session, child: &Session) -> Result<SpawnJob, ChildSessionError> {
        let model = if child.model.trim().is_empty() {
            parent.model.clone()
        } else {
            child.model.clone()
        };
        if model.trim().is_empty() {
            return Err(ChildSessionError::Execution(
                "child model is empty and parent model is unavailable".to_string(),
            ));
        }
        let disabled_tools = child
            .metadata
            .get("disabled_tools")
            .and_then(|raw| serde_json::from_str::<std::collections::BTreeSet<String>>(raw).ok())
            .filter(|set| !set.is_empty())
            .map(|set| set.into_iter().collect::<Vec<String>>());
        Ok(SpawnJob {
            parent_session_id: parent.id.clone(),
            child_session_id: child.id.clone(),
            model,
            disabled_tools,
        })
    }

    /// Workflow owns this fresh activation in process. Do not create a generic
    /// boot auto-run intent: Workflow recovery requires an explicit new run.
    pub(crate) async fn admit_workflow_child(
        &self,
        parent: &Session,
        child: &Session,
        gate: &bamboo_domain::AdmissionGate,
    ) -> Result<bamboo_domain::AdmissionCommit<()>, ChildSessionError> {
        let scheduler = self.scheduler()?;
        self.validate_child_model(child).await?;
        scheduler
            .enqueue_announced_for_generation(
                Self::child_spawn_job(parent, child)?,
                Some(child.title.clone()),
                Some(gate),
                Some(child.child_launch_generation()),
            )
            .await
            .map_err(ChildSessionError::Execution)
    }

    pub(crate) async fn workflow_child_stop_confirmed(&self, child: &Session) -> bool {
        let runner_id = self
            .agent_runners
            .read()
            .await
            .get(&child.id)
            .map(|r| r.run_id.clone());
        let activation = runner_id.or_else(|| {
            bamboo_engine::session_app::child_session::named_profile::committed_child_activation(
                child,
            )
        });
        activation.filter(|id| !id.is_empty()).is_some_and(|id| {
            child
                .metadata
                .get(bamboo_subagent::proto::WORKFLOW_TERMINAL_OBSERVATION_KEY)
                == Some(&id)
        })
    }

    async fn confirm_workflow_child_stop(
        &self,
        id: &str,
        admission: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<(), ChildSessionError> {
        let child = self
            .storage
            .load_session(id)
            .await
            .map_err(|_| {
                ChildSessionError::Execution("Workflow child stop readback unavailable".into())
            })?
            .ok_or_else(|| ChildSessionError::NotFound(id.into()))?;
        // A local task can leave a truthful error while its physical stop is
        // still unknown. Registry terminality or an expired lease alone must
        // never authorize stop-then-deliver steering or Workflow replacement.
        let local_state = child.metadata.get("runtime.local_task.state");
        let actor =
            bamboo_domain::ActorDirectoryPort::inspect_actor(self.session_store.as_ref(), id).await;
        if local_state.is_some_and(|state| state != "stopped")
            || actor
                .as_ref()
                .ok()
                .and_then(|entry| entry.activation.as_ref())
                .is_some_and(|activation| {
                    activation.lease_owner.starts_with("host-task-") && activation.status.is_live()
                })
            || (local_state.is_some() && actor.is_err())
        {
            return Err(ChildSessionError::StopUnconfirmed);
        }
        if child
            .metadata
            .get(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
            .is_some_and(|v| v == "true")
            && !admission.is_some_and(|gate| gate.is_cancelled())
            && !self.workflow_child_stop_confirmed(&child).await
        {
            return Err(ChildSessionError::StopUnconfirmed);
        }
        Ok(())
    }

    pub(crate) async fn cancel_workflow_child_and_wait(
        &self,
        id: &str,
        admission: &bamboo_domain::AdmissionGate,
    ) -> Result<(), ChildSessionError> {
        admission.cancel_if_pending();
        self.cancel_child_run_and_wait_inner(id, Some(admission), None)
            .await
    }

    async fn cancel_child_run_and_wait_inner(
        &self,
        child_session_id: &str,
        admission: Option<&bamboo_domain::AdmissionGate>,
        steering: Option<&ChildSteeringRecord>,
    ) -> Result<(), ChildSessionError> {
        let scheduler = self.scheduler()?;
        let launch_guard = if steering.is_none() && admission.is_none() {
            scheduler
                .lock_child_launch_for_cancel(child_session_id)
                .await
        } else {
            // Steering must first prove its predecessor. Workflow cancellation
            // retains its own admission gate.
            scheduler.lock_child_launch(child_session_id).await
        };
        if let Some(expected) = steering.and_then(|record| record.predecessor_actor.as_ref()) {
            let compatible = bamboo_domain::ActorDirectoryPort::inspect_actor(
                self.session_store.as_ref(),
                child_session_id,
            )
            .await
            .ok()
            .and_then(|entry| entry.activation)
            .is_some_and(|activation| activation.matches_fence(expected));
            if !compatible {
                return Err(ChildSessionError::Execution(
                    "Child steering predecessor Actor attempt changed".into(),
                ));
            }
        }
        let running_token = {
            let runners = self.agent_runners.read().await;
            let runner = runners
                .get(child_session_id)
                .filter(|runner| matches!(runner.status, AgentStatus::Running));
            if steering.is_some_and(|record| {
                runner.map(|runner| runner.run_id.as_str())
                    != Some(record.predecessor_run_id.as_str())
            }) {
                return Err(ChildSessionError::Execution(
                    "Child steering predecessor is no longer the live run".into(),
                ));
            }
            runner.map(|runner| runner.cancel_token.clone())
        };
        let mut changed = false;
        let mut already_terminal = false;
        let mut queued_parent = None;
        let saved = self
            .persistence
            .update_runtime_config_and_publish(
                child_session_id,
                |child| {
                    if steering.is_some_and(|record| {
                        child
                            .metadata
                            .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
                            || child.created_at != record.key.child_created_at
                            || child.child_launch_generation() != record.predecessor_generation
                            || child.parent_session_id.as_deref()
                                != Some(record.key.parent_id.as_str())
                            || child
                                .parent_created_at
                                .is_some_and(|birth| birth != record.key.parent_created_at)
                    }) {
                        changed = true;
                        return;
                    }
                    if child
                        .last_run_status()
                        .as_deref()
                        .is_some_and(is_terminal_child_status)
                    {
                        already_terminal = true;
                        return;
                    }
                    child.cancel_child_launch_generation();
                    if running_token.is_none() {
                        child.set_last_run_status("cancelled");
                        child.set_last_run_error("Cancelled by parent before activation");
                        child.synchronize_terminal_runtime_status();
                        queued_parent = child.parent_session_id.clone();
                    }
                },
                |child| {
                    self.sessions_cache.insert(
                        child.id.clone(),
                        Arc::new(bamboo_engine::SessionSnapshot::new(child.clone())),
                    );
                },
            )
            .await
            .map_err(|error| ChildSessionError::Execution(error.to_string()))?;
        if changed {
            return Err(ChildSessionError::Execution(
                "Child steering predecessor generation changed".into(),
            ));
        }
        if saved.is_none() {
            return Err(ChildSessionError::Execution(
                "child session disappeared during cancellation".into(),
            ));
        }
        if already_terminal && running_token.is_none() {
            return self
                .confirm_workflow_child_stop(child_session_id, admission)
                .await;
        }
        if let Some(token) = running_token.as_ref() {
            token.cancel();
        }
        drop(launch_guard);
        if running_token.is_none() {
            self.confirm_workflow_child_stop(child_session_id, admission)
                .await?;
            if let Some(parent_id) = queued_parent {
                scheduler
                    .publish_queued_child_cancellation(&parent_id, child_session_id)
                    .await;
            }
            return Ok(());
        }

        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let still_running = {
                let runners = self.agent_runners.read().await;
                runners.get(child_session_id).is_some_and(|runner| {
                    matches!(runner.status, AgentStatus::Running)
                        && steering.is_none_or(|record| runner.run_id == record.predecessor_run_id)
                })
            };
            if !still_running {
                return self
                    .confirm_workflow_child_stop(child_session_id, admission)
                    .await;
            }
            if Instant::now() >= deadline {
                return Err(ChildSessionError::StopTimeout);
            }
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// Shared tail of the two child-save methods: map the persist error and
    /// refresh the in-memory cache. The two public methods differ ONLY in which
    /// persistence call they make (adopting vs authoritative); everything after
    /// is identical, so it lives here to stay in lockstep. #540.
    fn finish_child_save(
        &self,
        child: &Session,
        saved: std::io::Result<()>,
    ) -> Result<(), ChildSessionError> {
        saved.map_err(|error| {
            ChildSessionError::Execution(format!("failed to save child session: {error}"))
        })?;
        self.sessions_cache.insert(
            child.id.clone(),
            Arc::new(bamboo_engine::SessionSnapshot::new(child.clone())),
        );
        Ok(())
    }

    async fn delete_child_session_owned(
        &self,
        parent_session_id: &str,
        child_id: &str,
    ) -> Result<DeleteChildResult, ChildSessionError> {
        let scheduler = self.scheduler()?;
        let _persistence_guard = if self.browser.is_some() {
            Some(self.persistence.acquire_lock(child_id).await)
        } else {
            None
        };
        if let Some(browser) = &self.browser {
            let canonical = self
                .session_store
                .session_has_canonical_cleanup_evidence(child_id)
                .await
                .map_err(|error| {
                    ChildSessionError::Execution(format!(
                        "child cleanup state unavailable: {error}"
                    ))
                })?;
            if !canonical
                && !browser
                    .has_cleanup_evidence(child_id)
                    .await
                    .map_err(|error| {
                        ChildSessionError::Execution(format!(
                            "child browser state unavailable: {error}"
                        ))
                    })?
            {
                return Ok(DeleteChildResult {
                    deleted: false,
                    cancelled_running_child: false,
                });
            }
        }
        let cancelled_running_child = {
            let mut runners = self.agent_runners.write().await;
            if let Some(runner) =
                bamboo_engine::runtime::execution::runner_lifecycle::remove_runner_entry(
                    &mut runners,
                    child_id,
                )
                .await
            {
                runner.cancel_token.cancel();
                true
            } else {
                false
            }
        };

        let stored = self.storage.delete_session(child_id).await;
        let storage_failure = stored.as_ref().err().map(ToString::to_string);
        let deleted = stored.unwrap_or(false);
        let mut browser_failure = None;
        if let Some(browser) = &self.browser {
            let absent = self
                .session_store
                .session_is_canonically_absent(child_id)
                .await
                .map_err(|error| {
                    ChildSessionError::Execution(format!(
                        "child canonical cleanup state uncertain: {error}"
                    ))
                })?;
            if !absent {
                // Legacy/index-only deletion and partial failure cannot evict
                // a surviving canonical Child or erase its site state.
                if let Some(error) = storage_failure {
                    return Err(ChildSessionError::Execution(format!(
                        "failed to delete child session: {error}"
                    )));
                }
                return Ok(DeleteChildResult {
                    deleted: false,
                    cancelled_running_child,
                });
            }
            if let Err(error) = browser.retire_deleted_session(child_id).await {
                browser_failure = Some(error.to_string());
            }
        } else if let Some(error) = &storage_failure {
            return Err(ChildSessionError::Execution(format!(
                "failed to delete child session: {error}"
            )));
        }
        self.sessions_cache.remove(child_id);
        {
            let mut senders = self.session_event_senders.write().await;
            senders.remove(child_id);
        }
        if cancelled_running_child {
            scheduler
                .publish_parent_replayable_event(
                    parent_session_id,
                    AgentEvent::SubAgentCompleted {
                        parent_session_id: parent_session_id.to_string(),
                        child_session_id: child_id.to_string(),
                        status: "cancelled".to_string(),
                        error: Some("Child session deleted while running".to_string()),
                    },
                )
                .await;
        }

        if let Some(error) = storage_failure {
            return Err(ChildSessionError::Execution(format!(
                "failed to delete child session {child_id}: {error}; browser cleanup: {}",
                browser_failure.as_deref().unwrap_or("complete")
            )));
        }
        if let Some(error) = browser_failure {
            return Err(ChildSessionError::Execution(format!("child {child_id} storage deleted; browser cleanup incomplete: {error}; retry cleanup by this Session ID")));
        }
        Ok(DeleteChildResult {
            deleted,
            cancelled_running_child,
        })
    }

    /// Construct an adapter. Public so a self-orchestrating WORKER (Phase 6:
    /// direct nested execution) can build its OWN child-session machinery
    /// against its own store/scheduler — the struct fields are `pub(crate)`, so
    /// out-of-crate callers (the worker binary) go through this constructor.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        session_store: Arc<SessionStoreV2>,
        storage: Arc<dyn Storage>,
        persistence: Arc<LockedSessionStore>,
        scheduler: Arc<SpawnScheduler>,
        sessions_cache: bamboo_engine::SessionCache,
        agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
        session_event_senders: Arc<RwLock<HashMap<String, broadcast::Sender<AgentEvent>>>>,
        session_messenger: Option<Arc<bamboo_engine::SessionMessenger>>,
        subagent_model_resolver: crate::tools::OptionalSubagentModelResolver,
        config: Arc<RwLock<Config>>,
    ) -> Self {
        Self {
            session_store,
            storage,
            browser: None,
            persistence,
            session_messenger,
            scheduler: SchedulerBinding::Standalone(scheduler),
            sessions_cache,
            agent_runners,
            session_event_senders,
            subagent_model_resolver,
            config,
            project_store: None,
            workspace_resolver:
                bamboo_agent_core::workspace_state::WorkspaceResolver::from_process_globals(),
            // Fresh per-adapter wait-coalescing map (the type is private to this
            // crate, so out-of-crate callers can't supply it).
            parent_wait_slots: Arc::new(dashmap::DashMap::new()),
            recovered_launches: Arc::new(dashmap::DashMap::new()),
        }
    }

    /// Re-enqueue only durable auto-run intents that have not begun running.
    /// This pass is safe to repeat during boot and after a process restart:
    /// the scheduler rechecks the exact generation under its launch guard.
    pub async fn reconcile_pending_child_launches(&self) -> Result<usize, ChildSessionError> {
        let mut enqueued = 0;
        let mut first_error = None;
        for entry in self.session_store.list_index_entries().await {
            if entry.kind != SessionKind::Child
                || entry.last_run_status.as_deref() != Some("pending")
            {
                continue;
            }
            let child = match self.storage.load_runtime_control_plane(&entry.id).await {
                Ok(Some(child)) => child,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(child_id = %entry.id, %error, "failed to load pending child launch");
                    first_error
                        .get_or_insert_with(|| ChildSessionError::Execution(error.to_string()));
                    continue;
                }
            };
            let Some(generation) = child.recoverable_child_launch_generation() else {
                continue;
            };
            // Ticket recovery must query its immutable key and current writer
            // permission before enqueueing. The generic legacy boot pass cannot
            // supply that proof or resurrect an old Assignment.
            if child
                .metadata
                .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
            {
                continue;
            }
            let Some(parent_id) = child.parent_session_id.as_deref() else {
                continue;
            };
            let parent = match self.storage.load_runtime_control_plane(parent_id).await {
                Ok(Some(parent)) => parent,
                Ok(None) => {
                    tracing::warn!(child_id = %child.id, parent_id, "pending child launch has no parent");
                    continue;
                }
                Err(error) => {
                    tracing::warn!(child_id = %child.id, parent_id, %error, "failed to load parent for pending child launch");
                    first_error
                        .get_or_insert_with(|| ChildSessionError::Execution(error.to_string()));
                    continue;
                }
            };
            if parent.root_session_id != child.root_session_id || parent.id == child.id {
                tracing::warn!(child_id = %child.id, parent_id, "pending child launch has invalid parent authority");
                continue;
            }
            // Only the original owner of the JSONL intent may dispatch this task.
            // Reattaching the chat can recover a result without re-enqueueing it.
            if bamboo_engine::execution::child_completion::is_local_chat_delegation_parent(&parent)
                && child.subagent_type().as_deref()
                    == Some(bamboo_engine::execution::child_completion::LOCAL_CHAT_DELEGATION_ROLE)
            {
                continue;
            }
            let already_enqueued = match self.recovered_launches.entry(child.id.clone()) {
                dashmap::mapref::entry::Entry::Occupied(slot) if *slot.get() == generation => true,
                dashmap::mapref::entry::Entry::Occupied(mut slot) => {
                    slot.insert(generation);
                    false
                }
                dashmap::mapref::entry::Entry::Vacant(slot) => {
                    slot.insert(generation);
                    false
                }
            };
            if already_enqueued {
                continue;
            }
            let admission = self
                .admit_child_run_checked(&parent, &child, None, None)
                .await;
            match admission {
                Ok(bamboo_domain::AdmissionCommit::Committed(())) => enqueued += 1,
                Ok(bamboo_domain::AdmissionCommit::AlreadyCommitted) => {}
                Ok(bamboo_domain::AdmissionCommit::Cancelled) | Err(_) => {
                    self.recovered_launches
                        .remove_if(&child.id, |_, value| *value == generation);
                    if let Err(error) = admission {
                        tracing::warn!(child_id = %child.id, %error, "failed to recover pending child launch");
                        first_error.get_or_insert(error);
                    }
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(enqueued),
        }
    }

    async fn ensure_child_launch_intent(
        &self,
        child: &Session,
    ) -> Result<Session, ChildSessionError> {
        self.validate_child_model(child).await?;
        self.persistence
            .ensure_child_auto_run_launch_intent(child)
            .await
            .map_err(|error| ChildSessionError::Execution(error.to_string()))?
            .ok_or_else(|| {
                ChildSessionError::Execution(
                    "child launch is no longer the current pending generation".into(),
                )
            })
    }

    /// Resolve the provider+model ref for a given subagent_type using the configured resolver.
    pub async fn resolve_subagent_model(
        &self,
        subagent_type: &str,
    ) -> Option<bamboo_domain::ProviderModelRef> {
        match &self.subagent_model_resolver {
            Some(resolver) => resolver(subagent_type.to_string()).await,
            None => None,
        }
    }

    /// Resolve runtime metadata (e.g. external agent routing) for a subagent_type.
    pub async fn resolve_runtime_metadata(&self, subagent_type: &str) -> HashMap<String, String> {
        let config = self.config.read().await;
        bamboo_engine::external_agents::config::resolve_runtime_metadata(&config, subagent_type)
    }

    /// Register a durable parent wait immediately before a child session is enqueued.
    ///
    /// This is intentionally idempotent: repeated registrations for the same
    /// child merge into the existing wait set. The child runner owns timeout
    /// and liveness; the parent wait timeout is a long lease for observability.
    ///
    /// Registrations are **coalesced** per parent: when several children are
    /// spawned in one round (the LLM issuing multiple `SubAgent.create` calls
    /// that `join_all` runs concurrently), the first call to win the per-parent
    /// barrier drains all currently-pending registrations and persists the parent
    /// once, instead of each child triggering its own load+write. Callers whose
    /// child was drained-and-persisted by that holder return without an extra
    /// write — and only after the holder's write committed, so durability holds.
    pub async fn register_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
        tool_call_id: Option<&str>,
    ) -> Result<(), ChildSessionError> {
        let slot = self
            .parent_wait_slots
            .entry(parent_session_id.to_string())
            .or_default()
            .clone();

        // 1. Enqueue this registration.
        slot.pending.lock().push((
            child_session_id.to_string(),
            tool_call_id.map(str::to_string),
        ));

        // 2. Barrier: serialize flushers for this parent.
        let _flush_guard = slot.flush_lock.lock().await;

        // 3. Drain everything pending for this parent (siblings that enqueued
        //    while we waited for the barrier are picked up here too).
        let batch: Vec<(String, Option<String>)> = {
            let mut pending = slot.pending.lock();
            pending.drain(..).collect()
        };
        if batch.is_empty() {
            // A prior barrier holder already persisted our child before releasing
            // the barrier we just acquired — nothing left to write.
            return Ok(());
        }

        // 4. Persist the whole batch in a single parent write.
        if let Err(error) = self
            .flush_parent_waits(parent_session_id, &batch, ChildWaitPolicy::All, false)
            .await
        {
            // Re-queue so nothing is silently lost; a retry or sibling picks it up.
            let mut pending = slot.pending.lock();
            for item in batch {
                pending.push(item);
            }
            return Err(error);
        }

        // 5. Self-clean: the slot exists only to coalesce a burst of sibling
        //    registrations for THIS parent. Now that the batch is durably
        //    persisted and nothing new is pending, drop the map entry so
        //    `parent_wait_slots` does not retain one entry per parent-that-ever-
        //    -spawned forever (issue #346). Still inside the flush barrier.
        //
        //    Race-freedom: `remove_if` re-checks `pending.is_empty()` under the
        //    DashMap shard lock. A sibling that enqueued after our drain made
        //    `pending` non-empty, so the predicate is false and we keep the slot;
        //    that sibling (blocked on the barrier we still hold) will flush it and
        //    run this same removal. A sibling that clones the slot Arc but has not
        //    yet pushed keeps a live handle, so removing the map entry never loses
        //    its child: whoever holds the barrier drains ALL pending on its Arc.
        self.parent_wait_slots
            .remove_if(parent_session_id, |_, slot| slot.pending.lock().is_empty());

        Ok(())
    }

    /// Remove one failed-to-launch child from the parent's wait without
    /// disturbing concurrently registered siblings. The coalescing barrier
    /// first removes any re-queued registration left by an uncertain wait
    /// persist; the persistence transaction then patches the latest durable
    /// parent snapshot under its canonical session lock.
    pub async fn rollback_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
    ) -> Result<(), ChildSessionError> {
        let slot = self
            .parent_wait_slots
            .entry(parent_session_id.to_string())
            .or_default()
            .clone();
        let _flush_guard = slot.flush_lock.lock().await;
        slot.pending
            .lock()
            .retain(|(pending_child_id, _)| pending_child_id != child_session_id);

        let child_session_id = child_session_id.to_string();
        let publish_cache = self.sessions_cache.clone();
        let updated = self
            .persistence
            .update_runtime_config_and_publish(
                parent_session_id,
                move |parent| {
                    let mut runtime_state = read_runtime_state(parent);
                    let mut clear_wait = false;
                    let mut changed = false;
                    if let Some(wait) = runtime_state.waiting_for_children.as_mut() {
                        let previous_len = wait.child_session_ids.len();
                        wait.child_session_ids.retain(|id| id != &child_session_id);
                        wait.provisional_deliveries.remove(&child_session_id);
                        changed = wait.child_session_ids.len() != previous_len;
                        clear_wait = wait.child_session_ids.is_empty();
                    }
                    if changed {
                        if clear_wait {
                            runtime_state.waiting_for_children = None;
                            if parent
                                .metadata
                                .get("runtime.suspend_reason")
                                .is_some_and(|reason| reason == "waiting_for_children")
                            {
                                parent.metadata.remove("runtime.suspend_reason");
                            }
                        }
                        write_runtime_state(parent, &runtime_state);
                        parent.updated_at = Utc::now();
                    }
                },
                move |saved| {
                    publish_cache.insert(
                        saved.id.clone(),
                        Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
                    );
                },
            )
            .await;

        self.parent_wait_slots
            .remove_if(parent_session_id, |_, slot| slot.pending.lock().is_empty());

        let updated = updated.map_err(|error| {
            ChildSessionError::Execution(format!("failed to roll back parent wait state: {error}"))
        })?;

        if updated.is_none() {
            return Err(ChildSessionError::NotFound(parent_session_id.to_string()));
        }
        Ok(())
    }

    /// Explicitly register a parent wait for an arbitrary set of children with a
    /// chosen policy. A single parent write.
    ///
    /// Returns the number of children the wait now covers (0 means there was
    /// nothing to wait on and no wait was registered).
    pub async fn register_parent_wait_for_children(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
    ) -> Result<usize, ChildSessionError> {
        self.register_parent_wait_for_children_with_tag(
            parent_session_id,
            child_session_ids,
            policy,
            None,
        )
        .await
    }

    pub async fn register_parent_wait_for_children_tagged(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
        tool_call_id: &str,
    ) -> Result<usize, ChildSessionError> {
        self.register_parent_wait_for_children_with_tag(
            parent_session_id,
            child_session_ids,
            policy,
            Some(tool_call_id),
        )
        .await
    }

    async fn register_parent_wait_for_children_with_tag(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
        tool_call_id: Option<&str>,
    ) -> Result<usize, ChildSessionError> {
        if child_session_ids.is_empty() {
            return Ok(0);
        }
        let batch: Vec<(String, Option<String>)> = child_session_ids
            .iter()
            .map(|id| (id.clone(), tool_call_id.map(str::to_string)))
            .collect();
        self.flush_parent_waits(parent_session_id, &batch, policy, true)
            .await
    }

    /// The parent's currently-active (non-terminal) children, derived from the
    /// session index (single source of truth).
    pub async fn active_child_ids(&self, parent_session_id: &str) -> Vec<String> {
        let active = self
            .storage
            .list_child_run_statuses(parent_session_id)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|(_, status)| !status.as_deref().is_some_and(is_terminal_child_status))
            .map(|(id, _)| id)
            .collect::<Vec<_>>();
        let parent = self
            .storage
            .load_runtime_control_plane(parent_session_id)
            .await
            .ok()
            .flatten();
        let mut ordinary = Vec::with_capacity(active.len());
        for id in active {
            if let Some(parent) = &parent {
                if matches!(
                    self.storage.is_supervisor_observer_child(parent, &id).await,
                    Ok(true)
                ) {
                    continue;
                }
            }
            // An unavailable classification never removes a work obligation.
            ordinary.push(id);
        }
        ordinary
    }

    /// The subset of `candidates` the session index POSITIVELY reports as
    /// terminal children of this parent, as `(child_id, status)` pairs
    /// (issue #546). Unknown ids are not reported — an index-less backend or
    /// a not-yet-indexed child must not be mistaken for a finished one.
    pub async fn terminal_child_ids(
        &self,
        parent_session_id: &str,
        candidates: &[String],
    ) -> Vec<(String, String)> {
        let statuses = self
            .storage
            .list_child_run_statuses_for_ids(parent_session_id, candidates)
            .await
            .unwrap_or_default();
        candidates
            .iter()
            .filter_map(|candidate| {
                statuses.iter().find_map(|(id, status)| {
                    let status = status.as_deref()?;
                    (id == candidate && is_terminal_child_status(status))
                        .then(|| (candidate.clone(), status.to_string()))
                })
            })
            .collect()
    }

    fn parent_wait_publisher(&self, parent: &Session) -> bamboo_domain::RootActorRuntimePublisher {
        let cache = self.sessions_cache.clone();
        let history = parent.clone();
        Arc::new(move |saved| {
            if let Some(cached) = cache.get(&saved.id) {
                cached.update(|current| {
                    if current.created_at != saved.created_at {
                        *current = saved.clone();
                        current.messages = history.messages.clone();
                        current.provider_transcript = history.provider_transcript.clone();
                        current
                            .runtime_metadata
                            .get_or_insert_with(Default::default)
                            .session_inbox_admission = history.session_inbox_admission().cloned();
                        return;
                    }

                    let messages = current.messages.clone();
                    let transcript = current.provider_transcript.clone();
                    let admission = current
                        .runtime_metadata
                        .as_ref()
                        .and_then(|metadata| metadata.session_inbox_admission.clone());
                    *current = saved.clone();
                    current
                        .runtime_metadata
                        .get_or_insert_with(Default::default)
                        .session_inbox_admission = admission;
                    current.messages = messages;
                    current.provider_transcript = transcript;
                });
            } else {
                let mut snapshot = saved.clone();
                snapshot.messages = history.messages.clone();
                snapshot.provider_transcript = history.provider_transcript.clone();
                snapshot
                    .runtime_metadata
                    .get_or_insert_with(Default::default)
                    .session_inbox_admission = history
                    .runtime_metadata
                    .as_ref()
                    .and_then(|metadata| metadata.session_inbox_admission.clone());
                cache.insert(
                    snapshot.id.clone(),
                    Arc::new(bamboo_engine::SessionSnapshot::new(snapshot)),
                );
            }
        })
    }

    /// Persist a batch of parent-wait registrations in one runtime-only save.
    async fn flush_parent_waits(
        &self,
        parent_session_id: &str,
        batch: &[(String, Option<String>)],
        policy: ChildWaitPolicy,
        check_terminal: bool,
    ) -> Result<usize, ChildSessionError> {
        let Some(parent) = self
            .storage
            .load_session(parent_session_id)
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to load parent session {parent_session_id}: {error}"
                ))
            })?
        else {
            return Err(ChildSessionError::NotFound(parent_session_id.to_string()));
        };

        let (_, count) = self
            .persistence
            .register_child_wait_and_publish(
                &parent,
                batch,
                policy,
                check_terminal,
                self.parent_wait_publisher(&parent),
            )
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!("failed to save parent wait state: {error}"))
            })?;
        Ok(count)
    }

    async fn send_child_peer_message(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
        gate: Option<&bamboo_domain::AdmissionGate>,
        background_chat: bool,
    ) -> Result<(ChildSessionMessageDelivery, bool), ChildSessionError> {
        let child = self
            .load_child_for_parent(source_session_id, target_session_id)
            .await?;
        self.validate_child_model(&child).await?;
        let messenger = self.session_messenger.as_ref().ok_or_else(|| {
            ChildSessionError::Execution(
                "logical SessionMessenger is not configured for this runtime".to_string(),
            )
        })?;
        let id = idempotency_key.map_or_else(bamboo_domain::SessionMessageId::new, |key| {
            bamboo_domain::SessionMessageId::stable(
                "subagent_send_message",
                &serde_json::json!({
                    "source_session_id": source_session_id,
                    "target_session_id": target_session_id,
                    "tool_call_id": key,
                }),
            )
        });
        let envelope = bamboo_domain::SessionMessageEnvelope {
            id,
            source: bamboo_domain::SessionMessageSource::Session {
                session_id: source_session_id.to_string(),
            },
            target_session_id: target_session_id.to_string(),
            kind: bamboo_domain::SessionMessageKind::PeerMessage,
            body: bamboo_domain::SessionMessageBody::Content(
                bamboo_domain::SessionMessageContent::text(message),
            ),
            created_at: chrono::Utc::now(),
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        let (delivery, replayed_legacy_delivery) = if background_chat {
            let (admission, replayed_legacy_delivery) = messenger
                .admit_background_child_chat(envelope, gate)
                .await
                .map_err(|error| ChildSessionError::Execution(error.to_string()))?;
            (
                messenger.activate_prepared(&admission).await,
                replayed_legacy_delivery,
            )
        } else {
            (messenger.send_with_gate(envelope, gate).await, false)
        };
        let delivery = match delivery {
            Ok(receipt) => ChildSessionMessageDelivery::Activated(receipt),
            Err(bamboo_engine::SessionMessengerError::Activation {
                receipt, source, ..
            }) => ChildSessionMessageDelivery::ActivationPending {
                delivery: receipt,
                error: source.to_string(),
            },
            Err(bamboo_engine::SessionMessengerError::ActivationEligibility {
                receipt,
                source,
                ..
            }) => ChildSessionMessageDelivery::ActivationAuthorizationPending {
                delivery: receipt,
                error: source.to_string(),
            },
            Err(error) => return Err(ChildSessionError::Execution(error.to_string())),
        };
        Ok((delivery, replayed_legacy_delivery))
    }
}

fn map_index_entry_to_child_entry(entry: &SessionIndexEntry) -> ChildSessionEntry {
    ChildSessionEntry {
        child_session_id: entry.id.clone(),
        title: entry.title.clone(),
        pinned: entry.pinned,
        message_count: entry.message_count,
        updated_at: entry.updated_at.to_rfc3339(),
        last_run_status: entry.last_run_status.clone(),
        last_run_error: entry.last_run_error.clone(),
    }
}

#[async_trait]
impl SubagentResolutionPort for ChildSessionAdapter {
    async fn resolve_subagent_model(
        &self,
        subagent_type: &str,
    ) -> Option<bamboo_domain::ProviderModelRef> {
        ChildSessionAdapter::resolve_subagent_model(self, subagent_type).await
    }

    async fn resolve_runtime_metadata(
        &self,
        subagent_type: &str,
    ) -> std::collections::HashMap<String, String> {
        ChildSessionAdapter::resolve_runtime_metadata(self, subagent_type).await
    }
}

/// Lets a [`ChildSessionAdapter`] act as the engine's guardian-review spawner.
///
/// `Arc<ChildSessionAdapter>` therefore doubles as `Arc<dyn GuardianSpawner>`
/// (wired onto `AppState`), so the terminal gate spawns the read-only reviewer
/// through the same child-session machinery the `SubAgent` tool uses — no second
/// spawn path. The reviewer is a real sub-agent: it fetches the diff and runs
/// tests itself via its (read-only) toolset.
#[async_trait]
impl bamboo_engine::GuardianSpawner for ChildSessionAdapter {
    async fn spawn_guardian_review(
        &self,
        parent_session: &Session,
        review_prompt: String,
        model: String,
        disabled_tools: Option<std::collections::BTreeSet<String>>,
    ) -> Result<String, String> {
        // Keep the scheduler alive across validation and durable reviewer creation.
        let _scheduler = self.scheduler().map_err(|error| error.to_string())?;
        let persisted_parent_workspace = parent_session.workspace_path_meta();
        let parent_workspace_is_project_default = parent_session
            .metadata
            .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
            .map(String::as_str)
            == Some(bamboo_engine::project_context::WorkspaceSource::ProjectDefault.as_str());
        let workspace_source = if parent_workspace_is_project_default
            || (persisted_parent_workspace.is_none()
                && matches!(
                    bamboo_engine::project_context::ProjectContextResolver::session_project_identity(
                        parent_session
                    ),
                    bamboo_engine::project_context::SessionProjectIdentity::Assigned(_)
                ))
        {
            bamboo_engine::project_context::WorkspaceSource::ProjectDefault
        } else {
            match parent_session
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str)
            {
                Some("project_default") => {
                    bamboo_engine::project_context::WorkspaceSource::ProjectDefault
                }
                _ => bamboo_engine::project_context::WorkspaceSource::Session,
            }
        };
        let input = bamboo_engine::session_app::child_session::CreateChildInput {
            parent_session: parent_session.clone(),
            child_id: format!("guardian-{}", uuid::Uuid::new_v4()),
            title: "Guardian review".to_string(),
            responsibility: "Adversarially verify the parent agent's completed work.".to_string(),
            assignment_prompt: review_prompt,
            // The coordinator branches on this subagent_type to recognize a
            // guardian completion and parse its verdict.
            subagent_type: "guardian".to_string(),
            workspace: if parent_workspace_is_project_default {
                String::new()
            } else {
                persisted_parent_workspace.unwrap_or_default()
            },
            workspace_source,
            model_override: Some(model),
            model_ref_override: None,
            runtime_metadata: HashMap::new(),
            read_only: true,
            auto_run: true,
            reasoning_effort: None,
            lifecycle: None,
            resident_name: None,
            resident_context: None,
            disabled_tools,
            context_fork: None,
        };
        bamboo_engine::session_app::child_session::create_child_action(self, input)
            .await
            .map(|result| result.child_session_id)
            .map_err(|error| error.to_string())
    }
}

#[async_trait]
impl ChildSessionPort for ChildSessionAdapter {
    async fn max_spawn_depth(&self) -> u32 {
        self.config
            .read()
            .await
            .subagents()
            .effective_max_spawn_depth()
    }

    async fn validate_child_model(&self, child: &Session) -> Result<(), ChildSessionError> {
        let config = self.config.read().await;
        Self::validate_configured_child_model(&config, child)
    }

    async fn resolve_named_profile(
        &self,
        parent: &Session,
        name: &str,
    ) -> Result<
        Option<bamboo_engine::session_app::child_session::named_profile::ResolvedChildProfile>,
        ChildSessionError,
    > {
        use bamboo_skills::named_agents::{
            NamedAgentLimits, NamedAgentProfileStatus, ScopedNamedAgentCatalogStatus,
        };
        if name == bamboo_domain::session::tool_authority::TICKET_CREATOR_ROLE
            && !self.config.read().await.features.ticket_mutation
        {
            return Err(ChildSessionError::Execution(
                "Project Ticket creation is disabled".into(),
            ));
        }
        let invalid = || ChildSessionError::Execution("named_profile_catalog_unavailable".into());
        // Reuse this adapter's actual data home and durable authority. A worker
        // embedding without ProjectStore has no supported profile producer.
        let Some(projects) = self.project_store.clone() else {
            return Ok(None);
        };
        let durable = self
            .storage
            .load_session(&parent.id)
            .await
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        if durable.id != parent.id
            || durable.created_at != parent.created_at
            || bamboo_engine::project_context::ProjectContextResolver::session_project_identity(
                &durable,
            ) != bamboo_engine::project_context::ProjectContextResolver::session_project_identity(
                parent,
            )
        {
            return Err(invalid());
        }
        let catalog = crate::services::named_agent_catalog::discover_for_session(
            &durable,
            projects,
            self.session_store.bamboo_home_dir().to_path_buf(),
            NamedAgentLimits::default(),
        )
        .await
        .map_err(|_| invalid())?;
        if catalog.metadata().status != ScopedNamedAgentCatalogStatus::Available
            || catalog
                .metadata()
                .entries
                .iter()
                .any(|row| row.identity.is_none())
        {
            return Err(invalid());
        }
        let rows: Vec<_> = catalog
            .metadata()
            .entries
            .iter()
            .filter(|row| {
                row.identity
                    .as_ref()
                    .is_some_and(|identity| identity.name == name)
            })
            .collect();
        let selected = rows
            .iter()
            .find(|row| row.status == NamedAgentProfileStatus::Selectable);
        let Some(selected) = selected else {
            return if rows.is_empty() {
                Ok(None)
            } else {
                Err(ChildSessionError::Execution(
                    "named_profile_not_selectable".into(),
                ))
            };
        };
        let identity = selected.identity.as_ref().unwrap();
        let definition = catalog.get(identity).ok_or_else(invalid)?;
        let default_provider = self
            .config
            .read()
            .await
            .effective_default_provider()
            .to_owned();
        bamboo_engine::session_app::child_session::named_profile::ResolvedChildProfile::from_catalog(
            identity.clone(), definition, &durable, &default_provider,
        ).map(Some)
    }

    async fn validate_required_child_context_route(
        &self,
        runtime_metadata: &HashMap<String, String>,
        subagent_type: &str,
    ) -> Result<(), ChildSessionError> {
        self.scheduler()?
            .validate_required_child_context_route(runtime_metadata, subagent_type)
            .await
            .map_err(ChildSessionError::Execution)
    }

    fn publish_child_workspace(
        &self,
        session_id: &str,
        workspace: std::path::PathBuf,
        source: &str,
    ) -> std::path::PathBuf {
        self.workspace_resolver
            .publish_resolved_workspace(session_id, workspace, source)
    }

    async fn validate_child_workspace(
        &self,
        project_id: Option<&bamboo_domain::ProjectId>,
        requested_workspace: &str,
    ) -> Result<String, ChildSessionError> {
        let Some(store) = self.project_store.as_deref() else {
            if requested_workspace.trim().is_empty() {
                return Err(ChildSessionError::InvalidArguments(
                    "child workspace must be a non-empty path".to_string(),
                ));
            }
            let requested = std::path::PathBuf::from(requested_workspace);
            if requested.exists() && !requested.is_dir() {
                return Err(ChildSessionError::InvalidArguments(format!(
                    "child workspace is not a directory: {requested_workspace}"
                )));
            }
            let canonical = requested.canonicalize().unwrap_or(requested);
            let final_workspace =
                bamboo_agent_core::workspace_state::resolve_workspace_path(canonical);
            return Ok(bamboo_config::paths::path_to_display_string(
                &final_workspace,
            ));
        };
        let final_workspace = crate::project_context::validate_workspace_assignment_with_resolver(
            store,
            project_id,
            Some(requested_workspace),
            &self.workspace_resolver,
        )
        .map_err(|error| ChildSessionError::InvalidArguments(error.to_string()))?
        .ok_or_else(|| {
            ChildSessionError::InvalidArguments(
                "child workspace must be a non-empty path".to_string(),
            )
        })?;
        Ok(bamboo_config::paths::path_to_display_string(
            &final_workspace,
        ))
    }

    async fn load_root_session(&self, root_session_id: &str) -> Result<Session, ChildSessionError> {
        let Some(session) = self
            .storage
            .load_session(root_session_id)
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to load session {root_session_id}: {error}"
                ))
            })?
        else {
            return Err(ChildSessionError::NotFound(root_session_id.to_string()));
        };

        if session.kind != SessionKind::Root {
            return Err(ChildSessionError::NotRootSession(
                root_session_id.to_string(),
            ));
        }

        Ok(session)
    }

    async fn load_parent_session(&self, parent_id: &str) -> Result<Session, ChildSessionError> {
        let parent = self.load_tree_caller_session(parent_id).await?;
        bamboo_domain::ActorSession::from_session(&parent).map_err(|_| {
            ChildSessionError::InvalidArguments("invalid direct parent ActorSession".into())
        })?;
        Ok(parent)
    }

    async fn load_tree_caller_session(
        &self,
        caller_id: &str,
    ) -> Result<Session, ChildSessionError> {
        self.storage
            .load_session(caller_id)
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to load tree caller {caller_id}: {error}"
                ))
            })?
            .ok_or_else(|| ChildSessionError::NotFound(caller_id.to_string()))
    }

    async fn load_child_for_parent(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
    ) -> Result<Session, ChildSessionError> {
        let Some(child) = self
            .storage
            .load_session(child_session_id)
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to load child session {child_session_id}: {error}"
                ))
            })?
        else {
            return Err(ChildSessionError::NotFound(child_session_id.to_string()));
        };

        if child.kind != SessionKind::Child {
            return Err(ChildSessionError::NotChildSession(
                child_session_id.to_string(),
            ));
        }

        if child.parent_session_id.as_deref() != Some(parent_session_id) {
            return Err(ChildSessionError::NotChildOfParent {
                child_id: child_session_id.to_string(),
                parent_id: parent_session_id.to_string(),
            });
        }

        Ok(child)
    }

    async fn load_child_for_inspection(
        &self,
        caller_id: &str,
        child_id: &str,
    ) -> Result<Session, ChildSessionError> {
        bamboo_engine::session_app::child_session::owned_tree::load_owned_descendant(
            self.session_store.as_ref(),
            caller_id,
            child_id,
        )
        .await
        .map_err(|_| ChildSessionError::NotChildOfParent {
            child_id: child_id.to_owned(),
            parent_id: caller_id.to_owned(),
        })
    }

    async fn worker_contributions(
        &self,
        parent: &Session,
    ) -> Vec<bamboo_orchestration::worker_matching::Contribution> {
        use bamboo_orchestration::worker_matching::Contribution;
        use bamboo_storage::v2::team_board::Kind;

        let disabled = |name: &String| {
            bamboo_domain::resolve_disabled_tool_reference_name(name, |n| n == "team_board")
                .as_deref()
                == Some("team_board")
        };
        if self
            .config
            .read()
            .await
            .disabled_tool_references()
            .iter()
            .any(disabled)
            || parent.metadata.get("disabled_tools").is_some_and(|raw| {
                serde_json::from_str::<Vec<String>>(raw)
                    .map_or(true, |names| names.iter().any(disabled))
            })
        {
            return Vec::new();
        }
        self.session_store
            .team_notes(&parent.into())
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|note| {
                !note.withdrawn
                    && matches!(note.kind, Kind::Evidence | Kind::Contract | Kind::Finding)
            })
            .map(|note| Contribution {
                author: note.author,
                author_created_at: note.author_created_at,
                key: note.key,
            })
            .collect()
    }

    async fn is_child_idle_for_followup(&self, child_id: &str) -> bool {
        let Some(messenger) = &self.session_messenger else {
            return false;
        };
        messenger
            .inbox()
            .inspect(child_id)
            .await
            .is_ok_and(|queue| {
                queue.pending == 0 && queue.claimed == 0 && !queue.activation_pending()
            })
            && messenger.activation().is_idle_for_followup(child_id).await
    }

    async fn unavailable_team_members(
        &self,
        parent: &Session,
    ) -> Option<Vec<(String, chrono::DateTime<chrono::Utc>)>> {
        self.session_store
            .team_unavailable(&parent.into())
            .await
            .ok()
    }

    async fn is_child_stop_unconfirmed(&self, child: &Session) -> bool {
        if !matches!(
            child
                .metadata
                .get("runtime.local_task.state")
                .map(String::as_str),
            Some("running" | "stop_unconfirmed")
        ) {
            return false;
        }
        let Ok(snapshot) = self
            .session_store
            .actor_subtree_snapshot_v2(
                ActorSnapshotPrincipal::host_owner(),
                &child.root_session_id,
                &child.id,
                ActorSnapshotLimits::default(),
            )
            .await
        else {
            return false;
        };
        let stop_unconfirmed = snapshot.nodes.iter().any(|node| {
            node.actor.actor_id == child.id
                && node.actor.parent_actor_id == child.parent_session_id
                && node.actor.revision.session_metadata_version == child.metadata_version
                && node
                    .local_task
                    .as_ref()
                    .is_some_and(|task| task.state == PublicLocalTaskState::StopUnconfirmed)
        });
        if !stop_unconfirmed {
            return false;
        }
        // The snapshot and the authorized Session read use different locks.
        // Keep the observation scoped to the same birth and launch.
        let Ok(Some(current)) = self
            .session_store
            .load_runtime_control_plane(&child.id)
            .await
        else {
            return false;
        };
        current.created_at == child.created_at
            && current.parent_created_at == child.parent_created_at
            && current.parent_session_id == child.parent_session_id
            && current.root_session_id == child.root_session_id
            && current.metadata_version == child.metadata_version
            && current.child_launch_generation() == child.child_launch_generation()
            && current.host_run_id() == child.host_run_id()
            && current.metadata.get("runtime.local_task.state")
                == child.metadata.get("runtime.local_task.state")
            && current.metadata.get("runtime.local_task.run_id")
                == child.metadata.get("runtime.local_task.run_id")
    }

    async fn inspect_child_diagnostics(
        &self,
        child: &Session,
    ) -> Result<serde_json::Value, ChildSessionError> {
        let inbox = bamboo_storage::FileSessionInbox::new(
            self.session_store.clone(),
            SessionInboxLimits::default(),
        );
        let queue = match inbox.inspect(&child.id).await {
            Ok(backlog) => json!({
                "available": true,
                "pending": backlog.pending,
                "claimed": backlog.claimed,
                "generation": backlog.generation,
                "oldest_generation": backlog.oldest_generation,
                "activation_pending": backlog.activation_pending(),
                "interrupt_pending": backlog.interrupt_pending(),
            }),
            Err(_) => json!({"available": false, "reason": "storage_unavailable"}),
        };
        let now = Utc::now();
        let leases = match inbox.inspect_owned_leases(&child.id, 8, now).await {
            Ok(leases) => json!({
                "available": true,
                "items": leases.into_iter().map(|lease| json!({
                    "generation": lease.generation,
                    "epoch": lease.epoch,
                    "expires_at": lease.expires_at,
                    "expired": lease.expired,
                    "reclaim_count": lease.reclaim_count,
                    "manual_retry_count": lease.manual_retry_count,
                    "failure_count": lease.failure_count,
                    "last_error_code": lease.last_error_code,
                    "retry_after": lease.retry_after,
                })).collect::<Vec<_>>(),
            }),
            Err(_) => json!({"available": false, "reason": "storage_unavailable"}),
        };
        let principal = SessionInboxAdministrationPrincipal::authenticated_host_owner_for(child);
        let dead_letters = match inbox.inspect_dead_letters(&child.id, 8, &principal).await {
            Ok(letters) => json!({
                "available": true,
                "items": letters.into_iter().map(|letter| json!({
                    "id": letter.id,
                    "generation": letter.generation,
                    "failure_count": letter.failure_count,
                    "last_error_code": letter.last_error_code,
                    "dead_lettered_at": letter.dead_lettered_at,
                })).collect::<Vec<_>>(),
            }),
            Err(_) => json!({"available": false, "reason": "storage_unavailable"}),
        };
        let activation = match self
            .session_store
            .actor_subtree_snapshot(
                ActorSnapshotPrincipal::host_owner(),
                &child.root_session_id,
                &child.id,
                ActorSnapshotLimits::default(),
            )
            .await
        {
            Ok(snapshot) => match snapshot
                .nodes
                .into_iter()
                .find(|node| node.actor_id == child.id)
            {
                Some(node) => json!({
                    "available": true,
                    "logical_state": node.logical_state,
                    "placement_class": node.placement_class,
                    "directory_revision": node.revision.actor_directory_revision,
                    "attempt": node.activation.as_ref().map(|activation| activation.attempt),
                    "status": node.activation.as_ref().map(|activation| activation.status),
                }),
                None => json!({"available": false, "reason": "inconsistent_authority"}),
            },
            Err(error) => json!({"available": false, "reason": error.to_string()}),
        };
        // Inspection is read-only, but queue and actor observations take separate
        // locks. Suppress all evidence if the logical Session was replaced while
        // those reads ran; a reused ID cannot inherit an older parent's view.
        let current = self
            .storage
            .load_session(&child.id)
            .await
            .map_err(|_| ChildSessionError::Execution("diagnostic session unavailable".into()))?
            .ok_or_else(|| ChildSessionError::NotFound(child.id.clone()))?;
        if current.created_at != child.created_at
            || current.parent_session_id != child.parent_session_id
            || current.root_session_id != child.root_session_id
        {
            return Err(ChildSessionError::Execution(
                "diagnostic session changed during inspection".into(),
            ));
        }
        let wait = read_runtime_state(child).waiting_for_children.map(|wait| {
            json!({
                "child_count": wait.child_session_ids.len(),
                "policy": wait.wait_for.as_str(),
                "registered_at": wait.registered_at,
                "timeout_at": wait.timeout_at,
            })
        });
        let question = bamboo_domain::ParentQuestion::for_orphan_pending(child);
        let question = if let Some(question) = question {
            json!({"status": "pending", "id": question.id, "deadline": question.deadline})
        } else if child.pending_question.is_some() {
            json!({"status": "unverified"})
        } else {
            json!({"status": "none"})
        };
        let permission = match child.parent_session_id.as_deref() {
            Some(parent_id) => match self.session_store.load_session(parent_id).await {
                Ok(Some(parent)) => {
                    match crate::app_state::pending_permissions_for_child(&parent, child) {
                        Some(requests) => json!({
                            "available": true,
                            "status": if requests.is_empty() { "none" } else { "pending" },
                            "pending_count_at_least": requests.len(),
                            "truncated": requests.len() > 8,
                            "requests": requests.into_iter().take(8).map(|request| json!({
                                "id": request.id,
                                "deadline": request.deadline,
                                "deadline_passed": request.deadline <= now,
                            })).collect::<Vec<_>>(),
                        }),
                        None => json!({"available": false, "reason": "inconsistent_authority"}),
                    }
                }
                Ok(None) => json!({"available": false, "reason": "parent_missing"}),
                Err(_) => json!({"available": false, "reason": "storage_unavailable"}),
            },
            None => json!({"available": false, "reason": "parent_missing"}),
        };
        let heartbeat = self.get_child_runner_info(&child.id).await;
        Ok(json!({
            "child_session_id": child.id,
            "view": "diagnostics",
            "available": true,
            "observed_status": child.last_run_status(),
            "queue": queue,
            "leases": leases,
            "dead_letters": dead_letters,
            "activation": activation,
            "wait": wait,
            "question": question,
            "permission": permission,
            "heartbeat": {
                "runner_observed": heartbeat.is_some(),
                "last_event_at": heartbeat.as_ref().and_then(|info| info.last_event_at),
                "round_count": heartbeat.as_ref().map(|info| info.round_count),
            },
            "error": {"present": child.last_run_error().is_some()},
        }))
    }

    async fn validate_child_run_request(
        &self,
        parent: &Session,
        child: &Session,
        reset: Option<bool>,
    ) -> Result<(), ChildSessionError> {
        // A marker only selects a strict request check. The actual replacement
        // owner, provenance and complete Already prefix are rechecked by runner/Storage.
        if child.messages.iter().any(|m| {
            m.metadata
                .as_ref()
                .is_some_and(|v| v.get("_bamboo_owned_input_checkpoint").is_some())
        }) {
            if reset != Some(false)
                || child.parent_session_id.as_deref() != Some(parent.id.as_str())
            {
                return Err(ChildSessionError::InvalidArguments("Checkpointed Actor input recovery requires SubAgent.run(reset_to_last_user=false); history is preserved".into()));
            }
            let current = self.load_child_for_parent(&parent.id, &child.id).await?;
            let messages = |session: &Session| {
                serde_json::to_value(&session.messages)
                    .map_err(|e| ChildSessionError::Execution(e.to_string()))
            };
            if messages(&current)? != messages(child)?
                || current.created_at != child.created_at
                || current.root_session_id != child.root_session_id
                || current.project_id_meta() != child.project_id_meta()
            {
                return Err(ChildSessionError::Execution(
                    "Actor recovery snapshot changed; reload before retry".into(),
                ));
            }
            let inbox = bamboo_storage::FileSessionInbox::new(
                self.session_store.clone(),
                bamboo_domain::SessionInboxLimits::default(),
            );
            let backlog = bamboo_domain::SessionInboxPort::inspect(&inbox, &child.id)
                .await
                .map_err(|e| ChildSessionError::Execution(e.to_string()))?;
            if backlog.pending != 0 || backlog.claimed != 1 || !backlog.activation_pending() {
                return Err(ChildSessionError::Execution("Actor recovery requires one eligible unconfirmed claim; no new input is queued".into()));
            }
        }
        Ok(())
    }
    async fn save_child_session(&self, child: &mut Session) -> Result<(), ChildSessionError> {
        // Adopting save: most child actions (update/run/send_message/cancel)
        // don't touch bypass_permissions, so a concurrent `PATCH` to a running
        // child must still win over this control write. #540.
        let saved = self.persistence.merge_save_runtime(child).await;
        self.finish_child_save(child, saved)
    }

    fn supports_idle_child_draft(&self) -> bool {
        let canonical: Arc<dyn Storage> = self.session_store.clone();
        Arc::ptr_eq(&canonical, &self.storage)
    }

    async fn commit_or_read_idle_child_draft(
        &self,
        call: &bamboo_domain::IdleChildDraftCall,
        initial: Option<&Session>,
        admission: &bamboo_domain::AdmissionGate,
    ) -> Result<Option<Session>, ChildSessionError> {
        let _writer = self.persistence.acquire_lock(call.child_id()).await;
        let child = self
            .session_store
            .commit_or_read_idle_child_draft(call, initial, admission)
            .await
            .map_err(|error| {
                if admission.is_committed() {
                    ChildSessionError::Execution(format!(
                        "idle Child draft {} was published; retry the same call to confirm it: {error}",
                        call.child_id()
                    ))
                } else if error.kind() == std::io::ErrorKind::AlreadyExists {
                    ChildSessionError::InvalidArguments(error.to_string())
                } else {
                    ChildSessionError::Execution(error.to_string())
                }
            })?;
        if let Some(child) = child
            .as_ref()
            .filter(|child| initial.is_some() || !self.sessions_cache.contains_key(&child.id))
        {
            if let Some(workspace) = child.workspace.as_deref() {
                let source = child
                    .metadata
                    .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                    .map_or("child_draft", String::as_str);
                self.publish_child_workspace(&child.id, workspace.into(), source);
            }
            self.finish_child_save(child, Ok(()))?;
        }
        Ok(child)
    }

    async fn update_child_session(
        &self,
        parent_id: &str,
        child_id: &str,
        update: ChildSessionUpdate,
    ) -> Result<(Session, usize), ChildSessionError> {
        let config = self.config.read().await.clone();
        // A queued worker holds this guard through its eligibility check and
        // runner reservation. Keep it until the latest-session mutation is
        // committed, so update cannot validate an idle snapshot and then race
        // an activation of that same generation.
        let scheduler = self.scheduler()?;
        let _launch_guard = scheduler.lock_child_launch(child_id).await;
        // Keep the runner registry read guard through the durable commit.
        // SessionInbox reservations do not use the scheduler launch lock, but
        // they must acquire this registry's write lock before activation.
        let runners = self.agent_runners.read().await;
        let runner_active = runners.get(child_id).is_some_and(|runner| {
            matches!(runner.status, AgentStatus::Pending | AgentStatus::Running)
        });
        let execution_change = update.changes_execution();
        let mut messages_removed = 0usize;
        let saved = self
            .persistence
            .mutate_runtime_session_and_publish(
                child_id,
                || None,
                |latest| {
                    if latest.kind != SessionKind::Child {
                        return Err(ChildSessionError::NotChildSession(child_id.to_string()));
                    }
                    if latest.parent_session_id.as_deref() != Some(parent_id) {
                        return Err(ChildSessionError::NotChildOfParent {
                            child_id: child_id.to_string(),
                            parent_id: parent_id.to_string(),
                        });
                    }
                    if execution_change
                        && (runner_active
                            || latest.recoverable_child_launch_generation().is_some()
                            || matches!(latest.last_run_status().as_deref(), Some("running" | "suspended")))
                    {
                        return Err(ChildSessionError::InvalidArguments(
                            "child generation is active; use send_message for live correction, or cancel and retry to replace its assignment or model".into(),
                        ));
                    }
                    messages_removed = apply_child_session_update(latest, update)?;
                    Self::validate_configured_child_model(&config, latest)?;
                    Ok(())
                },
                |saved| {
                    self.sessions_cache.insert(
                        saved.id.clone(),
                        Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
                    );
                },
            )
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!("failed to update child session: {error}"))
            })??;
        drop(runners);
        saved
            .map(|saved| (saved, messages_removed))
            .ok_or_else(|| ChildSessionError::NotFound(child_id.to_string()))
    }

    async fn recorded_resident_idle_assignment_target(
        &self,
        call: &bamboo_domain::IdleChildDraftCall,
    ) -> Result<Option<String>, ChildSessionError> {
        self.session_store
            .recorded_resident_idle_assignment_target(call)
            .await
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::AlreadyExists {
                    ChildSessionError::InvalidArguments(error.to_string())
                } else {
                    ChildSessionError::Execution(error.to_string())
                }
            })
    }

    async fn commit_or_read_resident_idle_assignment(
        &self,
        call: &bamboo_domain::IdleChildDraftCall,
        admission: &bamboo_domain::AdmissionGate,
        resident_id: &str,
        resident_name: &str,
        assignment: Option<ResidentIdleAssignment>,
    ) -> Result<Option<Session>, ChildSessionError> {
        // After Main is committed, cache and workspace publication still
        // belong to the original owner even if the tool caller disconnects.
        let adapter = self.clone();
        let call = call.clone();
        let admission = admission.clone();
        let resident_id = resident_id.to_owned();
        let resident_name = resident_name.to_owned();
        tokio::spawn(async move {
            let config = adapter.config.read().await.clone();
            let scheduler = adapter.scheduler()?;
            let _launch = scheduler.lock_child_launch(&resident_id).await;
            let runners = adapter.agent_runners.read().await;
            let local_runner = runners.get(&resident_id).map(|runner| &runner.status);
            let _writer = adapter.persistence.acquire_lock(&resident_id).await;
            let write = assignment.map(|assignment| {
                let seed = assignment.permission_audit.clone();
                (seed, move |latest: &mut Session| {
                    assignment.apply(latest).map_err(std::io::Error::other)?;
                    Self::validate_configured_child_model(&config, latest).map_err(std::io::Error::other)
                })
            });
            let saved = adapter
                .session_store
                .commit_or_read_resident_idle_assignment(
                    &call,
                    &admission,
                    &resident_id,
                    &resident_name,
                    matches!(local_runner, Some(AgentStatus::Running)),
                    matches!(local_runner, Some(AgentStatus::Pending)),
                    write,
                )
                .await
                .map_err(|error| match error.downcast::<ChildSessionError>() {
                    Ok(error) => error,
                    Err(error) if admission.is_committed() => ChildSessionError::Execution(format!(
                        "idle resident assignment was published; retry the same call to confirm it: {error}"
                    )),
                    Err(error)
                        if matches!(error.kind(), std::io::ErrorKind::AlreadyExists | std::io::ErrorKind::WouldBlock) =>
                    {
                        ChildSessionError::InvalidArguments(error.to_string())
                    }
                    Err(error) => ChildSessionError::Execution(error.to_string()),
                })?;
            if let Some(child) = saved.as_ref() {
                adapter.finish_child_save(child, Ok(()))?;
                if let Some(workspace) = child.workspace.as_deref() {
                    let source = child
                        .metadata
                        .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                        .map_or("child_draft", String::as_str);
                    adapter.publish_child_workspace(&child.id, workspace.into(), source);
                }
            }
            Ok(saved)
        })
        .await
        .map_err(|error| ChildSessionError::Execution(format!("resident assignment owner failed: {error}")))?
    }

    async fn append_draft_child_message(
        &self,
        parent_id: &str,
        child_id: &str,
        message: &str,
    ) -> Result<Session, ChildSessionError> {
        self.append_child_draft(parent_id, child_id, message).await
    }

    async fn append_interrupted_child_draft(
        &self,
        child: &Session,
        record: &ChildSteeringRecord,
    ) -> Result<Session, ChildSessionError> {
        self.commit_child_steering_draft(child, record).await
    }

    async fn interrupt_and_deliver_child_message(
        &self,
        parent: &Session,
        child: &Session,
        input: ChildSteeringInput<'_>,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<Option<serde_json::Value>, ChildSessionError> {
        self.run_child_steering(parent, child, input, gate).await
    }

    async fn send_interrupted_child_message(
        &self,
        parent: &Session,
        child: &Session,
        record: &ChildSteeringRecord,
    ) -> Result<ChildSessionMessageDelivery, ChildSessionError> {
        self.deliver_child_steering_inbox(parent, child, record)
            .await
    }

    async fn child_steering_status(
        &self,
        parent_id: &str,
        child: &Session,
    ) -> Option<serde_json::Value> {
        self.inspect_child_steering(parent_id, child).await
    }

    async fn save_child_session_authoritative_flags(
        &self,
        child: &mut Session,
    ) -> Result<(), ChildSessionError> {
        // Non-adopting save: the caller just set the child's posture flags from
        // the live parent (the #74 re-seed), so persist them as-is instead of
        // reverting to the child's stale on-disk bypass. #540.
        let saved = self
            .persistence
            .save_runtime_authoritative_flags(child)
            .await;
        self.finish_child_save(child, saved)
    }

    async fn save_resident_reuse_state(
        &self,
        child: &mut Session,
        workspace: &str,
        workspace_source: bamboo_engine::project_context::WorkspaceSource,
        permission_audit: bamboo_domain::PermissionAuditSeed,
        no_human_approver: bool,
    ) -> Result<(), ChildSessionError> {
        self.validate_child_model(child).await?;
        let child_id = child.id.clone();
        let workspace_value = workspace.to_string();
        let source_value = workspace_source.as_str().to_string();
        let saved = self
            .persistence
            .update_authoritative_permission_posture_and_publish(
                &child_id,
                &permission_audit,
                |latest| {
                    latest.workspace = Some(workspace_value.clone());
                    latest.set_workspace_path_meta(&workspace_value);
                    latest.metadata.insert(
                        bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
                        source_value,
                    );
                    latest
                        .agent_runtime_state
                        .get_or_insert_with(bamboo_domain::AgentRuntimeState::default)
                        .no_human_approver = no_human_approver;
                },
                |latest| {
                    self.sessions_cache.insert(
                        latest.id.clone(),
                        Arc::new(bamboo_engine::SessionSnapshot::new(latest.clone())),
                    );
                },
            )
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to atomically re-seed resident child: {error}"
                ))
            })?
            .ok_or_else(|| ChildSessionError::NotFound(child_id.clone()))?;
        *child = saved;
        self.publish_child_workspace(
            &child.id,
            std::path::PathBuf::from(workspace),
            workspace_source.as_str(),
        );
        Ok(())
    }

    async fn send_session_message(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
    ) -> Result<
        bamboo_engine::session_app::child_session::ChildSessionMessageDelivery,
        ChildSessionError,
    > {
        self.send_session_message_with_gate(
            source_session_id,
            target_session_id,
            message,
            idempotency_key,
            None,
        )
        .await
    }

    async fn send_session_message_with_gate(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<ChildSessionMessageDelivery, ChildSessionError> {
        self.send_child_peer_message(
            source_session_id,
            target_session_id,
            message,
            idempotency_key,
            gate,
            false,
        )
        .await
        .map(|(delivery, _)| delivery)
    }

    async fn send_background_child_chat(
        &self,
        source_session_id: &str,
        target_session_id: &str,
        message: &str,
        idempotency_key: Option<&str>,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<(ChildSessionMessageDelivery, bool), ChildSessionError> {
        self.send_child_peer_message(
            source_session_id,
            target_session_id,
            message,
            idempotency_key,
            gate,
            true,
        )
        .await
    }

    async fn is_child_running(&self, child_session_id: &str) -> bool {
        let runners = self.agent_runners.read().await;
        runners
            .get(child_session_id)
            .is_some_and(|runner| matches!(runner.status, AgentStatus::Running))
    }

    async fn list_children(&self, parent_session_id: &str) -> Vec<ChildSessionEntry> {
        self.session_store
            .list_index_entries()
            .await
            .into_iter()
            .filter(|entry| {
                entry.kind == SessionKind::Child
                    && entry.parent_session_id.as_deref() == Some(parent_session_id)
            })
            .map(|entry| map_index_entry_to_child_entry(&entry))
            .collect()
    }

    async fn tree_index_snapshot(
        &self,
    ) -> Result<Option<Vec<(String, String)>>, ChildSessionError> {
        let entries = self.session_store.list_index_entries().await;
        if entries.len() > bamboo_engine::session_app::child_session::owned_tree::INDEX_SNAPSHOT_CAP
        {
            return Err(ChildSessionError::Execution(
                "tree candidate index exceeds its observation limit".into(),
            ));
        }
        Ok(Some(
            entries
                .into_iter()
                .filter(|entry| entry.kind == SessionKind::Child)
                .filter_map(|entry| entry.parent_session_id.map(|parent| (parent, entry.id)))
                .collect(),
        ))
    }

    async fn find_resident_child(
        &self,
        root_session_id: &str,
        resident_name: &str,
    ) -> Option<String> {
        let name = resident_name.trim();
        if name.is_empty() {
            return None;
        }
        // Scan the index for a child in this root tree tagged with the resident
        // name. Prefer the most recently updated if (defensively) more than one
        // exists. Index-backed: no session.json loads.
        let mut best: Option<(String, chrono::DateTime<chrono::Utc>)> = None;
        for entry in self.session_store.list_index_entries().await {
            if entry.kind == SessionKind::Child
                && entry.root_session_id == root_session_id
                && entry.resident_name.as_deref() == Some(name)
            {
                match &best {
                    Some((_, ts)) if *ts >= entry.updated_at => {}
                    _ => best = Some((entry.id.clone(), entry.updated_at)),
                }
            }
        }
        best.map(|(id, _)| id)
    }

    async fn enqueue_child_run(
        &self,
        parent: &Session,
        child: &Session,
    ) -> Result<(), ChildSessionError> {
        // NOTE: enqueue only *runs* the child in the background. Registering the
        // parent's wait (which suspends the parent) is now an explicit, separate
        // step so the model can spawn several children without each one
        // suspending it — see `register_parent_wait_for_child` /
        // `register_parent_wait_for_children` and the `SubAgent.wait` action.
        let admission = self
            .admit_child_run_checked(parent, child, None, None)
            .await?;
        match admission {
            bamboo_domain::AdmissionCommit::Cancelled => Err(ChildSessionError::Execution(
                "child launch generation was cancelled before activation".into(),
            )),
            bamboo_domain::AdmissionCommit::Committed(())
            | bamboo_domain::AdmissionCommit::AlreadyCommitted => Ok(()),
        }
    }

    async fn admit_child_run(
        &self,
        parent: &Session,
        child: &Session,
        gate: Option<&bamboo_domain::AdmissionGate>,
    ) -> Result<bamboo_domain::AdmissionCommit<()>, ChildSessionError> {
        self.admit_child_run_checked(parent, child, gate, None)
            .await
    }

    async fn cancel_child_run_and_wait(
        &self,
        child_session_id: &str,
    ) -> Result<(), ChildSessionError> {
        self.cancel_child_run_and_wait_inner(child_session_id, None, None)
            .await
    }

    async fn reconcile_cancelled_child_wait(&self, child: &Session) {
        if let Some(scheduler) = self.scheduler.acquire() {
            scheduler.reconcile_cancelled_child_wait(child).await;
        }
    }

    async fn delete_child_session(
        &self,
        parent_session_id: &str,
        child_id: &str,
    ) -> Result<DeleteChildResult, ChildSessionError> {
        if self.browser.is_none() {
            return self
                .delete_child_session_owned(parent_session_id, child_id)
                .await;
        }
        // Once a server deletion starts, cancelling the tool/rollback waiter
        // must not detach storage deletion from owned browser cleanup.
        let adapter = self.clone();
        let parent = parent_session_id.to_string();
        let child = child_id.to_string();
        tokio::spawn(async move { adapter.delete_child_session_owned(&parent, &child).await })
            .await
            .map_err(|_| ChildSessionError::Execution("child cleanup interrupted".into()))?
    }

    async fn get_child_runner_info(&self, child_id: &str) -> Option<ChildRunnerInfo> {
        let runners = self.agent_runners.read().await;
        runners.get(child_id).map(|runner| ChildRunnerInfo {
            started_at: Some(runner.started_at),
            completed_at: runner.completed_at,
            last_tool_name: runner.last_tool_name.clone(),
            last_tool_phase: runner.last_tool_phase.clone(),
            last_event_at: runner.last_activity_at(),
            round_count: runner.round_count,
        })
    }

    async fn register_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
        tool_call_id: Option<&str>,
    ) -> Result<(), ChildSessionError> {
        ChildSessionAdapter::register_parent_wait_for_child(
            self,
            parent_session_id,
            child_session_id,
            tool_call_id,
        )
        .await
    }

    async fn arm_parent_delivery_wait(
        &self,
        parent: &Session,
        child_id: &str,
        attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
    ) -> Result<(), ChildSessionError> {
        self.persistence
            .register_child_delivery_wait_and_publish(
                parent,
                child_id,
                attempt,
                self.parent_wait_publisher(parent),
            )
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to register parent delivery wait: {error}"
                ))
            })
    }

    async fn update_parent_delivery_wait(
        &self,
        parent: &Session,
        child_id: &str,
        attempt: &bamboo_domain::ChildDeliveryWaitAttempt,
        update: bamboo_domain::ChildDeliveryWaitUpdate,
    ) -> Result<bamboo_domain::ChildDeliveryWaitOutcome, ChildSessionError> {
        self.persistence
            .settle_child_delivery_wait(
                parent,
                child_id,
                attempt,
                update,
                self.parent_wait_publisher(parent),
            )
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to update parent delivery wait: {error}"
                ))
            })
    }

    async fn rollback_parent_wait_for_child(
        &self,
        parent_session_id: &str,
        child_session_id: &str,
    ) -> Result<(), ChildSessionError> {
        ChildSessionAdapter::rollback_parent_wait_for_child(
            self,
            parent_session_id,
            child_session_id,
        )
        .await
    }

    async fn register_parent_wait_for_children(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
    ) -> Result<usize, ChildSessionError> {
        ChildSessionAdapter::register_parent_wait_for_children(
            self,
            parent_session_id,
            child_session_ids,
            policy,
        )
        .await
    }

    async fn register_parent_wait_for_children_tagged(
        &self,
        parent_session_id: &str,
        child_session_ids: &[String],
        policy: ChildWaitPolicy,
        tool_call_id: &str,
    ) -> Result<usize, ChildSessionError> {
        ChildSessionAdapter::register_parent_wait_for_children_tagged(
            self,
            parent_session_id,
            child_session_ids,
            policy,
            tool_call_id,
        )
        .await
    }

    async fn active_child_ids(&self, parent_session_id: &str) -> Vec<String> {
        ChildSessionAdapter::active_child_ids(self, parent_session_id).await
    }

    async fn terminal_child_ids(
        &self,
        parent_session_id: &str,
        candidates: &[String],
    ) -> Vec<(String, String)> {
        ChildSessionAdapter::terminal_child_ids(self, parent_session_id, candidates).await
    }

    async fn ensure_child_indexed(&self, child_session_id: &str) {
        let _ = self.session_store.get_index_entry(child_session_id).await;
    }
}
