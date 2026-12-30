//! One opt-in scope over the existing canonical Supervisor and Child Runtime.
//! Authority always comes from Host storage; client JSON never selects a role.
use std::{
    collections::BTreeSet,
    io,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

use bamboo_config::Config;
use bamboo_domain::{SessionAuthorityIdentity, Storage, DEFAULT_SUPERVISOR_SESSION_ID};
use bamboo_engine::ticket_worker_plan::tickets::*;
use bamboo_engine::{session_app::child_session::ChildSessionPort, ticket_runtime};
use serde_json::{json, Value};
use tokio::sync::RwLock;

use super::update_admission::{DispatchHold, UntrackedUpdateAdmission};
use crate::tools::{ticket_dispatch_adapter::TicketDispatchPolicy, ChildSessionAdapter};

/// A reversible hold on the exact Ticket owner's dispatch and scope creation.
#[must_use = "dropping a precommit hold reopens Ticket admission"]
pub struct TicketUpdatePreparation {
    dispatch: Option<DispatchHold>,
    _initialization: tokio::sync::OwnedMutexGuard<()>,
}

impl TicketUpdatePreparation {
    /// Commit once the managed Host has published its durable handoff.
    /// Retain the hold until the old Host has drained HTTP and shut down.
    pub fn commit(&mut self) {
        if let Some(dispatch) = self.dispatch.take() {
            dispatch.close();
        }
    }
}

pub struct TicketApplication {
    storage: Arc<dyn Storage>,
    config: Arc<RwLock<Config>>,
    service: Arc<OnceLock<Arc<TicketService>>>,
    initializing: Arc<tokio::sync::Mutex<()>>,
    update_admission: UntrackedUpdateAdmission,
    service_publisher: Arc<OnceLock<Arc<dyn Fn(Arc<TicketService>) + Send + Sync>>>,
    root: PathBuf,
    unavailable: Option<String>,
    adapter: OnceLock<Arc<ChildSessionAdapter>>,
    managed_work_host: OnceLock<managed_work::ManagedWorkHost>,
    project_admission: project_scan::ProjectAdmission,
    project_goals: project_goals::Service,
    project_scan_lock: tokio::sync::Mutex<()>,
    project_scan_wake: Arc<tokio::sync::Notify>,
    worker_events: tokio::sync::broadcast::Sender<String>,
    ticket_changes: tokio::sync::watch::Sender<()>,
    messenger: OnceLock<Arc<bamboo_engine::SessionMessenger>>,
    workspace: String,
    ready_scheduler: Arc<bamboo_orchestration::ReadyWorkScheduler>,
    ready_owner: tokio::sync::Mutex<ready_owner::ReadyOwnerControl>,
    patrol_sources: OnceLock<patrol_adapter::EvidenceSources>,
    patrol_calls: Arc<bamboo_orchestration::patrol::calls::Calls>,
    work_reviews: bamboo_orchestration::work_review::WorkReviews,
    codex_handoffs: codex_handoff::Offers,
    // Registration and close share a short, synchronous gate. TaskTracker's
    // close alone does not prevent a new task from retaining the writer.
    cancellation_tasks: parking_lot::Mutex<tokio_util::task::TaskTracker>,
    #[cfg(test)]
    cancellation_probe: parking_lot::Mutex<CancellationProbe>,
}

#[cfg(test)]
#[derive(Default)]
struct CancellationProbe {
    tail: Option<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    registered: Option<tokio::sync::oneshot::Sender<tokio::task::JoinHandle<()>>>,
    draining: Option<tokio::sync::oneshot::Sender<()>>,
}

mod admission;
pub(crate) mod codex_handoff;
mod initialization;
mod managed_work;
pub use managed_work::BindWorkSession;
mod memory_sources;
mod native_result_diagnostics;
pub(crate) mod project_goals;
pub(crate) mod project_manager;
pub(crate) mod project_scan;
pub use initialization::{ScopeInitialization, ScopeInitializationError};
mod patrol_adapter;
pub use patrol_adapter::{
    PatrolCheckpointStore, PreparedPatrolDiagnostic, UnmeteredWorkPatrolEvidence,
    WorkPatrolAdoptedContextEvidence, WorkPatrolEvidenceCoverage, WorkPatrolEvidenceLimit,
    WorkPatrolRequestEvidence, WorkPatrolSourceEvidence, WorkPatrolSourceOutcome,
    WorkPatrolTicketEvidence, MAX_WORK_PATROL_EVIDENCE_BYTES, MAX_WORK_PATROL_EVIDENCE_REFS,
};
mod ready_owner;
mod ready_retry_store;
mod resolution;
mod scheduling;
pub use ready_owner::{
    ReadyPolicyAction, ReadyPolicyGrant, ReadyPolicyInstall, ReadyPolicyRequest,
};
mod sprints;
mod ticket_draft;
mod token_budget;
pub use bamboo_orchestration::{ReadyBlockKind, ReadyReconcile, ReadyWorkGrant, ReadyWorkPolicy};
pub use ready_retry_store::{FileReadyRetryStore, ReadyRetryFilePhase, ReadyRetryPublicationFault};
pub use token_budget::WorkTokenBudgetSetup;
#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "ticket-runtime-fixtures"))]
fn write_fixture_marker(
    mut log: impl io::Write,
    label: &str,
    observed: FaultPoint,
    errno: Option<i32>,
) -> io::Result<()> {
    // stdout can append between stderr formatting fragments. Send one
    // bounded buffer, separating it from any unfinished stdout line.
    let record = match errno {
        Some(errno) => format!("\nTICKET_FIXTURE_IO {label} {observed:?} errno={errno}\n"),
        None => format!("\nTICKET_FIXTURE_EXIT {label} {observed:?}\n"),
    };
    log.write_all(record.as_bytes())
}

impl TicketApplication {
    fn project_work_host(&self) -> Result<&managed_work::ManagedWorkHost> {
        self.managed_work_host
            .get()
            .ok_or_else(|| Error::AuthorityUnavailable("Project Work Host is unavailable".into()))
    }

    pub async fn open(root: &Path, storage: Arc<dyn Storage>, config: Arc<RwLock<Config>>) -> Self {
        let ticket_changes = tokio::sync::watch::channel(()).0;
        let project_scan_wake = Arc::new(tokio::sync::Notify::new());
        let ready_scheduler = Arc::new(bamboo_orchestration::ReadyWorkScheduler::with_recovery(
            Arc::new(FileReadyRetryStore::new(root)),
            Arc::new(bamboo_orchestration::ready_recovery::SystemReadyRetryClock),
        ));
        let opened = Self::open_scope(root, storage.as_ref(), &config)
            .await
            .map(|service| {
                Self::bind_ticket_service(
                    service,
                    config.clone(),
                    project_scan_wake.clone(),
                    ticket_changes.clone(),
                    ready_scheduler.clone(),
                )
            });
        let (service, unavailable) = match opened {
            Ok(service) => (Some(Arc::new(service)), None),
            Err(error) => (None, Some(error.to_string())),
        };
        Self {
            storage,
            config,
            service: Arc::new(service.map(OnceLock::from).unwrap_or_default()),
            initializing: Arc::default(),
            update_admission: Default::default(),
            service_publisher: Arc::new(OnceLock::new()),
            root: root.to_path_buf(),
            unavailable,
            adapter: OnceLock::new(),
            managed_work_host: OnceLock::new(),
            worker_events: tokio::sync::broadcast::channel(128).0,
            project_admission: Default::default(),
            project_goals: project_goals::Service::new(root),
            project_scan_lock: Default::default(),
            project_scan_wake,
            ticket_changes,
            messenger: OnceLock::new(),
            workspace: root
                .join("workspaces")
                .join(DEFAULT_SUPERVISOR_SESSION_ID)
                .to_string_lossy()
                .into_owned(),
            ready_scheduler,
            ready_owner: tokio::sync::Mutex::new(ready_owner::ReadyOwnerControl::default()),
            patrol_sources: OnceLock::new(),
            patrol_calls: Arc::default(),
            work_reviews: Default::default(),
            codex_handoffs: Default::default(),
            cancellation_tasks: parking_lot::Mutex::new(tokio_util::task::TaskTracker::new()),
            #[cfg(test)]
            cancellation_probe: parking_lot::Mutex::new(CancellationProbe::default()),
        }
    }

    fn bind_ticket_service(
        service: TicketService,
        config: Arc<RwLock<Config>>,
        project_scan_wake: Arc<tokio::sync::Notify>,
        ticket_changes: tokio::sync::watch::Sender<()>,
        ready: Arc<bamboo_orchestration::ReadyWorkScheduler>,
    ) -> TicketService {
        service
            // One post-publication signal also covers worker receipts, released
            // slots and accepted dependencies outside the user mutation path.
            // Never re-enter the Ticket store under its publication lock.
            .with_execution_change_notifier(move || {
                ticket_changes.send_replace(());
                project_scan_wake.notify_one();
                ready.wake();
            })
            .with_work_start_check(move |snapshot| {
                let config = config.try_read().map_err(|_| {
                    Error::ResourceBlocked(
                        "Retry the dispatch after Work settings finish updating.".into(),
                    )
                })?;
                if !config.features.ticket_mutation {
                    return Err(Error::AuthorityUnavailable(
                        "Ticket mutation feature is disabled".into(),
                    ));
                }
                bamboo_orchestration::check_work_dispatch_capacity(
                    snapshot,
                    config.features.work_execution.max_parallel,
                )
            })
    }

    /// Freeze new Ticket runtime admission and prove the current scope idle.
    /// A busy gate can be retried. Unconfirmed execution refuses replacement.
    pub fn try_hold_for_planned_update(&self) -> io::Result<TicketUpdatePreparation> {
        let dispatch = self.update_admission.try_hold(
            "Waiting for Ticket dispatch admission",
            "This Host has admitted Ticket activity without an update checkpoint",
        )?;
        let initialization = self.initializing.clone().try_lock_owned().map_err(|_| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "Waiting for Ticket scope initialization",
            )
        })?;
        self.confirm_idle_for_planned_update()?;
        Ok(TicketUpdatePreparation {
            dispatch: Some(dispatch),
            _initialization: initialization,
        })
    }

    // Called under both the actual dispatch gate and the scope initialization
    // lock. A durable business status alone cannot prove that Work stopped.
    fn confirm_idle_for_planned_update(&self) -> io::Result<()> {
        if !self.cancellation_tasks.lock().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Waiting for Ticket cancellation tasks",
            ));
        }
        let policy_active = self.ready_scheduler.policy_is_active().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "Waiting for Ready Work policy inspection",
            )
        })?;
        if policy_active || self.patrol_calls.needs_accounting() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Active Ready Work or Patrol state prevents a planned update",
            ));
        }
        let Some(service) = self.service.get() else {
            if initialization::scope_is_empty(&self.root.join("tickets"))? {
                return Ok(());
            }
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "The persisted Ticket scope could not prove that Work stopped",
            ));
        };
        let (_, snapshot) = service.published().map_err(io::Error::other)?;
        let pending_accounting = snapshot.execution_budget.as_ref().is_some_and(|budget| {
            budget
                .reservations
                .values()
                .any(|entry| entry.usage.is_none())
        });
        if snapshot
            .assignments
            .values()
            .any(|work| !work.process_stopped)
            || pending_accounting
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Managed Work termination or provider accounting is unconfirmed",
            ));
        }
        Ok(())
    }

    async fn record_update_dispatch(&self) -> Result<()> {
        self.update_admission
            .record_dispatch()
            .await
            .map_err(|error| Error::ResourceBlocked(error.to_string()))
    }

    pub(in crate::app_state) fn close_cancellation_tasks(&self) {
        self.cancellation_tasks.lock().close();
    }

    pub(in crate::app_state) async fn drain_cancellation_tasks(&self) {
        let tasks = self.cancellation_tasks.lock().clone();
        #[cfg(test)]
        if let Some(draining) = self.cancellation_probe.lock().draining.take() {
            let _ = draining.send(());
        }
        // Waiting is cancellation safe and includes the tracked futures'
        // destructors. Neither a cancelled waiter nor a retry aborts the work.
        tasks.wait().await;
    }

    async fn open_scope(
        root: &Path,
        storage: &dyn Storage,
        config: &RwLock<Config>,
    ) -> Result<TicketService> {
        let config = config.read().await;
        let existing = storage
            .load_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
            .await?;
        let (supervisor, freshly_created) = match existing {
            Some(supervisor) => (supervisor, false),
            None if config.features.ticket_mutation => {
                let model =
                    bamboo_engine::model_config_helper::get_default_model_from_config(&config)
                        .map_err(|e| Error::AuthorityUnavailable(e.to_string()))?;
                // Only this atomic Storage port can confer Supervisor identity.
                let receipt = storage.get_or_create_default_supervisor(&model).await?;
                if !receipt.created {
                    return Err(Error::AuthorityUnavailable(
                        "Supervisor was concurrently created; explicit scope recovery required"
                            .into(),
                    ));
                }
                let supervisor = storage
                    .load_root_authority(&receipt.session_id)
                    .await?
                    .ok_or_else(|| Error::AuthorityUnavailable("new Supervisor missing".into()))?;
                (supervisor, true)
            }
            None => {
                return Err(Error::AuthorityUnavailable(
                    "Ticket mutation feature is disabled".into(),
                ))
            }
        };
        let SessionAuthorityIdentity::Supervisor { incarnation_id } = supervisor.authority_identity
        else {
            return Err(Error::ScopeDenied(
                "canonical Supervisor identity required".into(),
            ));
        };
        let scope_root = root.join("tickets").join(incarnation_id.to_string());
        // Existing Supervisors are never silently attached, even with the flag
        // enabled. A new empty bootstrap has no legacy history to take over.
        if !scope_root.join("HEAD").exists() && !freshly_created {
            return Err(Error::AuthorityUnavailable(
                "existing Supervisor needs explicit attach/import; no automatic takeover".into(),
            ));
        }
        drop(config);
        let binding = if freshly_created {
            // The strict Host reader verified this new Supervisor's identity.
            // Prepare its future binding without restricting durable authority
            // until the optional Ticket store has successfully initialized.
            ScopeBinding {
                scope_id: format!("supervisor/{incarnation_id}"),
                supervisor_session_id: supervisor.id.clone(),
                binding_revision: supervisor
                    .supervisor_orchestration_revision()
                    .expect("canonical Supervisor was checked"),
            }
        } else {
            ticket_runtime::verified_scope_binding(storage, &supervisor.id)
                .await?
                .0
        };
        let service = TicketService::open_supervisor_mode_compatible(scope_root, binding)?;
        #[cfg(feature = "ticket-runtime-fixtures")]
        Self::install_fixture_fault(&service)?;
        if freshly_created {
            if service.health() != Health::Writable {
                return Err(Error::AuthorityUnavailable(
                    "new Ticket scope is not writable".into(),
                ));
            }
            storage.save_session(&supervisor).await?;
        }
        Ok(service)
    }

    /// Compile-time opt-in for isolated process-exit/I/O acceptance only. Normal
    /// builds neither read these fixture variables nor expose the installer.
    #[cfg(feature = "ticket-runtime-fixtures")]
    fn install_fixture_fault(service: &TicketService) -> Result<()> {
        let Ok(prefix) = std::env::var("BAMBOO_TICKET_FIXTURE_OPERATION_PREFIX") else {
            return Ok(());
        };
        let (point, errno) = match std::env::var("BAMBOO_TICKET_FIXTURE_BOUNDARY").as_deref() {
            Ok("before_head") => (FaultPoint::BeforeHeadRename, None),
            Ok("after_head") => (FaultPoint::AfterHeadRename, None),
            Ok("before_head_enospc") => (FaultPoint::BeforeHeadRename, Some(28)),
            Ok("before_head_eacces") => (FaultPoint::BeforeHeadRename, Some(13)),
            _ => {
                return Err(Error::AuthorityUnavailable(
                    "unsupported Ticket fixture boundary".into(),
                ))
            }
        };
        if !matches!(
            (prefix.as_str(), errno),
            (
                "fixture-intent" | "runtime-admit/" | "runtime-submit/",
                None
            ) | ("worker-file/", Some(13 | 28))
        ) {
            return Err(Error::AuthorityUnavailable(
                "unsupported Ticket fixture operation".into(),
            ));
        }
        let label = prefix.clone();
        service.set_operation_publication_fault(
            prefix,
            Arc::new(move |observed| {
                if observed == point {
                    write_fixture_marker(io::stderr().lock(), &label, observed, errno)?;
                    if let Some(errno) = errno {
                        return Err(std::io::Error::from_raw_os_error(errno));
                    }
                    std::process::exit(71);
                }
                Ok(())
            }),
        );
        Ok(())
    }

    pub fn service(&self) -> Result<Arc<TicketService>> {
        self.service.get().cloned().ok_or_else(|| {
            Error::AuthorityUnavailable(
                self.unavailable
                    .clone()
                    .unwrap_or_else(|| "Ticket scope unavailable".into()),
            )
        })
    }

    /// Startup already seeds the runner; publish a future explicit empty scope
    /// to that same process-local runner without changing any authority grant.
    pub(super) fn bind_service_publisher(
        &self,
        publisher: Arc<dyn Fn(Arc<TicketService>) + Send + Sync>,
    ) {
        let _ = self.service_publisher.set(publisher);
    }

    pub fn bind_adapter(&self, adapter: Arc<ChildSessionAdapter>) {
        let _ = self.adapter.set(adapter);
    }
    pub fn bind_messenger(&self, messenger: Arc<bamboo_engine::SessionMessenger>) {
        let _ = self.messenger.set(messenger);
    }

    /// Recover only the publication tail of an already completed native Child.
    /// Discovery comes from the published Ticket ledger, never an unpublished
    /// snapshot, session index, cached Child or abandoned activation. This runs
    /// before startup can admit work and has no runner/adapter dependency.
    pub(super) async fn reconcile_completed_native_results(&self) -> Result<()> {
        if self.service.get().is_none() {
            return Ok(());
        }
        let (service, _) = self.authority(Principal::Runtime).await?;
        let snapshot = service.published()?.1;
        let mut first_error = None;
        let mut blocked = std::collections::BTreeMap::new();
        let mut unconfirmed = BTreeSet::new();
        for assignment in snapshot.assignments.values() {
            match self
                .reconcile_completed_native_result(&service, assignment)
                .await
            {
                Ok(Some(conflict)) => {
                    blocked.insert(assignment.id.clone(), conflict);
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(assignment_id = %assignment.id, %error, "native Ticket result retained for reconciliation");
                    unconfirmed.insert(assignment.id.clone());
                    first_error.get_or_insert(error);
                }
            }
        }
        native_result_diagnostics::report(
            &self.root,
            &snapshot.binding.scope_id,
            blocked,
            unconfirmed,
        )
        .await;
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn reconcile_completed_native_result(
        &self,
        service: &TicketService,
        assignment: &Assignment,
    ) -> Result<Option<native_result_diagnostics::BlockedIdentity>> {
        let Some(receipt) = &assignment.runtime else {
            return Ok(None);
        };
        let snapshot = service.published()?.1;
        let intent = &snapshot.intents[&assignment.dispatch_key];
        if intent.immutable_spec.managed_root.is_some() {
            if assignment.process_stopped {
                if let Some(main) = self
                    .storage
                    .load_execution_admission_snapshot(&receipt.session_id)
                    .await?
                {
                    bamboo_orchestration::managed_work::reconcile_stopped_result(
                        service, receipt, &main,
                    )?;
                }
            }
            return Ok(None);
        }
        let child_id = ticket_runtime::ticket_child_id(&assignment.dispatch_key);
        let Some(child) = self.storage.load_runtime_control_plane(&child_id).await? else {
            return Ok(None);
        };
        if child.last_run_status().as_deref() != Some("completed")
            || child
                .metadata
                .get("runtime.local_task.state")
                .map(String::as_str)
                != Some("stopped")
        {
            return Ok(None);
        }
        let snapshot = service.published()?.1;
        let intent = snapshot
            .intents
            .get(&assignment.dispatch_key)
            .ok_or_else(|| Error::ScopeDenied("completed Ticket dispatch intent missing".into()))?;
        let expected = ticket_runtime::dispatch_binding(
            service,
            &assignment.dispatch_key,
            &intent.immutable_spec,
        )?;
        let actual = ticket_runtime::read_dispatch(&child)?;
        if let Some(conflict) = native_result_diagnostics::identity_conflict(
            &child,
            &child_id,
            assignment,
            &expected,
            receipt,
            actual.as_ref(),
        )? {
            return Ok(Some(conflict));
        }
        // Select the existing native proof variant only. This does not confer
        // stop authority: checkpoint_ticket_result rereads canonical storage and
        // validates the complete receipt, birth, task UUID and Ticket contract.
        // In particular, process-backed receipts remain with broker recovery.
        let raw = child
            .metadata
            .get("ticket.runtime.owned_stop.v1")
            .ok_or_else(|| {
                Error::AuthorityUnavailable("canonical native Ticket stop missing".into())
            })?;
        if raw.len() > 4096 {
            return Err(Error::ScopeDenied("stop checkpoint exceeds limit".into()));
        }
        let stop: Value = serde_json::from_str(raw)?;
        if !stop.get("pid").is_none_or(Value::is_null)
            || stop.get("completed").and_then(Value::as_bool) != Some(true)
            || stop.get("task_instance").and_then(Value::as_str).is_none()
        {
            return Err(Error::ScopeDenied(
                "completed native Ticket stop required".into(),
            ));
        }
        ticket_runtime::checkpoint_ticket_result(
            service,
            self.storage.as_ref(),
            &child,
            &receipt.run_id,
        )
        .await?;
        Ok(None)
    }

    pub async fn authority(&self, principal: Principal) -> Result<(Arc<TicketService>, Authority)> {
        let service = self.service()?;
        let (binding, _) = ticket_runtime::verified_scope_binding_for_service(
            self.storage.as_ref(),
            &service,
            DEFAULT_SUPERVISOR_SESSION_ID,
        )
        .await?;
        Ok((service, Authority::from_verified_host(binding, principal)))
    }

    pub async fn update(
        &self,
        principal: Principal,
        command: &Command,
    ) -> Result<OperationReceipt> {
        self.update_guarded(principal, command, || Ok(())).await
    }

    // Acquire any additional Host proof after the async admission and
    // authority reads. Hold it for the synchronous ledger mutation only.
    async fn update_guarded<G>(
        &self,
        principal: Principal,
        command: &Command,
        retain: impl FnOnce() -> Result<G>,
    ) -> Result<OperationReceipt> {
        if command
            .operations
            .iter()
            .any(|op| matches!(op, Operation::Start { .. }))
        {
            return Err(Error::ScopeDenied(
                "Start requires the dispatch endpoint".into(),
            ));
        }
        if command.operations.iter().any(|op| {
            matches!(
                op,
                Operation::Import { .. } | Operation::AttachLegacy { .. }
            )
        }) {
            return Err(Error::ScopeDenied(
                "legacy attach/import requires the explicit verified offline Host port".into(),
            ));
        }
        if !self.config.read().await.features.ticket_mutation {
            return Err(Error::AuthorityUnavailable(
                "Ticket mutation feature is disabled".into(),
            ));
        }
        let receipt = {
            // Hold the mutation through retained cancellation registration.
            // A planning edit with no runtime work leaves the gate reusable.
            let mut admission = self
                .update_admission
                .enter()
                .await
                .map_err(|error| Error::ResourceBlocked(error.to_string()))?;
            let (service, authority) = self.authority(principal.clone()).await?;
            self.validate_project_operations(&service, command)?;
            let receipt = {
                let _guard = retain()?;
                service.work_update(&authority, command)?
            };
            if self.cancel_after_commit(&service, command) {
                admission.record_dispatch();
            }
            receipt
        };
        if matches!(principal, Principal::User { .. })
            && command.operations.iter().any(|op| {
                matches!(
                    op,
                    Operation::Answer { .. } | Operation::DecideApproval { .. }
                )
            })
        {
            self.wake_after_receipt(&receipt).await?;
        }
        Ok(receipt)
    }

    /// Project references are observed metadata, not grants. Replays retain the
    /// original immutable receipt; new admissions re-read resource/binding facts.
    fn validate_project_operations(
        &self,
        service: &TicketService,
        command: &Command,
    ) -> Result<()> {
        let snapshot = service.published()?.1;
        if let bamboo_orchestration::dispatch::Admission::Replay(_) =
            bamboo_orchestration::dispatch::decide(&snapshot, command)?
        {
            return Ok(());
        }
        self.validate_project_snapshot_operations(&snapshot, &command.operations)
    }

    fn validate_project_snapshot_operations(
        &self,
        snapshot: &bamboo_tickets::Snapshot,
        operations: &[Operation],
    ) -> Result<()> {
        let mut adopted = std::collections::BTreeMap::new();
        let mut links = snapshot.project.links.clone();
        let mut created = BTreeSet::new();
        for op in operations {
            let (project_id, context, adopting) = match op {
                Operation::Create {
                    temp_id, parent, ..
                } => {
                    // Allocation shadows earlier spellings, including canonical IDs.
                    links.remove(temp_id);
                    created.insert(temp_id.clone());
                    if let Some(project_id) = parent
                        .as_ref()
                        .and_then(|parent| links.get(parent))
                        .cloned()
                    {
                        self.validate_project_context(&project_id, None, false)?;
                        links.insert(temp_id.clone(), project_id);
                    }
                    continue;
                }
                Operation::AssociateProject {
                    ticket_id,
                    project_id,
                } => {
                    links.insert(ticket_id.clone(), project_id.clone());
                    (project_id, None, false)
                }
                Operation::SetProjectContext { work_id, context } => {
                    adopted.insert(work_id, context);
                    (&context.project_id, Some(context), true)
                }
                Operation::Start {
                    work_id, workspace, ..
                } => {
                    let Some(project_id) = links.get(work_id) else {
                        continue;
                    };
                    let context = adopted
                        .get(work_id)
                        .copied()
                        .or_else(|| {
                            snapshot
                                .project
                                .work_contexts
                                .get(work_id)
                                .filter(|_| !created.contains(work_id))
                                .and_then(|hash| snapshot.project.contexts.get(hash))
                        })
                        .filter(|context| &context.project_id == project_id)
                        .ok_or_else(|| {
                            Error::InvalidTransition("Project context is required".into())
                        })?;
                    self.validate_project_execution_workspace(
                        project_id,
                        context,
                        workspace.as_ref(),
                    )?;
                    continue;
                }
                _ => continue,
            };
            self.validate_project_context(project_id, context, adopting)?;
        }
        Ok(())
    }

    /// Commit before enqueue, return admission observations without waiting for
    /// the Worker. Errors after commit are reported alongside its receipt.
    pub async fn dispatch(&self, principal: Principal, command: &Command) -> Result<Value> {
        self.dispatch_with_round_ceiling(principal, command, None, None)
            .await
    }

    async fn dispatch_with_round_ceiling(
        &self,
        principal: Principal,
        command: &Command,
        max_rounds: Option<u32>,
        fence: Option<&bamboo_orchestration::ReadyAdmissionFence>,
    ) -> Result<Value> {
        let flags = self.config.read().await.features.clone();
        if !flags.ticket_mutation {
            return Err(Error::AuthorityUnavailable(
                "Ticket mutation feature is disabled".into(),
            ));
        }
        let (service, authority) = self.authority(principal).await?;
        // A committed replay still goes through the service's exact request
        // identity check. Only new Starts need preflight before publication.
        let (_, observed) = service.published()?;
        if let bamboo_orchestration::dispatch::Admission::Prepare(starts) =
            bamboo_orchestration::dispatch::decide(&observed, command)?
        {
            self.preflight_ticket_starts(starts).await?;
        }
        self.record_update_dispatch().await?;
        self.validate_project_operations(&service, command)?;
        if let Some(fence) = fence {
            fence.check()?;
        }
        let receipt = service.work_dispatch(&authority, command)?;
        self.enqueue_receipt_with_round_ceiling(&service, command, receipt, max_rounds, fence)
            .await
    }

    /// Ticket stop proof is currently local-only. Git identity is read before
    /// publishing claims and checked again by Host admission after publication.
    async fn preflight_ticket_starts(
        &self,
        workspaces: Vec<Option<ExecutionWorkspace>>,
    ) -> Result<()> {
        if workspaces.is_empty() {
            return Ok(());
        }
        if workspaces.len() > 64 {
            return Err(Error::ContextBudgetExceeded);
        }
        if self.service()?.published()?.1.execution_budget.is_some()
            && self
                .adapter
                .get()
                .is_none_or(|adapter| !adapter.supports_native_ticket_budget())
        {
            return Err(Error::ResourceBlocked(
                "configured token accounting requires the assembled Native backend".into(),
            ));
        }
        {
            let config = self.config.read().await;
            let subagents = config.subagents();
            if subagents
                .remote_placements
                .iter()
                .any(|placement| placement.role == "worker")
                || subagents
                    .schedulable_placements
                    .iter()
                    .any(|placement| placement.role == "worker")
            {
                return Err(Error::ScopeDenied(
                    "Ticket execution requires local placement and owned stop proof".into(),
                ));
            }
        }
        for workspace in workspaces.into_iter().flatten() {
            bamboo_engine::ticket_worker_plan::files::verify_workspace(workspace).await?;
        }
        Ok(())
    }

    async fn enqueue_receipt(
        &self,
        service: &Arc<TicketService>,
        command: &Command,
        receipt: OperationReceipt,
    ) -> Result<Value> {
        self.enqueue_receipt_with_round_ceiling(service, command, receipt, None, None)
            .await
    }

    async fn enqueue_receipt_with_round_ceiling(
        &self,
        service: &Arc<TicketService>,
        command: &Command,
        receipt: OperationReceipt,
        max_rounds: Option<u32>,
        fence: Option<&bamboo_orchestration::ReadyAdmissionFence>,
    ) -> Result<Value> {
        self.cancel_after_commit(service, command);
        let snapshot = service.published()?.1;
        let mut runtime = Vec::new();
        let mut errors = Vec::new();
        for assignment in snapshot
            .assignments
            .values()
            .filter(|a| receipt.ids.values().any(|id| id == &a.id))
        {
            let intent = &snapshot.intents[&assignment.dispatch_key];
            // Keep the Child/managed launch future out of every enclosing
            // Supervisor tool frame. Both paths still await the same fenced
            // publication in this task, including cancellation and errors.
            let observation = Box::pin(self.ensure_with_round_ceiling(
                &assignment.dispatch_key,
                &intent.immutable_spec,
                max_rounds,
                fence,
            ))
            .await;
            match observation {
                Ok(observation) => runtime.push(json!({"dispatch_key":assignment.dispatch_key, "observation":observation})),
                Err(error) => errors.push(json!({"dispatch_key":assignment.dispatch_key,"status_code":error.status_code(),"reason":error.to_string()})),
            }
        }
        Ok(
            json!({"status":"accepted_for_dispatch", "receipt":receipt,"runtime":runtime,"errors":errors}),
        )
    }

    fn cancel_after_commit(&self, service: &Arc<TicketService>, command: &Command) -> bool {
        let Ok((_, snapshot)) = service.published() else {
            return false;
        };
        let directly_cancelled = command
            .operations
            .iter()
            .filter_map(|op| match op {
                Operation::Cancel { work_id }
                | Operation::Pause { work_id, .. }
                | Operation::UpdateContract { work_id, .. } => Some(work_id),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let tasks = self.cancellation_tasks.lock();
        if tasks.is_closed() {
            return false;
        }
        let mut spawned = false;
        for assignment in snapshot.assignments.values().filter(|assignment| {
            !assignment.process_stopped
                && (assignment.state == AssignmentState::Cancelling
                    || (assignment.state == AssignmentState::OutcomeUnknown
                        && (directly_cancelled.contains(&assignment.work_id)
                            || snapshot.tickets[&assignment.work_id]
                                .blocked
                                .as_ref()
                                .is_some_and(|blocked| {
                                    blocked.reason
                                        == "accepted dependency input revoked; review required"
                                }))))
        }) {
            let intent = &snapshot.intents[&assignment.dispatch_key];
            if intent.immutable_spec.managed_root.is_some() {
                if let Some(host) = self.managed_work_host.get().cloned() {
                    let service = service.clone();
                    let key = assignment.dispatch_key.clone();
                    tasks.spawn(async move {
                        if let Err(error) = host.cancel(&service, &key).await {
                            tracing::warn!(%key, %error, "managed Work cancellation retained for reconciliation");
                        }
                    });
                    spawned = true;
                }
                continue;
            }
            let Some(adapter) = self.adapter.get() else {
                continue;
            };
            let assignment = assignment.clone();
            let service = service.clone();
            let adapter = adapter.clone();
            #[cfg(test)]
            let (tail, registered) = {
                let mut probe = self.cancellation_probe.lock();
                (probe.tail.take(), probe.registered.take())
            };
            let Some(scheduler) = adapter.scheduler.acquire() else {
                continue;
            };
            let _task = tasks.spawn(async move {
                let child_id = ticket_runtime::ticket_child_id(&assignment.dispatch_key);
                // Hold the same launch fence as ensure/admission while proving
                // canonical absence. The committed cancellation already denies
                // future dispatch; no Run receipt plus no Child/active runner
                // identifies an attempt that never received a RunSpec.
                let missing_launch_guard = {
                    let guard = scheduler.lock_child_launch(&child_id).await;
                    match adapter.storage.load_runtime_control_plane(&child_id).await {
                        Ok(None) => Some(guard),
                        Ok(Some(_)) => None,
                        Err(error) => {
                            tracing::warn!(assignment_id = %assignment.id, %error, "Ticket cancellation control plane unavailable");
                            return;
                        }
                    }
                };
                // Cancellation interrupts existing execution even if future
                // dispatch is disabled. Runner/lease disappearance alone does
                // not grant a stopped-process or released-resource fact.
                if missing_launch_guard.is_none() {
                    if let Err(error) = adapter.cancel_child_run_and_wait(&child_id).await {
                        tracing::warn!(assignment_id = %assignment.id, %error, "Ticket cancellation retained for reconciliation");
                        return;
                    }
                }
                #[cfg(test)]
                if let Some((entered, release)) = tail {
                    let _ = entered.send(());
                    let _ = release.await;
                }
                let Ok(current) = service.published() else {
                    return;
                };
                let a = &current.1.assignments[&assignment.id];
                if a.runtime.is_some() || a.process_stopped {
                    return;
                }
                // An exact cancelled launch with no prepared Run receipt cannot
                // have received a RunSpec. Check canonical Host control plane.
                if missing_launch_guard.is_some() {
                    if adapter
                        .agent_runners
                        .read()
                        .await
                        .get(&child_id)
                        .is_some_and(|runner| {
                            matches!(
                                runner.status,
                                super::AgentStatus::Pending | super::AgentStatus::Running
                            )
                        })
                    {
                        return;
                    }
                } else {
                    let Ok(Some(child)) =
                        adapter.storage.load_runtime_control_plane(&child_id).await
                    else {
                        return;
                    };
                    let Ok(Some(dispatch)) = ticket_runtime::read_dispatch(&child) else {
                        return;
                    };
                    if dispatch.assignment_id != a.id
                        || dispatch.receipt.is_some()
                        || child.last_run_status().as_deref() != Some("cancelled")
                        || !child.is_child_launch_cancelled(child.child_launch_generation())
                    {
                        return;
                    }
                }
                let authority =
                    Authority::from_verified_host(current.1.binding, Principal::Runtime);
                let id = format!("runtime-queued-stop/{}", a.dispatch_key);
                if let Ok(command) = service.prepare_command(
                    &authority,
                    &id,
                    vec![Operation::ConfirmStopped {
                        assignment_id: a.id.clone(),
                        effects_reconciled: true,
                    }],
                ) {
                    if let Err(error) = service.execute(&authority, &command) {
                        tracing::warn!(assignment_id = %a.id, %error, "Ticket queued cancellation stop not published");
                    }
                }
            });
            spawned = true;
            #[cfg(test)]
            if let Some(registered) = registered {
                let _ = registered.send(_task);
            }
        }
        spawned
    }

    async fn ensure_with_round_ceiling(
        &self,
        key: &str,
        spec: &DispatchSpec,
        max_rounds: Option<u32>,
        fence: Option<&bamboo_orchestration::ReadyAdmissionFence>,
    ) -> Result<ticket_runtime::DispatchObservation> {
        let service = self.service()?;
        self.record_update_dispatch().await?;
        if spec.managed_root.is_some() {
            if max_rounds.is_some() || fence.is_some() {
                return Err(Error::ScopeDenied(
                    "managed Work requires its explicit dispatch route".into(),
                ));
            }
            return self.ensure_managed_work(&service, key, spec).await;
        }
        let (enabled, reasoning_effort, highest_reasoning) = {
            let config = self.config.read().await;
            (
                config.features.ticket_dispatch,
                config.features.work_execution.reasoning_effort,
                config.features.work_ultra_by_default,
            )
        };
        if enabled {
            // All paths, including semantic resolution and recovered pending
            // intents, pass here before fresh admission. Existing receipts keep
            // their adopted historical context and never acquire new grants.
            let snapshot = service.published()?.1;
            if snapshot
                .assignments
                .get(&spec.assignment_id)
                .is_some_and(|a| a.runtime.is_none())
            {
                self.validate_dispatch_project_context(&snapshot, spec)?;
            }
            // Also guard a previously published pending intent when operator
            // placement changes before its admission/retry.
            self.preflight_ticket_starts(vec![None]).await?;
            tokio::fs::create_dir_all(&self.workspace).await?;
        }
        let adapter = self.adapter.get().ok_or_else(|| {
            Error::AuthorityUnavailable("existing Child adapter not ready".into())
        })?;
        adapter
            .ensure_ticket_dispatch(
                service.clone(),
                key,
                spec,
                &TicketDispatchPolicy {
                    enabled,
                    worker_role: "worker".into(),
                    workspace: self.workspace.clone(),
                    max_rounds,
                    reasoning_effort,
                    highest_reasoning,
                    admission_fence: fence.cloned(),
                },
                Box::pin(async {
                    self.revalidate_ticket_dispatch_admission(&service, key, spec)
                        .await
                        .map_err(|error| error.to_string())
                }),
            )
            .await
    }

    pub async fn query_dispatch(&self, key: &str) -> Result<ticket_runtime::DispatchObservation> {
        let (service, _) = self.authority(Principal::Runtime).await?;
        let spec = service
            .published()?
            .1
            .intents
            .get(key)
            .ok_or_else(|| Error::InvalidTransition("dispatch key absent".into()))?
            .immutable_spec
            .clone();
        ticket_runtime::query_dispatch(self.storage.as_ref(), &service, key, &spec).await
    }

    pub(crate) async fn inspect_handoff(
        &self,
        service: &TicketService,
        authority: &Authority,
        request: bamboo_orchestration::handoff::Request<'_>,
    ) -> Result<Value> {
        let facts = service.work_submission_facts(
            authority,
            request.work_id,
            request.submission_id,
            request.fixed_commit,
        )?;
        let session = match ticket_runtime::load_handoff_session(self.storage.as_ref(), &facts.data)
            .await
        {
            Ok(session) => session,
            Err(error) => {
                tracing::warn!(submission_id = %request.submission_id, %error, "Work handoff execution evidence unavailable");
                None
            }
        };
        bamboo_orchestration::handoff::project(
            &facts,
            session.as_ref(),
            request.source_path,
            request.budget_bytes,
        )
    }
}
