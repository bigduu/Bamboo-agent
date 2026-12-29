//! Native Child execution in the Host process. Identity, input, history and
//! terminal publication still belong to the canonical Actor/Session stores.
//! There is no broker, Worker IPC, or remote fallback in this backend.
use super::runtime::NativeToolCeilingSource;
use crate::execution::spawn::{
    ChildPreparationError, ChildStartupWait, ExternalChildRunner, NativeTaskStartup,
    SessionInboxRuntimeBinding, SpawnJob,
};
use crate::runtime::{Agent, ExecuteRequestBuilder};
use async_trait::async_trait;
use bamboo_agent_core::tools::ToolExecutor;
use bamboo_agent_core::{AgentError, AgentEvent, Session};
use bamboo_domain::{
    ActorActivationClaim, ActorActivationFinish, ActorDirectoryError, ActorDirectoryPort,
    ChildActorRuntimeWrite, RuntimeSessionPersistence, SessionKind, Storage,
};
use bamboo_llm::{Config, ProviderModelRouter};
use bamboo_storage::v2::NATIVE_CHILD_PLACEMENT_KEY;
use futures::FutureExt;
use std::{
    collections::HashMap,
    future::Future,
    io,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock, Weak,
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct LocalTaskRuntime {
    pub agent: Arc<Agent>,
    /// The Host's complete permission-checking base chain, without the Root role fence.
    pub tools: Arc<dyn ToolExecutor>,
    pub provider_router: Option<Arc<ProviderModelRouter>>,
    pub app_data_dir: Option<PathBuf>,
    pub sessions_cache: crate::SessionCache,
}

mod local_skill_binding;
pub use local_skill_binding::{
    LocalChildSkillAuthority, LocalChildSkillBinding, LocalChildSkillFactory,
};

#[derive(Default)]
struct Bindings {
    skills: Option<Arc<dyn LocalChildSkillFactory>>,
    runtime: Option<LocalTaskRuntime>,
    inbox: Option<SessionInboxRuntimeBinding>,
    store: Option<Arc<bamboo_storage::SessionStoreV2>>,
    tickets: Option<Arc<bamboo_tickets::TicketService>>,
    subagent: Option<Arc<dyn bamboo_agent_core::tools::Tool>>,
    observer: Option<Arc<dyn super::actor_event_stream::ActorEventObserver>>,
}

/// Constructed only after the actual Agent task was joined and its owned
/// resources drained. A request to cancel, a PID, and a durable status cannot
/// manufacture this value.
#[derive(Clone, Debug)]
pub struct ConfirmedTaskStop {
    session_id: String,
    child_birth: chrono::DateTime<chrono::Utc>,
    run_id: String,
    instance_id: uuid::Uuid,
}
impl ConfirmedTaskStop {
    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }
    pub(crate) fn child_birth(&self) -> chrono::DateTime<chrono::Utc> {
        self.child_birth
    }
    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }
    pub(crate) fn instance_id(&self) -> uuid::Uuid {
        self.instance_id
    }
}

struct ExecutionOutput {
    session: Session,
    result: crate::runtime::runner::Result<()>,
    resources: std::io::Result<bamboo_tools::DrainedLocalTaskResources>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum LaunchState {
    Queued,
    Preparing,
    Running,
    Stopping,
    Stopped,
}

struct LiveTaskSignals {
    startup: watch::Sender<NativeTaskStartup>,
    entered_at: OnceLock<chrono::DateTime<chrono::Utc>>,
    renewal_started_at: Mutex<Option<chrono::DateTime<chrono::Utc>>>,
}

impl Default for LiveTaskSignals {
    fn default() -> Self {
        Self {
            startup: watch::channel(NativeTaskStartup::WaitingForCapacity).0,
            entered_at: OnceLock::new(),
            renewal_started_at: Mutex::new(None),
        }
    }
}

impl LiveTaskSignals {
    async fn observe_renewal<T, F>(
        &self,
        renew: impl FnOnce(chrono::DateTime<chrono::Utc>) -> F,
    ) -> Result<T, ActorDirectoryError>
    where
        F: Future<Output = Result<T, ActorDirectoryError>>,
    {
        // A queued renewal may finish after entry. Capture entry before the
        // request and publish its timestamp only after successful renewal.
        let entered_at = self.entered_at.get().copied();
        let now = chrono::Utc::now();
        let receipt = renew(now).await?;
        if entered_at.is_some_and(|at| at <= now) {
            *lock(&self.renewal_started_at) = Some(now);
        }
        Ok(receipt)
    }
}

struct Execution {
    owner: ChildActorRuntimeWrite,
    persistence: Arc<dyn RuntimeSessionPersistence>,
    cancel: CancellationToken,
    resources: bamboo_tools::LocalTaskResources,
    signals: Arc<LiveTaskSignals>,
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<ExecutionOutput>>>,
    stop: Mutex<Option<ConfirmedTaskStop>>,
    finalized: AtomicBool,
    launch: Mutex<LaunchState>,
    admission: Mutex<Option<ChildAdmission>>,
    slot: Mutex<Option<tokio::sync::OwnedSemaphorePermit>>,
    launch_handoff: tokio::sync::watch::Sender<bool>,
    heartbeat_stop: CancellationToken,
    heartbeat: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Execution {
    async fn persist_stop_unconfirmed(&self) -> Result<Session, String> {
        // The same birth/fence-bound writer owns this narrow observation. A
        // task panic must never checkpoint its partially mutated transcript.
        let mut current = self
            .persistence
            .load_runtime_control_plane(&self.owner.fence.actor_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("Child missing while recording unconfirmed stop")?;
        let same_observation = current
            .metadata
            .get("runtime.local_task.state")
            .map(String::as_str)
            == Some("stop_unconfirmed")
            && current.metadata.get("runtime.local_task.run_id") == Some(&self.owner.fence.run_id)
            && current.metadata.get("runtime.local_task.child_birth")
                == Some(&self.owner.created_at.to_rfc3339())
            && current
                .metadata
                .get("runtime.local_task.reason")
                .map(String::as_str)
                == Some("execution_stop_unconfirmed")
            && current
                .metadata
                .get("runtime.local_task.observed_at")
                .is_some_and(|value| chrono::DateTime::parse_from_rfc3339(value).is_ok());
        if !same_observation {
            record_local_task_observation(
                &mut current,
                &self.owner.fence.run_id,
                self.owner.created_at,
                "stop_unconfirmed",
            );
            current.metadata.insert(
                "runtime.local_task.reason".into(),
                "execution_stop_unconfirmed".into(),
            );
        }
        current.metadata.remove("runtime.local_task.instance");
        self.persistence
            .save_runtime_control_plane(&mut current)
            .await
            .map_err(|e| e.to_string())?;
        let readback = self
            .persistence
            .load_runtime_control_plane(&self.owner.fence.actor_id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("Child missing after unconfirmed-stop checkpoint")?;
        if LOCAL_TASK_OBSERVATION_KEYS
            .iter()
            .any(|key| current.metadata.get(*key) != readback.metadata.get(*key))
        {
            return Err("unconfirmed-stop checkpoint readback differs".into());
        }
        Ok(readback)
    }

    async fn wait_for_handoff(&self) {
        let mut handoff = self.launch_handoff.subscribe();
        while !*handoff.borrow_and_update() {
            // This Execution owns the sender, so cancellation of any other
            // waiter cannot close it or consume another waiter's wakeup.
            handoff
                .changed()
                .await
                .expect("execution retains handoff sender");
        }
    }
}

struct ChildAdmission {
    // The coordinator still publishes the Child's outcome after its Actor
    // lease becomes terminal. Keep its Root permit through that publication.
    _root: Option<OwnedSemaphorePermit>,
    _host: OwnedSemaphorePermit,
}

struct RootChildAdmissions {
    waits: watch::Sender<HashMap<RootWaitKey, CancellationToken>>,
    limit: usize,
    wait: Option<Duration>,
    gates: Mutex<HashMap<String, Weak<Semaphore>>>,
}

type RootWaitKey = (String, chrono::DateTime<chrono::Utc>, u64);

fn root_wait_key(child: &Session) -> RootWaitKey {
    (
        child.id.clone(),
        child.created_at,
        child.child_launch_generation(),
    )
}

struct RegisteredRootWait<'a> {
    admissions: &'a RootChildAdmissions,
    key: RootWaitKey,
}

impl Drop for RegisteredRootWait<'_> {
    fn drop(&mut self) {
        self.admissions.waits.send_modify(|waits| {
            waits.remove(&self.key);
        });
    }
}

impl RootChildAdmissions {
    async fn acquire_for_child(
        &self,
        child: &Session,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, ChildPreparationError> {
        if self.wait.is_none() || child.recoverable_child_launch_generation().is_none() {
            return self.acquire(&child.root_session_id, cancel).await;
        }
        // The router already owns this Child exclusively. A child token
        // propagates shutdown but cannot cancel an admitted or running task.
        let wait = cancel.child_token();
        let registration = RegisteredRootWait {
            admissions: self,
            key: root_wait_key(child),
        };
        self.waits.send_modify(|waits| {
            waits.insert(registration.key.clone(), wait.clone());
        });
        self.acquire(&child.root_session_id, &wait).await
    }

    fn gate(&self, root_session_id: &str) -> Arc<Semaphore> {
        let mut gates = lock(&self.gates);
        // A permit keeps its gate alive. Discard idle Root identities on reuse.
        gates.retain(|_, gate| gate.strong_count() > 0);
        match gates.get(root_session_id).and_then(Weak::upgrade) {
            Some(gate) => gate,
            None => {
                let gate = Arc::new(Semaphore::new(self.limit));
                gates.insert(root_session_id.to_owned(), Arc::downgrade(&gate));
                gate
            }
        }
    }

    async fn acquire(
        &self,
        root_session_id: &str,
        cancel: &CancellationToken,
    ) -> Result<OwnedSemaphorePermit, ChildPreparationError> {
        let gate = self.gate(root_session_id);
        // A parent can hold the last permit while it delegates. Never park a
        // launch indefinitely. Tokio orders pending acquisitions FIFO.
        let Some(wait) = self.wait else {
            return gate
                .try_acquire_owned()
                .map_err(|_| ChildPreparationError::RootAdmissionLimit);
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(ChildPreparationError::RootWaitCancelled),
            result = tokio::time::timeout(wait, gate.acquire_owned()) => {
                result.ok().and_then(Result::ok).ok_or(ChildPreparationError::RootAdmissionLimit)
            }
        }
    }
}

pub struct LocalTaskChildRunner {
    bindings: Mutex<Bindings>,
    executions: Mutex<HashMap<String, Arc<Execution>>>,
    coordinators: Mutex<Vec<CoordinatorHandle>>,
    coordinator_errors: Mutex<Vec<String>>,
    concurrency: Arc<Semaphore>,
    admission: Arc<Semaphore>,
    root_admissions: Option<RootChildAdmissions>,
    preparations: Arc<Semaphore>,
    closed: CancellationToken,
    ceiling: Option<Arc<dyn NativeToolCeilingSource>>,
    permission: Option<Arc<bamboo_tools::permission::PermissionConfig>>,
    remote_roles: Vec<String>,
    paired_routes: Option<Arc<super::paired_routes::PairedRoutes>>,
    approval_registry: Option<super::approval_registry::SharedApprovalRegistry>,
    approval_reviewer: Option<Arc<dyn super::actor_adapter::ChildApprovalReviewer>>,
}

const MAX_CHILD_PREPARATIONS: u32 = 128;

/// Holds the actual native Child preparation gate while an update is prepared.
#[must_use = "dropping the hold reopens native Child preparation"]
pub struct NativeChildUpdateHold {
    _preparations: OwnedSemaphorePermit,
}

type CoordinatorHandle = tokio::task::JoinHandle<Result<(), String>>;

/// Shutdown may be cancelled while a publication tail still owns a writer.
/// Keep the real join handle available to the next shutdown attempt.
struct RetainedCoordinatorJoin<'a> {
    queue: &'a Mutex<Vec<CoordinatorHandle>>,
    handle: Option<CoordinatorHandle>,
}
impl Drop for RetainedCoordinatorJoin<'_> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            lock(self.queue).push(handle);
        }
    }
}

fn failure(error: impl std::fmt::Display) -> AgentError {
    AgentError::LLM(format!("local task backend: {error}"))
}
const LOCAL_TASK_OBSERVATION_KEYS: [&str; 7] = [
    "runtime.local_task.state",
    "runtime.local_task.run_id",
    "runtime.local_task.child_birth",
    "runtime.local_task.observed_at",
    "runtime.local_task.reason",
    "runtime.local_task.instance",
    NATIVE_CHILD_PLACEMENT_KEY,
];

fn record_local_task_observation(
    session: &mut Session,
    run_id: &str,
    child_birth: chrono::DateTime<chrono::Utc>,
    state: &str,
) {
    for key in LOCAL_TASK_OBSERVATION_KEYS {
        session.metadata.remove(key);
    }
    session
        .metadata
        .insert("runtime.local_task.state".into(), state.into());
    session
        .metadata
        .insert("runtime.local_task.run_id".into(), run_id.into());
    session.metadata.insert(
        "runtime.local_task.child_birth".into(),
        child_birth.to_rfc3339(),
    );
    session.metadata.insert(
        "runtime.local_task.observed_at".into(),
        chrono::Utc::now().to_rfc3339(),
    );
}

fn copy_local_task_observation(from: &Session, to: &mut Session) {
    for key in LOCAL_TASK_OBSERVATION_KEYS {
        match from.metadata.get(key) {
            Some(value) => {
                to.metadata.insert(key.into(), value.clone());
            }
            None => {
                to.metadata.remove(key);
            }
        }
    }
}

fn record_stop_metadata(session: &mut Session, proof: &ConfirmedTaskStop) {
    record_local_task_observation(session, &proof.run_id, proof.child_birth, "stopped");
    session.metadata.insert(
        "runtime.local_task.instance".into(),
        proof.instance_id.to_string(),
    );
    session
        .metadata
        .insert("runtime.local_task.run_id".into(), proof.run_id.clone());
    if session
        .metadata
        .get(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
        .is_some_and(|v| v == "true")
    {
        session.metadata.insert(
            bamboo_subagent::proto::WORKFLOW_TERMINAL_OBSERVATION_KEY.into(),
            proof.run_id.clone(),
        );
    }
}

fn reconcile_question_handoff(session: &mut Session, previous_request: Option<&str>) {
    let issued_here = session
        .metadata
        .get(bamboo_domain::PARENT_QUESTION_REQUEST_KEY)
        .is_some_and(|request| Some(request.as_str()) != previous_request);
    if issued_here {
        // Preserve this run's handoff even if a fast parent answer already
        // cleared pending_question before the Agent returned.
        session.metadata.insert(
            "runtime.actor_parent_question_handoff".into(),
            "true".into(),
        );
    } else {
        session
            .metadata
            .remove("runtime.actor_parent_question_handoff");
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|error| error.into_inner())
}

impl LocalTaskChildRunner {
    fn retain_shutdown_error(&self, error: String) {
        let mut errors = lock(&self.coordinator_errors);
        if !errors.contains(&error) {
            errors.push(error);
        }
    }

    fn record_preparation_failure(
        &self,
        setup_error: String,
        rollback: Result<(), ActorDirectoryError>,
    ) -> String {
        match rollback {
            Ok(()) => setup_error,
            Err(rollback) => {
                let error = format!("{setup_error}; exact claim rollback unconfirmed: {rollback}");
                // The preparation permit is about to be released and there is
                // no execution record to keep this unresolved claim visible.
                self.retain_shutdown_error(error.clone());
                error
            }
        }
    }

    fn reap_coordinators(&self, handles: &mut Vec<CoordinatorHandle>) {
        handles.retain_mut(|handle| {
            if !handle.is_finished() {
                return true;
            }
            match handle.now_or_never() {
                Some(Err(error)) => self.retain_shutdown_error(error.to_string()),
                Some(Ok(Err(error))) => self.retain_shutdown_error(error),
                Some(Ok(Ok(()))) => (),
                None => return true,
            }
            false
        });
    }

    /// Keep native launches closed once every admitted preparation and
    /// execution has settled and its real finalizer has been joined. A still
    /// running Child keeps its existing lifetime. The Host closes logical
    /// Child admission before probing this runner and drops the hold before
    /// entering terminal shutdown.
    pub fn try_hold_for_update(&self) -> io::Result<Option<NativeChildUpdateHold>> {
        let preparations = match self
            .preparations
            .clone()
            .try_acquire_many_owned(MAX_CHILD_PREPARATIONS)
        {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => return Ok(None),
            Err(TryAcquireError::Closed) => {
                return Err(io::Error::other("local Child preparation is closed"))
            }
        };
        if self.closed.is_cancelled() {
            return Err(io::Error::other("local Child runner is shutting down"));
        }
        if !lock(&self.executions).is_empty() {
            return Ok(None);
        }
        let mut coordinators = lock(&self.coordinators);
        self.reap_coordinators(&mut coordinators);
        if let Some(error) = lock(&self.coordinator_errors).first() {
            return Err(io::Error::other(error.clone()));
        }
        if !coordinators.is_empty() {
            return Ok(None);
        }
        Ok(Some(NativeChildUpdateHold {
            _preparations: preparations,
        }))
    }

    pub fn new(
        config: &Config,
        ceiling: Option<Arc<dyn NativeToolCeilingSource>>,
        permission: Option<Arc<bamboo_tools::permission::PermissionConfig>>,
    ) -> Self {
        Self {
            bindings: Mutex::new(Bindings::default()),
            executions: Mutex::new(HashMap::new()),
            coordinators: Mutex::new(Vec::new()),
            coordinator_errors: Mutex::new(Vec::new()),
            concurrency: Arc::new(Semaphore::new(
                config
                    .subagents()
                    .max_concurrent
                    .unwrap_or(super::actor_adapter::DEFAULT_MAX_CONCURRENT_ACTORS)
                    .max(1),
            )),
            admission: Arc::new(Semaphore::new(
                config
                    .subagents()
                    .max_concurrent
                    .unwrap_or(super::actor_adapter::DEFAULT_MAX_CONCURRENT_ACTORS)
                    .max(1)
                    .saturating_add(MAX_CHILD_PREPARATIONS as usize),
            )),
            root_admissions: config.subagents().max_admitted_per_root.map(|limit| {
                RootChildAdmissions {
                    waits: watch::channel(HashMap::new()).0,
                    limit: (limit.get() as usize).min(Semaphore::MAX_PERMITS),
                    wait: match config.subagents().effective_root_admission_wait_ms() {
                        0 => None,
                        ms => Some(Duration::from_millis(u64::from(ms))),
                    },
                    gates: Mutex::new(HashMap::new()),
                }
            }),
            preparations: Arc::new(Semaphore::new(MAX_CHILD_PREPARATIONS as usize)),
            closed: CancellationToken::new(),
            ceiling,
            permission,
            approval_registry: None,
            approval_reviewer: None,
            paired_routes: None,
            remote_roles: config
                .subagents()
                .remote_placements
                .iter()
                .map(|p| p.role.clone())
                .chain(
                    config
                        .subagents()
                        .schedulable_placements
                        .iter()
                        .map(|p| p.role.clone()),
                )
                .collect(),
        }
    }
    pub(super) fn with_paired_routes(
        mut self,
        routes: Option<Arc<super::paired_routes::PairedRoutes>>,
    ) -> Self {
        self.paired_routes = routes;
        self
    }

    fn is_remote_role(&self, session: &Session) -> bool {
        session.metadata.get("subagent_type").is_some_and(|role| {
            self.remote_roles.contains(role)
                || self
                    .paired_routes
                    .as_ref()
                    .is_some_and(|routes| routes.owns(role))
        })
    }

    pub fn with_approval(
        mut self,
        registry: Option<super::approval_registry::SharedApprovalRegistry>,
        reviewer: Option<Arc<dyn super::actor_adapter::ChildApprovalReviewer>>,
    ) -> Self {
        self.approval_registry = registry;
        self.approval_reviewer = reviewer;
        self
    }
    async fn stop_unstarted(
        &self,
        execution: &Execution,
        session: &mut Session,
        run_id: &str,
    ) -> Result<(), String> {
        {
            let mut state = lock(&execution.launch);
            match *state {
                LaunchState::Queued | LaunchState::Preparing => *state = LaunchState::Stopping,
                LaunchState::Stopped => return Ok(()),
                _ => return Err("local execution launch or stop is already in progress".into()),
            }
        }
        let drained = execution
            .resources
            .close_and_drain()
            .await
            .map_err(|e| e.to_string())?;
        let identity = drained.identity();
        if identity.session_id != session.id
            || identity.run_id != run_id
            || identity.child_birth != session.created_at
        {
            return Err("local resource identity changed during rollback".into());
        }
        let proof = ConfirmedTaskStop {
            session_id: session.id.clone(),
            child_birth: session.created_at,
            run_id: run_id.into(),
            instance_id: identity.owner_id,
        };
        record_stop_metadata(session, &proof);
        *lock(&execution.stop) = Some(proof);
        *lock(&execution.launch) = LaunchState::Stopped;
        Ok(())
    }
    fn execution(&self, session: &Session, run_id: &str) -> Result<Arc<Execution>, String> {
        let execution = lock(&self.executions)
            .get(&session.id)
            .cloned()
            .ok_or("local execution ownership is missing")?;
        if execution.owner.created_at != session.created_at
            || execution.owner.fence.run_id != run_id
        {
            return Err("local execution birth or generation changed".into());
        }
        Ok(execution)
    }
    fn runtime(&self) -> Result<LocalTaskRuntime, String> {
        lock(&self.bindings)
            .runtime
            .clone()
            .ok_or("Host local task runtime is unavailable".into())
    }

    fn is_current_execution(
        &self,
        execution: &Execution,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        !self.closed.is_cancelled()
            && execution.owner.fence.run_id == run_id
            && execution.owner.created_at == child_birth
            && execution.owner.fence.actor_id == session_id
            && !execution.cancel.is_cancelled()
    }

    fn is_live_execution(
        &self,
        execution: &Execution,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        self.is_current_execution(execution, session_id, run_id, child_birth)
            && *lock(&execution.launch) == LaunchState::Running
            && lock(&execution.slot).is_some()
    }
}

#[async_trait]
impl ExternalChildRunner for LocalTaskChildRunner {
    async fn owns_current_native_work(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        let Some(before) = self.native_task_liveness(session_id, run_id, child_birth) else {
            return false;
        };
        let (Some(store), Some(service)) = ({
            let bindings = lock(&self.bindings);
            (bindings.store.clone(), bindings.tickets.clone())
        }) else {
            return false;
        };
        let Ok(Some(child)) = store.load_runtime_control_plane(session_id).await else {
            return false;
        };
        if child.created_at != child_birth {
            return false;
        }
        let Ok(Some(dispatch)) = crate::ticket_runtime::read_dispatch(&child) else {
            return false;
        };
        let Ok((_, parent)) = crate::ticket_runtime::verified_scope_binding_for_service(
            store.as_ref(),
            &service,
            &dispatch.binding.supervisor_session_id,
        )
        .await
        else {
            return false;
        };
        if child.parent_created_at != Some(parent.created_at) || child.root_session_id != parent.id
        {
            return false;
        }
        let Ok((_, snapshot)) = service.published() else {
            return false;
        };
        let Some(intent) = snapshot.intents.get(&dispatch.dispatch_key) else {
            return false;
        };
        let Ok(crate::ticket_runtime::DispatchObservation::Admitted { receipt }) =
            crate::ticket_runtime::query_dispatch(
                store.as_ref(),
                &service,
                &dispatch.dispatch_key,
                &intent.immutable_spec,
            )
            .await
        else {
            return false;
        };
        receipt.session_id == session_id
            && receipt.run_id == run_id
            && self
                .native_task_liveness(session_id, run_id, child_birth)
                .is_some_and(|after| {
                    after.start.instance_id == before.start.instance_id
                        && after.start.entered_at == before.start.entered_at
                })
    }

    fn native_task_start(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> Option<crate::execution::spawn::NativeTaskStart> {
        self.native_task_liveness(session_id, run_id, child_birth)
            .map(|live| live.start)
    }

    fn native_task_startup(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> Option<watch::Receiver<NativeTaskStartup>> {
        let execution = lock(&self.executions).get(session_id)?.clone();
        let launch = lock(&execution.launch);
        if !self.is_current_execution(&execution, session_id, run_id, child_birth)
            || matches!(*launch, LaunchState::Stopping | LaunchState::Stopped)
        {
            return None;
        }
        Some(execution.signals.startup.subscribe())
    }

    fn native_task_liveness(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> Option<crate::execution::spawn::NativeTaskLiveness> {
        if self.closed.is_cancelled() {
            return None;
        }
        let execution = lock(&self.executions).get(session_id)?.clone();
        let entered_at = *execution.signals.entered_at.get()?;
        let renewal_started_at = *lock(&execution.signals.renewal_started_at);
        // Sample first so a renewal confirmed during closure cannot pass a
        // lifecycle check that preceded the sample.
        if !self.is_live_execution(&execution, session_id, run_id, child_birth) {
            return None;
        }
        Some(crate::execution::spawn::NativeTaskLiveness {
            start: crate::execution::spawn::NativeTaskStart {
                session_id: session_id.into(),
                child_birth,
                run_id: run_id.into(),
                instance_id: execution.resources.identity().owner_id,
                entered_at,
            },
            renewal_started_at,
        })
    }

    fn shell_wait_activity_at(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Option<chrono::DateTime<chrono::Utc>> {
        let execution = lock(&self.executions).get(session_id)?.clone();
        let activity = execution.resources.shell_wait_activity_at(now)?;
        self.is_live_execution(&execution, session_id, run_id, child_birth)
            .then_some(activity)
    }

    fn supports_native_ticket_budget(&self) -> bool {
        true
    }

    fn try_hold_native_children_for_update(&self) -> io::Result<Option<NativeChildUpdateHold>> {
        self.try_hold_for_update()
    }

    fn set_local_child_skill_factory(&self, factory: Option<Arc<dyn LocalChildSkillFactory>>) {
        lock(&self.bindings).skills = factory;
    }
    fn set_local_task_runtime(&self, runtime: Option<LocalTaskRuntime>) {
        lock(&self.bindings).runtime = runtime;
    }
    fn set_session_inbox_runtime(&self, inbox: Option<SessionInboxRuntimeBinding>) {
        lock(&self.bindings).inbox = inbox;
    }
    fn set_actor_directory_store(&self, store: Option<Arc<bamboo_storage::SessionStoreV2>>) {
        lock(&self.bindings).store = store;
    }
    fn set_ticket_service(&self, service: Option<Arc<bamboo_tickets::TicketService>>) {
        let mut bindings = lock(&self.bindings);
        // Serialize this check with the successful drain's cache release. A
        // late scope publisher must not reattach a writer to a closed runner.
        if service.is_some() && self.closed.is_cancelled() {
            return;
        }
        bindings.tickets = service;
    }
    fn set_canonical_subagent_tool(&self, tool: Option<Arc<dyn bamboo_agent_core::tools::Tool>>) {
        lock(&self.bindings).subagent = tool;
    }
    fn set_actor_event_observer(
        &self,
        observer: Option<Arc<dyn super::actor_event_stream::ActorEventObserver>>,
    ) {
        lock(&self.bindings).observer = observer;
    }

    async fn should_handle(&self, session: &Session) -> bool {
        self.supports_native_child_startup(session)
    }

    async fn cancel_native_root_wait(&self, child: &Session) {
        let Some(gates) = &self.root_admissions else {
            return;
        };
        let key = root_wait_key(child);
        let mut waits = gates.waits.subscribe();
        // The caller races this wait against acquiring the launch guard, so
        // cancellation cannot follow an old request into a newer generation.
        if let Ok(registered) = waits.wait_for(|active| active.contains_key(&key)).await {
            registered[&key].cancel();
        };
    }

    fn queues_native_root_admission(&self) -> bool {
        self.root_admissions
            .as_ref()
            .is_some_and(|admissions| admissions.wait.is_some())
    }

    fn supports_native_child_startup(&self, session: &Session) -> bool {
        session.kind == SessionKind::Child
            && !session
                .metadata
                .get("external.protocol")
                .is_some_and(|protocol| protocol == "acp_stdio")
            && session
                .metadata
                .get("external.agent_id")
                .is_none_or(|id| id == super::config::LOCAL_ACTOR_AGENT_ID)
            && !self.is_remote_role(session)
    }
    async fn validate_required_child_context_route(&self, session: &Session) -> Result<(), String> {
        // Admission probes use a synthetic Child before its durable birth.
        // Check only its configured route here; execution separately proves
        // the canonical Child, lineage and activation ownership.
        if session
            .metadata
            .get("external.agent_id")
            .is_some_and(|id| id != super::config::LOCAL_ACTOR_AGENT_ID)
            || self.is_remote_role(session)
            || self.ceiling.is_none()
        {
            return Err(
                "required_child_context_unsupported: local native ceiling unavailable".into(),
            );
        }
        self.runtime()?;
        let bindings = lock(&self.bindings);
        if bindings.store.is_none() || bindings.inbox.is_none() {
            return Err("canonical local Child storage is unavailable".into());
        }
        Ok(())
    }

    async fn prepare_child_execution(
        &self,
        session: &Session,
        run_id: &str,
        cancel: CancellationToken,
    ) -> Result<Option<Arc<dyn RuntimeSessionPersistence>>, String> {
        self.try_prepare_child_execution(session, run_id, cancel)
            .await
            .map_err(|error| error.to_string())
    }

    async fn try_prepare_child_execution(
        &self,
        session: &Session,
        run_id: &str,
        cancel: CancellationToken,
    ) -> Result<Option<Arc<dyn RuntimeSessionPersistence>>, ChildPreparationError> {
        self.prepare_child_startup(session, run_id, cancel, &mut ChildStartupWait::default())
            .await
    }

    async fn prepare_child_startup(
        &self,
        session: &Session,
        run_id: &str,
        cancel: CancellationToken,
        wait: &mut ChildStartupWait<'_>,
    ) -> Result<Option<Arc<dyn RuntimeSessionPersistence>>, ChildPreparationError> {
        let _preparation = self
            .preparations
            .clone()
            .try_acquire_owned()
            .map_err(|_| "local Child preparation capacity exhausted")?;
        // The Host can bind a formerly native role between selection and
        // preparation. First binding holds all preparation permits.
        if self.is_remote_role(session) {
            return Err("Child role requires remote placement".into());
        }
        if self.closed.is_cancelled() {
            return Err("local task backend is shutting down".into());
        }
        // Do not hold a Host slot while queued for a Root. The durable
        // lineage and Actor budget are still checked after both permits.
        let root_admission = match &self.root_admissions {
            Some(gates) => Some(gates.acquire_for_child(session, &cancel).await?),
            None => None,
        };
        // Keep scheduler backpressure: an accepted setup waits for bounded
        // capacity instead of detaching an unbounded pending coordinator.
        let host_admission = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("local Child cancelled before admission".into()),
            permit = self.admission.clone().acquire_owned() => permit.map_err(|_| "local task backend is shutting down")?,
        };
        let runtime = self.runtime()?;
        let (store, inbox) = {
            let bindings = lock(&self.bindings);
            (
                bindings
                    .store
                    .clone()
                    .ok_or("canonical local Actor store unavailable")?,
                bindings
                    .inbox
                    .clone()
                    .ok_or("canonical local Inbox unavailable")?,
            )
        };
        if !inbox.router.owns_run(&session.id, run_id).await {
            return Err("local Child activation is not owned by this Host run".into());
        }
        if lock(&self.executions).contains_key(&session.id) {
            return Err("previous local execution has not been finalized".into());
        }
        // A completing descendant can still own a Root/Host slot until its
        // callback returns. Never wait for those permits under the resume lock.
        wait.enter(&cancel, &self.closed).await?;
        let durable = store
            .load_session(&session.id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("canonical Child is missing")?;
        if durable.created_at != session.created_at
            || durable.parent_created_at != session.parent_created_at
            || durable.parent_session_id != session.parent_session_id
            || durable.root_session_id != session.root_session_id
            || durable.project_id_meta() != session.project_id_meta()
        {
            return Err("canonical Child birth or lineage changed".into());
        }
        wait.observe(&durable);
        if durable
            .metadata
            .get("runtime.local_task.state")
            .is_some_and(|state| state != "stopped")
        {
            return Err("previous local task has no confirmed stop; recovery is blocked".into());
        }
        let admission = ChildAdmission {
            _root: root_admission,
            _host: host_admission,
        };
        store
            .ensure_actor(&session.id)
            .await
            .map_err(|e| e.to_string())?;
        store
            .bind_control_plane(
                &session.id,
                bamboo_domain::ActorControlPlaneBinding {
                    policy_revision: self.permission.as_ref().map(|p| p.policy_revision()),
                    placement_intent: Some(bamboo_domain::ActorPlacementIntent::Local),
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        let locked = inbox
            .parent_question_lock
            .as_ref()
            .ok_or("canonical local write coordinator unavailable")?;
        let now = chrono::Utc::now();
        let claimed = store
            .claim_activation(&ActorActivationClaim {
                actor_id: session.id.clone(),
                run_id: run_id.into(),
                lease_owner: format!("host-task-{}", uuid::Uuid::new_v4()),
                lease_expires_at: now + chrono::Duration::seconds(60),
                inbox_generation: session
                    .session_inbox_admission()
                    .map_or(0, |state| state.last_admitted_sequence),
                placement_ref: None,
                now,
            })
            .await
            .map_err(|error| match error {
                ActorDirectoryError::RootChildAdmissionLimit => {
                    ChildPreparationError::RootAdmissionLimit
                }
                ActorDirectoryError::RootChildActivationBudget => {
                    ChildPreparationError::RootActivationBudget
                }
                other => other.to_string().into(),
            })?;
        let setup = async {
            let owner = ChildActorRuntimeWrite::from_session(claimed.fence(), session)
                .map_err(|e| e.to_string())?;
            let cache = runtime.sessions_cache.clone();
            let persistence: Arc<dyn RuntimeSessionPersistence> = Arc::new(
                locked
                    .bind_child_actor_writer(
                        owner.clone(),
                        store.clone(),
                        Arc::new(move |saved| {
                            cache.insert(
                                saved.id.clone(),
                                Arc::new(crate::SessionSnapshot::new(saved.clone())),
                            );
                        }),
                    )
                    .map_err(|e| e.to_string())?,
            );
            store
                .start_activation(&owner.fence, now)
                .await
                .map_err(|e| e.to_string())?;
            Ok::<_, String>((owner, persistence))
        }
        .await;
        let (owner, persistence) = match setup {
            Ok(bound) => bound,
            Err(error) => {
                let rollback = store
                    .finish_activation_observed(
                        &claimed.fence(),
                        chrono::Utc::now(),
                        ActorActivationFinish::Failed,
                    )
                    .await
                    .map(drop);
                return Err(self.record_preparation_failure(error, rollback).into());
            }
        };
        let signals = Arc::new(LiveTaskSignals::default());
        let heartbeat_stop = CancellationToken::new();
        let heartbeat = {
            let store = store.clone();
            let fence = owner.fence.clone();
            let done = heartbeat_stop.clone();
            let cancel = cancel.clone();
            let signals = signals.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(5));
                interval.tick().await;
                loop {
                    tokio::select! { _ = done.cancelled() => break, _ = interval.tick() => {} }
                    match signals
                        .observe_renewal(|now| {
                            store.renew_activation(&fence, now, now + chrono::Duration::seconds(60))
                        })
                        .await
                    {
                        Ok(_) => {}
                        // Transient storage failures only delay one heartbeat;
                        // the next tick retries before the lease can expire.
                        Err(error @ ActorDirectoryError::Storage(_)) => {
                            tracing::warn!(actor_id = %fence.actor_id, run_id = %fence.run_id,
                                %error, "local task heartbeat hit transient storage failure; retrying next tick");
                        }
                        Err(_) => {
                            cancel.cancel();
                            break;
                        }
                    }
                }
            })
        };
        let execution = Arc::new(Execution {
            owner,
            persistence: persistence.clone(),
            cancel,
            signals,
            resources: bamboo_tools::LocalTaskResources::new(
                &session.id,
                run_id,
                session.created_at,
            ),
            task: tokio::sync::Mutex::new(None),
            stop: Mutex::new(None),
            finalized: AtomicBool::new(false),
            launch: Mutex::new(LaunchState::Queued),
            admission: Mutex::new(Some(admission)),
            slot: Mutex::new(None),
            launch_handoff: tokio::sync::watch::channel(false).0,
            heartbeat_stop,
            heartbeat: tokio::sync::Mutex::new(Some(heartbeat)),
        });
        lock(&self.executions).insert(session.id.clone(), execution);
        Ok(Some(persistence))
    }

    async fn execute_external_child(
        &self,
        session: &mut Session,
        job: &SpawnJob,
        event_tx: mpsc::Sender<AgentEvent>,
        cancel_token: CancellationToken,
    ) -> crate::runtime::runner::Result<()> {
        let runtime = self.runtime().map_err(failure)?;
        let (binding, tickets) = {
            let b = lock(&self.bindings);
            (
                b.inbox
                    .clone()
                    .ok_or_else(|| failure("Inbox unavailable"))?,
                b.tickets.clone(),
            )
        };
        let run_id = binding
            .router
            .current_run_id(&session.id)
            .await
            .ok_or_else(|| failure("activation missing"))?;
        let execution = self.execution(session, &run_id).map_err(failure)?;
        {
            let mut state = lock(&execution.launch);
            if *state != LaunchState::Queued {
                return Err(failure("duplicate or closed local task launch"));
            }
            *state = LaunchState::Preparing;
        }
        let result = async {
        let slot = tokio::select! { biased; _ = cancel_token.cancelled() => return Err(AgentError::Cancelled), slot = self.concurrency.clone().acquire_owned() => slot.map_err(failure)? };
        *lock(&execution.slot) = Some(slot);
        execution.signals.startup.send_replace(NativeTaskStartup::Preparing);
        crate::session_app::child_session::named_profile::validate_named_profile(session)
            .map_err(failure)?;
        if let (Some(policy), Some(workspace)) = (&self.permission, &session.workspace) {
            policy.register_session_workspace(session.id.clone(), workspace);
        }
        let strict = skill_host::strict_child(session)?;
        let names = if strict { match &self.ceiling {
            Some(source) => Some(source.observe(session).await.map_err(failure)?),
            None => return Err(failure("strict native tool ceiling unavailable")),
        }} else { None };
        let mut ticket_plan = None;
        if session.metadata.contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY) {
            let service = tickets.clone().ok_or_else(||failure("Ticket authority unavailable"))?;
            crate::ticket_runtime::admit_ticket_run(&service, &binding, session, &run_id).await.map_err(failure)?;
            let assignment = session.metadata[crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY].clone();
            let plan = Arc::new(crate::ticket_worker_plan::TicketWorkerPlan::from_runtime_receipt(service, &assignment).map_err(failure)?);
            session.agent_runtime_state.get_or_insert_with(Default::default).run_id = run_id.clone();
            plan.bind_session(session).map_err(failure)?;
            ticket_plan = Some(plan);
        }
        let mut tools: Arc<dyn ToolExecutor> = runtime.tools.clone();
        let store = lock(&self.bindings).store.clone().ok_or_else(||failure("local store unavailable"))?;
        let observer = store.supervisor_observer_activation(session).await.map_err(failure)?;
        let factory = if strict || observer { None } else { lock(&self.bindings).skills.clone() };
        let mut child_skill_host = None;
        let mut child_skill_authority = None;
        if let Some(factory) = factory {
            let authority = LocalChildSkillAuthority::bind(store.clone(), &execution);
            let binding = factory.bind(authority.clone(), session, tools).await?;
            child_skill_authority = Some(authority);
            tools = binding.tools;
            child_skill_host = Some(binding.host);
        }
        let names = names.unwrap_or_else(||tools.list_tools().into_iter().map(|s|s.function.name).collect());
        let local_tools = tool_policy::LocalChildTools::new(tools, names.clone(), session, store.clone(), execution.owner.clone(), job.disabled_tools.as_deref())?.with_canonical_subagent(lock(&self.bindings).subagent.clone());
        tools = Arc::new(if observer { local_tools.restrict_to_observer() } else { local_tools });
        if session.metadata.contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY) {
            tools = Arc::new(crate::ticket_worker_plan::files::LocalFileExecutor::new(
                tools, tickets.clone().ok_or_else(||failure("Ticket authority unavailable"))?, session.clone(), run_id.clone(), &names
            ).map_err(failure)?);
        }
        if let Some(authority) = child_skill_authority { authority.finalize_tools(tools.as_ref()); }
        let (local_event_tx, local_event_rx) = mpsc::channel(256);
        let mut request = ExecuteRequestBuilder::new("", local_event_tx.clone(), cancel_token.clone())
            .tools(tools)
            .model(job.model.clone());
        if strict || observer { request = request.selected_skill_ids(Vec::new()); }
        else {
            if let Some(ids) = session.metadata.get("selected_skill_ids").and_then(|raw|bamboo_skills::selection::parse_selected_skill_ids_metadata(raw)) { request = request.selected_skill_ids(ids); }
            if let Some(mode) = session.metadata.get("skill_mode").or_else(||session.metadata.get("mode")).map(|v|v.trim()).filter(|v|!v.is_empty()) { request = request.selected_skill_mode(mode); }
        }
        if let Some(data_dir) = runtime.app_data_dir.clone() {
            request = request.app_data_dir(data_dir);
        }
        if let Some(disabled) = &job.disabled_tools {
            request = request.disabled_tools(disabled.iter().cloned().collect());
        }
        if observer {
            request = request.run_budget(bamboo_config::RunBudgetConfig {
                max_rounds: Some(6),
                max_tool_calls: Some(8),
                ..Default::default()
            });
        }
        if let Some(reference) = crate::session_app::provider_model::session_effective_model_ref(session) {
            if let Some(router) = &runtime.provider_router {
                request = request.model(reference.model.clone())
                    .provider_override(router.route(&reference).map_err(failure)?)
                    .provider_name(reference.provider.clone());
                if let Some(kind) = router.provider_type_for(&reference) {
                    request = request.provider_type(kind);
                }
            }
        }
        if let Some(effort) = session.reasoning_effort {
            request = request.reasoning_effort(effort);
        }
        if let Some(plan) = ticket_plan {
            // Admission above binds this exact canonical Child/Run/dispatch.
            // Carry its Host ceiling into the request even if queued execution
            // observes a later relaxation of the global configuration.
            if let Some(cap) = crate::ticket_runtime::read_dispatch(session).map_err(failure)?.and_then(|binding| binding.max_rounds) {
                if cap == 0 { return Err(failure("zero Host round ceiling")); }
                request = request.run_budget(bamboo_config::RunBudgetConfig { max_rounds: Some(cap), ..Default::default() });
            }
            request = request.ticket_worker_plan(plan);
        }
        if let Some(budget) = crate::ticket_token_budget::NativeWorkTokenBudget::capture(
            tickets.clone(), store.clone(), session
        ).await.map_err(failure)? {
            request = request.ticket_token_budget(budget);
        }
        let mut owned_session = session.clone();
        // The question fact survives its answer for replay/deduplication. The
        // handoff is only for the run that issued that fact, not every later
        // run that happens to retain it in canonical history.
        let parent_question_at_start = owned_session.metadata.get(bamboo_domain::PARENT_QUESTION_REQUEST_KEY).cloned();
        owned_session.metadata.remove("runtime.actor_parent_question_handoff");
        owned_session.metadata.remove(bamboo_subagent::proto::WORKFLOW_TERMINAL_OBSERVATION_KEY);
        owned_session.metadata.remove(bamboo_subagent::proto::WORKFLOW_USAGE_OBSERVATION_KEY);
        record_local_task_observation(&mut owned_session, &run_id, execution.owner.created_at, "running");
        store
            .stamp_native_child_placement(&mut owned_session, &execution.owner)
            .map_err(failure)?;
        execution
            .persistence
            .checkpoint_runtime_session(&mut owned_session)
            .await
            .map_err(failure)?;
        let mut agent = runtime
            .agent
            .with_execution_persistence(execution.persistence.clone());
        if strict {
            agent = agent.with_skill_execution_host(skill_host::StrictChildSkills::bind(store, &execution));
        } else if let Some(host) = child_skill_host {
            agent = agent.with_skill_execution_host(host);
        }
        let resources = execution.resources.clone();
        let task_cancel = cancel_token.clone();
        let mut handle = execution.task.lock().await;
        {
            let mut state = lock(&execution.launch);
            if *state != LaunchState::Preparing { return Err(failure("local launch gate is closed")); }
            if cancel_token.is_cancelled() || self.closed.is_cancelled() { return Err(AgentError::Cancelled); }
            *state = LaunchState::Running;
        }
        let approval_proxy: Option<Arc<dyn bamboo_tools::ApprovalProxy>> = match (&self.permission, &self.approval_reviewer) {
            (Some(policy), Some(reviewer)) => Some(Arc::new(approval::LocalApprovalProxy::new(approval::LocalApprovalContext {
                store: lock(&self.bindings).store.clone().expect("prepared store"), owner: execution.owner.clone(), router: binding.router.clone(), cancel: cancel_token.clone(), policy: policy.clone(), reviewer: reviewer.clone(), registry: self.approval_registry.clone(),
            }))),
            _ => None,
        };
        let (event_store, event_observer) = { let bindings=lock(&self.bindings); (bindings.store.clone().expect("prepared store"), bindings.observer.clone()) };
        let event_owner = execution.owner.clone();
        let event_cancel = cancel_token.clone();
        let signals = execution.signals.clone();
        // Tokio task locals do not cross the native backend's spawn boundary.
        let commands = bamboo_tools::tools::exec_command::ExecCommandScope::current();
        let execution_task = async move {
            let forward = tokio::spawn(events::forward(event_store, event_owner, event_observer, local_event_rx, event_tx, event_cancel));
            let result = std::panic::AssertUnwindSafe(
                resources.scope(bamboo_tools::with_approval_proxy(approval_proxy, async {
                    if let Some(audit) = bamboo_domain::PermissionAuditSnapshot::from_metadata(&owned_session.metadata) {
                        local_event_tx.send(AgentEvent::PermissionPostureActivated { session_id: owned_session.id.clone(), policy_revision: audit.policy_revision, requested_mode: audit.resolution.requested.as_str().to_owned(), effective_mode: audit.resolution.effective.as_str().to_owned(), executor_mapping: audit.executor_mapping }).await.map_err(failure)?;
                    }
                    drop(local_event_tx);
                    // This owned execution has now taken over the admitted
                    // resume. Mirror the normal Root execution seam: retained
                    // answer/retry handoff markers are not future pending work.
                    // Do not consume them while queued or during preparation.
                    crate::session_app::execute::consume_pending_clarification_resume(&mut owned_session);
                    // This physical Task has reached Agent execution with its
                    // native slot and exact owner. Preparation/Actor start is
                    // earlier and cannot set this once-only, non-persisted fact.
                    let _ = signals.entered_at.set(chrono::Utc::now());
                    signals.startup.send_replace(NativeTaskStartup::Started);
                    agent.execute(&mut owned_session, request.build()).await
                })),
            )
            .catch_unwind()
            .await;
            // This is a private execution token. Finalization cancels remaining
            // safe auxiliary requests even when the main loop returned normally.
            task_cancel.cancel();
            if result.is_err() { resources.record_unconfirmed("Agent task panicked; physical effects remain unconfirmed"); }
            let mut drained = resources.close_and_drain().await;
            let mut result = match result {
                Ok(result) => result,
                Err(_) => {
                    // The loop itself may have unwound a Tokio filesystem or
                    // custom-tool future outside registered builtin resources.
                    // Joining the task proves exit, not those physical effects.
                    drained = Err(std::io::Error::other("Agent task panicked; physical effects remain unconfirmed"));
                    Err(failure("Agent task panicked"))
                },
            };
            match forward.await {
                Ok(Ok(())) => {},
                Ok(Err(error)) => result = Err(failure(format!("local event publication failed: {error}"))),
                Err(error) => { drained = Err(std::io::Error::other(format!("local event owner panicked: {error}"))); result = Err(failure(error)); },
            }
            reconcile_question_handoff(&mut owned_session, parent_question_at_start.as_deref());
            ExecutionOutput {
                session: owned_session,
                result,
                resources: drained,
            }
        };
        let task = tokio::spawn(async move {
            match commands {
                Some(commands) => commands.scope(Box::pin(execution_task)).await,
                None => execution_task.await,
            }
        });
        *handle = Some(task);
        let joined = handle.as_mut().expect("owned task").await;
        handle.take();
        let mut output = joined.map_err(|error| failure(format!("Agent task join failed: {error}")))?;
        *session = output.session;
        let drained = output
            .resources
            .map_err(|error| failure(format!("resource stop unconfirmed: {error}")))?;
        let identity = drained.identity();
        if identity.session_id != session.id
            || identity.run_id != run_id
            || identity.child_birth != session.created_at
        {
            return Err(failure("resource owner changed"));
        }
        let proof = ConfirmedTaskStop {
            session_id: session.id.clone(),
            child_birth: session.created_at,
            run_id: run_id.clone(),
            instance_id: identity.owner_id,
        };
        record_stop_metadata(session, &proof);
        // A Host-limited Ticket which exhausted its rounds did not complete
        // its contract. Preserve the real stop proof, then use the existing
        // failure delivery path instead of attempting a success Submission
        // from a summary turn which may contain only more tool calls.
        if output.result.is_ok()
            && session.metadata.get("runtime.completion_reason").map(String::as_str)
                == Some("max_rounds_reached")
            && crate::ticket_runtime::read_dispatch(session).map_err(failure)?
                .is_some_and(|dispatch| dispatch.max_rounds.is_some())
        {
            output.result = Err(AgentError::Budget("Ticket run round budget exhausted".into()));
        }
        if session.metadata.get(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY).is_some_and(|v|v == "true") {
            if let Some(runtime) = session.agent_runtime_state.as_ref().filter(|runtime|runtime.run_id == run_id) {
                let usage = bamboo_subagent::proto::WorkflowAgentUsage { kind: bamboo_subagent::proto::WorkflowAgentUsage::TYPE.into(), activation_run_id: run_id.clone(), child_session_id: session.id.clone(), child_created_at: session.created_at, prompt_tokens: runtime.round.total_prompt_tokens, completion_tokens: runtime.round.total_completion_tokens };
                session.metadata.insert(bamboo_subagent::proto::WORKFLOW_USAGE_OBSERVATION_KEY.into(), serde_json::to_string(&usage).map_err(failure)?);
            }
        }
        *lock(&execution.stop) = Some(proof.clone());
        *lock(&execution.launch) = LaunchState::Stopped;
        let stopped_tickets = lock(&self.bindings).tickets.clone();
        if let Some(tickets) = stopped_tickets {
            if session
                .metadata
                .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            {
                crate::ticket_runtime::checkpoint_owned_task_stop(
                    &tickets,
                    &binding,
                    session,
                    &run_id,
                    &proof,
                    output.result.is_ok(),
                )
                .await
                .map_err(failure)?;
            }
        }
        output.result
        }.await;
        // No-work stop is proved by permanently closing the launch gate and
        // draining the resource domain, never by inventing a PID or a task join.
        let result = async {
            let unstarted = *lock(&execution.launch) == LaunchState::Preparing;
            if unstarted {
                self.stop_unstarted(&execution, session, &run_id)
                    .await
                    .map_err(failure)?;
            }
            if unstarted
                && crate::ticket_runtime::read_dispatch(session)
                    .ok()
                    .flatten()
                    .is_some_and(|d| d.receipt.is_some())
            {
                let proof = lock(&execution.stop)
                    .clone()
                    .ok_or_else(|| failure("local stop proof missing"))?;
                if let Some(tickets) = tickets {
                    crate::ticket_runtime::checkpoint_owned_task_stop(
                        &tickets, &binding, session, &run_id, &proof, false,
                    )
                    .await
                    .map_err(failure)?;
                }
            }
            result
        }
        .await;
        match result {
            Err(error) if lock(&execution.stop).is_none() => {
                match execution.persist_stop_unconfirmed().await {
                    Ok(observed) => {
                        copy_local_task_observation(&observed, session);
                        Err(error)
                    }
                    Err(checkpoint) => Err(failure(format!(
                        "{error}; unconfirmed-stop observation was not durably confirmed: {checkpoint}"
                    ))),
                }
            }
            result => result,
        }
    }

    async fn abandon_child_execution(&self, session: &Session, run_id: &str) -> Result<(), String> {
        let execution = self.execution(session, run_id)?;
        execution.cancel.cancel();
        execution.launch_handoff.send_replace(true);
        let mut stopped = session.clone();
        if let Err(error) = self.stop_unstarted(&execution, &mut stopped, run_id).await {
            return match execution.persist_stop_unconfirmed().await {
                Ok(_) => Err(error),
                Err(checkpoint) => Err(format!(
                    "{error}; unconfirmed-stop observation was not durably confirmed: {checkpoint}"
                )),
            };
        }
        stopped.set_last_run_status("error");
        stopped.set_last_run_error("initial local Child checkpoint failed");
        stopped.synchronize_terminal_runtime_status();
        execution
            .persistence
            .checkpoint_runtime_session(&mut stopped)
            .await
            .map_err(|e| e.to_string())?;
        self.finish_child_execution(&stopped, run_id, true).await
    }

    fn quarantine_child_execution(&self, session: &Session, run_id: &str) {
        if let Ok(execution) = self.execution(session, run_id) {
            execution.cancel.cancel();
            let mut state = lock(&execution.launch);
            if matches!(*state, LaunchState::Queued | LaunchState::Preparing) {
                *state = LaunchState::Stopping;
            }
            execution.launch_handoff.send_replace(true);
        }
    }

    fn track_child_task(
        &self,
        session_id: &str,
        run_id: &str,
        handle: tokio::task::JoinHandle<()>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let execution = lock(&self.executions).get(session_id).cloned();
        if let Some(execution) = execution.filter(|e| e.owner.fence.run_id == run_id) {
            // Admission remains occupied through the SDK publication tail.
            // The retained supervisor owns and joins the actual coordinator;
            // completed permits are returned without waiting for a later spawn.
            let permit = lock(&execution.admission).take();
            let retained_execution = execution.clone();
            let supervisor = tokio::spawn(async move {
                let mut result = handle.await.map_err(|error| error.to_string());
                if !retained_execution.finalized.load(Ordering::Acquire) {
                    // A coordinator exiting does not make an unconfirmed or
                    // unpublished execution eligible for replacement.
                    if let Some(permit) = permit {
                        *lock(&retained_execution.admission) = Some(permit);
                    }
                    if lock(&retained_execution.stop).is_none() {
                        retained_execution.cancel.cancel();
                        // The coordinator may have unwound while its separate
                        // Agent task still owned a canonical writer. Cancellation
                        // alone does not stop those writes: join that task and
                        // all registered resources before recording the final
                        // unknown observation. This recovery does not mint a
                        // normal execution/publication stop receipt.
                        let mut orphaned_task = retained_execution.task.lock().await;
                        if let Some(task) = orphaned_task.take() {
                            if let Err(error) = task.await {
                                retained_execution.resources.record_unconfirmed(format!(
                                    "orphaned Agent task join failed: {error}"
                                ));
                            }
                        }
                        drop(orphaned_task);
                        let _ = retained_execution.resources.close_and_drain().await;
                        if let Err(error) = retained_execution.persist_stop_unconfirmed().await {
                            result = Err(format!(
                                "{}unconfirmed-stop observation was not durably confirmed: {error}",
                                result
                                    .err()
                                    .map(|error| format!("{error}; "))
                                    .unwrap_or_default()
                            ));
                        }
                    }
                }
                result
            });
            let mut handles = lock(&self.coordinators);
            self.reap_coordinators(&mut handles);
            handles.push(supervisor);
            execution.launch_handoff.send_replace(true);
            None
        } else {
            Some(handle)
        }
    }

    async fn prepare_durable_child_delivery(
        &self,
        session: &Session,
        run_id: &str,
    ) -> Result<bool, String> {
        if !self.should_handle(session).await {
            return Ok(false);
        }
        let execution = self.execution(session, run_id)?;
        if lock(&execution.stop).is_none() {
            return Err("local execution stop is unconfirmed; terminal publication blocked".into());
        }
        Ok(true)
    }
    async fn commit_durable_child_delivery(
        &self,
        session: &Session,
        run_id: &str,
    ) -> Result<(), String> {
        if !self.should_handle(session).await {
            return Ok(());
        }
        let execution = self.execution(session, run_id)?;
        if lock(&execution.stop).is_none() {
            return Err("local task stop receipt missing".into());
        }
        let mut final_session = session.clone();
        crate::execution::ChildCompletionSource::publish_after_durable_delivery(
            &mut final_session,
            run_id,
        )?;
        execution
            .persistence
            .checkpoint_runtime_session(&mut final_session)
            .await
            .map_err(|e| e.to_string())?;
        let store = lock(&self.bindings)
            .store
            .clone()
            .ok_or("local store unavailable")?;
        let readback = store
            .load_session(&session.id)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("Child missing after terminal checkpoint")?;
        if readback.created_at != session.created_at
            || readback
                .metadata
                .get("runtime.local_task.state")
                .map(String::as_str)
                != Some("stopped")
            || readback.metadata.get("runtime.local_task.instance")
                != final_session.metadata.get("runtime.local_task.instance")
            || readback.metadata.get("runtime.local_task.run_id") != Some(&run_id.to_string())
            || crate::execution::ChildCompletionSource::from_committed_session(&readback)
                != crate::execution::ChildCompletionSource::from_committed_session(&final_session)
        {
            return Err("local terminal checkpoint readback differs".into());
        }
        let tickets = lock(&self.bindings).tickets.clone();
        if let Some(tickets) = tickets.filter(|_| {
            crate::ticket_runtime::read_dispatch(&readback)
                .ok()
                .flatten()
                .is_some_and(|d| d.receipt.is_some())
        }) {
            crate::ticket_runtime::checkpoint_ticket_result(
                &tickets,
                store.as_ref(),
                &readback,
                run_id,
            )
            .await
            .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
    async fn finish_child_execution(
        &self,
        session: &Session,
        run_id: &str,
        history_committed: bool,
    ) -> Result<(), String> {
        let execution = self.execution(session, run_id)?;
        // SDK registers the real coordinator immediately after spawning it.
        // Keep this record visible until its handle has another strong owner.
        execution.wait_for_handoff().await;
        if !history_committed || lock(&execution.stop).is_none() {
            return Err("local Child finalization remains unconfirmed".into());
        }
        execution.heartbeat_stop.cancel();
        if let Some(handle) = execution.heartbeat.lock().await.take() {
            handle.await.map_err(|e| e.to_string())?;
        }
        let store = lock(&self.bindings)
            .store
            .clone()
            .ok_or("local store unavailable")?;
        let outcome = match session.last_run_status().as_deref() {
            Some("completed" | "suspended") => ActorActivationFinish::Succeeded,
            Some("cancelled") => ActorActivationFinish::Cancelled,
            _ => ActorActivationFinish::Failed,
        };
        store
            .finish_activation(&execution.owner.fence, chrono::Utc::now(), outcome)
            .await
            .map_err(|e| e.to_string())?;
        lock(&execution.slot).take();
        lock(&self.executions).remove(&session.id);
        execution.finalized.store(true, Ordering::Release);
        Ok(())
    }
    async fn shutdown(&self) -> Result<(), String> {
        self.closed.cancel();
        self.admission.close();
        // Preparations take a permit before observing closed. Holding all of
        // them here closes the snapshot race with an already admitted claim
        // and serializes shutdown callers through all joins and cache release.
        let _preparations = self
            .preparations
            .acquire_many(MAX_CHILD_PREPARATIONS)
            .await
            .map_err(|e| e.to_string())?;
        let executions: Vec<_> = lock(&self.executions).values().cloned().collect();
        for execution in &executions {
            execution.cancel.cancel();
        }
        for execution in &executions {
            execution.wait_for_handoff().await;
        }
        loop {
            let next = lock(&self.coordinators).pop();
            let Some(coordinator) = next else { break };
            let mut retained = RetainedCoordinatorJoin {
                queue: &self.coordinators,
                handle: Some(coordinator),
            };
            let result = retained
                .handle
                .as_mut()
                .expect("retained coordinator")
                .await;
            retained.handle.take();
            // Record each observed error before the next await, so cancelling
            // this caller cannot discard a completed coordinator's failure.
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => self.retain_shutdown_error(error),
                Err(error) => self.retain_shutdown_error(error.to_string()),
            }
        }
        for execution in executions {
            execution.wait_for_handoff().await;
            execution.heartbeat_stop.cancel();
            if let Some(heartbeat) = execution.heartbeat.lock().await.take() {
                if let Err(error) = heartbeat.await {
                    self.retain_shutdown_error(error.to_string());
                }
            }
            if let Some(task) = execution.task.lock().await.take() {
                if let Err(error) = task.await {
                    self.retain_shutdown_error(error.to_string());
                }
            }
            if let Err(error) = execution.resources.close_and_drain().await {
                self.retain_shutdown_error(error.to_string());
            }
            if lock(&execution.stop).is_none() {
                self.retain_shutdown_error(format!(
                    "{} local stop remains unconfirmed",
                    execution.owner.fence.actor_id
                ));
            }
        }
        // A setup accepted before shutdown may harvest an older coordinator
        // while handing off. Read this queue only after all handoffs/joins, so
        // its retained error cannot be lost between the two snapshots.
        // A consumed failed join cannot be re-confirmed by a later empty
        // queue. Keep observed drain failures on this closed runtime, including
        // across cancellation; repeated shutdown is not permission to forget.
        let errors = lock(&self.coordinator_errors).clone();
        if errors.is_empty() {
            // Only a confirmed physical drain, including publication-tail
            // joins, can relinquish this cached canonical writer. Unknown stop
            // or a failed drain keeps the original service and its real lock.
            let retired_ticket_service = lock(&self.bindings).tickets.take();
            drop(retired_ticket_service);
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

mod approval;
mod events;
mod skill_host;
mod tool_policy;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod question_handoff_tests {
    use super::*;

    #[test]
    fn answered_question_fact_does_not_suspend_successor_run() {
        let mut session = Session::new("child", "model");
        session.metadata.insert(
            bamboo_domain::PARENT_QUESTION_REQUEST_KEY.into(),
            "durable-question".into(),
        );
        session.metadata.insert(
            "runtime.actor_parent_question_handoff".into(),
            "true".into(),
        );
        reconcile_question_handoff(&mut session, Some("durable-question"));
        assert!(!session
            .metadata
            .contains_key("runtime.actor_parent_question_handoff"));
    }

    #[test]
    fn newly_issued_question_keeps_handoff_after_fast_answer() {
        let mut session = Session::new("child", "model");
        session.metadata.insert(
            bamboo_domain::PARENT_QUESTION_REQUEST_KEY.into(),
            "durable-question".into(),
        );
        assert!(session.pending_question.is_none());
        reconcile_question_handoff(&mut session, None);
        assert_eq!(
            session
                .metadata
                .get("runtime.actor_parent_question_handoff")
                .map(String::as_str),
            Some("true")
        );
    }
}
