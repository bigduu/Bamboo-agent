//! Sub-session spawn scheduler.
//!
//! Provides a background queue for spawning child sessions. Spawn is async
//! (tool returns immediately), but the UI can observe child progress via
//! events forwarded to the parent session stream.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use futures::future::BoxFuture;
#[cfg(test)]
use tokio::sync::mpsc;
use tokio::sync::{broadcast, oneshot, Mutex, OwnedMutexGuard, RwLock};
use tokio_util::sync::CancellationToken;

use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::ToolExecutor;
use bamboo_agent_core::{AgentEvent, Session};
use bamboo_domain::{AdmissionCommit, AdmissionGate, RuntimeSessionPersistence, SessionInboxPort};
use bamboo_llm::ProviderModelRouter;

use crate::runtime::Agent;

use super::agent_spawn::SessionExecutionReservation;
use super::child_completion::{ChildCompletion, ChildCompletionHandler, ChildCompletionSource};
use super::runner_state::AgentRunner;

/// A process-local Host admission check, evaluated at the synchronous queue
/// commit after capacity waits. It must not block or perform I/O and cannot
/// reconstruct authority from a persisted job.
pub type QueueAdmissionCheck = dyn Fn() -> Result<(), String> + Send + Sync;

mod queue;
use queue::{spawn_queue, QueuePermit, SpawnQueue};
mod startup;
#[cfg(test)]
mod watchdog_tests;
pub(crate) use startup::{notify_child_startup_blocked, ChildStartup};

/// One in-memory queue slot, not an execution grant. Dropping it releases
/// capacity without publishing a job or Start. The original cancellation gate
/// stays bound to the reservation and cannot be replaced before commit.
pub struct QueueCapacityReservation<'a> {
    scheduler: &'a SpawnScheduler,
    gate: Option<&'a AdmissionGate>,
    permit: QueuePermit<'a>,
    startup: Option<ChildStartup>,
}

impl QueueCapacityReservation<'_> {
    /// Observe an accepted ordinary native Child's exact launch generation.
    pub fn with_child_startup(mut self, child: &Session) -> Self {
        if self.scheduler.supports_native_child_startup(child) {
            self.startup = ChildStartup::new(child);
        }
        self
    }

    /// A terminal original gate needs no additional Host I/O. Commit repeats
    /// this arbitration atomically, including when preflight returned an error.
    pub fn terminal_state(&self) -> Option<AdmissionCommit<()>> {
        self.gate.and_then(|gate| {
            if gate.is_committed() {
                Some(AdmissionCommit::AlreadyCommitted)
            } else if gate.is_cancelled() {
                Some(AdmissionCommit::Cancelled)
            } else {
                None
            }
        })
    }

    /// The caller may perform asynchronous Host validation while holding this
    /// slot. This method retains the final synchronous, non-I/O admission fence
    /// and publishes Start only after that commit succeeds.
    pub async fn enqueue_announced_for_generation_revalidated(
        self,
        job: SpawnJob,
        title: Option<String>,
        launch_generation: Option<u64>,
        admission_check: Option<&QueueAdmissionCheck>,
        preflight: Result<(), String>,
    ) -> Result<AdmissionCommit<()>, String> {
        let Self {
            scheduler,
            gate,
            permit,
            startup,
        } = self;
        let preparation_job = job.clone();
        let commit = send_reserved(
            permit,
            scheduler.ctx.child_launch(job),
            title.clone(),
            gate,
            launch_generation,
            admission_check,
            preflight.map(|()| startup.clone()),
        )?;
        if matches!(commit, AdmissionCommit::Committed(_)) {
            if let Some(startup) = &startup {
                startup
                    .clone()
                    .watch(scheduler.ctx.clone(), preparation_job.clone());
            }
        }
        scheduler
            .finish_admission(
                preparation_job,
                title,
                launch_generation,
                startup.as_ref(),
                commit,
            )
            .await
    }
}

#[derive(Debug, Clone)]
pub struct SpawnJob {
    pub parent_session_id: String,
    pub child_session_id: String,
    pub model: String,
    /// Tool names to hide from the LLM schema for this child session.
    /// Computed from the child's `subagent_type` profile policy.
    pub disabled_tools: Option<Vec<String>>,
}

/// Keep the original invocation alive across the queue and detached setup.
/// The durable SpawnJob alone has no invocation-specific authority.
pub(crate) struct ChildLaunch {
    pub job: SpawnJob,
    pub headless: Option<Arc<crate::session_activation::HeadlessRunner>>,
}

struct QueuedSpawnJob {
    slot: tokio::sync::OwnedSemaphorePermit,
    launch: ChildLaunch,
    title: Option<String>,
    launch_generation: Option<u64>,
    announcement_ready: oneshot::Receiver<()>,
    start_published: Arc<AtomicBool>,
    startup: Option<ChildStartup>,
}

/// Serializes a queued launch's durable eligibility check and runner
/// reservation against parent cancellation of that same logical child.
#[derive(Clone, Default)]
struct ChildLaunchLocks {
    locks: Arc<DashMap<String, Arc<Mutex<()>>>>,
}

pub struct ChildLaunchGuard {
    guard: Option<OwnedMutexGuard<()>>,
    locks: ChildLaunchLocks,
    child_id: String,
}

impl Drop for ChildLaunchGuard {
    fn drop(&mut self) {
        self.guard.take();
        self.locks
            .locks
            .remove_if(&self.child_id, |_, lock| Arc::strong_count(lock) == 1);
    }
}

impl ChildLaunchLocks {
    async fn acquire(&self, child_id: &str) -> ChildLaunchGuard {
        let lock = self
            .locks
            .entry(child_id.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let mut guard = ChildLaunchGuard {
            guard: None,
            locks: self.clone(),
            child_id: child_id.to_string(),
        };
        guard.guard = Some(lock.lock_owned().await);
        guard
    }
}

/// Optional application-layer preparation for a child run launched through
/// the canonical scheduler.
///
/// The engine owns runner reservation and execution. Applications may use
/// this synchronous, no-fail hook to attach observers to the already-created
/// child event sender (for example, the server's always-on notification
/// relay) without introducing an engine dependency on application services.
pub trait ChildRunLaunchHook: Send + Sync {
    fn before_child_launch(&self, job: &SpawnJob, child_events: broadcast::Sender<AgentEvent>);

    fn on_child_startup_blocked(
        &self,
        _job: &SpawnJob,
        _parent_events: broadcast::Sender<AgentEvent>,
        _reason: &'static str,
    ) {
    }

    /// Optional queue boundary observer. The production notification hook is
    /// a no-op; deterministic scheduler tests can hold dequeue before the
    /// cancellation fence is acquired.
    fn before_queued_dequeue(&self, _job: &SpawnJob) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }

    /// Optional observer inside the cancellation fence, immediately before
    /// runner reservation. It must never make a model decision or perform
    /// unbounded work while this guard is held.
    fn before_queued_reservation(&self, _job: &SpawnJob) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

/// Runtime-scoped durable inbox resources used by external actor drivers.
///
/// The host store remains canonical. A worker confirmation is only permission
/// for the driver to checkpoint that canonical logical Session and then ack the
/// exact claim; it never turns transport state into authority.
#[derive(Clone)]
pub struct SessionInboxRuntimeBinding {
    pub router: Arc<crate::SessionActivationRouter>,
    pub inbox: Arc<dyn SessionInboxPort>,
    pub storage: Arc<dyn Storage>,
    pub persistence: Arc<dyn RuntimeSessionPersistence>,
    /// The production Host's exact SessionRepository write coordinator.
    /// Canonical Worker checkpoints fail closed when this is absent.
    pub parent_question_lock: Option<Arc<bamboo_storage::LockedSessionStore>>,
}

/// A live native owner's once-only Agent execution entry, never persisted or
/// reconstructed from Actor/Session timestamps. It proves no heartbeat or progress.
/// Engine owns this physical fact; Orchestration decides its meaning. Server
/// adapters only join it to current Ticket/Host authority. Stop, shutdown and
/// restart provide no live sample and cannot recover execution permission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeTaskStart {
    pub session_id: String,
    pub child_birth: chrono::DateTime<chrono::Utc>,
    pub run_id: String,
    pub instance_id: uuid::Uuid,
    pub entered_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeTaskStartup {
    WaitingForCapacity,
    Preparing,
    Started,
}

impl NativeTaskStart {
    pub fn started_at_ms(&self) -> Option<u64> {
        if self.entered_at < self.child_birth || self.entered_at > chrono::Utc::now() {
            return None;
        }
        self.entered_at.timestamp_millis().try_into().ok()
    }
}

/// A heartbeat is a successful renewal attempted after this exact Task entered.
/// It measures owner liveness independently of the Task's progress.
#[derive(Clone, Debug)]
pub struct NativeTaskLiveness {
    pub start: NativeTaskStart,
    pub renewal_started_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl NativeTaskLiveness {
    pub fn heartbeat_at_ms(&self) -> Option<u64> {
        let at = self.renewal_started_at?;
        if at < self.start.entered_at || at > chrono::Utc::now() {
            return None;
        }
        at.timestamp_millis().try_into().ok()
    }
}

pub(crate) const ROOT_CHILD_ADMISSION_LIMIT_MESSAGE: &str =
    "This Root has reached its native Child admission limit.";
pub(crate) const ROOT_WAIT_CANCELLED_MESSAGE: &str =
    "Child launch cancelled while waiting for Root admission.";
pub(crate) const RESUME_WAIT_CANCELLED_MESSAGE: &str =
    "Child activation cancelled while waiting for a prior completion.";
pub(crate) const ROOT_CHILD_ACTIVATION_BUDGET_MESSAGE: &str =
    "This Root has exhausted its cumulative Child activation budget.";

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ChildPreparationError {
    /// The local admission check refused this attempt before creating an Actor activation.
    #[error("{}", ROOT_CHILD_ADMISSION_LIMIT_MESSAGE)]
    RootAdmissionLimit,
    #[error("{}", ROOT_CHILD_ACTIVATION_BUDGET_MESSAGE)]
    RootActivationBudget,
    #[error("{}", ROOT_WAIT_CANCELLED_MESSAGE)]
    RootWaitCancelled,
    #[error("{}", RESUME_WAIT_CANCELLED_MESSAGE)]
    ResumeWaitCancelled,
    #[error("{0}")]
    RequiresRecovery(String),
}

impl From<String> for ChildPreparationError {
    fn from(error: String) -> Self {
        Self::RequiresRecovery(error)
    }
}

impl From<&str> for ChildPreparationError {
    fn from(error: &str) -> Self {
        Self::RequiresRecovery(error.to_owned())
    }
}

/// Serializes a waiting coordinator's Actor handoff with descendant completions.
/// Only the local backend enters this section, *after* admission. The caller
/// keeps it alive until the new Host marker and running checkpoint are durable.
#[derive(Default)]
pub struct ChildStartupWait<'a> {
    lock: Option<&'a tokio::sync::Mutex<()>>,
    held: Option<tokio::sync::MutexGuard<'a, ()>>,
    observed: Option<bamboo_domain::WaitingForChildrenState>,
}

impl<'a> ChildStartupWait<'a> {
    pub(crate) fn new(lock: Option<&'a tokio::sync::Mutex<()>>) -> Self {
        Self {
            lock,
            ..Self::default()
        }
    }

    pub(crate) async fn enter(
        &mut self,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<(), ChildPreparationError> {
        if let Some(lock) = self.lock.take() {
            self.held = Some(tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(ChildPreparationError::ResumeWaitCancelled),
                // Shutdown drains the preparation permits we own here.
                _ = shutdown.cancelled() => return Err(ChildPreparationError::ResumeWaitCancelled),
                guard = lock.lock() => guard,
            });
        }
        Ok(())
    }

    pub(crate) fn observe(&mut self, durable: &Session) {
        if self.held.is_some() {
            self.observed = crate::runtime::runner::state_bridge::read_runtime_state(durable)
                .and_then(|state| state.waiting_for_children);
        }
    }

    pub(crate) fn reconcile(&self, session: &mut Session, run_id: &str) {
        // Admission may have queued behind the very descendant completing
        // this wait. Preserve the Host's latest wait (including a clear)
        // without replacing the successor's admitted Inbox or runtime.
        use crate::runtime::runner::state_bridge::{read_runtime_state, write_runtime_state};
        if self.held.is_none() {
            return;
        }
        let state = read_runtime_state(session);
        if state.as_ref().and_then(|s| s.waiting_for_children.as_ref()) == self.observed.as_ref() {
            return;
        }
        let mut state = state.unwrap_or_else(|| bamboo_domain::AgentRuntimeState::new(run_id));
        state.waiting_for_children.clone_from(&self.observed);
        if state.waiting_for_children.is_none() {
            if session
                .metadata
                .get("runtime.suspend_reason")
                .is_some_and(|r| r == "waiting_for_children")
            {
                session.metadata.remove("runtime.suspend_reason");
            }
            if state
                .suspension
                .as_ref()
                .is_some_and(|s| s.reason == "waiting_for_children")
            {
                state.suspension = None;
                if state.status == bamboo_domain::AgentStatusState::Suspended
                    && !state.has_background_wait()
                {
                    state.status = bamboo_domain::AgentStatusState::Idle;
                }
            }
        }
        write_runtime_state(session, &state);
        // Older readers can still encounter the previous wait in the mirror.
        if session.metadata.remove("agent.runtime.state").is_some() {
            if let Ok(raw) = serde_json::to_string(&state) {
                session.metadata.insert("agent.runtime.state".into(), raw);
            }
        }
    }
}

/// External child session runtimes emit events and respect the cancel token.
#[async_trait::async_trait]
pub trait ExternalChildRunner: Send + Sync {
    /// Atomically replace this Host's approved pairing routes and membership.
    /// The supplied parent credentials are in-memory transport authority only.
    async fn set_paired_routes(
        &self,
        _routes: Vec<(bamboo_config::SchedulablePlacement, String)>,
        _inventory: bamboo_config::cluster_fabric::ClusterFabricConfig,
    ) -> Result<(), String> {
        Err("This Child backend does not support pairing".into())
    }

    /// Role to pool routing in this runner, independent of worker eligibility.
    /// None means the mapping cannot be represented safely and completely.
    fn pool_bindings(&self) -> Option<std::collections::BTreeMap<String, String>> {
        Some(Default::default())
    }

    /// Authenticated pool presence is a diagnostic, never a deployment handle.
    async fn observes_pool_worker(&self, _id: &str, _pool: &str) -> bool {
        false
    }

    /// Host-only diagnostic. A placement observation never grants execution.
    fn last_pool_decision(&self) -> Option<crate::external_agents::pool_decision::PoolDecision> {
        None
    }

    /// Current Ticket authority AND this exact in-process task must agree.
    /// A model label, durable receipt alone or remote lease is insufficient.
    async fn owns_current_native_work(
        &self,
        _session_id: &str,
        _run_id: &str,
        _child_birth: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        false
    }

    /// Live Host evidence only. Queue/preparation, persisted Actor timestamps
    /// and absent/non-native owners cannot supply a Task-entry witness.
    fn native_task_start(
        &self,
        _session_id: &str,
        _run_id: &str,
        _child_birth: chrono::DateTime<chrono::Utc>,
    ) -> Option<NativeTaskStart> {
        None
    }

    /// Changes for the exact native task, including waits before Task entry.
    fn native_task_startup(
        &self,
        _session_id: &str,
        _run_id: &str,
        _child_birth: DateTime<Utc>,
    ) -> Option<tokio::sync::watch::Receiver<NativeTaskStartup>> {
        None
    }

    /// Whether the assembled backend will handle this Child as a native task.
    fn supports_native_child_startup(&self, _session: &Session) -> bool {
        false
    }

    /// Split native setup by Root only when the selected backend can
    /// wait for a local Root permit. All other queues remain sequential.
    fn queues_native_root_admission(&self) -> bool {
        false
    }

    /// Wake only the permit wait for this unstarted Child generation.
    async fn cancel_native_root_wait(&self, _child: &Session) {}

    /// Read the current native owner and its last acknowledged renewal.
    fn native_task_liveness(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> Option<NativeTaskLiveness> {
        self.native_task_start(session_id, run_id, child_birth)
            .map(|start| NativeTaskLiveness {
                start,
                renewal_started_at: None,
            })
    }

    /// Point-in-time activity for a bounded shell wait owned by this exact run.
    fn shell_wait_activity_at(
        &self,
        _session_id: &str,
        _run_id: &str,
        _child_birth: DateTime<Utc>,
        _now: DateTime<Utc>,
    ) -> Option<DateTime<Utc>> {
        None
    }

    /// Capability of the actually assembled backend, independent of hot config.
    /// Only the in-process backend consumes canonical Ticket request ceilings.
    fn supports_native_ticket_budget(&self) -> bool {
        false
    }

    /// Hold this assembled native backend's actual Child preparation and
    /// execution lifetime. Unknown backends cannot certify that they are idle.
    fn try_hold_native_children_for_update(
        &self,
    ) -> std::io::Result<Option<crate::external_agents::local_task::NativeChildUpdateHold>> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Planned updates require the native Child runtime",
        ))
    }

    /// App catalog/read services for the owned local backend only.
    /// Process and remote adapters deliberately retain the default no-op.
    fn set_local_child_skill_factory(
        &self,
        _factory: Option<Arc<dyn crate::external_agents::local_task::LocalChildSkillFactory>>,
    ) {
    }

    /// Bind the Host's in-process execution resources. Process/remote adapters
    /// deliberately ignore this capability and retain their existing mode.
    fn set_local_task_runtime(
        &self,
        _runtime: Option<crate::external_agents::local_task::LocalTaskRuntime>,
    ) {
    }

    /// Acquire this backend's exact durable writer before the canonical
    /// running checkpoint. A default writer is never substituted after claim.
    async fn prepare_child_execution(
        &self,
        _session: &Session,
        _run_id: &str,
        _cancel: CancellationToken,
    ) -> Result<Option<Arc<dyn RuntimeSessionPersistence>>, String> {
        Ok(None)
    }

    /// Distinguish an explicitly retryable pre-claim refusal from other preparation errors.
    async fn try_prepare_child_execution(
        &self,
        session: &Session,
        run_id: &str,
        cancel: CancellationToken,
    ) -> Result<Option<Arc<dyn RuntimeSessionPersistence>>, ChildPreparationError> {
        self.prepare_child_execution(session, run_id, cancel)
            .await
            .map_err(ChildPreparationError::RequiresRecovery)
    }

    /// Native runners can serialize Actor acquisition with Host wait updates.
    /// Other backends keep their own writer and admission contracts.
    async fn prepare_child_startup(
        &self,
        session: &Session,
        run_id: &str,
        cancel: CancellationToken,
        _wait: &mut ChildStartupWait<'_>,
    ) -> Result<Option<Arc<dyn RuntimeSessionPersistence>>, ChildPreparationError> {
        self.try_prepare_child_execution(session, run_id, cancel)
            .await
    }

    /// Roll back a prepared execution whose initial canonical checkpoint failed.
    /// Local implementations must close the launch gate and prove resource drain.
    async fn abandon_child_execution(
        &self,
        _session: &Session,
        _run_id: &str,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Record a setup panic without inventing a successful resource stop.
    fn quarantine_child_execution(&self, _session: &Session, _run_id: &str) {}

    /// Keep a local coordinator handle owned until it really exits. Returning
    /// the handle leaves supervision to an outer composite or legacy caller.
    fn track_child_task(
        &self,
        _session_id: &str,
        _run_id: &str,
        handle: tokio::task::JoinHandle<()>,
    ) -> Option<tokio::task::JoinHandle<()>> {
        Some(handle)
    }

    /// End the exact backend writer after terminal persistence and the history
    /// barrier, before publishing runner replacement eligibility.
    async fn finish_child_execution(
        &self,
        _session: &Session,
        _run_id: &str,
        _history_committed: bool,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Stop admission, request cancellation, and await owned task/resource
    /// completion. This is called by the Host's graceful shutdown path.
    async fn shutdown(&self) -> Result<(), String> {
        Ok(())
    }

    /// Opt-in, host-owned scope authority. It is never copied into the Worker.
    fn set_ticket_service(&self, _service: Option<Arc<bamboo_tickets::TicketService>>) {}
    /// A narrow, pre-persistence compatibility check on the actual registered
    /// runner. Unknown/custom routes fail closed for required one-shot packets.
    async fn validate_required_child_context_route(
        &self,
        _session: &Session,
    ) -> Result<(), String> {
        Err("required_child_context_unsupported: no supported registered worker route".into())
    }
    /// Returns true if this runner should handle the given child session.
    async fn should_handle(&self, session: &Session) -> bool;

    /// Execute the child session using an external runtime.
    async fn execute_external_child(
        &self,
        session: &mut Session,
        job: &SpawnJob,
        event_tx: tokio::sync::mpsc::Sender<AgentEvent>,
        cancel_token: CancellationToken,
    ) -> crate::runtime::runner::Result<()>;

    /// Persist a Host-only broker receipt before the final Child checkpoint.
    /// `Ok(true)` selects the append-safe final checkpoint. An unprepared
    /// broker terminal must never be ACKed after a merely ordinary save.
    async fn prepare_durable_child_delivery(
        &self,
        _session: &Session,
        _activation_run_id: &str,
    ) -> Result<bool, String> {
        Ok(false)
    }

    /// Commit and read back any Host-only proof required for this terminal
    /// delivery after the final Child Session save. Failure (including timeout)
    /// prevents a committed completion source and successful runner finalization.
    /// When the source is pending, publish its terminal status and seal with an
    /// exact-snapshot canonical write before returning; the SDK verifies readback.
    /// Legacy/default runners need no separate proof and retain save-only behavior.
    async fn commit_durable_child_delivery(
        &self,
        _session: &Session,
        _activation_run_id: &str,
    ) -> Result<(), String> {
        Ok(())
    }

    /// ACK transport delivery only after the final Child save and required
    /// Host proof commit both succeed. The exact Child birth and activation run
    /// identify the pending receipt; failed commitment leaves it unacknowledged.
    /// ACK delivery failure does not invalidate an already-proven completion.
    async fn confirm_durable_child_delivery(
        &self,
        _session: &Session,
        _activation_run_id: &str,
        _history_committed: bool,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Bind this runner's per-run escalation host bridge (#68). A nested worker's
    /// `run()` installs its OWN host bridge here so the runner can hand it to each
    /// grandchild's `drive()` AT SPAWN time (captured into the drive task, not read
    /// later), letting the grandchild re-proxy a non-bypass approval request UP to
    /// its parent run for its whole lifetime — even when it outlives the run that
    /// spawned it. Default no-op for runners that don't escalate (e.g. A2A).
    fn set_escalation_bridge(&self, _bridge: Option<bamboo_subagent::executor::HostBridge>) {}

    /// Bind the owning runtime's canonical SessionInbox resources. Actor
    /// runners use this to bridge active local/remote/warm workers without a
    /// process-global live-session registry.
    fn set_session_inbox_runtime(&self, _binding: Option<SessionInboxRuntimeBinding>) {}

    /// Optional actual host Store for the local zero-tool named-profile route.
    /// This does not enable owned Inbox claims or grant authority to custom runners.
    fn set_actor_directory_store(&self, _store: Option<Arc<bamboo_storage::SessionStoreV2>>) {}

    /// Bind the application-owned logical SubAgent tool after its canonical
    /// scheduler/adapter exist. Actor runners use it only for fenced child RPCs.
    fn set_canonical_subagent_tool(&self, _tool: Option<Arc<dyn bamboo_agent_core::tools::Tool>>) {}

    /// Optional host-owned, redacted canonical Actor event observer.
    fn set_actor_event_observer(
        &self,
        _observer: Option<Arc<dyn crate::external_agents::actor_event_stream::ActorEventObserver>>,
    ) {
    }
}

#[derive(Clone)]
pub struct SpawnContext {
    pub agent: Arc<Agent>,
    pub tools: Arc<dyn ToolExecutor>,
    pub sessions_cache: crate::SessionCache,
    pub agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    pub session_event_senders: Arc<RwLock<HashMap<String, broadcast::Sender<AgentEvent>>>>,
    pub external_child_runner: Arc<dyn ExternalChildRunner>,
    pub provider_router: Option<Arc<ProviderModelRouter>>,
    pub app_data_dir: Option<std::path::PathBuf>,
    /// Optional application-layer completion hook. The engine still emits
    /// `SubAgentCompleted` to the parent stream itself; this hook lets the
    /// server persist parent wait state and resume the parent runner without
    /// introducing an engine -> AppState dependency.
    pub completion_handler: Option<Arc<dyn ChildCompletionHandler>>,
    /// Optional application observer setup shared by queued tool launches and
    /// reserved idle SessionInbox activation.
    pub child_run_launch_hook: Option<Arc<dyn ChildRunLaunchHook>>,
    /// Optional inbox to the account-wide change feed. When present, durable
    /// change events from child-session execution are mirrored onto the feed
    /// for resumable multi-client sync.
    pub account_feed_inbox: Option<super::event_forwarder::AccountFeedInbox>,
}

impl SpawnContext {
    pub(crate) fn child_launch(&self, job: SpawnJob) -> ChildLaunch {
        let headless = self.agent.activation_router().and_then(|router| {
            router.register_headless_launch(&job.parent_session_id, &job.child_session_id)
        });
        ChildLaunch { job, headless }
    }

    pub(crate) fn session_account_feed(&self) -> super::event_forwarder::SessionAccountFeed {
        super::event_forwarder::SessionAccountFeed::for_host(
            self.account_feed_inbox.clone(),
            self.completion_handler
                .as_deref()
                .and_then(|handler| handler.child_completion_account_sink()),
        )
    }

    pub(crate) fn replayable_event_publisher(
        &self,
    ) -> super::session_events::ReplayableSessionEventPublisher {
        super::session_events::ReplayableSessionEventPublisher::new(
            self.agent_runners.clone(),
            self.session_event_senders.clone(),
            self.session_account_feed(),
        )
    }
}

#[derive(Clone)]
pub struct SpawnScheduler {
    tx: SpawnQueue,
    ctx: SpawnContext,
    launch_locks: ChildLaunchLocks,
}

impl SpawnScheduler {
    pub(crate) fn shell_wait_activity_at(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Option<DateTime<Utc>> {
        self.ctx
            .external_child_runner
            .shell_wait_activity_at(session_id, run_id, child_birth, now)
    }

    pub(crate) async fn owns_current_native_work(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        current_native_work(
            self.ctx.external_child_runner.as_ref(),
            session_id,
            run_id,
            child_birth,
        )
        .await
    }

    pub fn native_task_start(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> Option<NativeTaskStart> {
        self.ctx
            .external_child_runner
            .native_task_start(session_id, run_id, child_birth)
    }

    pub fn native_task_liveness(
        &self,
        session_id: &str,
        run_id: &str,
        child_birth: chrono::DateTime<chrono::Utc>,
    ) -> Option<NativeTaskLiveness> {
        self.ctx
            .external_child_runner
            .native_task_liveness(session_id, run_id, child_birth)
    }

    /// Report whether the selected route uses the in-process native Child runner.
    pub fn supports_native_child_startup(&self, child: &Session) -> bool {
        self.ctx
            .external_child_runner
            .supports_native_child_startup(child)
    }

    pub fn supports_native_ticket_budget(&self) -> bool {
        self.ctx
            .external_child_runner
            .supports_native_ticket_budget()
    }

    pub fn set_ticket_service(&self, service: Option<Arc<bamboo_tickets::TicketService>>) {
        self.ctx.external_child_runner.set_ticket_service(service);
    }

    pub async fn validate_required_child_context_route(
        &self,
        metadata: &HashMap<String, String>,
        role: &str,
    ) -> Result<(), String> {
        let mut candidate = Session::new("required-context-preflight", "");
        // This is a route-only probe for the Child we have not created yet.
        // Keep it out of execution/persistence, but select the same backend as
        // that Child; a Root-shaped probe cannot match the native Child runner.
        candidate.kind = bamboo_domain::SessionKind::Child;
        candidate.metadata = metadata.clone();
        candidate
            .metadata
            .insert("subagent_type".into(), role.into());
        self.ctx
            .external_child_runner
            .validate_required_child_context_route(&candidate)
            .await
    }

    pub fn new(ctx: SpawnContext) -> Self {
        let (tx, rx) = spawn_queue(queue::CAPACITY);
        let launch_locks = ChildLaunchLocks::default();
        tokio::spawn(queue::dispatch(ctx.clone(), launch_locks.clone(), rx));
        Self {
            tx,
            ctx,
            launch_locks,
        }
    }

    async fn run_queued_job(
        worker_ctx: &SpawnContext,
        worker_launch_locks: &ChildLaunchLocks,
        queued: QueuedSpawnJob,
    ) {
        let QueuedSpawnJob {
            slot,
            launch,
            title,
            launch_generation,
            announcement_ready,
            start_published,
            startup,
        } = queued;
        drop(slot);
        // The worker loop is a single point of failure for ALL child spawning:
        // if it unwinds, queued jobs are dropped with no completion published
        // and every later enqueue fails with "spawn scheduler is not running"
        // for the rest of the process lifetime. Run each job on its own task
        // and await the JoinHandle — a panicking job is isolated, keeps the
        // worker alive, and still publishes a terminal error completion so the
        // waiting parent is woken instead of stranded.
        let job_ctx = worker_ctx.clone();
        let job_for_panic = launch.job.clone();
        let job_launch_locks = worker_launch_locks.clone();
        let startup_for_job = startup.clone();
        let handle = tokio::spawn(async move {
            let job = &launch.job;
            // The producer publishes Start before returning to the
            // tool. If it is aborted after queue admission, the worker
            // publishes Start before any child execution/completion.
            if let Some(startup) = &startup_for_job {
                startup.preparing();
            }
            let fallback_start = needs_fallback_start(announcement_ready, &start_published).await;
            if let Some(hook) = job_ctx.child_run_launch_hook.as_ref() {
                hook.before_queued_dequeue(job).await;
            }
            let launch_guard = if let Some(generation) = launch_generation {
                let guard = job_launch_locks.acquire(&job.child_session_id).await;
                if queued_launch_state(&job_ctx, job, generation, startup_for_job.as_ref()).await?
                    != QueuedLaunchState::Eligible
                {
                    if let Some(startup) = &startup_for_job {
                        startup.finish();
                    }
                    return Ok(());
                }
                Some(guard)
            } else {
                None
            };
            if let Some(hook) = job_ctx.child_run_launch_hook.as_ref() {
                hook.before_queued_reservation(job).await;
            }
            if fallback_start {
                Self::prepare_child_launch(&job_ctx, job).await;
                job_ctx
                    .replayable_event_publisher()
                    .publish(
                        &job.parent_session_id,
                        AgentEvent::SubAgentStarted {
                            parent_session_id: job.parent_session_id.clone(),
                            child_session_id: job.child_session_id.clone(),
                            title,
                        },
                    )
                    .await;
            }
            let report = startup_for_job
                .as_ref()
                .map(|startup| (startup.clone(), job_ctx.clone(), job.clone()));
            if let Err(err) = crate::sdk::spawn::run_spawn_job(
                job_ctx,
                launch,
                launch_guard,
                startup_for_job.clone(),
            )
            .await
            {
                tracing::warn!("spawn job failed: {}", err);
                if let Some((startup, ctx, job)) = report {
                    startup.finish();
                    startup.report(ctx, job);
                }
            } else if let Some(startup) = &startup_for_job {
                startup.finish_unless_native();
            }
            Ok(())
        });
        let failure = match handle.await {
            Ok(Ok(())) => return,
            Ok(Err(error)) => error,
            Err(error) => format!("child spawn panicked: {error}"),
        };
        if let Some(startup) = startup {
            tracing::warn!(
                child_session_id = %job_for_panic.child_session_id,
                error = %failure,
                "could not confirm startup of the admitted Child"
            );
            startup.finish();
            startup.report(worker_ctx.clone(), job_for_panic);
            return;
        }
        {
            tracing::error!(
                parent_session_id = %job_for_panic.parent_session_id,
                child_session_id = %job_for_panic.child_session_id,
                error = %failure,
                "admitted spawn job failed; publishing terminal error completion"
            );
            let publisher = worker_ctx.replayable_event_publisher();
            publish_child_completion_parts(
                &publisher,
                worker_ctx.completion_handler.clone(),
                job_for_panic.parent_session_id.clone(),
                job_for_panic.child_session_id.clone(),
                "error".to_string(),
                Some(failure),
            )
            .await;
        }
    }

    async fn prepare_child_launch(ctx: &SpawnContext, job: &SpawnJob) {
        let child_tx = super::session_events::get_or_create_event_sender(
            &ctx.session_event_senders,
            &job.child_session_id,
        )
        .await;
        invoke_child_run_launch_hook(ctx.child_run_launch_hook.as_ref(), job, child_tx);
    }

    pub async fn enqueue(&self, job: SpawnJob) -> Result<(), String> {
        self.enqueue_announced(job, None).await
    }

    /// Reserve queue capacity, publish the observable child Start, and only
    /// then release the job to the worker. This preserves S→C ordering even
    /// when child loading/execution fails immediately.
    pub async fn enqueue_announced(
        &self,
        job: SpawnJob,
        title: Option<String>,
    ) -> Result<(), String> {
        match self.enqueue_announced_with_gate(job, title, None).await? {
            AdmissionCommit::Committed(()) | AdmissionCommit::AlreadyCommitted => Ok(()),
            AdmissionCommit::Cancelled => unreachable!("an ungated launch cannot be cancelled"),
        }
    }

    pub async fn enqueue_announced_with_gate(
        &self,
        job: SpawnJob,
        title: Option<String>,
        gate: Option<&AdmissionGate>,
    ) -> Result<AdmissionCommit<()>, String> {
        self.enqueue_announced_for_generation(job, title, gate, None)
            .await
    }

    /// A child action supplies the generation it durably prepared before
    /// queue admission. Replayed or cancelled generations cannot borrow a
    /// newer explicit retry's pending status.
    pub async fn enqueue_announced_for_generation(
        &self,
        job: SpawnJob,
        title: Option<String>,
        gate: Option<&AdmissionGate>,
        launch_generation: Option<u64>,
    ) -> Result<AdmissionCommit<()>, String> {
        self.enqueue_announced_for_generation_checked(job, title, gate, launch_generation, None)
            .await
    }

    /// Preserve the caller's live Host deadline/revocation check across queue
    /// backpressure. Existing callers retain the unchecked compatibility path.
    pub async fn enqueue_announced_for_generation_checked(
        &self,
        job: SpawnJob,
        title: Option<String>,
        gate: Option<&AdmissionGate>,
        launch_generation: Option<u64>,
        admission_check: Option<&QueueAdmissionCheck>,
    ) -> Result<AdmissionCommit<()>, String> {
        let preparation_job = job.clone();
        let commit = reserve_and_send(
            &self.tx,
            self.ctx.child_launch(job),
            title.clone(),
            gate,
            launch_generation,
            admission_check,
        )
        .await?;
        self.finish_admission(preparation_job, title, launch_generation, None, commit)
            .await
    }

    /// Reserve backpressure capacity before asynchronous Host preflight. This
    /// only reserves a Tokio queue slot: it creates no Task, lease or authority.
    pub async fn reserve_queue_capacity<'a>(
        &'a self,
        gate: Option<&'a AdmissionGate>,
    ) -> Result<AdmissionCommit<QueueCapacityReservation<'a>>, String> {
        Ok(match reserve_queue_permit(&self.tx, gate).await? {
            AdmissionCommit::Committed(permit) => {
                AdmissionCommit::Committed(QueueCapacityReservation {
                    scheduler: self,
                    gate,
                    permit,
                    startup: None,
                })
            }
            AdmissionCommit::AlreadyCommitted => AdmissionCommit::AlreadyCommitted,
            AdmissionCommit::Cancelled => AdmissionCommit::Cancelled,
        })
    }

    async fn finish_admission(
        &self,
        preparation_job: SpawnJob,
        title: Option<String>,
        launch_generation: Option<u64>,
        startup: Option<&ChildStartup>,
        commit: AdmissionCommit<(oneshot::Sender<()>, Arc<AtomicBool>)>,
    ) -> Result<AdmissionCommit<()>, String> {
        match commit {
            AdmissionCommit::Committed((announce_ready, start_published)) => {
                let launch_guard = if launch_generation.is_some() {
                    Some(
                        self.launch_locks
                            .acquire(&preparation_job.child_session_id)
                            .await,
                    )
                } else {
                    None
                };
                let state = match launch_generation {
                    Some(generation) => {
                        queued_launch_state(&self.ctx, &preparation_job, generation, startup)
                            .await?
                    }
                    None => QueuedLaunchState::Eligible,
                };
                if state == QueuedLaunchState::Eligible {
                    Self::prepare_child_launch(&self.ctx, &preparation_job).await;
                    self.ctx
                        .replayable_event_publisher()
                        .publish(
                            &preparation_job.parent_session_id,
                            AgentEvent::SubAgentStarted {
                                parent_session_id: preparation_job.parent_session_id.clone(),
                                child_session_id: preparation_job.child_session_id.clone(),
                                title,
                            },
                        )
                        .await;
                }
                drop(launch_guard);
                // From publication through the acknowledgement there is no
                // await. A dropped producer after this point must not make
                // the worker publish a duplicate Start.
                start_published.store(true, Ordering::SeqCst);
                let _ = announce_ready.send(());
                match state {
                    QueuedLaunchState::Eligible => Ok(AdmissionCommit::Committed(())),
                    QueuedLaunchState::AlreadyStarted => Ok(AdmissionCommit::AlreadyCommitted),
                    QueuedLaunchState::Stale => Ok(AdmissionCommit::Cancelled),
                }
            }
            AdmissionCommit::AlreadyCommitted => Ok(AdmissionCommit::AlreadyCommitted),
            AdmissionCommit::Cancelled => Ok(AdmissionCommit::Cancelled),
        }
    }

    /// Publish replayable parent-session state through the scheduler's shared
    /// runner/cache/account/broadcast boundary.
    pub async fn publish_parent_replayable_event(
        &self,
        parent_session_id: &str,
        event: AgentEvent,
    ) {
        self.ctx
            .replayable_event_publisher()
            .publish(parent_session_id, event)
            .await;
    }

    pub async fn lock_child_launch(&self, child_id: &str) -> ChildLaunchGuard {
        self.launch_locks.acquire(child_id).await
    }

    /// Ordinary parent cancellation may arrive while the launch fence is
    /// held across native admission. Interrupt only that generation's permit
    /// wait. All durable cancellation still runs under the launch fence.
    pub async fn lock_child_launch_for_cancel(&self, child_id: &str) -> ChildLaunchGuard {
        let guard = self.launch_locks.acquire(child_id);
        tokio::pin!(guard);
        let interrupt = async {
            let backend = &self.ctx.external_child_runner;
            if !backend.queues_native_root_admission() {
                return;
            }
            if let Ok(Some(child)) = self
                .ctx
                .agent
                .storage()
                .load_runtime_control_plane(child_id)
                .await
            {
                if backend.supports_native_child_startup(&child)
                    && ChildStartup::new(&child).is_some()
                {
                    backend.cancel_native_root_wait(&child).await;
                }
            }
        };
        tokio::select! {
            biased;
            guard = &mut guard => guard,
            _ = interrupt => guard.await,
        }
    }

    pub async fn reconcile_cancelled_child_wait(&self, child: &Session) {
        if let Some(handler) = &self.ctx.completion_handler {
            handler.reconcile_cancelled_child_wait(child).await;
        }
    }

    pub async fn publish_queued_child_cancellation(&self, parent_id: &str, child_id: &str) {
        let publisher = self.ctx.replayable_event_publisher();
        publish_child_completion_parts(
            &publisher,
            self.ctx.completion_handler.clone(),
            parent_id.to_string(),
            child_id.to_string(),
            "cancelled".to_string(),
            Some("Cancelled by parent before activation".to_string()),
        )
        .await;
    }

    /// Launch through the canonical child core using a runner slot already
    /// reserved by SessionInbox activation. This bypasses only queue mechanics;
    /// placement and execution still flow through `run_child_spawn`.
    pub(crate) fn launch_reserved(
        &self,
        job: SpawnJob,
        reservation: SessionExecutionReservation,
    ) -> tokio::task::JoinHandle<()> {
        let ctx = self.ctx.clone();
        let launch = ctx.child_launch(job.clone());
        tokio::spawn(async move {
            Self::prepare_child_launch(&ctx, &job).await;
            ctx.replayable_event_publisher()
                .publish(
                    &job.parent_session_id,
                    AgentEvent::SubAgentStarted {
                        parent_session_id: job.parent_session_id.clone(),
                        child_session_id: job.child_session_id.clone(),
                        title: None,
                    },
                )
                .await;
            if let Err(error) =
                crate::sdk::spawn::run_child_spawn_reserved(ctx, launch, reservation).await
            {
                tracing::warn!(
                    parent_session_id = %job.parent_session_id,
                    child_session_id = %job.child_session_id,
                    %error,
                    "reserved child activation failed"
                );
            }
        })
    }
}

async fn needs_fallback_start(
    announcement_ready: oneshot::Receiver<()>,
    start_published: &AtomicBool,
) -> bool {
    announcement_ready.await.is_err() && !start_published.load(Ordering::SeqCst)
}

fn invoke_child_run_launch_hook(
    hook: Option<&Arc<dyn ChildRunLaunchHook>>,
    job: &SpawnJob,
    child_tx: broadcast::Sender<AgentEvent>,
) {
    let Some(hook) = hook else {
        return;
    };
    let invoked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        hook.before_child_launch(job, child_tx);
    }));
    if invoked.is_err() {
        tracing::error!(
            parent_session_id = %job.parent_session_id,
            child_session_id = %job.child_session_id,
            "child launch hook panicked; continuing with canonical execution"
        );
    }
}

/// The queue send is the admission commit. The cancellation fence and send run
/// in one synchronous critical section after capacity is reserved. Observer
/// setup and `SubAgentStarted` run only for a committed queue entry, before
/// the child execution starts.
async fn reserve_and_send(
    tx: &SpawnQueue,
    launch: ChildLaunch,
    title: Option<String>,
    gate: Option<&AdmissionGate>,
    launch_generation: Option<u64>,
    admission_check: Option<&QueueAdmissionCheck>,
) -> Result<AdmissionCommit<(oneshot::Sender<()>, Arc<AtomicBool>)>, String> {
    match reserve_queue_permit(tx, gate).await? {
        AdmissionCommit::Committed(permit) => send_reserved(
            permit,
            launch,
            title,
            gate,
            launch_generation,
            admission_check,
            Ok(None),
        ),
        AdmissionCommit::AlreadyCommitted => Ok(AdmissionCommit::AlreadyCommitted),
        AdmissionCommit::Cancelled => Ok(AdmissionCommit::Cancelled),
    }
}

async fn reserve_queue_permit<'a>(
    tx: &'a SpawnQueue,
    gate: Option<&AdmissionGate>,
) -> Result<AdmissionCommit<QueuePermit<'a>>, String> {
    if let Some(gate) = gate {
        if gate.is_committed() {
            return Ok(AdmissionCommit::AlreadyCommitted);
        }
        if gate.is_cancelled() {
            return Ok(AdmissionCommit::Cancelled);
        }
    }
    let permit = match gate {
        Some(gate) => tokio::select! {
            biased;
            _ = gate.cancelled() => return Ok(AdmissionCommit::Cancelled),
            permit = tx.reserve() => permit,
        },
        None => tx.reserve().await,
    }
    .map_err(|_| "spawn scheduler is not running".to_string())?;
    Ok(AdmissionCommit::Committed(permit))
}

fn send_reserved(
    permit: QueuePermit<'_>,
    launch: ChildLaunch,
    title: Option<String>,
    gate: Option<&AdmissionGate>,
    launch_generation: Option<u64>,
    admission_check: Option<&QueueAdmissionCheck>,
    preflight: Result<Option<ChildStartup>, String>,
) -> Result<AdmissionCommit<(oneshot::Sender<()>, Arc<AtomicBool>)>, String> {
    let (announce_ready, announcement_ready) = oneshot::channel();
    let start_published = Arc::new(AtomicBool::new(false));
    let commit = || {
        let startup = preflight?;
        if launch
            .headless
            .as_ref()
            .is_some_and(|owner| owner.is_cancelled())
        {
            return Err("Headless run cancelled before child admission".into());
        }
        if let Some(check) = admission_check {
            check()?;
        }
        permit.channel.send(QueuedSpawnJob {
            slot: permit.slot,
            launch,
            title,
            launch_generation,
            announcement_ready,
            start_published: start_published.clone(),
            startup,
        });
        Ok((announce_ready, start_published))
    };
    match gate {
        Some(gate) => gate.commit(commit),
        None => commit().map(AdmissionCommit::Committed),
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ChildWatchdogPolicy {
    check_interval_secs: i64,
    // pub(crate): the child-wait watchdog (#546) reads these limits to decide
    // when a Running runner entry whose task died (frozen last_event_at) is
    // stale beyond what the per-child liveness watchdog could still act on.
    pub(crate) max_total_secs: i64,
    total_is_explicit: bool,
    precise_total_deadline: bool,
    pub(crate) max_idle_secs: i64,
    idle_from_config: bool,
}

impl Default for ChildWatchdogPolicy {
    fn default() -> Self {
        Self {
            check_interval_secs: 15,
            // Parent waits may be longer, but child execution owns its own
            // liveness. A one hour total cap avoids indefinitely orphaned
            // sub-session runners.
            max_total_secs: 60 * 60,
            total_is_explicit: false,
            precise_total_deadline: false,
            // No child event for 15 minutes is considered stalled.
            max_idle_secs: 15 * 60,
            idle_from_config: false,
        }
    }
}

impl ChildWatchdogPolicy {
    fn in_total_warning_window(self, elapsed_secs: i64) -> bool {
        // The last fifth of the limit, excluding expiry. Avoid multiplying
        // a possibly large metadata limit by the percentage.
        let remaining = self.max_total_secs.saturating_sub(elapsed_secs);
        remaining > 0 && remaining <= self.max_total_secs / 5
    }

    pub(crate) fn needs_native_work_proof(self, elapsed_secs: i64, slack_secs: i64) -> bool {
        !self.total_is_explicit && self.total_timeout_reached(elapsed_secs, slack_secs, false)
    }

    pub(crate) fn total_timeout_reached(
        self,
        elapsed_secs: i64,
        slack_secs: i64,
        current_native_work: bool,
    ) -> bool {
        use bamboo_orchestration::work_lifetime::ChildTotalLimit;
        let limit = if self.total_is_explicit {
            ChildTotalLimit::Explicit(self.max_total_secs)
        } else {
            ChildTotalLimit::Default(self.max_total_secs)
        };
        limit
            .enforced_seconds(current_native_work)
            .is_some_and(|seconds| elapsed_secs >= seconds.saturating_add(slack_secs))
    }
}

async fn current_native_work(
    runtime: &dyn ExternalChildRunner,
    session_id: &str,
    run_id: &str,
    child_birth: chrono::DateTime<chrono::Utc>,
) -> bool {
    tokio::time::timeout(
        Duration::from_secs(2),
        runtime.owns_current_native_work(session_id, run_id, child_birth),
    )
    .await
    .unwrap_or(false)
}

fn metadata_i64(session: &Session, key: &str) -> Option<i64> {
    session
        .metadata
        .get(key)
        .and_then(|value| value.trim().parse::<i64>().ok())
        .filter(|value| *value > 0)
}

pub(crate) fn watchdog_policy_for_session(
    session: &Session,
    local_config: Option<&bamboo_config::SubagentsConfig>,
) -> ChildWatchdogPolicy {
    let mut policy = ChildWatchdogPolicy::default();
    if let Some(value) = metadata_i64(session, "child_watchdog.max_total_secs") {
        policy.max_total_secs = value;
        policy.total_is_explicit = true;
    } else if let Some(value) = local_config.and_then(|config| config.max_total_secs) {
        policy.max_total_secs = i64::from(value.get());
        policy.precise_total_deadline = true;
    }
    if let Some(requested) = metadata_i64(
        session,
        bamboo_orchestration::work_lifetime::REQUESTED_CHILD_TOTAL_SECS,
    ) {
        // The delegator can only tighten the effective Host limit. Keep its
        // existing Work classification and schedule even sub-tick deadlines.
        policy.max_total_secs = policy.max_total_secs.min(requested);
        policy.precise_total_deadline = true;
    }
    if let Some(value) = metadata_i64(session, "child_watchdog.max_idle_secs") {
        policy.max_idle_secs = value;
    } else if let Some(value) = local_config.and_then(|config| config.max_idle_secs) {
        policy.max_idle_secs = i64::from(value.get());
        policy.idle_from_config = true;
    }
    if let Some(value) = metadata_i64(session, "child_watchdog.check_interval_secs") {
        policy.check_interval_secs = value;
    }
    policy
}

pub(crate) async fn publish_child_completion(
    publisher: &super::session_events::ReplayableSessionEventPublisher,
    completion_handler: Option<Arc<dyn ChildCompletionHandler>>,
    completion: ChildCompletion,
) {
    publish_child_completion_with(publisher, completion, move |completion| async move {
        if let Some(handler) = completion_handler {
            handler.on_child_completed(completion).await;
        }
    })
    .await;
}

pub(crate) async fn publish_child_completion_with<F>(
    publisher: &super::session_events::ReplayableSessionEventPublisher,
    completion: ChildCompletion,
    on_completion: impl FnOnce(ChildCompletion) -> F + Send,
) where
    F: std::future::Future<Output = ()> + Send,
{
    let completion_id = completion
        .source
        .as_ref()
        .filter(|source| source.matches_completion(&completion))
        .and_then(ChildCompletionSource::account_event_id);
    publisher
        .publish_with_completion_id(
            &completion.parent_session_id,
            AgentEvent::SubAgentCompleted {
                parent_session_id: completion.parent_session_id.clone(),
                child_session_id: completion.child_session_id.clone(),
                status: completion.status.clone(),
                error: completion.error.clone(),
            },
            completion_id,
        )
        .await;

    run_child_completion_handler(completion, on_completion).await;
}

/// Retry a missed parent wake without rebroadcasting an already reported outcome.
pub(crate) async fn run_child_completion_handler<F>(
    completion: ChildCompletion,
    on_completion: impl FnOnce(ChildCompletion) -> F + Send,
) where
    F: std::future::Future<Output = ()> + Send,
{
    // This callback can run on the child's only liveness-critical task.
    // Contain panics so watchdog recovery can deliver the missed parent wake.
    use futures::FutureExt;
    let parent_session_id = completion.parent_session_id.clone();
    let child_session_id = completion.child_session_id.clone();
    if std::panic::AssertUnwindSafe(async { on_completion(completion).await })
        .catch_unwind()
        .await
        .is_err()
    {
        tracing::error!(
            %parent_session_id,
            %child_session_id,
            "child completion handler panicked; child-wait watchdog will backstop the parent wake"
        );
    }
}

pub(crate) async fn publish_child_completion_parts(
    publisher: &super::session_events::ReplayableSessionEventPublisher,
    completion_handler: Option<Arc<dyn ChildCompletionHandler>>,
    parent_session_id: String,
    child_session_id: String,
    status: String,
    error: Option<String>,
) {
    publish_child_completion(
        publisher,
        completion_handler,
        ChildCompletion {
            parent_session_id,
            child_session_id,
            status,
            error,
            completed_at: Utc::now(),
            source: None,
        },
    )
    .await;
}

pub(crate) struct ChildWatchdogTarget {
    pub parent_session_id: String,
    pub child_session_id: String,
    pub child_birth: chrono::DateTime<chrono::Utc>,
    pub run_id: String,
    pub runtime: Arc<dyn ExternalChildRunner>,
}

pub(crate) async fn watch_child_liveness(
    target: ChildWatchdogTarget,
    runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    cancel_token: CancellationToken,
    timeout_reason: Arc<RwLock<Option<String>>>,
    done: CancellationToken,
    policy: ChildWatchdogPolicy,
) {
    let ChildWatchdogTarget {
        parent_session_id,
        child_session_id,
        child_birth,
        run_id,
        runtime,
    } = target;
    let mut ticker =
        tokio::time::interval(Duration::from_secs(policy.check_interval_secs.max(1) as u64));
    // Host recovery uses the configured polling cadence. Public limits can
    // request an additional check without advancing another limit's cadence.
    ticker.tick().await;
    let mut config_deadline =
        (policy.precise_total_deadline || policy.idle_from_config).then(tokio::time::Instant::now);

    // Check Work ownership once on entering the warning window. Poll it
    // alongside the timers so a slow lookup cannot delay either timeout.
    use futures::FutureExt;
    let mut warning_due = false;
    let warn = async {
        if !policy.total_is_explicit
            && current_native_work(runtime.as_ref(), &child_session_id, &run_id, child_birth).await
        {
            return;
        }
        // Ownership checks can outlive the observed run or its deadline.
        let guard = runners.read().await;
        let Some(runner) = guard.get(&child_session_id) else {
            return;
        };
        let elapsed_secs = Utc::now()
            .signed_duration_since(runner.started_at)
            .num_seconds();
        if runner.run_id == run_id
            && matches!(runner.status, super::runner_state::AgentStatus::Running)
            && !done.is_cancelled()
            && !cancel_token.is_cancelled()
            && policy.in_total_warning_window(elapsed_secs)
        {
            tracing::warn!(
                %parent_session_id,
                %child_session_id,
                elapsed_secs,
                max_total_secs = policy.max_total_secs,
                "child session approaching total timeout"
            );
        }
    };
    let mut warning = std::pin::pin!(warn.fuse());

    loop {
        tokio::select! {
            _ = done.cancelled() => return,
            _ = &mut warning, if warning_due => {}
            interval_tick = async {
                if let Some(deadline) = config_deadline {
                    tokio::select! {
                        _ = ticker.tick() => true,
                        _ = tokio::time::sleep_until(deadline) => false,
                    }
                } else {
                    ticker.tick().await;
                    true
                }
            } => {
                if cancel_token.is_cancelled() {
                    return;
                }

                let snapshot = {
                    let guard = runners.read().await;
                    guard.get(&child_session_id).cloned()
                };
                let Some(runner) = snapshot else {
                    return;
                };
                if runner.run_id != run_id || !matches!(runner.status, super::runner_state::AgentStatus::Running) {
                    return;
                }

                let now = Utc::now();
                let total_elapsed = now.signed_duration_since(runner.started_at);
                let total_secs = total_elapsed.num_seconds();
                let check_total = interval_tick || policy.precise_total_deadline;
                let current_native_work = if check_total && policy.needs_native_work_proof(total_secs, 0) {
                    current_native_work(runtime.as_ref(), &child_session_id, &run_id, child_birth).await
                } else { false };
                if check_total && policy.total_timeout_reached(total_secs, 0, current_native_work) {
                    let reason = format!(
                        "Child session timed out after {} seconds (max_total_secs={})",
                        total_secs, policy.max_total_secs
                    );
                    tracing::warn!(
                        parent_session_id = %parent_session_id,
                        child_session_id = %child_session_id,
                        reason = %reason,
                        "child session total timeout; cancelling child runner"
                    );
                    *timeout_reason.write().await = Some(reason);
                    cancel_token.cancel();
                    return;
                }

                let shell_wait = runtime.shell_wait_activity_at(&child_session_id, &run_id, child_birth, now);
                let last_activity_at = runner.last_activity_at().max(shell_wait).unwrap_or(runner.started_at);
                let idle_elapsed = now.signed_duration_since(last_activity_at);
                let idle_secs = idle_elapsed.num_seconds();
                if (interval_tick || policy.idle_from_config) && idle_secs >= policy.max_idle_secs {
                    let reason = format!(
                        "Child session idle timeout after {} seconds without events (max_idle_secs={})",
                        idle_secs, policy.max_idle_secs
                    );
                    tracing::warn!(
                        parent_session_id = %parent_session_id,
                        child_session_id = %child_session_id,
                        reason = %reason,
                        last_tool_name = ?runner.last_tool_name,
                        last_tool_phase = ?runner.last_tool_phase,
                        round_count = runner.round_count,
                        "child session idle timeout; cancelling child runner"
                    );
                    *timeout_reason.write().await = Some(reason);
                    cancel_token.cancel();
                    return;
                }

                warning_due |= check_total && policy.in_total_warning_window(total_secs);
                let idle_delay = policy.idle_from_config.then(|| {
                    Duration::from_secs(policy.max_idle_secs as u64)
                        .saturating_sub(idle_elapsed.to_std().unwrap_or_default())
                });
                // After an exempt Work crosses its total limit, check its
                // ownership again on the next regular interval tick.
                let total_delay = (policy.precise_total_deadline && total_secs < policy.max_total_secs).then(|| {
                    Duration::from_secs(policy.max_total_secs as u64)
                        .saturating_sub(total_elapsed.to_std().unwrap_or_default())
                });
                config_deadline = [idle_delay, total_delay].into_iter().flatten().min()
                    .and_then(|delay| tokio::time::Instant::now().checked_add(delay));
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueuedLaunchState {
    Eligible,
    AlreadyStarted,
    Stale,
}

async fn queued_launch_state(
    ctx: &SpawnContext,
    job: &SpawnJob,
    generation: u64,
    startup: Option<&ChildStartup>,
) -> Result<QueuedLaunchState, String> {
    let storage = ctx.agent.storage();
    let mut child = storage.load_session(&job.child_session_id).await;
    if let Err(error) = &child {
        if startup.is_some_and(|startup| startup.retry_io(job, "read launch generation", error)) {
            child = storage.load_session(&job.child_session_id).await;
        }
    }
    let child = child.map_err(|error| format!("load queued child launch fence: {error}"))?;
    let Some(child) = child else {
        return Ok(QueuedLaunchState::Stale);
    };
    if child.kind != bamboo_domain::SessionKind::Child
        || child.parent_session_id.as_deref() != Some(job.parent_session_id.as_str())
        || child.child_launch_generation() != generation
        || startup.is_some_and(|startup| !startup.matches_child(&child))
        || child.is_child_launch_cancelled(generation)
    {
        return Ok(QueuedLaunchState::Stale);
    }
    match child.last_run_status().as_deref() {
        Some("pending") => Ok(QueuedLaunchState::Eligible),
        Some("running" | "suspended") => Ok(QueuedLaunchState::AlreadyStarted),
        _ => Ok(QueuedLaunchState::Stale),
    }
}

#[cfg(test)]
mod launch_hook_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn job() -> ChildLaunch {
        ChildLaunch {
            headless: None,
            job: SpawnJob {
                parent_session_id: "parent".to_string(),
                child_session_id: "child".to_string(),
                model: "test".to_string(),
                disabled_tools: None,
            },
        }
    }

    struct PanickingHook {
        calls: AtomicUsize,
    }

    impl ChildRunLaunchHook for PanickingHook {
        fn before_child_launch(
            &self,
            _job: &SpawnJob,
            _child_events: broadcast::Sender<AgentEvent>,
        ) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            panic!("injected launch hook panic");
        }
    }

    #[test]
    fn launch_hook_panic_is_contained() {
        let hook = Arc::new(PanickingHook {
            calls: AtomicUsize::new(0),
        });
        let hook_port: Arc<dyn ChildRunLaunchHook> = hook.clone();
        let (child_tx, _child_rx) = broadcast::channel(1);

        invoke_child_run_launch_hook(Some(&hook_port), &job().job, child_tx);

        assert_eq!(hook.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn closed_scheduler_does_not_prepare_phantom_launch() {
        let (tx, rx) = spawn_queue(1);
        drop(rx);
        let result = reserve_and_send(&tx, job(), None, None, None, None).await;

        assert_eq!(result.unwrap_err(), "spawn scheduler is not running");
    }

    #[tokio::test]
    async fn headless_child_cancel_before_commit_never_publishes_a_job() {
        let (tx, mut rx) = spawn_queue(1);
        let router = crate::SessionActivationRouter::new();
        let run = router.bind_headless_run("parent".into());
        let mut launch = job();
        launch.headless = router.register_headless_launch("parent", "child");
        let gate = AdmissionGate::default();
        run.cancel();
        let result = reserve_and_send(&tx, launch, None, Some(&gate), None, None).await;
        assert!(result.is_err());
        assert!(!gate.is_committed());
        assert!(!run.active());
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn cancellation_while_waiting_for_queue_capacity_never_sends() {
        let (tx, mut rx) = spawn_queue(1);
        reserve_and_send(&tx, job(), None, None, None, None)
            .await
            .unwrap();
        let gate = Arc::new(AdmissionGate::default());
        let waiting = {
            let tx = tx.clone();
            let gate = gate.clone();
            tokio::spawn(async move {
                reserve_and_send(&tx, job(), None, Some(&gate), None, None).await
            })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        gate.cancel_if_pending();
        assert!(matches!(
            tokio::time::timeout(Duration::from_millis(200), waiting)
                .await
                .expect("cancellation must wake without freeing queue capacity")
                .unwrap()
                .unwrap(),
            AdmissionCommit::Cancelled
        ));
        rx.recv().await.unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn parked_root_jobs_keep_queue_backpressure_until_dispatch_or_shutdown() {
        let (tx, mut rx) = spawn_queue(1);
        reserve_and_send(&tx, job(), None, None, None, None)
            .await
            .unwrap();
        let parked = rx.recv().await.unwrap();
        let waiting = reserve_and_send(&tx, job(), None, None, None, None);
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(parked);
        assert!(matches!(
            waiting.await.unwrap(),
            AdmissionCommit::Committed(_)
        ));

        let _parked = rx.recv().await.unwrap();
        let waiting = reserve_and_send(&tx, job(), None, None, None, None);
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(rx);
        assert_eq!(waiting.await.unwrap_err(), "spawn scheduler is not running");
    }

    #[tokio::test]
    async fn committed_queue_gate_does_not_enqueue_a_duplicate_job() {
        let (tx, mut rx) = spawn_queue(1);
        let gate = AdmissionGate::default();
        assert!(matches!(
            reserve_and_send(&tx, job(), None, Some(&gate), None, None)
                .await
                .unwrap(),
            AdmissionCommit::Committed(_)
        ));
        assert!(matches!(
            reserve_and_send(&tx, job(), None, Some(&gate), None, None)
                .await
                .unwrap(),
            AdmissionCommit::AlreadyCommitted
        ));
        rx.recv().await.unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    async fn assert_expired_queue_check(gate: Option<&AdmissionGate>) {
        let (tx, mut rx) = spawn_queue(1);
        let _first = reserve_and_send(&tx, job(), None, None, None, None)
            .await
            .unwrap();
        let expired = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let check = {
            let expired = expired.clone();
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                if expired.load(Ordering::SeqCst) {
                    Err("Host admission expired".to_string())
                } else {
                    Ok(())
                }
            }
        };
        let waiting = reserve_and_send(&tx, job(), None, gate, None, Some(&check));
        tokio::pin!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // The Host expires while capacity is unavailable. Freeing capacity
        // must not turn that old permission into a new queue admission.
        expired.store(true, Ordering::SeqCst);
        rx.recv().await.unwrap();
        assert_eq!(waiting.await.unwrap_err(), "Host admission expired");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn queue_admission_check_rejects_expiry_after_capacity_wait() {
        assert_expired_queue_check(None).await;
    }

    #[tokio::test]
    async fn queue_admission_check_rejection_preserves_cancellation_gate() {
        let gate = AdmissionGate::default();
        assert_expired_queue_check(Some(&gate)).await;
        assert!(!gate.is_committed());
        gate.cancel_if_pending();
        assert!(gate.is_cancelled());
    }

    #[tokio::test]
    async fn queue_admission_check_runs_once_for_successful_send() {
        let (tx, mut rx) = spawn_queue(1);
        let gate = AdmissionGate::default();
        let calls = Arc::new(AtomicUsize::new(0));
        let check = {
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        };
        assert!(matches!(
            reserve_and_send(&tx, job(), None, Some(&gate), None, Some(&check))
                .await
                .unwrap(),
            AdmissionCommit::Committed(_)
        ));
        assert!(matches!(
            reserve_and_send(&tx, job(), None, Some(&gate), None, Some(&check))
                .await
                .unwrap(),
            AdmissionCommit::AlreadyCommitted
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        rx.recv().await.unwrap();
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    mod queue_capacity_revalidation {
        use super::*;

        async fn reserve<'a>(tx: &'a SpawnQueue, gate: &AdmissionGate) -> QueuePermit<'a> {
            match reserve_queue_permit(tx, Some(gate)).await.unwrap() {
                AdmissionCommit::Committed(permit) => permit,
                _ => panic!("fresh gate must reserve without committing"),
            }
        }

        #[tokio::test]
        async fn reservation_does_not_commit_the_original_gate() {
            let (tx, mut rx) = spawn_queue(1);
            let gate = AdmissionGate::default();
            let permit = reserve(&tx, &gate).await;
            assert!(!gate.is_committed());
            assert!(!gate.is_cancelled());
            assert_eq!(tx.capacity(), 0);
            assert!(matches!(
                rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            assert!(matches!(
                send_reserved(permit, job(), None, Some(&gate), Some(7), None, Ok(None)).unwrap(),
                AdmissionCommit::Committed(_)
            ));
            assert!(gate.is_committed());
            assert_eq!(rx.recv().await.unwrap().launch_generation, Some(7));
        }

        #[tokio::test]
        async fn preflight_error_keeps_pending_gate_and_releases_capacity() {
            let (tx, mut rx) = spawn_queue(1);
            let gate = AdmissionGate::default();
            let permit = reserve(&tx, &gate).await;
            let error = send_reserved(
                permit,
                job(),
                None,
                Some(&gate),
                Some(7),
                None,
                Err("fresh Host resources rejected".into()),
            )
            .expect_err("resource failure cannot commit");
            assert_eq!(error, "fresh Host resources rejected");
            assert!(!gate.is_committed());
            assert!(!gate.is_cancelled());
            assert_eq!(tx.capacity(), 1);
            assert!(matches!(
                rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        }

        #[tokio::test]
        async fn concurrent_commit_wins_over_a_late_preflight_error() {
            let (tx, mut rx) = spawn_queue(2);
            let gate = AdmissionGate::default();
            let late = reserve(&tx, &gate).await;
            let first = reserve(&tx, &gate).await;
            assert!(matches!(
                send_reserved(first, job(), None, Some(&gate), Some(7), None, Ok(None)).unwrap(),
                AdmissionCommit::Committed(_)
            ));
            let calls = Arc::new(AtomicUsize::new(0));
            let check_calls = calls.clone();
            let check = move || {
                check_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            };
            assert!(matches!(
                send_reserved(
                    late,
                    job(),
                    None,
                    Some(&gate),
                    Some(7),
                    Some(&check),
                    Err("resource check finished after another commit".into())
                )
                .unwrap(),
                AdmissionCommit::AlreadyCommitted
            ));
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(rx.recv().await.unwrap().launch_generation, Some(7));
            assert!(matches!(
                rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            assert_eq!(tx.capacity(), 2);
        }

        #[tokio::test]
        async fn cancellation_wins_over_a_late_preflight_error() {
            let (tx, mut rx) = spawn_queue(1);
            let gate = AdmissionGate::default();
            let permit = reserve(&tx, &gate).await;
            gate.cancel_if_pending();
            assert!(matches!(
                send_reserved(
                    permit,
                    job(),
                    None,
                    Some(&gate),
                    Some(7),
                    None,
                    Err("preflight observed failure after cancellation".into())
                )
                .unwrap(),
                AdmissionCommit::Cancelled
            ));
            assert_eq!(tx.capacity(), 1);
            assert!(matches!(
                rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        }

        #[tokio::test]
        async fn successful_preflight_cannot_bypass_the_final_live_fence() {
            let (tx, mut rx) = spawn_queue(1);
            let gate = AdmissionGate::default();
            let permit = reserve(&tx, &gate).await;
            let check = || Err("Ready policy expired during resource preflight".into());
            let error = send_reserved(
                permit,
                job(),
                None,
                Some(&gate),
                Some(7),
                Some(&check),
                Ok(None),
            )
            .expect_err("the final synchronous fence remains authoritative");
            assert_eq!(error, "Ready policy expired during resource preflight");
            assert!(!gate.is_committed());
            assert!(!gate.is_cancelled());
            assert_eq!(tx.capacity(), 1);
            assert!(matches!(
                rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        }
    }

    #[tokio::test]
    async fn producer_drop_after_start_publication_does_not_require_fallback_start() {
        let (announce_ready, announcement_ready) = oneshot::channel::<()>();
        let start_published = Arc::new(AtomicBool::new(false));
        let runners = Arc::new(RwLock::new(HashMap::new()));
        let senders = Arc::new(RwLock::new(HashMap::new()));
        let (sender, mut receiver) = broadcast::channel(4);
        senders.write().await.insert("parent".to_string(), sender);
        let publisher = super::super::session_events::ReplayableSessionEventPublisher::new(
            runners,
            senders,
            super::super::event_forwarder::SessionAccountFeed::Legacy(None),
        );
        // Reproduce the precise post-publish, pre-ack producer loss: the
        // worker observes a closed announcement channel, but Start is already
        // in the replayable event stream.
        publisher
            .publish(
                "parent",
                AgentEvent::SubAgentStarted {
                    parent_session_id: "parent".to_string(),
                    child_session_id: "child".to_string(),
                    title: None,
                },
            )
            .await;
        start_published.store(true, Ordering::SeqCst);
        drop(announce_ready);
        assert!(!needs_fallback_start(announcement_ready, &start_published).await);
        assert!(matches!(
            receiver.try_recv(),
            Ok(AgentEvent::SubAgentStarted { .. })
        ));
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        let (announce_ready, announcement_ready) = oneshot::channel::<()>();
        let start_published = AtomicBool::new(false);
        drop(announce_ready);
        assert!(needs_fallback_start(announcement_ready, &start_published).await);
    }
}
