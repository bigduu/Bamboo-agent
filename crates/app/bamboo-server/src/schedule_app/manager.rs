use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::sync::{broadcast, mpsc, RwLock};
use tokio_util::sync::CancellationToken;

use bamboo_agent_core::tools::ToolExecutor;
use bamboo_agent_core::{AgentEvent, Message, Role, Session};
use bamboo_domain::reasoning::ReasoningEffort;
use bamboo_engine::config::GoldConfig;
use bamboo_engine::execution::{
    create_event_forwarder_with_root_actor, get_or_create_event_sender, reserve_session_execution,
    spawn_session_execution, AgentRunner, AgentStatus, SessionCompletionHook, SessionExecutionArgs,
    SessionExecutionReserveOutcome,
};
use bamboo_engine::{AuxiliaryModelConfig, ModelRoster};
use bamboo_storage::LockedSessionStore;

use crate::app_state::update_admission::{DispatchHold, UntrackedUpdateAdmission};
use crate::permission_audit::record_bamboo_runtime_permission_metadata;

use super::store::{ClaimedScheduleRun, ScheduleStore};
use super::trigger_engine::{DynTriggerEngine, TriggerEngine};
use bamboo_domain::{ScheduleRunConfig, ScheduleRunStatus};

#[derive(Debug, Clone)]
pub struct ScheduleRunJob {
    pub run_id: String,
    pub schedule_id: String,
    pub schedule_name: String,
    pub run_config: ScheduleRunConfig,
    pub scheduled_for: chrono::DateTime<chrono::Utc>,
    pub claimed_at: chrono::DateTime<chrono::Utc>,
    pub was_catch_up: bool,
}

impl From<ClaimedScheduleRun> for ScheduleRunJob {
    fn from(claimed: ClaimedScheduleRun) -> Self {
        Self {
            run_id: claimed.run_id,
            schedule_id: claimed.schedule_id,
            schedule_name: claimed.schedule_name,
            run_config: claimed.run_config,
            scheduled_for: claimed.scheduled_for,
            claimed_at: claimed.claimed_at,
            was_catch_up: claimed.was_catch_up,
        }
    }
}

pub(crate) struct ScheduleSubmission {
    pub(crate) schedule_id: String,
    pub(crate) run_id: String,
    pub(crate) enqueued_at: chrono::DateTime<Utc>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ScheduleSubmissionError {
    #[error("Schedule runs are paused for a managed update")]
    UpdatePaused,
    #[error("Schedule manager is not running")]
    QueueClosed,
    #[error(transparent)]
    Store(#[from] std::io::Error),
    #[error("Schedule submission task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
}

/// Resolved run configuration computed by the adapter layer.
///
/// The schedule crate delegates model/prompt/workspace resolution to the
/// caller via [`ScheduleContext::resolve_run_config`] so that server-specific
/// concerns (Config, filesystem prompt templates) stay out of the crate.
#[derive(Clone)]
pub struct ResolvedRunConfig {
    /// Primary + auxiliary model/provider selection for the scheduled run.
    /// The primary `model` is required; resolve it via `roster.model`.
    pub model_roster: ModelRoster,
    pub model_provider: Option<Arc<dyn bamboo_llm::LLMProvider>>,
    pub model_gold_resolver: Option<bamboo_engine::config::GoldTargetResolver>,
    pub model_is_injected: bool,
    pub model_error: Option<String>,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub gold_config: Option<GoldConfig>,
    pub system_prompt: String,
    pub base_system_prompt: String,
    pub workspace_path: Option<String>,
    pub lifecycle_hooks: bamboo_config::LifecycleHooksConfig,
}

#[derive(Clone)]
pub struct ScheduleContext {
    pub schedule_store: Arc<ScheduleStore>,
    pub workflow_runs: Option<crate::workflow::WorkflowRunAccess>,
    pub agent: Arc<bamboo_engine::Agent>,
    pub persistence: Arc<LockedSessionStore>,
    pub tools: Arc<dyn ToolExecutor>,
    pub permission_config: Option<Arc<bamboo_tools::permission::PermissionConfig>>,
    pub sessions_cache: bamboo_engine::SessionCache,
    pub agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    pub session_event_senders: Arc<RwLock<HashMap<String, broadcast::Sender<AgentEvent>>>>,
    /// Optional inbox to the account-wide change feed (durable multi-client sync).
    pub account_feed_inbox: Option<bamboo_engine::execution::AccountFeedInbox>,
    pub root_account_sink: Option<Arc<bamboo_engine::events::AccountEventSink>>,
    pub app_data_dir: Option<std::path::PathBuf>,
    pub trigger_engine: DynTriggerEngine,
    /// Authoritative Project registry, rechecked when each persisted job fires.
    pub project_store: Arc<bamboo_projects::ProjectStore>,
    /// AppState-owned workspace policy used by every schedule preflight/fire.
    pub workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    /// Dependencies to start the always-on notification relay (see
    /// `crate::app_state::session_events::ensure_notification_relay`).
    /// Scheduled runs previously never classified events into notifications
    /// at all — nothing spawned a relay for a session no SSE/WS client had
    /// ever subscribed to, which is the common case for a headless run.
    pub notification_relay: crate::app_state::session_events::NotificationRelayDeps,
    /// Adapter-provided callback that resolves model, system prompt, workspace path
    /// and reasoning effort for a schedule run job.
    pub resolve_run_config: Arc<dyn Fn(&ScheduleRunJob) -> ResolvedRunConfig + Send + Sync>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScheduleRunLifecycleResult {
    Terminal(ScheduleRunStatus),
    BackgroundExecutionInProgress,
}

#[derive(Default)]
struct ScheduledWorkflowActivity {
    active: usize,
    unconfirmed: bool,
}

struct ScheduledWorkflowWork {
    activity: Arc<Mutex<ScheduledWorkflowActivity>>,
    confirmed: bool,
}

impl ScheduledWorkflowWork {
    fn begin(activity: &Arc<Mutex<ScheduledWorkflowActivity>>) -> Self {
        activity.lock().unwrap().active += 1;
        Self {
            activity: Arc::clone(activity),
            confirmed: false,
        }
    }
}

impl Drop for ScheduledWorkflowWork {
    fn drop(&mut self) {
        let mut activity = self.activity.lock().unwrap();
        activity.active -= 1;
        // A lost handoff cannot certify this Host for replacement.
        activity.unconfirmed |= !self.confirmed;
    }
}

fn confirm_scheduled_workflow(work: Option<ScheduledWorkflowWork>) {
    if let Some(mut work) = work {
        work.confirmed = true;
    }
}

struct QueuedScheduleRun {
    job: ScheduleRunJob,
    workflow_work: Option<ScheduledWorkflowWork>,
}

impl QueuedScheduleRun {
    fn new(job: ScheduleRunJob, activity: &Arc<Mutex<ScheduledWorkflowActivity>>) -> Self {
        let workflow_work = job
            .run_config
            .workflow_target
            .is_some()
            .then(|| ScheduledWorkflowWork::begin(activity));
        Self { job, workflow_work }
    }
}

#[path = "native_execution.rs"]
mod native_execution;
use bamboo_engine::session_app::child_completion_coordinator::{
    BackgroundExecStopOutcome, ChildCompletionCoordinator,
};
use native_execution::NativeScheduleExecution;

#[derive(Clone)]
pub struct ScheduleManager {
    tx: mpsc::WeakSender<QueuedScheduleRun>,
    shutdown: CancellationToken,
    schedule_store: Arc<ScheduleStore>,
    update_admission: UntrackedUpdateAdmission,
    scheduled_workflows: Arc<Mutex<ScheduledWorkflowActivity>>,
    ordinary_run_owners: OrdinaryRunOwners,
    agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>>,
    native_execution: Option<Arc<NativeScheduleExecution>>,
    #[cfg(test)]
    guard_progress: ScheduleGuardObservers,
}

type OrdinaryRunOwners = Arc<Mutex<HashMap<String, OrdinaryRunOwner>>>;

struct OrdinaryRunOwner {
    schedule_id: String,
    session_id: String,
    execution_run_id: String,
    cancellation_acknowledged: bool,
}

/// The completion hook owns this registration, including startup paths where
/// the execution drops the hook before reaching normal finalization.
struct OrdinaryRunRegistration {
    owners: OrdinaryRunOwners,
    run_id: String,
    execution_run_id: String,
}

impl OrdinaryRunRegistration {
    fn new(
        owners: &OrdinaryRunOwners,
        job: &ScheduleRunJob,
        session_id: &str,
        execution_run_id: &str,
    ) -> Option<Self> {
        Self::for_ids(
            owners,
            &job.schedule_id,
            &job.run_id,
            session_id,
            execution_run_id,
        )
    }

    fn for_ids(
        owners: &OrdinaryRunOwners,
        schedule_id: &str,
        run_id: &str,
        session_id: &str,
        execution_run_id: &str,
    ) -> Option<Self> {
        use std::collections::hash_map::Entry;

        let mut live = owners.lock().unwrap();
        let Entry::Vacant(entry) = live.entry(run_id.to_owned()) else {
            return None;
        };
        entry.insert(OrdinaryRunOwner {
            schedule_id: schedule_id.to_owned(),
            session_id: session_id.to_owned(),
            execution_run_id: execution_run_id.to_owned(),
            cancellation_acknowledged: false,
        });
        Some(Self {
            owners: owners.clone(),
            run_id: run_id.to_owned(),
            execution_run_id: execution_run_id.to_owned(),
        })
    }

    fn release(&self) -> Option<OrdinaryRunOwner> {
        let mut live = self.owners.lock().unwrap();
        if live
            .get(&self.run_id)
            .is_some_and(|current| current.execution_run_id == self.execution_run_id)
        {
            live.remove(&self.run_id)
        } else {
            None
        }
    }
}

impl Drop for OrdinaryRunRegistration {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
mod startup_test_hooks {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};
    use tokio::sync::Notify;

    pub(super) struct Hook {
        pub(super) reached: Notify,
        pub(super) resume: Notify,
        pub(super) session_id: Mutex<Option<String>>,
    }

    fn hooks() -> &'static Mutex<HashMap<String, Arc<Hook>>> {
        static HOOKS: OnceLock<Mutex<HashMap<String, Arc<Hook>>>> = OnceLock::new();
        HOOKS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    pub(super) fn install(run_id: &str) -> Arc<Hook> {
        let hook = Arc::new(Hook {
            reached: Notify::new(),
            resume: Notify::new(),
            session_id: Mutex::new(None),
        });
        hooks()
            .lock()
            .unwrap()
            .insert(run_id.to_string(), hook.clone());
        hook
    }

    pub(super) async fn pause(run_id: &str, session_id: &str) {
        let hook = hooks().lock().unwrap().remove(run_id);
        if let Some(hook) = hook {
            *hook.session_id.lock().unwrap() = Some(session_id.to_string());
            hook.reached.notify_one();
            hook.resume.notified().await;
        }
    }
}

// Only explicitly observed fixture runs are retained. Observations never read
// storage, introduce a suspension point, or participate in scheduling decisions.
#[cfg(test)]
type ScheduleGuardObservers = Arc<std::sync::Mutex<HashMap<String, Arc<ScheduleGuardProgress>>>>;

#[cfg(test)]
#[derive(Default)]
struct ScheduleGuardProgress {
    boundaries: std::sync::Mutex<[(Option<&'static str>, Option<std::time::Instant>); 2]>,
    enqueued: std::sync::atomic::AtomicUsize,
    received: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl ScheduleGuardProgress {
    fn at(&self, boundary: &'static str) {
        self.boundaries.lock().unwrap()[0] = (Some(boundary), Some(std::time::Instant::now()));
    }

    fn watch(&self, boundary: &'static str) {
        self.boundaries.lock().unwrap()[1] = (Some(boundary), Some(std::time::Instant::now()));
    }

    fn metadata(&self) -> String {
        use std::sync::atomic::Ordering;
        let [(worker, worker_since), (watcher, watcher_since)] = *self.boundaries.lock().unwrap();
        format!(
            "worker_boundary={} worker_elapsed_ms={:?} watcher_boundary={} watcher_elapsed_ms={:?} enqueued={} worker_received={}",
            worker.unwrap_or("unobserved"),
            worker_since.map(|instant| instant.elapsed().as_millis()),
            watcher.unwrap_or("unobserved"),
            watcher_since.map(|instant| instant.elapsed().as_millis()),
            self.enqueued.load(Ordering::Relaxed),
            self.received.load(Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
trait ObserveScheduleGuard {
    fn at(&self, boundary: &'static str);
    fn watch(&self, boundary: &'static str);
}

#[cfg(test)]
impl ObserveScheduleGuard for Option<Arc<ScheduleGuardProgress>> {
    fn at(&self, boundary: &'static str) {
        if let Some(progress) = self {
            progress.at(boundary);
        }
    }

    fn watch(&self, boundary: &'static str) {
        if let Some(progress) = self {
            progress.watch(boundary);
        }
    }
}

#[cfg(test)]
fn guard_progress_for_job(
    observers: &ScheduleGuardObservers,
    job: &ScheduleRunJob,
) -> Option<Arc<ScheduleGuardProgress>> {
    job.run_config.workflow_target.as_ref()?;
    observers.lock().unwrap().get(&job.run_id).cloned()
}

#[cfg(test)]
fn guard_progress_for_received_job(
    observers: &ScheduleGuardObservers,
    job: &ScheduleRunJob,
) -> Option<Arc<ScheduleGuardProgress>> {
    // A duplicate still contributes to the receive count, but it must not
    // replace the original attempt's worker or watcher boundaries.
    guard_progress_for_job(observers, job).filter(|progress| {
        progress
            .received
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            == 0
    })
}

/// Before this worker starts, a previously bound run has no local owner.
/// Let native reconciliation handle durable results and suspended turns.
/// An interrupted run without either must not block every future trigger.
async fn recover_shared_chats(store: &ScheduleStore, persistence: &LockedSessionStore) {
    for (id, chat) in store.running_shared_chats().await {
        let result: io::Result<()> = async {
            if let Some(session) = persistence.storage().load_session(&chat.session_id).await? {
                if session.created_at == chat.created_at
                    && session.metadata.get("created_by_schedule_id") == Some(&id)
                    && session.metadata.get("schedule_run_id") == Some(&chat.run_id)
                    && (session.has_runtime_wait()
                        || native_execution::has_checkpoint(&session, &chat.run_id)?)
                {
                    return Ok(());
                }
            }
            store.abandon_interrupted_chat(&id, &chat).await
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%error, schedule_id = %id, "could not reconcile shared schedule chat");
        }
    }
}

impl ScheduleManager {
    pub fn new(ctx: ScheduleContext) -> Self {
        Self::new_with_shutdown(ctx, CancellationToken::new(), None)
    }

    pub(crate) fn new_with_shutdown(
        ctx: ScheduleContext,
        shutdown: CancellationToken,
        native: Option<(
            Arc<ChildCompletionCoordinator>,
            Arc<RwLock<bamboo_llm::Config>>,
            Arc<bamboo_llm::ProviderRegistry>,
        )>,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<QueuedScheduleRun>(128);
        let update_admission = UntrackedUpdateAdmission::default();
        let scheduled_workflows = Arc::new(Mutex::new(ScheduledWorkflowActivity::default()));
        let ordinary_run_owners = OrdinaryRunOwners::default();
        let native_execution = native.map(|(coordinator, config, registry)| {
            NativeScheduleExecution::new(
                ctx.clone(),
                &coordinator,
                config,
                registry,
                ordinary_run_owners.clone(),
                shutdown.clone(),
            )
        });
        #[cfg(test)]
        let guard_progress = ScheduleGuardObservers::default();

        // Worker: executes jobs sequentially (simple + predictable).
        tokio::spawn({
            let ctx = ctx.clone();
            let ordinary_run_owners = ordinary_run_owners.clone();
            let native_execution = native_execution.clone();
            #[cfg(test)]
            let guard_progress = guard_progress.clone();
            async move {
                recover_shared_chats(&ctx.schedule_store, &ctx.persistence).await;
                while let Some(QueuedScheduleRun {
                    job,
                    mut workflow_work,
                }) = rx.recv().await
                {
                    #[cfg(test)]
                    let progress = {
                        let progress = guard_progress_for_received_job(&guard_progress, &job);
                        progress.at("occurrence_claim_pending");
                        progress
                    };
                    if job.run_config.workflow_target.is_some() {
                        match ctx
                            .schedule_store
                            .start_workflow_occurrence(&job.schedule_id, &job.run_id)
                            .await
                        {
                            Ok(true) => {
                                #[cfg(test)]
                                progress.at("occurrence_claimed");
                            }
                            Ok(false) => {
                                #[cfg(test)]
                                progress.at("occurrence_claim_skipped");
                                confirm_scheduled_workflow(workflow_work);
                                continue;
                            }
                            Err(error) => {
                                #[cfg(test)]
                                progress.at("occurrence_claim_failed");
                                tracing::warn!(%error, run_id = %job.run_id, "scheduled Workflow claim could not be persisted; no dispatch");
                                continue;
                            }
                        }
                    } else {
                        match ctx
                            .schedule_store
                            .start_chat_occurrence(&job.schedule_id, &job.run_id, true)
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => continue,
                            Err(error) => {
                                tracing::warn!(
                                    "failed to mark schedule run started for {} / {}: {}",
                                    job.schedule_id,
                                    job.run_id,
                                    error
                                );
                                if let Err(error) = ctx
                                    .schedule_store
                                    .mark_run_dequeued_without_start(
                                        &job.schedule_id,
                                        &job.run_id,
                                        Some("schedule_start_failed".into()),
                                    )
                                    .await
                                {
                                    tracing::warn!(%error, "failed to persist missed schedule run");
                                }
                                continue;
                            }
                        }
                    }
                    let schedule_id = job.schedule_id.clone();
                    let run_id = job.run_id.clone();
                    let outcome = run_schedule_job_with_owners(
                        ctx.clone(),
                        job,
                        &ordinary_run_owners,
                        native_execution.as_ref(),
                        &mut workflow_work,
                        #[cfg(test)]
                        progress.clone(),
                    )
                    .await;
                    let (status, reason) = match outcome {
                        Ok(ScheduleRunLifecycleResult::Terminal(status)) => (status, None),
                        Ok(ScheduleRunLifecycleResult::BackgroundExecutionInProgress) => continue,
                        Err(error) => {
                            tracing::warn!("schedule job failed: {error}");
                            (ScheduleRunStatus::Failed, Some(error))
                        }
                    };
                    #[cfg(test)]
                    let (pending, failed, published) = if reason.is_some() {
                        (
                            "worker_failure_publish_pending",
                            "worker_failure_publish_failed",
                            "worker_failure_published",
                        )
                    } else {
                        (
                            "worker_terminal_publish_pending",
                            "worker_terminal_publish_failed",
                            "worker_terminal_published",
                        )
                    };
                    #[cfg(test)]
                    progress.at(pending);
                    let publication = if workflow_work.is_some() {
                        ctx.schedule_store
                            .finish_workflow_occurrence(&schedule_id, &run_id, None, status, reason)
                            .await
                    } else {
                        ctx.schedule_store
                            .mark_run_terminal(&schedule_id, &run_id, status, reason)
                            .await
                    };
                    if let Err(error) = publication {
                        #[cfg(test)]
                        progress.at(failed);
                        tracing::warn!(%error, %schedule_id, %run_id, "failed to publish terminal Schedule occurrence");
                    } else {
                        #[cfg(test)]
                        progress.at(published);
                        confirm_scheduled_workflow(workflow_work);
                    }
                }
            }
        });

        let manager = Self {
            tx: tx.downgrade(),
            shutdown,
            schedule_store: ctx.schedule_store,
            update_admission,
            scheduled_workflows,
            ordinary_run_owners,
            agent_runners: ctx.agent_runners,
            native_execution,
            #[cfg(test)]
            guard_progress,
        };
        let ticker_manager = manager.clone();
        let trigger_engine = ctx.trigger_engine;
        tokio::spawn(async move {
            // Only the ticker keeps an idle queue open. A producer owns a
            // sender from admission through handoff, so the worker drains it.
            let _queue_owner = tx;
            let mut ticker = tokio::time::interval(Duration::from_secs(15));
            loop {
                tokio::select! {
                    biased;
                    _ = ticker_manager.shutdown.cancelled() => break,
                    _ = ticker.tick() => {}
                }
                if let Some(native) = &ticker_manager.native_execution {
                    native.reconcile_finished().await;
                }
                ticker_manager
                    .enqueue_due_runs_at(Utc::now(), trigger_engine.as_ref())
                    .await;
            }
        });
        manager
    }

    fn queue_sender(&self) -> Option<mpsc::Sender<QueuedScheduleRun>> {
        let tx = self.tx.upgrade()?;
        (!self.shutdown.is_cancelled() && !tx.is_closed()).then_some(tx)
    }

    async fn enqueue_due_runs_at(&self, now: DateTime<Utc>, trigger_engine: &dyn TriggerEngine) {
        let Some(tx) = self.queue_sender() else {
            return;
        };
        let Some(mut admission) = self.update_admission.try_enter() else {
            return;
        };
        let claimed = match self
            .schedule_store
            .claim_due_runs_with_engine(now, trigger_engine)
            .await
        {
            Ok(claimed) => claimed,
            Err(error) => {
                tracing::warn!("claim_due_runs failed: {error}");
                return;
            }
        };
        // Register the whole batch before releasing the admission fence, even
        // when a queue send has to wait for capacity.
        let queued: Vec<_> = claimed
            .into_iter()
            .map(|claim| QueuedScheduleRun::new(claim.into(), &self.scheduled_workflows))
            .collect();
        if queued.iter().any(|run| run.workflow_work.is_none()) {
            admission.record_dispatch();
        }
        drop(admission);

        for run in queued {
            if let Err(mpsc::error::SendError(rejected)) = tx.send(run).await {
                let reason = Some("schedule manager is not running".to_string());
                let publication = if rejected.workflow_work.is_some() {
                    self.schedule_store
                        .finish_workflow_occurrence(
                            &rejected.job.schedule_id,
                            &rejected.job.run_id,
                            None,
                            ScheduleRunStatus::Missed,
                            reason,
                        )
                        .await
                } else {
                    self.schedule_store
                        .mark_run_dequeued_without_start(
                            &rejected.job.schedule_id,
                            &rejected.job.run_id,
                            reason,
                        )
                        .await
                };
                if publication.is_ok() {
                    confirm_scheduled_workflow(rejected.workflow_work);
                }
            }
        }
    }

    /// Signal an exact current ordinary execution, or acknowledge its
    /// previously accepted signal while its completion hook settles.
    pub(crate) async fn request_ordinary_run_cancel(
        &self,
        schedule_id: &str,
        run_id: &str,
        session_id: &str,
    ) -> bool {
        if self
            .request_live_ordinary_run_cancel(schedule_id, run_id, session_id)
            .await
        {
            return true;
        }
        let Some(native) = &self.native_execution else {
            return false;
        };
        match native
            .cancel_suspended(schedule_id, run_id, session_id)
            .await
        {
            Ok(outcome) => outcome == BackgroundExecStopOutcome::Stopped,
            Err(error) => {
                tracing::warn!(%run_id, %error, "native Schedule stop could not be confirmed");
                false
            }
        }
    }

    async fn request_live_ordinary_run_cancel(
        &self,
        schedule_id: &str,
        run_id: &str,
        session_id: &str,
    ) -> bool {
        let runners = self.agent_runners.read().await;
        let mut owners = self.ordinary_run_owners.lock().unwrap();
        let Some(owner) = owners
            .get_mut(run_id)
            .filter(|owner| owner.schedule_id == schedule_id && owner.session_id == session_id)
        else {
            return false;
        };
        if owner.cancellation_acknowledged {
            return true;
        }
        let Some(runner) = runners.get(session_id).filter(|runner| {
            runner.run_id == owner.execution_run_id
                && matches!(runner.status, AgentStatus::Pending | AgentStatus::Running)
                && !runner.exact_execution_finalized()
        }) else {
            return false;
        };
        runner.cancel_token.cancel();
        owner.cancellation_acknowledged = true;
        true
    }

    #[cfg(test)]
    pub(crate) fn update_admission(&self) -> &UntrackedUpdateAdmission {
        &self.update_admission
    }

    pub(crate) fn try_hold_for_planned_update(&self) -> io::Result<DispatchHold> {
        // Hold the queue's admission fence during this read so no new
        // scheduled Workflow can enter after readiness is observed.
        let hold = self.update_admission.try_hold(
            "Waiting for schedule admission to finish",
            "This Host has dispatched scheduled work without an update checkpoint",
        )?;
        let workflows = self.scheduled_workflows.lock().unwrap();
        if workflows.unconfirmed {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "A scheduled Workflow has an unconfirmed outcome for this update",
            ));
        }
        if workflows.active != 0 {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "Waiting for scheduled Workflows to finish",
            ));
        }
        Ok(hold)
    }

    pub(crate) async fn submit_run_now(
        &self,
        schedule_id: String,
        validated_config: ScheduleRunConfig,
    ) -> Result<Option<ScheduleSubmission>, ScheduleSubmissionError> {
        let mut admission = tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => return Err(ScheduleSubmissionError::QueueClosed),
            admission = self.update_admission.enter() => admission.map_err(|_| ScheduleSubmissionError::UpdatePaused)?,
        };
        let tx = self
            .queue_sender()
            .ok_or(ScheduleSubmissionError::QueueClosed)?;
        let store = self.schedule_store.clone();
        let scheduled_workflows = self.scheduled_workflows.clone();
        // Once admitted, own the durable claim and worker handoff even if
        // the initiating request stops waiting.
        tokio::spawn(async move {
            let Some(claimed) = store
                .create_run_now_if_config(&schedule_id, &validated_config)
                .await?
            else {
                return Ok(None);
            };
            let submission = ScheduleSubmission {
                schedule_id: claimed.schedule_id.clone(),
                run_id: claimed.run_id.clone(),
                enqueued_at: claimed.claimed_at,
            };
            let queued = QueuedScheduleRun::new(claimed.into(), &scheduled_workflows);
            let untracked = queued.workflow_work.is_none();
            if let Err(mpsc::error::SendError(rejected)) = tx.send(queued).await {
                store
                    .discard_unsubmitted_manual_run(&rejected.job.schedule_id, &rejected.job.run_id)
                    .await?;
                confirm_scheduled_workflow(rejected.workflow_work);
                return Err(ScheduleSubmissionError::QueueClosed);
            }
            if untracked {
                admission.record_dispatch();
            }
            Ok(Some(submission))
        })
        .await?
    }

    /// Enqueue an occurrence that the caller has already claimed.
    pub async fn enqueue_run_now(&self, job: ScheduleRunJob) -> Result<(), String> {
        let mut admission = self
            .update_admission
            .enter()
            .await
            .map_err(|error| error.to_string())?;
        // Retain a live sender through handoff. A preclaimed occurrence still
        // needs its dispatch bookkeeping if the worker has already closed.
        let tx = self.queue_sender();
        #[cfg(test)]
        let progress = guard_progress_for_job(&self.guard_progress, &job);
        let queued = QueuedScheduleRun::new(job, &self.scheduled_workflows);
        if queued.workflow_work.is_none() {
            admission.record_dispatch();
        }
        drop(admission);
        let result = tx
            .ok_or_else(|| "schedule manager is not running".to_owned())?
            .send(queued)
            .await
            .map_err(|_| "schedule manager is not running".to_string());
        #[cfg(test)]
        if let Some(progress) = progress.filter(|_| result.is_ok()) {
            progress
                .enqueued
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }
}

/// Maximum length, in characters, of the final-assistant-message excerpt
/// used as a schedule-completion notification body (mirrors
/// `bamboo_notification::policy`'s `RUN_FAILED_BODY_MAX`, which isn't
/// exported for reuse here).
const SCHEDULE_NOTIFY_BODY_MAX: usize = 200;

/// Unicode-safe truncation to at most `max` chars, appending an ellipsis when
/// cut.
fn truncate_chars(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max).collect();
    out.push('…');
    out
}

/// Builds the "Schedule '<name>' completed|failed" notification title.
fn schedule_run_title(schedule_name: &str, success: bool) -> String {
    if success {
        format!("Schedule '{schedule_name}' completed")
    } else {
        format!("Schedule '{schedule_name}' failed")
    }
}

/// Excerpts the most recent non-empty assistant message from `messages`
/// (walking back from the end), truncated to [`SCHEDULE_NOTIFY_BODY_MAX`]
/// chars. This is "cheaply reachable" because the session is already in
/// memory at the point the completion hook runs — no extra fetch or compute.
/// Returns `None` when there is no such message, so the caller can fall back
/// to a run-status string.
fn final_assistant_excerpt(messages: &[Message]) -> Option<String> {
    messages
        .iter()
        .rev()
        .find(|m| matches!(m.role, Role::Assistant) && !m.content.trim().is_empty())
        .map(|m| truncate_chars(m.content.trim(), SCHEDULE_NOTIFY_BODY_MAX))
}

/// Emits a schedule-specific completion/failure notification, enriching the
/// generic `run_completed`/`run_failed` notification the always-on relay
/// (`ensure_notification_relay`, wired in [`run_schedule_job`] below) already
/// produces from the raw `AgentEvent::Complete`/`Error` this run's agent loop
/// emits.
///
/// No-double-fire design: both sources mint through
/// [`bamboo_notification::NotificationService::notify_schedule_run`] /
/// `notify`, which share the SAME dedup key
/// (`bamboo_notification::policy::classify_schedule_run`'s doc comment has
/// the full rationale) within the service's 30s dedup window — so whichever
/// of the two actually reaches the service first "wins" the user-visible
/// copy and the second is silently coalesced. The run can therefore never
/// double-notify its owner; this call is always safe to make unconditionally
/// alongside the relay.
async fn notify_schedule_run_outcome(
    relay: &crate::app_state::session_events::NotificationRelayDeps,
    session_id: &str,
    success: bool,
    title: String,
    body: String,
) {
    let Some(notification) = relay
        .notification_service
        .notify_schedule_run(session_id, success, title, body)
    else {
        // Deduped away by the generic relay-classified notification (or
        // notifications/this category are disabled) — nothing to deliver.
        return;
    };

    // Build the sink payload before `notification` is moved into the
    // broadcast send below (mirrors `ensure_notification_relay`).
    let sink_notification = crate::notify_sinks::SinkNotification::from_event(&notification);

    let tx = relay
        .session_event_senders
        .read()
        .await
        .get(session_id)
        .cloned();
    if let Some(tx) = tx {
        let _ = tx.send(notification);
    }

    if let Some(sink_notification) = sink_notification {
        let has_watcher = relay.session_watchers.has_watcher(session_id);
        let config_snapshot = relay.config.read().await.clone();
        crate::notify_sinks::dispatch_with_hook_admission(
            &config_snapshot,
            has_watcher,
            &sink_notification,
            relay.session_watchers.lifecycle_hook_admission(),
        );
    }
}

fn stage_ordinary_schedule_outcome(
    session: &mut Session,
    outcome: &bamboo_engine::execution::agent_spawn::SessionExecutionOutcome,
) -> ScheduleRunStatus {
    if outcome.cancelled {
        session.add_message(Message::assistant("Scheduled run cancelled.", None));
        ScheduleRunStatus::Cancelled
    } else if outcome.success {
        ScheduleRunStatus::Success
    } else {
        let detail = outcome.error.as_deref().unwrap_or("unknown error");
        session.add_message(Message::assistant(
            format!("❌ Scheduled run failed: {detail}"),
            None,
        ));
        ScheduleRunStatus::Failed
    }
}

fn matches_terminal_marker(session: &Session, run_id: &str, marker: Option<&str>) -> bool {
    use bamboo_domain::{MessagePhase, RootFinalMessageReference};
    let Some(marker) = marker.filter(|s| !s.is_empty()) else {
        return false;
    };
    let answer = if let Some(candidate) = &session.root_final_message_candidate {
        if candidate.run_id != run_id {
            return false;
        }
        session
            .messages
            .iter()
            .rev()
            .find(|message| message.id == candidate.message.message_id)
            .filter(|message| {
                RootFinalMessageReference::capture(message).as_ref() == Some(&candidate.message)
            })
    } else {
        // Older runners may not provide a final-message reference. Only step
        // past trailing context appended by the round hook, never a later turn.
        session.messages.iter().rev().find(|message| {
            !(message.role == Role::System
                && message
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["runtime_kind"] == "hook_context"))
        })
    };
    answer.is_some_and(|message| {
        message.role == Role::Assistant
            && message.phase != Some(MessagePhase::Commentary)
            && message.tool_calls.as_ref().is_none_or(Vec::is_empty)
            && message.content.trim() == marker
    })
}

async fn notify_ordinary_schedule_outcome(
    relay: &crate::app_state::session_events::NotificationRelayDeps,
    schedule_name: &str,
    session_id: &str,
    status: ScheduleRunStatus,
    excerpt: Option<String>,
    stopped: bool,
) {
    if status == ScheduleRunStatus::Cancelled {
        return;
    }
    let success = status == ScheduleRunStatus::Success;
    let title = schedule_run_title(schedule_name, success);
    let body = if stopped {
        "Completion marker matched. The schedule has stopped.".into()
    } else {
        excerpt.unwrap_or_else(|| {
            if success {
                "Run completed.".into()
            } else {
                "Scheduled run failed.".into()
            }
        })
    };
    notify_schedule_run_outcome(relay, session_id, success, title, body).await;
}

#[cfg(test)]
async fn run_schedule_job(
    ctx: ScheduleContext,
    job: ScheduleRunJob,
    progress: Option<Arc<ScheduleGuardProgress>>,
) -> Result<ScheduleRunLifecycleResult, String> {
    run_schedule_job_with_owners(
        ctx,
        job,
        &OrdinaryRunOwners::default(),
        None,
        &mut None,
        progress,
    )
    .await
}

/// An unassigned chat without an explicit or configured default Workspace
/// acquires its own fallback only when the runner enters the first turn.
/// Re-derive it from the exact bound id and check current Project ownership.
/// Never adopt an arbitrary Workspace from the prior transcript.
fn verified_chat_fallback(ctx: &ScheduleContext, prior: &Session) -> Option<String> {
    let saved = prior.workspace_path_meta()?;
    let fallback = ctx.workspace_resolver.preview_session_fallback(&prior.id)?;
    let expected = fallback.canonicalize().ok()?;
    // The first prompt may record the preview before its directory exists
    // (e.g. /var on macOS). Later prompts record its canonical display path.
    if bamboo_config::paths::path_to_display_string(&fallback) != saved
        && bamboo_config::paths::path_to_display_string(&expected) != saved
    {
        return None;
    }
    let validated = crate::project_context::validate_workspace_assignment_with_resolver(
        &ctx.project_store,
        None,
        Some(&saved),
        &ctx.workspace_resolver,
    )
    .ok()??;
    (validated == expected).then_some(saved)
}

async fn reserve_chat_execution(
    ctx: &ScheduleContext,
    session_id: &str,
) -> Option<bamboo_engine::execution::SessionExecutionReservation> {
    let sender = get_or_create_event_sender(&ctx.session_event_senders, session_id).await;
    match reserve_session_execution(
        &ctx.agent,
        &ctx.agent_runners,
        &ctx.session_event_senders,
        session_id,
        &sender,
    )
    .await
    {
        SessionExecutionReserveOutcome::Reserved(reservation) => Some(reservation),
        SessionExecutionReserveOutcome::AlreadyRunning { .. } => None,
    }
}

/// Hooks run outside the storage lock. Commit their staged turn only if the
/// exact durable snapshot is still current, publishing under the same lock.
async fn save_continued_chat(
    ctx: &ScheduleContext,
    owner: Option<bamboo_domain::RootActorRuntimeWrite>,
    expected: &Session,
    candidate: Session,
) -> Result<Session, String> {
    let cache = ctx.sessions_cache.clone();
    let publish: bamboo_domain::RootActorRuntimePublisher = Arc::new(move |saved| {
        cache.insert(
            saved.id.clone(),
            Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
        );
    });
    let bound = owner
        .map(|owner| {
            ctx.persistence
                .bind_root_actor_writer(owner, publish.clone())
        })
        .transpose()
        .map_err(|error| format!("bind scheduled conversation writer: {error}"))?;
    // The standard Host uses the bound startup CAS. Embeddings without a
    // Root actor retain the same serialized snapshot check and publication.
    bound
        .as_ref()
        .unwrap_or(&ctx.persistence)
        .mutate_runtime_session_and_publish(
            &expected.id,
            || None,
            |current| {
                if serde_json::to_value(&*current).map_err(|e| e.to_string())?
                    != serde_json::to_value(expected).map_err(|e| e.to_string())?
                {
                    return Err("scheduled conversation changed during preparation".to_string());
                }
                *current = candidate;
                Ok(())
            },
            |saved| {
                if bound.is_none() {
                    publish(saved);
                }
            },
        )
        .await
        .map_err(|e| format!("failed to append schedule turn: {e}"))??
        .ok_or_else(|| "scheduled conversation deleted during preparation".to_string())
}

async fn run_schedule_job_with_owners(
    ctx: ScheduleContext,
    job: ScheduleRunJob,
    ordinary_run_owners: &OrdinaryRunOwners,
    native_execution: Option<&Arc<NativeScheduleExecution>>,
    workflow_work: &mut Option<ScheduledWorkflowWork>,
    #[cfg(test)] progress: Option<Arc<ScheduleGuardProgress>>,
) -> Result<ScheduleRunLifecycleResult, String> {
    if let Some(status) = super::log_monitor::run_log_monitor(&ctx, &job)
        .await
        .map_err(|error| error.to_string())?
    {
        return Ok(ScheduleRunLifecycleResult::Terminal(status));
    }
    #[cfg(test)]
    progress.at("session_preparation_pending");
    validate_schedule_project_at_fire(&ctx.project_store, &job.run_config)?;
    if job.run_config.workflow_target.is_some() {
        let schedule = ctx
            .schedule_store
            .get_schedule(&job.schedule_id)
            .await
            .ok_or_else(|| "Workflow schedule is unavailable at execution time".to_string())?;
        validate_workflow_schedule_target(&schedule.trigger, &job.run_config)?;
    }
    let mut resolved = (ctx.resolve_run_config)(&job);
    if let Some(error) = resolved.model_error.as_ref() {
        return Err(format!("Configured schedule model is unavailable: {error}"));
    }
    let explicit_workspace = job
        .run_config
        .workspace_path
        .as_deref()
        .map(str::trim)
        .filter(|workspace| !workspace.is_empty());
    let requested_workspace = explicit_workspace.or_else(|| {
        job.run_config
            .project_id
            .is_none()
            .then_some(resolved.workspace_path.as_deref())
            .flatten()
    });
    let final_workspace = crate::project_context::validate_workspace_assignment_with_resolver(
        &ctx.project_store,
        job.run_config.project_id.as_ref(),
        requested_workspace,
        &ctx.workspace_resolver,
    )
    .map_err(|error| format!("validate schedule workspace at execution time: {error}"))?;
    resolved.workspace_path = final_workspace
        .as_deref()
        .map(bamboo_config::paths::path_to_display_string);
    let binding_status = match (
        job.run_config.project_id.as_ref(),
        final_workspace.as_deref(),
    ) {
        (Some(project_id), Some(workspace)) => {
            let workspace = bamboo_config::paths::path_to_display_string(workspace);
            if ctx
                .project_store
                .workspace_owner_for_project(&workspace, Some(project_id))
                .map_err(|error| format!("resolve schedule workspace owner: {error}"))?
                .is_some_and(|owner| owner.id == *project_id)
            {
                bamboo_engine::project_context::WorkspaceBindingStatus::Registered
            } else {
                bamboo_engine::project_context::WorkspaceBindingStatus::Unregistered
            }
        }
        _ => bamboo_engine::project_context::WorkspaceBindingStatus::Unregistered,
    };
    let workspace_source = schedule_workspace_source(&job.run_config);
    // Primary model is required for a schedule run; the roster stores it as
    // `Option<String>`, so recover the owned String once for the checks/logging
    // below (an absent primary is treated as the old empty-string skip).
    let resolved_model = resolved.model_roster.model.clone().unwrap_or_default();

    // If the adapter resolved an empty model, skip the run.
    if resolved_model.trim().is_empty() {
        if job.run_config.workflow_target.is_some() {
            return Err("scheduled Workflow session model is unavailable".to_string());
        }
        tracing::warn!(
            "[schedule:{}] skipping run: resolved model is empty",
            job.schedule_id
        );
        return Ok(ScheduleRunLifecycleResult::Terminal(
            ScheduleRunStatus::Skipped,
        ));
    }

    let requested_model = job
        .run_config
        .model
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| v.to_string());
    let requested_reasoning_effort = job.run_config.reasoning_effort;

    let model_ref = if resolved.model_provider.is_some() && !resolved.model_is_injected {
        let provider = resolved
            .model_roster
            .provider_name
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| "Configured schedule provider is unavailable".to_string())?;
        Some(bamboo_domain::ProviderModelRef::new(
            provider,
            &resolved_model,
        ))
    } else {
        None
    };
    let workspace = final_workspace.as_deref().map(|path| {
        bamboo_engine::session_app::execution_prep::ResolvedExecutionWorkspace {
            path,
            source: workspace_source,
            binding_status,
        }
    });
    use super::store::ChatTarget;
    let target = ctx
        .schedule_store
        .chat_target(&job.schedule_id, &job.run_config)
        .await;
    let shared = matches!(target, ChatTarget::Shared(_));
    let skipped = ScheduleRunLifecycleResult::Terminal(ScheduleRunStatus::Skipped);
    let previous = match target {
        ChatTarget::Busy => return Ok(skipped),
        ChatTarget::Shared(Some(binding)) => ctx
            .persistence
            .inspect_runtime_session_for_response(&binding.session_id, || None)
            .await
            .map_err(|error| format!("load scheduled conversation: {error}"))?
            .filter(|prior| {
                let expected_workspace = resolved
                    .workspace_path
                    .clone()
                    .or_else(|| verified_chat_fallback(&ctx, prior));
                super::session_factory::can_continue(
                    &binding,
                    prior,
                    &job,
                    expected_workspace.as_deref(),
                    &resolved_model,
                    model_ref.as_ref(),
                    resolved.reasoning_effort,
                )
            }),
        _ => None,
    };
    // On continuation, reserve before appending anything. A UI execution,
    // pending approval or suspended background command owns its own turn.
    let (mut session, reserved) = if let Some(prior) = previous.as_ref() {
        if prior.has_runtime_wait() || prior.last_run_status().as_deref() == Some("running") {
            return Ok(skipped);
        }
        let Some(reservation) = reserve_chat_execution(&ctx, &prior.id).await else {
            return Ok(skipped);
        };
        let session = super::session_factory::prepare_schedule_turn(
            prior.clone(),
            &job,
            &resolved.system_prompt,
            &resolved.base_system_prompt,
            workspace,
            resolved.reasoning_effort,
            &ctx.workspace_resolver,
        );
        (session, Some(reservation))
    } else {
        let mut session = super::session_factory::create_schedule_session(
            &job,
            &resolved_model,
            &resolved.system_prompt,
            &resolved.base_system_prompt,
            workspace,
            resolved.reasoning_effort,
            &ctx.workspace_resolver,
        );
        if shared {
            session.title.clone_from(&job.schedule_name);
        }
        if let Some(target) = model_ref.as_ref() {
            bamboo_engine::session_app::provider_model::persist_model_ref(&mut session, target);
        }
        (session, None)
    };
    let session_id = session.id.clone();
    if let Some(config) = ctx.permission_config.as_ref() {
        config.set_session_workspace(session_id.clone(), session.workspace.clone());
        record_bamboo_runtime_permission_metadata(&mut session, config.as_ref())
            .map_err(|error| error.to_string())?;
    }

    let mut prompt_hook_block = None;
    let mut task_message_id = None;
    if let Some(user_index) = session
        .messages
        .iter()
        .rposition(|message| matches!(message.role, Role::User))
    {
        let raw_prompt = session.messages[user_index].content.clone();
        match crate::lifecycle_hooks::apply_user_prompt_submit_hooks(
            &resolved.lifecycle_hooks,
            ctx.app_data_dir.clone(),
            &mut session,
            &raw_prompt,
            None,
        )
        .await
        {
            Ok(prompt) => {
                session.messages[user_index].content = prompt;
                task_message_id = Some(session.messages[user_index].id.clone());
            }
            Err(reason) => {
                session.messages.remove(user_index);
                session.set_last_run_status("error");
                session.set_last_run_error(reason.clone());
                prompt_hook_block = Some(reason);
            }
        }
    }

    let native_execution = native_execution.filter(|_| {
        job.run_config.workflow_target.is_none()
            && ctx
                .agent
                .persistence()
                .root_actor_execution_required(&session)
            && job.run_config.auto_execute
            && resolved.model_provider.is_some()
            && session
                .messages
                .last()
                .is_some_and(|message| message.role == Role::User)
    });
    if let Some(native) = native_execution {
        native
            .capture_policy(&mut session, &job.schedule_name, &resolved)
            .map_err(|error| error.to_string())?;
    }

    // Persist session and index entry.
    #[cfg(test)]
    progress.at("session_save_pending");
    let reserved = if let Some(expected) = previous.as_ref() {
        // A previously activated Root rejects unfenced transcript mutations
        // even after its last run finished. Bind the next writer before append.
        let mut reservation = reserved.expect("continuation reserved before preparation");
        if let Err(error) = reservation.bind_root_actor(&ctx.agent, expected).await {
            reservation.abandon().await;
            return Err(format!("Root schedule execution binding failed: {error}"));
        }
        session =
            match save_continued_chat(&ctx, reservation.root_actor_writer(), expected, session)
                .await
            {
                Ok(saved) => saved,
                Err(error) => {
                    reservation.abandon().await;
                    return Err(error);
                }
            };
        Some(reservation)
    } else {
        ctx.persistence
            .save_runtime_authoritative_flags(&mut session)
            .await
            .map_err(|e| format!("failed to save scheduled session: {e}"))?;
        None
    };
    // Preserve the exact profile that was exposed by the initial save. A later
    // PATCH must win over this run's selected provider before execution starts.
    let scheduled_startup_expected = session.clone();
    #[cfg(test)]
    progress.at("session_bind_pending");
    let binding = if job.run_config.workflow_target.is_some() {
        ctx.schedule_store
            .bind_workflow_occurrence_session(&job.schedule_id, &job.run_id, &session_id)
            .await
    } else {
        ctx.schedule_store
            .bind_chat_run_session(
                &job,
                &session,
                native_execution.is_some(),
                shared,
                task_message_id,
            )
            .await
    };
    let session_bound = match binding {
        Ok(()) => true,
        Err(_) if job.run_config.workflow_target.is_some() => {
            return Err(
                "scheduled Workflow session correlation could not be persisted".to_string(),
            );
        }
        Err(error) if native_execution.is_some() || shared => {
            if let Some(reservation) = reserved {
                reservation.abandon().await;
            }
            return Err(format!("Schedule Session correlation failed: {error}"));
        }
        Err(error) => {
            tracing::warn!(
                "failed to bind session {} to schedule run {} / {}: {}",
                session_id,
                job.schedule_id,
                job.run_id,
                error
            );
            false
        }
    };
    if previous.is_none() {
        ctx.sessions_cache.insert(
            session_id.clone(),
            Arc::new(bamboo_engine::SessionSnapshot::new(session.clone())),
        );
    }
    #[cfg(test)]
    progress.at("session_bound");
    #[cfg(test)]
    startup_test_hooks::pause(&job.run_id, &session_id).await;

    if let Some(reason) = prompt_hook_block {
        if let Some(reservation) = reserved {
            reservation.abandon().await;
        }
        return Err(format!(
            "UserPromptSubmit hook blocked scheduled run: {reason}"
        ));
    }

    if job.run_config.workflow_target.is_some() {
        return dispatch_scheduled_workflow(
            ctx,
            job,
            session_id,
            workflow_work,
            #[cfg(test)]
            progress,
        )
        .await;
    }

    // If no task message (or not configured to execute), we're done.
    let should_execute = job.run_config.auto_execute
        && session
            .messages
            .last()
            .map(|m| matches!(m.role, Role::User))
            .unwrap_or(false);

    tracing::info!(
        "[schedule:{}] prepared session {} (auto_execute={}, model={}, model_source={}, reasoning_effort={}, reasoning_source={})",
        job.schedule_id,
        session_id,
        job.run_config.auto_execute,
        resolved_model,
        if requested_model.is_some() {
            "schedule.run_config.model"
        } else {
            "resolved"
        },
        resolved.reasoning_effort.map(|value| value.as_str()).unwrap_or("none"),
        if requested_reasoning_effort.is_some() {
            "schedule.run_config.reasoning_effort"
        } else {
            "resolved"
        }
    );
    if !should_execute {
        if let Some(reservation) = reserved {
            reservation.abandon().await;
        }
        return Ok(ScheduleRunLifecycleResult::Terminal(
            ScheduleRunStatus::Success,
        ));
    }

    // Model is required by the provider trait; if resolution failed we'd have returned earlier.
    if resolved_model.trim().is_empty() {
        let msg = "resolved model is empty".to_string();
        session.add_message(Message::assistant(format!("❌ {msg}"), None));
        let _ = ctx.persistence.merge_save_runtime(&mut session).await;
        return Err(msg);
    }

    let session_tx = get_or_create_event_sender(&ctx.session_event_senders, &session_id).await;

    // Reserve the shared runner and router before publishing any relay or
    // execution-specific state.
    let mut execution_reservation = match reserved {
        Some(reservation) => reservation,
        None => match reserve_chat_execution(&ctx, &session_id).await {
            Some(reservation) => reservation,
            None => return Ok(skipped),
        },
    };
    if ctx
        .agent
        .persistence()
        .root_actor_execution_required(&session)
        && ctx.root_account_sink.is_none()
    {
        execution_reservation.abandon().await;
        return Err("Root schedule execution requires its Host account sink".into());
    }
    if previous.is_none() {
        if let Err(error) = execution_reservation
            .bind_root_actor(&ctx.agent, &session)
            .await
        {
            execution_reservation.abandon().await;
            return Err(format!("Root schedule execution binding failed: {error}"));
        }
    }
    // Configured Schedule runs must atomically recheck the exact model pair
    // after claiming their Root. Legacy unconfigured injected agents have no
    // configured binding and retain their existing compatibility path.
    if resolved.model_provider.is_some() && !resolved.model_is_injected {
        let saved = match execution_reservation.execution_persistence() {
            Some(persistence) => {
                persistence
                    .save_bound_startup_session(&mut session, &scheduled_startup_expected)
                    .await
            }
            None => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "configured Schedule startup requires a bound Root writer",
            )),
        };
        if let Err(error) = saved {
            execution_reservation.abandon().await;
            return Err(format!(
                "Scheduled startup profile was not committed: {error}"
            ));
        }
    }
    let root_publication = execution_reservation.root_actor_writer().map(|owner| {
        bamboo_engine::events::RootActorEventPublication::new(
            ctx.persistence.storage().clone(),
            ctx.root_account_sink
                .clone()
                .expect("required Root sink checked before binding"),
            owner,
        )
    });

    // Always-on relay (the critical gap this closes): a scheduled/headless
    // run has no SSE/WS client subscribed at start — often ever — so nothing
    // used to spawn a notification relay for it, and approval/clarification/
    // context/completion events for scheduled sessions never classified into
    // notifications. Idempotent (`try_begin_relay`), so this harmlessly races
    // a client that later opens the session's live stream.
    crate::app_state::session_events::ensure_notification_relay(
        &ctx.notification_relay,
        &session_id,
        session_tx.clone(),
    );

    let (mpsc_tx, _forwarder_handle, history_commit_barrier) =
        create_event_forwarder_with_root_actor(
            session_id.clone(),
            execution_reservation.run_id().to_string(),
            session_tx.clone(),
            ctx.agent_runners.clone(),
            ctx.account_feed_inbox.clone(),
            root_publication,
        );

    // Run the agent loop in the background via the single canonical execution
    // path (`spawn_session_execution`), the same one the HTTP execute handler
    // and the child-completion coordinator use. Schedule-specific finalization
    // (marking the run terminal, and writing a visible failure marker) is
    // carried by the `on_complete` hook after the execution result is known
    // and before the session is persisted, so the marker is saved.
    // Unmodified custom contexts retain their roster snapshot. The standard
    // builder's Agent factory replaces this with a live resolver for this run.
    let aux_fast_model = resolved.model_roster.fast_model();
    let aux_fast_provider = resolved.model_roster.fast_model_provider();
    let aux_background_model = resolved.model_roster.background_model();
    let aux_background_provider = resolved.model_roster.background_model_provider();
    let aux_summarization_model = resolved.model_roster.summarization_model();
    let aux_summarization_provider = resolved.model_roster.summarization_model_provider();
    let auxiliary_model_resolver = Arc::new(move || AuxiliaryModelConfig {
        fast_model_name: aux_fast_model.clone(),
        fast_model_provider: aux_fast_provider.clone(),
        background_model_name: aux_background_model.clone(),
        background_model_provider: aux_background_provider.clone(),
        summarization_model_name: aux_summarization_model.clone(),
        summarization_model_provider: aux_summarization_provider.clone(),
        ..Default::default()
    });

    let schedule_store = ctx.schedule_store.clone();
    let schedule_id_for_state = job.schedule_id.clone();
    let run_id_for_state = job.run_id.clone();
    let log_session_id = session_id.clone();
    let schedule_name_for_notify = job.schedule_name.clone();
    let terminal_marker = job.run_config.terminal_marker.clone();
    let execution_run_id = execution_reservation.run_id().to_owned();
    let notification_relay_for_hook = ctx.notification_relay.clone();
    let ordinary_run = if session_bound {
        OrdinaryRunRegistration::new(
            ordinary_run_owners,
            &job,
            &session_id,
            execution_reservation.run_id(),
        )
    } else {
        None
    };

    let (on_complete, bash_resume_hook): (SessionCompletionHook, _) = if let Some(native) =
        native_execution
    {
        let Some(registration) = ordinary_run else {
            execution_reservation.abandon().await;
            return Err("native Schedule has no exact occurrence owner".into());
        };
        let hook = match native.hook() {
            Ok(hook) => hook,
            Err(error) => {
                execution_reservation.abandon().await;
                return Err(error.to_string());
            }
        };
        let (before, after) = native.completion_hooks(registration, hook.clone(), None);
        if let Err(error) = execution_reservation.set_history_committed_hook(after) {
            execution_reservation.abandon().await;
            return Err(error.to_string());
        }
        (before, Some(hook as Arc<dyn bamboo_engine::BashResumeHook>))
    } else {
        let completion: SessionCompletionHook = Box::new(move |outcome, session| {
            Box::pin(async move {
                let _ordinary_run = ordinary_run;
                let status = stage_ordinary_schedule_outcome(session, &outcome);
                let matched = status == ScheduleRunStatus::Success
                    && matches_terminal_marker(
                        session,
                        &execution_run_id,
                        terminal_marker.as_deref(),
                    );
                let stopped = schedule_store
                    .finish_chat_occurrence(&schedule_id_for_state, &run_id_for_state, status, matched)
                    .await.unwrap_or_else(|error| {
                        tracing::warn!(
                            schedule_id = %schedule_id_for_state, run_id = %run_id_for_state,
                            session_id = %log_session_id, %error, "failed to publish schedule outcome"
                        );
                        false
                    });
                notify_ordinary_schedule_outcome(
                    &notification_relay_for_hook,
                    &schedule_name_for_notify,
                    &session.id,
                    status,
                    final_assistant_excerpt(&session.messages),
                    stopped,
                )
                .await;
            })
        });
        (completion, None)
    };

    let agent = match resolved.model_gold_resolver.clone() {
        Some(policy) => Arc::new(ctx.agent.with_composed_gold_target_resolver(policy)),
        None => ctx.agent.clone(),
    };
    spawn_session_execution(SessionExecutionArgs {
        agent,
        session_id,
        session,
        execution_reservation,
        tools_override: Some(ctx.tools.clone()),
        provider_override: resolved.model_provider.clone(),
        model_roster: resolved.model_roster.clone(),
        reasoning_effort: resolved.reasoning_effort,
        reasoning_effort_source: "schedule".to_string(),
        auxiliary_model_resolver: Some(auxiliary_model_resolver),
        // Scheduled runs use the per-run disabled snapshot (#136 lives on the
        // interactive agent path; a scheduled task is a discrete run).
        disabled_filter_resolver: None,
        disabled_tools: None,
        disabled_skill_ids: None,
        selected_skill_ids: None,
        selected_skill_mode: None,
        mpsc_tx,
        history_commit_barrier,
        image_fallback: None,
        gold_config: resolved.gold_config.clone(),
        // Guardian review is not wired into the schedule path for now.
        guardian_config: None,
        guardian_spawner: None,
        bash_resume_hook,
        bash_completion_sink: None,
        app_data_dir: ctx.app_data_dir.clone(),
        // Scheduled runs have no per-request override channel; the
        // config-level default (issue #221) still applies.
        run_budget: None,
        runners: ctx.agent_runners.clone(),
        sessions_cache: ctx.sessions_cache.clone(),
        on_complete: Some(on_complete),
        // Scheduled runs are root sessions — no parent to wake.
        child_completion_handler: None,
    });

    Ok(ScheduleRunLifecycleResult::BackgroundExecutionInProgress)
}

pub(crate) fn validate_workflow_schedule_target(
    trigger: &bamboo_domain::ScheduleTrigger,
    config: &ScheduleRunConfig,
) -> Result<(), String> {
    let Some(target) = config.workflow_target.as_ref() else {
        return Ok(());
    };
    if !matches!(trigger, bamboo_domain::ScheduleTrigger::Once { .. }) || !config.auto_execute {
        return Err("Workflow targets require a Once trigger and auto_execute: true".to_string());
    }
    if config.task_message.is_some() {
        return Err("task_message and workflow_target cannot be configured together".to_string());
    }
    if target.workflow_id.trim().is_empty()
        || target.workflow_id != target.workflow_id.trim()
        || target.revision == 0
    {
        return Err(
            "workflow_target requires a non-empty exact workflow_id and a positive revision"
                .to_string(),
        );
    }
    Ok(())
}

async fn dispatch_scheduled_workflow(
    ctx: ScheduleContext,
    job: ScheduleRunJob,
    session_id: String,
    workflow_work: &mut Option<ScheduledWorkflowWork>,
    #[cfg(test)] progress: Option<Arc<ScheduleGuardProgress>>,
) -> Result<ScheduleRunLifecycleResult, String> {
    let access = ctx
        .workflow_runs
        .clone()
        .ok_or_else(|| "scheduled Workflow admission is unavailable".to_string())?;
    let target = job
        .run_config
        .workflow_target
        .as_ref()
        .expect("Workflow branch checked");
    #[cfg(test)]
    progress.at("workflow_admission_pending");
    let snapshot = match access
        .start_from_schedule(
            &session_id,
            &target.workflow_id,
            target.revision,
            target.args.clone(),
        )
        .await
    {
        Ok(snapshot) => snapshot,
        Err(bamboo_engine::WorkflowRunError::Storage(error)) => {
            #[cfg(test)]
            progress.at("workflow_admission_unknown");
            // Session indexing can fail after engine admission. The existing
            // admission boundary attempts cancellation, but an error cannot
            // certify that no Workflow remains active.
            tracing::warn!(%error, run_id = %job.run_id, "scheduled Workflow admission state is unknown");
            let _ = ctx.schedule_store.note_workflow_unknown(&job.schedule_id, &job.run_id,
                "Workflow admission could not be confirmed; scheduled run remains Running and is not retried".to_string()).await;
            return Ok(ScheduleRunLifecycleResult::BackgroundExecutionInProgress);
        }
        Err(error) => {
            #[cfg(test)]
            progress.at("workflow_admission_rejected");
            tracing::warn!(%error, run_id = %job.run_id, "scheduled Workflow admission failed");
            return Err("scheduled Workflow admission failed".to_string());
        }
    };
    #[cfg(test)]
    progress.at("workflow_correlation_pending");
    if let Err(error) = ctx
        .schedule_store
        .bind_run_workflow(&job.schedule_id, &job.run_id, &snapshot.run_id)
        .await
    {
        #[cfg(test)]
        progress.at("workflow_correlation_failed");
        tracing::warn!(%error, workflow_run_id = %snapshot.run_id, "scheduled Workflow correlation failed after admission");
        // Reuse the existing cancel/readback path. A terminal readback is evidence
        // that no active Workflow is left; failure to confirm keeps this run Running.
        let _ = access
            .cancel_for_session(&session_id, &snapshot.run_id)
            .await;
        if access
            .progress_for_session(&session_id, &snapshot.run_id, u64::MAX)
            .await
            .is_ok_and(|progress| progress.snapshot.status.is_terminal())
            && !access.is_run_active(&snapshot.run_id)
        {
            return Err(format!(
                "Workflow correlation persistence failed; run {} is terminal",
                snapshot.run_id
            ));
        }
        let _ = ctx
            .schedule_store
            .note_workflow_unknown(
                &job.schedule_id,
                &job.run_id,
                format!(
                    "Workflow correlation persistence failed; run {} stop could not be confirmed",
                    snapshot.run_id
                ),
            )
            .await;
        return Ok(ScheduleRunLifecycleResult::BackgroundExecutionInProgress);
    }
    #[cfg(test)]
    progress.at("workflow_correlated");
    let workflow_work = workflow_work.take();
    tokio::spawn(async move {
        loop {
            let was_active = access.is_run_active(&snapshot.run_id);
            #[cfg(test)]
            progress.watch("workflow_terminal_read_pending");
            let workflow_progress = match access
                .progress_for_session(&session_id, &snapshot.run_id, u64::MAX)
                .await
            {
                Ok(progress) => progress,
                Err(error) => {
                    tracing::warn!(%error, workflow_run_id = %snapshot.run_id, "scheduled Workflow terminal state is unknown");
                    #[cfg(test)]
                    progress.watch("workflow_read_failed_note_pending");
                    let _ = ctx
                        .schedule_store
                        .note_workflow_unknown(
                            &job.schedule_id,
                            &job.run_id,
                            "Workflow state is unavailable; scheduled run remains Running"
                                .to_string(),
                        )
                        .await;
                    #[cfg(test)]
                    progress.watch("workflow_read_failed_note_returned");
                    break;
                }
            };
            #[cfg(test)]
            progress.watch("workflow_progress_read_returned");
            let status = match workflow_progress.snapshot.status {
                bamboo_domain::WorkflowRunStatus::Succeeded => Some(ScheduleRunStatus::Success),
                bamboo_domain::WorkflowRunStatus::Failed => Some(ScheduleRunStatus::Failed),
                bamboo_domain::WorkflowRunStatus::Cancelled => Some(ScheduleRunStatus::Cancelled),
                _ => None,
            };
            // A cancelled snapshot can precede the readonly Tool future's
            // return. Preserve overlap accounting until that owner has exited.
            if access.is_run_active(&snapshot.run_id) {
                #[cfg(test)]
                if status.is_some() {
                    progress.watch("workflow_terminal_waiting_for_exit");
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            let Some(status) = status else {
                if was_active {
                    // The read may have preceded the last commit. Reread after
                    // observing exit before treating the outcome as unconfirmed.
                    continue;
                }
                let _ = ctx
                    .schedule_store
                    .note_workflow_unknown(
                        &job.schedule_id,
                        &job.run_id,
                        "Workflow exited without a durable terminal state; scheduled run remains Running"
                            .to_string(),
                    )
                    .await;
                break;
            };
            let reason = (status != ScheduleRunStatus::Success)
                .then(|| format!("Workflow ended with {status:?}"));
            #[cfg(test)]
            progress.watch("workflow_terminal_publish_pending");
            let publication = ctx
                .schedule_store
                .finish_workflow_occurrence(
                    &job.schedule_id,
                    &job.run_id,
                    Some((&session_id, &snapshot.run_id)),
                    status,
                    reason,
                )
                .await;
            if let Err(error) = &publication {
                #[cfg(test)]
                progress.watch("workflow_terminal_publish_failed");
                tracing::warn!(%error, run_id = %job.run_id, "scheduled Workflow terminal outcome could not be persisted");
            } else {
                #[cfg(test)]
                progress.watch("workflow_terminal_published");
            }
            notify_schedule_run_outcome(
                &ctx.notification_relay,
                &session_id,
                status == ScheduleRunStatus::Success,
                schedule_run_title(&job.schedule_name, status == ScheduleRunStatus::Success),
                format!("Workflow ended with {status:?}."),
            )
            .await;
            if publication.is_ok() {
                confirm_scheduled_workflow(workflow_work);
            }
            break;
        }
    });
    Ok(ScheduleRunLifecycleResult::BackgroundExecutionInProgress)
}

fn schedule_workspace_source(
    run_config: &ScheduleRunConfig,
) -> bamboo_engine::project_context::WorkspaceSource {
    if run_config
        .workspace_path
        .as_deref()
        .is_some_and(|workspace| !workspace.trim().is_empty())
    {
        bamboo_engine::project_context::WorkspaceSource::Explicit
    } else if run_config.project_id.is_some() {
        bamboo_engine::project_context::WorkspaceSource::ProjectDefault
    } else {
        bamboo_engine::project_context::WorkspaceSource::Session
    }
}

fn validate_schedule_project_at_fire(
    store: &bamboo_projects::ProjectStore,
    run_config: &ScheduleRunConfig,
) -> Result<(), String> {
    let Some(project_id) = run_config.project_id.as_ref() else {
        return Ok(());
    };
    match store.get(project_id) {
        Ok(project) if project.status == bamboo_domain::ProjectStatus::Active => Ok(()),
        Ok(_) => Err(format!(
            "schedule Project is archived at execution time: {project_id}"
        )),
        Err(error) => Err(format!(
            "schedule Project is unavailable at execution time ({project_id}): {error}"
        )),
    }
}

/// Build a [`ScheduleContext`] with server-specific config resolution.
///
/// Callers should prefer this over constructing `ScheduleContext` directly
/// to ensure the `resolve_run_config` callback correctly reads Config and
/// prompt defaults.
pub fn build_schedule_context(
    base: ScheduleContext,
    config: std::sync::Arc<tokio::sync::RwLock<bamboo_llm::Config>>,
    provider_registry: Arc<bamboo_llm::ProviderRegistry>,
) -> ScheduleContext {
    // Each execution supplies its own roster key to this shared immutable
    // resolver. The Agent clone is scoped to Schedule; the caller's Agent and
    // the public ScheduleContext/ResolvedRunConfig layout remain unchanged.
    let injected_agent = base.agent.clone();
    let schedule_agent = Arc::new(base.agent.with_auxiliary_model_resolver_factory(
        schedule_auxiliary_model_resolver_factory(config.clone(), provider_registry.clone()),
    ));
    ScheduleContext {
        schedule_store: base.schedule_store,
        workflow_runs: base.workflow_runs,
        agent: schedule_agent,
        tools: base.tools,
        permission_config: base.permission_config,
        sessions_cache: base.sessions_cache,
        agent_runners: base.agent_runners,
        session_event_senders: base.session_event_senders,
        account_feed_inbox: base.account_feed_inbox,
        root_account_sink: base.root_account_sink,
        app_data_dir: base.app_data_dir,
        trigger_engine: base.trigger_engine,
        project_store: base.project_store,
        workspace_resolver: base.workspace_resolver,
        persistence: base.persistence,
        notification_relay: base.notification_relay,
        resolve_run_config: std::sync::Arc::new(move |job: &ScheduleRunJob| {
            resolve_run_config_from_config(
                job,
                &config,
                &provider_registry,
                Some(injected_agent.as_ref()),
            )
        }),
    }
}

fn schedule_auxiliary_model_resolver_factory(
    config: Arc<tokio::sync::RwLock<bamboo_llm::Config>>,
    registry: Arc<bamboo_llm::ProviderRegistry>,
) -> Arc<dyn Fn(&str) -> Arc<dyn Fn() -> AuxiliaryModelConfig + Send + Sync> + Send + Sync> {
    Arc::new(move |provider_name| {
        bamboo_engine::model_areas::live_auxiliary_model_resolver(
            config.clone(),
            registry.clone(),
            provider_name.to_string(),
        )
    })
}

#[cfg(test)]
fn schedule_background_model_resolver(
    config: Arc<tokio::sync::RwLock<bamboo_llm::Config>>,
    registry: Arc<bamboo_llm::ProviderRegistry>,
) -> bamboo_engine::runtime::config::BackgroundModelResolver {
    Arc::new(move |provider_name| {
        if provider_name.is_empty() {
            return None;
        }
        config.try_read().ok().and_then(|current| {
            bamboo_engine::model_config_helper::resolve_background_model(
                &current,
                provider_name,
                &registry,
            )
        })
    })
}

fn unconfigured_injected_schedule_provider(
    config: &bamboo_llm::Config,
    registry: &Arc<bamboo_llm::ProviderRegistry>,
    target: &bamboo_domain::ProviderModelRef,
    agent: Option<&bamboo_engine::Agent>,
) -> Result<Option<Arc<dyn bamboo_llm::LLMProvider>>, bamboo_llm::LLMError> {
    let Some(agent) = agent else { return Ok(None) };
    let Some(provider) = agent.legacy_injected_provider_snapshot()? else {
        return Ok(None);
    };
    if !registry.validate_legacy_direct_provider(config, target, &provider, true)? {
        return Ok(None);
    }
    agent.fixed_legacy_injected_provider(&provider)
}

fn resolve_run_config_from_config(
    job: &ScheduleRunJob,
    config: &std::sync::Arc<tokio::sync::RwLock<bamboo_llm::Config>>,
    provider_registry: &Arc<bamboo_llm::ProviderRegistry>,
    injected_agent: Option<&bamboo_engine::Agent>,
) -> ResolvedRunConfig {
    let (config_snapshot, snapshot_error) = match config.try_read() {
        Ok(snapshot) => (snapshot.clone(), None),
        Err(_) => (
            bamboo_llm::Config::default(),
            Some("Live schedule model configuration is temporarily unavailable".to_string()),
        ),
    };

    let requested_model = job
        .run_config
        .model
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| v.to_string());

    let has_requested_model = requested_model.is_some();
    let mut target = requested_model
        .map(|model| {
            bamboo_domain::ProviderModelRef::new(
                config_snapshot.effective_default_provider(),
                model,
            )
        })
        .or_else(|| {
            if let Some(defaults) = config_snapshot.defaults.as_ref() {
                Some(defaults.fast.as_ref().unwrap_or(&defaults.chat).clone())
            } else {
                bamboo_engine::model_config_helper::get_schedule_model_from_config(&config_snapshot)
                    .ok()
                    .map(|model| {
                        bamboo_domain::ProviderModelRef::new(
                            config_snapshot.effective_default_provider(),
                            model,
                        )
                    })
            }
        })
        .filter(|_| snapshot_error.is_none());
    if let (Some(target), Some(effort)) = (target.as_mut(), job.run_config.reasoning_effort) {
        target.reasoning_effort = Some(effort);
    }
    let (model_provider, model_origin, model_error, model_is_injected) = if job
        .run_config
        .workflow_target
        .is_some()
    {
        // Tool-only workflows do not need an admitted model/provider pair.
        (None, None, snapshot_error, false)
    } else {
        match target.as_ref() {
            Some(requested) => match bamboo_engine::model_config_helper::try_resolve_primary_model(
                &config_snapshot,
                provider_registry,
                requested,
            ) {
                Ok(selected) => {
                    target = Some(selected.target);
                    (
                        Some(selected.provider),
                        selected.managed_origin,
                        snapshot_error,
                        false,
                    )
                }
                Err(error) => {
                    // Preserve the explicit Host injection only for an entirely
                    // unconfigured legacy model-only schedule. Never use it to
                    // replace a missing or rejected configured account.
                    let providers = config_snapshot.providers();
                    let legacy_injected = has_requested_model
                        && !config_snapshot.features.provider_model_ref
                        && config_snapshot.defaults.is_none()
                        && config_snapshot.default_provider_instance.is_none()
                        && config_snapshot.provider_instances.is_empty()
                        && config_snapshot.provider == bamboo_llm::Config::default().provider
                        && providers.openai.is_none()
                        && providers.anthropic.is_none()
                        && providers.gemini.is_none()
                        && providers.bodhi.is_none()
                        && providers.extra.is_empty();
                    if legacy_injected && !job.run_config.auto_execute {
                        // A model-only legacy schedule can create an inert
                        // session before any provider has been configured.
                        // No model call or provider binding is claimed here.
                        (None, None, snapshot_error, false)
                    } else if legacy_injected {
                        match unconfigured_injected_schedule_provider(
                            &config_snapshot,
                            provider_registry,
                            requested,
                            injected_agent,
                        ) {
                            Ok(Some(provider)) => (Some(provider), None, None, true),
                            Ok(None) => (None, None, Some(error.to_string()), false),
                            Err(snapshot_error) => {
                                (None, None, Some(snapshot_error.to_string()), false)
                            }
                        }
                    } else {
                        (None, None, Some(error.to_string()), false)
                    }
                }
            },
            None => (None, None, snapshot_error, false),
        }
    };
    let model = target.as_ref().map(|target| target.model.clone());
    let provider_name = Some(
        target
            .as_ref()
            .map(|target| target.provider.clone())
            .unwrap_or_else(|| config_snapshot.effective_default_provider().to_string()),
    );
    let model_gold_resolver = provider_name.as_deref().and_then(|name| {
        crate::app_state::host_gold_origin::managed_selection_resolver(
            config.clone(),
            name,
            model_provider.as_ref(),
            model_origin.as_ref(),
        )
    });
    let provider_type = provider_name.as_deref().and_then(|name| {
        bamboo_engine::model_config_helper::resolve_provider_type(
            &config_snapshot,
            name,
            provider_registry,
        )
    });

    let capability_provider_name = provider_name
        .as_deref()
        .unwrap_or(config_snapshot.effective_default_provider());
    // Auxiliary models are global (config-derived), never session-bound.
    let areas = bamboo_engine::model_areas::resolve_global_area_models(
        &config_snapshot,
        capability_provider_name,
        provider_registry,
    );

    let requested_reasoning_effort = job.run_config.reasoning_effort;
    let reasoning_effort = requested_reasoning_effort.or_else(|| match target.as_ref() {
        Some(target) => target
            .reasoning_effort
            .or_else(|| config_snapshot.reasoning_effort_for_key(&target.provider)),
        None => config_snapshot.get_reasoning_effort(),
    });

    let global_default_prompt =
        bamboo_engine::prompt_defaults::read_global_default_system_prompt_template();
    let base_system_prompt = job
        .run_config
        .system_prompt
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .unwrap_or(global_default_prompt.as_str());

    let workspace_path = job
        .run_config
        .workspace_path
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            config_snapshot
                .get_default_work_area_path()
                .map(|path| bamboo_config::paths::path_to_display_string(&path))
        });

    let enhance_prompt = job
        .run_config
        .enhance_prompt
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());

    let system_prompt = bamboo_engine::context::assemble_system_prompt(
        base_system_prompt,
        enhance_prompt,
        workspace_path.as_deref(),
    );

    let model_roster =
        bamboo_engine::ModelRoster::from_areas(model, provider_name, provider_type, areas);

    ResolvedRunConfig {
        model_roster,
        model_provider,
        model_gold_resolver,
        model_is_injected,
        model_error,
        reasoning_effort,
        gold_config: bamboo_engine::model_config_helper::resolve_gold_config(
            &config_snapshot,
            None,
        ),
        system_prompt,
        base_system_prompt: base_system_prompt.to_string(),
        workspace_path,
        lifecycle_hooks: config_snapshot.lifecycle_hooks.clone(),
    }
}

#[cfg(test)]
mod build_context_tests {

    // The standard builder's factory binds the actual run key even when the
    // current default differs. It also fails closed during config publication.
    #[tokio::test]
    async fn schedule_factory_uses_run_provider_and_live_config() {
        let fixture = crate::background_live_consumer_tests::Fixture::new().await;
        let factory = super::schedule_auxiliary_model_resolver_factory(
            fixture.config.clone(),
            fixture.registry.clone(),
        );
        let a = factory("account-a");
        let b = factory("account-b");
        assert!(a()
            .background_model_provider
            .as_ref()
            .is_some_and(|provider| {
                Arc::ptr_eq(provider, &fixture.registry.get("account-a").unwrap())
            }));
        assert!(b()
            .background_model_provider
            .as_ref()
            .is_some_and(|provider| {
                Arc::ptr_eq(provider, &fixture.registry.get("account-b").unwrap())
            }));
        let mut guard = fixture.config.write().await;
        guard.default_provider_instance = Some("account-b".into());
        let blocked = a();
        assert!(blocked.background_model_provider.is_none());
        assert!(blocked.summarization_model_error.is_some());
        drop(guard);
        assert!(a()
            .background_model_provider
            .as_ref()
            .is_some_and(|provider| {
                Arc::ptr_eq(provider, &fixture.registry.get("account-a").unwrap())
            }));
        fixture.verify_live(a).await;
    }

    // Use the Schedule configuration and background callback builders, then
    // compose their results for the matrix; this is not a whole scheduled run.
    #[tokio::test]
    async fn scheduled_run_legacy_background_rechecks_managed_admission() {
        let fixture = crate::background_live_consumer_tests::Fixture::new().await;
        let resolved =
            resolve_run_config_from_config(&test_job(), &fixture.config, &fixture.registry, None);
        assert_eq!(
            resolved.model_roster.provider_name.as_deref(),
            Some("account-a")
        );
        // The retained legacy background-only helper receives the frozen roster
        // key and is composed with fixed roles for this compatibility matrix.
        // The full live factory and per-run key forwarding are tested separately.
        let fixed = bamboo_engine::AuxiliaryModelConfig {
            fast_model_name: resolved.model_roster.fast_model(),
            fast_model_provider: resolved.model_roster.fast_model_provider(),
            background_model_name: resolved.model_roster.background_model(),
            background_model_provider: resolved.model_roster.background_model_provider(),
            summarization_model_name: resolved.model_roster.summarization_model(),
            summarization_model_provider: resolved.model_roster.summarization_model_provider(),
            ..Default::default()
        };
        let callback = super::schedule_background_model_resolver(
            fixture.config.clone(),
            fixture.registry.clone(),
        );
        let provider = resolved.model_roster.provider_name.unwrap();
        fixture
            .verify(Arc::new(move || {
                let mut models = fixed.clone();
                let background = callback(&provider);
                models.background_model_name =
                    background.as_ref().map(|model| model.model_name.clone());
                models.background_model_provider = background.map(|model| model.provider);
                models
            }))
            .await;
    }
    use super::ScheduleRunJob;
    use super::{
        resolve_run_config_from_config, schedule_workspace_source,
        validate_schedule_project_at_fire,
    };
    use bamboo_config::DefaultsConfig;
    use bamboo_config::{OpenAIConfig, ProviderConfigs};
    use bamboo_domain::{ProviderModelRef, ScheduleRunConfig};
    use bamboo_llm::{Config, ProviderRegistry};
    use std::collections::HashMap;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    macro_rules! test_config {
        (@assign $config:ident, providers, $value:expr) => { *$config.providers_mut() = $value; };
        (@assign $config:ident, memory, $value:expr) => { *$config.memory_mut() = $value; };
        (@assign $config:ident, subagents, $value:expr) => { *$config.subagents_mut() = $value; };
        (@assign $config:ident, $field:ident, $value:expr) => { $config.$field = $value; };
        ($($field:ident: $value:expr),* $(,)?) => {{
            let mut config = Config::default();
            $(test_config!(@assign config, $field, $value);)*
            config
        }};
    }
    fn test_job() -> ScheduleRunJob {
        ScheduleRunJob {
            run_id: "run-1".to_string(),
            schedule_id: "schedule-1".to_string(),
            schedule_name: "nightly".to_string(),
            run_config: ScheduleRunConfig::default(),
            scheduled_for: chrono::Utc::now(),
            claimed_at: chrono::Utc::now(),
            was_catch_up: false,
        }
    }

    #[test]
    fn archived_project_is_rejected_when_persisted_schedule_fires() {
        let dir = tempfile::tempdir().unwrap();
        let store = bamboo_projects::ProjectStore::open(dir.path()).unwrap();
        let project = store.create("Scheduled", None).unwrap();
        let run_config = ScheduleRunConfig {
            project_id: Some(project.id.clone()),
            ..ScheduleRunConfig::default()
        };
        assert!(validate_schedule_project_at_fire(&store, &run_config).is_ok());
        store.archive(&project.id, project.revision).unwrap();
        let error = validate_schedule_project_at_fire(&store, &run_config).unwrap_err();
        assert!(error.contains("archived at execution time"));
    }

    #[test]
    fn schedule_workspace_source_matrix_is_explicit_project_default_or_session() {
        let explicit = ScheduleRunConfig {
            workspace_path: Some(" /tmp/explicit ".to_string()),
            ..ScheduleRunConfig::default()
        };
        assert_eq!(
            schedule_workspace_source(&explicit),
            bamboo_engine::project_context::WorkspaceSource::Explicit
        );

        let assigned = ScheduleRunConfig {
            project_id: Some("project-schedule-source".parse().unwrap()),
            ..ScheduleRunConfig::default()
        };
        assert_eq!(
            schedule_workspace_source(&assigned),
            bamboo_engine::project_context::WorkspaceSource::ProjectDefault
        );

        assert_eq!(
            schedule_workspace_source(&ScheduleRunConfig::default()),
            bamboo_engine::project_context::WorkspaceSource::Session
        );
    }

    #[test]
    fn resolve_run_config_from_config_prefers_fast_model() {
        let config = test_config! {
            provider: "openai".to_string(),
            defaults: None,
            features: bamboo_config::FeatureFlags {
                provider_model_ref: false,
                ..Default::default()
            },
            providers: ProviderConfigs {
                openai: Some(OpenAIConfig {
                    api_key: "test".to_string(),
                    api_key_from_env: false,
                    api_key_encrypted: None,
                    credential_ref: None,
                    base_url: None,
                    model: Some("gpt-4o".to_string()),
                    fast_model: Some("gpt-4o-mini".to_string()),
                    vision_model: None,
                    reasoning_effort: None,
                    responses_only_models: vec![],
                    request_overrides: None,
                    extra: Default::default(),
                }),
                ..ProviderConfigs::default()
            },
        };

        let registry = Arc::new(ProviderRegistry::new(
            Default::default(),
            "openai".to_string(),
        ));
        let resolved = resolve_run_config_from_config(
            &test_job(),
            &Arc::new(RwLock::new(config)),
            &registry,
            None,
        );
        assert_eq!(resolved.model_roster.model.as_deref(), Some("gpt-4o-mini"));
    }

    #[test]
    fn resolve_run_config_from_config_falls_back_to_default_model_when_fast_missing() {
        let config = test_config! {
            provider: "openai".to_string(),
            defaults: Some(DefaultsConfig {
                chat: ProviderModelRef::new("openai", "gpt-chat"),
                fast: None,
                task_summary: None,
                vision: None,
                memory_background: None,
                planning: None,
                search: None,
                code_review: None,
                work_review: None,
                sub_agent: None,
                subagent_models: HashMap::new(),
            }),
            features: bamboo_config::FeatureFlags {
                provider_model_ref: true,
                ..Default::default()
            },
            providers: ProviderConfigs::default(),
        };

        let registry = Arc::new(ProviderRegistry::new(
            Default::default(),
            "openai".to_string(),
        ));
        let resolved = resolve_run_config_from_config(
            &test_job(),
            &Arc::new(RwLock::new(config)),
            &registry,
            None,
        );
        assert_eq!(resolved.model_roster.model.as_deref(), Some("gpt-chat"));
    }

    #[test]
    fn resolve_run_config_from_config_snapshots_lifecycle_hooks_for_scheduled_runs() {
        let lifecycle_hooks = bamboo_config::LifecycleHooksConfig {
            enabled: true,
            session_start: vec![bamboo_config::LifecycleHookGroup {
                enabled: true,
                matcher: None,
                hooks: vec![bamboo_config::LifecycleHookHandler::command(
                    "printf schedule-start",
                    bamboo_config::DEFAULT_LIFECYCLE_HOOK_TIMEOUT_MS,
                )],
            }],
            ..Default::default()
        };
        let config = test_config! {
            lifecycle_hooks: lifecycle_hooks.clone(),
        };
        let registry = Arc::new(ProviderRegistry::new(
            Default::default(),
            "openai".to_string(),
        ));

        let resolved = resolve_run_config_from_config(
            &test_job(),
            &Arc::new(RwLock::new(config)),
            &registry,
            None,
        );

        assert_eq!(resolved.lifecycle_hooks, lifecycle_hooks);
    }
}

#[cfg(test)]
#[path = "model_routing_tests.rs"]
mod model_routing_tests;

#[cfg(test)]
#[path = "ordinary_cancel_tests.rs"]
mod ordinary_cancel_tests;

#[cfg(test)]
mod notify_outcome_tests {
    use super::*;
    use crate::app_state::session_events::NotificationRelayDeps;
    use crate::app_state::watchers::SessionWatchers;
    use std::collections::HashMap;
    use std::time::Duration;
    use tokio::sync::RwLock as TokioRwLock;

    fn relay_deps() -> (NotificationRelayDeps, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let notification_service = Arc::new(bamboo_notification::NotificationService::new(
            dir.path().join("prefs.json"),
        ));
        let deps = NotificationRelayDeps {
            notification_service,
            session_event_senders: Arc::new(TokioRwLock::new(HashMap::new())),
            session_watchers: SessionWatchers::new(),
            config: Arc::new(TokioRwLock::new(bamboo_llm::Config::default())),
        };
        (deps, dir)
    }

    #[test]
    fn truncate_chars_appends_ellipsis_only_when_cut() {
        assert_eq!(truncate_chars("short", 10), "short");
        let truncated = truncate_chars(&"x".repeat(300), SCHEDULE_NOTIFY_BODY_MAX);
        assert_eq!(truncated.chars().count(), SCHEDULE_NOTIFY_BODY_MAX + 1);
        assert!(truncated.ends_with('…'));
    }

    #[test]
    fn schedule_run_title_names_the_schedule_and_outcome() {
        assert_eq!(
            schedule_run_title("nightly", true),
            "Schedule 'nightly' completed"
        );
        assert_eq!(
            schedule_run_title("nightly", false),
            "Schedule 'nightly' failed"
        );
    }

    #[test]
    fn terminal_marker_requires_the_entire_final_assistant_reply() {
        let marker = Some("ALL_DONE: yes");
        let mut session = Session::new("marker", "model");
        let matches = |s: &Session| matches_terminal_marker(s, "run", marker);
        session.add_message(Message::user("ALL_DONE: yes"));
        assert!(!matches(&session));
        let mut answer = Message::assistant(" ALL_DONE: yes\n", None);
        answer.phase = Some(bamboo_domain::MessagePhase::Commentary);
        session.add_message(answer);
        assert!(!matches(&session));
        let mut answer = Message::assistant(" ALL_DONE: yes\n", None);
        answer.phase = Some(bamboo_domain::MessagePhase::FinalAnswer);
        let reference = bamboo_domain::RootFinalMessageReference::capture(&answer).unwrap();
        session.add_message(answer);
        assert!(matches(&session));
        assert!(!matches_terminal_marker(&session, "run", None));
        let mut hook = Message::system("AfterRound");
        hook.metadata = Some(serde_json::json!({"runtime_kind":"hook_context"}));
        session.add_message(hook);
        assert!(matches(&session));
        session.root_final_message_candidate =
            Some(Box::new(bamboo_domain::RootFinalMessageCandidate {
                run_id: "run".into(),
                message: reference,
            }));
        assert!(matches(&session));
        assert!(!matches_terminal_marker(&session, "other", marker));
        session.root_final_message_candidate = None;
        for text in [
            "",
            "not ALL_DONE: yes",
            "ALL_DONE: yes\nbut still waiting",
            "all_done: yes",
        ] {
            session.add_message(Message::assistant(text, None));
            assert!(!matches(&session));
        }
    }

    #[test]
    fn final_assistant_excerpt_finds_the_last_non_empty_assistant_message() {
        let messages = vec![
            Message::user("hi"),
            Message::assistant("first reply", None),
            Message::assistant("   ", None), // blank — skipped
            Message::assistant("final reply", None),
        ];
        assert_eq!(
            final_assistant_excerpt(&messages).as_deref(),
            Some("final reply")
        );
    }

    #[test]
    fn final_assistant_excerpt_truncates_long_content() {
        let long = "x".repeat(300);
        let messages = vec![Message::assistant(long, None)];
        let excerpt = final_assistant_excerpt(&messages).unwrap();
        assert_eq!(excerpt.chars().count(), SCHEDULE_NOTIFY_BODY_MAX + 1);
        assert!(excerpt.ends_with('…'));
    }

    #[test]
    fn final_assistant_excerpt_none_when_no_assistant_message() {
        let messages = vec![Message::user("hi")];
        assert!(final_assistant_excerpt(&messages).is_none());
    }

    /// The manager-level no-double-fire guarantee, exercised through
    /// [`notify_schedule_run_outcome`] itself (not just the underlying
    /// `NotificationService` primitive it wraps): the generic relay path
    /// (raw `AgentEvent::Complete`, classified via
    /// `NotificationService::notify`) firing FIRST must dedup away a
    /// subsequent schedule-level enrichment call for the same session — the
    /// scenario `ensure_notification_relay` (spawned before
    /// `spawn_session_execution` in `run_schedule_job`) races against this
    /// hook.
    #[tokio::test]
    async fn notify_schedule_run_outcome_is_deduped_by_a_prior_generic_complete() {
        let (deps, _dir) = relay_deps();
        let (tx, mut rx) = broadcast::channel(16);
        deps.session_event_senders
            .write()
            .await
            .insert("sess-1".to_string(), tx.clone());

        // Simulate the always-on relay having already classified the raw
        // AgentEvent::Complete for this session (inserts the shared dedup
        // key into the service's window).
        let relay_fired = deps.notification_service.notify(
            "sess-1",
            &AgentEvent::Complete {
                usage: bamboo_agent_core::TokenUsage {
                    prompt_tokens: 1,
                    completion_tokens: 1,
                    total_tokens: 2,
                },
            },
        );
        assert!(relay_fired.is_some());

        notify_schedule_run_outcome(
            &deps,
            "sess-1",
            true,
            "Schedule 'nightly' completed".to_string(),
            "All done.".to_string(),
        )
        .await;

        // The manager-level call was deduped — it must not have broadcast a
        // second notification onto the session channel.
        let outcome = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
        assert!(
            outcome.is_err(),
            "deduped schedule-level notification must not broadcast a second event"
        );
    }

    /// Same guarantee, exercised in the opposite call order: the
    /// schedule-level enrichment fires first and wins; a subsequent generic
    /// relay classification for the same raw event is what gets deduped.
    #[tokio::test]
    async fn notify_schedule_run_outcome_first_dedups_a_later_generic_complete() {
        let (deps, _dir) = relay_deps();

        notify_schedule_run_outcome(
            &deps,
            "sess-2",
            true,
            "Schedule 'nightly' completed".to_string(),
            "All done.".to_string(),
        )
        .await;

        let relay_fired = deps.notification_service.notify(
            "sess-2",
            &AgentEvent::Complete {
                usage: bamboo_agent_core::TokenUsage {
                    prompt_tokens: 1,
                    completion_tokens: 1,
                    total_tokens: 2,
                },
            },
        );
        assert!(
            relay_fired.is_none(),
            "the later generic classification must be deduped away"
        );
    }
}

#[cfg(test)]
mod scheduled_workflow_tests {
    use super::*;
    use actix_web::{
        http::{header, StatusCode},
        test, web, App,
    };
    use async_trait::async_trait;
    use bamboo_agent_core::tools::{
        ToolCall, ToolExecutionContext, ToolOutcome, ToolResult, ToolSchema,
    };
    use bamboo_domain::{ScheduleTrigger, WorkflowRunStatus};
    use bamboo_llm::{LLMError, LLMProvider, LLMStream};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Semaphore;

    #[derive(Default)]
    struct NoWorkflowProvider {
        calls: AtomicUsize,
    }
    #[async_trait]
    impl LLMProvider for NoWorkflowProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, LLMError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(LLMError::Api(
                "Workflow schedules must not invoke the provider".into(),
            ))
        }
    }

    struct GatedReadonlyTools {
        inner: Arc<dyn ToolExecutor>,
        calls: AtomicUsize,
        entered: Semaphore,
        release: Semaphore,
    }
    #[async_trait]
    impl ToolExecutor for GatedReadonlyTools {
        async fn execute(
            &self,
            call: &ToolCall,
        ) -> bamboo_agent_core::tools::executor::Result<ToolResult> {
            self.inner.execute(call).await
        }
        async fn execute_with_context_outcome(
            &self,
            call: &ToolCall,
            context: ToolExecutionContext<'_>,
        ) -> bamboo_agent_core::tools::executor::Result<ToolOutcome> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            self.inner.execute_with_context_outcome(call, context).await
        }
        async fn check_permissions_for(
            &self,
            call: &ToolCall,
            context: &ToolExecutionContext<'_>,
        ) -> bamboo_agent_core::tools::executor::Result<Option<ToolOutcome>> {
            self.inner.check_permissions_for(call, context).await
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            self.inner.list_tools()
        }
    }

    async fn fixture() -> (
        tempfile::TempDir,
        web::Data<crate::AppState>,
        Arc<NoWorkflowProvider>,
        Arc<GatedReadonlyTools>,
    ) {
        fixture_for_host(false).await
    }

    async fn fixture_for_host(
        managed_update: bool,
    ) -> (
        tempfile::TempDir,
        web::Data<crate::AppState>,
        Arc<NoWorkflowProvider>,
        Arc<GatedReadonlyTools>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("skills/read-once");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("SKILL.md"),
            "---\nname: read-once\ndescription: Read a scheduled file\n---\nRead only.\n",
        )
        .unwrap();
        std::fs::write(
            root.join("workflow.yaml"),
            r#"workflow_schema: 1
id: read-once
revision: 7
invocation_policy: {explicit: true, automatic: true}
input_schema:
  type: object
  required: [file_path]
  additionalProperties: false
  properties:
    file_path: {type: string}
steps:
  - id: inspect
    type: tool
    tool: Read
    args: {from: args, pointer: ""}
    capabilities: [read]
plan: {type: step, step: inspect}
budgets:
  max_concurrency: 1
  max_agents: 0
  max_steps: 2
  max_retries: 0
  max_nesting_depth: 1
  wall_time_ms: 10000
"#,
        )
        .unwrap();
        let original = std::fs::read_to_string(root.join("workflow.yaml")).unwrap();
        for (id, yaml) in [
            (
                "policy-denied",
                original.replace("automatic: true", "automatic: false"),
            ),
            (
                "unsupported-plan",
                original.replace(
                    "plan: {type: step, step: inspect}",
                    "plan: {type: parallel, nodes: [{type: step, step: inspect}]}",
                ),
            ),
            (
                "forbidden-tool",
                original.replace("tool: Read", "tool: Bash"),
            ),
        ] {
            let target_root = dir.path().join("skills").join(id);
            std::fs::create_dir_all(&target_root).unwrap();
            std::fs::write(
                target_root.join("SKILL.md"),
                format!("---\nname: {id}\ndescription: Workflow denial fixture\n---\nFixture.\n"),
            )
            .unwrap();
            std::fs::write(
                target_root.join("workflow.yaml"),
                yaml.replace("id: read-once", &format!("id: {id}")),
            )
            .unwrap();
        }
        let provider = Arc::new(NoWorkflowProvider::default());
        let config = bamboo_llm::Config::default();
        let mut state = if managed_update {
            crate::AppState::new_with_provider_for_managed_update_test(
                dir.path().to_path_buf(),
                config,
                provider.clone(),
            )
            .await
        } else {
            crate::AppState::new_with_provider(dir.path().to_path_buf(), config, provider.clone())
                .await
        }
        .unwrap();
        let tools = Arc::new(GatedReadonlyTools {
            inner: state.tool_factory.get(crate::tools::ToolSurface::Root),
            calls: AtomicUsize::new(0),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        if managed_update {
            let mut schedule = context(&state, state.schedule_store.clone(), tools.clone()).await;
            // Keep the Host's status routes and the Schedule worker on the
            // same real engine while the fixture controls physical Tool exit.
            state.workflow_runs = schedule.workflow_runs.take().unwrap().with_project_scope(
                state.project_store.clone(),
                state.workspace_resolver.clone(),
            );
            schedule.workflow_runs = Some(state.workflow_runs.clone());
            state.schedule_manager = Arc::new(ScheduleManager::new_with_shutdown(
                schedule,
                state.mcp_proxy_shutdown.clone(),
                None,
            ));
        }
        (dir, web::Data::new(state), provider, tools)
    }

    async fn context(
        state: &crate::AppState,
        store: Arc<ScheduleStore>,
        tools: Arc<GatedReadonlyTools>,
    ) -> ScheduleContext {
        let access = crate::workflow::WorkflowRunAccess::new_with_permission_config(
            &state.app_data_dir,
            tools.clone(),
            state.skill_manager.clone(),
            state.session_repo.clone(),
            state.permission_checker.permission_config(),
        )
        .await
        .unwrap();
        let base = ScheduleContext {
            schedule_store: store,
            workflow_runs: Some(access),
            agent: state.agent.clone(),
            persistence: state.persistence.clone(),
            tools,
            permission_config: state.permission_checker.permission_config(),
            sessions_cache: state.sessions.clone(),
            agent_runners: state.agent_runners.clone(),
            session_event_senders: state.session_event_senders.clone(),
            account_feed_inbox: Some(state.account_sink.inbox()),
            root_account_sink: Some(state.account_sink.clone()),
            app_data_dir: None,
            trigger_engine: super::super::default_trigger_engine(),
            project_store: state.project_store.clone(),
            workspace_resolver: state.workspace_resolver.clone(),
            notification_relay: state.notification_relay_deps(),
            resolve_run_config: Arc::new(|_| unreachable!()),
        };
        build_schedule_context(base, state.config.clone(), state.provider_registry.clone())
    }

    fn job(claim: &ClaimedScheduleRun) -> ScheduleRunJob {
        ScheduleRunJob {
            run_id: claim.run_id.clone(),
            schedule_id: claim.schedule_id.clone(),
            schedule_name: claim.schedule_name.clone(),
            run_config: claim.run_config.clone(),
            scheduled_for: claim.scheduled_for,
            claimed_at: claim.claimed_at,
            was_catch_up: claim.was_catch_up,
        }
    }
    #[derive(Clone, Copy)]
    struct GuardRecord {
        status: ScheduleRunStatus,
        session_present: bool,
        workflow_present: bool,
    }

    impl From<&bamboo_domain::ScheduleRunRecord> for GuardRecord {
        fn from(record: &bamboo_domain::ScheduleRunRecord) -> Self {
            Self {
                status: record.status,
                session_present: record.session_id.is_some(),
                workflow_present: record.workflow_run_id.is_some(),
            }
        }
    }

    fn guard_metadata(
        progress: &ScheduleGuardProgress,
        case: usize,
        tool_calls: usize,
        provider_calls: usize,
        last_record: Option<GuardRecord>,
        poll_pending: Option<bool>,
    ) -> String {
        format!(
            "case={case} {} fixture_tool_calls={tool_calls} fixture_provider_calls={provider_calls} last_status={:?} session_present={:?} workflow_present={:?} terminal_poll_pending={poll_pending:?}",
            progress.metadata(),
            last_record.map(|record| record.status),
            last_record.map(|record| record.session_present),
            last_record.map(|record| record.workflow_present),
        )
    }

    struct WorkflowGuard {
        progress: Arc<ScheduleGuardProgress>,
        provider: Arc<NoWorkflowProvider>,
        tools: Arc<GatedReadonlyTools>,
        case: usize,
    }

    impl WorkflowGuard {
        fn new(
            manager: &ScheduleManager,
            run_id: &str,
            provider: &Arc<NoWorkflowProvider>,
            tools: &Arc<GatedReadonlyTools>,
            case: usize,
        ) -> Self {
            let progress = Arc::new(ScheduleGuardProgress::default());
            manager
                .guard_progress
                .lock()
                .unwrap()
                .insert(run_id.to_owned(), progress.clone());
            Self {
                progress,
                provider: provider.clone(),
                tools: tools.clone(),
                case,
            }
        }

        fn failed(
            &self,
            guard: &'static str,
            last_record: Option<GuardRecord>,
            poll_pending: Option<bool>,
        ) -> ! {
            // Fixed vocabulary, existing counters, and presence booleans only.
            // No IDs, paths, arguments, errors, or record/user content.
            panic!(
                "scheduled Workflow guard={guard} {}",
                guard_metadata(
                    &self.progress,
                    self.case,
                    self.tools.calls.load(Ordering::SeqCst),
                    self.provider.calls.load(Ordering::SeqCst),
                    last_record,
                    poll_pending,
                ),
            );
        }
    }

    async fn terminal(
        store: &ScheduleStore,
        run_id: &str,
        guard: &WorkflowGuard,
    ) -> bamboo_domain::ScheduleRunRecord {
        let mut last_record = None;
        let mut poll_pending = false;
        let result = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                poll_pending = true;
                let record = store.get_run_record(run_id).await.unwrap();
                poll_pending = false;
                last_record = Some(GuardRecord::from(&record));
                if record.status.is_terminal() {
                    break record;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        result.unwrap_or_else(|_| guard.failed("terminal", last_record, Some(poll_pending)))
    }

    async fn held_workflow_occurrence(
        store: &ScheduleStore,
        run_id: &str,
        guard: &WorkflowGuard,
    ) -> bamboo_domain::ScheduleRunRecord {
        tokio::time::timeout(Duration::from_secs(30), guard.tools.entered.acquire())
            .await
            .unwrap_or_else(|_| guard.failed("readonly_tool_entry", None, None))
            .unwrap()
            .forget();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let record = store.get_run_record(run_id).await.unwrap();
                if record.workflow_run_id.is_some() {
                    break record;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| guard.failed("workflow_correlation", None, None))
    }

    // Focused safety regression: exercises the real non-Workflow Schedule run
    // with two isolated config-managed OpenAI-compatible loopback endpoints.
    #[tokio::test]
    async fn scheduled_gold_stays_with_accepted_main_origin_after_swap() {
        use bamboo_domain::ProviderModelRef;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let a = MockServer::start().await;
        let b = MockServer::start().await;
        Mock::given(method("POST")).and(path("/chat/completions"))
            .respond_with(move |request: &wiremock::Request| {
                let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
                let model = body["model"].as_str().unwrap();
                let delta = match model {
                    "main-a" => serde_json::json!({"content":"synthetic answer"}),
                    "only-a-gold" => serde_json::json!({"tool_calls":[{"index":0,
                        "id":"fixture-gold","type":"function","function":{
                            "name":"report_gold_evaluation","arguments":
                            "{\"decision\":\"achieved\",\"confidence\":\"high\",\"reasoning\":\"synthetic\",\"missing_information\":[]}"}}]}),
                    other => panic!("unexpected synthetic model {other}"),
                };
                let frame = serde_json::json!({"id":"fixture","object":"chat.completion.chunk","created":0,
                    "model":model,"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
                let response = ResponseTemplate::new(200).insert_header("content-type", "text/event-stream")
                    .set_body_string(format!("data: {frame}\n\ndata: [DONE]\n\n"));
                if model == "main-a" { response.set_delay(Duration::from_secs(4)) } else { response }
            }).mount(&a).await;
        // Auth rejection is deliberate: observe the incorrectly dispatched
        // request without allowing additional model work or retries.
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ResponseTemplate::new(401).set_body_string("synthetic refusal"))
            .mount(&b)
            .await;

        let (dir, state, _fixture_provider, tools) = fixture().await;
        let mut config = state.config.read().await.clone();
        config.provider = "account-a".into();
        config.default_provider_instance = Some("account-a".into());
        config.http_proxy = "http://127.0.0.1:9".into();
        config.https_proxy.clear();
        config.proxy_auth = None;
        config.provider_instances.clear();
        for (name, model, admitted, endpoint) in [
            (
                "account-a",
                "main-a",
                json!(["main-a", "only-a-gold"]),
                a.uri(),
            ),
            ("account-b", "main-b", json!(["main-b"]), b.uri()),
        ] {
            config.provider_instances.insert(
                name.into(),
                serde_json::from_value(json!({
                    "provider_type":"openai", "enabled":true, "api_key":"synthetic-only",
                    "base_url":endpoint, "model":model, "runtime_models":admitted
                }))
                .unwrap(),
            );
        }
        config.extra.insert(
            "gold".into(),
            json!({"enabled":true,
            "auto_continue_enabled":true,"goal":"synthetic scheduled goal",
            "model_name":"only-a-gold", "max_auto_continuations":1}),
        );
        state
            .provider_registry
            .reload_from_config(&config, dir.path().to_path_buf())
            .await
            .unwrap();
        let main_a = state
            .provider_registry
            .provider_for_configured_model(&config, &ProviderModelRef::new("account-a", "main-a"))
            .unwrap();
        assert!(state
            .provider_registry
            .provider_for_configured_model(
                &config,
                &ProviderModelRef::new("account-a", "only-a-gold")
            )
            .is_ok());
        assert!(state
            .provider_registry
            .provider_for_configured_model(
                &config,
                &ProviderModelRef::new("account-b", "only-a-gold")
            )
            .is_err());
        *state.config.write().await = config;
        *state.provider.write().await = main_a;
        let mut ctx = context(&state, state.schedule_store.clone(), tools).await;
        ctx.agent = Arc::new(ctx.agent.with_host_gold_origin_resolver(
            crate::app_state::host_gold_origin::origin_resolver(
                state.provider_registry.clone(),
                state.initial_injected_provider.clone(),
            ),
        ));
        let run_config: ScheduleRunConfig = serde_json::from_value(json!({
            "auto_execute":true,"model":"main-a","task_message":"synthetic scheduled task"
        }))
        .unwrap();
        let schedule = state
            .schedule_store
            .create_schedule(
                "Gold witness".into(),
                ScheduleTrigger::Once {
                    at: Utc::now() + chrono::Duration::hours(1),
                },
                true,
                run_config,
            )
            .await
            .unwrap();
        let claim = state
            .schedule_store
            .create_run_now(&schedule.id)
            .await
            .unwrap()
            .unwrap();
        let started = run_schedule_job(ctx, job(&claim), None).await.unwrap();
        assert!(matches!(
            started,
            ScheduleRunLifecycleResult::BackgroundExecutionInProgress
        ));

        let is_generation = |request: &wiremock::Request| {
            request.method.as_str() == "POST" && request.url.path() == "/chat/completions"
        };
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if a.received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .any(is_generation)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("managed A main request did not arrive");
        // Reproduce the provider-lock publication step of a reload while A's
        // response remains delayed; no configuration or network is external.
        *state.provider.write().await = state.provider_registry.get("account-b").unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if a.received_requests().await.unwrap().iter().any(|request| {
                    is_generation(request)
                        && serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()
                            ["model"]
                            == "only-a-gold"
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the captured account A did not receive Gold");
        let terminal = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let record = state
                    .schedule_store
                    .get_run_record(&claim.run_id)
                    .await
                    .unwrap();
                if record.status.is_terminal() {
                    break record;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("scheduled run did not reach a terminal state");
        assert_eq!(terminal.status, ScheduleRunStatus::Success);
        let seen_b = b.received_requests().await.unwrap();
        assert!(
            !seen_b.iter().any(|request| {
                is_generation(request)
                    && serde_json::from_slice::<serde_json::Value>(&request.body).unwrap()["model"]
                        == "only-a-gold"
            }),
            "Gold must never be sent to B"
        );
    }

    mod guard_metadata_tests {
        use super::{
            guard_metadata, guard_progress_for_job, guard_progress_for_received_job,
            ObserveScheduleGuard, ScheduleGuardObservers, ScheduleGuardProgress, ScheduleRunJob,
        };
        use chrono::Utc;
        use serde_json::json;
        use std::sync::Arc;

        #[test]
        fn non_workflow_jobs_do_not_read_the_observer_map() {
            let observers = ScheduleGuardObservers::default();
            let progress = Arc::new(ScheduleGuardProgress::default());
            let at = Utc::now();
            let mut job = ScheduleRunJob {
                run_id: "observed-run".into(),
                schedule_id: "fixture-schedule".into(),
                schedule_name: "fixture".into(),
                run_config: serde_json::from_value(json!({"auto_execute": true})).unwrap(),
                scheduled_for: at,
                claimed_at: at,
                was_catch_up: false,
            };
            observers
                .lock()
                .unwrap()
                .insert(job.run_id.clone(), progress.clone());
            assert!(guard_progress_for_job(&observers, &job).is_none());
            job.run_config = serde_json::from_value(json!({
                "auto_execute": true,
                "workflow_target": {"workflow_id": "fixture", "revision": 1, "args": {}}
            }))
            .unwrap();
            assert!(Arc::ptr_eq(
                &guard_progress_for_job(&observers, &job).unwrap(),
                &progress
            ));

            // A poisoned map would panic if this Agent job inspected it. This
            // proves the fast path without a wait or a competing test thread.
            let poison = std::panic::catch_unwind(|| {
                let _mapping = observers.lock().unwrap();
                panic!("poison fixture observer map");
            });
            assert!(poison.is_err());
            job.run_config.workflow_target = None;
            assert!(guard_progress_for_job(&observers, &job).is_none());
        }

        #[test]
        fn duplicate_receives_preserve_the_first_attempt_boundaries() {
            let observers = ScheduleGuardObservers::default();
            let progress = Arc::new(ScheduleGuardProgress::default());
            let at = Utc::now();
            let job = ScheduleRunJob {
                run_id: "observed-run".into(),
                schedule_id: "fixture-schedule".into(),
                schedule_name: "fixture".into(),
                run_config: serde_json::from_value(json!({
                    "auto_execute": true,
                    "workflow_target": {"workflow_id": "fixture", "revision": 1, "args": {}}
                }))
                .unwrap(),
                scheduled_for: at,
                claimed_at: at,
                was_catch_up: false,
            };
            observers
                .lock()
                .unwrap()
                .insert(job.run_id.clone(), progress.clone());
            let first = guard_progress_for_received_job(&observers, &job).unwrap();
            assert!(Arc::ptr_eq(&first, &progress));
            first.at("workflow_correlated");
            first.watch("workflow_terminal_read_pending");
            let original_boundaries = *progress.boundaries.lock().unwrap();

            let duplicate = guard_progress_for_received_job(&observers, &job);
            duplicate.at("occurrence_claim_pending");
            duplicate.at("occurrence_claim_skipped");
            assert!(duplicate.is_none());
            assert_eq!(*progress.boundaries.lock().unwrap(), original_boundaries);
            assert_eq!(progress.received.load(super::Ordering::Relaxed), 2);
            assert!(Arc::ptr_eq(
                &guard_progress_for_job(&observers, &job).unwrap(),
                &first
            ));
        }

        #[test]
        fn guard_metadata_preserves_unobserved_boundaries_and_excludes_record_content() {
            let progress = ScheduleGuardProgress::default();
            let unobserved = guard_metadata(&progress, 0, 0, 0, None, None);
            assert!(unobserved.contains("worker_boundary=unobserved"));
            assert!(unobserved.contains("watcher_boundary=unobserved"));
            assert!(unobserved.contains("last_status=None session_present=None workflow_present=None terminal_poll_pending=None"));
            let record: bamboo_domain::ScheduleRunRecord = serde_json::from_value(json!({
                "run_id":"private-run", "schedule_id":"private-schedule",
                "scheduled_for":Utc::now(), "claimed_at":Utc::now(), "status":"running",
                "session_id":"private-session", "workflow_run_id":"private-workflow",
                "outcome_reason":"private error /private/path args and user content"
            }))
            .unwrap();
            progress.at("session_save_pending");
            progress.watch("workflow_terminal_read_pending");
            let observed = guard_metadata(&progress, 3, 1, 0, Some((&record).into()), Some(true));
            assert!(observed.contains("case=3 worker_boundary=session_save_pending"));
            assert!(observed.contains("watcher_boundary=workflow_terminal_read_pending"));
            assert!(observed.contains("fixture_tool_calls=1 fixture_provider_calls=0 last_status=Some(Running) session_present=Some(true) workflow_present=Some(true) terminal_poll_pending=Some(true)"));
            assert!(!observed.contains("private"));
        }
    }

    async fn managed_read_schedule(
        dir: &tempfile::TempDir,
        state: &crate::AppState,
        at: DateTime<Utc>,
    ) -> super::super::ScheduleEntry {
        let workspace = dir.path().join("managed-scheduled-project");
        std::fs::create_dir(&workspace).unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let file = workspace.join("notes.txt");
        std::fs::write(&file, "SCHEDULED-WORKFLOW-UPDATE").unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Managed Workflow Project",
                None,
                workspace.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let run_config = serde_json::from_value(json!({
            "project_id": project.id,
            "auto_execute": true,
            "model": "bookkeeping-model",
            "workflow_target": {"workflow_id": "read-once", "revision": 7,
                "args": {"file_path": file}}
        }))
        .unwrap();
        state
            .schedule_store
            .create_schedule(
                "Read before update".into(),
                ScheduleTrigger::Once { at },
                true,
                run_config,
            )
            .await
            .unwrap()
    }

    #[actix_web::test]
    async fn final_host_owner_retires_schedule_queue_with_a_retained_manager() {
        for graceful in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let host = web::Data::new(
                crate::AppState::new(dir.path().to_path_buf())
                    .await
                    .unwrap(),
            );
            let client = host.clone();
            let manager = host.schedule_manager.clone();
            drop(host);
            assert!(manager.queue_sender().is_some());
            if graceful {
                client.shutdown().await;
                assert!(manager.queue_sender().is_none());
            }
            drop(client);
            tokio::time::timeout(Duration::from_secs(10), async {
                while manager.tx.upgrade().is_some() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the retired Host retained its idle schedule producer");
        }
    }

    #[actix_web::test]
    async fn schedule_worker_finishes_admitted_workflow_after_final_host_drop() {
        let (dir, host, provider, tools) = fixture_for_host(true).await;
        host.wait_for_boot_reconcile_services().await;
        let at = Utc::now() + chrono::Duration::hours(1);
        let schedule = managed_read_schedule(&dir, &host, at).await;
        let manager = host.schedule_manager.clone();
        let store = host.schedule_store.clone();
        let job = manager
            .submit_run_now(schedule.id.clone(), schedule.run_config.clone())
            .await
            .unwrap()
            .unwrap();
        let guard = WorkflowGuard::new(&manager, &job.run_id, &provider, &tools, 0);
        held_workflow_occurrence(&store, &job.run_id, &guard).await;
        let worker_tools = Arc::downgrade(&tools);
        drop(host);
        assert!(matches!(
            manager
                .submit_run_now(schedule.id.clone(), schedule.run_config)
                .await,
            Err(ScheduleSubmissionError::QueueClosed)
        ));
        tools.release.add_permits(1);
        let done = terminal(&store, &job.run_id, &guard).await;
        assert_eq!(done.status, ScheduleRunStatus::Success);
        assert_eq!(
            store
                .list_run_records_for_schedule(&schedule.id)
                .await
                .len(),
            1
        );
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        drop(guard);
        drop(tools);
        tokio::time::timeout(Duration::from_secs(10), async {
            while worker_tools.strong_count() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the drained worker retained its execution context");
    }

    #[actix_web::test]
    async fn scheduled_workflows_hold_a_managed_update_until_the_terminal_receipt() {
        use crate::app_state::planned_update::HostUpdateReadiness;

        let (dir, state, provider, tools) = fixture_for_host(true).await;
        state.wait_for_boot_reconcile_services().await;
        let at = Utc::now() + chrono::Duration::hours(1);
        let schedule = managed_read_schedule(&dir, &state, at).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        for (case, run_now) in [true, false].into_iter().enumerate() {
            let run_id = if run_now {
                let response = test::call_service(
                    &app,
                    test::TestRequest::post()
                        .uri(&format!("/api/v1/schedules/{}/run", schedule.id))
                        .to_request(),
                )
                .await;
                assert_eq!(response.status(), StatusCode::OK);
                let body: Value = test::read_body_json(response).await;
                body["run_id"].as_str().unwrap().to_owned()
            } else {
                state
                    .schedule_manager
                    .enqueue_due_runs_at(at, super::super::default_trigger_engine().as_ref())
                    .await;
                state
                    .schedule_store
                    .list_run_records_for_schedule(&schedule.id)
                    .await
                    .into_iter()
                    .find(|record| record.scheduled_for == at)
                    .expect("the timer path should claim the exact due occurrence")
                    .run_id
            };
            let guard =
                WorkflowGuard::new(&state.schedule_manager, &run_id, &provider, &tools, case);
            let running = held_workflow_occurrence(&state.schedule_store, &run_id, &guard).await;
            assert_eq!(running.status, ScheduleRunStatus::Running);
            let busy = state.begin_update(true).await.err().expect("held Workflow");
            assert_eq!(busy.kind(), io::ErrorKind::WouldBlock);
            assert!(busy.to_string().contains("scheduled Workflows"));
            let status_url = format!(
                "/api/v1/sessions/{}/workflow-runs/{}",
                running.session_id.as_deref().unwrap(),
                running.workflow_run_id.as_deref().unwrap(),
            );
            let response =
                test::call_service(&app, test::TestRequest::get().uri(&status_url).to_request())
                    .await;
            assert_eq!(response.status(), StatusCode::OK);
            let status: Value = test::read_body_json(response).await;
            assert_eq!(status["status"], "running");

            tools.release.add_permits(1);
            let completed = terminal(&state.schedule_store, &run_id, &guard).await;
            assert_eq!(
                completed.status,
                ScheduleRunStatus::Success,
                "{completed:?}"
            );
            let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
            assert_eq!(reopened.get_run_record(&run_id).await.unwrap(), completed);
            let mut preparation = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    match state.begin_update(true).await {
                        Ok(pending) => break pending,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        Err(error) => {
                            panic!("a completed scheduled Workflow refused update: {error}")
                        }
                    }
                }
            })
            .await
            .expect("managed update can prepare after the Schedule has physically settled");
            tokio::time::timeout(Duration::from_secs(30), async {
                while !matches!(
                    preparation.observe().await.unwrap(),
                    HostUpdateReadiness::Ready
                ) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert_eq!(tools.calls.load(Ordering::SeqCst), 2);
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn a_scheduled_workflow_with_an_unconfirmed_receipt_refuses_managed_update() {
        for (case, delete_schedule) in [false, true].into_iter().enumerate() {
            let (dir, state, provider, tools) = fixture_for_host(true).await;
            state.wait_for_boot_reconcile_services().await;
            let at = Utc::now() + chrono::Duration::hours(1);
            let schedule = managed_read_schedule(&dir, &state, at).await;
            let app = test::init_service(
                App::new()
                    .app_data(state.clone())
                    .configure(crate::routes::configure_routes),
            )
            .await;
            let url = format!("/api/v1/schedules/{}", schedule.id);
            let response = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri(&format!("{url}/run"))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body: Value = test::read_body_json(response).await;
            let run_id = body["run_id"].as_str().unwrap();
            let guard =
                WorkflowGuard::new(&state.schedule_manager, run_id, &provider, &tools, case);
            let running = held_workflow_occurrence(&state.schedule_store, run_id, &guard).await;
            let session_id = running.session_id.as_deref().unwrap();
            let workflow_id = running.workflow_run_id.as_deref().unwrap();
            let before = state
                .workflow_runs
                .progress_for_session(session_id, workflow_id, u64::MAX)
                .await
                .unwrap()
                .snapshot;
            assert_eq!(before.status, WorkflowRunStatus::Running);
            if delete_schedule {
                let deleted =
                    test::call_service(&app, test::TestRequest::delete().uri(&url).to_request())
                        .await;
                assert_eq!(deleted.status(), StatusCode::OK);
            } else {
                // Reject the next journal stage while keeping the last real
                // Running snapshot readable through the normal access path.
                let next_sequence = before.last_sequence + 1;
                let stage = dir
                    .path()
                    .join("workflow-runs")
                    .join(workflow_id)
                    .join(format!(".snapshot-{next_sequence}.tmp"));
                tokio::fs::create_dir(stage).await.unwrap();
            }
            tools.release.add_permits(1);
            let refusal = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    match state.begin_update(true).await {
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        Err(error) => break error,
                        Ok(_) => panic!("unconfirmed Schedule outcome permitted managed update"),
                    }
                }
            })
            .await
            .unwrap_or_else(|_| guard.failed("unconfirmed_update", None, None));
            assert_eq!(refusal.kind(), io::ErrorKind::Unsupported);
            assert!(refusal.to_string().contains("unconfirmed outcome"));
            assert!(!state.workflow_runs.is_run_active(workflow_id));
            let after = state
                .workflow_runs
                .progress_for_session(session_id, workflow_id, u64::MAX)
                .await
                .unwrap()
                .snapshot;
            let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
            let receipt = reopened.get_run_record(run_id).await;
            if delete_schedule {
                assert_eq!(after.status, WorkflowRunStatus::Succeeded);
                assert!(receipt.is_none());
            } else {
                assert_eq!(after.status, WorkflowRunStatus::Running);
                assert_eq!(after.last_sequence, before.last_sequence);
                let receipt = receipt.unwrap();
                assert_eq!(receipt.status, ScheduleRunStatus::Running);
                assert!(receipt
                    .outcome_reason
                    .unwrap()
                    .contains("without a durable terminal state"));
            }
            assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
            state.shutdown().await;
        }
    }

    #[actix_web::test]
    async fn authenticated_once_schedule_reloads_dispatches_real_read_once_and_tracks_terminal() {
        let (dir, state, provider, tools) = fixture().await;
        let workspace = dir.path().join("project");
        std::fs::create_dir_all(&workspace).unwrap();
        let workspace = std::fs::canonicalize(workspace).unwrap();
        let file = workspace.join("notes.txt");
        std::fs::write(&file, "SCHEDULED-READ-OUTPUT").unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Workflow Project",
                None,
                workspace.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let (device, token) = crate::handlers::settings::issue_device_token("schedule-http");
        let device_id = device.device_id.clone();
        state.config.write().await.access_control = Some(bamboo_config::AccessControlConfig {
            devices: vec![device],
            ..Default::default()
        });
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let at = Utc::now() + chrono::Duration::hours(1);
        let body = json!({"name":"Read once","enabled":true,"trigger":{"type":"once","at":at},
            "run_config":{"project_id":project.id,"auto_execute":true,"model":"bookkeeping-model",
                "workflow_target":{"workflow_id":"read-once","revision":7,"args":{"file_path":file}}}});
        let unauthorized = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/schedules")
                .peer_addr("203.0.113.9:1234".parse().unwrap())
                .insert_header((header::HOST, "bamboo.example.com"))
                .set_json(&body)
                .to_request(),
        )
        .await;
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
        let created = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/schedules")
                .peer_addr("203.0.113.9:1234".parse().unwrap())
                .insert_header((header::HOST, "bamboo.example.com"))
                .insert_header((header::AUTHORIZATION, format!("Bearer {token}")))
                .insert_header(("x-device-id", device_id.clone()))
                .set_json(&body)
                .to_request(),
        )
        .await;
        assert_eq!(created.status(), StatusCode::OK);
        let created: Value = test::read_body_json(created).await;
        let schedule_id = created["id"].as_str().unwrap();
        assert_eq!(
            created["run_config"]["workflow_target"],
            body["run_config"]["workflow_target"]
        );
        // A trigger-only PATCH must not turn an admitted Workflow schedule into recurrence.
        let patched = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/schedules/{schedule_id}"))
                .peer_addr("203.0.113.9:1234".parse().unwrap())
                .insert_header((header::HOST, "bamboo.example.com"))
                .insert_header((header::AUTHORIZATION, format!("Bearer {token}")))
                .insert_header(("x-device-id", device_id))
                .set_json(json!({"trigger":{"type":"interval","every_seconds":60}}))
                .to_request(),
        )
        .await;
        assert_eq!(patched.status(), StatusCode::BAD_REQUEST);
        let store = Arc::new(ScheduleStore::new(dir.path().to_path_buf()).await.unwrap());
        let ctx = context(&state, store.clone(), tools.clone()).await;
        let access = ctx.workflow_runs.clone().unwrap();
        let manager = ScheduleManager::new(ctx);
        let claims = store
            .claim_due_runs_with_engine(at, super::super::default_trigger_engine().as_ref())
            .await
            .unwrap();
        assert_eq!(claims.len(), 1);
        assert_eq!(
            claims[0]
                .run_config
                .workflow_target
                .as_ref()
                .unwrap()
                .revision,
            7
        );
        let guard = WorkflowGuard::new(&manager, &claims[0].run_id, &provider, &tools, 0);
        manager.enqueue_run_now(job(&claims[0])).await.unwrap();
        tokio::time::timeout(Duration::from_secs(30), tools.entered.acquire())
            .await
            .unwrap_or_else(|_| guard.failed("readonly_tool_entry", None, None))
            .unwrap()
            .forget();
        // Admission and dispatch are not terminal success; overlap accounting stays Running.
        let running = store.get_run_record(&claims[0].run_id).await.unwrap();
        assert_eq!(running.status, ScheduleRunStatus::Running);
        assert_eq!(
            manager.try_hold_for_planned_update().err().unwrap().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert_eq!(
            store
                .get_schedule(schedule_id)
                .await
                .unwrap()
                .state
                .running_run_count,
            1
        );
        manager.enqueue_run_now(job(&claims[0])).await.unwrap();
        tools.release.add_permits(1);
        let completed = terminal(&store, &claims[0].run_id, &guard).await;
        assert_eq!(completed.status, ScheduleRunStatus::Success);
        let hold = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                match manager.try_hold_for_planned_update() {
                    Ok(hold) => break hold,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(error) => panic!("completed due Workflow refused update: {error}"),
                }
            }
        })
        .await
        .expect("the original and duplicate queue handoffs should both settle");
        drop(hold);
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        let session_id = completed.session_id.as_deref().unwrap();
        let progress = access
            .progress_for_session(session_id, completed.workflow_run_id.as_deref().unwrap(), 0)
            .await
            .unwrap();
        assert_eq!(progress.snapshot.status, WorkflowRunStatus::Succeeded);
        assert_eq!(progress.snapshot.definition.id, "read-once");
        assert_eq!(progress.snapshot.definition.revision, 7);
        assert_eq!(progress.snapshot.validated_args, json!({"file_path":file}));
        assert!(progress.snapshot.steps["inspect"]
            .output
            .as_ref()
            .unwrap()
            .to_string()
            .contains("SCHEDULED-READ-OUTPUT"));
        let session = state
            .session_repo
            .try_load(session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            session.project_id_meta().as_deref(),
            Some(project.id.as_str())
        );
        assert_eq!(
            session.workspace_path_meta().as_deref(),
            Some(workspace.to_string_lossy().as_ref())
        );
        assert!(
            !session
                .agent_runtime_state
                .as_ref()
                .unwrap()
                .bypass_permissions
        );
        let runs = access.list_for_session(session_id).await.unwrap();
        assert_eq!(runs.len(), 1);
        let reopened = ScheduleStore::new(dir.path().to_path_buf()).await.unwrap();
        assert_eq!(
            reopened.get_run_record(&claims[0].run_id).await.unwrap(),
            completed
        );
        assert!(reopened
            .claim_due_runs_with_engine(at, super::super::default_trigger_engine().as_ref())
            .await
            .unwrap()
            .is_empty());
    }
    #[tokio::test]
    async fn workflow_admission_rejections_and_archived_project_never_dispatch_a_task() {
        let (dir, state, provider, tools) = fixture().await;
        let ctx = context(&state, state.schedule_store.clone(), tools.clone()).await;
        let access = ctx.workflow_runs.clone().unwrap();
        let manager = ScheduleManager::new(ctx);
        let project = state
            .project_store
            .create("Archived Workflow", None)
            .unwrap();
        state
            .project_store
            .archive(&project.id, project.revision)
            .unwrap();
        for (case, (name, id, revision, args, project_id)) in [
            (
                "missing",
                "missing-workflow",
                7,
                json!({"file_path":"unused"}),
                None,
            ),
            ("stale", "read-once", 8, json!({"file_path":"unused"}), None),
            ("invalid-args", "read-once", 7, json!({}), None),
            (
                "automatic-denied",
                "policy-denied",
                7,
                json!({"file_path":"unused"}),
                None,
            ),
            (
                "unsupported",
                "unsupported-plan",
                7,
                json!({"file_path":"unused"}),
                None,
            ),
            (
                "forbidden",
                "forbidden-tool",
                7,
                json!({"file_path":"unused"}),
                None,
            ),
            (
                "archived",
                "read-once",
                7,
                json!({"file_path":"unused"}),
                Some(project.id.clone()),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let config: ScheduleRunConfig = serde_json::from_value(json!({
                "auto_execute":true,"model":"bookkeeping-model","project_id":project_id,
                "workflow_target":{"workflow_id":id,"revision":revision,"args":args}
            }))
            .unwrap();
            let schedule = state
                .schedule_store
                .create_schedule(
                    name.into(),
                    ScheduleTrigger::Once {
                        at: Utc::now() + chrono::Duration::hours(1),
                    },
                    true,
                    config,
                )
                .await
                .unwrap();
            let claim = state
                .schedule_store
                .create_run_now(&schedule.id)
                .await
                .unwrap()
                .unwrap();
            let guard = WorkflowGuard::new(&manager, &claim.run_id, &provider, &tools, case);
            manager.enqueue_run_now(job(&claim)).await.unwrap();
            let record = terminal(&state.schedule_store, &claim.run_id, &guard).await;
            assert_eq!(record.status, ScheduleRunStatus::Failed, "{name}");
            assert!(record.workflow_run_id.is_none(), "{name}");
            if let Some(session_id) = record.session_id.as_deref() {
                assert!(
                    access
                        .list_for_session(session_id)
                        .await
                        .unwrap()
                        .is_empty(),
                    "{name}"
                );
            }
            assert_eq!(tools.calls.load(Ordering::SeqCst), 0, "{name}");
            assert_eq!(provider.calls.load(Ordering::SeqCst), 0, "{name}");
        }
        assert!(dir.path().exists());
    }

    #[tokio::test]
    async fn admitted_workflow_cancel_and_real_tool_failure_map_to_schedule_outcomes() {
        let (dir, state, provider, tools) = fixture().await;
        let ctx = context(&state, state.schedule_store.clone(), tools.clone()).await;
        let access = ctx.workflow_runs.clone().unwrap();
        let manager = ScheduleManager::new(ctx);
        for (case, cancel) in [true, false].into_iter().enumerate() {
            let config: ScheduleRunConfig = serde_json::from_value(json!({
                "auto_execute":true,"model":"bookkeeping-model",
                "workflow_target":{"workflow_id":"read-once","revision":7,"args":{"file_path":dir.path().join("missing-file")}}
            })).unwrap();
            let schedule = state
                .schedule_store
                .create_schedule(
                    format!("cancel={cancel}"),
                    ScheduleTrigger::Once {
                        at: Utc::now() + chrono::Duration::hours(1),
                    },
                    true,
                    config,
                )
                .await
                .unwrap();
            let claim = state
                .schedule_store
                .create_run_now(&schedule.id)
                .await
                .unwrap()
                .unwrap();
            let guard = WorkflowGuard::new(&manager, &claim.run_id, &provider, &tools, case);
            manager.enqueue_run_now(job(&claim)).await.unwrap();
            tokio::time::timeout(Duration::from_secs(30), tools.entered.acquire())
                .await
                .unwrap_or_else(|_| guard.failed("readonly_tool_entry", None, None))
                .unwrap()
                .forget();
            let record = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let record = state
                        .schedule_store
                        .get_run_record(&claim.run_id)
                        .await
                        .unwrap();
                    if record.workflow_run_id.is_some() {
                        break record;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap_or_else(|_| guard.failed("workflow_correlation", None, None));
            assert_eq!(record.status, ScheduleRunStatus::Running);
            if cancel {
                access
                    .cancel_for_session(
                        record.session_id.as_deref().unwrap(),
                        record.workflow_run_id.as_deref().unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    manager.try_hold_for_planned_update().err().unwrap().kind(),
                    io::ErrorKind::WouldBlock
                );
                assert_eq!(
                    state
                        .schedule_store
                        .get_run_record(&claim.run_id)
                        .await
                        .unwrap()
                        .status,
                    ScheduleRunStatus::Running
                );
                tools.release.add_permits(1);
            } else {
                tools.release.add_permits(1);
            }
            let record = terminal(&state.schedule_store, &claim.run_id, &guard).await;
            assert_eq!(
                record.status,
                if cancel {
                    ScheduleRunStatus::Cancelled
                } else {
                    ScheduleRunStatus::Failed
                }
            );
            assert!(record.workflow_run_id.is_some());
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert_eq!(tools.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn correlation_write_failure_after_admission_cancels_without_retry_or_success() {
        let (dir, state, provider, tools) = fixture().await;
        let ctx = context(&state, state.schedule_store.clone(), tools.clone()).await;
        let access = ctx.workflow_runs.clone().unwrap();
        let config: ScheduleRunConfig = serde_json::from_value(json!({
            "auto_execute":true,"model":"bookkeeping-model",
            "workflow_target":{"workflow_id":"read-once","revision":7,"args":{"file_path":dir.path().join("unused")}}
        })).unwrap();
        let schedule = state
            .schedule_store
            .create_schedule(
                "correlation failure".into(),
                ScheduleTrigger::Once {
                    at: Utc::now() + chrono::Duration::hours(1),
                },
                true,
                config,
            )
            .await
            .unwrap();
        let claim = state
            .schedule_store
            .create_run_now(&schedule.id)
            .await
            .unwrap()
            .unwrap();
        state
            .schedule_store
            .start_workflow_occurrence(&schedule.id, &claim.run_id)
            .await
            .unwrap();
        let job = job(&claim);
        let mut session = super::super::session_factory::create_schedule_session(
            &job,
            "bookkeeping-model",
            "system",
            "base",
            None,
            None,
            &state.workspace_resolver,
        );
        state.session_repo.save(&mut session).await.unwrap();
        state
            .schedule_store
            .bind_run_session(&schedule.id, &claim.run_id, &session.id)
            .await
            .unwrap();
        let before = state
            .schedule_store
            .get_run_record(&claim.run_id)
            .await
            .unwrap();
        let path = state.schedule_store.index_path();
        let bytes = tokio::fs::read(path).await.unwrap();
        tokio::fs::remove_file(path).await.unwrap();
        tokio::fs::create_dir(path).await.unwrap();
        let result =
            dispatch_scheduled_workflow(ctx, job, session.id.clone(), &mut None, None).await;
        let runs = access.list_for_session(&session.id).await.unwrap();
        assert_eq!(runs.len(), 1);
        match result {
            Err(reason) => {
                assert!(reason.contains("correlation persistence failed"));
                assert!(runs[0].status.is_terminal());
                assert!(!access.is_run_active(&runs[0].run_id));
            }
            Ok(ScheduleRunLifecycleResult::BackgroundExecutionInProgress) => {
                let record = state
                    .schedule_store
                    .get_run_record(&claim.run_id)
                    .await
                    .unwrap();
                assert_eq!(record.status, before.status);
                assert!(record.workflow_run_id.is_none());
                assert!(record
                    .outcome_reason
                    .as_deref()
                    .unwrap()
                    .contains("stop could not be confirmed"));
            }
            other => panic!("unexpected correlation outcome: {other:?}"),
        }
        tools.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(30), async {
            while access.is_run_active(&runs[0].run_id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_ne!(
            access
                .progress_for_session(&session.id, &runs[0].run_id, u64::MAX)
                .await
                .unwrap()
                .snapshot
                .status,
            WorkflowRunStatus::Succeeded
        );
        assert!(!state
            .schedule_store
            .start_workflow_occurrence(&schedule.id, &claim.run_id)
            .await
            .unwrap_or(false));
        tokio::fs::remove_dir(path).await.unwrap();
        tokio::fs::write(path, bytes).await.unwrap();
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert!(tools.calls.load(Ordering::SeqCst) <= 1);
    }

    #[tokio::test]
    async fn workflow_storage_admission_error_keeps_unknown_occurrence_running_without_retry() {
        let (dir, state, provider, tools) = fixture().await;
        let ctx = context(&state, state.schedule_store.clone(), tools.clone()).await;
        let manager = ScheduleManager::new(ctx);
        let config: ScheduleRunConfig = serde_json::from_value(json!({
            "auto_execute":true,"model":"bookkeeping-model",
            "workflow_target":{"workflow_id":"read-once","revision":7,"args":{"file_path":dir.path().join("unused")}}
        })).unwrap();
        let schedule = state
            .schedule_store
            .create_schedule(
                "admission unknown".into(),
                ScheduleTrigger::Once {
                    at: Utc::now() + chrono::Duration::hours(1),
                },
                true,
                config,
            )
            .await
            .unwrap();
        let claim = state
            .schedule_store
            .create_run_now(&schedule.id)
            .await
            .unwrap()
            .unwrap();
        // A real journal storage error exercises the same Storage classification
        // used when the existing admission boundary cannot certify compensation.
        let journal = dir.path().join("workflow-runs");
        tokio::fs::remove_dir_all(&journal).await.unwrap();
        tokio::fs::write(&journal, b"injected unavailable journal")
            .await
            .unwrap();
        manager.enqueue_run_now(job(&claim)).await.unwrap();
        let record = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let record = state
                    .schedule_store
                    .get_run_record(&claim.run_id)
                    .await
                    .unwrap();
                if record.outcome_reason.is_some() {
                    break record;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(record.status, ScheduleRunStatus::Running);
        assert!(record.workflow_run_id.is_none());
        assert!(record
            .outcome_reason
            .as_deref()
            .unwrap()
            .contains("not retried"));
        let refusal = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let error = manager
                    .try_hold_for_planned_update()
                    .err()
                    .expect("an unresolved Workflow must continue to block update");
                if error.kind() != io::ErrorKind::WouldBlock {
                    break error;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(refusal.kind(), io::ErrorKind::Unsupported);
        manager.enqueue_run_now(job(&claim)).await.unwrap();
        assert_eq!(
            state
                .schedule_store
                .get_schedule(&schedule.id)
                .await
                .unwrap()
                .state
                .running_run_count,
            1
        );
        assert_eq!(tools.calls.load(Ordering::SeqCst), 0);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        tokio::fs::remove_file(&journal).await.unwrap();
        tokio::fs::create_dir(&journal).await.unwrap();
    }
}
