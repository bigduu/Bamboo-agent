//! Startup and bounded recovery for durable SessionInbox wakes and Goal
//! checkpoints. The eventual execution claim still uses the current owner.

use super::session_events::NotificationRelayDeps;
use bamboo_engine::session_app::child_completion_coordinator::ChildCompletionCoordinator;
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

use bamboo_domain::{SessionKind, Storage};
use bamboo_engine::{session_activation::SessionWakeReconcileResult, SessionActivationRouter};
use bamboo_storage::{
    v2::{terminal_recovery_blocked_detail, TerminalRecoveryCandidate, TerminalRecoveryVersion},
    SessionStoreV2,
};
use chrono::{DateTime, Utc};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

#[path = "wake_diagnostics.rs"]
mod diagnostics;

const INITIAL_RETRY_INTERVAL: Duration = Duration::from_secs(1);
const MAX_RETRY_INTERVAL: Duration = Duration::from_secs(60);
const INDEX_REFRESH_INTERVAL: Duration = Duration::from_secs(60);
const SCAN_TICK: Duration = Duration::from_secs(1);
const MAX_INSPECTIONS_PER_TICK: usize = 32;
const RESERVED_INDEX_INSPECTIONS: usize = MAX_INSPECTIONS_PER_TICK / 2;
const STARTUP_INLINE_BUDGET: usize = MAX_INSPECTIONS_PER_TICK;

#[derive(Clone, Debug, Eq, PartialEq)]
struct SettledRecovery {
    // Large legacy Main files may be unversioned. Keep the current decision
    // available to this wake only and repeat the strict read on the next pass.
    version: Option<Box<TerminalRecoveryVersion>>,
    blocked: bool,
    blocks_reservation: bool,
}

/// The cutoff stays fixed across paced passes. Quiescent or deterministically
/// invalid evidence leaves the strict recovery path until its files change.
struct TerminalRecovery {
    store: Arc<SessionStoreV2>,
    cutoff: DateTime<Utc>,
    cache: Option<bamboo_engine::SessionCache>,
    child_completion: Option<Arc<ChildCompletionCoordinator>>,
    notifications: Option<NotificationRelayDeps>,
    settled: HashMap<String, SettledRecovery>,
}

impl TerminalRecovery {
    /// Returns whether to run the existing locked Inbox readiness check.
    async fn inspect(&mut self, target: &str) -> bool {
        let Some(entry) = self.store.get_index_entry(target).await else {
            self.settled.remove(target);
            return true;
        };
        let candidates = self.store.recovery_candidates(&entry).await;
        let TerminalRecoveryCandidate::Inspect(version) = candidates.terminal else {
            self.settled.remove(target);
            return candidates.inbox;
        };
        if version
            .as_ref()
            .zip(self.settled.get(target))
            .is_some_and(|(version, saved)| Some(version) == saved.version.as_ref())
        {
            return candidates.inbox;
        }
        self.settled.remove(target);
        tracing::trace!(
            session_id = target,
            "Loading Session for strict terminal recovery"
        );
        let mut root_gap = false;
        let mut input_block = None;
        let result = async {
            let Some(expected) = self.store.load_session(target).await? else {
                return Ok(false);
            };
            root_gap = version
                .as_ref()
                .is_some_and(|v| v.blocks_root_reservation(&expected));
            let same_lifetime =
                expected.created_at == entry.created_at && expected.kind == entry.kind;
            // A failed attempt may have no outcome of its own. The next
            // checkpoint still checks every earlier supervised receipt.
            if same_lifetime && expected.id == target {
                input_block = bamboo_storage::v2::supervised_input_recovery_block(&expected);
                if input_block.is_some() {
                    return Ok(false);
                }
            }
            let cache = self.cache.clone();
            let selected = expected.clone();
            let reconciled = self
                .store
                .reconcile_session_runtime(
                    &expected,
                    self.cutoff,
                    None,
                    Arc::new(move |saved| {
                        if let Some(cache) = &cache {
                            if saved.kind == SessionKind::Child {
                                bamboo_engine::SessionRepository::publish_reconciled_child(
                                    cache, &selected, saved,
                                );
                            } else {
                                cache.insert(
                                    saved.id.clone(),
                                    Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
                                );
                            }
                        }
                    }),
                )
                .await?;
            if reconciled.is_none() {
                self.try_resume_goal(&expected).await?;
            }
            let session = reconciled.as_ref().unwrap_or(&expected);
            if let Some(coordinator) = self
                .child_completion
                .as_ref()
                .filter(|_| same_lifetime && session.kind == SessionKind::Child)
            {
                return coordinator.replay_terminal_child_outcome(session).await;
            }
            Ok::<_, std::io::Error>(same_lifetime)
        }
        .await;
        let blocked_detail = input_block.as_deref().or_else(|| {
            result
                .as_ref()
                .err()
                .and_then(terminal_recovery_blocked_detail)
        });
        let park = input_block.is_some()
            || version.as_ref().is_some_and(|version| {
                blocked_detail.is_some() || (matches!(&result, Ok(true)) && version.is_quiescent())
            });
        if park {
            if let Some(current) = self.store.get_index_entry(target).await {
                // Only a matching physical version may short-circuit future
                // inspections. An unversioned input block lasts one pass.
                if current.created_at == entry.created_at
                    && current.kind == entry.kind
                    && current.rel_path == entry.rel_path
                    && matches!(self.store.recovery_candidates(&current).await.terminal,
                        TerminalRecoveryCandidate::Inspect(after) if after == version)
                {
                    let blocks_reservation =
                        input_block.is_some() || (blocked_detail.is_some() && root_gap);
                    if let Some(detail) = blocked_detail {
                        diagnostics::report_block(
                            self.notifications.as_ref(),
                            self.store.bamboo_home_dir(),
                            target,
                            version.as_deref(),
                            detail,
                            blocks_reservation,
                        )
                        .await;
                    }
                    self.settled.insert(
                        target.into(),
                        SettledRecovery {
                            version,
                            blocked: blocked_detail.is_some(),
                            blocks_reservation,
                        },
                    );
                    if blocked_detail.is_some() {
                        // Inbox creation can race inspection. The caller can
                        // still notify a local owner on this first pass.
                        return true;
                    }
                }
            }
        }
        if let Err(error) = result {
            tracing::warn!(session_id = %target, %error, "Session terminal reconciliation unconfirmed; retained for paced retry");
        }
        // If the evidence changed during a failed check, re-read it on
        // the next scan before allowing another reservation.
        input_block.is_none()
    }

    fn terminal_blocks(&self) -> usize {
        self.settled.values().filter(|entry| entry.blocked).count()
    }

    async fn try_resume_goal(&self, session: &bamboo_domain::Session) -> std::io::Result<()> {
        use bamboo_domain::ActorDirectoryPort;

        let Some(coordinator) = self.child_completion.as_ref() else {
            return Ok(());
        };
        let Some(checkpoint) =
            bamboo_engine::runtime::goal_restart::eligible_checkpoint(session, self.cutoff)
        else {
            return Ok(());
        };
        let actor = self
            .store
            .inspect_actor(&session.id)
            .await
            .map_err(std::io::Error::other)?;
        if !actor.actor.matches_session(session)
            || !actor.activation.is_some_and(|activation| {
                activation.run_id == checkpoint.run_id
                    && activation.lease_epoch == checkpoint.lease_epoch
                    && activation.status.is_live()
                    && activation.lease_expires_at <= Utc::now()
            })
        {
            return Ok(());
        }
        coordinator
            .resume_goal_checkpoint(&session.id, checkpoint, self.cutoff)
            .await
    }
}

#[derive(Default)]
pub(super) struct WakeReport {
    pub attempted: usize,
    pub retrying: usize,
    pub blocked: usize,
    pub checked: usize,
    /// Indexed Sessions left for the background scan, including idle history.
    pub index_remaining: usize,
    /// Unique scheduled targets, including future leases and transient retries.
    pub wake_queue_depth: usize,
    pub terminal_blocks: usize,
}

enum WakeError {
    Retry(String),
    Blocked(String),
    BlockedProjection,
}

impl From<bamboo_domain::SessionActivationError> for WakeError {
    fn from(error: bamboo_domain::SessionActivationError) -> Self {
        match error {
            bamboo_domain::SessionActivationError::Internal(_) => Self::Retry(error.to_string()),
            bamboo_domain::SessionActivationError::TargetNotFound(_) => {
                Self::Blocked(error.to_string())
            }
        }
    }
}

async fn wake_once(
    target: &str,
    activation: &SessionActivationRouter,
    now: DateTime<Utc>,
) -> Result<SessionWakeReconcileResult, WakeError> {
    activation
        .reconcile_wake(target, now)
        .await
        .map_err(WakeError::from)
}

async fn reconcile_candidate(
    terminal: &mut TerminalRecovery,
    activation: &SessionActivationRouter,
    target: &str,
) -> Result<SessionWakeReconcileResult, WakeError> {
    if !terminal.inspect(target).await {
        return Ok(SessionWakeReconcileResult {
            disposition: None,
            next_due_at: None,
        });
    }
    // No new lease repairs an invalid Project history or tracked input.
    // Use a notification-only path even if the owner exits during inspection.
    if terminal
        .settled
        .get(target)
        .is_some_and(|saved| saved.blocks_reservation)
    {
        return match activation.notify_recovery_owner(target, Utc::now()).await {
            Ok(true) => Ok(SessionWakeReconcileResult {
                disposition: Some(bamboo_domain::SessionActivationDisposition::ActiveNotified),
                next_due_at: None,
            }),
            Ok(false) => Err(WakeError::BlockedProjection),
            Err(error) => Err(error.into()),
        };
    }
    wake_once(target, activation, Utc::now()).await
}

#[derive(Default)]
struct WakeSchedule {
    due: BinaryHeap<Reverse<(DateTime<Utc>, u64, String)>>,
    current: HashMap<String, (DateTime<Utc>, u64)>,
    retry_intervals: HashMap<String, Duration>,
    sequence: u64,
}

impl WakeSchedule {
    fn schedule(&mut self, target: String, due: DateTime<Utc>, now: DateTime<Utc>) {
        let due = due.max(now + chrono::Duration::seconds(1));
        self.sequence = self.sequence.wrapping_add(1);
        self.current.insert(target.clone(), (due, self.sequence));
        self.due.push(Reverse((due, self.sequence, target)));
    }

    fn schedule_retry(&mut self, target: String, now: DateTime<Utc>) {
        let interval = *self
            .retry_intervals
            .entry(target.clone())
            .and_modify(|interval| *interval = (*interval * 2).min(MAX_RETRY_INTERVAL))
            .or_insert(INITIAL_RETRY_INTERVAL);
        self.schedule(
            target,
            now + chrono::Duration::from_std(interval).unwrap(),
            now,
        );
    }

    fn take_due(&mut self, now: DateTime<Utc>) -> Option<String> {
        while let Some(Reverse((due, _, _))) = self.due.peek() {
            if *due > now {
                return None;
            }
            let Reverse((due, sequence, target)) = self.due.pop().unwrap();
            if self.current.get(&target) == Some(&(due, sequence)) {
                self.current.remove(&target);
                return Some(target);
            }
        }
        None
    }

    fn pending_after(&self, target: &str, now: DateTime<Utc>) -> bool {
        self.current.get(target).is_some_and(|(due, _)| *due > now)
    }

    fn observe(
        &mut self,
        target: String,
        outcome: Result<SessionWakeReconcileResult, WakeError>,
        now: DateTime<Utc>,
    ) {
        match outcome {
            Ok(result) => {
                self.retry_intervals.remove(&target);
                self.current.remove(&target);
                if let Some(due) = result.next_due_at {
                    self.schedule(target, due, now);
                }
            }
            Err(WakeError::Retry(error)) => {
                tracing::warn!(session_id = %target, %error,
                    "durable SessionInbox wake unconfirmed; scheduling bounded retry");
                self.schedule_retry(target, now);
            }
            Err(blocked) => {
                self.current.remove(&target);
                self.retry_intervals.remove(&target);
                // TerminalRecovery already reported the projection once for this version.
                if let WakeError::Blocked(error) = blocked {
                    tracing::error!(session_id = %target, %error,
                        "durable SessionInbox wake is blocked by absent authority");
                }
            }
        }
    }
}

struct HostWakeServices {
    observers: Arc<super::observer_subscriptions::ObserverSubscriptionCoordinator>,
    paced_loops: Arc<super::paced_loop::PacedLoops>,
    child_completion: Arc<ChildCompletionCoordinator>,
    notifications: NotificationRelayDeps,
}

/// One task handles exact due times and a paced index sweep. The index is
/// copied once per cycle; at most 32 Inbox inspections run per second. At
/// least 16 index slots remain available even under a continuous due backlog,
/// so a missed wake is revisited within 60 seconds plus ceil(index size / 16)
/// seconds for entries in a snapshot; entries created during a long sweep may
/// wait one extra sweep. Known due items are serviced in batches of at least
/// 16 per tick.
fn spawn_periodic(
    store: Arc<SessionStoreV2>,
    activation: Arc<SessionActivationRouter>,
    shutdown: CancellationToken,
    mut schedule: WakeSchedule,
    initial_ids: Vec<String>,
    services: Option<HostWakeServices>,
    mut terminal: TerminalRecovery,
) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(SCAN_TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut ids = initial_ids;
        let mut cursor = 0;
        let mut next_refresh = tokio::time::Instant::now() + INDEX_REFRESH_INTERVAL;
        let mut initial_sweep_pending = !ids.is_empty();
        let mut previous_depth = schedule.current.len();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tick.tick() => {}
            }
            let now = Utc::now();
            if let Some(services) = &services {
                services.observers.tick(now).await;
                services.paced_loops.tick(now).await;
            }
            if cursor >= ids.len() && tokio::time::Instant::now() >= next_refresh {
                ids = store
                    .list_index_entries()
                    .await
                    .into_iter()
                    .map(|entry| entry.id)
                    .collect();
                let indexed: HashSet<_> = ids.iter().map(String::as_str).collect();
                terminal
                    .settled
                    .retain(|id, _| indexed.contains(id.as_str()));
                cursor = 0;
                next_refresh = tokio::time::Instant::now() + INDEX_REFRESH_INTERVAL;
            }
            let mut budget = MAX_INSPECTIONS_PER_TICK;
            while budget > RESERVED_INDEX_INSPECTIONS {
                let Some(target) = schedule.take_due(now) else {
                    break;
                };
                budget -= 1;
                let outcome =
                    reconcile_candidate(&mut terminal, activation.as_ref(), &target).await;
                schedule.observe(target, outcome, now);
            }
            let mut examined = 0;
            while budget > 0 && examined < MAX_INSPECTIONS_PER_TICK && cursor < ids.len() {
                let target = &ids[cursor];
                cursor += 1;
                examined += 1;
                if schedule.pending_after(target, now) {
                    continue;
                }
                budget -= 1;
                let outcome = reconcile_candidate(&mut terminal, activation.as_ref(), target).await;
                schedule.observe(target.clone(), outcome, now);
            }
            // The heap can contain superseded deadlines. Count only the
            // current timer per target and report parked evidence separately.
            let depth = schedule.current.len();
            if examined > 0 && cursor == ids.len() {
                let terminal_blocks = terminal.terminal_blocks();
                if initial_sweep_pending {
                    initial_sweep_pending = false;
                    tracing::info!(
                        index_scanned = ids.len(),
                        index_remaining = 0,
                        wake_queue_depth = depth,
                        retrying = schedule.retry_intervals.len(),
                        terminal_blocks,
                        "completed paced initial SessionInbox wake sweep"
                    );
                } else {
                    tracing::debug!(
                        wake_queue_depth = depth,
                        retrying = schedule.retry_intervals.len(),
                        terminal_blocks,
                        "completed periodic SessionInbox wake sweep"
                    );
                }
            } else if depth != previous_depth {
                tracing::debug!(
                    wake_queue_depth = depth,
                    retrying = schedule.retry_intervals.len(),
                    "SessionInbox wake schedule changed"
                );
            }
            previous_depth = depth;
        }
    });
}

/// Inspect at most one tick's worth of indexed Sessions before serving. The
/// report distinguishes checked from queued targets; the same paced task
/// finishes the first sweep and keeps recovering later due/missed wakes.
#[cfg(test)]
pub(super) async fn reconcile_startup(
    store: Arc<SessionStoreV2>,
    activation: Arc<SessionActivationRouter>,
    shutdown: CancellationToken,
) -> WakeReport {
    reconcile_startup_inner(store, activation, shutdown, None, None).await
}

pub(super) async fn reconcile_startup_with_observers(
    store: Arc<SessionStoreV2>,
    activation: Arc<SessionActivationRouter>,
    shutdown: CancellationToken,
    observers: Arc<super::observer_subscriptions::ObserverSubscriptionCoordinator>,
    paced_loops: Arc<super::paced_loop::PacedLoops>,
    cache: bamboo_engine::SessionCache,
    child_completion: Arc<ChildCompletionCoordinator>,
    notifications: NotificationRelayDeps,
) -> WakeReport {
    reconcile_startup_inner(
        store,
        activation,
        shutdown,
        Some(HostWakeServices {
            observers,
            paced_loops,
            child_completion,
            notifications,
        }),
        Some(cache),
    )
    .await
}

async fn reconcile_startup_inner(
    store: Arc<SessionStoreV2>,
    activation: Arc<SessionActivationRouter>,
    shutdown: CancellationToken,
    services: Option<HostWakeServices>,
    cache: Option<bamboo_engine::SessionCache>,
) -> WakeReport {
    let mut terminal = TerminalRecovery {
        store: store.clone(),
        cutoff: Utc::now(),
        cache,
        notifications: services.as_ref().map(|host| host.notifications.clone()),
        child_completion: services
            .as_ref()
            .map(|services| services.child_completion.clone()),
        settled: HashMap::new(),
    };
    let mut report = WakeReport::default();
    let mut schedule = WakeSchedule::default();
    let entries = store.list_index_entries().await;
    let mut queued = Vec::new();
    for (index, entry) in entries.into_iter().enumerate() {
        if index >= STARTUP_INLINE_BUDGET {
            queued.push(entry.id);
            continue;
        }
        report.checked += 1;
        let outcome = reconcile_candidate(&mut terminal, activation.as_ref(), &entry.id).await;
        let now = Utc::now();
        match &outcome {
            Ok(result) if result.disposition.is_some() => report.attempted += 1,
            Ok(_) => {}
            Err(WakeError::BlockedProjection) => report.blocked += 1,
            Err(WakeError::Blocked(error)) => {
                report.blocked += 1;
                tracing::error!(session_id = %entry.id, %error,
                    "durable SessionInbox startup wake is blocked by absent authority");
            }
            Err(WakeError::Retry(error)) => {
                report.retrying += 1;
                tracing::warn!(session_id = %entry.id, %error,
                    "durable SessionInbox startup wake unconfirmed; scheduling retry");
            }
        }
        schedule.observe(entry.id, outcome, now);
    }
    report.index_remaining = queued.len();
    report.wake_queue_depth = schedule.current.len();
    report.terminal_blocks = terminal.terminal_blocks();
    spawn_periodic(
        store, activation, shutdown, schedule, queued, services, terminal,
    );
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use bamboo_agent_core::storage::Storage;
    use bamboo_domain::ActorDirectoryError;
    use bamboo_domain::{
        SessionActivationError, SessionActivationPolicy, SessionInboxConsumerId,
        SessionInboxLeaseRequest, SessionInboxLimits, SessionInboxPort, SessionMessageEnvelope,
    };
    use bamboo_engine::{
        SessionActivationLaunch, SessionActivationReserveOutcome, SessionActivationRouter,
        SessionActivationSpawner,
    };
    use bamboo_storage::FileSessionInbox;
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex,
    };

    struct TestSpawner {
        fail_once: AtomicBool,
        reservations: AtomicUsize,
        generations: Mutex<Vec<u64>>,
        launches: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl SessionActivationSpawner for TestSpawner {
        async fn reserve_activation(
            &self,
            _: &str,
            generation: u64,
        ) -> Result<SessionActivationReserveOutcome, SessionActivationError> {
            self.reservations.fetch_add(1, Ordering::SeqCst);
            self.generations.lock().unwrap().push(generation);
            if self.fail_once.swap(false, Ordering::SeqCst) {
                return Err(SessionActivationError::Internal(
                    "injected reservation failure".into(),
                ));
            }
            let launches = self.launches.clone();
            Ok(SessionActivationReserveOutcome::Reserved(
                SessionActivationLaunch::new("recovered-run", move || {
                    launches.fetch_add(1, Ordering::SeqCst);
                }),
            ))
        }
    }

    async fn seed(home: &std::path::Path) -> (Arc<SessionStoreV2>, Arc<FileSessionInbox>) {
        let store = Arc::new(SessionStoreV2::new(home.to_path_buf()).await.unwrap());
        store
            .save_session(&bamboo_domain::Session::new("wake-target", "model"))
            .await
            .unwrap();
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        inbox
            .deliver_with_activation_intent(
                &SessionMessageEnvelope::user_input("wake-target", "recover me"),
                SessionActivationPolicy::RespectSpecificWait,
                None,
            )
            .await
            .unwrap();
        (store, inbox)
    }

    async fn router(
        inbox: Arc<FileSessionInbox>,
        fail_once: bool,
    ) -> (Arc<SessionActivationRouter>, Arc<TestSpawner>) {
        let router = SessionActivationRouter::new();
        router.set_inbox(inbox);
        let spawner = Arc::new(TestSpawner {
            fail_once: AtomicBool::new(fail_once),
            reservations: AtomicUsize::new(0),
            generations: Mutex::new(Vec::new()),
            launches: Arc::new(AtomicUsize::new(0)),
        });
        router.set_spawner(spawner.clone()).await;
        (router, spawner)
    }

    #[actix_web::test]
    async fn host_startup_delivers_a_sealed_late_child_outcome_to_the_parent_provider() {
        use bamboo_agent_core::tools::{ToolExecutionContext, ToolOutcome};
        use bamboo_agent_core::{FunctionCall, Message, ToolCall, ToolSchema};
        use bamboo_domain::{ProviderModelRef, Session, SessionMessageBody};
        use bamboo_engine::execution::{
            ChildCompletion, ChildCompletionHandler, ChildCompletionSource,
        };
        use bamboo_llm::{Config, LLMChunk, LLMError, LLMProvider, LLMStream, ProviderRegistry};

        const PARENT: &str = "released-child-wait-parent";
        const FIRST: &str = "first-terminal-child";
        const CHILD: &str = "unreported-terminal-child";
        const FIRST_RESULT: &str = "FIRST_CHILD_SEALED_RESULT";
        const RESULT: &str = "LATE_CHILD_SEALED_RESULT";
        const PROVIDER: &str = "child-recovery-test";
        const MODEL: &str = "probe-model";

        struct Probe {
            seen: tokio::sync::mpsc::UnboundedSender<(usize, usize)>,
            finish_first: Option<Arc<tokio::sync::Semaphore>>,
        }
        #[async_trait]
        impl LLMProvider for Probe {
            async fn chat_stream(
                &self,
                messages: &[Message],
                _: &[ToolSchema],
                _: Option<u32>,
                _: &str,
            ) -> Result<LLMStream, LLMError> {
                let count = |result| {
                    messages
                        .iter()
                        .filter(|message| message.content.contains(result))
                        .count()
                };
                let counts = (count(FIRST_RESULT), count(RESULT));
                if counts.0 > 0 || counts.1 > 0 {
                    let _ = self.seen.send(counts);
                }
                if let Some(finish_first) = self.finish_first.as_ref() {
                    let _permit = finish_first.acquire().await.unwrap();
                }
                Ok(Box::pin(futures::stream::iter([
                    Ok(LLMChunk::Token("Handled the Child result".into())),
                    Ok(LLMChunk::Done),
                ])))
            }
        }

        async fn seal_child(state: &crate::AppState, id: &str, result: &str) -> ChildCompletion {
            let mut child = state.storage.load_session(id).await.unwrap().unwrap();
            child.add_message(Message::assistant(result, None));
            child.set_last_run_status("completed");
            let source = ChildCompletionSource::prepare_terminal_source_for_test(
                &mut child,
                &format!("{id}-terminal-run"),
            )
            .unwrap();
            state.storage.save_session(&child).await.unwrap();
            ChildCompletion {
                parent_session_id: PARENT.into(),
                child_session_id: id.into(),
                status: "completed".into(),
                error: None,
                completed_at: child.updated_at,
                source: Some(source),
            }
        }

        async fn wait_for_outcome_ack(state: &crate::AppState, child_id: &str) {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let parent = state.storage.load_session(PARENT).await.unwrap().unwrap();
                    let outcomes: Vec<SessionMessageEnvelope> = parent
                        .messages
                        .iter()
                        .filter_map(|message| message.metadata.as_ref()?.get("session_message"))
                        .filter_map(|record| serde_json::from_value(record.clone()).ok())
                        .filter(|envelope: &SessionMessageEnvelope| {
                            matches!(&envelope.body, SessionMessageBody::ChildOutcome(outcome)
                                if outcome.child_session_id == child_id)
                        })
                        .collect();
                    assert!(
                        outcomes.len() <= 1,
                        "duplicate Child outcomes for {child_id}"
                    );
                    if let Some(outcome) = outcomes.first() {
                        if state
                            .session_inbox
                            .was_admitted(PARENT, &outcome.id)
                            .await
                            .unwrap()
                        {
                            assert!(parent
                                .agent_runtime_state
                                .as_ref()
                                .is_none_or(|runtime| runtime.waiting_for_children.is_none()));
                            break;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("Child outcome for {child_id} was not checkpointed and ACKed")
            });
        }

        let home = tempfile::tempdir().unwrap();
        let workspace = home.path().canonicalize().unwrap();
        let mut config = Config::from_data_dir(Some(workspace.clone()));
        config.provider = PROVIDER.into();
        config
            .memory_mut()
            .get_or_insert_with(Default::default)
            .auto_dream_enabled = false;
        let (first_seen, mut received_first) = tokio::sync::mpsc::unbounded_channel();
        let finish_first = Arc::new(tokio::sync::Semaphore::new(0));
        let first_provider: Arc<dyn LLMProvider> = Arc::new(Probe {
            seen: first_seen,
            finish_first: Some(finish_first.clone()),
        });
        let original = crate::AppState::new_with_provider_for_legacy_ingress_test(
            workspace.clone(),
            config.clone(),
            first_provider.clone(),
        )
        .await
        .unwrap();
        original
            .provider_registry
            .replace_with(ProviderRegistry::new(
                HashMap::from([(PROVIDER.into(), first_provider)]),
                PROVIDER.into(),
            ));
        let mut parent = Session::new(PARENT, MODEL);
        parent.model_ref = Some(ProviderModelRef::new(PROVIDER, MODEL));
        parent.set_provider_name(PROVIDER);
        parent.workspace = Some(workspace.to_string_lossy().into());
        parent.set_workspace_path_meta(workspace.to_string_lossy());
        parent.title_generated = true;
        parent.add_message(Message::user("Use the Child results"));
        original.storage.save_session(&parent).await.unwrap();
        for id in [FIRST, CHILD] {
            let mut child = Session::new_child_of(id, &parent, MODEL, "Child");
            child.set_last_run_status("running");
            original.storage.save_session(&child).await.unwrap();
        }
        let call = ToolCall {
            id: "wait-for-first-child".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "SubAgent".into(),
                arguments: serde_json::json!({
                    "action": "wait", "wait_for": "any", "child_session_ids": [FIRST, CHILD]
                })
                .to_string(),
            },
        };
        let assistant_call = Message::assistant("", Some(vec![call.clone()]));
        let mut context = ToolExecutionContext::none(&call.id);
        context.session_id = Some(PARENT);
        context.root_session_id = Some(PARENT);
        let ToolOutcome::Completed(wait_result) = original
            .tools_for(crate::tools::ToolSurface::Root)
            .execute_with_context_outcome(&call, context)
            .await
            .unwrap()
        else {
            panic!("SubAgent wait must persist its real tool result");
        };
        assert!(
            wait_result.success,
            "SubAgent wait failed: {}",
            wait_result.result
        );
        let mut parent = original
            .storage
            .load_session(PARENT)
            .await
            .unwrap()
            .unwrap();
        assert!(parent
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .waiting_for_children
            .is_some());
        parent.add_message(assistant_call);
        parent.add_message(Message::tool_result(&call.id, wait_result.result));
        original.storage.save_session(&parent).await.unwrap();
        original
            .child_completion_coordinator
            .on_child_completed(seal_child(&original, FIRST, FIRST_RESULT).await)
            .await;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(20), received_first.recv())
                .await
                .expect("the real first outcome must open a Parent turn"),
            Some((1, 0)),
        );
        wait_for_outcome_ack(&original, FIRST).await;
        // Simulate Host loss in the gap after the final Child Session commit.
        // The still-running Parent finishes its earlier turn; no late callback runs.
        seal_child(&original, CHILD, RESULT).await;
        finish_first.add_permits(1);
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if original
                    .session_activation_router
                    .current_run_id(PARENT)
                    .await
                    .is_none()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the first Parent turn must finish before restarting");
        assert_eq!(
            original
                .session_inbox
                .inspect(PARENT)
                .await
                .unwrap()
                .pending,
            0
        );
        original.shutdown().await;
        drop(original);

        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let state = crate::AppState::new_with_test_provider_at_startup(
            workspace,
            config,
            Arc::new(Probe {
                seen: sent,
                finish_first: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(20), received.recv())
                .await
                .expect("the reopened Host must send exactly one late outcome to the Parent model"),
            Some((1, 1)),
        );

        wait_for_outcome_ack(&state, CHILD).await;
        let child = state.storage.load_session(CHILD).await.unwrap().unwrap();
        assert!(state
            .child_completion_coordinator
            .replay_terminal_child_outcome(&child)
            .await
            .unwrap());
        state.shutdown().await;
        assert!(received.try_recv().is_err());
    }

    #[tokio::test]
    async fn settled_history_is_skipped_and_a_later_inbox_still_wakes() {
        use bamboo_domain::{ActorActivationClaim, ActorActivationFinish, ActorDirectoryPort};
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
        let archive = bamboo_domain::Session::new("archived-root", "model");
        store.save_session(&archive).await.unwrap();
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let (router, spawner) = router(inbox.clone(), false).await;
        let mut recovery = TerminalRecovery {
            store: store.clone(),
            cutoff: Utc::now(),
            cache: None,
            child_completion: None,
            notifications: None,
            settled: HashMap::new(),
        };
        assert!(!recovery.inspect(&archive.id).await);
        let root = directory.path().join("sessions").join(&archive.id);
        assert!(!root.join("inbox").exists());
        let now = Utc::now();
        let activation = store
            .claim_activation(&ActorActivationClaim {
                actor_id: archive.id.clone(),
                run_id: "historical-run".into(),
                lease_owner: "historical-owner".into(),
                lease_expires_at: now + chrono::Duration::minutes(1),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        store
            .start_activation(&activation.fence(), now)
            .await
            .unwrap();
        store
            .finish_activation(&activation.fence(), now, ActorActivationFinish::Succeeded)
            .await
            .unwrap();

        assert!(
            recovery.inspect(&archive.id).await,
            "validate the historical Actor once"
        );
        assert!(recovery.settled.contains_key(&archive.id));
        assert!(!recovery.inspect(&archive.id).await);
        assert!(!root.join("inbox").exists());

        inbox
            .deliver_with_activation_intent(
                &SessionMessageEnvelope::user_input(&archive.id, "later input"),
                SessionActivationPolicy::RespectSpecificWait,
                None,
            )
            .await
            .unwrap();
        let Ok(result) = reconcile_candidate(&mut recovery, &router, &archive.id).await else {
            panic!("the newly eligible Inbox should wake");
        };
        assert!(result.disposition.is_some());
        assert_eq!(spawner.launches.load(Ordering::SeqCst), 1);
        assert!(recovery.settled.contains_key(&archive.id));
    }

    const CRASH_FIXTURE_DIR: &str = "BAMBOO_TERMINAL_CANDIDATE_CRASH_DIR";
    const CRASH_ROOT_ID: &str = "interrupted-root-finalization";

    async fn deliver_supervised_peer(
        store: &SessionStoreV2,
        inbox: &FileSessionInbox,
        operation: &str,
    ) -> (SessionMessageEnvelope, bamboo_domain::SessionInboxReceipt) {
        use bamboo_domain::{
            SessionCallerReference, SessionMessageKind, SessionMessageSource, SupervisorReference,
        };
        let supervisor: SupervisorReference = (&store
            .get_or_create_default_supervisor("model")
            .await
            .unwrap())
            .into();
        let source = store
            .load_session(&supervisor.session_id)
            .await
            .unwrap()
            .unwrap();
        let target = store
            .inspect_supervisor_current_user_target(&supervisor, CRASH_ROOT_ID)
            .await
            .unwrap();
        let mut envelope = SessionMessageEnvelope::user_input(CRASH_ROOT_ID, "finish once");
        envelope.id =
            bamboo_domain::supervisor_current_user_message_id(&supervisor, &target, operation);
        envelope.kind = SessionMessageKind::PeerMessage;
        envelope.source = SessionMessageSource::Session {
            session_id: supervisor.session_id.clone(),
        };
        envelope.correlation_id = Some(operation.into());
        let receipt = inbox
            .deliver_supervisor_current_user_followup(
                &SessionCallerReference::from(&source),
                &supervisor,
                &target,
                &envelope,
            )
            .await
            .unwrap();
        (envelope, receipt)
    }

    async fn write_root_main_before_actor_settlement(
        directory: &std::path::Path,
    ) -> (Arc<SessionStoreV2>, bamboo_domain::ActorDirectoryEntry) {
        use bamboo_domain::{
            ActorActivationClaim, ActorActivationStatus, ActorDirectoryPort, AgentRuntimeState,
            RootActorRuntimeWrite, Session,
        };
        let store = Arc::new(SessionStoreV2::new(directory.into()).await.unwrap());
        let mut root = Session::new(CRASH_ROOT_ID, "model");
        root.agent_runtime_state = Some(AgentRuntimeState::new(&root.id));
        root.set_last_run_status("running");
        store.save_session(&root).await.unwrap();
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let (envelope, receipt) =
            deliver_supervised_peer(&store, &inbox, "terminal-candidate-crash").await;
        let now = Utc::now();
        let live = store
            .claim_root_activation_observed(
                &ActorActivationClaim {
                    actor_id: root.id.clone(),
                    run_id: "root-run-before-crash".into(),
                    lease_owner: "crash-fixture-owner".into(),
                    lease_expires_at: now + chrono::Duration::seconds(12),
                    inbox_generation: 0,
                    placement_ref: None,
                    now,
                },
                &root,
            )
            .await
            .unwrap();
        store.start_activation(&live.fence(), now).await.unwrap();
        let owner = RootActorRuntimeWrite {
            fence: live.fence(),
            created_at: root.created_at,
            conversation_generation: root.conversation_generation_observation(),
        };
        let owned = store.bind_root_actor_inbox(&owner, inbox).unwrap();
        let claim = owned
            .claim_owned_receipt(
                &root.id,
                &receipt,
                Some(&owner.fence.run_id),
                &SessionInboxLeaseRequest {
                    consumer: SessionInboxConsumerId::new(),
                    now: Utc::now(),
                    duration: chrono::Duration::seconds(8),
                },
            )
            .await
            .unwrap()
            .unwrap();
        root.add_message(envelope.to_provider_message().unwrap());
        root.session_inbox_admission_mut()
            .record(receipt.id, receipt.generation);
        store
            .save_root_actor_input(&owner, &root, owned, &claim, Arc::new(|_| {}))
            .await
            .unwrap();
        let mut final_main = store.load_session(&root.id).await.unwrap().unwrap();
        final_main.set_last_run_status("completed");
        final_main.synchronize_terminal_runtime_status();
        store
            .save_finalized_root_actor_runtime(&owner, &mut final_main, None, Arc::new(|_| {}))
            .await
            .unwrap();
        let before = store.inspect_actor(&root.id).await.unwrap();
        assert_eq!(
            before.activation.as_ref().unwrap().status,
            ActorActivationStatus::Running
        );
        (store, before)
    }

    async fn pause_after_durable_root_finalization(directory: &std::path::Path) {
        let (_store, before) = write_root_main_before_actor_settlement(directory).await;
        let temp_marker = directory.join("crash-marker.tmp");
        tokio::fs::write(&temp_marker, serde_json::to_vec(&before).unwrap())
            .await
            .unwrap();
        tokio::fs::rename(&temp_marker, directory.join("crash-marker.json"))
            .await
            .unwrap();
        std::future::pending::<()>().await;
    }

    #[tokio::test]
    async fn restart_settles_root_after_main_commit_process_crash_without_launching() {
        use bamboo_domain::{ActorActivationStatus, ActorDirectoryEntry, ActorDirectoryPort};
        if let Some(path) = std::env::var_os(CRASH_FIXTURE_DIR) {
            pause_after_durable_root_finalization(std::path::Path::new(&path)).await;
            return;
        }

        let directory = tempfile::tempdir().unwrap();
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "app_state::wake_reconciler::tests::restart_settles_root_after_main_commit_process_crash_without_launching",
                "--nocapture",
            ])
            .env(CRASH_FIXTURE_DIR, directory.path())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let marker = directory.path().join("crash-marker.json");
        let before: ActorDirectoryEntry = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "fixture exited before Main commit"
                );
                match tokio::fs::read(&marker).await {
                    Ok(bytes) => break serde_json::from_slice(&bytes).unwrap(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Err(error) => panic!("{error}"),
                }
            }
        })
        .await
        .expect("fixture reached the durable Main boundary");
        child.start_kill().unwrap();
        assert!(!child.wait().await.unwrap().success());
        let activation = before.activation.unwrap();
        let main_path = directory
            .path()
            .join("sessions")
            .join(CRASH_ROOT_ID)
            .join("session.json");
        let main_before = tokio::fs::read(&main_path).await.unwrap();
        while Utc::now() <= activation.lease_expires_at {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        for _ in 0..2 {
            let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
            let inbox = Arc::new(FileSessionInbox::new(
                store.clone(),
                SessionInboxLimits::default(),
            ));
            let (router, spawner) = router(inbox, false).await;
            let cancellation = CancellationToken::new();
            let report = reconcile_startup(store.clone(), router, cancellation.clone()).await;
            cancellation.cancel();
            assert_eq!(report.attempted, 0);
            assert_eq!(spawner.reservations.load(Ordering::SeqCst), 0);
            assert_eq!(spawner.launches.load(Ordering::SeqCst), 0);
            let actor = store.inspect_actor(CRASH_ROOT_ID).await.unwrap();
            assert_eq!(actor.revision, before.revision + 1);
            let repaired = actor.activation.unwrap();
            assert_eq!(repaired.status, ActorActivationStatus::Succeeded);
            assert_eq!(repaired.fence(), activation.fence());
            let root = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
            assert_eq!(root.last_run_status().as_deref(), Some("completed"));
            assert_eq!(tokio::fs::read(&main_path).await.unwrap(), main_before);
        }
    }

    #[tokio::test]
    async fn unchanged_root_terminal_fact_mismatch_stops_repeated_inspection() {
        check_root_terminal_fact_recovery(false).await;
        check_root_terminal_fact_recovery(true).await;
    }

    async fn check_root_terminal_fact_recovery(finished: bool) {
        use bamboo_domain::{
            ActorActivationFinish, ActorActivationStatus, ActorDirectoryPort, ActorLogicalState,
        };

        let directory = tempfile::tempdir().unwrap();
        let (store, mut before) = write_root_main_before_actor_settlement(directory.path()).await;
        if finished {
            let fence = before.activation.as_ref().unwrap().fence();
            store
                .finish_activation(&fence, Utc::now(), ActorActivationFinish::Succeeded)
                .await
                .unwrap();
            before = store.inspect_actor(CRASH_ROOT_ID).await.unwrap();
            assert_eq!(before.actor.state, ActorLogicalState::Cold);
        }
        let activation = before.activation.unwrap();
        let mut recovery = TerminalRecovery {
            store: store.clone(),
            cutoff: Utc::now(),
            cache: None,
            child_completion: None,
            notifications: None,
            settled: HashMap::new(),
        };
        if activation.status.is_live() {
            recovery.inspect(CRASH_ROOT_ID).await;
            assert!(
                !recovery.settled.contains_key(CRASH_ROOT_ID),
                "the same live lease can still become eligible when it expires"
            );
        }
        let path = directory
            .path()
            .join("sessions")
            .join(CRASH_ROOT_ID)
            .join("session.json");
        let original =
            String::from_utf8(bamboo_storage::v2::read_session_main_snapshot(&path).unwrap())
                .unwrap();
        let session = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        let message = session
            .messages
            .iter()
            .find(|message| message.content.contains("finish once"))
            .expect("stored Supervisor input");
        let correct = serde_json::to_string(&message.content).unwrap();
        let wrong =
            serde_json::to_string(&message.content.replacen("finish once", "finish noon", 1))
                .unwrap();
        let damaged = ["", " "]
            .into_iter()
            .find_map(|space| {
                let prefix = format!("\"content\":{space}");
                let old = format!("{prefix}{correct}");
                (original.matches(&old).count() == 1)
                    .then(|| original.replacen(&old, &format!("{prefix}{wrong}"), 1))
            })
            .expect("one provider message with the original content");
        assert_eq!(damaged.len(), original.len());
        tokio::fs::write(&path, &damaged).await.unwrap();
        let damaged_session = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        let fact_failure = damaged_session
            .runtime_metadata
            .as_ref()
            .unwrap()
            .supervised_root_outcomes
            .as_ref()
            .unwrap()
            .finalized_for_fence(&damaged_session, &activation.fence())
            .unwrap_err();
        assert_eq!(
            fact_failure,
            "message.content differs from the input envelope"
        );
        if activation.status.is_live() {
            while Utc::now() <= activation.lease_expires_at {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }

        let failure = store
            .reconcile_session_runtime(&damaged_session, recovery.cutoff, None, Arc::new(|_| {}))
            .await
            .unwrap_err();
        assert!(matches!(
            failure
                .get_ref()
                .and_then(|source| source.downcast_ref::<ActorDirectoryError>()),
            Some(ActorDirectoryError::RootTerminalFactInvalid(
                "message.content differs from the input envelope"
            ))
        ));
        let inbox = path.with_file_name("inbox");
        let saved_inbox = path.with_file_name("inbox-before-inspection");
        tokio::fs::rename(&inbox, &saved_inbox).await.unwrap();
        assert!(
            recovery.inspect(CRASH_ROOT_ID).await,
            "the first terminal failure still checks Inbox readiness under lock"
        );
        assert!(
            !recovery.inspect(CRASH_ROOT_ID).await,
            "the unchanged terminal fact and absent Inbox need no locked check"
        );
        tokio::fs::rename(&saved_inbox, &inbox).await.unwrap();
        assert!(
            recovery.inspect(CRASH_ROOT_ID).await,
            "a newly present Inbox remains independently eligible"
        );
        let failed_version = recovery
            .settled
            .get(CRASH_ROOT_ID)
            .cloned()
            .expect("do not repeatedly reconcile an unchanged corrupt terminal fact");
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), damaged);
        let before_repair = store.inspect_actor(CRASH_ROOT_ID).await.unwrap();
        assert_eq!(before_repair.activation.as_ref().unwrap(), &activation);

        let replacement = path.with_extension("repaired.json");
        tokio::fs::write(&replacement, &original).await.unwrap();
        tokio::fs::rename(&replacement, &path).await.unwrap();
        recovery.inspect(CRASH_ROOT_ID).await;
        assert_ne!(recovery.settled.get(CRASH_ROOT_ID), Some(&failed_version));
        let repaired = store.inspect_actor(CRASH_ROOT_ID).await.unwrap();
        assert_eq!(
            repaired.activation.as_ref().unwrap().status,
            ActorActivationStatus::Succeeded
        );
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), original);
    }

    #[tokio::test]
    async fn failed_root_with_an_older_input_conflict_waits_for_transcript_repair() {
        use bamboo_domain::{
            ActorActivationClaim, ActorActivationFinish, ActorDirectoryPort, RootActorRuntimeWrite,
        };

        let home = tempfile::tempdir().unwrap();
        let (store, before) = write_root_main_before_actor_settlement(home.path()).await;
        store
            .finish_activation(
                &before.activation.unwrap().fence(),
                Utc::now(),
                ActorActivationFinish::Succeeded,
            )
            .await
            .unwrap();
        let directory = home.path().join("sessions").join(CRASH_ROOT_ID);
        let path = directory.join("session.json");
        let original =
            String::from_utf8(bamboo_storage::v2::read_session_main_snapshot(&path).unwrap())
                .unwrap();
        // The typed peer marker and its body remain intact. An unrelated
        // sibling field alone makes the historical provider message differ.
        let damaged = original.replacen(
            r#""session_message":"#,
            r#""unexpected":true,"session_message":"#,
            1,
        );
        assert_ne!(original, damaged);
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let (next, receipt) = deliver_supervised_peer(&store, &inbox, "second-operation").await;
        let mut candidate = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        let now = Utc::now();
        let run = store
            .claim_root_activation_observed(
                &ActorActivationClaim {
                    actor_id: CRASH_ROOT_ID.into(),
                    run_id: "second-run".into(),
                    lease_owner: "second-owner".into(),
                    lease_expires_at: now + chrono::Duration::minutes(1),
                    inbox_generation: receipt.generation,
                    placement_ref: None,
                    now,
                },
                &candidate,
            )
            .await
            .unwrap();
        store.start_activation(&run.fence(), now).await.unwrap();
        let owner = RootActorRuntimeWrite {
            fence: run.fence(),
            created_at: candidate.created_at,
            conversation_generation: candidate.conversation_generation_observation(),
        };
        let owned = store.bind_root_actor_inbox(&owner, inbox.clone()).unwrap();
        let claim = owned
            .claim_owned_receipt(
                CRASH_ROOT_ID,
                &receipt,
                Some(&run.run_id),
                &SessionInboxLeaseRequest {
                    consumer: SessionInboxConsumerId::new(),
                    now: Utc::now(),
                    duration: chrono::Duration::seconds(10),
                },
            )
            .await
            .unwrap()
            .unwrap();
        candidate.add_message(next.to_provider_message().unwrap());
        candidate
            .session_inbox_admission_mut()
            .record(next.id.clone(), receipt.generation);
        tokio::fs::write(&path, &damaged).await.unwrap();
        let error = store
            .save_root_actor_input(&owner, &candidate, owned.clone(), &claim, Arc::new(|_| {}))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("tracked Root input marker differs (generation 1, message.metadata"),
            "{error}"
        );
        assert!(!error.to_string().contains("unexpected"));
        assert!(!error.to_string().contains("finish once"));
        owned.release_owned(CRASH_ROOT_ID, &claim).await.unwrap();
        store
            .finish_activation(&run.fence(), Utc::now(), ActorActivationFinish::Failed)
            .await
            .unwrap();

        let pending = inbox
            .inspect_wake_readiness(CRASH_ROOT_ID, Utc::now())
            .await
            .unwrap();
        assert_eq!(pending.ready.as_ref().unwrap().id, next.id);
        let (activation, spawner) = router(inbox.clone(), false).await;
        let mut recovery = TerminalRecovery {
            store: store.clone(),
            cutoff: Utc::now(),
            cache: None,
            child_completion: None,
            notifications: None,
            settled: HashMap::new(),
        };
        for _ in 0..3 {
            let outcome = reconcile_candidate(&mut recovery, &activation, CRASH_ROOT_ID).await;
            assert_eq!(
                spawner.reservations.load(Ordering::SeqCst),
                0,
                "a new lease cannot repair an older input"
            );
            assert!(matches!(outcome, Err(WakeError::BlockedProjection)));
        }
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), damaged);
        assert!(!inbox.was_admitted(CRASH_ROOT_ID, &next.id).await.unwrap());
        assert_eq!(
            inbox
                .inspect_wake_readiness(CRASH_ROOT_ID, Utc::now())
                .await
                .unwrap(),
            pending
        );
        assert!(recovery.settled[CRASH_ROOT_ID].version.is_some());
        // Large inline transcripts have no cacheable physical version.
        // Recheck on every pass, and still leave the receipt alone.
        let large = damaged + &" ".repeat(2 * 1024 * 1024);
        tokio::fs::write(&path, large).await.unwrap();
        for _ in 0..2 {
            assert!(matches!(
                reconcile_candidate(&mut recovery, &activation, CRASH_ROOT_ID).await,
                Err(WakeError::BlockedProjection)
            ));
            assert!(recovery.settled[CRASH_ROOT_ID].version.is_none());
            assert_eq!(spawner.reservations.load(Ordering::SeqCst), 0);
        }
        let replacement = path.with_extension("repaired.json");
        tokio::fs::write(&replacement, &original).await.unwrap();
        tokio::fs::rename(replacement, &path).await.unwrap();
        assert!(
            reconcile_candidate(&mut recovery, &activation, CRASH_ROOT_ID)
                .await
                .is_ok()
        );
        assert_eq!(*spawner.generations.lock().unwrap(), [receipt.generation]);
        assert_eq!(spawner.launches.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn blocked_root_keeps_pending_inbox_until_projection_repair() {
        use bamboo_domain::{ActorActivationClaim, ActorDirectoryPort};

        let home = tempfile::tempdir().unwrap();
        let (store, before) = write_root_main_before_actor_settlement(home.path()).await;
        let lease = before.activation.unwrap();
        let directory = home.path().join("sessions").join(CRASH_ROOT_ID);
        let presentation = directory.join("metadata.json");
        let original = tokio::fs::read(&presentation).await.unwrap();
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let mut receipts = Vec::new();
        for message in ["pending", "later followup"] {
            receipts.push(
                inbox
                    .deliver_with_activation_intent(
                        &SessionMessageEnvelope::user_input(CRASH_ROOT_ID, message),
                        SessionActivationPolicy::RespectSpecificWait,
                        None,
                    )
                    .await
                    .unwrap(),
            );
        }
        let mut damaged: serde_json::Value = serde_json::from_slice(&original).unwrap();
        let root = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        damaged["base_metadata_version"] = root.metadata_version.into();
        damaged["metadata_version"] = (root.metadata_version + 2).into();
        tokio::fs::write(&presentation, serde_json::to_vec(&damaged).unwrap())
            .await
            .unwrap();
        while Utc::now() <= lease.lease_expires_at {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let actor = directory.join("actor-authority.json");
        let original_actor = tokio::fs::read(&actor).await.unwrap();
        let pending_files = || {
            let mut files = std::fs::read_dir(directory.join("inbox/new"))
                .unwrap()
                .map(|entry| {
                    let path = entry.unwrap().path();
                    let bytes = std::fs::read(&path).unwrap();
                    (path, bytes)
                })
                .collect::<Vec<_>>();
            files.sort();
            files
        };
        let before_files = pending_files();
        assert_eq!(before_files.len(), 2);
        let now = Utc::now();
        let pending = inbox
            .inspect_wake_readiness(CRASH_ROOT_ID, now)
            .await
            .unwrap();
        assert_eq!(
            pending.ready.as_ref().unwrap().generation,
            receipts[0].generation
        );
        let observed = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        let claim = ActorActivationClaim {
            actor_id: CRASH_ROOT_ID.into(),
            run_id: "successor".into(),
            lease_owner: "next-owner".into(),
            lease_expires_at: now + chrono::Duration::minutes(1),
            inbox_generation: receipts[0].generation,
            placement_ref: None,
            now,
        };
        assert_eq!(
            store
                .claim_root_activation_observed(&claim, &observed)
                .await
                .unwrap_err(),
            ActorDirectoryError::ProjectTransitionBlocked
        );

        let (router, spawner) = router(inbox.clone(), true).await;
        let mut recovery = TerminalRecovery {
            store: store.clone(),
            cutoff: now,
            cache: None,
            child_completion: None,
            notifications: None,
            settled: HashMap::new(),
        };
        let mut schedule = WakeSchedule::default();
        schedule.schedule_retry(CRASH_ROOT_ID.into(), now);
        assert_eq!(
            schedule
                .take_due(now + chrono::Duration::minutes(1))
                .as_deref(),
            Some(CRASH_ROOT_ID)
        );
        for _ in 0..3 {
            let outcome = reconcile_candidate(&mut recovery, &router, CRASH_ROOT_ID).await;
            assert!(matches!(outcome, Err(WakeError::BlockedProjection)));
            schedule.observe(CRASH_ROOT_ID.into(), outcome, Utc::now());
            assert!(
                !schedule.current.contains_key(CRASH_ROOT_ID),
                "deterministic conflict armed a retry"
            );
            assert!(!schedule.retry_intervals.contains_key(CRASH_ROOT_ID));
            assert_eq!(spawner.reservations.load(Ordering::SeqCst), 0);
        }

        // A blocked successor must not silence a local owner.
        let (owned, local) = self::router(inbox.clone(), false).await;
        let owner = owned
            .register_run(CRASH_ROOT_ID, &lease.run_id)
            .await
            .unwrap();
        assert!(matches!(
            reconcile_candidate(&mut recovery, &owned, CRASH_ROOT_ID).await,
            Ok(SessionWakeReconcileResult {
                disposition: Some(bamboo_domain::SessionActivationDisposition::ActiveNotified),
                ..
            })
        ));
        assert_eq!(local.reservations.load(Ordering::SeqCst), 0);
        owner.quarantine().await;
        assert_eq!(
            inbox
                .inspect_wake_readiness(CRASH_ROOT_ID, Utc::now())
                .await
                .unwrap(),
            pending
        );
        assert_eq!(tokio::fs::read(&actor).await.unwrap(), original_actor);
        assert_eq!(pending_files(), before_files);
        let repaired = presentation.with_extension("repaired.json");
        tokio::fs::write(&repaired, &original).await.unwrap();
        tokio::fs::rename(&repaired, &presentation).await.unwrap();
        spawner.fail_once.store(false, Ordering::SeqCst);
        let Ok(result) = reconcile_candidate(&mut recovery, &router, CRASH_ROOT_ID).await else {
            panic!("the repaired Root must wake");
        };
        assert!(result.disposition.is_some());
        assert_eq!(
            *spawner.generations.lock().unwrap(),
            [receipts[0].generation]
        );
        assert_eq!(spawner.launches.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn restarts_recheck_the_block_but_report_each_physical_version_once() {
        use std::io::{Read, Seek};

        let home = tempfile::tempdir().unwrap();
        let (store, _) = write_root_main_before_actor_settlement(home.path()).await;
        let root = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        drop(store);
        let directory = home.path().join("sessions").join(CRASH_ROOT_ID);
        let actor = directory.join("actor-authority.json");
        let evidence = tokio::fs::read(&actor).await.unwrap();
        let presentation = directory.join("metadata.json");
        let mut metadata: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(&presentation).await.unwrap()).unwrap();
        metadata["base_metadata_version"] = root.metadata_version.into();
        metadata["metadata_version"] = (root.metadata_version + 2).into();
        let damaged = serde_json::to_vec(&metadata).unwrap();
        let mut log = tempfile::tempfile().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(Mutex::new(log.try_clone().unwrap()))
            .finish();
        // Keep callsite interest independent of unrelated test threads.
        let _inactive = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let _guard = tracing::subscriber::set_default(subscriber);
        tracing::callsite::rebuild_interest_cache();
        for boot in 0..3 {
            if boot != 1 {
                // Replacing even identical bytes creates new physical evidence.
                let replacement = directory.join("new-metadata.json");
                tokio::fs::write(&replacement, &damaged).await.unwrap();
                tokio::fs::rename(replacement, &presentation).await.unwrap();
            }
            let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
            let inbox = Arc::new(FileSessionInbox::new(
                store.clone(),
                SessionInboxLimits::default(),
            ));
            let (router, spawner) = router(inbox, false).await;
            let shutdown = CancellationToken::new();
            let report = reconcile_startup(store, router, shutdown.clone()).await;
            shutdown.cancel();
            assert_eq!(report.blocked, 1);
            assert_eq!(report.terminal_blocks, 1);
            assert_eq!(report.wake_queue_depth, 0);
            assert_eq!(report.retrying, 0);
            assert_eq!(spawner.reservations.load(Ordering::SeqCst), 0);
            assert_eq!(tokio::fs::read(&actor).await.unwrap(), evidence);
            assert_eq!(tokio::fs::read(&presentation).await.unwrap(), damaged);
            log.rewind().unwrap();
            let mut output = String::new();
            log.read_to_string(&mut output).unwrap();
            assert_eq!(
                output
                    .lines()
                    .filter(|line| line.contains("ERROR")
                        && line.contains("metadata_version is outside the Actor projection window"))
                    .count(),
                if boot == 2 { 2 } else { 1 },
                "boot {boot}: {output}"
            );
        }
    }

    #[tokio::test]
    async fn unchanged_root_projection_revision_mismatch_stops_repeated_inspection() {
        use bamboo_domain::{ActorActivationStatus, ActorDirectoryPort, Message};

        let home = tempfile::tempdir().unwrap();
        let (store, before) = write_root_main_before_actor_settlement(home.path()).await;
        let directory = home.path().join("sessions").join(CRASH_ROOT_ID);
        let main = directory.join("session.json");
        let actor = directory.join("actor-authority.json");
        let presentation = directory.join("metadata.json");
        let original_main = tokio::fs::read(&main).await.unwrap();
        let original_actor = tokio::fs::read(&actor).await.unwrap();
        let original_presentation = tokio::fs::read(&presentation).await.unwrap();

        let root = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        let mut unfenced = root.clone();
        unfenced.add_message(Message::user("unfenced fixture input"));
        let rejection = store.save_session(&unfenced).await.unwrap_err();
        assert!(rejection
            .to_string()
            .contains("Unfenced Actor context mutation"));
        assert_eq!(tokio::fs::read(&main).await.unwrap(), original_main);
        assert_eq!(tokio::fs::read(&actor).await.unwrap(), original_actor);
        assert_eq!(
            tokio::fs::read(&presentation).await.unwrap(),
            original_presentation
        );

        // Model a persisted presentation revision outside the Actor's
        // accepted projection window, with otherwise valid Session evidence.
        let mut damaged: serde_json::Value =
            serde_json::from_slice(&original_presentation).unwrap();
        damaged["base_metadata_version"] = root.metadata_version.into();
        damaged["metadata_version"] = (root.metadata_version + 2).into();
        let damaged = serde_json::to_vec(&damaged).unwrap();
        tokio::fs::write(&presentation, &damaged).await.unwrap();

        let damaged_root = store.load_session(CRASH_ROOT_ID).await.unwrap().unwrap();
        let mut recovery = TerminalRecovery {
            store: store.clone(),
            cutoff: Utc::now(),
            cache: None,
            child_completion: None,
            notifications: None,
            settled: HashMap::new(),
        };
        let failure = store
            .reconcile_session_runtime(&damaged_root, recovery.cutoff, None, Arc::new(|_| {}))
            .await
            .unwrap_err();
        assert_eq!(
            failure
                .get_ref()
                .and_then(|source| source.downcast_ref::<ActorDirectoryError>()),
            Some(&ActorDirectoryError::RootTerminalFactInvalid(
                "metadata_version is outside the Actor projection window"
            ))
        );

        let inbox = directory.join("inbox");
        let retained_inbox = directory.join("inbox-before-projection-inspection");
        tokio::fs::rename(&inbox, &retained_inbox).await.unwrap();
        assert!(
            recovery.inspect(CRASH_ROOT_ID).await,
            "check Inbox on the first failure"
        );
        assert!(
            !recovery.inspect(CRASH_ROOT_ID).await,
            "the same failed projection must not be reconciled again"
        );
        let failed_version = recovery.settled.get(CRASH_ROOT_ID).cloned().unwrap();
        assert_eq!(tokio::fs::read(&presentation).await.unwrap(), damaged);
        assert_eq!(tokio::fs::read(&actor).await.unwrap(), original_actor);

        tokio::fs::rename(&retained_inbox, &inbox).await.unwrap();
        assert!(
            recovery.inspect(CRASH_ROOT_ID).await,
            "a new Inbox stays eligible"
        );
        assert_eq!(recovery.settled.get(CRASH_ROOT_ID), Some(&failed_version));

        let repaired = presentation.with_extension("repaired.json");
        tokio::fs::write(&repaired, &original_presentation)
            .await
            .unwrap();
        tokio::fs::rename(&repaired, &presentation).await.unwrap();
        let lease = before.activation.unwrap();
        while Utc::now() <= lease.lease_expires_at {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        recovery.inspect(CRASH_ROOT_ID).await;
        assert_ne!(recovery.settled.get(CRASH_ROOT_ID), Some(&failed_version));
        let settled = store
            .inspect_actor(CRASH_ROOT_ID)
            .await
            .unwrap()
            .activation
            .unwrap();
        assert_eq!(settled.status, ActorActivationStatus::Succeeded);
        assert_eq!(settled.fence(), lease.fence());
        assert_eq!(tokio::fs::read(&main).await.unwrap(), original_main);
    }

    #[tokio::test]
    async fn restart_reconciles_terminal_sessions_and_cache_without_migration_or_new_execution() {
        use bamboo_domain::{
            ActorActivationClaim, ActorActivationFinish, ActorDirectoryPort, AgentRuntimeState,
            AgentStatusState, Session,
        };
        let home = tempfile::tempdir().unwrap();
        let original = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let cache: bamboo_engine::SessionCache = Arc::default();
        let parent = Session::new("terminal-parent", "model");
        original.save_session(&parent).await.unwrap();
        let mut evidence = Vec::new();
        for (index, outcome, typed) in [
            (
                0,
                ActorActivationFinish::Succeeded,
                AgentStatusState::Completed,
            ),
            (
                1,
                ActorActivationFinish::Cancelled,
                AgentStatusState::Cancelled,
            ),
            (2, ActorActivationFinish::Failed, AgentStatusState::Failed),
        ] {
            for child in [false, true] {
                let mut session = if child {
                    Session::new_child_of(
                        format!("terminal-child-{index}"),
                        &parent,
                        "model",
                        "Child",
                    )
                } else {
                    Session::new(format!("terminal-root-{index}"), "model")
                };
                session.session_version = None;
                session.agent_runtime_state = Some(AgentRuntimeState::new(&session.id));
                session.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Running;
                session.set_last_run_status("running");
                original.save_session(&session).await.unwrap();
                let now = Utc::now();
                let activation = original
                    .claim_activation(&ActorActivationClaim {
                        actor_id: session.id.clone(),
                        run_id: format!("run-{index}"),
                        lease_owner: format!("synthetic-owner-{index}"),
                        lease_expires_at: now + chrono::Duration::minutes(5),
                        inbox_generation: 0,
                        placement_ref: None,
                        now,
                    })
                    .await
                    .unwrap();
                original
                    .start_activation(&activation.fence(), now)
                    .await
                    .unwrap();
                original
                    .finish_activation(&activation.fence(), now, outcome)
                    .await
                    .unwrap();
                let mut zombie = original.load_session(&session.id).await.unwrap().unwrap();
                zombie.agent_runtime_state.as_mut().unwrap().status =
                    AgentStatusState::Initializing;
                zombie.metadata.insert(
                    "agent.runtime.state".into(),
                    serde_json::to_string(zombie.agent_runtime_state.as_ref().unwrap()).unwrap(),
                );
                zombie.messages.clear();
                // Seed only this TempDir with the audited legacy split. The trusted
                // Actor/Main files are the actual commits, not enumeration stubs.
                let directory = if child {
                    home.path()
                        .join("sessions")
                        .join(&parent.id)
                        .join("children")
                        .join(&session.id)
                } else {
                    home.path().join("sessions").join(&session.id)
                };
                tokio::fs::write(
                    directory.join("runtime.json"),
                    serde_json::to_vec_pretty(&zombie).unwrap(),
                )
                .await
                .unwrap();
                let main = tokio::fs::read(directory.join("session.json"))
                    .await
                    .unwrap();
                cache.insert(
                    zombie.id.clone(),
                    Arc::new(bamboo_engine::SessionSnapshot::new(zombie)),
                );
                evidence.push((session.id, typed, main, directory));
            }
        }
        let mut unknown = Session::new("unknown-live-root", "model");
        unknown.agent_runtime_state = Some(AgentRuntimeState::new(&unknown.id));
        unknown.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Running;
        unknown.set_last_run_status("running");
        original.save_session(&unknown).await.unwrap();
        original.flush_search_index().await;
        drop(original);

        let reopened = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let inbox = Arc::new(FileSessionInbox::new(
            reopened.clone(),
            SessionInboxLimits::default(),
        ));
        let (router, spawner) = router(inbox, false).await;
        let shutdown = CancellationToken::new();
        let report = reconcile_startup_inner(
            reopened.clone(),
            router,
            shutdown.clone(),
            None,
            Some(cache.clone()),
        )
        .await;
        assert_eq!(report.checked, 8);
        assert_eq!(report.attempted, 0);
        assert_eq!(spawner.launches.load(Ordering::SeqCst), 0);
        shutdown.cancel();
        let mut replay = TerminalRecovery {
            store: reopened.clone(),
            cutoff: Utc::now() - chrono::Duration::hours(1),
            cache: Some(cache.clone()),
            child_completion: None,
            notifications: None,
            settled: HashMap::new(),
        };
        for (id, typed, main, directory) in evidence {
            let repaired = reopened.load_session(&id).await.unwrap().unwrap();
            assert_eq!(repaired.session_version, None);
            assert_eq!(repaired.agent_runtime_state.as_ref().unwrap().status, typed);
            assert_eq!(
                cache
                    .get(&id)
                    .unwrap()
                    .read()
                    .agent_runtime_state
                    .as_ref()
                    .unwrap()
                    .status,
                typed
            );
            let runtime = tokio::fs::read(directory.join("runtime.json"))
                .await
                .unwrap();
            replay.inspect(&id).await;
            assert_eq!(
                tokio::fs::read(directory.join("runtime.json"))
                    .await
                    .unwrap(),
                runtime
            );
            assert_eq!(
                tokio::fs::read(directory.join("session.json"))
                    .await
                    .unwrap(),
                main
            );
        }
        assert_eq!(
            reopened
                .load_session(&unknown.id)
                .await
                .unwrap()
                .unwrap()
                .agent_runtime_state
                .unwrap()
                .status,
            AgentStatusState::Running
        );
        assert!(!cache.contains_key(&unknown.id));
        reopened.flush_search_index().await;
    }

    #[tokio::test]
    async fn restart_recovers_immediate_inbox_intent_with_one_cold_owner() {
        let home = tempfile::tempdir().unwrap();
        let (original_store, original_inbox) = seed(home.path()).await;
        drop(original_inbox);
        drop(original_store);
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let (router, spawner) = router(inbox.clone(), false).await;
        let shutdown = CancellationToken::new();
        let report = reconcile_startup(store.clone(), router.clone(), shutdown.clone()).await;
        assert_eq!(report.attempted, 1);
        assert_eq!(report.retrying, 0);
        let repeated = reconcile_startup(store, router, shutdown.clone()).await;
        assert_eq!(repeated.attempted, 1);
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 1);
        assert_eq!(spawner.launches.load(Ordering::SeqCst), 1);
        shutdown.cancel();
    }

    #[tokio::test]
    async fn failed_startup_reservation_retries_the_same_durable_generation() {
        let home = tempfile::tempdir().unwrap();
        let (store, inbox) = seed(home.path()).await;
        let generation = inbox
            .inspect("wake-target")
            .await
            .unwrap()
            .activation_generation;
        let (router, spawner) = router(inbox.clone(), true).await;
        let shutdown = CancellationToken::new();
        let report = reconcile_startup(store, router, shutdown.clone()).await;
        assert_eq!(report.attempted, 0);
        assert_eq!(report.retrying, 1);
        assert_eq!(report.wake_queue_depth, 1);
        tokio::time::timeout(Duration::from_secs(3), async {
            while spawner.launches.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("failed startup wake must retry after reading the same Inbox");
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 2);
        assert_eq!(
            *spawner.generations.lock().unwrap(),
            vec![generation, generation]
        );
        shutdown.cancel();
    }

    #[tokio::test]
    async fn due_owned_lease_recovers_after_restart_without_early_wake() {
        let home = tempfile::tempdir().unwrap();
        let (original_store, original_inbox) = seed(home.path()).await;
        let now = Utc::now();
        let claim = original_inbox
            .claim_owned(
                "wake-target",
                1,
                None,
                &SessionInboxLeaseRequest {
                    consumer: SessionInboxConsumerId::new(),
                    now,
                    duration: chrono::Duration::seconds(2),
                },
            )
            .await
            .unwrap()
            .remove(0);
        drop(original_inbox);
        drop(original_store);
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        let (router, spawner) = router(inbox, false).await;
        let shutdown = CancellationToken::new();
        let report = reconcile_startup(store, router, shutdown.clone()).await;
        assert_eq!(report.attempted, 0);
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 0);
        assert_eq!(report.wake_queue_depth, 1);
        assert_eq!(report.retrying, 0);
        assert!(Utc::now() < claim.lease.expires_at);
        tokio::time::timeout(Duration::from_secs(5), async {
            while spawner.launches.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("due owned lease must wake from the startup deadline timer");
        assert!(Utc::now() >= claim.lease.expires_at);
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 1);
        shutdown.cancel();
    }

    #[tokio::test]
    async fn startup_wake_sweep_is_paced_and_completes_queued_targets() {
        let home = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let inbox = Arc::new(FileSessionInbox::new(
            store.clone(),
            SessionInboxLimits::default(),
        ));
        for index in 0..=STARTUP_INLINE_BUDGET {
            let target = format!("wake-{index}");
            store
                .save_session(&bamboo_domain::Session::new(target.as_str(), "model"))
                .await
                .unwrap();
            inbox
                .deliver_with_activation_intent(
                    &SessionMessageEnvelope::user_input(target.as_str(), "recover"),
                    SessionActivationPolicy::RespectSpecificWait,
                    None,
                )
                .await
                .unwrap();
        }
        let (router, spawner) = router(inbox, false).await;
        let shutdown = CancellationToken::new();
        let report = reconcile_startup(store, router, shutdown.clone()).await;
        assert_eq!(report.checked, STARTUP_INLINE_BUDGET);
        assert_eq!(report.index_remaining, 1);
        assert_eq!(report.wake_queue_depth, 0);
        assert_eq!(report.attempted, STARTUP_INLINE_BUDGET);
        tokio::time::timeout(Duration::from_secs(4), async {
            while spawner.launches.load(Ordering::SeqCst) <= STARTUP_INLINE_BUDGET {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("queued startup target must be reconciled by the paced task");
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 33);
        shutdown.cancel();
    }
}

#[cfg(test)]
#[path = "goal_restart_tests.rs"]
mod goal_restart_tests;
