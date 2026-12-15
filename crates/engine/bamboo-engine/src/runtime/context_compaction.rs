pub mod recovery;
use recovery::{PressureHistory, Recovery, TurnDecision};
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bamboo_compression::CompressionCandidatePlan;
use bamboo_config::ContextManagementStrategy;
use bamboo_domain::{ReasoningEffort, Session};
use bamboo_llm::LLMProvider;
use parking_lot::Mutex;
use serde::Serialize;
use tokio::sync::oneshot;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

use crate::llm_summarizer::SummarizationReport;

pub(crate) const AUTOMATIC_MESSAGE_SUMMARY_DEADLINE: Duration = Duration::from_secs(300);
const MAX_BACKGROUND_MESSAGE_SUMMARY_SESSIONS: usize = 64;

#[derive(Clone, Default)]
pub(crate) struct BackgroundMessageSummaries(Arc<Mutex<HashMap<String, BackgroundSummaryEntry>>>);

/// Speculation has its own slots and can never queue behind another job.
/// Keep the handle only for cancellation and per-session backpressure.
#[derive(Clone, Default)]
pub(crate) struct SegmentWarmups(Arc<Mutex<HashMap<String, AbortOnDropHandle<()>>>>);

impl SegmentWarmups {
    pub(crate) fn discard(&self, id: &str) {
        self.0.lock().remove(id);
    }

    pub(crate) fn start(
        &self,
        id: &str,
        stop: &CancellationToken,
        work: impl Future<Output = ()> + Send + 'static,
    ) {
        let mut jobs = self.0.lock();
        jobs.retain(|_, handle| !handle.is_finished());
        if jobs.len() >= 2 || jobs.contains_key(id) || stop.is_cancelled() {
            return;
        }
        let stop = stop.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.cancelled() => (),
                _ = tokio::time::timeout(AUTOMATIC_MESSAGE_SUMMARY_DEADLINE, async {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    work.await;
                }) => (),
            }
        });
        jobs.insert(id.to_owned(), AbortOnDropHandle::new(task));
    }
}

pub(crate) enum BackgroundSummaryContent {
    Exact(String),
    Generated {
        report: SummarizationReport,
        parts: Vec<bamboo_domain::SummaryMapReceipt>,
    },
}

pub(crate) struct BackgroundSummaryOutput {
    pub pressure: Option<recovery::Pressure>,
    pub route_digest: Option<[u8; 32]>,
    pub safe_window_percent: u8,
    pub candidate: CompressionCandidatePlan,
    pub content: BackgroundSummaryContent,
    pub model: String,
    pub provider: Weak<dyn LLMProvider>,
    pub effort: Option<ReasoningEffort>,
    pub instructions: Option<String>,
    pub pass_id: String,
    pub latency_ms: u64,
}

pub(crate) enum BackgroundSummaryPoll {
    Idle,
    PendingOrSettled,
    Ready(Box<BackgroundSummaryOutput>),
}

struct BackgroundSummaryEntry {
    admitted_at: Instant,
    created_at: chrono::DateTime<chrono::Utc>,
    conversation_revision: u64,
    last_compression_event_id: Option<String>,
    message_count: usize,
    cancelled: Option<CancellationToken>,
    pending: Option<PendingBackgroundSummary>,
}

struct PendingBackgroundSummary {
    result: oneshot::Receiver<Option<Box<BackgroundSummaryOutput>>>,
    task: AbortOnDropHandle<()>,
}

impl BackgroundMessageSummaries {
    pub(crate) fn busy(&self, id: &str) -> bool {
        self.0.lock().get(id).is_some_and(|e| e.pending.is_some())
    }
    pub(crate) fn poll(&self, session: &Session) -> BackgroundSummaryPoll {
        use BackgroundSummaryPoll::{Idle, PendingOrSettled, Ready};

        let mut entries = self.0.lock();
        Self::prune(&mut entries);
        let Some(entry) = entries.get_mut(&session.id) else {
            return Idle;
        };
        if entry.created_at != session.created_at
            || entry.conversation_revision != session.conversation_revision()
            || entry.last_compression_event_id.as_deref()
                != session
                    .compression_events
                    .last()
                    .map(|event| event.id.as_str())
            || entry.message_count > session.messages.len()
            || (entry.pending.is_none() && entry.message_count != session.messages.len())
        {
            entries.remove(&session.id);
            return Idle;
        }
        let Some(pending) = entry.pending.as_mut() else {
            return PendingOrSettled;
        };
        let result = match pending.result.try_recv() {
            Ok(result) => result,
            Err(oneshot::error::TryRecvError::Empty) => return PendingOrSettled,
            Err(oneshot::error::TryRecvError::Closed) => None,
        };
        entry.pending = None;
        // Prevent a failed generation or rejected candidate from immediately
        // starting again during preparation of the same transcript.
        entry.message_count = session.messages.len();
        result.map_or(PendingOrSettled, Ready)
    }

    pub(crate) fn start(
        &self,
        session: &Session,
        cancelled: Option<&CancellationToken>,
        generation: impl Future<Output = Option<BackgroundSummaryOutput>> + Send + 'static,
    ) {
        let mut entries = self.0.lock();
        Self::prune(&mut entries);
        if entries.contains_key(&session.id) {
            return;
        }
        if entries.len() >= MAX_BACKGROUND_MESSAGE_SUMMARY_SESSIONS {
            // An idle session may never poll a finished summary. Reclaim the
            // oldest finished slot without aborting an in-flight provider call.
            let Some(oldest_finished) = entries
                .iter()
                .filter(|(_, entry)| {
                    entry
                        .pending
                        .as_ref()
                        .is_none_or(|job| job.task.is_finished())
                })
                .min_by_key(|(_, entry)| entry.admitted_at)
                .map(|(id, _)| id.clone())
            else {
                tracing::debug!(session_id = %session.id, "Background message summary capacity reached");
                return;
            };
            entries.remove(&oldest_finished);
        }
        let (sender, result) = oneshot::channel();
        let cancelled = cancelled.cloned();
        let stop = cancelled.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = async {
                    match stop {
                        Some(stop) => stop.cancelled().await,
                        None => std::future::pending().await,
                    }
                } => (),
                output = generation => { let _ = sender.send(output.map(Box::new)); }
            }
        });
        entries.insert(
            session.id.clone(),
            BackgroundSummaryEntry {
                admitted_at: Instant::now(),
                created_at: session.created_at,
                conversation_revision: session.conversation_revision(),
                last_compression_event_id: session.compression_events.last().map(|e| e.id.clone()),
                message_count: session.messages.len(),
                cancelled,
                pending: Some(PendingBackgroundSummary {
                    result,
                    task: AbortOnDropHandle::new(task),
                }),
            },
        );
    }

    pub(crate) fn discard(&self, session_id: &str) {
        self.0.lock().remove(session_id);
    }

    #[cfg(test)]
    pub(crate) fn result_ready(&self, session_id: &str) -> bool {
        self.0
            .lock()
            .get(session_id)
            .and_then(|entry| entry.pending.as_ref())
            .is_some_and(|pending| !pending.result.is_empty())
    }

    fn prune(entries: &mut HashMap<String, BackgroundSummaryEntry>) {
        entries.retain(|_, entry| {
            !entry
                .cancelled
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
        });
    }
}

#[cfg(test)]
mod background_message_summary_tests {
    use super::*;

    #[tokio::test]
    async fn background_summary_capacity_reclaims_a_finished_unpolled_job() {
        let summaries = BackgroundMessageSummaries::default();
        let first = Session::new("first", "test-model");
        let (release, finish) = oneshot::channel();
        summaries.start(&first, None, async {
            finish.await.unwrap();
            None
        });
        for index in 1..MAX_BACKGROUND_MESSAGE_SUMMARY_SESSIONS {
            let session = Session::new(format!("active-{index}"), "test-model");
            summaries.start(&session, None, std::future::pending());
        }
        let extra = Session::new("extra", "test-model");
        summaries.start(&extra, None, std::future::pending());
        assert!(!summaries.0.lock().contains_key(&extra.id));

        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !summaries.0.lock()[&first.id]
                .pending
                .as_ref()
                .unwrap()
                .task
                .is_finished()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        summaries.start(&extra, None, std::future::pending());
        let entries = summaries.0.lock();
        assert_eq!(entries.len(), MAX_BACKGROUND_MESSAGE_SUMMARY_SESSIONS);
        assert!(!entries.contains_key(&first.id));
        assert!(entries.contains_key(&extra.id));
    }
}

pub(crate) struct AutomaticMessageSummaryAttempt {
    fingerprint: u64,
    provider: Weak<dyn LLMProvider>,
}

impl AutomaticMessageSummaryAttempt {
    pub(crate) fn new(fingerprint: u64, provider: &Arc<dyn LLMProvider>) -> Self {
        Self {
            fingerprint,
            provider: Arc::downgrade(provider),
        }
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.fingerprint == other.fingerprint && Weak::ptr_eq(&self.provider, &other.provider)
    }
}

pub(crate) enum AutomaticMessageSummaryNoProgress {
    AboveTarget(AutomaticMessageSummaryAttempt),
    ProviderRequestAboveTarget {
        summary: AutomaticMessageSummaryAttempt,
        projection: AutomaticMessageSummaryAttempt,
    },
    TimedOut {
        summary: AutomaticMessageSummaryAttempt,
        // An empty set defers the attempt. Only prompt fingerprints are
        // retained here. The bounded retry cache owns the actual results.
        resume_maps: std::collections::HashSet<[u8; 32]>,
    },
}

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "phase", rename_all = "snake_case")]
pub(crate) enum CompactionPhase {
    Preparing,
    Summarizing { part: usize, total: usize },
    Merging { part: usize, total: usize },
    Validating,
    Saving,
}

#[derive(Serialize)]
pub struct ContextCompactionSnapshot {
    pub id: String,
    pub strategy: Option<ContextManagementStrategy>,
    pub elapsed_ms: u64,
    pub reused_parts: usize,
    pub cancellable: bool,
    pub background: bool,
    pub can_watch_recovery: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery: Option<Recovery>,
    #[serde(flatten)]
    phase: CompactionPhase,
    #[serde(skip)]
    created_at: chrono::DateTime<chrono::Utc>,
    #[serde(skip)]
    conversation_revision: u64,
}

impl ContextCompactionSnapshot {
    /// The disk read may have observed a reset or a commit after the live read.
    pub fn is_active_for(&self, session: &Session) -> bool {
        self.created_at == session.created_at
            && self.conversation_revision == session.conversation_revision()
            && !session
                .compression_events
                .iter()
                .any(|event| event.id == self.id)
    }
}

// This observes work owned by the normal execution/compaction writer. It never
// authorizes a write. An attempt lives as long as its owning future.
#[derive(Clone, Default)]
pub(crate) struct ContextCompactions {
    active: Arc<Mutex<HashMap<String, Weak<ContextCompaction>>>>,
    pub(crate) parts: crate::llm_summarizer::PartCache,
    ended: Arc<Mutex<HashMap<String, LastAttempt>>>,
    pressure: PressureHistory,
}

/// A short-lived diagnostic, never evidence of a successful checkpoint.
/// A reset, subsequent attempt or new durable result invalidates it.
#[derive(Clone, Serialize)]
pub struct LastAttempt {
    id: String,
    outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    recovery: Option<Recovery>,
    #[serde(skip)]
    at: Instant,
    #[serde(skip)]
    created_at: chrono::DateTime<chrono::Utc>,
    #[serde(skip)]
    revision: u64,
    #[serde(skip)]
    base_event: Option<String>,
}

impl ContextCompactions {
    pub(crate) fn last(&self, session: &Session) -> Option<LastAttempt> {
        let ended = self.ended.lock();
        let last = ended.get(&session.id)?;
        (last.at.elapsed() < Duration::from_secs(600)
            && last.created_at == session.created_at
            && last.revision == session.conversation_revision()
            && last.base_event.as_deref()
                == session
                    .compression_events
                    .last()
                    .map(|event| event.id.as_str()))
        .then(|| {
            let mut snapshot = last.clone();
            if let Some(recovery) = &mut snapshot.recovery {
                recovery.refresh();
            }
            snapshot
        })
    }

    pub(crate) fn begin(&self, session: &Session) -> Arc<ContextCompaction> {
        self.register(session, None)
    }

    pub(crate) fn register(
        &self,
        session: &Session,
        manual_cancel: Option<CancellationToken>,
    ) -> Arc<ContextCompaction> {
        self.register_attempt(session, manual_cancel, None)
    }

    pub(crate) fn background(&self, session: &Session, pass_id: String) -> Arc<ContextCompaction> {
        self.register_attempt(session, None, Some(pass_id))
    }

    fn register_attempt(
        &self,
        session: &Session,
        manual_cancel: Option<CancellationToken>,
        background_id: Option<String>,
    ) -> Arc<ContextCompaction> {
        let attempt = Arc::new(ContextCompaction {
            background: background_id.is_some(),
            reused_parts: Default::default(),
            id: background_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            base_event: session
                .compression_events
                .last()
                .map(|event| event.id.clone()),
            outcome: Mutex::new(None),
            recovery: Default::default(),
            supervisor: session.supervisor_incarnation_id(),
            decision: Default::default(),
            deadline_context: Default::default(),
            session_id: session.id.clone(),
            created_at: session.created_at,
            conversation_revision: session.conversation_revision(),
            started: Instant::now(),
            manual_cancel,
            state: Mutex::new((None, CompactionPhase::Preparing)),
            registry: self.clone(),
        });
        let mut active = self.active.lock();
        active.insert(session.id.clone(), Arc::downgrade(&attempt));
        self.ended.lock().remove(&session.id);
        attempt
    }

    pub(crate) fn current(&self, id: &str) -> Option<Arc<ContextCompaction>> {
        self.active.lock().get(id).and_then(Weak::upgrade)
    }

    pub(crate) fn snapshot(&self, id: &str) -> Option<ContextCompactionSnapshot> {
        let attempt = self.current(id)?;
        let (strategy, phase) = *attempt.state.lock();
        let recovery = attempt.recovery.lock().clone();
        Some(ContextCompactionSnapshot {
            id: attempt.id.clone(),
            strategy,
            background: attempt.background,
            can_watch_recovery: attempt.can_watch(),
            recovery,
            reused_parts: attempt
                .reused_parts
                .load(std::sync::atomic::Ordering::Relaxed),
            cancellable: attempt.manual_cancel.is_some()
                && !matches!(phase, CompactionPhase::Saving),
            elapsed_ms: attempt.started.elapsed().as_millis().min(u64::MAX as u128) as u64,
            phase,
            created_at: attempt.created_at,
            conversation_revision: attempt.conversation_revision,
        })
    }
}

pub struct ContextCompaction {
    pub(crate) reused_parts: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) id: String,
    session_id: String,
    created_at: chrono::DateTime<chrono::Utc>,
    conversation_revision: u64,
    started: Instant,
    manual_cancel: Option<CancellationToken>,
    background: bool,
    outcome: Mutex<Option<&'static str>>,
    recovery: Mutex<Option<Recovery>>,
    decision: Mutex<TurnDecision>,
    supervisor: Option<uuid::Uuid>,
    deadline_context: Mutex<Option<Recovery>>,
    base_event: Option<String>,
    state: Mutex<(Option<ContextManagementStrategy>, CompactionPhase)>,
    registry: ContextCompactions,
}

impl ContextCompaction {
    pub(crate) fn select_strategy(&self, strategy: ContextManagementStrategy) {
        self.state.lock().0 = Some(strategy);
    }

    pub(crate) fn set_phase(&self, phase: CompactionPhase) {
        self.state.lock().1 = phase;
    }

    pub fn record_outcome(&self, outcome: &'static str) {
        *self.outcome.lock() = Some(outcome);
    }

    pub(crate) fn request_cancel(&self) -> bool {
        let state = self.state.lock();
        let Some(cancel) = &self.manual_cancel else {
            return false;
        };
        if matches!(state.1, CompactionPhase::Saving) {
            return false;
        }
        cancel.cancel();
        true
    }

    pub async fn cancelled(&self) {
        if let Some(cancel) = &self.manual_cancel {
            cancel.cancelled().await;
        } else {
            std::future::pending::<()>().await;
        }
    }

    /// Cancellation and the irreversible checkpoint share one lock.
    pub fn begin_manual_save(&self) -> bool {
        let mut state = self.state.lock();
        if self
            .manual_cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return false;
        }
        state.1 = CompactionPhase::Saving;
        true
    }

    pub fn saving(&self) {
        self.set_phase(CompactionPhase::Saving);
    }
}

impl Drop for ContextCompaction {
    fn drop(&mut self) {
        let mut active = self.registry.active.lock();
        if active
            .get(&self.session_id)
            .is_some_and(|current| std::ptr::eq(current.as_ptr(), self))
        {
            active.remove(&self.session_id);
            if let Some(outcome) = *self.outcome.get_mut() {
                let mut ended = self.registry.ended.lock();
                if ended.len() >= 128 {
                    if let Some(oldest) = ended
                        .iter()
                        .min_by_key(|(_, entry)| entry.at)
                        .map(|(key, _)| key.clone())
                    {
                        ended.remove(&oldest);
                    }
                }
                ended.insert(
                    self.session_id.clone(),
                    LastAttempt {
                        id: self.id.clone(),
                        outcome,
                        recovery: self.recovery.get_mut().take().map(Recovery::ended),
                        at: Instant::now(),
                        created_at: self.created_at,
                        revision: self.conversation_revision,
                        base_event: self.base_event.clone(),
                    },
                );
            }
        }
    }
}
