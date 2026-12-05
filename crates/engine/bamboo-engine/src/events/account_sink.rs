//! Account-wide durable change-feed sink.
//!
//! This is the single choke point the feed is built around. The three existing
//! per-session event paths (the interactive execute forwarder, the synchronous
//! `publish_replayable_session_event` helper, and the engine forwarder) each
//! also hand their events to this sink. Before committing a session mutation,
//! reserve queue capacity so its account event cannot be lost to a full inbox.
//!
//! A **single writer task per sink** owns its live broadcast ordering. Durable
//! sequence allocation and append are additionally serialized by one fixed
//! account-journal file claim, so rolling Bamboo processes cannot allocate the
//! same sequence or duplicate a confirmed transition.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bamboo_agent_core::AgentEvent;
use bamboo_domain::{RootActorRuntimeWrite, Storage};
use bamboo_memory::ledger_store::LedgerStore;
use chrono::Utc;
use fs2::FileExt;
use tokio::sync::oneshot;
use tokio::sync::{broadcast, mpsc};

use super::change_feed::ChangeEvent;
use super::journal::{AccountJournalEntry, EventJournal};

/// Bounded inbox to the writer task. Async session publications reserve
/// capacity before taking their publication guards.
const INBOX_CAPACITY: usize = 1024;

/// Live-tail ring capacity. Larger than the per-session channel because the
/// account feed multiplexes all sessions and a bigger ring reduces `Lagged`
/// for resuming clients (the journal is the durable backstop regardless).
const BROADCAST_CAPACITY: usize = 4096;

/// Boot-time retention: keep at most this many journal files (each ~8 MiB), so
/// disk stays bounded (~512 MiB) without semantic compaction. Clients whose
/// cursor falls below the retained window full-resync via `feed_reset`.
const RETAINED_FILES: usize = 64;
const JOURNAL_LOCK_FILE: &str = ".account-journal.lock";
const CONFIRMATION_TIMEOUT: Duration = Duration::from_secs(30);

/// An event accepted by the sink before seq/ts assignment: `(session_id,
/// event)`. The session id is the caller's known routing context.
pub type PendingEvent = (Option<String>, AgentEvent);

enum QueuedEvent {
    Legacy(PendingEvent),
    DeletedSessions(Vec<String>),
    ChildTerminal {
        pending: PendingEvent,
        completion_id: String,
    },
    RootActor {
        storage: Arc<dyn Storage>,
        owner: RootActorRuntimeWrite,
        pending: PendingEvent,
        receipt: oneshot::Sender<bool>,
    },
}

pub struct ReservedAccountEvent {
    permit: mpsc::OwnedPermit<QueuedEvent>,
    event: Box<QueuedEvent>,
}

impl ReservedAccountEvent {
    pub fn enqueue(self) {
        self.permit.send(*self.event);
    }
}

/// Capacity reserved before storage commits. The mutation builds the event
/// from the committed state and sends it without awaiting under a write guard.
pub struct ReservedSessionMutation(mpsc::OwnedPermit<QueuedEvent>);

impl ReservedSessionMutation {
    pub fn enqueue(self, session_id: &str, event: AgentEvent) {
        debug_assert!(event.is_durable_change());
        debug_assert_eq!(event.session_id(), Some(session_id));
        self.0
            .send(QueuedEvent::Legacy((Some(session_id.to_owned()), event)));
    }

    /// The exact subtree is known only after deletion. One reserved queue
    /// slot covers the operation even when it removes more than a queue's
    /// worth of sessions.
    pub fn enqueue_deletions(self, session_ids: Vec<String>) {
        if !session_ids.is_empty() {
            self.0.send(QueuedEvent::DeletedSessions(session_ids));
        }
    }
}

pub(crate) async fn reserve_account_slot<T>(
    sender: &mpsc::Sender<T>,
) -> std::io::Result<mpsc::OwnedPermit<T>> {
    match tokio::time::timeout(CONFIRMATION_TIMEOUT, sender.clone().reserve_owned()).await {
        Ok(Ok(permit)) => Ok(permit),
        Ok(Err(_)) => Err(std::io::Error::new(
            std::io::ErrorKind::BrokenPipe,
            "account change-feed queue closed",
        )),
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "account change-feed queue capacity timed out",
        )),
    }
}

type ConfirmationWaiter = (u64, oneshot::Sender<bool>);
type ConfirmationWaiters = Arc<Mutex<HashMap<String, Vec<ConfirmationWaiter>>>>;
type LatestConfigStates = Arc<Mutex<HashMap<String, ConfigEventKind>>>;

struct WriterDedupState {
    delivered_lifecycle_ids: HashSet<String>,
    latest_config_states: LatestConfigStates,
    delivered_changed_ids: HashSet<String>,
    confirmation_waiters: ConfirmationWaiters,
}

/// Account-wide durable change-feed sink. Construct once per [`AppState`].
pub struct AccountEventSink {
    /// Last-assigned seq. The writer task owns assignment; this is exposed only
    /// for diagnostics ([`Self::latest_seq`]).
    seq: Arc<AtomicU64>,
    /// Inbox to the writer task.
    tx: mpsc::Sender<QueuedEvent>,
    legacy_inbox: mpsc::Sender<PendingEvent>,
    /// Live account tail. `Arc` keeps fan-out to many subscribers cheap.
    broadcast: broadcast::Sender<Arc<ChangeEvent>>,
    /// Journal directory, for stateless replay reads on the `/stream` path.
    events_dir: PathBuf,
    /// Count of events dropped due to a full inbox (should remain 0).
    dropped: Arc<AtomicU64>,
    confirmation_waiters: ConfirmationWaiters,
    latest_config_states: LatestConfigStates,
    next_waiter_id: AtomicU64,
}

impl AccountEventSink {
    /// Open the journal (recovering the max seq) and spawn the writer task.
    pub fn new(events_dir: PathBuf) -> std::io::Result<Arc<Self>> {
        Self::with_inbox_capacity(events_dir, INBOX_CAPACITY)
    }

    fn with_inbox_capacity(
        events_dir: PathBuf,
        inbox_capacity: usize,
    ) -> std::io::Result<Arc<Self>> {
        // Build the boot snapshot under the same fixed claim used by appends.
        // Otherwise a rolling process could observe the new max sequence but
        // miss the corresponding confirmation id and later duplicate it.
        let (durable_events, max_seq) = load_durable_snapshot(&events_dir)?;
        let delivered_lifecycle_ids = durable_events
            .iter()
            .filter_map(|entry| {
                lifecycle_event_id(&entry.change.event, entry.child_completion_id.as_deref())
            })
            .collect::<HashSet<_>>();
        let mut durable_config_states = HashMap::new();
        for entry in &durable_events {
            if let Some((key, kind)) = config_event_state(&entry.change.event) {
                durable_config_states.insert(key, kind);
            }
        }
        let delivered_changed_ids = durable_events
            .iter()
            .filter_map(|entry| config_event_id(&entry.change.event))
            .collect::<HashSet<_>>();
        let seq = Arc::new(AtomicU64::new(max_seq));
        let (tx, rx) = mpsc::channel(inbox_capacity);
        let (legacy_inbox, mut legacy_rx) = mpsc::channel(inbox_capacity);
        let legacy_writer = tx.clone();
        tokio::spawn(async move {
            while let Some(event) = legacy_rx.recv().await {
                if legacy_writer
                    .send(QueuedEvent::Legacy(event))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
        let (btx, _brx) = broadcast::channel(BROADCAST_CAPACITY);
        let confirmation_waiters = Arc::new(Mutex::new(HashMap::new()));
        let latest_config_states = Arc::new(Mutex::new(durable_config_states));

        let writer_events_dir = events_dir.clone();
        let sink = Arc::new(Self {
            seq: seq.clone(),
            tx,
            legacy_inbox,
            broadcast: btx.clone(),
            events_dir,
            dropped: Arc::new(AtomicU64::new(0)),
            confirmation_waiters: Arc::clone(&confirmation_waiters),
            latest_config_states: Arc::clone(&latest_config_states),
            next_waiter_id: AtomicU64::new(1),
        });

        tokio::spawn(writer_loop(
            rx,
            writer_events_dir,
            seq,
            btx,
            WriterDedupState {
                delivered_lifecycle_ids,
                latest_config_states,
                delivered_changed_ids,
                confirmation_waiters,
            },
        ));
        Ok(sink)
    }

    /// Record an event onto the change feed, if it is durable.
    ///
    /// `session_id` is the caller's known session context (forwarders are
    /// per-session) and wins over [`AgentEvent::session_id`] so terminal events
    /// (`Complete`/`Cancelled`/`Error`, which carry no id) still route to the
    /// right session. Never blocks: ephemeral events are filtered out before
    /// any clone, then the durable event is `try_send`-ed.
    pub fn record(&self, session_id: Option<&str>, event: &AgentEvent) {
        if !event.is_durable_change() {
            return;
        }
        let sid = session_id
            .map(|s| s.to_string())
            .or_else(|| event.session_id().map(|s| s.to_string()));
        if self
            .tx
            .try_send(QueuedEvent::Legacy((sid, event.clone())))
            .is_err()
        {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            tracing::warn!("account change-feed inbox full or closed; event dropped");
        }
    }

    /// Open a Ledger store whose successful mutations reach the account feed.
    pub fn ledger_store(self: &Arc<Self>, data_dir: impl Into<PathBuf>) -> LedgerStore {
        let sink = Arc::clone(self);
        LedgerStore::new(data_dir).with_change_reservation(move || {
            let sender = sink.tx.clone();
            async move {
                let permit = tokio::time::timeout(CONFIRMATION_TIMEOUT, sender.reserve_owned())
                    .await
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "Ledger change feed is busy",
                        )
                    })?
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "Ledger change feed is unavailable",
                        )
                    })?;
                Ok(move |change| {
                    permit.send(QueuedEvent::Legacy((
                        None,
                        AgentEvent::LedgerRecordChanged { change },
                    )));
                })
            }
        })
    }

    /// Reserve a durable frame before taking a local session publication lock.
    /// The caller can drop the reservation if its session publication retires.
    pub async fn reserve_session_event(
        &self,
        session_id: &str,
        event: &AgentEvent,
    ) -> std::io::Result<Option<ReservedAccountEvent>> {
        if !event.is_durable_change() {
            return Ok(None);
        }
        Ok(Some(ReservedAccountEvent {
            permit: reserve_account_slot(&self.tx).await?,
            event: Box::new(QueuedEvent::Legacy((
                Some(session_id.to_owned()),
                event.clone(),
            ))),
        }))
    }

    /// Reserve capacity before a Session mutation takes physical write guards.
    /// Dropping an unused reservation (including a failed mutation) sends no event.
    pub async fn reserve_session_mutation(&self) -> std::io::Result<ReservedSessionMutation> {
        Ok(ReservedSessionMutation(
            reserve_account_slot(&self.tx).await?,
        ))
    }

    pub(crate) async fn reserve_child_terminal_event(
        &self,
        session_id: &str,
        event: &AgentEvent,
        completion_id: String,
    ) -> std::io::Result<ReservedAccountEvent> {
        let routed_session = match event {
            AgentEvent::SubAgentCompleted {
                parent_session_id, ..
            } => parent_session_id.as_str(),
            AgentEvent::SessionHistoryCommitted { session_id } => session_id.as_str(),
            _ => "",
        };
        if routed_session.is_empty() || routed_session != session_id {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "source-backed terminal event must route to its session",
            ));
        }
        Ok(ReservedAccountEvent {
            permit: reserve_account_slot(&self.tx).await?,
            event: Box::new(QueuedEvent::ChildTerminal {
                pending: (Some(session_id.to_owned()), event.clone()),
                completion_id,
            }),
        })
    }

    pub(crate) async fn reserve_root_actor_event(
        &self,
        storage: Arc<dyn Storage>,
        owner: RootActorRuntimeWrite,
        session_id: &str,
        event: &AgentEvent,
    ) -> std::io::Result<Option<(ReservedAccountEvent, oneshot::Receiver<bool>)>> {
        if !event.is_durable_change() {
            return Ok(None);
        }
        let permit = reserve_account_slot(&self.tx).await?;
        let (receipt, confirmation) = oneshot::channel();
        Ok(Some((
            ReservedAccountEvent {
                permit,
                event: Box::new(QueuedEvent::RootActor {
                    storage,
                    owner,
                    pending: (Some(session_id.to_owned()), event.clone()),
                    receipt,
                }),
            },
            confirmation,
        )))
    }

    /// Queue an immutable Host-created Root capability with the durable frame.
    /// The receipt confirms the actual journal and live publication, never
    /// queue admission. Dropping it does not cancel or retry the owned job.
    pub fn record_root_actor(
        &self,
        storage: Arc<dyn Storage>,
        owner: RootActorRuntimeWrite,
        session_id: Option<&str>,
        event: &AgentEvent,
    ) -> Option<oneshot::Receiver<bool>> {
        if !event.is_durable_change() {
            return None;
        }
        let sid = session_id
            .map(str::to_string)
            .or_else(|| event.session_id().map(str::to_string));
        let (receipt, confirmation) = oneshot::channel();
        if self
            .tx
            .try_send(QueuedEvent::RootActor {
                storage,
                owner,
                pending: (sid, event.clone()),
                receipt,
            })
            .is_err()
        {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            tracing::warn!("Root account change-feed inbox full or closed; event rejected");
            return None;
        }
        Some(confirmation)
    }

    /// Enqueue one event and wait until the single writer has either appended
    /// it durably or confirmed that the same idempotent lifecycle/configuration
    /// transition already exists in the journal. `false` is returned on
    /// queue/append failure, so callers must retain their durable outbox entry
    /// for a later retry.
    pub async fn record_confirmed(&self, session_id: Option<&str>, event: &AgentEvent) -> bool {
        self.record_confirmed_with_timeout(session_id, event, CONFIRMATION_TIMEOUT)
            .await
    }

    async fn record_confirmed_with_timeout(
        &self,
        session_id: Option<&str>,
        event: &AgentEvent,
        timeout: Duration,
    ) -> bool {
        let Some(confirmation_id) = event_confirmation_id(event) else {
            return false;
        };
        let sid = session_id
            .map(str::to_string)
            .or_else(|| event.session_id().map(str::to_string));
        let (receipt, confirmation) = oneshot::channel();
        let waiter_id = self.next_waiter_id.fetch_add(1, Ordering::Relaxed);
        self.confirmation_waiters
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(confirmation_id.clone())
            .or_default()
            .push((waiter_id, receipt));
        // One deadline bounds both queue admission and journal confirmation.
        // A full inbox must not hold a session-create idempotency claim forever.
        let durable = tokio::time::timeout(timeout, async {
            if self
                .tx
                .send(QueuedEvent::Legacy((sid, event.clone())))
                .await
                .is_err()
            {
                return false;
            }
            confirmation.await.unwrap_or(false)
        })
        .await
        .unwrap_or(false);
        // Success normally removed the whole confirmation group in the writer;
        // send failure/timeout removes this waiter explicitly. If the event was
        // enqueued just before timeout, a late append remains safe and recovery
        // confirms it through durable dedupe.
        remove_confirmation_waiter(&self.confirmation_waiters, &confirmation_id, waiter_id);
        durable
    }

    /// Clone of the writer inbox, for dependency-free callers (the engine
    /// forwarder) that cannot reference `AppState`/this type's `record`. Such
    /// callers must filter with [`AgentEvent::is_durable_change`] before
    /// sending so ephemeral token traffic never crosses the channel.
    pub fn inbox(&self) -> mpsc::Sender<PendingEvent> {
        self.legacy_inbox.clone()
    }

    /// Subscribe to the live account tail. Subscribe *before* reading the
    /// journal on the `/stream` path so the replay→live handoff cannot gap.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<ChangeEvent>> {
        self.broadcast.subscribe()
    }

    /// Journal directory, for stateless replay reads.
    pub fn events_dir(&self) -> &std::path::Path {
        &self.events_dir
    }

    /// Last-assigned seq (0 if none yet).
    pub fn latest_seq(&self) -> u64 {
        self.seq.load(Ordering::SeqCst)
    }

    /// Number of events dropped due to a full inbox (diagnostics).
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Whether the durable journal's latest transition for this exact config
    /// generation is Invalid. This state is rebuilt before the writer starts
    /// and updated immediately after every successful append.
    pub fn latest_config_transition_is_invalid(&self, section: &str, revision: u64) -> bool {
        self.latest_config_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&format!("{section}:{revision}"))
            == Some(&ConfigEventKind::Invalid)
    }
}

fn lifecycle_event_id(event: &AgentEvent, child_completion_id: Option<&str>) -> Option<String> {
    match event {
        AgentEvent::WorkflowActivated { event_id, .. }
        | AgentEvent::WorkflowDeactivated { event_id, .. } => Some(format!("workflow:{event_id}")),
        AgentEvent::SessionCreated { session_id, .. } => {
            Some(format!("session-created:{session_id}"))
        }
        AgentEvent::SubAgentCompleted { .. } => {
            child_completion_id.map(|id| format!("child-completed:{id}"))
        }
        AgentEvent::SessionHistoryCommitted { .. } => child_completion_id.map(child_history_id),
        _ => None,
    }
}

fn child_history_id(completion_id: &str) -> String {
    format!("child-history:{completion_id}")
}

fn config_event_id(event: &AgentEvent) -> Option<String> {
    let (section, revision) = match event {
        AgentEvent::ConfigChanged { section, revision } => (section, revision),
        _ => return None,
    };
    Some(format!("{section}:{revision}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfigEventKind {
    Changed,
    Invalid,
    Recovered,
}

fn config_event_state(event: &AgentEvent) -> Option<(String, ConfigEventKind)> {
    let (section, revision, kind) = match event {
        AgentEvent::ConfigChanged { section, revision } => {
            (section, revision, ConfigEventKind::Changed)
        }
        AgentEvent::ConfigInvalid { section, revision } => {
            (section, revision, ConfigEventKind::Invalid)
        }
        AgentEvent::ConfigRecovered { section, revision } => {
            (section, revision, ConfigEventKind::Recovered)
        }
        _ => return None,
    };
    Some((format!("{section}:{revision}"), kind))
}

fn config_confirmation_id(event: &AgentEvent) -> Option<String> {
    let (key, kind) = config_event_state(event)?;
    let kind = match kind {
        ConfigEventKind::Changed => "changed",
        ConfigEventKind::Invalid => "invalid",
        ConfigEventKind::Recovered => "recovered",
    };
    Some(format!("{kind}:{key}"))
}

fn event_confirmation_id(event: &AgentEvent) -> Option<String> {
    config_confirmation_id(event).or_else(|| lifecycle_event_id(event, None))
}

fn complete_confirmation_waiters(waiters: &ConfirmationWaiters, config_id: &str, durable: bool) {
    let pending = waiters
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(config_id)
        .unwrap_or_default();
    for (_, waiter) in pending {
        let _ = waiter.send(durable);
    }
}

fn remove_confirmation_waiter(waiters: &ConfirmationWaiters, config_id: &str, waiter_id: u64) {
    let mut waiters = waiters
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut remove_entry = false;
    if let Some(pending) = waiters.get_mut(config_id) {
        pending.retain(|(id, _)| *id != waiter_id);
        remove_entry = pending.is_empty();
    }
    if remove_entry {
        waiters.remove(config_id);
    }
}

enum GlobalAppend {
    Existing {
        max_seq: u64,
        observed_events: Vec<AccountJournalEntry>,
    },
    Appended {
        event: Box<AccountJournalEntry>,
        observed_events: Vec<AccountJournalEntry>,
    },
}

fn exact_once_event_id(event: &AgentEvent, child_completion_id: Option<&str>) -> Option<String> {
    lifecycle_event_id(event, child_completion_id).or_else(|| config_event_id(event))
}

fn duplicate_after_observed_delta(
    event: &AgentEvent,
    child_completion_id: Option<&str>,
    known_config_state: Option<ConfigEventKind>,
    observed_events: &[AccountJournalEntry],
) -> bool {
    if let Some(exact_id) = exact_once_event_id(event, child_completion_id) {
        return observed_events.iter().any(|entry| {
            exact_once_event_id(&entry.change.event, entry.child_completion_id.as_deref())
                .as_deref()
                == Some(exact_id.as_str())
        });
    }
    let Some((key, desired_kind)) = config_event_state(event) else {
        return false;
    };
    observed_events
        .iter()
        .filter_map(|entry| config_event_state(&entry.change.event))
        .filter_map(|(observed_key, kind)| (observed_key == key).then_some(kind))
        .next_back()
        .or(known_config_state)
        == Some(desired_kind)
}

fn publish_observed_events(
    observed_events: Vec<AccountJournalEntry>,
    seq: &AtomicU64,
    broadcast: &broadcast::Sender<Arc<ChangeEvent>>,
    delivered_lifecycle_ids: &mut HashSet<String>,
    latest_config_states: &LatestConfigStates,
    delivered_changed_ids: &mut HashSet<String>,
) {
    let mut config_states = latest_config_states
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for AccountJournalEntry {
        change,
        child_completion_id,
    } in observed_events
    {
        if let Some(id) = lifecycle_event_id(&change.event, child_completion_id.as_deref()) {
            delivered_lifecycle_ids.insert(id);
        }
        if let Some((key, kind)) = config_event_state(&change.event) {
            config_states.insert(key, kind);
        }
        if let Some(id) = config_event_id(&change.event) {
            delivered_changed_ids.insert(id);
        }
        // A rolling sibling may have appended this event since this sink's
        // last known sequence. Forward that durable delta into the local live
        // tail before publishing the event owned by this sink. This preserves
        // per-sink monotonic live ordering and lets a stale AppState observe an
        // exact transition that global dedupe found in the shared journal.
        seq.fetch_max(change.seq, Ordering::SeqCst);
        let _ = broadcast.send(Arc::new(change));
    }
}

fn load_durable_snapshot(
    events_dir: &std::path::Path,
) -> std::io::Result<(Vec<AccountJournalEntry>, u64)> {
    std::fs::create_dir_all(events_dir)?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(events_dir.join(JOURNAL_LOCK_FILE))?;
    FileExt::lock_exclusive(&lock)?;
    let result = (|| {
        if let Err(error) = super::journal::prune(events_dir, RETAINED_FILES) {
            tracing::warn!("change-feed journal prune failed: {error}");
        }
        // Writable recovery truncates a torn/invalid UTF-8 crash tail before
        // the snapshot reader walks complete durable lines.
        let (_, max_seq) = EventJournal::open_for_locked_append(events_dir.to_path_buf())?;
        let durable_events = super::journal::read_account_entries_since(events_dir, 0)?;
        Ok((durable_events, max_seq))
    })();
    let _ = FileExt::unlock(&lock);
    result
}

/// A journal claim is acquired before Root authority guards. A blocked account
/// journal must not prevent a replacement Host from reclaiming an expired Root.
struct JournalClaim(std::fs::File);

impl JournalClaim {
    fn acquire(events_dir: &std::path::Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(events_dir)?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(events_dir.join(JOURNAL_LOCK_FILE))?;
        FileExt::lock_exclusive(&lock)?;
        Ok(Self(lock))
    }
}

impl Drop for JournalClaim {
    fn drop(&mut self) {
        let _ = FileExt::unlock(&self.0);
    }
}

/// Reuse the existing global sequence/dedupe/append protocol. The caller owns
/// the journal claim; Root callers additionally retain physical authority guards.
struct KnownJournalState {
    max_seq: u64,
    config_state: Option<ConfigEventKind>,
    child_history: bool,
}

fn append_under_global_claim(
    events_dir: &std::path::Path,
    session_id: Option<String>,
    event: AgentEvent,
    child_completion_id: Option<String>,
    known: KnownJournalState,
    check_current: &dyn Fn() -> std::io::Result<()>,
) -> std::io::Result<GlobalAppend> {
    check_current()?;
    let (mut journal, max_seq) = EventJournal::open_for_locked_append(events_dir.to_path_buf())?;
    let mut observed_events = if max_seq > known.max_seq {
        super::journal::read_account_entries_since(events_dir, known.max_seq)?
    } else {
        Vec::new()
    };
    // The scan can take time. Validate at the actual append/dedupe boundary.
    check_current()?;
    if duplicate_after_observed_delta(
        &event,
        child_completion_id.as_deref(),
        known.config_state,
        &observed_events,
    ) {
        return Ok(GlobalAppend::Existing {
            max_seq,
            observed_events,
        });
    }
    let next_seq = |seq: u64| {
        seq.checked_add(1)
            .ok_or_else(|| std::io::Error::other("account journal sequence exhausted"))
    };
    let mut seq = next_seq(max_seq)?;
    if let (
        Some(id),
        AgentEvent::SubAgentCompleted {
            child_session_id, ..
        },
    ) = (child_completion_id.as_deref(), &event)
    {
        // The exact source comes only from a committed terminal Child save.
        // Recovery can therefore invalidate that Child's history before its
        // completion, including across Hosts whose live owners differ.
        if !known.child_history && !observed_events.iter().any(|entry| {
            entry.child_completion_id.as_deref() == Some(id)
                && matches!(&entry.change.event, AgentEvent::SessionHistoryCommitted { session_id } if session_id == child_session_id)
        }) {
            let history = AccountJournalEntry {
                change: ChangeEvent {
                    seq,
                    ts: Utc::now(),
                    session_id: Some(child_session_id.clone()),
                    event: AgentEvent::SessionHistoryCommitted { session_id: child_session_id.clone() },
                },
                child_completion_id: Some(id.to_owned()),
            };
            // A crash before the second append leaves a usable history key.
            journal.append_account_entry_synced(&history)?;
            observed_events.push(history);
            seq = next_seq(seq)?;
        }
    }
    let entry = AccountJournalEntry {
        change: ChangeEvent {
            seq,
            ts: Utc::now(),
            session_id,
            event,
        },
        child_completion_id,
    };
    journal.append_account_entry_synced(&entry)?;
    Ok(GlobalAppend::Appended {
        event: Box::new(entry),
        observed_events,
    })
}

async fn acquire_journal_claim(events_dir: PathBuf) -> std::io::Result<Arc<JournalClaim>> {
    tokio::task::spawn_blocking(move || JournalClaim::acquire(&events_dir).map(Arc::new))
        .await
        .map_err(|error| std::io::Error::other(format!("join account journal claim: {error}")))?
}

fn publish_global_append(
    append: GlobalAppend,
    seq: &AtomicU64,
    broadcast: &broadcast::Sender<Arc<ChangeEvent>>,
    state: &mut WriterDedupState,
    check_current: &dyn Fn() -> std::io::Result<()>,
) -> std::io::Result<()> {
    let (max_seq, observed_events, appended) = match append {
        GlobalAppend::Existing {
            max_seq,
            observed_events,
        } => (max_seq, observed_events, None),
        GlobalAppend::Appended {
            event,
            observed_events,
        } => (event.change.seq, observed_events, Some(*event)),
    };
    publish_observed_events(
        observed_events,
        seq,
        broadcast,
        &mut state.delivered_lifecycle_ids,
        &state.latest_config_states,
        &mut state.delivered_changed_ids,
    );
    seq.fetch_max(max_seq, Ordering::SeqCst);
    if let Some(AccountJournalEntry {
        change,
        child_completion_id,
    }) = appended
    {
        check_current()?;
        if let Some(id) = lifecycle_event_id(&change.event, child_completion_id.as_deref()) {
            state.delivered_lifecycle_ids.insert(id);
        }
        if let Some((key, kind)) = config_event_state(&change.event) {
            state
                .latest_config_states
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(key, kind);
        }
        if let Some(id) = config_event_id(&change.event) {
            state.delivered_changed_ids.insert(id);
        }
        let _ = broadcast.send(Arc::new(change));
    }
    Ok(())
}

async fn writer_loop(
    mut rx: mpsc::Receiver<QueuedEvent>,
    events_dir: PathBuf,
    seq: Arc<AtomicU64>,
    broadcast: broadcast::Sender<Arc<ChangeEvent>>,
    state: WriterDedupState,
) {
    let state = Arc::new(Mutex::new(state));
    let mut deleted_sessions = Vec::<String>::new().into_iter();
    loop {
        let queued = if let Some(session_id) = deleted_sessions.next() {
            QueuedEvent::Legacy((
                Some(session_id.clone()),
                AgentEvent::SessionDeleted { session_id },
            ))
        } else if let Some(queued) = rx.recv().await {
            queued
        } else {
            break;
        };
        let (pending, root, child_completion_id) = match queued {
            QueuedEvent::Legacy(pending) => (pending, None, None),
            QueuedEvent::DeletedSessions(ids) => {
                deleted_sessions = ids.into_iter();
                continue;
            }
            QueuedEvent::ChildTerminal {
                pending,
                completion_id,
            } => (pending, None, Some(completion_id)),
            QueuedEvent::RootActor {
                storage,
                owner,
                pending,
                receipt,
            } => (pending, Some((storage, owner, receipt)), None),
        };
        let (session_id, event) = pending;
        let confirmation_id = event_confirmation_id(&event);
        let (known_config_state, known_child_history, already_delivered, waiters) = {
            let state = state.lock().unwrap_or_else(|p| p.into_inner());
            let duplicate = lifecycle_event_id(&event, child_completion_id.as_deref())
                .is_some_and(|id| state.delivered_lifecycle_ids.contains(&id))
                || config_event_id(&event)
                    .is_some_and(|id| state.delivered_changed_ids.contains(&id));
            let known_config = config_event_state(&event).and_then(|(key, _)| {
                state
                    .latest_config_states
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get(&key)
                    .copied()
            });
            let child_history = child_completion_id.as_deref().is_some_and(|id| {
                state
                    .delivered_lifecycle_ids
                    .contains(&child_history_id(id))
            });
            (
                known_config,
                child_history,
                duplicate,
                state.confirmation_waiters.clone(),
            )
        };
        if root.is_none() && already_delivered {
            if let Some(id) = confirmation_id.as_deref() {
                complete_confirmation_waiters(&waiters, id, true);
            }
            continue;
        }
        let claim = acquire_journal_claim(events_dir.clone()).await;
        let result = match claim {
            Err(error) => Err(error),
            Ok(claim) => {
                let events_dir = events_dir.clone();
                let seq = seq.clone();
                let broadcast = broadcast.clone();
                let state = state.clone();
                let publish: bamboo_domain::storage::RootActorRuntimeEventPublisher =
                    Box::new(move |check_current| {
                        let _claim = claim;
                        check_current()?;
                        // Root duplicates still prove current ownership; they must
                        // not turn an obsolete producer's receipt into acceptance.
                        let append = if already_delivered {
                            GlobalAppend::Existing {
                                max_seq: seq.load(Ordering::SeqCst),
                                observed_events: Vec::new(),
                            }
                        } else {
                            append_under_global_claim(
                                &events_dir,
                                session_id,
                                event,
                                child_completion_id,
                                KnownJournalState {
                                    max_seq: seq.load(Ordering::SeqCst),
                                    config_state: known_config_state,
                                    child_history: known_child_history,
                                },
                                check_current,
                            )?
                        };
                        check_current()?;
                        publish_global_append(
                            append,
                            &seq,
                            &broadcast,
                            &mut state.lock().unwrap_or_else(|p| p.into_inner()),
                            check_current,
                        )
                    });
                if let Some((storage, owner, _)) = root.as_ref() {
                    storage
                        .publish_root_actor_runtime_event(owner, publish)
                        .await
                } else {
                    tokio::task::spawn_blocking(move || publish(&|| Ok(())))
                        .await
                        .unwrap_or_else(|error| {
                            Err(std::io::Error::other(format!(
                                "join account journal task: {error}"
                            )))
                        })
                }
            }
        };
        if let Err(error) = &result {
            tracing::error!(%error, "failed to publish durable account event");
        }
        let durable = result.is_ok();
        if root.is_none() || durable {
            if let Some(id) = confirmation_id.as_deref() {
                complete_confirmation_waiters(&waiters, id, durable);
            }
        }
        if let Some((_, _, receipt)) = root {
            let _ = receipt.send(durable);
        }
    }
}

#[cfg(test)]
#[path = "account_sink_root_actor_tests.rs"]
mod root_actor_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::journal;

    fn deletion(id: &str) -> AgentEvent {
        AgentEvent::SessionDeleted {
            session_id: id.to_string(),
        }
    }

    fn activation(event_id: &str) -> AgentEvent {
        AgentEvent::WorkflowActivated {
            event_id: event_id.to_string(),
            session_id: "session".to_string(),
            workflow_id: "review".to_string(),
            revision: 7,
            invoked_by: "model".to_string(),
        }
    }

    fn session_created(session_id: &str) -> AgentEvent {
        AgentEvent::SessionCreated {
            session_id: session_id.to_string(),
            project_id: None,
            category: None,
            title: "New Session".to_string(),
            kind: bamboo_agent_core::SessionKind::Root,
            created_at: Utc::now(),
        }
    }

    fn config_changed(section: &str, revision: u64) -> AgentEvent {
        AgentEvent::ConfigChanged {
            section: section.to_string(),
            revision,
        }
    }

    fn config_invalid(section: &str, revision: u64) -> AgentEvent {
        AgentEvent::ConfigInvalid {
            section: section.to_string(),
            revision,
        }
    }

    fn config_recovered(section: &str, revision: u64) -> AgentEvent {
        AgentEvent::ConfigRecovered {
            section: section.to_string(),
            revision,
        }
    }

    #[tokio::test]
    async fn lifecycle_ids_are_deduped_live_and_after_sink_restart() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let mut rx = sink.subscribe();
        let event = activation("stable-activation-id");
        sink.record(Some("session"), &event);
        sink.record(Some("session"), &event);
        let first = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .expect("first event")
            .expect("broadcast");
        assert_eq!(
            lifecycle_event_id(&first.event, None),
            Some("workflow:stable-activation-id".to_string())
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv())
                .await
                .is_err()
        );
        drop(rx);
        drop(sink);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let restarted = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let mut restarted_rx = restarted.subscribe();
        restarted.record(Some("session"), &event);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), restarted_rx.recv())
                .await
                .is_err()
        );
        assert_eq!(restarted.latest_seq(), 1);
    }

    #[tokio::test]
    async fn child_completion_journal_dedupes_rolling_and_restarted_sinks() {
        let dir = tempfile::tempdir().unwrap();
        // An old Rust literal and a complete field pattern must both compile.
        let completion = AgentEvent::SubAgentCompleted {
            parent_session_id: "parent".into(),
            child_session_id: "resident-child".into(),
            status: "completed".into(),
            error: None,
        };
        let AgentEvent::SubAgentCompleted {
            parent_session_id,
            child_session_id,
            status,
            error,
        } = &completion
        else {
            unreachable!()
        };
        let public_event = serde_json::json!({
            "type": "sub_agent_completed",
            "parent_session_id": parent_session_id,
            "child_session_id": child_session_id,
            "status": status,
        });
        assert!(error.is_none());
        assert_eq!(serde_json::to_value(&completion).unwrap(), public_event);
        let session_id = Some(parent_session_id.clone());
        let (mut legacy_writer, _) = EventJournal::open(dir.path().to_path_buf()).unwrap();
        legacy_writer
            .append(&ChangeEvent {
                seq: 1,
                ts: Utc::now(),
                session_id: session_id.clone(),
                event: completion.clone(),
            })
            .unwrap();
        drop(legacy_writer);

        let a = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let b = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let mut a_live = a.subscribe();
        let mut b_live = b.subscribe();
        let enqueue = |sink: Arc<AccountEventSink>, id: &'static str| {
            let completion = completion.clone();
            async move {
                sink.reserve_child_terminal_event("parent", &completion, id.into())
                    .await
                    .unwrap()
                    .enqueue();
            }
        };
        enqueue(a.clone(), "first-terminal-source").await;
        let first = tokio::time::timeout(Duration::from_secs(5), a_live.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.seq, 2);
        let history = AgentEvent::SessionHistoryCommitted {
            session_id: "resident-child".into(),
        };
        assert!(
            matches!(&first.event, AgentEvent::SessionHistoryCommitted { session_id } if session_id == "resident-child")
        );
        b.reserve_child_terminal_event("resident-child", &history, "first-terminal-source".into())
            .await
            .unwrap()
            .enqueue();
        enqueue(b.clone(), "first-terminal-source").await;
        enqueue(b.clone(), "later-terminal-source").await;
        // Leave another source with only its fsynced history row, as after an
        // interrupted recovery between the two appends.
        b.reserve_child_terminal_event("resident-child", &history, "interrupted-source".into())
            .await
            .unwrap()
            .enqueue();
        assert!(
            b.record_confirmed(None, &session_created("rolling-marker"))
                .await
        );
        let observed = tokio::time::timeout(Duration::from_secs(5), b_live.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(observed.seq, first.seq);
        drop(a);
        drop(b);

        let restarted = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        enqueue(restarted.clone(), "first-terminal-source").await;
        enqueue(restarted.clone(), "later-terminal-source").await;
        enqueue(restarted.clone(), "interrupted-source").await;
        restarted.record(session_id.as_deref(), &completion);
        assert!(
            restarted
                .record_confirmed(None, &session_created("restart-marker"))
                .await
        );

        let entries = journal::read_account_entries_since(restarted.events_dir(), 0).unwrap();
        let ids: Vec<_> = entries
            .iter()
            .filter(|entry| matches!(&entry.change.event, AgentEvent::SubAgentCompleted { .. }))
            .map(|entry| entry.child_completion_id.as_deref())
            .collect();
        assert_eq!(
            ids,
            [
                None,
                Some("first-terminal-source"),
                Some("later-terminal-source"),
                Some("interrupted-source"),
                None
            ]
        );
        for id in [
            "first-terminal-source",
            "later-terminal-source",
            "interrupted-source",
        ] {
            let rows: Vec<_> = entries
                .iter()
                .filter(|entry| entry.child_completion_id.as_deref() == Some(id))
                .collect();
            assert_eq!(rows.len(), 2);
            assert!(
                matches!(&rows[0].change.event, AgentEvent::SessionHistoryCommitted { session_id } if session_id == "resident-child")
            );
            assert!(matches!(
                &rows[1].change.event,
                AgentEvent::SubAgentCompleted { .. }
            ));
            assert!(rows[0].change.seq < rows[1].change.seq);
        }
        let public = journal::read_since(restarted.events_dir(), 0).unwrap();
        for change in public
            .iter()
            .filter(|change| matches!(change.event, AgentEvent::SubAgentCompleted { .. }))
        {
            let wire = serde_json::to_value(change).unwrap();
            assert_eq!(wire["event"], public_event);
            assert!(wire.get("child_completion_id").is_none());
        }
        assert_eq!(
            public.len(),
            entries.len(),
            "old readers retain every journal row"
        );
    }

    #[tokio::test]
    async fn confirmed_config_publication_is_deduped_after_journal_restart() {
        let dir = tempfile::tempdir().unwrap();
        let event = config_changed("core", 7);
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        assert!(sink.record_confirmed(None, &event).await);
        assert_eq!(journal::read_since(sink.events_dir(), 0).unwrap().len(), 1);
        drop(sink);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let restarted = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        assert!(restarted.record_confirmed(None, &event).await);
        assert_eq!(
            journal::read_since(restarted.events_dir(), 0)
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn confirmed_session_created_is_deduped_by_session_id_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let event = session_created("stable-session-id");
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        assert!(
            sink.record_confirmed(Some("stable-session-id"), &event)
                .await
        );
        assert!(
            sink.record_confirmed(Some("stable-session-id"), &event)
                .await
        );
        assert_eq!(journal::read_since(sink.events_dir(), 0).unwrap().len(), 1);
        drop(sink);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        let restarted = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        assert!(
            restarted
                .record_confirmed(Some("stable-session-id"), &event)
                .await
        );
        assert_eq!(
            journal::read_since(restarted.events_dir(), 0)
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn concurrently_confirmed_stale_sinks_share_dedupe_and_sequence_boundary() {
        let dir = tempfile::tempdir().unwrap();
        // Both snapshots are intentionally constructed before either append.
        let first = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let second = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let same = session_created("rolling-stable-session");
        let (first_ok, second_ok) = tokio::join!(
            first.record_confirmed(Some("rolling-stable-session"), &same),
            second.record_confirmed(Some("rolling-stable-session"), &same),
        );
        assert!(first_ok && second_ok);
        let events = journal::read_since(dir.path(), 0).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].seq, 1);

        // Different confirmed events from those same stale sinks still derive
        // unique sequences from disk while holding the global append claim.
        let left = session_created("rolling-left");
        let right = session_created("rolling-right");
        let (left_ok, right_ok) = tokio::join!(
            first.record_confirmed(Some("rolling-left"), &left),
            second.record_confirmed(Some("rolling-right"), &right),
        );
        assert!(left_ok && right_ok);
        let events = journal::read_since(dir.path(), 0).unwrap();
        assert_eq!(events.len(), 3);
        let mut sequences = events.iter().map(|event| event.seq).collect::<Vec<_>>();
        sequences.sort_unstable();
        assert_eq!(sequences, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn stale_sink_forwards_an_existing_remote_event_to_its_local_live_tail() {
        let dir = tempfile::tempdir().unwrap();
        let remote = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let stale = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let event = session_created("rolling-existing-session");
        let mut live = stale.subscribe();

        assert!(
            remote
                .record_confirmed(Some("rolling-existing-session"), &event)
                .await
        );
        assert!(
            stale
                .record_confirmed(Some("rolling-existing-session"), &event)
                .await
        );

        let observed = tokio::time::timeout(Duration::from_secs(1), live.recv())
            .await
            .expect("stale sink forwards the durable remote delta")
            .expect("local live tail remains open");
        assert_eq!(observed.seq, 1);
        assert!(matches!(
            &observed.event,
            AgentEvent::SessionCreated { session_id, .. }
                if session_id == "rolling-existing-session"
        ));
        assert_eq!(journal::read_since(dir.path(), 0).unwrap().len(), 1);
        assert!(tokio::time::timeout(Duration::from_millis(50), live.recv())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn stale_sink_forwards_remote_delta_before_its_own_appended_event() {
        let dir = tempfile::tempdir().unwrap();
        let remote = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let stale = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let mut live = stale.subscribe();

        assert!(
            remote
                .record_confirmed(
                    Some("rolling-remote-session"),
                    &session_created("rolling-remote-session"),
                )
                .await
        );
        assert!(
            stale
                .record_confirmed(
                    Some("rolling-local-session"),
                    &session_created("rolling-local-session"),
                )
                .await
        );

        let first = tokio::time::timeout(Duration::from_secs(1), live.recv())
            .await
            .expect("remote delta")
            .expect("local live tail remains open");
        let second = tokio::time::timeout(Duration::from_secs(1), live.recv())
            .await
            .expect("locally appended event")
            .expect("local live tail remains open");
        assert_eq!((first.seq, second.seq), (1, 2));
        assert!(matches!(
            &first.event,
            AgentEvent::SessionCreated { session_id, .. }
                if session_id == "rolling-remote-session"
        ));
        assert!(matches!(
            &second.event,
            AgentEvent::SessionCreated { session_id, .. }
                if session_id == "rolling-local-session"
        ));
        assert_eq!(
            journal::read_since(dir.path(), 0)
                .unwrap()
                .iter()
                .map(|event| event.seq)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[tokio::test]
    async fn stale_sinks_fold_config_health_deltas_before_consecutive_dedupe() {
        let dir = tempfile::tempdir().unwrap();
        let first = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let second = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let invalid = config_invalid("mcp", 19);
        let recovered = config_recovered("mcp", 19);

        assert!(first.record_confirmed(None, &invalid).await);
        assert!(second.record_confirmed(None, &recovered).await);
        // `first` still remembers Invalid locally. It must observe the other
        // process's Recovered transition under the journal claim and append the
        // new Invalid rather than pre-suppressing from stale state.
        assert!(first.record_confirmed(None, &invalid).await);

        let events = journal::read_since(dir.path(), 0).unwrap();
        assert_eq!(events.len(), 3);
        assert!(matches!(events[0].event, AgentEvent::ConfigInvalid { .. }));
        assert!(matches!(
            events[1].event,
            AgentEvent::ConfigRecovered { .. }
        ));
        assert!(matches!(events[2].event, AgentEvent::ConfigInvalid { .. }));
        assert_eq!(
            events.iter().map(|event| event.seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[tokio::test]
    async fn locked_append_reuses_rotating_files_and_restart_retains_more_than_64_events() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        for index in 0..70 {
            let session_id = format!("retained-session-{index}");
            assert!(
                sink.record_confirmed(Some(&session_id), &session_created(&session_id))
                    .await
            );
        }
        assert_eq!(journal::read_since(dir.path(), 0).unwrap().len(), 70);
        drop(sink);

        let restarted = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let retained = journal::read_since(restarted.events_dir(), 0).unwrap();
        assert_eq!(retained.len(), 70);
        let files = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().starts_with("events-"))
            .count();
        assert!(files < 64, "70 small events must not become 70 files");
    }

    #[tokio::test]
    async fn restart_truncates_invalid_utf8_tail_and_preserves_monotonic_sequence() {
        use std::io::Write as _;

        let dir = tempfile::tempdir().unwrap();
        let first = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        assert!(
            first
                .record_confirmed(Some("utf8-first"), &session_created("utf8-first"))
                .await
        );
        drop(first);
        let journal_path = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| {
                path.file_name()
                    .is_some_and(|name| name.to_string_lossy().starts_with("events-"))
            })
            .unwrap();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&journal_path)
            .unwrap();
        file.write_all(&[0xf0, 0x9f, 0x92]).unwrap();
        file.sync_data().unwrap();
        drop(file);

        let restarted = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        assert_eq!(journal::read_since(dir.path(), 0).unwrap().len(), 1);
        assert!(
            restarted
                .record_confirmed(Some("utf8-second"), &session_created("utf8-second"))
                .await
        );
        let events = journal::read_since(dir.path(), 0).unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].seq, 1);
        assert_eq!(events[1].seq, 2);
    }

    #[tokio::test]
    async fn confirmed_config_publications_preserve_fifo_revision_order() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let first = config_changed("core", 1);
        let second = config_changed("core", 2);
        let (first_confirmed, second_confirmed) = tokio::join!(
            sink.record_confirmed(None, &first),
            sink.record_confirmed(None, &second)
        );
        assert!(first_confirmed && second_confirmed);
        let events = journal::read_since(sink.events_dir(), 0).unwrap();
        assert!(matches!(
            &events[0].event,
            AgentEvent::ConfigChanged { revision: 1, .. }
        ));
        assert!(matches!(
            &events[1].event,
            AgentEvent::ConfigChanged { revision: 2, .. }
        ));
    }

    #[tokio::test]
    async fn config_health_state_dedupes_only_consecutive_same_kind_across_restart() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let invalid = config_invalid("mcp", 7);
        assert!(sink.record_confirmed(None, &invalid).await);
        assert!(sink.record_confirmed(None, &invalid).await);
        assert_eq!(journal::read_since(sink.events_dir(), 0).unwrap().len(), 1);
        drop(sink);

        let restarted = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        assert!(restarted.record_confirmed(None, &invalid).await);
        assert_eq!(
            journal::read_since(restarted.events_dir(), 0)
                .unwrap()
                .len(),
            1,
            "same failure stays deduped after watcher/sink restart"
        );

        assert!(
            restarted
                .record_confirmed(None, &config_recovered("mcp", 7))
                .await
        );
        assert!(restarted.record_confirmed(None, &invalid).await);
        assert!(
            restarted
                .record_confirmed(None, &config_changed("mcp", 7))
                .await
        );
        let events = journal::read_since(restarted.events_dir(), 0).unwrap();
        assert_eq!(events.len(), 4);
        assert!(matches!(
            events[1].event,
            AgentEvent::ConfigRecovered { .. }
        ));
        assert!(matches!(events[2].event, AgentEvent::ConfigInvalid { .. }));
        assert!(matches!(events[3].event, AgentEvent::ConfigChanged { .. }));
    }

    #[tokio::test]
    async fn confirmed_changed_is_exactly_once_even_after_same_revision_invalid_transition() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let changed = config_changed("core", 11);
        assert!(sink.record_confirmed(None, &changed).await);
        sink.record(None, &config_invalid("core", 11));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(sink.record_confirmed(None, &changed).await);
        let events = journal::read_since(sink.events_dir(), 0).unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(
                    event.event,
                    AgentEvent::ConfigChanged { revision: 11, .. }
                ))
                .count(),
            1
        );
        assert_eq!(events.len(), 2);
    }

    #[tokio::test]
    async fn confirmed_invalid_is_kind_qualified_from_same_revision_changed() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let changed = config_changed("core", 1);
        let invalid = config_invalid("core", 1);

        assert!(sink.record_confirmed(None, &changed).await);
        assert!(sink.record_confirmed(None, &invalid).await);
        assert!(sink.record_confirmed(None, &invalid).await);

        let events = journal::read_since(sink.events_dir(), 0).unwrap();
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0].event,
            AgentEvent::ConfigChanged { revision: 1, .. }
        ));
        assert!(matches!(
            events[1].event,
            AgentEvent::ConfigInvalid { revision: 1, .. }
        ));
    }

    #[test]
    fn removing_a_closed_confirmation_waiter_clears_its_map_entry() {
        let waiters: ConfirmationWaiters = Arc::new(Mutex::new(HashMap::new()));
        let (sender, receiver) = oneshot::channel();
        drop(receiver);
        waiters
            .lock()
            .unwrap()
            .insert("core:1".to_string(), vec![(9, sender)]);
        remove_confirmation_waiter(&waiters, "core:1", 9);
        assert!(waiters.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn confirmed_record_bounds_full_inbox_wait_and_cleans_waiter() {
        let dir = tempfile::tempdir().unwrap();
        let (tx, _paused_rx) = mpsc::channel(1);
        tx.try_send(QueuedEvent::Legacy((None, session_created("inbox-filler"))))
            .unwrap();
        let (broadcast, _receiver) = broadcast::channel(1);
        let confirmation_waiters = Arc::new(Mutex::new(HashMap::new()));
        let sink = AccountEventSink {
            seq: Arc::new(AtomicU64::new(0)),
            tx,
            legacy_inbox: mpsc::channel(1).0,
            broadcast,
            events_dir: dir.path().to_path_buf(),
            dropped: Arc::new(AtomicU64::new(0)),
            confirmation_waiters: Arc::clone(&confirmation_waiters),
            latest_config_states: Arc::new(Mutex::new(HashMap::new())),
            next_waiter_id: AtomicU64::new(1),
        };

        let started = std::time::Instant::now();
        assert!(
            !sink
                .record_confirmed_with_timeout(
                    Some("blocked-confirmation"),
                    &session_created("blocked-confirmation"),
                    Duration::from_millis(20),
                )
                .await
        );
        assert!(started.elapsed() < Duration::from_millis(250));
        assert!(confirmation_waiters.lock().unwrap().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn async_reservation_reports_a_full_or_closed_queue() {
        let (tx, receiver) = mpsc::channel(1);
        tx.try_send(()).unwrap();
        assert_eq!(
            reserve_account_slot(&tx).await.unwrap_err().kind(),
            std::io::ErrorKind::TimedOut
        );
        drop(receiver);
        assert_eq!(
            reserve_account_slot(&tx).await.unwrap_err().kind(),
            std::io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn normal_inbox_drains_after_confirmed_sender_closes() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();
        let events_dir = sink.events_dir().to_path_buf();
        let inbox = sink.inbox();
        drop(sink);
        inbox
            .send((None, deletion("after-confirmed-close")))
            .await
            .unwrap();
        drop(inbox);

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if journal::read_since(&events_dir, 0).is_ok_and(|events| events.len() == 1) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("normal inbox remains serviced");
    }

    #[tokio::test]
    async fn assigns_monotonic_seq_and_journals() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();

        let mut rx = sink.subscribe();
        for i in 0..3 {
            sink.record(None, &deletion(&format!("s{i}")));
        }

        // Live tail delivers seq 1,2,3 in order.
        for expected in 1..=3u64 {
            let ce = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
                .await
                .expect("not timed out")
                .expect("not closed");
            assert_eq!(ce.seq, expected);
        }

        // Journal has the same three, in order.
        let journaled = journal::read_since(sink.events_dir(), 0).unwrap();
        assert_eq!(
            journaled.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(sink.latest_seq(), 3);
    }

    #[tokio::test]
    async fn ephemeral_events_are_dropped_from_feed() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();

        sink.record(
            Some("s1"),
            &AgentEvent::Token {
                content: "hi".into(),
            },
        );
        sink.record(Some("s1"), &deletion("s1"));

        // Give the writer a moment.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let journaled = journal::read_since(sink.events_dir(), 0).unwrap();
        assert_eq!(journaled.len(), 1, "only the durable event is journaled");
        assert_eq!(journaled[0].seq, 1);
    }

    #[tokio::test]
    async fn terminal_event_routes_via_caller_session_id() {
        let dir = tempfile::tempdir().unwrap();
        let sink = AccountEventSink::new(dir.path().to_path_buf()).unwrap();

        sink.record(
            Some("sess-7"),
            &AgentEvent::Complete {
                usage: Default::default(),
            },
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let journaled = journal::read_since(sink.events_dir(), 0).unwrap();
        assert_eq!(journaled.len(), 1);
        assert_eq!(journaled[0].session_id.as_deref(), Some("sess-7"));
    }
}
