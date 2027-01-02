//! Lock-free session snapshots. Durable read/modify/write transactions remain
//! the responsibility of SessionRepository; readers never join their queue.

use std::ops::Deref;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;

use arc_swap::{ArcSwap, ArcSwapOption};
use bamboo_agent_core::Session;
use crossbeam_skiplist::SkipMap;

pub type SessionCache = Arc<SessionCacheMap>;

/// An immutable version can remain in use while a writer publishes its successor.
pub struct SessionSnapshot {
    session: ArcSwap<Session>,
    model_selection: OnceLock<watch::Sender<u64>>,
    /// One short-lived Root answer fingerprint and its reported input cache
    /// misses. Eviction drops the hint. Never part of Session or its history.
    pub(crate) handoff_usage: ArcSwapOption<([u8; 32], u32)>,
    /// Acknowledged board high water mark. Never persisted or shared across conversations.
    board_finding: ArcSwapOption<([u8; 32], u64)>,
}

impl SessionSnapshot {
    pub fn new(session: Session) -> Self {
        Self {
            session: ArcSwap::from_pointee(session),
            model_selection: OnceLock::new(),
            handoff_usage: ArcSwapOption::empty(),
            board_finding: ArcSwapOption::empty(),
        }
    }

    pub fn read(&self) -> SessionRead {
        SessionRead(self.session.load_full())
    }

    fn publish_version(&self, next: Arc<Session>, allow_new_lifetime: bool) {
        let previous = self.session.rcu(|latest| {
            if !allow_new_lifetime && !latest.same_birth(&next) {
                return latest.clone();
            }
            if latest.created_at == next.created_at
                && latest.model_selection_revision() > next.model_selection_revision()
            {
                let mut merged = (*next).clone();
                merged.adopt_model_selection(latest);
                Arc::new(merged)
            } else {
                next.clone()
            }
        });
        self.publish_model_revision(allow_new_lifetime && previous.created_at != next.created_at);
    }

    /// A primary request observes this Session only while deciding whether it may retry.
    pub(crate) fn model_selection_changes(&self) -> watch::Receiver<u64> {
        let channel = self.model_selection.get_or_init(|| watch::channel(0).0);
        self.publish_model_revision(false);
        channel.subscribe()
    }

    fn publish_model_revision(&self, new_lifetime: bool) {
        if let Some(channel) = self.model_selection.get() {
            let revision = self
                .session
                .load()
                .model_selection_revision()
                .unwrap_or_default();
            channel.send_if_modified(|value| {
                if revision == *value || (!new_lifetime && revision < *value) {
                    return false;
                }
                *value = revision;
                true
            });
        }
    }

    /// Apply a narrow patch to the latest version. The closure may be retried
    /// after a concurrent publication, so it must have no external side effects.
    pub fn update(&self, mutate: impl Fn(&mut Session)) {
        self.session.rcu(|current| {
            let mut next = (**current).clone();
            mutate(&mut next);
            next
        });
    }
}

/// Deliberately does not implement Clone: `read().clone()` clones the Session,
/// preserving the existing detached-snapshot read contract.
pub struct SessionRead(Arc<Session>);

impl Deref for SessionRead {
    type Target = Session;
    fn deref(&self) -> &Session {
        &self.0
    }
}

/// Both the index and the values use atomic publication. Unlike a DashMap
/// guard, a returned entry does not hold a shard lock while cloning a transcript.
#[derive(Default)]
pub struct SessionCacheMap {
    entries: SkipMap<String, Slot>,
}

enum Slot {
    Published(Arc<SessionSnapshot>),
    Backfill {
        loaded: Instant,
        state: ArcSwapOption<ReadBackfill>,
    },
}

/// Only a cold Storage read can create a disposable slot. Once a writer,
/// model watcher or other handle that can mutate the slot has acquired it,
/// the normal runner lifecycle owns it. A sweep may only win this race once.
struct ReadBackfill {
    snapshot: Arc<SessionSnapshot>,
    claimed: bool,
}

impl Slot {
    fn read(&self) -> Option<SessionRead> {
        match self {
            Self::Published(snapshot) => Some(snapshot.read()),
            Self::Backfill { state, .. } => Some(state.load().as_ref()?.snapshot.read()),
        }
    }

    fn claim(&self) -> Option<Arc<SessionSnapshot>> {
        match self {
            Self::Published(snapshot) => Some(snapshot.clone()),
            Self::Backfill { state, .. } => {
                let observed = state.load();
                let read = observed.as_ref()?;
                if !read.claimed {
                    // The only competing transitions are retirement (None)
                    // or another claim of exactly this same snapshot.
                    let claimed = ReadBackfill {
                        snapshot: read.snapshot.clone(),
                        claimed: true,
                    };
                    state
                        .compare_and_swap(&observed, Some(Arc::new(claimed)))
                        .as_ref()?;
                }
                Some(read.snapshot.clone())
            }
        }
    }

    fn retire(&self, min_age: Duration, protected: impl FnOnce() -> bool) -> bool {
        let Self::Backfill { loaded, state } = self else {
            return false;
        };
        if loaded.elapsed() < min_age {
            return false;
        }
        let observed = state.load();
        if observed.as_ref().is_none_or(|read| read.claimed) || protected() {
            return false;
        }
        // Detach the heavy snapshot now. SkipMap may defer reclaiming an
        // unlinked node until a much later epoch.
        state
            .compare_and_swap(&observed, None)
            .as_ref()
            .is_some_and(|prior| !prior.claimed)
    }
}

pub struct SessionCacheEntry {
    key: String,
    value: Arc<SessionSnapshot>,
}

/// A speculative request may be refitted without its optional notice. Only the
/// accepted request can advance this Worker conversation's cursor.
pub struct BoardFinding {
    entry: SessionCacheEntry,
    generation: [u8; 32],
    pub(crate) revision: u64,
}

impl BoardFinding {
    pub(crate) fn shown(self) {
        let generation = self.generation;
        self.entry.board_finding.rcu(|current| {
            if current
                .as_deref()
                .is_some_and(|(g, r)| *g == generation && *r >= self.revision)
                || bamboo_domain::DerivedSessionScope::for_session(&self.entry.read())
                    .is_none_or(|scope| *scope.generation() != generation)
            {
                return current.clone();
            }
            Some(Arc::new((generation, self.revision)))
        });
    }
}

impl SessionCacheEntry {
    pub fn acknowledged_finding(&self, worker: &Session) -> Option<u64> {
        let scope = bamboo_domain::DerivedSessionScope::for_session(worker)?;
        if bamboo_domain::DerivedSessionScope::for_session(&self.read())? != scope {
            return None;
        }
        Some(
            self.board_finding
                .load()
                .as_deref()
                .filter(|(generation, _)| generation == scope.generation())
                .map_or(0, |(_, revision)| *revision),
        )
    }

    pub fn unseen_finding(self, worker: &Session, revision: u64) -> Option<BoardFinding> {
        if revision <= self.acknowledged_finding(worker)? {
            return None;
        }
        let generation = *bamboo_domain::DerivedSessionScope::for_session(worker)?.generation();
        Some(BoardFinding {
            entry: self,
            generation,
            revision,
        })
    }

    pub fn key(&self) -> &String {
        &self.key
    }
    pub fn value(&self) -> &Arc<SessionSnapshot> {
        &self.value
    }
}

impl Deref for SessionCacheEntry {
    type Target = Arc<SessionSnapshot>;
    fn deref(&self) -> &Self::Target {
        &self.value
    }
}

impl SessionCacheMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Publish a complete session under its own ID. Explicit keys and
    /// pre-existing snapshots still go through `insert` directly.
    pub fn publish(&self, session: Session) {
        self.insert(session.id.clone(), Arc::new(SessionSnapshot::new(session)));
    }

    pub fn insert(&self, id: String, snapshot: Arc<SessionSnapshot>) {
        // Keep the slot stable until eviction. A concurrent narrow update must
        // retry against this publication, not succeed on an orphaned old Arc.
        let mut key = id;
        let active = loop {
            let entry = self
                .entries
                .get_or_insert(key, Slot::Published(snapshot.clone()));
            if let Some(active) = entry.value().claim() {
                break active;
            }
            // A sweep won. Help unlink that exact node, never a successor.
            key = entry.key().clone();
            entry.remove();
        };
        if !Arc::ptr_eq(&active, &snapshot) {
            active.publish_version(snapshot.session.load_full(), true);
        }
    }

    /// Background repairs may refresh an existing snapshot, but must never
    /// insert a slot, claim a disposable backfill, or replace a new lifetime.
    pub fn refresh_if_cached(&self, saved: &Session) {
        let Some(entry) = self.entries.get(&saved.id) else {
            return;
        };
        let refresh = |snapshot: &SessionSnapshot| {
            snapshot.publish_version(Arc::new(saved.clone()), false);
        };
        match entry.value() {
            Slot::Published(snapshot) => refresh(snapshot),
            Slot::Backfill { state, .. } => {
                if let Some(read) = state.load_full() {
                    refresh(&read.snapshot);
                }
            }
        }
    }

    pub(crate) fn backfill(&self, id: &str, session: &Session) {
        // Never replace a live publication that arrived during the disk read.
        self.entries
            .get_or_insert_with(id.to_owned(), || Slot::Backfill {
                loaded: Instant::now(),
                state: ArcSwapOption::from(Some(Arc::new(ReadBackfill {
                    snapshot: Arc::new(SessionSnapshot::new(session.clone())),
                    claimed: false,
                }))),
            });
    }

    /// An immutable reader can finish on its version after eviction. No
    /// mutable slot handle or watch escapes through this path.
    pub(crate) fn read(&self, id: &str) -> Option<SessionRead> {
        self.entries.get(id)?.value().read()
    }

    /// A detached value does not grant mutation rights to the underlying slot.
    pub(crate) fn read_owned(&self, id: &str) -> Option<Session> {
        self.read(id).map(|session| session.clone())
    }

    /// The host holds the runner and sender reservation guards while checking
    /// ownership. Only unclaimed snapshots populated by cold reads can retire.
    pub fn evict_read_backfills(
        &self,
        min_age: Duration,
        protected: impl Fn(&str) -> bool,
    ) -> usize {
        self.entries
            .iter()
            .filter(|entry| {
                entry.value().retire(min_age, || protected(entry.key())) && entry.remove()
            })
            .count()
    }

    pub fn get(&self, id: &str) -> Option<SessionCacheEntry> {
        let entry = self.entries.get(id)?;
        Some(SessionCacheEntry {
            key: entry.key().clone(),
            value: entry.value().claim()?,
        })
    }

    pub fn remove(&self, id: &str) -> Option<(String, Arc<SessionSnapshot>)> {
        let entry = self.entries.remove(id)?;
        Some((entry.key().clone(), entry.value().claim()?))
    }

    pub fn iter(&self) -> impl Iterator<Item = SessionCacheEntry> + '_ {
        self.entries.iter().filter_map(|entry| {
            Some(SessionCacheEntry {
                key: entry.key().clone(),
                value: entry.value().claim()?,
            })
        })
    }

    pub fn contains_key(&self, id: &str) -> bool {
        self.entries.contains_key(id)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn clear(&self) {
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn board_finding_acknowledges_only_fitted_requests_and_never_regresses() {
        let cache = SessionCacheMap::new();
        let worker = Session::new("worker", "model");
        cache.publish(worker.clone());
        let pending = |revision| {
            cache
                .get("worker")
                .unwrap()
                .unseen_finding(&worker, revision)
        };
        drop(pending(3).unwrap());
        let delayed = pending(3).unwrap();
        pending(4).unwrap().shown();
        delayed.shown();
        cache.publish(worker.clone());
        assert!(pending(3).is_none() && pending(4).is_none());
        let old = pending(5).unwrap();
        let mut next = worker.clone();
        next.created_at += chrono::Duration::seconds(1);
        cache.publish(next.clone());
        old.shown();
        assert!(pending(6).is_none());
        assert!(cache
            .get("worker")
            .unwrap()
            .unseen_finding(&next, 1)
            .is_some());
    }

    #[test]
    fn retiring_only_unowned_cold_reads_releases_the_payload_after_the_last_reader() {
        let cache = SessionCacheMap::new();
        for id in ["cold", "subscribed"] {
            cache.backfill(id, &Session::new(id, "persisted"));
        }
        cache.insert(
            "unsaved".into(),
            Arc::new(SessionSnapshot::new(Session::new("unsaved", "live"))),
        );
        let reader = cache.read("cold").unwrap();
        let version = Arc::downgrade(&reader.0);
        assert_eq!(
            cache.evict_read_backfills(Duration::from_secs(300), |_| false),
            0
        );
        assert_eq!(
            cache.evict_read_backfills(Duration::ZERO, |id| id == "subscribed"),
            1
        );
        assert!(cache.read("cold").is_none());
        assert_eq!(reader.model, "persisted");
        drop(reader);
        assert!(
            version.upgrade().is_none(),
            "SkipMap reclamation must not pin the transcript"
        );
        assert_eq!(cache.evict_read_backfills(Duration::ZERO, |_| false), 1);
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.read("unsaved").unwrap().model, "live");
    }

    #[test]
    fn background_refresh_preserves_eviction_and_session_lifetime() {
        let cache = SessionCacheMap::new();
        let mut repaired = Session::new("root", "model");
        cache.backfill(&repaired.id, &repaired);
        repaired.set_last_run_status("completed");
        cache.refresh_if_cached(&repaired);
        assert_eq!(
            cache.read("root").unwrap().last_run_status().as_deref(),
            Some("completed")
        );
        assert_eq!(cache.evict_read_backfills(Duration::ZERO, |_| false), 1);
        cache.refresh_if_cached(&repaired);
        assert!(cache.is_empty());

        let mut successor = Session::new("root", "new");
        successor.created_at = repaired.created_at + chrono::Duration::seconds(1);
        cache.publish(successor);
        cache.refresh_if_cached(&repaired);
        assert_eq!(cache.read("root").unwrap().model, "new");
    }

    #[test]
    fn cold_snapshots_keep_their_watchers_and_mutable_handles() {
        let cache = SessionCacheMap::new();
        let mut session = Session::new("watched", "first");
        cache.backfill(&session.id, &session);
        let changes = cache.get("watched").unwrap().model_selection_changes();
        cache.backfill("held", &Session::new("held", "first"));
        let held = cache.get("held").unwrap();
        assert_eq!(cache.evict_read_backfills(Duration::ZERO, |_| false), 0);
        held.update(|session| session.model = "second".into());
        assert_eq!(cache.read("held").unwrap().model, "second");
        session.model = "second".into();
        session.advance_model_selection_revision();
        let revision = session.model_selection_revision().unwrap();
        cache.publish(session);
        assert!(changes.has_changed().unwrap());
        assert_eq!(*changes.borrow(), revision);
    }

    #[test]
    fn a_publication_during_the_sweep_wins_against_retirement_and_late_backfills() {
        let cache = SessionCacheMap::new();
        let cold = Session::new("race", "disk");
        cache.backfill(&cold.id, &cold);
        let released = cache.evict_read_backfills(Duration::ZERO, |id| {
            // Publish between the sweep's first observation and its CAS.
            cache.insert(
                id.to_owned(),
                Arc::new(SessionSnapshot::new(Session::new(id, "live"))),
            );
            false
        });
        assert_eq!(released, 0);
        cache.backfill(&cold.id, &cold);
        assert_eq!(cache.evict_read_backfills(Duration::ZERO, |_| false), 0);
        assert_eq!(cache.read("race").unwrap().model, "live");
    }

    #[test]
    fn a_publication_can_finish_unlinking_a_retired_node_without_losing_its_successor() {
        let cache = SessionCacheMap::new();
        cache.backfill("race", &Session::new("race", "disk"));
        let old = cache.entries.get("race").unwrap();
        assert!(old.value().retire(Duration::ZERO, || false));
        cache.insert(
            "race".into(),
            Arc::new(SessionSnapshot::new(Session::new("race", "live"))),
        );
        assert!(!old.remove());
        assert_eq!(cache.read("race").unwrap().model, "live");
    }

    #[test]
    fn a_stale_publication_keeps_the_profile_observed_by_retrying_requests() {
        let cache = SessionCacheMap::new();
        let mut selected = Session::new("active", "first");
        let stale = selected.clone();
        selected.model = "second".into();
        selected.advance_model_selection_revision();
        cache.publish(selected);
        let entry = cache.get("active").unwrap();
        let changes = entry.model_selection_changes();
        cache.publish(stale);
        assert_eq!(entry.read().model, "second");
        assert_eq!(
            entry.read().model_selection_revision(),
            Some(*changes.borrow())
        );
    }

    #[test]
    fn retained_reader_does_not_block_publication_or_change_its_version() {
        let snapshot = SessionSnapshot::new(Session::new("s", "model"));
        let previous = snapshot.read();
        snapshot.update(|session| {
            session.metadata.insert("committed".into(), "yes".into());
        });
        assert!(!previous.metadata.contains_key("committed"));
        assert_eq!(snapshot.read().metadata["committed"], "yes");
    }

    #[test]
    fn concurrent_narrow_updates_preserve_every_writer() {
        let snapshot = SessionSnapshot::new(Session::new("shared-root", "model"));
        std::thread::scope(|scope| {
            for worker in 0..16 {
                let snapshot = &snapshot;
                scope.spawn(move || {
                    for item in 0..32 {
                        snapshot.update(|session| {
                            session
                                .metadata
                                .insert(format!("{worker}/{item}"), "yes".into());
                        });
                    }
                });
            }
        });
        assert_eq!(snapshot.read().metadata.len(), 512);
    }

    #[test]
    fn narrow_update_retries_when_full_snapshot_is_published_to_same_slot() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Barrier,
        };
        let cache = SessionCacheMap::new();
        cache.insert(
            "root".into(),
            Arc::new(SessionSnapshot::new(Session::new("root", "old"))),
        );
        let entered = Barrier::new(2);
        let release = Barrier::new(2);
        std::thread::scope(|scope| {
            let updater = scope.spawn(|| {
                let first = AtomicBool::new(true);
                cache.get("root").unwrap().update(|session| {
                    // Deterministic test seam: stop only the first CAS attempt.
                    if first.swap(false, Ordering::SeqCst) {
                        entered.wait();
                        release.wait();
                    }
                    session
                        .metadata
                        .insert("narrow-patch".into(), "kept".into());
                });
            });
            entered.wait();
            cache.insert(
                "root".into(),
                Arc::new(SessionSnapshot::new(Session::new("root", "new"))),
            );
            release.wait();
            updater.join().unwrap();
        });
        let actual = cache.get("root").unwrap().read();
        assert_eq!(actual.model, "new");
        assert_eq!(actual.metadata["narrow-patch"], "kept");
    }

    #[test]
    fn hundreds_of_independent_sessions_publish_and_remove_with_retained_reads() {
        let cache = SessionCacheMap::new();
        std::thread::scope(|scope| {
            for worker in 0..16 {
                let cache = &cache;
                scope.spawn(move || {
                    for item in 0..32 {
                        let id = format!("child-{worker}-{item}");
                        cache.insert(
                            id.clone(),
                            Arc::new(SessionSnapshot::new(Session::new(&id, "m"))),
                        );
                        let held = cache.get(&id).unwrap();
                        let old = held.read();
                        held.update(|session| {
                            session.metadata.insert("done".into(), "yes".into());
                        });
                        assert_eq!(cache.get(&id).unwrap().read().metadata["done"], "yes");
                        cache.remove(&id).unwrap();
                        assert!(cache.get(&id).is_none());
                        assert!(!old.metadata.contains_key("done"));
                    }
                });
            }
        });
        assert!(cache.is_empty());
    }
}
