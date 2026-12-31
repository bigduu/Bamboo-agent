//! Event-driven hints, per-Project cancellation and bounded parallelism.
//! A busy project never owns the scheduler. No polling before an owner grant.
use super::*;
use bamboo_agent_core::AgentEvent;
use bamboo_engine::events::{AccountEventSink, ChangeEvent};
use check::Job;
use std::{collections::BTreeSet, time::Duration as Timeout};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;

const LANES: usize = 3;

struct Hints {
    tickets: watch::Receiver<()>,
    sessions: broadcast::Receiver<Arc<ChangeEvent>>,
    dirty: BTreeSet<Uuid>,
    probed: BTreeMap<Uuid, DateTime<Utc>>,
}

impl Hints {
    fn collect(&mut self, book: &Portfolio) {
        let tickets = self.tickets.borrow_and_update().has_changed();
        let mut workers = false;
        let mut sessions = BTreeSet::new();
        let mut lagged = false;
        for _ in 0..128 {
            match self.sessions.try_recv() {
                Ok(event) => {
                    let relevant = matches!(
                        event.event,
                        AgentEvent::Complete { .. }
                            | AgentEvent::Cancelled { .. }
                            | AgentEvent::Error { .. }
                            | AgentEvent::NeedClarification { .. }
                            | AgentEvent::ToolApprovalRequested { .. }
                            | AgentEvent::SessionHistoryCommitted { .. }
                    );
                    if relevant {
                        workers = true;
                        if let Some(id) = &event.session_id {
                            sessions.insert(id.clone());
                        }
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    self.sessions = self.sessions.resubscribe();
                    lagged = true;
                    workers = true;
                    break;
                }
                Err(_) => break,
            }
        }
        let mut active = BTreeSet::new();
        for entry in book.projects.values().filter(|e| e.running()) {
            let goal = &entry.goal;
            active.insert(goal.id);
            // A Manager's own question is relevant even when the goal
            // follows a single Ticket and ignores unrelated Worker traffic.
            let manager = entry
                .identity
                .as_ref()
                .is_some_and(|id| sessions.contains(&id.manager));
            if tickets || lagged || manager || (workers && goal.target.ticket_ids.is_empty()) {
                self.dirty.insert(goal.id);
            }
        }
        self.dirty.retain(|id| active.contains(id));
        self.probed.retain(|id, _| active.contains(id));
    }

    fn due(
        &mut self,
        book: &Portfolio,
        in_flight: &BTreeSet<ProjectId>,
        now: DateTime<Utc>,
    ) -> Vec<Arc<Job>> {
        let mut order = Vec::new();
        for (id, entry) in &book.projects {
            if !entry.running() || in_flight.contains(id) {
                continue;
            }
            let goal = &entry.goal;
            if !goal.proposed_plan.is_empty() && !goal.expired(now) {
                continue;
            }
            let timed = goal.expired(now) || goal.next_check_at.is_some_and(|at| at <= now);
            // Dirty does not imply material. Check for a real change before
            // reserving a model call, coalescing bursts and honoring backoff.
            let watching = goal.reason == Some(Reason::Changes);
            let previous = self.probed.get(&goal.id);
            // A manual restart can miss the change event. This fallback
            // only compares Host evidence, never a periodic model send.
            let reconcile = watching && previous.is_none_or(|at| now >= *at + MIN_INTERVAL);
            let changed = (self.dirty.contains(&goal.id) || reconcile)
                && (watching || goal.reason.is_none())
                && goal.last_check_at.is_none_or(|at| now >= at + MIN_INTERVAL)
                && previous.is_none_or(|at| now >= *at + Duration::seconds(30));
            if timed || changed {
                order.push((!timed, goal.next_check_at, id, entry));
            }
        }
        order.sort_by_key(|(early, at, id, _)| (*early, *at, *id));
        order
            .into_iter()
            .take(LANES.saturating_sub(in_flight.len()))
            .filter_map(|(early, _, id, entry)| {
                self.dirty.remove(&entry.goal.id);
                self.probed.insert(entry.goal.id, now);
                Some(Arc::new(Job {
                    id: id.clone(),
                    entry: entry.clone(),
                    timed: !early,
                    fence: DispatchFence {
                        identity: entry.identity.clone()?,
                        expires: entry.check_deadline()?,
                        stop: entry.lease.clone()?,
                    },
                }))
            })
            .collect()
    }
}

impl TicketApplication {
    pub(in crate::app_state) fn spawn_project_goals(
        self: &Arc<Self>,
        account: &AccountEventSink,
        shutdown: CancellationToken,
    ) {
        if self.project_goals.host.set(shutdown.clone()).is_err() {
            return;
        }
        let weak = Arc::downgrade(self);
        let wake = self.project_goals.wake.clone();
        let mut hints = Hints {
            tickets: self.ticket_changes.subscribe(),
            sessions: account.subscribe(),
            dirty: BTreeSet::new(),
            probed: BTreeMap::new(),
        };
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Timeout::from_secs(3));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut active = false;
            // Jobs must be polled independently. A queued job can be ahead
            // of this scheduler in the portfolio mutex's FIFO wait list.
            let mut jobs: JoinSet<Result<(), Error>> = JoinSet::new();
            let mut running: BTreeMap<ProjectId, (tokio::task::Id, CancellationToken)> =
                BTreeMap::new();
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    Some(result) = jobs.join_next_with_id(), if !jobs.is_empty() => {
                        let (finished,failed) = match result {
                            Ok((id,result)) => (id,result.is_err()),
                            Err(err) => (err.id(),true),
                        };
                        running.retain(|_,(id,token)| {
                            if *id == finished && failed {
                                token.cancel();
                                tracing::warn!("Project check could not finish");
                            }
                            *id != finished
                        });
                        continue;
                    }
                    _ = wake.notified() => {}
                    _ = tick.tick(), if active => {}
                }
                let Some(app) = weak.upgrade() else { break };
                let Ok(guard) = app.project_goals.access().await else {
                    active = false;
                    continue;
                };
                let Some(local) = guard.as_ref() else {
                    active = false;
                    continue;
                };
                let book = &local.book;
                active = book.projects.values().any(Entry::running);
                if !active {
                    continue;
                }
                hints.collect(book);
                let in_flight = running.keys().cloned().collect();
                for job in hints.due(book, &in_flight, Utc::now()) {
                    let id = job.id.clone();
                    let stop = job.fence.stop.clone();
                    let handle = jobs.spawn(job.run(app.clone()));
                    running.insert(id, (handle.id(), stop));
                }
            }
        });
    }
}
