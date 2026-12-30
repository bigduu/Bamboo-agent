//! An owner may renew private observation on a standalone server. The Manager's
//! normal activation gate stays closed until an explicit activity resume.
use super::*;
use std::future::Future;

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Manual,
    Armed,
    Resumed,
    Held,
    Expired,
}

#[derive(Serialize)]
pub(super) struct View {
    state: State,
    expires_at: Option<DateTime<Utc>>,
}

impl View {
    pub(super) fn new(entry: Option<&Entry>, now: DateTime<Utc>) -> Self {
        let expires_at = entry.and_then(|e| e.resume_until);
        let state = match (entry, expires_at) {
            (Some(e), Some(until)) if until <= now || e.goal.expired(now) => State::Expired,
            (Some(e), Some(_)) if !e.running() => State::Held,
            (Some(e), Some(_)) if e.monitor_only => State::Resumed,
            (Some(_), Some(_)) => State::Armed,
            _ => State::Manual,
        };
        Self { state, expires_at }
    }
}

impl Entry {
    pub(super) fn interrupt_check(&mut self) {
        if matches!(self.goal.last_check_result, Some(CheckResult::Checking)) {
            self.goal.last_check_result = Some(CheckResult::Interrupted);
        }
    }

    pub(super) fn check_mode(&self) -> Mode {
        if self.monitor_only {
            Mode::Observe
        } else {
            self.goal.mode
        }
    }

    pub(super) fn check_deadline(&self) -> Option<DateTime<Utc>> {
        let end = self.goal.expires_at?;
        Some(if self.monitor_only {
            end.min(self.resume_until?)
        } else {
            end
        })
    }

    pub(super) fn can_recover(&self, now: DateTime<Utc>) -> bool {
        self.goal.status == Status::Active
            && self.goal.proposed_plan.is_empty()
            && self
                .identity
                .as_ref()
                .is_some_and(|id| id.scope == self.scope)
            && self.resume_until.is_some_and(|until| {
                now < until && self.goal.expires_at.is_some_and(|end| until <= end)
            })
    }
}

impl TicketApplication {
    /// Only the server readiness path calls this. Snapshot the already-open
    /// portfolio once. Reconnects, reads and scheduler hints cannot arm leases.
    pub(crate) async fn resume_project_monitoring(
        &self,
        updates_settled: impl Future<Output = bool>,
    ) {
        let service = &self.project_goals;
        if service.inspected.set(()).is_err() {
            return;
        }
        let Ok(shutdown) = service.shutdown() else {
            return;
        };
        let candidates = {
            let guard = service.state.lock().await;
            let Some(local) = guard.as_ref() else { return };
            let now = Utc::now();
            local
                .book
                .projects
                .iter()
                .filter(|(_, e)| e.lease.is_none() && e.can_recover(now))
                .map(|(id, e)| (id.clone(), e.clone()))
                .collect::<Vec<_>>()
        };
        if candidates.is_empty() || !updates_settled.await {
            return;
        }
        for (id, saved) in candidates {
            if shutdown.is_cancelled() {
                break;
            }
            let (Ok(project), Some(identity)) = (self.goal_project(&id), &saved.identity) else {
                continue;
            };
            // No provisioning, activation or model send. The regular check
            // repeats both reads before reservation, send and publication.
            if self
                .goal_manager(&project, identity, saved.goal.mode, true)
                .await
                .is_err()
                || evidence::observe_for_check(self, &project, &saved.goal.target.ticket_ids, true)
                    .await
                    .is_err()
            {
                continue;
            }
            let mut guard = service.state.lock().await;
            let Some(local) = guard.as_mut() else { return };
            let now = Utc::now();
            let gate = local.book.next_permit(&id, now);
            let Some(entry) = local.book.projects.get_mut(&id) else {
                continue;
            };
            if entry.revision != saved.revision
                || entry.policy_revision != saved.policy_revision
                || entry.lease.is_some()
                || !entry.can_recover(now)
                || shutdown.is_cancelled()
            {
                continue;
            }
            // Preserve future timers, event-only waits, failures and attempts.
            // A missed deadline produces at most one check, never a catch-up loop.
            if let (Some((at, reason)), Some(due)) = (gate, entry.goal.next_check_at) {
                if at > due {
                    entry.goal.schedule(at, Some(reason));
                }
            }
            entry.unchanged_since = now;
            entry.monitor_only = true;
            entry.lease = Some(shutdown.child_token());
            service.wake.notify_one();
        }
    }
}
