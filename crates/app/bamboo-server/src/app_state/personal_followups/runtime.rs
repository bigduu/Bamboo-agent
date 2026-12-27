//! One cancellable, serialized worker per Host. An account notification
//! invalidates a cached observation. It never authorizes a model call.
use super::{
    book::{Book, Reason, Status},
    digest, evidence,
    model::{Check, Decision},
    policy::Due,
    Error, Owner, PersonalFollowups, Source,
};
use bamboo_engine::{
    events::{AccountEventSink, ChangeEvent},
    model_config_helper::ResolvedPrimaryModel,
    session_app::child_completion_coordinator::HostConditions,
};
use bamboo_llm::{work_text::Admission, LLMError};
use chrono::{DateTime, Duration, Utc};
use serde_json::{json, Value};
use std::{collections::HashSet, sync::Arc, time::Duration as Timeout};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

struct Events {
    ledger: broadcast::Receiver<Arc<ChangeEvent>>,
    tickets: Option<watch::Receiver<()>>,
    dirty: HashSet<Uuid>,
}

impl Events {
    fn collect(&mut self, book: &Book) {
        let tickets = self
            .tickets
            .as_mut()
            .is_some_and(|rx| rx.borrow_and_update().has_changed());
        let mut ledger = false;
        for _ in 0..128 {
            match self.ledger.try_recv() {
                Ok(event) => ledger |= evidence::changed(&event),
                Err(broadcast::error::TryRecvError::Lagged(_)) => {
                    self.ledger = self.ledger.resubscribe();
                    ledger = true;
                    break;
                }
                Err(_) => break,
            }
        }
        self.dirty.retain(|id| {
            book.watches
                .iter()
                .any(|w| w.id == *id && w.status == Status::Active)
        });
        for w in &book.watches {
            if w.status == Status::Active
                && match w.source {
                    Source::Agenda => ledger,
                    Source::Ticket { .. } => tickets,
                    Source::Inbox => false,
                }
            {
                self.dirty.insert(w.id);
            }
        }
    }
}

pub(super) fn inbox_facts(signals: &[String]) -> Value {
    // Budget encoded bytes, keeping the newest complete updates. Report
    // omissions explicitly so a model cannot infer missing history.
    let mut remaining = 12 * 1024;
    let mut selected = Vec::new();
    for text in signals {
        let bytes = json!(text).to_string().len() + 1;
        if bytes > remaining {
            break;
        }
        remaining -= bytes;
        selected.push(text);
    }
    json!({"owner_updates_newest_first":selected, "omitted_count":signals.len()-selected.len()})
}

struct Job {
    due: Due,
    owner: Owner,
    epoch: u64,
    snapshot: Book,
    source: Source,
}

enum Outcome {
    Defer(Reason, DateTime<Utc>),
    Failed(Reason),
    Decision(String, Decision),
    Pause,
}

impl PersonalFollowups {
    pub(in crate::app_state) fn listen(self: &Arc<Self>, account: &AccountEventSink) {
        let host = Arc::downgrade(self);
        let mut changes = self.store.changes.subscribe();
        let shutdown = self.shutdown.clone();
        let mut events = Events {
            ledger: account.subscribe(),
            tickets: self.tickets.subscribe_tickets(),
            dirty: HashSet::new(),
        };
        tokio::spawn(async move {
            // Boot, GET and proposals never arm this timer.
            let mut active = false;
            let mut tick = tokio::time::interval(Timeout::from_secs(3));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    change = changes.changed() => {
                        if change.is_err() { break; }
                    }
                    _ = tick.tick(), if active => {}
                }
                let Some(host) = host.upgrade() else { break };
                // A pause, removal, source update or Host stop drops even a
                // provider future waiting for its very first response.
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    change = changes.changed() => {
                        if change.is_err() { break; }
                        active = true;
                        tick.reset_immediately();
                    }
                    result = host.tick(&mut events) => match result {
                        Ok(running) => active = running,
                        Err(_) => {
                            // A storage or identity failure must never cause
                            // a provider retry on every tick.
                            if let Some(local) = host.store.access().await.as_mut() {
                                local.book.suspend();
                            }
                            active = false;
                            tracing::warn!("Personal checks paused after a host error");
                        }
                    }
                }
            }
        });
    }

    async fn tick(self: &Arc<Self>, events: &mut Events) -> Result<bool, Error> {
        let mut guard = self.store.access().await;
        let Some(local) = guard.as_mut() else {
            return Ok(false);
        };
        let now = Utc::now();
        if !local.book.running() {
            return Ok(false);
        }
        events.collect(&local.book);
        if local.book.watches.iter().any(|w| {
            w.expires_at.is_some_and(|t| t <= now)
                && matches!(w.status, Status::Active | Status::Paused | Status::Failed)
        }) || local.book.next_brief.is_some_and(|b| b.at <= now)
        {
            let mut next = local.book.clone();
            let expired = next.expire(now);
            if next.skip_missed_brief(now) || expired {
                next.revision = Uuid::new_v4();
                let running = next.running();
                self.store
                    .commit(guard, next, self.shutdown.clone(), false)
                    .await?;
                return Ok(running);
            }
        }
        let Some(due) = local.book.due(now, &events.dirty) else {
            return Ok(true);
        };
        let job = Arc::new(Job {
            due,
            owner: local.book.owner.clone(),
            epoch: *self.store.changes.borrow(),
            source: local
                .book
                .watch(due)
                .map(|w| w.source.clone())
                .unwrap_or(Source::Agenda),
            snapshot: local.book.clone(),
        });
        drop(guard);
        let running = match self.analyze(&job, now).await? {
            Some(outcome) => self.publish(&job, outcome).await?,
            None => true,
        };
        // Keep an early event pending across cancellation and failed saves.
        if let Some(id) = due
            .id()
            .filter(|_| job.epoch == *self.store.changes.borrow())
        {
            events.dirty.remove(&id);
        }
        Ok(running)
    }

    async fn facts(&self, job: &Job, now: DateTime<Utc>) -> Result<Value, ()> {
        if job.source == Source::Inbox {
            let signals = &job.snapshot.watch(job.due).ok_or(())?.signals;
            if signals.is_empty() {
                return Err(());
            }
            return Ok(inbox_facts(signals));
        }
        tokio::time::timeout(
            Timeout::from_secs(15),
            evidence::observe(&self.ledger, &self.tickets, &job.source, now),
        )
        .await
        .map_err(|_| ())?
    }

    fn live(&self, job: &Job, book: &Book, now: DateTime<Utc>) -> bool {
        !self.shutdown.is_cancelled()
            && job.epoch == *self.store.changes.borrow()
            && book.owner == job.owner
            && book.still_current(job.due, now)
    }

    // Provider bootstrap can take time. Check the actual owner, model and
    // source again immediately before sending the reserved request.
    fn admission(
        self: &Arc<Self>,
        job: Arc<Job>,
        hash: String,
        route: Arc<ResolvedPrimaryModel>,
    ) -> Admission {
        let host = Arc::downgrade(self);
        Arc::new(move || {
            let host = host.clone();
            let job = job.clone();
            let hash = hash.clone();
            let route = route.clone();
            Box::pin(async move {
                let denied =
                    || LLMError::RequestFailed("Personal follow-up admission changed".into());
                let host = host.upgrade().ok_or_else(denied)?;
                let facts = host.facts(&job, Utc::now()).await.map_err(|_| denied())?;
                let guard = host.store.access().await;
                let live = &guard.as_ref().ok_or_else(denied)?.book;
                let (session, owner) = host.current().await.map_err(|_| denied())?;
                if owner != job.owner
                    || digest(facts.to_string().as_bytes()) != hash
                    || session.is_parked_for_planned_update()
                    || host
                        .router
                        .has_activation_owner_or_reservation(&session.id)
                        .await
                    || host.allowed(&session, Some(&job.source)).await.is_err()
                {
                    return Err(denied());
                }
                let current = host.followup_route(&session).await.map_err(|_| denied())?;
                let now = Utc::now();
                if current.target != route.target
                    || !Arc::ptr_eq(&current.provider, &route.provider)
                    || !host.live(&job, live, now)
                    || live
                        .settings
                        .as_ref()
                        .is_none_or(|s| s.quiet_end(now).is_some())
                {
                    return Err(denied());
                }
                Ok(())
            })
        })
    }

    async fn analyze(
        self: &Arc<Self>,
        job: &Arc<Job>,
        now: DateTime<Utc>,
    ) -> Result<Option<Outcome>, Error> {
        let settings = job.snapshot.settings.as_ref().ok_or(Error::Invalid)?;
        if let Some(end) = settings.quiet_end(now) {
            return Ok(Some(Outcome::Defer(Reason::Quiet, end)));
        }
        let Ok((session, owner)) = self.current().await else {
            return Ok(Some(Outcome::Pause));
        };
        if owner != job.owner || self.allowed(&session, Some(&job.source)).await.is_err() {
            return Ok(Some(Outcome::Pause));
        }
        if session.is_parked_for_planned_update()
            || self
                .router
                .has_activation_owner_or_reservation(&session.id)
                .await
        {
            return Ok(Some(Outcome::Defer(
                Reason::Busy,
                now + Duration::minutes(1),
            )));
        }
        let Ok(evidence) = self.facts(job, now).await else {
            return Ok(Some(Outcome::Failed(Reason::Source)));
        };
        let hash = digest(evidence.to_string().as_bytes());
        let watch = job.snapshot.watch(job.due);
        if let Some(w) = watch {
            if w.next_check_at.is_some_and(|at| at > now)
                && w.last_observation.as_ref() == Some(&hash)
            {
                // An unrelated event on the same source, before our next check.
                return Ok(None);
            }
        }
        let guard = self.store.access().await;
        let mut next = guard.as_ref().ok_or(Error::Unavailable)?.book.clone();
        let admission = Utc::now();
        if !self.live(job, &next, admission) {
            return Ok(None);
        }
        if let Some(end) = settings.quiet_end(admission) {
            return Ok(Some(Outcome::Defer(Reason::Quiet, end)));
        }
        if let Some(until) = next.budget_until(job.due, admission) {
            return Ok(Some(Outcome::Defer(Reason::Budget, until)));
        }
        next.reserve(job.due, admission)?;
        self.store
            .commit(guard, next, self.shutdown.clone(), false)
            .await?;

        let (current, owner) = self.current().await?;
        if owner != job.owner || self.allowed(&current, Some(&job.source)).await.is_err() {
            return Ok(Some(Outcome::Pause));
        }
        if !self.live(job, &job.snapshot, Utc::now()) {
            return Ok(None);
        }
        let previous = job.due.id().and_then(|id| {
            job.snapshot
                .reports
                .iter()
                .find(|r| r.watch_id == Some(id))
                .map(|r| r.text.as_str())
        });
        let input = Check {
            now,
            brief: job.due.brief(),
            goal: watch.map(|w| w.goal.as_str()),
            language: &settings.language,
            timezone: &settings.timezone,
            previous,
            evidence: &evidence,
        };
        let Ok(route) = self.followup_route(&current).await.map(Arc::new) else {
            return Ok(Some(Outcome::Failed(Reason::Model)));
        };
        let admit = self.admission(job.clone(), hash.clone(), route.clone());
        let mut decision = match self.decide(&route, input, admit).await {
            Ok(Some(decision)) => decision,
            Ok(None) => {
                return Ok(Some(Outcome::Defer(
                    Reason::Busy,
                    Utc::now() + Duration::minutes(1),
                )))
            }
            Err(()) => return Ok(Some(Outcome::Failed(Reason::Model))),
        };
        // Never finish a goal using superseded facts. Fresh authorization and
        // the same bound source are required again before publishing.
        let (current, owner) = self.current().await?;
        if owner != job.owner || self.allowed(&current, Some(&job.source)).await.is_err() {
            return Ok(Some(Outcome::Pause));
        }
        if self.facts(job, Utc::now()).await.as_ref() != Ok(&evidence) {
            return Ok(Some(Outcome::Defer(
                Reason::Busy,
                Utc::now() + Duration::minutes(1),
            )));
        }
        if job.due.id().is_some() {
            decision.next_minutes =
                evidence::next_check(&evidence, Utc::now(), decision.next_minutes);
        }
        Ok(Some(Outcome::Decision(hash, decision)))
    }

    async fn publish(&self, job: &Job, result: Outcome) -> Result<bool, Error> {
        let guard = self.store.access().await;
        let mut next = guard.as_ref().ok_or(Error::Unavailable)?.book.clone();
        let now = Utc::now();
        if !self.live(job, &next, now) {
            return Ok(next.running());
        }
        let result = if let Some(end) = next.settings.as_ref().and_then(|s| s.quiet_end(now)) {
            Outcome::Defer(Reason::Quiet, end)
        } else {
            result
        };
        match result {
            Outcome::Pause => next.paused = true,
            Outcome::Defer(reason, until) => {
                if let Some(id) = job.due.id() {
                    let w = next.watch_mut(id)?;
                    w.reason = Some(reason);
                    w.next_check_at = Some(until);
                } else if reason == Reason::Busy {
                    next.brief_retry_at = Some(until);
                } else {
                    next.advance_brief(now);
                }
            }
            Outcome::Failed(reason) => next.failed(job.due, reason, now),
            Outcome::Decision(hash, decision) => next.accept(job.due, hash, decision, now),
        }
        // A stale Remove must never discard a new report the owner hasn't
        // seen. Internal reservations don't invalidate a form in progress.
        next.revision = Uuid::new_v4();
        let running = next.running();
        self.store
            .commit(guard, next, self.shutdown.clone(), false)
            .await?;
        Ok(running)
    }
}
