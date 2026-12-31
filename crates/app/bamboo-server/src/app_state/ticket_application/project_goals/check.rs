//! Revalidate on both sides of inference. The model sees an observation,
//! never its privileged origin, dispatch key, workspace, or caller.
use super::*;
use bamboo_engine::model_config_helper::ResolvedPrimaryModel;
use bamboo_llm::{work_text::Admission, LLMError};
use bamboo_tickets::Error as TicketError;
use evidence::Observation;
use policy::{Outcome, Update};

pub(super) struct Job {
    pub id: ProjectId,
    pub entry: Entry,
    pub fence: DispatchFence,
    pub timed: bool,
}

impl Job {
    fn current(&self, book: &Portfolio) -> bool {
        !self.fence.stop.is_cancelled()
            && book.projects.get(&self.id).is_some_and(|live| {
                live.running()
                    && live.goal.id == self.entry.goal.id
                    && live.revision == self.entry.revision
            })
    }

    async fn snapshot(
        &self,
        app: &TicketApplication,
    ) -> Result<(ProjectManifest, Observation), Reason> {
        if !self.fence.valid() {
            return Err(Reason::Permission);
        }
        let project = app.goal_project(&self.id).map_err(|_| Reason::Permission)?;
        if scope(&project) != self.fence.identity.scope {
            return Err(Reason::Permission);
        }
        let facts = evidence::observe_for_check(
            app,
            &project,
            &self.entry.goal.target.ticket_ids,
            self.entry.monitor_only,
        )
        .await
        .map_err(|err| match err {
            TicketError::RevisionConflict => Reason::Stale,
            TicketError::ScopeDenied(_) => Reason::Permission,
            _ => Reason::Source,
        })?;
        Ok((project, facts))
    }

    async fn admitted_route(
        &self,
        app: &TicketApplication,
        project: &ProjectManifest,
    ) -> Result<ResolvedPrimaryModel, Reason> {
        let manager = app
            .goal_manager(
                project,
                &self.fence.identity,
                self.entry.goal.mode,
                self.entry.monitor_only,
            )
            .await?;
        let host = app.project_work_host().map_err(|_| Reason::Source)?;
        let config = app.config.read().await;
        let route =
            proactive::route(&config, &host.providers, &manager).map_err(|_| Reason::Model)?;
        if !self.fence.valid() {
            return Err(Reason::Permission);
        }
        Ok(route)
    }

    async fn refresh(
        &self,
        app: &TicketApplication,
        marker: &str,
        route: &ResolvedPrimaryModel,
    ) -> Result<Observation, Reason> {
        let (project, facts) = self.snapshot(app).await?;
        let current = self.admitted_route(app, &project).await?;
        if current.target != route.target
            || !Arc::ptr_eq(&current.provider, &route.provider)
            || facts.marker != marker
        {
            return Err(Reason::Stale);
        }
        Ok(facts)
    }

    fn admission(
        self: &Arc<Self>,
        app: &Arc<TicketApplication>,
        marker: String,
        route: Arc<ResolvedPrimaryModel>,
    ) -> Admission {
        let app = Arc::downgrade(app);
        let job = self.clone();
        Arc::new(move || {
            let (app, job, marker, route) =
                (app.clone(), job.clone(), marker.clone(), route.clone());
            Box::pin(async move {
                let denied = || LLMError::RequestFailed("Project goal admission changed".into());
                let host = app.upgrade().ok_or_else(denied)?;
                job.refresh(&host, &marker, &route)
                    .await
                    .map_err(|_| denied())?;
                Ok(())
            })
        })
    }

    async fn reserve(&self, service: &Service, counts: &Counts) -> Result<bool, Error> {
        let guard = service.access().await?;
        let mut next = guard.as_ref().ok_or(Error::Unavailable)?.book.clone();
        if !self.current(&next) || !self.fence.valid() {
            return Ok(false);
        }
        let reserved = next.reserve(&self.id, Utc::now());
        if reserved {
            let live = next.projects.get_mut(&self.id).ok_or(Error::Conflict)?;
            live.goal.evidence = Some(counts.clone());
        }
        service.commit(guard, next, false).await?;
        Ok(reserved)
    }

    async fn check(
        self: &Arc<Self>,
        app: &Arc<TicketApplication>,
    ) -> Result<Option<Outcome>, Reason> {
        let (project, before) = self.snapshot(app).await?;
        // Unrelated wake hints only need a bounded projection. Read the
        // full execution admission snapshot when a real check is due.
        if !self.timed && self.entry.marker.as_ref() == Some(&before.marker) {
            return Ok(None);
        }
        let route = match self.admitted_route(app, &project).await {
            Err(Reason::Busy) if self.entry.goal.reason == Some(Reason::Changes) => {
                return Ok(None)
            }
            result => result?,
        };
        if !self
            .reserve(&app.project_goals, &before.counts)
            .await
            .map_err(|_| Reason::Source)?
        {
            return Ok(None);
        }
        let route = Arc::new(route);
        let admit = self.admission(app, before.marker.clone(), route.clone());
        let decision = model::decide(app, &route, &self.entry, &before, admit).await?;
        let fresh = self.refresh(app, &before.marker, &route).await?;
        if decision.action == model::Action::Plan && !self.entry.goal.planned_tickets.is_empty() {
            return Ok(Some(Outcome::Held(Reason::Permission)));
        }
        if let Err(reason) = decision.permitted(self.entry.check_mode(), &fresh) {
            return Ok(Some(Outcome::Held(reason)));
        }
        if let (Some(id), Some(rev)) = (&decision.work_id, decision.record_revision) {
            if let Err(error) = fresh.dispatch(app, id, rev, &self.fence).await {
                return Ok(Some(match error {
                    TicketError::RevisionConflict => Outcome::Deferred(Reason::Stale),
                    TicketError::ResourceBlocked(_) => Outcome::Deferred(Reason::Capacity),
                    _ => Outcome::Held(Reason::Permission),
                }));
            }
        }
        Ok(Some(Outcome::updated(Update {
            decision,
            marker: fresh.marker,
            attention: fresh.attention,
            pending: fresh.counts.pending,
        })))
    }

    pub(super) async fn run(self: Arc<Self>, app: Arc<TicketApplication>) -> Result<(), Error> {
        let remaining = (self.fence.expires - Utc::now())
            .to_std()
            .unwrap_or_default();
        let limit = remaining.min(std::time::Duration::from_secs(90));
        let outcome = tokio::select! {
            biased;
            _ = self.fence.stop.cancelled() => return Ok(()),
            result = tokio::time::timeout(limit,self.check(&app)) => match result {
                Ok(Ok(Some(update))) => update,
                Ok(Ok(None)) => return Ok(()),
                Ok(Err(reason @ (Reason::Permission|Reason::Owner))) => Outcome::Held(reason),
                Ok(Err(reason)) => Outcome::Deferred(reason),
                Err(_) => Outcome::Deferred(Reason::Model),
            }
        };
        let service = &app.project_goals;
        let guard = service.access().await?;
        let mut next = guard.as_ref().ok_or(Error::Unavailable)?.book.clone();
        if !self.current(&next) {
            return Ok(());
        }
        let now = Utc::now();
        let outcome = if now >= self.fence.expires {
            Outcome::Expired
        } else {
            outcome
        };
        next.finish(&self.id, outcome, now);
        service.commit(guard, next, false).await
    }
}
