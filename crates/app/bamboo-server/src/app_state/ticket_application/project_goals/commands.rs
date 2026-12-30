//! Only the owner API can create a live lease. Tool proposals have their
//! own, much smaller protocol and never go through this command decoder.
use super::*;
use views::ProjectView;

#[derive(Deserialize)]
pub(crate) struct Edit {
    expected_revision: String,
    #[serde(flatten)]
    action: Action,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Start {
        objective: String,
        acceptance: String,
        #[serde(default)]
        ticket_ids: Vec<String>,
        #[serde(default)]
        mode: Mode,
        language: String,
    },
    Approve {
        id: Uuid,
        mode: Mode,
        language: String,
    },
    ApprovePlan {
        id: Uuid,
    },
    RejectPlan {
        id: Uuid,
    },
    Pause {
        id: Uuid,
    },
    Resume {
        id: Uuid,
    },
    AllowMonitoringResume {
        id: Uuid,
        expires_at: DateTime<Utc>,
    },
    RevokeMonitoringResume {
        id: Uuid,
    },
    Complete {
        id: Uuid,
    },
    Stop {
        id: Uuid,
    },
    PauseActivity {},
    ResumeActivity {},
    Ack {
        ids: Vec<Uuid>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ReportEdit {
    Ack {
        expected_revision: String,
        ids: Vec<Uuid>,
    },
}

impl Portfolio {
    pub(super) fn insert_goal(
        &mut self,
        project: &ProjectManifest,
        target: Objective,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        target.validate()?;
        if self.entry(project).is_some_and(|e| !e.goal.terminal()) {
            return Err(Error::Conflict);
        }
        if !self.projects.contains_key(&project.id) && self.projects.len() >= MAX_PROJECTS {
            let oldest = self
                .projects
                .iter()
                .filter(|(_, e)| e.goal.terminal())
                .min_by_key(|(_, e)| e.goal.created_at)
                .map(|(id, _)| id.clone())
                .ok_or(Error::Unavailable)?;
            self.projects.remove(&oldest);
        }
        if let Some(mut old) = self
            .projects
            .insert(project.id.clone(), Entry::new(project, target, now))
        {
            old.revoke();
        }
        Ok(())
    }
}

fn activity_error(error: bamboo_tickets::Error) -> Error {
    match error {
        bamboo_tickets::Error::RevisionConflict => Error::Conflict,
        _ => Error::Unavailable,
    }
}

impl TicketApplication {
    async fn enable_goal(&self, project: &ProjectManifest, entry: &mut Entry) -> Result<(), Error> {
        if !valid_language(&entry.goal.language) {
            return Err(Error::Invalid);
        }
        let identity = self.authorize_goal(project, entry).await?;
        entry.arm(identity, self.project_goals.shutdown()?, Utc::now());
        Ok(())
    }

    async fn apply_goal_action(
        &self,
        project: &ProjectManifest,
        view: &ProjectView,
        book: &mut Portfolio,
        action: Action,
    ) -> Result<(), Error> {
        use Action::*;
        let now = Utc::now();
        let key = &project.id;
        match action {
            Ack { ids } => return book.ack(&ids, &view.reports.iter().collect::<Vec<_>>()),
            PauseActivity {} => {
                if view.activity.paused && !book.entry(project).is_some_and(|e| e.monitor_only) {
                    return Err(Error::Conflict);
                }
                self.pause_project_activity(project)
                    .await
                    .map_err(activity_error)?;
                // A cloned portfolio still shares its lease with the live
                // entry. Do not revoke that lease on a stale owner request.
                if let Some(entry) = book.projects.get_mut(key) {
                    entry.revoke();
                    entry.revision = Uuid::new_v4();
                }
                return Ok(());
            }
            ResumeActivity {} => {
                if !view.activity.paused {
                    return Err(Error::Conflict);
                }
                if view
                    .goal
                    .as_ref()
                    .is_some_and(|g| g.status == Status::Active)
                {
                    let entry = book.projects.get_mut(key).ok_or(Error::Conflict)?;
                    let identity = self.authorize_goal(project, entry).await?;
                    if entry.identity.as_ref() != Some(&identity)
                        || entry.goal.expires_at.is_none_or(|t| t <= Utc::now())
                    {
                        return Err(Error::Conflict);
                    }
                    entry.revoke();
                    entry.lease = Some(self.project_goals.shutdown()?.child_token());
                    entry.unchanged_since = Utc::now();
                    entry.revision = Uuid::new_v4();
                }
                self.resume_project_activity(project)
                    .await
                    .map_err(activity_error)?;
                return Ok(());
            }
            Start {
                objective,
                acceptance,
                ticket_ids,
                mode,
                language,
            } => {
                if view.activity.paused {
                    return Err(Error::Conflict);
                }
                book.insert_goal(
                    project,
                    Objective {
                        objective,
                        acceptance,
                        ticket_ids,
                    },
                    now,
                )?;
                let entry = book.projects.get_mut(key).ok_or(Error::Conflict)?;
                entry.goal.mode = mode;
                entry.goal.language = language;
                return self.enable_goal(project, entry).await;
            }
            _ => {}
        }
        let current = view.goal.as_ref().ok_or(Error::Conflict)?;
        let entry = book.projects.get_mut(key).ok_or(Error::Conflict)?;
        match action {
            AllowMonitoringResume { id, expires_at } if current.id == id => {
                if view.activity.paused
                    || entry.monitor_only
                    || !entry.running()
                    || entry.identity.is_none()
                    || !current.proposed_plan.is_empty()
                {
                    return Err(Error::Conflict);
                }
                self.authorize_goal(project, entry).await?;
                if expires_at <= Utc::now() || current.expires_at.is_none_or(|end| expires_at > end)
                {
                    return Err(Error::Invalid);
                }
                entry.resume_until = Some(expires_at);
                entry.policy_revision = Uuid::new_v4();
                return Ok(());
            }
            RevokeMonitoringResume { id } if current.id == id && entry.resume_until.is_some() => {
                entry.resume_until = None;
                entry.policy_revision = Uuid::new_v4();
                if entry.monitor_only {
                    entry.revoke();
                }
                return Ok(());
            }
            _ => {}
        }
        entry.revision = Uuid::new_v4();
        if matches!(
            action,
            Pause { .. } | RejectPlan { .. } | Complete { .. } | Stop { .. }
        ) {
            entry.resume_until = None;
        }
        match action {
            Approve { id, mode, language }
                if id == current.id
                    && current.status == Status::Proposed
                    && !view.activity.paused =>
            {
                entry.goal.mode = mode;
                entry.goal.language = language;
                self.enable_goal(project, entry).await?;
            }
            ApprovePlan { id } if id == current.id && !view.activity.paused => {
                self.approve_plan(project, entry).await?;
            }
            RejectPlan { id }
                if id == current.id && !current.terminal() && !current.proposed_plan.is_empty() =>
            {
                entry.goal.proposed_plan.clear();
                entry.goal.blocker = None;
                entry.revoke();
                entry.goal.hold(Status::Paused, Some(Reason::Owner));
            }
            Pause { id }
                if id == current.id
                    && matches!(current.status, Status::Active | Status::Blocked) =>
            {
                entry.revoke();
                entry.goal.hold(Status::Paused, Some(Reason::Owner));
            }
            Resume { id }
                if id == current.id
                    && !view.activity.paused
                    && matches!(
                        current.status,
                        Status::Paused
                            | Status::Blocked
                            | Status::Review
                            | Status::Failed
                            | Status::Expired
                    ) =>
            {
                self.enable_goal(project, entry).await?;
            }
            Complete { id } if id == current.id && current.status == Status::Review => {
                if !self.current_review(project, entry).await || entry.goal.expired(Utc::now()) {
                    return Err(Error::Conflict);
                }
                entry.revoke();
                entry.goal.hold(Status::Completed, None);
                book.report(
                    key,
                    Kind::Completed,
                    Author::Host,
                    current.target.objective.clone(),
                    now,
                );
            }
            Stop { id } if id == current.id && !current.terminal() => {
                entry.revoke();
                entry.goal.hold(Status::Stopped, Some(Reason::Owner));
                if current.status != Status::Proposed {
                    book.report(
                        key,
                        Kind::Stopped,
                        Author::Host,
                        current.target.objective.clone(),
                        now,
                    );
                }
            }
            _ => return Err(Error::Conflict),
        }
        Ok(())
    }

    pub(crate) async fn edit_project_goal(
        &self,
        id: &ProjectId,
        edit: Edit,
    ) -> Result<Value, Error> {
        let service = &self.project_goals;
        service.shutdown()?;
        let mut guard = service.access().await?;
        let mut next = guard.as_ref().ok_or(Error::Unavailable)?.book.clone();
        let project = self.goal_project(id)?;
        let view = self.goal_view(&next, &project).await?;
        if view.revision != edit.expected_revision {
            return Err(Error::Conflict);
        }
        let activity = matches!(
            edit.action,
            Action::PauseActivity {} | Action::ResumeActivity {}
        );
        let notify = !matches!(edit.action, Action::Ack { .. });
        self.apply_goal_action(&project, &view, &mut next, edit.action)
            .await?;
        if activity {
            // The activity switch has one durable owner (project_scan). Only
            // the volatile grant changes here. A second disk write after
            // releasing saved waits could report failure after a real resume.
            let local = guard.as_mut().ok_or(Error::Unavailable)?;
            local.book = next;
            service.wake.notify_one();
            return Ok(self
                .goal_view(&local.book, &self.goal_project(id)?)
                .await?
                .json());
        }
        let current = self.goal_project(id)?;
        if scope(&current) != scope(&project) {
            return Err(Error::Conflict);
        }
        let output = self.goal_view(&next, &current).await?.json();
        service.commit(guard, next, notify).await?;
        Ok(output)
    }
}
