use super::*;
use bamboo_domain::ProjectStatus;

#[derive(Serialize)]
pub(super) struct ProjectView {
    pub project_id: ProjectId,
    pub revision: String,
    pub activity: ProjectActivity,
    pub monitoring: monitoring::View,
    pub dispatch_enabled: bool,
    pub goal: Option<Goal>,
    pub reports: Vec<Report>,
}

impl ProjectView {
    pub fn json(&self) -> Value {
        json!(self)
    }
}

impl TicketApplication {
    pub(super) async fn goal_view(
        &self,
        book: &Portfolio,
        project: &ProjectManifest,
    ) -> Result<ProjectView, Error> {
        let base = self
            .project_activity(&project.id)
            .await
            .map_err(|_| Error::Unavailable)?;
        let current = self.goal_project(&project.id)?;
        if current.revision != project.revision || scope(&current) != scope(project) {
            return Err(Error::Conflict);
        }
        let now = Utc::now();
        let mut goal = book.entry(project).map(|e| e.snapshot(now));
        // A Review suspends the timer. A later reopen, a new board item or
        // a different manager must invalidate old confirmation dialogs.
        if let (Some(entry), Some(goal)) = (book.entry(project), goal.as_mut()) {
            if goal.status == Status::Review && !self.current_review(project, entry).await {
                goal.hold(Status::Blocked, Some(Reason::Stale));
                goal.blocker = Some(entry.say(
                    "验收证据已变化，请恢复跟进并重新核对。",
                    "Acceptance evidence changed. Resume to check it again.",
                ));
            }
        }
        let activity = book.activity(project, base, now);
        let monitoring = monitoring::View::new(book.entry(project), now);
        let dispatch_enabled = self.require_managed_work_enabled().await.is_ok();
        let key = scope(project);
        let reports: Vec<_> = book
            .reports
            .iter()
            .filter(|(s, r)| *s == key && r.project_id == project.id)
            .map(|(_, r)| r.clone())
            .collect();
        let revision = digest((
            self.project_goals.instance,
            key,
            project.revision,
            book.entry(project).map(|e| (e.revision, e.policy_revision)),
            activity,
            &monitoring,
            dispatch_enabled,
            &goal,
            &reports,
        ));
        Ok(ProjectView {
            project_id: project.id.clone(),
            revision,
            activity,
            monitoring,
            dispatch_enabled,
            goal,
            reports,
        })
    }

    pub(crate) async fn project_goal(&self, id: &ProjectId) -> Result<Value, Error> {
        let guard = self.project_goals.access().await?;
        let book = &guard.as_ref().ok_or(Error::Unavailable)?.book;
        Ok(self.goal_view(book, &self.goal_project(id)?).await?.json())
    }

    pub(super) fn visible_reports<'a>(
        &self,
        book: &'a Portfolio,
    ) -> Result<Vec<&'a Report>, Error> {
        if book.reports.is_empty() {
            return Ok(vec![]);
        }
        let host = self.project_work_host().map_err(|_| Error::Unavailable)?;
        let keys: BTreeMap<_, _> = host
            .creator
            .projects
            .list()
            .map_err(|_| Error::Unavailable)?
            .into_iter()
            .filter(|p| p.status == ProjectStatus::Active)
            .map(|p| (p.id.clone(), scope(&p)))
            .collect();
        Ok(book
            .reports
            .iter()
            .filter(|(s, r)| keys.get(&r.project_id) == Some(s))
            .map(|(_, r)| r)
            .collect())
    }

    pub(crate) async fn project_reports(
        &self,
        status_only: bool,
        edit: Option<ReportEdit>,
    ) -> Result<Value, Error> {
        let service = &self.project_goals;
        let guard = service.access().await?;
        let book = &guard.as_ref().ok_or(Error::Unavailable)?.book;
        let reports = self.visible_reports(book)?;
        if status_only {
            return Ok(json!({"unread":reports.iter().filter(|r| !r.read).count()}));
        }
        let revision = digest((service.instance, &reports));
        let Some(ReportEdit::Ack {
            expected_revision,
            ids,
        }) = edit
        else {
            return Ok(json!({"revision":revision,"reports":reports}));
        };
        if revision != expected_revision {
            return Err(Error::Conflict);
        }
        let mut next = book.clone();
        next.ack(&ids, &reports)?;
        let visible = self.visible_reports(&next)?;
        let result = json!({"revision":digest((service.instance,&visible)),"reports":visible});
        service.commit(guard, next, false).await?;
        Ok(result)
    }
}
