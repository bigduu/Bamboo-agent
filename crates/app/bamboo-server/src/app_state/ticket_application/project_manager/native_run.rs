//! Owner-initiated native dispatch. Project selection is read-only. Only an
//! explicit second request can start, through the normal fenced admission.
use super::*;
use crate::handlers::agent::tickets::{user, TicketHttpError};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    project_id: ProjectId,
    scope_id: String,
    work_id: String,
    record_revision: u64,
    authority_epoch: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum CodingConsent {
    AllowHostCommands,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::app_state::ticket_application) struct Selection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    coding: Option<CodingConsent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    correction: Option<PullRequestCorrection>,
    project_revision: u64,
    section_id: Option<String>,
    worktree: String,
    head: String,
    branch: String,
    operation_id: uuid::Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    target: Target,
    start: Option<Selection>,
}

pub(in crate::app_state::ticket_application) enum Initiator<'a> {
    Manager(&'a SessionCallerReference, u64),
    Goal(
        &'a SessionCallerReference,
        u64,
        &'a goal_dispatch::Selection<'a>,
    ),
    Owner(&'a Target, &'a Selection),
}

impl Initiator<'_> {
    pub(in crate::app_state::ticket_application) fn correction(
        &self,
    ) -> Option<&PullRequestCorrection> {
        match self {
            Self::Owner(_, selection) => selection.correction.as_ref(),
            _ => None,
        }
    }

    pub(in crate::app_state::ticket_application) fn owner_coding_operation(
        &self,
    ) -> Option<uuid::Uuid> {
        match self {
            Self::Owner(_, selection) if selection.coding.is_some() => Some(selection.operation_id),
            _ => None,
        }
    }

    fn validate_now(&self) -> Result<()> {
        if let Self::Goal(_, _, selected) = self {
            if !selected.fence.valid() {
                return Err(Error::RevisionConflict);
            }
        }
        Ok(())
    }

    pub(in crate::app_state::ticket_application) fn validate_commit(
        &self,
        app: &TicketApplication,
    ) -> Result<()> {
        if let Self::Goal(_, _, selected) = self {
            selected.fence.validate_commit(app)?;
        }
        Ok(())
    }

    /// Automatic starts and owner coding grants pin the Project until commit.
    /// Use it for the synchronous Ticket transaction, never across enqueue.
    pub(in crate::app_state::ticket_application) fn retain_for_start(
        &self,
        app: &TicketApplication,
        project: &ProjectManifest,
    ) -> Result<Option<bamboo_projects::ProjectManagerAdmissionLease>> {
        if !matches!(self, Self::Goal(..)) && self.owner_coding_operation().is_none() {
            return Ok(None);
        }
        let lease = retain_project(app, project)?;
        self.validate_commit(app)?;
        Ok(Some(lease))
    }

    pub(in crate::app_state::ticket_application) async fn verify(
        &self,
        app: &TicketApplication,
        project: &ProjectManifest,
    ) -> Result<()> {
        let current = match self {
            Self::Manager(caller, _) => app.verify_project_manager(caller).await?,
            Self::Goal(caller, _, selected) => {
                selected.fence.verify(app, project).await?;
                app.verify_project_manager(caller).await?
            }
            Self::Owner(..) => {
                active_project(&app.project_work_host()?.creator.projects, &project.id)?
            }
        };
        if current.id != project.id || current.revision != project.revision {
            return Err(Error::RevisionConflict);
        }
        Ok(())
    }
    pub(super) fn validate_workspace(&self, workspace: &ExecutionWorkspace) -> Result<()> {
        self.validate_now()?;
        if let Self::Goal(_, _, selected) = self {
            if &selected.workspace != workspace {
                return Err(Error::RevisionConflict);
            }
        }
        if let Self::Owner(_, selection) = self {
            if selection.worktree != workspace.worktree
                || selection.head != workspace.base_commit
                || selection.branch != workspace.branch
            {
                return Err(Error::RevisionConflict);
            }
        }
        Ok(())
    }
    pub(super) fn validate_ticket(
        &self,
        board: &Snapshot,
        ticket: &Ticket,
        key: &str,
    ) -> Result<()> {
        let replay = bamboo_orchestration::dispatch::published(board, key, &ticket.id)?.is_some();
        match self {
            Self::Owner(target, selection) => {
                target.validate(board, ticket, replay)?;
                if !replay && selection.coding.is_some() && !ticket.supports_owner_coding() {
                    return Err(Error::ScopeDenied("Coding requires a reviewable Ticket with Read and without bounded output requirements".into()));
                }
                Ok(())
            }
            Self::Goal(_, revision, selection) => {
                if replay || *revision != ticket.record_revision {
                    return Err(Error::RevisionConflict);
                }
                selection.validate(board, ticket)?;
                ensure_startable(board, ticket)
            }
            Self::Manager(_, revision) if !replay => {
                if *revision != ticket.record_revision {
                    return Err(Error::RevisionConflict);
                }
                ensure_startable(board, ticket)
            }
            Self::Manager(..) => Ok(()),
        }
    }
}

impl Target {
    fn validate(&self, board: &Snapshot, ticket: &Ticket, replay: bool) -> Result<()> {
        require_project_work(board, &self.work_id, &self.project_id)?;
        if board.binding.scope_id != self.scope_id
            || board.authority_epoch != self.authority_epoch
            || ticket.id != self.work_id
            || (!replay && ticket.record_revision != self.record_revision)
        {
            return Err(Error::RevisionConflict);
        }
        if !replay {
            ensure_startable(board, ticket)?;
        }
        Ok(())
    }
}

pub(in crate::app_state::ticket_application) fn retain_project(
    app: &TicketApplication,
    project: &ProjectManifest,
) -> Result<bamboo_projects::ProjectManagerAdmissionLease> {
    let lease = app
        .project_work_host()?
        .creator
        .projects
        .retain_for_manager_admission(&project.id)
        .map_err(|_| Error::RevisionConflict)?;
    let current = &lease.manifest;
    if current.revision != project.revision
        || current.status != bamboo_domain::ProjectStatus::Active
        || current.project_manager != project.project_manager
        || current.project_path != project.project_path
        || current.created_at != project.created_at
    {
        return Err(Error::RevisionConflict);
    }
    Ok(lease)
}

// All callers already passed the live feature gates. Use the same card policy
// as inspection before any context write and again on the prepared snapshot.
pub(super) fn ensure_startable(board: &Snapshot, ticket: &Ticket) -> Result<()> {
    use bamboo_orchestration::dispatch::{eligible, Route};
    if !board
        .project
        .links
        .get(&ticket.id)
        .is_some_and(|project| eligible(board, project, ticket, Route::Project))
    {
        let policy = bamboo_orchestration::ticket_actions::Context {
            board,
            ticket,
            manager: false,
            mutation: true,
            dispatch: true,
        };
        let reason = policy
            .decision(bamboo_orchestration::ticket_actions::Action::Start)
            .blocker
            .unwrap_or("scope_changed");
        return Err(Error::ResourceBlocked(format!("Ticket cannot start: {reason}. Inspect capabilities.dispatch_blocker and refresh the Ticket.")));
    }
    Ok(())
}

pub(crate) async fn run(
    state: web::Data<crate::app_state::AppState>,
    req: HttpRequest,
    request: web::Json<Request>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    user(&state, &req).await?;
    state.tickets.require_managed_work_enabled().await?;
    let Request { target, start } = request.into_inner();
    let project = active_project(&state.project_store, &target.project_id)?;
    if let Some(selection) = start {
        if let Some(change) = &selection.correction {
            if selection.coding.is_none() {
                return Err(Error::denied("PR correction requires explicit coding consent").into());
            }
            correction::plan(change, &selection.head)?;
        }
        if selection.project_revision != project.revision || selection.operation_id.is_nil() {
            return Err(Error::RevisionConflict.into());
        }
        let key = SessionMessageId::stable("owner-native-start-v1", &json!([target, selection]))
            .to_string();
        let committed = state
            .tickets
            .start_scoped_project_work(
                Initiator::Owner(&target, &selection),
                project,
                ProjectWorkStart {
                    work_id: &target.work_id,
                    section_id: selection.section_id.as_deref(),
                    requested_worktree: Some(&selection.worktree),
                    key,
                    scan: None,
                },
            )
            .await?;
        return Ok(HttpResponse::Ok().json(json!({
            "operation_id":selection.operation_id, "work_id":target.work_id,
            "assignment_id":committed["receipt"]["ids"]["assignment"],
            "status":committed["status"], "errors":committed["errors"]
        })));
    }
    let (service, _) = state.tickets.authority(coordinator()).await?;
    let (_, board) = service.published()?;
    let ticket = board
        .tickets
        .get(&target.work_id)
        .ok_or(Error::RevisionConflict)?;
    target.validate(&board, ticket, false)?;
    let coding_available = ticket.supports_owner_coding();
    let projects = state.project_store.clone();
    let options = tokio::task::spawn_blocking(move || {
        let choices = dispatch_worktrees(&projects, &project, None).map_err(Error::unavailable)?;
        let worktrees: Vec<_> = choices
            .worktrees
            .into_iter()
            .filter_map(|tree| {
                let (_, workspace) = execution_workspace(&project, tree)?;
                Some(json!({
                    "worktree": workspace.worktree, "head": workspace.base_commit,
                    "branch": workspace.branch
                }))
            })
            .take(64)
            .collect();
        let sections: Vec<_> = project
            .sidebar
            .iter()
            .flat_map(|sidebar| &sidebar.sections)
            .map(|section| json!({"id": section.id, "name": section.name}))
            .collect();
        Ok::<_, Error>(json!({
            "target": target, "project_revision": project.revision,
            "sections": sections, "worktrees": worktrees,
            "coding_available":coding_available
        }))
    })
    .await
    .map_err(Error::unavailable)??;
    Ok(HttpResponse::Ok().json(options))
}
