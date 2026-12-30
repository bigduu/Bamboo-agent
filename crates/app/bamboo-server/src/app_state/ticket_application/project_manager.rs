use super::project_scan::{Permit, ScanStart, Selection};
use super::*;
use crate::handlers::agent::worktrees::{dispatch_worktrees, Worktree};

use actix_web::{web, HttpRequest, HttpResponse};
use bamboo_domain::{
    ProjectId, ProjectManagerBinding, ProjectManifest, ProjectStatus, Session,
    SessionCallerReference, SessionKind, SessionMessageId, WorkspaceBinding,
};
use bamboo_engine::session_app::session_create::{
    build_new_session, CreateSessionConfig, CreateSessionInput,
};
use bamboo_projects::ProjectStore;
use serde::{Deserialize, Serialize};

mod actions;
mod conditions;
mod followups;
pub(super) mod goal_dispatch;
mod links;
pub(crate) mod native_run;
mod prepare;
mod sessions;
mod worker_events;

const MANAGER_PROMPT: &str = "You are this Project's Project Manager. Do the work yourself with your own tools when possible. A Worker is the executor. A Ticket is the tracked deliverable on this Project's board. Use project_manager_work to list Tickets and Sections or inspect a Ticket by work_id. Inspect shows the current Assignment and earlier attempts. Use list_sessions to find Project chats and read_session for saved dialogue, even with an empty board. When ticket_link is present, inspect ticket_link.ticket_id as work_id. If tracked_work has no link, report that the binding is unverified and skip direct follow-up. Use create_session with the first instruction to start an independent Worker without a Ticket. Reuse independent Workers with followup_sessions. Send independent instructions together and check each receipt separately. When instructed to dispatch a Ticket, choose the requested Section or an existing Section that fits. Use list_worktrees to find isolated Git checkouts and pass the selected path and expected_record_revision from the selected Ticket to start. Refresh a stale selection before reconsidering it. Report the committed dispatch and let the Worker execute. SubAgent is an auxiliary option for parallel or context-heavy tasks, tracked follow-up with role=ticket-creator, or bounded read-only investigation. Never delegate just to avoid doing the work. Correct the field a rejection names before retrying. A submission awaits user acceptance.";

pub async fn open(
    state: web::Data<super::super::AppState>,
    request: HttpRequest,
    project_id: web::Path<ProjectId>,
) -> std::result::Result<HttpResponse, crate::handlers::agent::tickets::TicketHttpError> {
    crate::handlers::agent::tickets::user(&state, &request).await?;
    let project_id = project_id.into_inner();
    let session = ensure_manager(
        &state.project_store,
        &state.persistence,
        &state.config,
        &state.account_sink,
        &project_id,
    )
    .await?;
    Ok(HttpResponse::Ok().json(
        json!({"session_id": session.id, "project_id": project_id, "created_at": session.created_at}),
    ))
}

pub(in crate::app_state) async fn ensure_manager(
    projects: &bamboo_projects::ProjectStore,
    persistence: &bamboo_storage::LockedSessionStore,
    config: &RwLock<Config>,
    account: &bamboo_engine::events::AccountEventSink,
    project_id: &ProjectId,
) -> Result<Session> {
    let storage = persistence.storage();
    for _ in 0..3 {
        let mut project = active_project(projects, project_id)?;
        if let Some(binding) = project.project_manager.clone() {
            let id = binding.session_id.to_string();
            let _guard = persistence.acquire_lock(&id).await;
            project = active_project(projects, project_id)?;
            if project.project_manager.as_ref() != Some(&binding) {
                continue;
            }
            if let Some(session) = storage.load_root_authority(&id).await? {
                if manager_matches(&project, &session) {
                    return Ok(session);
                }
                return Err(Error::ScopeDenied(
                    "Project Manager lifetime changed".into(),
                ));
            }
            // An absent canonical Root may be an interrupted reservation or a
            // deleted lifetime. In either case the old ID is never restored.
        }

        let binding = ProjectManagerBinding {
            session_id: uuid::Uuid::new_v4(),
            created_at: chrono::Utc::now(),
        };
        let id = binding.session_id.to_string();
        // Concurrent openers must wait for publication before observing this
        // binding's Session as missing and trying another reservation.
        let _guard = persistence.acquire_lock(&id).await;
        let revision = match projects.update(project_id, project.revision, |manifest| {
            manifest.project_manager = Some(binding.clone());
            Ok(())
        }) {
            Ok(updated) => updated.revision,
            Err(bamboo_projects::ProjectStoreError::Conflict { .. }) => continue,
            Err(error) => return Err(Error::AuthorityUnavailable(error.to_string())),
        };

        let config = config.read().await;
        let mut session = build_new_session(
            &CreateSessionInput {
                id: id.clone(),
                project_id: Some(project_id.clone()),
                category: None,
                title: Some("Project Manager".into()),
                title_generated: Some(true),
                system_prompt: Some(MANAGER_PROMPT.into()),
                model: None,
                model_ref: config
                    .defaults
                    .as_ref()
                    .map(|defaults| defaults.chat.clone()),
                reasoning_effort: None,
                gold_config_json: None,
                workspace_path: project.project_path.clone(),
                permission_mode: None,
            },
            &CreateSessionConfig {
                default_model: config.get_model(),
                default_reasoning_effort: config.get_reasoning_effort(),
                global_default_prompt: String::new(),
                builtin_fallback_prompt: MANAGER_PROMPT,
            },
        );
        session.metadata.insert(
            bamboo_domain::session::tool_authority::PROJECT_MANAGER_SESSION_HINT.into(),
            id,
        );
        session.created_at = binding.created_at;
        session.updated_at = binding.created_at;
        drop(config);
        storage.save_session(&session).await?;
        account.record(
            None,
            &bamboo_agent_core::AgentEvent::ProjectUpdated {
                project_id: project_id.to_string(),
                revision,
            },
        );
        return Ok(session);
    }
    Err(Error::RevisionConflict)
}

pub(super) fn active_project(
    store: &bamboo_projects::ProjectStore,
    id: &ProjectId,
) -> Result<ProjectManifest> {
    let project = store
        .get(id)
        .map_err(|error| Error::ScopeDenied(error.to_string()))?;
    if project.status != ProjectStatus::Active {
        return Err(Error::ScopeDenied("Project is archived".into()));
    }
    Ok(project)
}

pub(crate) fn manager_matches(project: &ProjectManifest, session: &Session) -> bool {
    project.project_manager.as_ref().is_some_and(|binding| {
        session.kind == SessionKind::Root
            && session.authority_identity.is_ordinary()
            && session.id == binding.session_id.to_string()
            && session.created_at == binding.created_at
            && session.project_id_meta().as_deref() == Some(project.id.as_str())
    })
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ManagerRequest {
    Goal {},
    ProposeGoal {
        objective: String,
        acceptance: String,
        #[serde(default)]
        ticket_ids: Vec<String>,
        operation_id: uuid::Uuid,
    },
    List {
        cursor: Option<ReadCursor>,
        fixed_commit: Option<String>,
    },
    Inspect {
        work_id: String,
        request_id: Option<String>,
        before_generation: Option<u64>,
    },
    ListWorktrees {
        offset: Option<usize>,
        limit: Option<usize>,
    },
    Manage(actions::Maintenance),
    Replan {
        work_id: String,
        expected_record_revision: u64,
        add_dependencies: Vec<String>,
        reason: String,
    },
    ListSessions {
        query: Option<String>,
        session_cursor: Option<ManagerSessionCursor>,
        limit: Option<usize>,
    },
    InspectSessions {
        session_ids: Vec<String>,
    },
    ReadSession {
        session_id: String,
        offset: Option<usize>,
        limit: Option<usize>,
    },
    FollowupSessions {
        instructions: Vec<Value>,
    },
    CreateSession {
        operation_id: uuid::Uuid,
        title: Option<String>,
        message: String,
    },
    Start(ManagerDispatch),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManagerDispatch {
    work_id: String,
    section_id: Option<String>,
    worktree: Option<String>,
    operation_id: uuid::Uuid,
    // A legacy scan notice already carries the exact revision in its Host permit.
    expected_record_revision: Option<u64>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManagerSessionCursor {
    updated_at: chrono::DateTime<chrono::Utc>,
    session_id: String,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum SupervisorProjectRequest {
    ProjectReports {},
    Goal {
        project_id: ProjectId,
    },
    ProposeGoal {
        project_id: ProjectId,
        objective: String,
        acceptance: String,
        #[serde(default)]
        ticket_ids: Vec<String>,
        operation_id: uuid::Uuid,
    },
    AllocateWorktree {
        project_id: ProjectId,
        work_id: String,
        repo: String,
        expected_record_revision: u64,
    },
    PrepareWorktree {
        project_id: ProjectId,
        work_id: String,
        repo: String,
        worktree: String,
    },
    Projects {
        query: Option<String>,
        offset: Option<usize>,
    },
    Inspect {
        project_id: ProjectId,
        work_id: Option<String>,
        request_id: Option<String>,
        before_generation: Option<u64>,
        cursor: Option<ReadCursor>,
        fixed_commit: Option<String>,
    },
    Send {
        project_id: ProjectId,
        message: String,
        operation_id: uuid::Uuid,
    },
}

fn project_board_request(
    project_id: ProjectId,
    cursor: Option<ReadCursor>,
    fixed_commit: Option<String>,
) -> ProjectBoardRequest {
    ProjectBoardRequest {
        project_id,
        include_cancelled: false,
        include_archived: false,
        sprint_filter: None,
        overdue_as_of: None,
        order: None,
        priority: None,
        limit: 24,
        cursor,
        fixed_commit,
    }
}

pub(super) fn operation_key(
    kind: &str,
    caller: &SessionCallerReference,
    project_id: &ProjectId,
    id: uuid::Uuid,
) -> Result<String> {
    if id.is_nil() {
        return Err(Error::InvalidTransition(
            "operation_id must be a non-nil UUID".into(),
        ));
    }
    Ok(SessionMessageId::stable(
        kind,
        &json!([caller.session_id, caller.created_at, project_id, id]),
    )
    .to_string())
}

pub(super) fn coordinator() -> Principal {
    Principal::Supervisor {
        session_id: DEFAULT_SUPERVISOR_SESSION_ID.into(),
    }
}

fn require_project_work(snapshot: &Snapshot, work_id: &str, project: &ProjectId) -> Result<()> {
    match snapshot.project.links.get(work_id) {
        Some(id) if id == project => Ok(()),
        None if snapshot.tickets.contains_key(work_id) => Err(Error::ScopeDenied(
            "Ticket is not associated with a Project. Ask the Supervisor to prepare its worktree first.".into(),
        )),
        _ => Err(Error::ScopeDenied("Ticket is outside this Project".into())),
    }
}

impl TicketApplication {
    pub(crate) async fn supervisor_project_manager(
        &self,
        caller: &SessionCallerReference,
        request: SupervisorProjectRequest,
    ) -> Result<Value> {
        let host = self.project_work_host()?;
        let current = host
            .creator
            .check_original_caller(caller)
            .await
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        let supervisor = bamboo_domain::SupervisorReference {
            session_id: current.id.clone(),
            incarnation_id: current
                .supervisor_incarnation_id()
                .ok_or_else(|| Error::ScopeDenied("Verified Supervisor required".into()))?,
        };
        let work_scope = || {
            self.authority(Principal::Supervisor {
                session_id: supervisor.session_id.clone(),
            })
        };
        match request {
            SupervisorProjectRequest::ProjectReports {} => {
                self.reports_for_supervisor(caller).await
            }
            SupervisorProjectRequest::Goal { project_id } => {
                self.goal_for_tool(caller, &project_id, None).await
            }
            SupervisorProjectRequest::ProposeGoal {
                project_id,
                objective,
                acceptance,
                ticket_ids,
                operation_id,
            } => {
                self.goal_for_tool(
                    caller,
                    &project_id,
                    Some((
                        operation_id,
                        project_goals::Objective {
                            objective,
                            acceptance,
                            ticket_ids,
                        },
                    )),
                )
                .await
            }
            SupervisorProjectRequest::AllocateWorktree {
                project_id,
                work_id,
                repo,
                expected_record_revision,
            } => {
                work_scope().await?;
                self.prepare_worktree(
                    caller,
                    project_id,
                    work_id,
                    repo,
                    prepare::Checkout::Allocate(expected_record_revision),
                )
                .await
            }
            SupervisorProjectRequest::PrepareWorktree {
                project_id,
                work_id,
                repo,
                worktree,
            } => {
                work_scope().await?;
                self.prepare_worktree(
                    caller,
                    project_id,
                    work_id,
                    repo,
                    prepare::Checkout::Existing(worktree),
                )
                .await
            }
            SupervisorProjectRequest::Projects { query, offset } => {
                if self.service.get().is_some() {
                    work_scope().await?;
                } else {
                    // Personal Bot can identify a Project for a proposal on
                    // a fresh Host, without opening or granting Ticket scope.
                    self.verify_personal_bot(&current)
                        .await
                        .map_err(|_| Error::ScopeDenied("Current Personal Bot required".into()))?;
                }
                let projects = host
                    .creator
                    .projects
                    .list()
                    .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
                let query = query.as_deref().map(|value| value.trim().to_lowercase());
                let offset = offset.unwrap_or(0);
                let mut matching = projects
                    .iter()
                    .filter(|project| project.status == ProjectStatus::Active)
                    .filter(|project| {
                        query.as_ref().is_none_or(|term| {
                            project.name.to_lowercase().contains(term)
                                || project.id.as_str().to_lowercase().contains(term)
                        })
                    })
                    .skip(offset);
                let page = matching
                    .by_ref()
                    .take(32)
                    .map(|project| json!({"id":project.id,"name":project.name}))
                    .collect::<Vec<_>>();
                let next_offset = matching.next().and_then(|_| offset.checked_add(page.len()));
                Ok(json!({"projects":page,"next_offset":next_offset}))
            }
            SupervisorProjectRequest::Inspect {
                project_id,
                work_id,
                request_id,
                before_generation,
                cursor,
                fixed_commit,
            } => {
                let (service, authority) = work_scope().await?;
                let project = active_project(&host.creator.projects, &project_id)?;
                if let Some(id) = work_id {
                    if cursor.is_some() || fixed_commit.is_some() {
                        return Err(Error::InvalidTransition(
                            "Ticket inspection cannot use a board cursor or fixed_commit".into(),
                        ));
                    }
                    return self
                        .inspect_project_ticket(
                            caller,
                            &project,
                            &service,
                            &id,
                            (before_generation, request_id.as_deref()),
                            Some(&supervisor),
                        )
                        .await;
                }
                if before_generation.is_some() || request_id.is_some() {
                    return Err(Error::InvalidTransition(
                        "before_generation or request_id requires work_id".into(),
                    ));
                }
                let board = service.project_board(
                    &authority,
                    &project_board_request(project_id, cursor, fixed_commit),
                )?;
                Ok(
                    json!({"name":project.name,"manager":project.project_manager.map(|binding| binding.session_id),"board":board}),
                )
            }
            SupervisorProjectRequest::Send {
                project_id,
                message,
                operation_id,
            } => {
                work_scope().await?;
                let key = operation_key(
                    "supervisor-project-manager-v1",
                    caller,
                    &project_id,
                    operation_id,
                )?;
                let manager = ensure_manager(
                    &host.creator.projects,
                    &host.persistence,
                    &self.config,
                    &host.creator.account,
                    &project_id,
                )
                .await?;
                let target = bamboo_domain::SupervisorCurrentUserTarget::capture(&manager)
                    .map_err(|error| Error::ScopeDenied(error.to_string()))?;
                let receipt = host
                    .creator
                    .messenger
                    .supervisor_followup_with_material_notifications(
                        caller,
                        &supervisor,
                        &target,
                        &key,
                        &message,
                        true,
                    )
                    .await
                    .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
                Ok(json!({
                    "project_id":project_id, "manager_session_id":manager.id,
                    "message_id":receipt.delivery.id, "inbox_sequence":receipt.delivery.generation,
                }))
            }
        }
    }

    pub(super) async fn resolve_project_caller(
        &self,
        caller: &SessionCallerReference,
    ) -> Result<(ProjectManifest, Session)> {
        let host = self.managed_work_host.get().ok_or_else(|| {
            Error::AuthorityUnavailable("Project Work Host is unavailable".into())
        })?;
        let current = host
            .creator
            .check_original_caller(caller)
            .await
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        let project_id = current
            .project_id_meta()
            .ok_or_else(|| Error::ScopeDenied("Session has no Project".into()))?;
        let project_id =
            ProjectId::parse(&project_id).map_err(|error| Error::ScopeDenied(error.to_string()))?;
        let project = active_project(&host.creator.projects, &project_id)?;
        Ok((project, current))
    }

    async fn verify_project_manager(
        &self,
        caller: &SessionCallerReference,
    ) -> Result<ProjectManifest> {
        let (project, current) = self.resolve_project_caller(caller).await?;
        if !manager_matches(&project, &current) {
            return Err(Error::ScopeDenied(
                "This Project's verified Project Manager is required".into(),
            ));
        }
        Ok(project)
    }

    pub(crate) async fn project_manager_work(
        &self,
        caller: &SessionCallerReference,
        request: ManagerRequest,
    ) -> Result<Value> {
        let project = self.verify_project_manager(caller).await?;
        match request {
            ManagerRequest::Goal {} => self.goal_for_tool(caller, &project.id, None).await,
            ManagerRequest::ProposeGoal {
                objective,
                acceptance,
                ticket_ids,
                operation_id,
            } => {
                self.goal_for_tool(
                    caller,
                    &project.id,
                    Some((
                        operation_id,
                        project_goals::Objective {
                            objective,
                            acceptance,
                            ticket_ids,
                        },
                    )),
                )
                .await
            }
            ManagerRequest::List {
                cursor,
                fixed_commit,
            } => {
                let (service, authority) = self.authority(coordinator()).await?;
                let board = service.project_board(
                    &authority,
                    &project_board_request(project.id.clone(), cursor, fixed_commit),
                )?;
                Ok(json!({
                    "board": board,
                    "sections": project.sidebar.as_ref().map(|sidebar| &sidebar.sections),
                    "workspace_roots": project.workspace_roots().collect::<Vec<_>>(),
                }))
            }
            ManagerRequest::Inspect {
                work_id,
                request_id,
                before_generation,
            } => {
                let (service, _) = self.authority(coordinator()).await?;
                self.inspect_project_ticket(
                    caller,
                    &project,
                    &service,
                    &work_id,
                    (before_generation, request_id.as_deref()),
                    None,
                )
                .await
            }
            ManagerRequest::ListWorktrees { offset, limit } => {
                let projects = Arc::clone(&self.project_work_host()?.creator.projects);
                tokio::task::spawn_blocking(move || {
                    let candidates = dispatch_worktrees(&projects, &project, None)
                        .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
                    let offset = offset.unwrap_or_default();
                    let limit = limit.unwrap_or(20).clamp(1, 20);
                    let next_offset = offset.saturating_add(limit);
                    let total = candidates.worktrees.len();
                    let worktrees = candidates
                        .worktrees
                        .into_iter()
                        .skip(offset)
                        .take(limit)
                        .map(|tree| {
                            json!({
                                "path": tree.path,
                                "branch": tree.branch,
                                "dirty": tree.dirty,
                                "locked": tree.locked,
                            })
                        })
                        .collect::<Vec<_>>();
                    Ok(json!({
                        "worktrees": worktrees,
                        "next_offset": (next_offset < total).then_some(next_offset),
                        "inventory_incomplete": candidates.incomplete,
                    }))
                })
                .await
                .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?
            }
            ManagerRequest::Manage(request) => self.manage_ticket(caller, &project, request).await,
            ManagerRequest::Replan {
                work_id,
                expected_record_revision,
                add_dependencies,
                reason,
            } => {
                // A Manager may add Project prerequisites. Only the board owner
                // may remove a constraint. Tool changes use a separate scoped operation.
                if reason.trim().is_empty()
                    || reason.len() > 512
                    || !(1..=16).contains(&add_dependencies.len())
                {
                    return Err(Error::InvalidTransition(
                        "Provide a reason and 1 to 16 prerequisites".into(),
                    ));
                }
                let (service, _) = self.authority(coordinator()).await?;
                let (_, snapshot) = service.published()?;
                require_project_work(&snapshot, &work_id, &project.id)?;
                let ticket = snapshot
                    .tickets
                    .get(&work_id)
                    .ok_or(Error::RevisionConflict)?;
                if ticket.record_revision != expected_record_revision
                    || ticket.kind != TicketKind::Work
                    || ticket.archived
                    || ticket.paused
                    || ticket.active_assignment.is_some()
                    || !matches!(ticket.state, WorkState::Draft | WorkState::Ready)
                {
                    return Err(Error::RevisionConflict);
                }
                let mut depends_on = ticket.depends_on.clone();
                for id in &add_dependencies {
                    require_project_work(&snapshot, id, &project.id)?;
                    if id == &work_id
                        || !depends_on.insert(id.clone())
                        || !snapshot.tickets.get(id).is_some_and(|t| {
                            !t.archived
                                && t.kind == TicketKind::Work
                                && t.state != WorkState::Cancelled
                        })
                    {
                        return Err(Error::InvalidTransition(
                            "Invalid or duplicate Project dependency".into(),
                        ));
                    }
                }
                if self.verify_project_manager(caller).await?.revision != project.revision {
                    return Err(Error::RevisionConflict);
                }
                let command = Command {
                    operation_id: SessionMessageId::stable(
                        "project-manager-replan-v1",
                        &json!([
                            caller.session_id,
                            caller.created_at,
                            work_id,
                            expected_record_revision,
                            add_dependencies,
                            reason
                        ]),
                    )
                    .to_string(),
                    binding: snapshot.binding.clone(),
                    expected_seq: snapshot.seq,
                    expected_epoch: snapshot.authority_epoch,
                    operations: vec![Operation::SetDependencies {
                        work_id: work_id.clone(),
                        depends_on,
                    }],
                    source: None,
                };
                let receipt = self.update(coordinator(), &command).await?;
                self.project_scan_wake.notify_one();
                Ok(
                    json!({"work_id":work_id,"reason":reason,"added":add_dependencies,"revision":expected_record_revision+1,"committed_seq":receipt.committed_seq}),
                )
            }
            ManagerRequest::ListSessions {
                query,
                session_cursor,
                limit,
            } => {
                self.list_project_manager_sessions(
                    caller,
                    &project.id,
                    query,
                    session_cursor,
                    limit,
                )
                .await
            }
            ManagerRequest::InspectSessions { session_ids } => {
                self.inspect_project_sessions(caller, &project, session_ids)
                    .await
            }
            ManagerRequest::ReadSession {
                session_id,
                offset,
                limit,
            } => {
                self.read_project_manager_session(caller, &session_id, offset, limit)
                    .await
            }
            ManagerRequest::FollowupSessions { instructions } => {
                let result = self
                    .followup_project_workers(caller, &project, instructions)
                    .await?;
                if result["success"] == true {
                    let _ = self.worker_events.send(caller.session_id.clone());
                }
                Ok(result)
            }
            ManagerRequest::CreateSession {
                operation_id,
                title,
                message,
            } => {
                let project_path = project.project_path.ok_or_else(|| {
                    Error::ResourceBlocked(
                        "Set this Project's working directory before starting a Session".into(),
                    )
                })?;
                let result = self
                    .project_work_host()?
                    .creator
                    .create_project_manager_session(
                        caller.clone(),
                        project.id,
                        project_path,
                        operation_id,
                        title,
                        message,
                    )
                    .await
                    .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
                let mut receipt: Value = serde_json::from_str(&result.result)
                    .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
                if receipt["admitted"] == true && receipt["replayed"] == false {
                    let _ = self.worker_events.send(caller.session_id.clone());
                }
                receipt["action"] = json!("create_session");
                receipt["success"] = json!(result.success);
                Ok(receipt)
            }
            ManagerRequest::Start(request) => {
                self.authority(coordinator()).await?;
                self.start_project_work(caller, project, request).await
            }
        }
    }
}

pub(super) fn selected_workspace(
    projects: &ProjectStore,
    project: &ProjectManifest,
    requested: Option<&str>,
) -> Result<(WorkspaceBinding, ExecutionWorkspace)> {
    let candidates = dispatch_worktrees(projects, project, requested)
        .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
    let count = candidates.worktrees.len();
    let mut worktrees = candidates.worktrees.into_iter();
    if let Some(tree) = worktrees.next() {
        if requested.is_some() || (!candidates.incomplete && worktrees.next().is_none()) {
            return execution_workspace(project, tree)
                .ok_or_else(|| Error::ResourceBlocked("Worktree identity is unavailable".into()));
        }
    }
    let reason = if requested.is_some() {
        "The requested path is not an available isolated Git worktree in this Project."
    } else if candidates.incomplete {
        "Project worktree discovery was incomplete."
    } else if count == 0 {
        "This Project has no available isolated Git worktree."
    } else {
        "This Project has more than one eligible worktree."
    };
    Err(Error::ResourceBlocked(format!(
        "{reason} Call project_manager_work with action list_worktrees and pass an exact path in worktree."
    )))
}

pub(super) fn execution_workspace(
    project: &ProjectManifest,
    tree: Worktree,
) -> Option<(WorkspaceBinding, ExecutionWorkspace)> {
    let path = tree.path.to_str()?;
    let binding = project
        .workspace_bindings
        .iter()
        .find(|binding| binding.path == path)
        .cloned()
        .unwrap_or_else(|| WorkspaceBinding {
            path: path.into(),
            label: None,
            git_common_dir: None,
        });
    Some((
        binding,
        ExecutionWorkspace {
            repo: path.into(),
            base_commit: tree.head,
            branch: tree.branch?,
            worktree: path.into(),
            write_roots: vec![path.into()],
            claims: BTreeSet::from([format!("worktree:{path}")]),
        },
    ))
}

struct ProjectWorkStart<'a> {
    work_id: &'a str,
    section_id: Option<&'a str>,
    requested_worktree: Option<&'a str>,
    key: String,
    scan: Option<ScanStart<'a>>,
}

impl TicketApplication {
    async fn start_project_work(
        &self,
        caller: &SessionCallerReference,
        project: ProjectManifest,
        request: ManagerDispatch,
    ) -> Result<Value> {
        let ManagerDispatch {
            work_id,
            section_id,
            worktree,
            operation_id,
            expected_record_revision,
        } = request;
        let manager = self
            .storage
            .load_session(&caller.session_id)
            .await?
            .filter(|session| caller.matches_session(session))
            .ok_or_else(|| Error::ScopeDenied("Project Manager Session changed".into()))?;
        let scan = super::project_scan::latest_permit(&manager)?;
        let iteration = manager
            .messages
            .iter()
            .rev()
            .find(|message| message.role == bamboo_domain::Role::User)
            .filter(|message| {
                message
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["runtime_kind"] == "paced_loop_iteration")
            });
        if iteration.is_some() && scan.is_none() {
            return Err(Error::ScopeDenied(
                "Automatic Project dispatch requires a scan permit".into(),
            ));
        }
        let key = operation_key(
            "project-manager-start-v1",
            caller,
            &project.id,
            operation_id,
        )?;
        let revision = expected_record_revision
            .or_else(|| scan.as_ref().map(Permit::record_revision))
            .filter(|v| *v > 0)
            .ok_or_else(|| {
                Error::InvalidTransition(
                    "start requires expected_record_revision from the Ticket preview or inspect"
                        .into(),
                )
            })?;
        let key = scan.as_ref().map_or(key, Permit::start_key);
        self.start_scoped_project_work(
            native_run::Initiator::Manager(caller, revision),
            project,
            ProjectWorkStart {
                work_id: &work_id,
                section_id: section_id.as_deref(),
                requested_worktree: worktree.as_deref(),
                key,
                scan: scan.as_ref().map(ScanStart::Notice),
            },
        )
        .await
    }

    pub(super) async fn start_scanned_project_work(
        &self,
        caller: &SessionCallerReference,
        selection: &Selection,
    ) -> Result<Value> {
        let project = self.verify_project_manager(caller).await?;
        if project.revision != selection.target.project_revision {
            return Err(Error::RevisionConflict);
        }
        let permit = selection.permit();
        self.start_scoped_project_work(
            native_run::Initiator::Manager(caller, permit.record_revision()),
            project,
            ProjectWorkStart {
                work_id: permit.work_id(),
                section_id: selection.target.section_id.as_deref(),
                requested_worktree: Some(&selection.target.workspace.worktree),
                key: permit.start_key(),
                scan: Some(ScanStart::Host(selection)),
            },
        )
        .await
    }

    async fn start_scoped_project_work(
        &self,
        initiator: native_run::Initiator<'_>,
        project: ProjectManifest,
        request: ProjectWorkStart<'_>,
    ) -> Result<Value> {
        let ProjectWorkStart {
            work_id,
            section_id,
            requested_worktree,
            key,
            scan,
        } = request;
        self.require_managed_work_enabled().await?;
        let (service, _) = self.authority(coordinator()).await?;
        let snapshot = service.published()?.1;
        require_project_work(&snapshot, work_id, &project.id)?;
        let ticket = snapshot
            .tickets
            .get(work_id)
            .ok_or_else(|| Error::InvalidTransition("Work not found".into()))?;
        initiator.validate_ticket(&snapshot, ticket, &key)?;
        if let Some(receipt) = snapshot.receipts.get(&key) {
            let stored: Command = serde_json::from_str(&receipt.canonical_request)?;
            let matching = matches!(stored.operations.last(), Some(Operation::Start { work_id: id, workspace: Some(workspace), .. })
                if id == work_id && requested_worktree.is_none_or(|path| path == workspace.worktree));
            let same_section = receipt
                .ids
                .get("assignment")
                .and_then(|id| snapshot.assignments.get(id))
                .and_then(|assignment| snapshot.intents.get(&assignment.dispatch_key))
                .and_then(|intent| intent.immutable_spec.managed_root.as_ref())
                .is_some_and(|target| target.section_id.as_deref() == section_id);
            if !matching || !same_section {
                return Err(Error::IdempotencyConflict);
            }
            return self
                .enqueue_receipt(&service, &stored, receipt.clone())
                .await;
        }
        if let Some(scan) = scan {
            scan.permit()
                .validate_work(&project.id, &snapshot, ticket)?;
        }
        if let Some(assignment) = &ticket.active_assignment {
            return Ok(
                json!({"status": "already_dispatched", "work_id": work_id, "assignment_id": assignment}),
            );
        }
        if ticket.archived
            || ticket.paused
            || !matches!(ticket.state, WorkState::Draft | WorkState::Ready)
        {
            return Err(Error::InvalidTransition(
                "Work must be an unpaused Draft or Ready card to start. Inspect capabilities.actions for review, rework or recovery.".into(),
            ));
        }
        let sections = project
            .sidebar
            .as_ref()
            .map_or(&[][..], |sidebar| sidebar.sections.as_slice());
        match section_id {
            Some(id) if !sections.iter().any(|section| section.id == id) => {
                return Err(Error::ScopeDenied(
                    "Section is outside this Project or no longer exists".into(),
                ));
            }
            None if !sections.is_empty() => {
                return Err(Error::InvalidTransition(
                    "Choose an existing Project Section for this Work".into(),
                ));
            }
            _ => {}
        }

        let projects = Arc::clone(&self.project_work_host()?.creator.projects);
        let workspace_project = project.clone();
        let selection = requested_worktree.map(str::to_owned);
        let (binding, workspace) = tokio::task::spawn_blocking(move || {
            selected_workspace(&projects, &workspace_project, selection.as_deref())
        })
        .await
        .map_err(|error| Error::AuthorityUnavailable(error.to_string()))??;
        initiator.validate_workspace(&workspace)?;
        if matches!(scan, Some(ScanStart::Host(selection)) if workspace != selection.target.workspace)
        {
            return Err(Error::RevisionConflict);
        }
        bamboo_engine::ticket_worker_plan::files::verify_workspace(workspace.clone()).await?;
        super::project_scan::verify_required_inputs(&service, ticket, &workspace).await?;
        let _scan_guard = match scan {
            Some(scan) => Some(self.scan_start_guard(scan).await?),
            None => None,
        };
        let latest_context = snapshot
            .project
            .work_contexts
            .get(work_id)
            .and_then(|hash| snapshot.project.contexts.get(hash));
        if latest_context.is_some_and(|context| context.project_id != project.id) {
            return Err(Error::RevisionConflict);
        }
        let context = ProjectContextSnapshot {
            project_id: project.id.clone(),
            project_revision: project.revision,
            resource_revision: project.resource_revision,
            workspace_binding: binding,
            contract_revision: ticket.contract_revision,
            contract: ticket.contract.clone(),
            sources: latest_context
                .map_or_else(Default::default, |context| context.sources.clone()),
        };
        // Context adoption belongs to the same Ticket transaction as Ready
        // and Start. No partial preparation can consume a selected revision.
        if let Some(scan) = scan {
            scan.permit()
                .validate_work(&project.id, &snapshot, ticket)?;
        }
        // Ticket placement still uses the canonical Host Supervisor service
        // backing this ledger. Both authorized entry points keep the
        // exact Project and Section through managed admission.
        let default_root = self
            .storage
            .load_execution_admission_snapshot(DEFAULT_SUPERVISOR_SESSION_ID)
            .await?
            .filter(|root| root.supervisor_incarnation_id().is_some())
            .ok_or_else(|| {
                Error::AuthorityUnavailable("Ticket Supervisor is unavailable".into())
            })?;
        initiator.verify(self, &project).await?;
        let command = bamboo_orchestration::dispatch::project_command(
            &snapshot, ticket, context, workspace, key,
        );
        self.dispatch_managed_start(
            coordinator(),
            &command,
            Some(&SessionCallerReference::from(&default_root)),
            Some((&project, section_id, &initiator)),
            None,
        )
        .await
    }
}
