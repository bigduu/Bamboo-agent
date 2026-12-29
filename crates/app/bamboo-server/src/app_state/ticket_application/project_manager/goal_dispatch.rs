//! A goal can only select a card that the Host has just observed. It never
//! supplies a workspace, a Session, a Ticket operation, or a dispatch key.
use super::super::{project_goals::DispatchFence, project_scan};
use super::*;
use bamboo_orchestration::managed_session::project_worker::{
    agenda::WorkerAction, progress, watch,
};

/// Private observation identity. The board sequence fences a Start across
/// asynchronous workspace discovery, but is never a reason to wake a goal.
pub(in crate::app_state::ticket_application) struct Origin {
    project: ProjectId,
    project_revision: u64,
    manager: SessionCallerReference,
    binding: ScopeBinding,
    epoch: u64,
    seq: u64,
}

pub(in crate::app_state::ticket_application) struct Selection<'a> {
    origin: &'a Origin,
    work_id: &'a str,
    revision: u64,
    pub(super) workspace: ExecutionWorkspace,
    pub(super) fence: &'a DispatchFence,
}

impl Selection<'_> {
    pub(super) fn validate(&self, board: &Snapshot, ticket: &Ticket) -> Result<()> {
        if !self.fence.valid() || ticket.id != self.work_id {
            return Err(Error::RevisionConflict);
        }
        self.origin.check(board, ticket, self.revision)
    }
}

impl Origin {
    pub(in crate::app_state::ticket_application) fn new(
        project: &ProjectManifest,
        manager: &Session,
        board: &Snapshot,
    ) -> Self {
        Self {
            project: project.id.clone(),
            project_revision: project.revision,
            manager: SessionCallerReference::from(manager),
            binding: board.binding.clone(),
            epoch: board.authority_epoch,
            seq: board.seq,
        }
    }

    fn check(&self, board: &Snapshot, work: &Ticket, revision: u64) -> Result<()> {
        if self.binding != board.binding
            || self.epoch != board.authority_epoch
            || self.seq != board.seq
            || work.scope_id != self.binding.scope_id
            || revision == 0
            || work.record_revision != revision
            || !bamboo_orchestration::project_scan::eligible(board, &self.project, work)
        {
            return Err(Error::RevisionConflict);
        }
        Ok(())
    }

    pub(in crate::app_state::ticket_application) async fn start(
        &self,
        app: &TicketApplication,
        work_id: &str,
        revision: u64,
        fence: &DispatchFence,
    ) -> Result<()> {
        app.require_managed_work_enabled().await?;
        let project = app.verify_project_manager(&self.manager).await?;
        if !fence.valid() || project.id != self.project || project.revision != self.project_revision
        {
            return Err(Error::RevisionConflict);
        }
        fence.verify(app, &project).await?;
        let (service, authority) = app.authority(coordinator()).await?;
        let (_, board) = service.supervisor_snapshot(&authority)?;
        let work = board
            .tickets
            .get(work_id)
            .filter(|work| work.id == work_id)
            .ok_or(Error::RevisionConflict)?;
        self.check(&board, work, revision)?;
        bamboo_orchestration::check_work_dispatch_capacity(
            &board,
            app.config.read().await.features.work_execution.max_parallel,
        )?;
        let section = project_scan::scan_section(&board, &project, work)
            .ok_or_else(|| Error::ResourceBlocked("Project Section choice required".into()))?;
        let projects = app.project_work_host()?.creator.projects.clone();
        let inventory = project_scan::scan_workspaces(projects, project.clone()).await?;
        let workspace = project_scan::scan_workspace(
            &service,
            &board,
            work,
            project.project_path.as_deref(),
            &inventory,
        )
        .await?
        .map_err(|_| Error::ResourceBlocked("No unambiguous eligible worktree".into()))?;
        let selection = Selection {
            origin: self,
            work_id,
            revision,
            workspace,
            fence,
        };
        selection.validate(&board, work)?;
        let key = SessionMessageId::stable(
            "project-goal-start-v1",
            &json!([
                self.manager,
                self.project,
                self.binding,
                self.epoch,
                work_id,
                revision
            ]),
        )
        .to_string();
        let result = app
            .start_scoped_project_work(
                native_run::Initiator::Goal(&self.manager, revision, &selection),
                project,
                ProjectWorkStart {
                    work_id,
                    section_id: section.as_deref(),
                    requested_worktree: Some(&selection.workspace.worktree),
                    key: key.clone(),
                    scan: None,
                },
            )
            .await;
        // An activation error after durable Start belongs to ordinary Worker
        // recovery. A successful no-op, conversely, is not proof of Start.
        if bamboo_orchestration::dispatch::published(&service.published()?.1, &key, work_id)?
            .is_some()
        {
            Ok(())
        } else {
            Err(result.err().unwrap_or(Error::RevisionConflict))
        }
    }
}

#[derive(Default)]
pub(in crate::app_state::ticket_application) struct Workers {
    pub(in crate::app_state::ticket_application) rows: Vec<Value>,
    pub(in crate::app_state::ticket_application) pending: bool,
    pub(in crate::app_state::ticket_application) attention: Vec<String>,
    pub(in crate::app_state::ticket_application) changes: Vec<String>,
}

/// Only outstanding instructions issued by this exact Manager. Human
/// takeover, a replaced peer or a tracked Ticket cannot prove ownership.
pub(in crate::app_state::ticket_application) async fn workers(
    app: &TicketApplication,
    project: &ProjectManifest,
    manager: &Session,
) -> Result<Workers> {
    let host = app.project_work_host()?;
    let caller = SessionCallerReference::from(manager);
    let mut result = Workers::default();
    let outstanding = |manager: &Session| {
        watch::current(manager)
            .into_iter()
            .filter(|w| !w.finished(manager))
            .collect::<Vec<_>>()
    };
    let watches = outstanding(manager);
    for watch in &watches {
        let worker = match app
            .storage
            .load_same_project_root_peer(&caller, &watch.worker)
            .await
        {
            Ok(worker) => worker,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) =>
            {
                continue
            }
            Err(error) => return Err(error.into()),
        };
        if !worker_events::owns(&caller, &worker, watch) {
            continue;
        }
        // For an outstanding instruction that still belongs to this
        // Manager, missing proof (including Inbox I/O failure) must never
        // turn "unknown" into "no pending Workers" at acceptance.
        followups::admitted_worker_reference(host, &caller, project, &worker)
            .await
            .map_err(|_| {
                Error::AuthorityUnavailable("Project Worker admission unavailable".into())
            })?;
        let live = app.project_worker_run(&worker).await;
        result.record(&caller, &project.id, &worker, live.as_deref())?;
    }
    if !watches.is_empty() {
        let current = app
            .storage
            .load_runtime_control_plane(&manager.id)
            .await?
            .ok_or(Error::RevisionConflict)?;
        if !caller.matches_session(&current)
            || !manager_matches(project, &current)
            || outstanding(&current) != watches
        {
            return Err(Error::RevisionConflict);
        }
    }
    Ok(result)
}

impl Workers {
    fn record(
        &mut self,
        caller: &SessionCallerReference,
        project: &ProjectId,
        worker: &Session,
        live: Option<&str>,
    ) -> Result<()> {
        let change =
            progress::condition(caller, project, worker, live).ok_or(Error::RevisionConflict)?;
        let action = WorkerAction::observe(worker, live);
        let outcome = if action == WorkerAction::ReviewResult {
            worker.last_run_status()
        } else {
            None
        };
        let attention = action == WorkerAction::RouteInput
            || outcome.as_deref().is_some_and(|s| s != "completed");
        let marker = content_hash(change.target.as_bytes());
        if attention {
            self.attention.push(marker.clone());
        }
        self.pending |= action != WorkerAction::ReviewResult;
        self.changes.push(marker);
        let row = json!({
            "worker": &content_hash(worker.id.as_bytes())[..12],
            "next": action.as_str(),
            "pending": progress::pending_input(worker),
            "result": outcome,
        });
        if attention {
            self.rows.insert(0, row);
        } else {
            self.rows.push(row);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_rechecks_lifetime_version_membership_and_readiness() {
        let project = ProjectManifest::new(ProjectId::new(), "project", None, chrono::Utc::now());
        let mut board = Snapshot::empty(ScopeBinding {
            scope_id: "scope".into(),
            supervisor_session_id: "supervisor".into(),
            binding_revision: 1,
        });
        board
            .project
            .links
            .insert("card".into(), project.id.clone());
        board.tickets.insert("card".into(), serde_json::from_value(json!({
            "id":"card", "kind":"work", "state":"ready", "scope_id":"scope", "depends_on":[],
            "record_revision":7,"contract_revision":1,"generation":0,"updated_seq":1,"archived":false,
            "contract":{"title":"title","objective":"task","constraints":[], "acceptance":["report"],
                "user_acceptance_required":true,"allowed_tools":["Task"]},
        })).unwrap());
        let origin = Origin::new(&project, &Session::new("manager", "test"), &board);
        let check = |board: &Snapshot, rev| origin.check(board, &board.tickets["card"], rev);
        assert!(check(&board, 7).is_ok());
        assert!(check(&board, 8).is_err());
        board.seq += 1;
        assert!(check(&board, 7).is_err());
        board.seq -= 1;
        board.authority_epoch += 1;
        assert!(check(&board, 7).is_err());
        board.authority_epoch -= 1;
        board.tickets.get_mut("card").unwrap().state = WorkState::Draft;
        assert!(check(&board, 7).is_err());
        board.tickets.get_mut("card").unwrap().state = WorkState::Ready;
        board.project.links.clear();
        assert!(check(&board, 7).is_err());
    }

    #[test]
    fn progress_detects_questions_and_a_live_run_supersedes_old_completion() {
        let project = ProjectId::new();
        let manager = SessionCallerReference::from(&Session::new("manager", "test"));
        let mut worker = Session::new("private-worker", "test");
        worker.set_last_run_status("completed");
        let observe = |worker: &Session| {
            let mut seen = Workers::default();
            seen.record(&manager, &project, worker, Some("private-run"))
                .unwrap();
            assert!(!serde_json::to_string(&seen.rows)
                .unwrap()
                .contains("private"));
            seen
        };
        let live = observe(&worker);
        assert!(live.pending && live.attention.is_empty());
        assert!(live.rows[0]["result"].is_null());
        worker.set_pending_question(
            "private-request".into(),
            "ask_user".into(),
            "private prompt".into(),
            vec![],
            true,
        );
        let asked = observe(&worker);
        assert!(!asked.attention.is_empty());
        assert_ne!(live.changes, asked.changes);
        assert_eq!(asked.rows[0]["pending"], "question");
    }
}
