//! Live Ticket detail only. Board pagination and fixed snapshots never mix
//! with current Session observations.
use super::*;
use bamboo_domain::SupervisorReference;
use bamboo_orchestration::ticket_links::{attempts, TicketLink};

impl TicketApplication {
    pub(super) async fn inspect_project_ticket(
        &self,
        caller: &SessionCallerReference,
        project: &ProjectManifest,
        service: &TicketService,
        id: &str,
        selection: (Option<u64>, Option<&str>),
        supervisor: Option<&SupervisorReference>,
    ) -> Result<Value> {
        let (commit, snapshot) = service.published()?;
        if supervisor.is_some_and(|reference| {
            reference.session_id != snapshot.binding.supervisor_session_id
                || snapshot.binding.scope_id != format!("supervisor/{}", reference.incarnation_id)
        }) {
            return Err(Error::denied("Supervisor scope changed"));
        }
        require_project_work(&snapshot, id, &project.id)?;
        let ticket = snapshot.tickets.get(id).ok_or(Error::RevisionConflict)?;
        let (before_generation, request_id) = selection;
        let decision = request_id
            .map(|id| {
                bamboo_orchestration::ticket_progress::decision(&snapshot, ticket, id)
                    .ok_or_else(|| Error::denied("Request unavailable for this Ticket"))
            })
            .transpose()?;
        let page = attempts(&snapshot, ticket, before_generation);
        let inspect = |assignment| {
            self.inspect_attempt(caller, supervisor, &project.id, &snapshot, assignment)
        };
        let current = match page.current {
            Some(assignment) => Some(inspect(assignment).await),
            None => None,
        };
        let mut history = Vec::with_capacity(page.history.len());
        for assignment in page.history {
            history.push(inspect(assignment).await);
        }
        // Session reads may wait on physical locks. Recheck the original
        // caller and active Project before returning any observations.
        if supervisor.is_some() {
            let host = self.project_work_host()?;
            host.creator
                .check_original_caller(caller)
                .await
                .map_err(|_| Error::denied("Supervisor changed"))?;
            active_project(&host.creator.projects, &project.id)?;
        } else if self.verify_project_manager(caller).await?.id != project.id {
            return Err(Error::denied("Project Manager binding changed"));
        }
        let features = self.config.read().await.features.clone();
        let context = bamboo_orchestration::ticket_actions::Context {
            board: &snapshot,
            ticket,
            manager: supervisor.is_none(),
            mutation: features.ticket_mutation,
            dispatch: features.ticket_dispatch,
        };
        let pending: Vec<_> = snapshot
            .requests
            .values()
            .filter(|item| {
                item.work_id == ticket.id
                    && item.generation == ticket.generation
                    && item.contract_revision == ticket.contract_revision
                    && item.status == bamboo_tickets::RequestStatus::Open
            })
            .take(8)
            .map(|item| {
                let (kind, condition) = match item.kind {
                    bamboo_tickets::RequestKind::Question => {
                        ("ticket_question", "question_answered")
                    }
                    bamboo_tickets::RequestKind::Approval { .. } => {
                        ("ticket_approval", "approval_resolved")
                    }
                };
                json!({"request_id":item.id,"kind":kind,"responsible":"user","route":"ticket_owner",
                    "wait_condition":{"kind":condition,"target":item.id}})
            })
            .collect();
        let mut owner_required = vec!["set_artifact_verification"];
        if ticket.contract.user_acceptance_required {
            owner_required.push("accept");
        }
        if ticket
            .draft_brief
            .as_ref()
            .is_some_and(|brief| !brief.open_questions.is_empty())
        {
            owner_required.push("resolve_draft_questions");
        }
        let read_only = self
            .storage
            .load_runtime_control_plane(&caller.session_id)
            .await?
            .filter(|current| caller.matches_session(current))
            .is_none_or(|current| {
                current
                    .agent_runtime_state
                    .as_ref()
                    .is_some_and(|runtime| runtime.read_only || runtime.plan_mode.is_some())
            });
        let mut detail = json!({
            "scoped_actions_v2":context.scoped_actions(false,read_only),
            "pending_input": pending,
            "decision":decision,
            "wait_condition":bamboo_orchestration::ticket_progress::condition(caller,&snapshot,ticket),
            "review":bamboo_orchestration::ticket_progress::review(&snapshot,ticket),
            "ticket": ticket,
            "capabilities":{
                "scope":"project",
                "execution_tools":ticket.contract.allowed_tools,
                "actions":context.decisions(),
                "requires_owner_for":owner_required,
                "may_add_prerequisite":supervisor.is_none() && context.decision(bamboo_orchestration::ticket_actions::Action::Replan).blocker.is_none(),
                "dispatch_blocker":bamboo_orchestration::project_scan::blocker(&snapshot,ticket),
                "write_policy":"declared_new_files_only"
            },
            "execution": {
                "commit": commit,
                "current": current,
                "history": history,
                "next_before_generation": page.next_before_generation,
            },
        });
        if supervisor.is_none() {
            detail["sections"] = json!(project.sidebar.as_ref().map(|sidebar| &sidebar.sections));
            detail["workspace_roots"] = json!(project.workspace_roots().collect::<Vec<_>>());
        }
        Ok(detail)
    }

    async fn inspect_attempt(
        &self,
        caller: &SessionCallerReference,
        supervisor: Option<&SupervisorReference>,
        project: &ProjectId,
        snapshot: &Snapshot,
        assignment: &Assignment,
    ) -> Value {
        let mut row = json!({
            "assignment_id": assignment.id, "generation": assignment.generation,
            "assignment_state": assignment.state, "process_stopped": assignment.process_stopped,
        });
        let Some(runtime) = &assignment.runtime else {
            row["blocker"] = json!("no_admission");
            return row;
        };
        let target = match supervisor {
            Some(reference) => self
                .storage
                .load_supervisor_context_target(reference, &runtime.session_id)
                .await
                .map(|(session, _)| session),
            None => {
                self.storage
                    .load_same_project_root_peer(caller, &runtime.session_id)
                    .await
            }
        };
        let Some((session, link)) = target.ok().and_then(|session| {
            let link = project_link(snapshot, project, &session)?;
            (link.assignment_id == assignment.id).then_some((session, link))
        }) else {
            // A deleted or reused ID is not a link to the recorded Worker.
            row["blocker"] = json!("session_unavailable");
            return row;
        };
        row["followup_blocker"] = json!("tracked_work");
        row["session_id"] = json!(session.id);
        row["session_created_at"] = json!(session.created_at);
        row["run_id"] = json!(link.run_id);
        row["execution_kind"] = json!(link.execution_kind);
        row["submission_id"] = json!(link.submission_id);
        row["accepted"] = json!(link.accepted);
        if let Some(report) = correction::inspect(snapshot, assignment, &session) {
            row["correction"] = report;
        }
        row
    }
}

pub(super) fn project_link(
    snapshot: &Snapshot,
    project: &ProjectId,
    session: &Session,
) -> Option<TicketLink> {
    let link = ticket_runtime::links::session_link(snapshot, session)?;
    (link.project_id.as_ref() == Some(project)).then_some(link)
}
