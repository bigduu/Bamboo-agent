use super::*;
use bamboo_domain::{ConditionKind as Kind, ConditionWait, Observation as Obs};
use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
use bamboo_orchestration::managed_session::project_worker::progress;
use bamboo_tickets::{RequestKind, RequestStatus};

#[async_trait::async_trait]
impl HostConditions for TicketApplication {
    async fn observe(
        &self,
        session: &Session,
        plan: &ConditionWait,
        values: &mut [Obs],
        evidence: &mut std::collections::BTreeMap<usize, bamboo_domain::ForgeProof>,
    ) {
        if plan.conditions.iter().any(|c| c.kind.forge()) {
            crate::handlers::agent::worktrees::delivery::observe(session, plan, values, evidence)
                .await;
        }
        if plan
            .conditions
            .iter()
            .any(|c| c.kind == Kind::WorkerChanged)
        {
            self.observe_project_workers(session, plan, values).await;
        }
        if !plan.conditions.iter().any(|c| {
            matches!(
                c.kind,
                Kind::TicketAccepted | Kind::ApprovalResolved | Kind::QuestionAnswered
            )
        }) {
            return;
        }
        let caller = SessionCallerReference::from(session);
        let Ok((service, _)) = self.authority(coordinator()).await else {
            return;
        };
        let Ok((_, snapshot)) = service.published() else {
            return;
        };
        let manager = if let Some(incarnation) = session.supervisor_incarnation_id() {
            if session.id != snapshot.binding.supervisor_session_id
                || snapshot.binding.scope_id != format!("supervisor/{incarnation}")
            {
                return;
            }
            None
        } else {
            let Ok(project) = self.verify_project_manager(&caller).await else {
                return;
            };
            Some(project.id)
        };
        for (c, v) in plan.conditions.iter().zip(values) {
            let scoped = |id: &str| {
                manager
                    .as_ref()
                    .is_none_or(|project| snapshot.project.links.get(id) == Some(project))
            };
            match c.kind {
                Kind::TicketAccepted if scoped(&c.target) => {
                    let Some(ticket) = snapshot.tickets.get(&c.target) else {
                        continue;
                    };
                    *v = match ticket.state {
                        WorkState::Accepted if ticket.accepted_submission.is_some() => {
                            Obs::Satisfied
                        }
                        WorkState::Cancelled => Obs::Failed,
                        _ => Obs::Pending,
                    }
                }
                Kind::ApprovalResolved | Kind::QuestionAnswered => {
                    let Some(request) = snapshot.requests.get(&c.target) else {
                        continue;
                    };
                    if !scoped(&request.work_id)
                        || !matches!(
                            (&c.kind, &request.kind),
                            (Kind::ApprovalResolved, RequestKind::Approval { .. })
                                | (Kind::QuestionAnswered, RequestKind::Question)
                        )
                    {
                        continue;
                    }
                    *v = match request.status {
                        RequestStatus::Open => Obs::Pending,
                        RequestStatus::Answered
                        | RequestStatus::Approved
                        | RequestStatus::Consumed
                        | RequestStatus::Denied => Obs::Satisfied,
                        _ => Obs::Failed,
                    }
                }
                _ => {}
            }
        }
    }
}

impl TicketApplication {
    // Independent Roots do not share a Child tree or require a Ticket service.
    async fn observe_project_workers(
        &self,
        session: &Session,
        plan: &ConditionWait,
        values: &mut [Obs],
    ) {
        let caller = SessionCallerReference::from(session);
        let Ok(project) = self.verify_project_manager(&caller).await else {
            return;
        };
        let Ok(host) = self.project_work_host() else {
            return;
        };
        for (condition, value) in plan.conditions.iter().zip(values.iter_mut()) {
            if condition.kind != Kind::WorkerChanged {
                continue;
            }
            let Some(id) = progress::session_id(&condition.target) else {
                continue;
            };
            if sessions::validate_session_target(id).is_err() || id == caller.session_id {
                continue;
            }
            let Ok(worker) = self.storage.load_same_project_root_peer(&caller, id).await else {
                continue;
            };
            if followups::admitted_worker_reference(host, &caller, &project, &worker)
                .await
                .is_ok()
            {
                let live = self.project_worker_run(&worker).await;
                *value = progress::observe(
                    &caller,
                    &project.id,
                    &worker,
                    &condition.target,
                    live.as_deref(),
                );
            }
        }
        if !matches!(self.verify_project_manager(&caller).await, Ok(latest) if latest.id == project.id && latest.revision == project.revision)
        {
            for (condition, value) in plan.conditions.iter().zip(values) {
                if condition.kind == Kind::WorkerChanged {
                    *value = Obs::Unavailable;
                }
            }
        }
    }
}
