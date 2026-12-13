use super::*;
use bamboo_domain::{ConditionKind as Kind, ConditionWait, Observation as Obs};
use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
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
        if !plan
            .conditions
            .iter()
            .any(|c| matches!(c.kind, Kind::TicketAccepted | Kind::ApprovalResolved))
        {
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
                Kind::ApprovalResolved => {
                    let Some(request) = snapshot.requests.get(&c.target) else {
                        continue;
                    };
                    if !scoped(&request.work_id)
                        || !matches!(request.kind, RequestKind::Approval { .. })
                    {
                        continue;
                    }
                    *v = match request.status {
                        RequestStatus::Open => Obs::Pending,
                        RequestStatus::Approved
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
