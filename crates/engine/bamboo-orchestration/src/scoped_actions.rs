//! Presentation for an already authorized subject. References are navigation
//! selectors, never tool arguments, grants, approvals or execution receipts.
use crate::{
    managed_session::project_worker::agenda::WorkerAction, session_capabilities::SessionRole,
};
use bamboo_domain::{ProjectId, Session, SessionCallerReference, SessionMessageId};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::json;

#[derive(Serialize)]
pub struct ScopedAction {
    pub target_kind: &'static str,
    pub target_id: String,
    pub display: String,
    pub action: String,
    pub responsible: &'static str,
    pub reason: Option<&'static str>,
    pub allowed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

pub fn handoff(role: SessionRole) -> Option<&'static str> {
    match role {
        SessionRole::TicketWorker => Some("assignment_submission_or_question"),
        SessionRole::Child | SessionRole::RestrictedChild => {
            Some("return_result_or_blocker_to_parent")
        }
        SessionRole::Worker => Some("report_result_or_pending_input_in_this_session"),
        _ => None,
    }
}

/// A wait route identifies the original request. Its current Ticket state
/// must independently bind the link so changing an open request, assignment,
/// dependency or selected revision invalidates the old navigation reference.
pub fn ticket(
    manager: &SessionCallerReference,
    project: &ProjectId,
    board: &bamboo_tickets::Snapshot,
    ticket: &bamboo_tickets::Ticket,
    request: &bamboo_domain::WaitCondition,
    now: DateTime<Utc>,
) -> Option<ScopedAction> {
    use bamboo_domain::ConditionKind;
    let reason = match request.kind {
        ConditionKind::QuestionAnswered => Some("question_answered"),
        ConditionKind::ApprovalResolved => Some("approval_resolved"),
        ConditionKind::TicketChanged | ConditionKind::TicketAccepted => None,
        _ => return None,
    };
    if board.project.links.get(&ticket.id) != Some(project) || ticket.archived {
        return None;
    }
    let current = crate::ticket_progress::condition(manager, board, ticket)?;
    let id = SessionMessageId::stable(
        "ticket-navigation-v2",
        &json!([manager, project, request, current]),
    );
    Some(ScopedAction {
        target_kind: "ticket",
        target_id: ticket.id.clone(),
        display: ticket.contract.title.chars().take(96).collect(),
        action: if reason.is_some() {
            "route_input"
        } else {
            "inspect_status"
        }
        .into(),
        responsible: if reason.is_some() {
            "user"
        } else {
            "project_manager"
        },
        reason,
        allowed: reason.is_none(),
        revision: Some(ticket.record_revision),
        reference: Some(id.to_string()),
        expires_at: Some(now + chrono::Duration::minutes(2)),
    })
}

pub fn worker(
    manager: &SessionCallerReference,
    project: &ProjectId,
    session: &Session,
    action: WorkerAction,
    cursor: &str,
    now: DateTime<Utc>,
) -> ScopedAction {
    let id = SessionMessageId::stable(
        "project-worker-navigation-v2",
        &json!([
            manager,
            project,
            SessionCallerReference::from(session),
            cursor,
            action.as_str()
        ]),
    );
    let (responsible, reason) = match action {
        WorkerAction::RouteInput => ("authorized_session_user", Some("pending_input")),
        WorkerAction::WaitForChange => ("worker", Some("running")),
        WorkerAction::InspectStatus => ("project_manager", Some("unconfirmed")),
        WorkerAction::ReviewResult => ("project_manager", None),
    };
    ScopedAction {
        target_kind: "worker",
        target_id: session.id.clone(),
        display: if session.title.trim().is_empty() {
            session.id.clone()
        } else {
            session.title.chars().take(96).collect()
        },
        action: action.as_str().into(),
        responsible,
        reason,
        allowed: matches!(
            action,
            WorkerAction::ReviewResult | WorkerAction::InspectStatus
        ),
        revision: None,
        reference: Some(id.to_string()),
        expires_at: Some(now + chrono::Duration::minutes(2)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replacement_and_foreign_projects_invalidate_worker_navigation() {
        let pm = SessionCallerReference::from(&Session::new("pm", "local"));
        let project = ProjectId::new();
        let mut w = Session::new("worker", "local");
        let now = Utc::now();
        let view =
            |p: &ProjectId, w: &Session| worker(&pm, p, w, WorkerAction::RouteInput, "cursor", now);
        let action = view(&project, &w);
        assert!(!action.allowed);
        assert_eq!(action.responsible, "authorized_session_user");
        assert!(action.expires_at.unwrap() > now);
        assert_ne!(view(&ProjectId::new(), &w).reference, action.reference);
        w.created_at += chrono::Duration::seconds(1);
        assert_ne!(view(&project, &w).reference, action.reference);
    }
}
