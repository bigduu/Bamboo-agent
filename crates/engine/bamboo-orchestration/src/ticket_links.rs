//! Read-only navigation of a published Ticket. Current ownership comes from
//! the Ticket, even when an older attempt is the only one with a Run receipt.
use bamboo_domain::{ProjectId, Session};
use bamboo_tickets::{
    Assignment, AssignmentState, DispatchIntent, Snapshot, Ticket, TicketKind, WorkState,
};
use serde::{Deserialize, Serialize};

const HISTORY_LIMIT: usize = 8;

pub struct AttemptPage<'a> {
    pub current: Option<&'a Assignment>,
    pub history: Vec<&'a Assignment>,
    pub next_before_generation: Option<u64>,
}

/// Generations increase on each Start. A new dispatch cannot shift older
/// attempts between pages. Never replace a missing current attempt with one.
pub fn attempts<'a>(
    snapshot: &'a Snapshot,
    ticket: &Ticket,
    before: Option<u64>,
) -> AttemptPage<'a> {
    let current = ticket
        .active_assignment
        .as_ref()
        .and_then(|id| snapshot.assignments.get(id))
        .filter(|a| a.work_id == ticket.id);
    let mut history: Vec<&Assignment> = Vec::with_capacity(HISTORY_LIMIT + 1);
    let mut more = false;
    for assignment in snapshot.assignments.values().filter(|a| {
        a.work_id == ticket.id
            && Some(&a.id) != ticket.active_assignment.as_ref()
            && before.is_none_or(|limit| a.generation < limit)
    }) {
        let index = history.partition_point(|entry| entry.generation > assignment.generation);
        history.insert(index, assignment);
        if history.len() > HISTORY_LIMIT {
            history.pop();
            more = true;
        }
    }
    AttemptPage {
        current,
        next_before_generation: history.last().filter(|_| more).map(|a| a.generation),
        history,
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionKind {
    ManagedRoot,
    BoundRoot,
    TicketChild,
}

/// No caller tokens, workspace paths, dispatch secrets or live control handles.
/// The Run is the admission receipt for this attempt, never the latest Run.
#[derive(Debug, Serialize, Deserialize)]
pub struct TicketLink {
    pub ticket_id: String,
    pub project_id: Option<ProjectId>,
    pub ticket_state: WorkState,
    pub assignment_id: String,
    pub generation: u64,
    pub assignment_state: AssignmentState,
    pub is_current: bool,
    pub process_stopped: bool,
    pub execution_kind: ExecutionKind,
    pub run_id: String,
    pub submission_id: Option<String>,
    pub accepted: bool,
}

/// The caller must first authenticate the Session's persisted dispatch marker.
/// Cross-check the canonical receipts and Project membership in one snapshot.
pub fn admitted_link(
    snapshot: &Snapshot,
    assignment: &Assignment,
    intent: &DispatchIntent,
    session: &Session,
) -> Option<TicketLink> {
    let ticket = snapshot.tickets.get(&assignment.work_id)?;
    let runtime = assignment.runtime.as_ref()?;
    let spec = &intent.immutable_spec;
    if ticket.kind != TicketKind::Work
        || ticket.scope_id != snapshot.binding.scope_id
        || spec.binding != snapshot.binding
        || spec.work_id != ticket.id
        || spec.assignment_id != assignment.id
        || intent.assignment_id != assignment.id
        || spec.generation != assignment.generation
        || spec.contract_revision != assignment.contract_revision
        || assignment.dispatch_key != intent.dispatch_key
        || intent.receipt.as_ref() != Some(runtime)
        || runtime.dispatch_key != intent.dispatch_key
        || runtime.spec_hash != intent.spec_hash
        || runtime.session_id != session.id
        || runtime.run_id.is_empty()
    {
        return None;
    }
    let project = snapshot.project.links.get(&ticket.id);
    let execution_kind = if let Some(target) = &spec.managed_root {
        let admission = intent.managed_admission.as_ref()?;
        if project.is_some_and(|id| id != &target.project_id)
            || !target.matches_admission(runtime, admission)
            || admission.target_created_at != session.created_at
            || !crate::managed_work::matches_root(target, spec, session)
        {
            return None;
        }
        if target.existing.is_some() {
            ExecutionKind::BoundRoot
        } else {
            ExecutionKind::ManagedRoot
        }
    } else {
        ExecutionKind::TicketChild
    };
    // Rejection clears the Ticket's current pointer, but the original
    // handoff remains part of that attempt. Ignore late, stale submissions.
    let submission = snapshot.submissions.values().find(|s| {
        !s.stale
            && s.assignment_id == assignment.id
            && s.work_id == ticket.id
            && s.generation == assignment.generation
            && s.contract_revision == assignment.contract_revision
            && &s.runtime == runtime
    });
    Some(TicketLink {
        ticket_id: ticket.id.clone(),
        project_id: project.cloned(),
        ticket_state: ticket.state,
        assignment_id: assignment.id.clone(),
        generation: assignment.generation,
        assignment_state: assignment.state,
        is_current: ticket.active_assignment.as_ref() == Some(&assignment.id),
        process_stopped: assignment.process_stopped,
        execution_kind,
        run_id: runtime.run_id.clone(),
        submission_id: submission.map(|s| s.id.clone()),
        accepted: submission.is_some_and(|s| ticket.accepted_submission.as_ref() == Some(&s.id)),
    })
}
