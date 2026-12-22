//! A change is a reason to reinspect. Only the acceptance condition proves delivery.
//! The Host must authenticate the caller and resolve the Project on every read.
use bamboo_domain::{
    ConditionKind, Observation, SessionCallerReference, SessionMessageId, WaitCondition,
};
use bamboo_tickets::{Assignment, RequestKind, Snapshot, Submission, Ticket};
use serde_json::{json, Value};

fn digest(value: Value) -> String {
    let hash = SessionMessageId::stable("ticket-watch-v1", &value);
    let hex = hash
        .as_str()
        .strip_prefix("stable-")
        .unwrap_or(hash.as_str());
    hex.chars().take(32).collect()
}

fn state(board: &Snapshot, t: &Ticket) -> String {
    let assignment = t
        .active_assignment
        .as_ref()
        .and_then(|id| board.assignments.get(id))
        .map(|a| (&a.id, a.state, a.process_stopped, &a.awaiting_request));
    // Submission detaches the active assignment before the process stop
    // is confirmed. Keep watching the exact attempt shown in review.
    let submitted = current_submission(board, t).map(|(submission, attempt)| {
        (
            &attempt.id,
            attempt.process_stopped,
            submission.artifact_verification.as_ref().map(|v| &v.status),
        )
    });
    let request_seq = board
        .requests
        .values()
        .filter(|r| {
            r.work_id == t.id
                && r.generation == t.generation
                && r.contract_revision == t.contract_revision
        })
        .map(|r| r.updated_seq)
        .max();
    digest(json!([
        t.state,
        t.record_revision,
        t.paused,
        t.archived,
        t.blocked,
        t.active_assignment,
        assignment,
        t.current_submission,
        submitted,
        board.dependencies_ready(t),
        t.accepted_submission,
        request_seq
    ]))
}

fn proof(caller: &SessionCallerReference, board: &Snapshot, t: &Ticket, previous: &str) -> String {
    digest(json!([
        caller,
        board.binding,
        board.authority_epoch,
        board.project.links.get(&t.id),
        t.id,
        t.generation,
        t.contract_revision,
        previous
    ]))
}

/// Include occupied slots only on the Supervisor's own capacity waits.
/// Project Manager tokens must not expose other projects' activity.
fn capacity_state(caller: &SessionCallerReference, board: &Snapshot, t: &Ticket) -> Option<String> {
    if caller.session_id != board.binding.supervisor_session_id
        || caller.authority_identity.is_ordinary()
    {
        return None;
    }
    Some(format!(
        "slots-{}",
        digest(json!([state(board, t), board.occupied_dispatch_slots()]))
    ))
}

pub(crate) fn capacity_condition(
    caller: &SessionCallerReference,
    board: &Snapshot,
    t: &Ticket,
) -> Option<WaitCondition> {
    with_state(caller, board, t, capacity_state(caller, board, t)?)
}

pub fn condition(
    caller: &SessionCallerReference,
    board: &Snapshot,
    t: &Ticket,
) -> Option<WaitCondition> {
    with_state(caller, board, t, state(board, t))
}

fn with_state(
    caller: &SessionCallerReference,
    board: &Snapshot,
    t: &Ticket,
    previous: String,
) -> Option<WaitCondition> {
    let token = proof(caller, board, t, &previous);
    let target = format!("{}:{previous}:{token}", t.id);
    (target.len() <= 256).then_some(WaitCondition {
        kind: ConditionKind::TicketChanged,
        target,
    })
}

pub fn ticket_id(target: &str) -> Option<&str> {
    target.rsplitn(3, ':').nth(2)
}

pub fn observe(
    caller: &SessionCallerReference,
    board: &Snapshot,
    t: &Ticket,
    target: &str,
) -> Observation {
    let mut parts = target.rsplitn(3, ':');
    let (Some(token), Some(previous), Some(id)) = (parts.next(), parts.next(), parts.next()) else {
        return Observation::Unavailable;
    };
    if id != t.id
        || (previous.len() != 32 && !(previous.len() == 38 && previous.starts_with("slots-")))
        || token.len() != 32
    {
        return Observation::Unavailable;
    }
    if token != proof(caller, board, t, previous) {
        return Observation::RevisionChanged;
    }
    let current = if previous.starts_with("slots-") {
        let Some(current) = capacity_state(caller, board, t) else {
            return Observation::Unavailable;
        };
        current
    } else {
        state(board, t)
    };
    if previous == current {
        Observation::Pending
    } else {
        Observation::Satisfied
    }
}

/// Return the disposition alone. A decision must never carry an approval
/// grant, private answer or evidence from a superseded attempt.
pub fn decision(board: &Snapshot, ticket: &Ticket, id: &str) -> Option<Value> {
    let request = board
        .requests
        .get(id)
        .filter(|r| r.work_id == ticket.id && r.id == id)?;
    if request.generation != ticket.generation
        || request.contract_revision != ticket.contract_revision
    {
        return Some(json!({"request_id": id, "status": "stale"}));
    }
    let kind = match request.kind {
        RequestKind::Question => "ticket_question",
        RequestKind::Approval { .. } => "ticket_approval",
    };
    Some(json!({
        "request_id": id, "kind": kind, "status": request.status,
        "generation": request.generation, "contract_revision": request.contract_revision,
        "prompt_revision": request.prompt_revision
    }))
}

fn current_submission<'a>(
    board: &'a Snapshot,
    t: &Ticket,
) -> Option<(&'a Submission, &'a Assignment)> {
    let id = t.current_submission.as_ref()?;
    let s = board.submissions.get(id)?;
    if s.stale
        || s.id != *id
        || s.work_id != t.id
        || s.generation != t.generation
        || s.contract_revision != t.contract_revision
    {
        return None;
    }
    let attempt = board.assignments.get(&s.assignment_id)?;
    if attempt.id != s.assignment_id
        || attempt.work_id != t.id
        || attempt.generation != s.generation
        || attempt.contract_revision != s.contract_revision
        || attempt.runtime.as_ref() != Some(&s.runtime)
    {
        return None;
    }
    Some((s, attempt))
}

/// A bounded projection of the exact current submission. Evidence is Worker
/// output, never authorization. Omit raw artifact paths and callback packets.
pub fn review(board: &Snapshot, t: &Ticket) -> Option<Value> {
    let (s, attempt) = current_submission(board, t)?;
    let evidence: Vec<_> = s
        .evidence
        .iter()
        .take(4)
        .map(|v| v.chars().take(384).collect::<String>())
        .collect();
    let checks = s.artifact_verification.as_ref().map(|v| {
        json!({
            "status": v.status,
            "required_files": v.required_new_files.len(),
            "missing_files": v.missing_new_files.len()
        })
    });
    Some(json!({
        "submission_id": s.id,
        "assignment_id": s.assignment_id,
        "generation": s.generation,
        "contract_revision": s.contract_revision,
        "worker_evidence": evidence,
        "evidence_count": s.evidence.len(),
        "truncated": s.evidence.len() > 4 || s.evidence.iter().take(4).any(|v| v.chars().nth(384).is_some()),
        "artifact_count": s.artifacts.len(),
        "verification": checks,
        "process_stopped": attempt.process_stopped,
        "user_acceptance_required": t.contract.user_acceptance_required
    }))
}
