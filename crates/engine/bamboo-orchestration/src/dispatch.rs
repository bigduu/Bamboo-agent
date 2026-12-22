//! A start is selected against a particular immutable board. Every writer
//! retains its own authorization, budget and physical workspace checks. The
//! Ticket writer alone publishes the command and verifies the exact replay.
use bamboo_domain::ProjectId;
use bamboo_tickets::{
    Assignment, Command, Error, ExecutionWorkspace, Operation, OperationReceipt,
    ProjectContextSnapshot, Result, Snapshot, Ticket, TicketKind, WorkState,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    Project,
    Scan,
    Ready,
}

/// No permissions here. Callers validate their own Manager binding, user
/// selection, scan permit or scheduler grant on both sides of async I/O.
pub fn eligible(snapshot: &Snapshot, project: &ProjectId, work: &Ticket, route: Route) -> bool {
    eligible_in(&mut snapshot.objective_scope(), project, work, route)
}

pub(crate) fn eligible_in(
    scope: &mut bamboo_tickets::ObjectiveScope<'_>,
    project: &ProjectId,
    work: &Ticket,
    route: Route,
) -> bool {
    let snapshot = scope.board();
    snapshot.project.links.get(&work.id) == Some(project)
        && work.kind == TicketKind::Work
        && (work.state == WorkState::Ready
            || route == Route::Project && work.state == WorkState::Draft)
        && scope.is_open(work)
        && !work.archived
        && !work.paused
        && work.blocked.is_none()
        && work.current_submission.is_none()
        && work.active_assignment.is_none()
        && match route {
            // Managed runs derive their file scope from the brief. Ready
            // dispatch has a separate, explicitly granted workspace and
            // write roots. Its Host preflight and Ticket Start validate them.
            Route::Project | Route::Scan => crate::project_scan::open_work_blocker(snapshot, work),
            Route::Ready => crate::project_scan::prerequisite_blocker(snapshot, work),
        }
        .is_none()
}

pub fn assignment<'a>(
    snapshot: &'a Snapshot,
    receipt: &OperationReceipt,
) -> Option<&'a Assignment> {
    let id = receipt.ids.get("assignment")?;
    let assignment = snapshot.assignments.get(id)?;
    let intent = snapshot.intents.get(&assignment.dispatch_key)?;
    (assignment.id == *id
        && intent.assignment_id == *id
        && intent.dispatch_key == assignment.dispatch_key
        && intent.immutable_spec.work_id == assignment.work_id)
        .then_some(assignment)
}

pub fn published<'a>(
    snapshot: &'a Snapshot,
    key: &str,
    work: &str,
) -> Result<Option<&'a Assignment>> {
    let Some(receipt) = snapshot.receipts.get(key) else {
        return Ok(None);
    };
    let item = assignment(snapshot, receipt).ok_or(Error::IdempotencyConflict)?;
    if item.work_id != work || receipt.operation_id != key {
        return Err(Error::IdempotencyConflict);
    }
    Ok(Some(item))
}

pub enum Admission<'a> {
    Replay(&'a OperationReceipt),
    Prepare(Vec<Option<ExecutionWorkspace>>),
}

pub fn decide<'a>(snapshot: &'a Snapshot, command: &Command) -> Result<Admission<'a>> {
    if command.binding != snapshot.binding {
        return Err(Error::ScopeDenied("command scope".into()));
    }
    if let Some(receipt) = snapshot.receipts.get(&command.operation_id) {
        // Only skip preflight. Never return this receipt to the requester
        // without TicketService validating its principal and request hash.
        return Ok(Admission::Replay(receipt));
    }
    if command.expected_epoch != snapshot.authority_epoch || command.expected_seq != snapshot.seq {
        return Err(Error::RevisionConflict);
    }
    if command.operations.len() > 64 {
        return Err(Error::ContextBudgetExceeded);
    }
    Ok(Admission::Prepare(
        command
            .operations
            .iter()
            .filter_map(|op| match op {
                Operation::Start { workspace, .. } => Some(workspace.clone()),
                _ => None,
            })
            .collect(),
    ))
}

/// Adopt the selected context and start as one CAS. A failed admission
/// cannot advance the record revision or invalidate another valid choice.
pub fn project_command(
    board: &Snapshot,
    work: &Ticket,
    context: ProjectContextSnapshot,
    workspace: ExecutionWorkspace,
    key: String,
) -> Command {
    let mut operations = vec![];
    let work_id = work.id.clone();
    if board
        .project
        .work_contexts
        .get(&work_id)
        .and_then(|hash| board.project.contexts.get(hash))
        != Some(&context)
    {
        operations.push(Operation::SetProjectContext {
            work_id: work_id.clone(),
            context,
        });
    }
    if work.state == WorkState::Draft {
        operations.push(Operation::Ready {
            work_id: work_id.clone(),
        });
    }
    operations.push(Operation::Start {
        work_id,
        temp_id: "assignment".into(),
        workspace: Some(workspace),
    });
    Command {
        operation_id: key,
        binding: board.binding.clone(),
        expected_seq: board.seq,
        expected_epoch: board.authority_epoch,
        operations,
        source: None,
    }
}
