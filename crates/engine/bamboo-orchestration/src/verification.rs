//! A recommendation over exact Ticket evidence, never an acceptance grant.
//! The same verification gaps drive metered review, pre-idle and world views.
use crate::work_review::ReviewRouting;
use bamboo_tickets::{
    ArtifactVerificationStatus, Assignment, AssignmentState, EffectState, Snapshot, Submission,
    Ticket, TicketKind, WorkState,
};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Await,
    Reconcile,
    Verify,
    Correct,
    Review,
    AwaitOwner,
    Complete,
}

#[derive(Clone, Debug, Serialize)]
pub struct Assessment {
    pub work_id: String,
    pub contract_revision: u64,
    pub generation: u64,
    pub submission_id: Option<String>,
    pub user_acceptance_required: bool,
    pub action: Action,
    pub reason: &'static str,
}

fn uncertain(assignment: &Assignment, submission: &Submission) -> bool {
    assignment
        .effects
        .values()
        .chain(submission.effects.values())
        .any(|effect| {
            matches!(
                effect.state,
                EffectState::Started | EffectState::OutcomeUnknown
            )
        })
}

/// Use the current board rather than accepting a caller's copy of a Work.
pub fn assess(board: &Snapshot, selected: &Ticket) -> Option<Assessment> {
    assess_with_completion(board, selected, || board.objective_complete(&selected.id))
}

pub(crate) fn assess_with_completion(
    board: &Snapshot,
    selected: &Ticket,
    complete: impl FnOnce() -> bool,
) -> Option<Assessment> {
    use Action::*;
    let work = board.tickets.get(&selected.id)?;
    if work.kind != TicketKind::Work
        || work.scope_id != board.binding.scope_id
        || work.archived
        || work.paused
        || work.blocked.is_some()
        || work.record_revision != selected.record_revision
        || work.generation != selected.generation
        || work.contract_revision != selected.contract_revision
    {
        return None;
    }
    let status = |submission: Option<&Submission>, action, reason| {
        Some(Assessment {
            work_id: work.id.clone(),
            contract_revision: work.contract_revision,
            user_acceptance_required: work.contract.user_acceptance_required,
            generation: work.generation,
            submission_id: submission.map(|s| s.id.clone()),
            action,
            reason,
        })
    };
    if work.state == WorkState::Ready {
        let failed = board.failed_verification(&work.id)?;
        return if uncertain(board.assignments.get(&failed.assignment_id)?, failed) {
            status(Some(failed), Reconcile, "unknown_effect")
        } else {
            status(Some(failed), Correct, "verification_failed")
        };
    }
    if !matches!(work.state, WorkState::Submitted | WorkState::Accepted) {
        return None;
    }
    let outcome = board.outcome(&work.id)?;
    let (Some(assignment), Some(submission)) = (outcome.attempt, outcome.evidence) else {
        return status(None, Reconcile, "stale_or_unsettled_submission");
    };
    if uncertain(assignment, submission) {
        return status(Some(submission), Reconcile, "unknown_effect");
    }
    if work.state == WorkState::Accepted {
        return if outcome.accepted && complete() {
            status(Some(submission), Complete, "accepted")
        } else {
            status(None, Reconcile, "invalid_acceptance")
        };
    }
    let (action, reason) = match route(work, assignment, Some(submission)) {
        ReviewRouting::Defer(reason @ ("awaiting_stop" | "verification_pending")) => {
            (Await, reason)
        }
        ReviewRouting::Defer(reason) => (Reconcile, reason),
        ReviewRouting::Review(reason) => (Verify, reason),
        ReviewRouting::Skip(reason @ "verified_single_artifact") => (
            if work.contract.user_acceptance_required {
                AwaitOwner
            } else {
                Review
            },
            reason,
        ),
        ReviewRouting::Skip(reason) => (Reconcile, reason),
    };
    status(Some(submission), action, reason)
}

pub(crate) fn route(
    work: &Ticket,
    assignment: &Assignment,
    submission: Option<&Submission>,
) -> ReviewRouting {
    use ReviewRouting::*;
    if work.archived || matches!(work.state, WorkState::Cancelled | WorkState::Accepted) {
        return Skip("inactive_work");
    }
    let Some(submission) = submission.filter(|_| {
        work.state == WorkState::Submitted && assignment.state == AssignmentState::Submitted
    }) else {
        return Defer("awaiting_submission");
    };
    if !assignment.process_stopped {
        return Defer("awaiting_stop");
    }
    if uncertain(assignment, submission) {
        return Defer("unknown_effect");
    }
    // The ledger normally removes failed submissions from the current slot
    // and handles rework. Never substitute a model opinion for its verdict.
    if let Some(check) = &submission.artifact_verification {
        if check.expected_sha256 != work.expected_artifact_sha256
            || check.required_new_files != work.required_new_files
        {
            return Defer("verification_mismatch");
        }
        match check.status {
            ArtifactVerificationStatus::Pending => return Defer("verification_pending"),
            ArtifactVerificationStatus::Failed => return Skip("verification_failed"),
            ArtifactVerificationStatus::Passed => {}
        }
    } else if work.expected_artifact_sha256.is_some() || !work.required_new_files.is_empty() {
        return Defer("verification_missing");
    }
    // Inspect the full plan and effect set, including rows outside the model preview.
    if assignment
        .effects
        .values()
        .any(|effect| effect.state != EffectState::Succeeded)
    {
        return Review("unconfirmed_effect");
    }
    if assignment.plan.steps.iter().any(|step| !step.completed) {
        return Review("unfinished_plan");
    }
    // A required path proves creation, and a digest proves only one artifact.
    if work.expected_artifact_sha256.is_none() {
        return Review("no_content_check");
    }
    if submission.artifacts.len() != 1 {
        return Review("partial_content_check");
    }
    Skip("verified_single_artifact")
}
