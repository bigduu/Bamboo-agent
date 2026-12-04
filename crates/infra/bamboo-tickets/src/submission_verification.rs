//! A Work owner's exact artifact requirement and its submission-bound verdict.
use crate::controls::matching_submission_assignment;
use crate::service::touch;
use crate::store::MANAGED_ARTIFACT_PREFIX;
use crate::{
    Artifact, ArtifactVerificationStatus, AssignmentState, Authority, BlockReason, Error,
    Operation, Result, Snapshot, Submission, Ticket, TicketKind, WorkState,
};

// Older writers must refuse an authority whose acceptance rules they cannot enforce.
pub(crate) const SCHEMA: u32 = 9;

pub(crate) fn configure(
    snapshot: &mut Snapshot,
    authority: &Authority,
    work_id: &str,
    expected_sha256: Option<&str>,
) -> Result<()> {
    authority.user()?;
    if expected_sha256.is_some_and(|sha| !valid_sha256(sha)) {
        return Err(Error::InvalidTransition(
            "expected artifact SHA-256 must be 64 lowercase hexadecimal digits".into(),
        ));
    }
    let work = snapshot
        .tickets
        .get_mut(work_id)
        .ok_or_else(|| Error::InvalidTransition("Work not found".into()))?;
    if work.kind != TicketKind::Work
        || !matches!(work.state, WorkState::Draft | WorkState::Ready)
        || work.archived
        || work.active_assignment.is_some()
        || work.current_submission.is_some()
    {
        return Err(Error::InvalidTransition(
            "artifact verification requires a Draft or Ready Work without an active submission or assignment"
                .into(),
        ));
    }
    if work.expected_artifact_sha256.as_deref() != expected_sha256 {
        work.expected_artifact_sha256 = expected_sha256.map(str::to_owned);
        touch(work, snapshot.seq);
        snapshot.schema = snapshot.schema.max(SCHEMA);
    }
    Ok(())
}

pub(crate) fn check_acceptance(work: &Ticket, submission: &Submission) -> Result<()> {
    if let Some(sha) = &work.expected_artifact_sha256 {
        if !submission
            .artifact_verification
            .as_ref()
            .is_some_and(|check| {
                &check.expected_sha256 == sha && check.status == ArtifactVerificationStatus::Passed
            })
        {
            return Err(Error::ResourceBlocked(
                "acceptance awaits the current submission's required artifact verification".into(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn after_operation(snapshot: &mut Snapshot, operation: &Operation) {
    if snapshot.schema < SCHEMA {
        return;
    }
    match operation {
        Operation::Submit { assignment_id, .. }
        | Operation::RuntimeStopped { assignment_id, .. }
        | Operation::ConfirmStopped { assignment_id, .. } => {
            let work_id = snapshot.assignments[assignment_id].work_id.clone();
            complete(snapshot, &work_id, Some(assignment_id));
        }
        Operation::Archive {
            ticket_id,
            archived: false,
        } => complete(snapshot, ticket_id, None),
        _ => {}
    }
}

fn complete(snapshot: &mut Snapshot, work_id: &str, expected_assignment: Option<&str>) {
    let work = &snapshot.tickets[work_id];
    if work.state != WorkState::Submitted || work.archived {
        return;
    }
    let Some(submission_id) = &work.current_submission else {
        return;
    };
    let Some(submission) = snapshot.submissions.get(submission_id) else {
        return;
    };
    let Some(check) = submission
        .artifact_verification
        .as_ref()
        .filter(|check| check.status == ArtifactVerificationStatus::Pending)
    else {
        return;
    };
    let Some(assignment) = matching_submission_assignment(snapshot, work, submission) else {
        return;
    };
    if expected_assignment.is_some_and(|expected| expected != assignment.id)
        || !assignment.process_stopped
        || assignment.state != AssignmentState::Submitted
    {
        return;
    }

    // Publication reads and verifies every managed artifact referenced by the
    // snapshot before committing HEAD. A matching digest on an external URI
    // cannot satisfy this rule.
    let passed = has_managed_artifact(submission, &check.expected_sha256);
    let rework_exhausted =
        !passed && previous_failure(snapshot, work, &check.expected_sha256).is_some();
    let blocked = rework_exhausted.then(|| BlockReason {
        reason: format!(
            "Submission {} omitted the required managed artifact with SHA-256 {} after rework",
            submission.id, check.expected_sha256
        ),
        resume_state: WorkState::Ready,
    });
    let submission = snapshot
        .submissions
        .get_mut(submission_id)
        .expect("current submission");
    submission
        .artifact_verification
        .as_mut()
        .expect("pending check")
        .status = if passed {
        ArtifactVerificationStatus::Passed
    } else {
        ArtifactVerificationStatus::Failed
    };
    submission.updated_seq = snapshot.seq;

    let work = snapshot.tickets.get_mut(work_id).expect("current Work");
    if !passed {
        work.current_submission = None;
        work.state = if blocked.is_some() {
            WorkState::Blocked
        } else {
            WorkState::Ready
        };
        work.blocked = blocked;
    }
    touch(work, snapshot.seq);
}

pub(crate) fn append_worker_requirement(
    snapshot: &Snapshot,
    work: &Ticket,
    instruction: &mut String,
) {
    let Some(sha) = &work.expected_artifact_sha256 else {
        return;
    };
    instruction.push_str(&format!(
        " Include a managed artifact whose exact bytes have SHA-256 {sha}."
    ));
    if let Some(previous) = previous_failure(snapshot, work, sha) {
        instruction.push_str(&format!(
            " The host returned previous submission {} for rework because it omitted that artifact.",
            previous.id
        ));
    }
}

fn previous_failure<'a>(
    snapshot: &'a Snapshot,
    work: &Ticket,
    sha: &str,
) -> Option<&'a Submission> {
    snapshot
        .submissions
        .values()
        .filter(|submission| {
            submission.work_id == work.id
                && submission.contract_revision == work.contract_revision
                && submission.generation < work.generation
                && submission
                    .artifact_verification
                    .as_ref()
                    .is_some_and(|check| {
                        check.expected_sha256 == sha
                            && check.status == ArtifactVerificationStatus::Failed
                    })
        })
        .max_by_key(|submission| submission.generation)
}

fn has_managed_artifact(submission: &Submission, sha: &str) -> bool {
    submission.artifacts.iter().any(|Artifact { uri, sha256 }| {
        sha256 == sha && uri.strip_prefix(MANAGED_ARTIFACT_PREFIX) == Some(sha)
    })
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(crate) fn validate(snapshot: &Snapshot) -> Result<()> {
    for work in snapshot.tickets.values() {
        if let Some(sha) = &work.expected_artifact_sha256 {
            if snapshot.schema < SCHEMA || work.kind != TicketKind::Work || !valid_sha256(sha) {
                return Err(Error::InvalidTransition(
                    "invalid Work artifact requirement".into(),
                ));
            }
            if work.state == WorkState::Accepted {
                let submission = work
                    .accepted_submission
                    .as_ref()
                    .and_then(|id| snapshot.submissions.get(id))
                    .ok_or_else(|| {
                        Error::InvalidTransition("accepted submission missing".into())
                    })?;
                check_acceptance(work, submission)?;
            }
        }
    }
    for submission in snapshot.submissions.values() {
        if let Some(check) = &submission.artifact_verification {
            if snapshot.schema < SCHEMA || submission.stale || !valid_sha256(&check.expected_sha256)
            {
                return Err(Error::InvalidTransition(
                    "invalid submission artifact check".into(),
                ));
            }
            let matches = has_managed_artifact(submission, &check.expected_sha256);
            if matches!(check.status, ArtifactVerificationStatus::Passed) && !matches
                || matches!(check.status, ArtifactVerificationStatus::Failed) && matches
            {
                return Err(Error::InvalidTransition(
                    "artifact verification differs from the submission's managed artifacts".into(),
                ));
            }
        }
    }
    Ok(())
}
