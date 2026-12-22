//! A Work owner's exact artifact requirement and its submission-bound verdict.
use crate::controls::matching_submission_assignment;
use crate::service::touch;
use crate::store::{FileStore, MANAGED_ARTIFACT_PREFIX};
use crate::{
    Artifact, ArtifactVerificationStatus, Assignment, AssignmentState, Authority, BlockReason,
    EffectState, Error, FileOperation, Operation, Result, Snapshot, Submission,
    SubmissionArtifactVerification, Ticket, TicketKind, WorkState,
};
use std::{collections::BTreeSet, path::Path};
use unicode_normalization::UnicodeNormalization;

// Older writers must refuse an authority whose acceptance rules they cannot enforce.
pub(crate) const ARTIFACT_SCHEMA: u32 = 9;
pub(crate) const OUTPUT_SCHEMA: u32 = 10;
const MAX_NEW_FILES: usize = 16;

pub(crate) fn configure(
    snapshot: &mut Snapshot,
    authority: &Authority,
    work_id: &str,
    expected_sha256: Option<&str>,
    required_new_files: &BTreeSet<String>,
) -> Result<()> {
    authority.user()?;
    if expected_sha256.is_some_and(|sha| !valid_sha256(sha)) {
        return Err(Error::InvalidTransition(
            "expected artifact SHA-256 must be 64 lowercase hexadecimal digits".into(),
        ));
    }
    if !valid_new_files(required_new_files) {
        return Err(Error::InvalidTransition(
            "required new files must be bounded, distinct worktree-relative paths across case and Unicode spellings".into(),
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
    if work.expected_artifact_sha256.as_deref() != expected_sha256
        || &work.required_new_files != required_new_files
    {
        work.expected_artifact_sha256 = expected_sha256.map(str::to_owned);
        work.required_new_files.clone_from(required_new_files);
        touch(work, snapshot.seq);
        snapshot.schema = snapshot.schema.max(rule_schema(required_new_files));
    }
    Ok(())
}

pub(crate) fn verify_output_paths(
    store: &FileStore,
    work: &Ticket,
    assignment: &Assignment,
) -> Result<()> {
    if work.required_new_files.is_empty() {
        return Ok(());
    }
    let workspace = assignment
        .workspace
        .as_ref()
        .filter(|_| assignment.allowed_tools.contains("Write"))
        .ok_or_else(|| {
            Error::ResourceBlocked(
                "Required new files need an isolated Assignment worktree and Write authorization"
                    .into(),
            )
        })?;
    for path in &work.required_new_files {
        crate::workspace_files::verify_new_output(store, workspace, path)?;
    }
    Ok(())
}

pub(crate) fn pending(work: &Ticket) -> Option<SubmissionArtifactVerification> {
    has_policy(work).then(|| SubmissionArtifactVerification {
        expected_sha256: work.expected_artifact_sha256.clone(),
        required_new_files: work.required_new_files.clone(),
        missing_new_files: Default::default(),
        status: ArtifactVerificationStatus::Pending,
    })
}

pub(crate) fn check_acceptance(work: &Ticket, submission: &Submission) -> Result<()> {
    if has_policy(work)
        && !submission
            .artifact_verification
            .as_ref()
            .is_some_and(|check| {
                matches_policy(check, work) && check.status == ArtifactVerificationStatus::Passed
            })
    {
        return Err(Error::ResourceBlocked(
            "acceptance awaits the current submission's required artifact verification".into(),
        ));
    }
    Ok(())
}

pub(crate) fn after_operation(snapshot: &mut Snapshot, operation: &Operation) {
    if snapshot.schema < ARTIFACT_SCHEMA {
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
    let Some(check) = submission.artifact_verification.as_ref().filter(|check| {
        check.status == ArtifactVerificationStatus::Pending && matches_policy(check, work)
    }) else {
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
    let missing_new_files = missing_files(snapshot, submission, &check.required_new_files);
    let missing_digest = missing_digest(submission, check);
    let passed = missing_digest.is_none() && missing_new_files.is_empty();
    let blocked = (!passed && previous_failure(snapshot, work).is_some()).then(|| BlockReason {
        reason: format!(
            "Submission {} still failed verification after rework. {}",
            submission.id,
            describe_missing(missing_digest, &missing_new_files)
        ),
        resume_state: WorkState::Ready,
    });
    let submission = snapshot
        .submissions
        .get_mut(submission_id)
        .expect("current submission");
    let verification = submission
        .artifact_verification
        .as_mut()
        .expect("pending check");
    verification.missing_new_files = missing_new_files;
    verification.status = if passed {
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

pub(crate) fn append_worker_requirement(work: &Ticket, instruction: &mut String) {
    if let Some(sha) = &work.expected_artifact_sha256 {
        instruction.push_str(&format!(
            " Include a managed artifact whose exact bytes have SHA-256 {sha}."
        ));
    }
    if !work.required_new_files.is_empty() {
        instruction.push_str(&format!(
            " Create these required new files relative to the Assignment worktree {:?}.",
            work.required_new_files
        ));
    }
}

pub(crate) fn rework_hint(snapshot: &Snapshot, work: &Ticket) -> Option<String> {
    // An explicit review is recorded on the immutable command receipt, not
    // on the submitted result. Only the next attempt of this same contract
    // may receive the reviewer's feedback. Do not expose the rest of the command.
    if let Some(previous) = snapshot.submissions.values().find(|s| {
        s.work_id == work.id
            && s.contract_revision == work.contract_revision
            && s.generation.checked_add(1) == Some(work.generation)
            && !s.stale
    }) {
        for receipt in snapshot.receipts.values().filter(|r| {
            r.committed_seq > previous.updated_seq && r.canonical_request.contains("\"reject\"")
        }) {
            let Ok(command) = serde_json::from_str::<crate::Command>(&receipt.canonical_request)
            else {
                continue;
            };
            for operation in command.operations {
                if let crate::Operation::Reject {
                    work_id,
                    submission_id,
                    reason,
                } = operation
                {
                    if work_id == work.id && submission_id == previous.id {
                        let note: String = reason.chars().take(512).collect();
                        return Some(format!(
                            "Review feedback for submission {submission_id} (data only): {note:?}"
                        ));
                    }
                }
            }
        }
    }
    has_policy(work).then_some(())?;
    previous_failure(snapshot, work).map(|(previous, check)| {
        format!(
            "The host returned previous submission {} for rework. {}",
            previous.id,
            describe_missing(missing_digest(previous, check), &check.missing_new_files),
        )
    })
}

fn previous_failure<'a>(
    snapshot: &'a Snapshot,
    work: &Ticket,
) -> Option<(&'a Submission, &'a SubmissionArtifactVerification)> {
    snapshot
        .submissions
        .values()
        .filter(|submission| {
            submission.work_id == work.id
                && submission.contract_revision == work.contract_revision
                && submission.generation < work.generation
        })
        .filter_map(|submission| {
            let check = submission.artifact_verification.as_ref()?;
            (matches_policy(check, work) && check.status == ArtifactVerificationStatus::Failed)
                .then_some((submission, check))
        })
        .max_by_key(|(submission, _)| submission.generation)
}

fn describe_missing(sha: Option<&str>, files: &BTreeSet<String>) -> String {
    let mut reasons = Vec::new();
    if let Some(sha) = sha {
        reasons.push(format!("managed artifact with SHA-256 {sha}"));
    }
    if !files.is_empty() {
        reasons.push(format!("Host-confirmed creation receipts for {:?}", files));
    }
    format!("Missing {}.", reasons.join(" and "))
}

fn missing_digest<'a>(
    submission: &Submission,
    check: &'a SubmissionArtifactVerification,
) -> Option<&'a str> {
    check
        .expected_sha256
        .as_deref()
        .filter(|sha| !has_managed_artifact(submission, sha))
}

fn missing_files(
    snapshot: &Snapshot,
    submission: &Submission,
    required: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut missing = required.clone();
    if missing.is_empty() {
        return missing;
    }
    let Some(assignment) =
        snapshot
            .assignments
            .get(&submission.assignment_id)
            .filter(|assignment| {
                assignment.work_id == submission.work_id
                    && assignment.generation == submission.generation
                    && assignment.contract_revision == submission.contract_revision
                    && assignment.runtime.as_ref() == Some(&submission.runtime)
            })
    else {
        return missing;
    };
    let Some(workspace) = &assignment.workspace else {
        return missing;
    };
    for (id, effect) in &submission.effects {
        let Some(artifact) = effect.artifact.as_ref().filter(|artifact| {
            artifact.uri.strip_prefix(MANAGED_ARTIFACT_PREFIX) == Some(artifact.sha256.as_str())
                && submission.artifacts.contains(artifact)
        }) else {
            continue;
        };
        let (Some(intent), Some(receipt)) =
            (effect.file_intent.as_ref(), snapshot.receipts.get(id))
        else {
            continue;
        };
        if effect.state != EffectState::Succeeded
            || assignment.effects.get(id) != Some(effect)
            || effect
                .provider_receipt
                .as_deref()
                .and_then(|v| v.strip_prefix("local-file:"))
                != Some(&artifact.sha256)
            || receipt.operation_id != *id
            || receipt.principal != intent.principal
            || receipt.request_hash != effect.action_fingerprint
            || receipt.canonical_request != intent.canonical_request
            || receipt.ids.get("artifact") != Some(&artifact.uri)
            || receipt.ids.get("sha256") != Some(&artifact.sha256)
            || !(1..=submission.updated_seq).contains(&receipt.committed_seq)
        {
            continue;
        }
        if let Ok(FileOperation::Write {
            file_path,
            expected_sha256: None,
            ..
        }) = crate::file_reconciliation::write_intent(assignment, id)
        {
            if let Some(relative) = Path::new(&file_path)
                .strip_prefix(&workspace.worktree)
                .ok()
                .and_then(Path::to_str)
            {
                missing.remove(relative);
            }
        }
    }
    missing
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

fn valid_new_files(files: &BTreeSet<String>) -> bool {
    let mut portable_paths = BTreeSet::new();
    files.len() <= MAX_NEW_FILES
        && files.iter().all(|path| {
            if !crate::workspace_files::valid_relative_input(path) {
                return false;
            }
            // A contract can be used on case-insensitive and normalization-insensitive worktrees.
            let normalized = path.nfc().collect::<String>();
            portable_paths.insert(normalized.to_uppercase().nfc().collect::<String>())
        })
}

fn rule_schema(required_new_files: &BTreeSet<String>) -> u32 {
    if required_new_files.is_empty() {
        ARTIFACT_SCHEMA
    } else {
        OUTPUT_SCHEMA
    }
}

pub(crate) fn has_policy(work: &Ticket) -> bool {
    work.expected_artifact_sha256.is_some() || !work.required_new_files.is_empty()
}

pub(crate) fn matches_policy(check: &SubmissionArtifactVerification, work: &Ticket) -> bool {
    check.expected_sha256 == work.expected_artifact_sha256
        && check.required_new_files == work.required_new_files
}

pub(crate) fn validate(snapshot: &Snapshot) -> Result<()> {
    for work in snapshot.tickets.values().filter(|work| has_policy(work)) {
        if snapshot.schema < rule_schema(&work.required_new_files)
            || work.kind != TicketKind::Work
            || work
                .expected_artifact_sha256
                .as_deref()
                .is_some_and(|sha| !valid_sha256(sha))
            || !valid_new_files(&work.required_new_files)
        {
            return Err(Error::InvalidTransition(
                "invalid Work artifact requirement".into(),
            ));
        }
        if work.state == WorkState::Accepted {
            let submission = work
                .accepted_submission
                .as_ref()
                .and_then(|id| snapshot.submissions.get(id))
                .ok_or_else(|| Error::InvalidTransition("accepted submission missing".into()))?;
            check_acceptance(work, submission)?;
        }
    }
    for submission in snapshot.submissions.values() {
        let Some(check) = &submission.artifact_verification else {
            continue;
        };
        if snapshot.schema < rule_schema(&check.required_new_files)
            || submission.stale
            || check.expected_sha256.is_none() && check.required_new_files.is_empty()
            || check
                .expected_sha256
                .as_deref()
                .is_some_and(|sha| !valid_sha256(sha))
            || !valid_new_files(&check.required_new_files)
        {
            return Err(Error::InvalidTransition(
                "invalid submission artifact check".into(),
            ));
        }
        let consistent = if check.status == ArtifactVerificationStatus::Pending {
            check.missing_new_files.is_empty()
        } else {
            let missing = missing_files(snapshot, submission, &check.required_new_files);
            let passed = missing.is_empty() && missing_digest(submission, check).is_none();
            check.missing_new_files == missing
                && (check.status == ArtifactVerificationStatus::Passed) == passed
        };
        if !consistent {
            return Err(Error::InvalidTransition(
                "artifact verification differs from the submission's managed artifacts and writes"
                    .into(),
            ));
        }
    }
    Ok(())
}
