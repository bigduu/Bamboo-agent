//! Only a Supervisor request opts in. Never spend on an active attempt or
//! treat a deterministic artifact check as authority to accept a delivery.
use super::{preview, WorkReviewEvidence};
use bamboo_tickets::{
    canonical_bytes, content_hash, ArtifactVerificationStatus, Assignment, AssignmentState,
    EffectState, Error, Result, Submission, Ticket, WorkState,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkReviewMode {
    #[default]
    Manual,
    Auto,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "decision", content = "reason", rename_all = "snake_case")]
pub enum ReviewRouting {
    Defer(&'static str),
    Skip(&'static str),
    Review(&'static str),
}

#[derive(Clone, Debug, Serialize)]
pub(super) struct AutomaticEvidence {
    pub routing: ReviewRouting,
    verification: Option<ArtifactVerificationStatus>,
    acceptance: Vec<String>,
    worker_claims: Vec<String>,
    text_truncated: bool,
}

fn excerpts(lines: &[String]) -> (Vec<String>, bool) {
    let shown: Vec<_> = lines.iter().take(4).map(|s| preview(s, 240)).collect();
    let truncated = lines.len() > shown.len()
        || lines
            .iter()
            .zip(&shown)
            .any(|(line, excerpt)| line != excerpt);
    (shown, truncated)
}

impl AutomaticEvidence {
    pub(super) fn capture(
        work: &Ticket,
        assignment: &Assignment,
        submission: Option<&Submission>,
    ) -> Self {
        let (acceptance, shortened) = excerpts(&work.contract.acceptance);
        let (worker_claims, clipped) = excerpts(submission.map_or(&[], |s| s.evidence.as_slice()));
        Self {
            routing: route(work, assignment, submission),
            verification: submission
                .and_then(|s| s.artifact_verification.as_ref())
                .map(|v| v.status),
            acceptance,
            worker_claims,
            text_truncated: shortened || clipped,
        }
    }
}

fn route(work: &Ticket, assignment: &Assignment, submission: Option<&Submission>) -> ReviewRouting {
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

impl WorkReviewEvidence {
    pub fn routing(&self) -> Option<ReviewRouting> {
        self.automatic.as_ref().map(|a| a.routing)
    }

    /// Accounting writes and unrelated ledger changes must not buy another
    /// opinion. Manual UUIDs cannot collide with the automatic namespace.
    pub fn operation_id(&self, manual_id: &str) -> Result<String> {
        match self.routing() {
            None => Ok(manual_id.to_owned()),
            Some(ReviewRouting::Review(_)) => {
                let submission = self.submission_id.as_ref().ok_or(Error::RevisionConflict)?;
                let key = canonical_bytes(&(&self.scope, self.contract_revision, submission))?;
                Ok(format!("auto/{}", content_hash(&key)))
            }
            _ => Err(Error::RevisionConflict),
        }
    }
}
