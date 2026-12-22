//! Only a Supervisor request opts in. Never spend on an active attempt or
//! treat a deterministic artifact check as authority to accept a delivery.
use super::{preview, WorkReviewEvidence};
use bamboo_tickets::{
    canonical_bytes, content_hash, ArtifactVerificationStatus, Assignment, Error, Result,
    Submission, Ticket,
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
            routing: crate::verification::route(work, assignment, submission),
            verification: submission
                .and_then(|s| s.artifact_verification.as_ref())
                .map(|v| v.status),
            acceptance,
            worker_claims,
            text_truncated: shortened || clipped,
        }
    }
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
