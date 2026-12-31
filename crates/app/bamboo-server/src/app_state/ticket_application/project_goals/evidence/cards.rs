//! Membership and proof are evaluated for every selected Work, including
//! cards that do not fit in the model's bounded view.
use super::{unavailable, MAX_TICKETS};
use bamboo_domain::ProjectId;
use bamboo_orchestration::project_scan as policy;
use bamboo_tickets::{
    ArtifactVerificationStatus, AssignmentState, RequestKind, RequestStatus, Result, Snapshot,
    StepStatus, Submission, Ticket, TicketKind, WorkState,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(super) struct Summary<'a> {
    pub(super) total: usize,
    pub(super) accepted: usize,
    pub(super) attention: bool,
    pub(super) attention_marker: Sha256,
    pub(super) pending: bool,
    pub(super) rows: Vec<Row<'a>>,
}

pub(super) struct Row<'a> {
    pub(super) work: &'a Ticket,
    pub(super) data: Value,
    pub(super) candidate: bool,
    rank: u8,
}

impl<'a> Summary<'a> {
    fn include(&mut self, row: Row<'a>) {
        self.rows.push(row);
        self.rows
            .sort_unstable_by_key(|r| (r.rank, policy::order(r.work)));
        if self.rows.len() > MAX_TICKETS {
            // Preserve a mix when either the attention or Ready queue alone
            // could hide every card from the other one.
            let urgent = self.rows.partition_point(|r| r.rank == 0);
            if urgent > MAX_TICKETS / 2 && self.rows[MAX_TICKETS].candidate {
                self.rows.remove(urgent - 1);
            } else {
                self.rows.pop();
            }
        }
    }
}

#[derive(Default)]
struct Signals<'a> {
    questions: usize,
    approvals: usize,
    request_seq: u64,
    submitted: usize,
    detached: Option<&'a Submission>,
}

type Selected<'a> = BTreeMap<&'a str, (&'a Ticket, Signals<'a>)>;

fn valid_id(id: &str) -> bool {
    // Native IDs are UUIDs. Keep legacy simple IDs but never display
    // arbitrary paths, fragments of prompts or multi-line metadata.
    !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

// Use exactly the same membership at proposal and approval. Settled
// cancellations and non-Work records do not occupy the active Work board.
pub(in super::super) fn empty_project(board: &Snapshot, project: &ProjectId) -> Result<bool> {
    Ok(selected(board, project, &[])?.is_empty())
}

fn selected<'a>(board: &'a Snapshot, project: &ProjectId, ids: &[String]) -> Result<Selected<'a>> {
    if ids.len() > MAX_TICKETS {
        return Err(unavailable());
    }
    // Match the active project board while keeping cancelled Work in
    // scope until every attempt is settled. Explicit IDs never disappear.
    let unsettled: BTreeSet<_> = board
        .assignments
        .values()
        .filter(|attempt| !attempt.resources_settled())
        .map(|attempt| attempt.work_id.as_str())
        .collect();
    let mut rows = BTreeMap::new();
    let mut include = |id: &str| {
        let work = board.tickets.get(id).ok_or_else(unavailable)?;
        if ids.is_empty() && work.state == WorkState::Cancelled && !unsettled.contains(id) {
            return Ok(());
        }
        if work.archived || work.kind != TicketKind::Work {
            return if ids.is_empty() {
                Ok(())
            } else {
                Err(unavailable())
            };
        }
        if work.id != id
            || !valid_id(id)
            || work.scope_id != board.binding.scope_id
            || board.project.links.get(id) != Some(project)
            || work
                .depends_on
                .iter()
                .chain(work.parent.iter())
                .any(|other| {
                    board.project.links.get(other) != Some(project)
                        || board
                            .tickets
                            .get(other)
                            .is_none_or(|t| t.id != *other || t.scope_id != board.binding.scope_id)
                })
            || rows
                .insert(work.id.as_str(), (work, Signals::default()))
                .is_some()
        {
            return Err(unavailable());
        }
        Ok(())
    };
    if ids.is_empty() {
        for (id, owner) in &board.project.links {
            if owner == project {
                include(id)?;
            }
        }
    } else {
        for id in ids {
            include(id)?;
        }
    }
    // Index only the selected lifetimes. An old approval, question or
    // submission cannot stand in for a newer attempt.
    for request in board.requests.values() {
        let Some((work, signals)) = rows.get_mut(request.work_id.as_str()) else {
            continue;
        };
        if request.generation != work.generation
            || request.contract_revision != work.contract_revision
        {
            continue;
        }
        signals.request_seq = signals.request_seq.max(request.updated_seq);
        if request.status == RequestStatus::Open {
            match request.kind {
                RequestKind::Question => signals.questions += 1,
                RequestKind::Approval { .. } => signals.approvals += 1,
            }
        }
    }
    for submission in board.submissions.values() {
        let Some((work, signals)) = rows.get_mut(submission.work_id.as_str()) else {
            continue;
        };
        if !submission.stale && submission.contract_revision == work.contract_revision {
            signals.submitted += 1;
            if submission.generation == work.generation
                && work.current_submission.is_none()
                && matches!(work.state, WorkState::Ready | WorkState::Blocked)
            {
                signals.detached = Some(submission);
            }
        }
    }
    Ok(rows)
}

// A returned or reopened Ready card may get one correction for this
// contract. Never reject, reopen, resume, approve or accept on its behalf.
fn rework(board: &Snapshot, work: &Ticket, signals: &Signals<'_>) -> Option<&'static str> {
    let submission = signals.detached?;
    let stopped = board
        .assignments
        .get(&submission.assignment_id)
        .is_some_and(|a| {
            a.id == submission.assignment_id
                && a.work_id == work.id
                && a.generation == work.generation
                && a.contract_revision == work.contract_revision
                && a.authority_epoch == board.authority_epoch
                && a.runtime.as_ref() == Some(&submission.runtime)
                && a.state == AssignmentState::Submitted
                && a.resources_settled()
        });
    Some(if signals.submitted > 1 || !stopped {
        "review_previous_attempt"
    } else if submission
        .artifact_verification
        .as_ref()
        .is_some_and(|v| v.status == ArtifactVerificationStatus::Failed)
    {
        if board.failed_verification(&work.id).is_some() {
            "verification_failed"
        } else {
            "review_previous_attempt"
        }
    } else {
        "returned_or_reopened"
    })
}

pub(super) fn summarize<'a>(
    board: &'a Snapshot,
    project: &ProjectId,
    ids: &[String],
    dispatch: bool,
    marker: &mut Sha256,
) -> Result<Summary<'a>> {
    let rows = selected(board, project, ids)?;
    let completed = if rows.values().any(|(w, _)| w.state == WorkState::Accepted) {
        board.completed_objectives()
    } else {
        BTreeSet::new()
    };
    let mut result = Summary {
        total: rows.len(),
        ..Summary::default()
    };
    for (id, (work, signals)) in rows {
        let outcome = board.outcome(id).ok_or_else(unavailable)?;
        let has_evidence = outcome
            .evidence
            .is_some_and(|s| !s.evidence.is_empty() && !s.artifacts.is_empty());
        let accepted = outcome.accepted
            && completed.contains(id)
            && has_evidence
            && !work.paused
            && work.blocked.is_none();
        let stopped = outcome.attempt.is_some_and(|a| a.process_stopped);
        let dependencies = board.dependencies_ready(work);
        let questions = signals.questions
            + work
                .draft_brief
                .as_ref()
                .map_or(0, |b| b.open_questions.len());
        let correction = rework(board, work, &signals);
        let blocker = if work.state == WorkState::Cancelled {
            Some("cancelled")
        } else if work.paused {
            Some("paused")
        } else if signals.approvals > 0 {
            Some("approval")
        } else if questions > 0 {
            Some("question")
        } else if correction == Some("review_previous_attempt") {
            correction
        } else if work.state == WorkState::Blocked || work.blocked.is_some() {
            Some("blocked")
        } else if work.state == WorkState::Active
            && outcome.attempt.is_some_and(|a| {
                matches!(
                    a.state,
                    AssignmentState::Blocked
                        | AssignmentState::Failed
                        | AssignmentState::OutcomeUnknown
                ) || a
                    .plan
                    .steps
                    .iter()
                    .any(|step| !step.completed && step.status == Some(StepStatus::Blocked))
            })
        {
            Some("attempt_blocked")
        } else if work.state == WorkState::Accepted && !accepted {
            Some("acceptance_unverified")
        } else if work.state == WorkState::Submitted {
            Some(if !has_evidence {
                "missing_evidence"
            } else if !stopped {
                "await_stop"
            } else {
                "await_acceptance"
            })
        } else if work.state == WorkState::Ready && !dependencies {
            Some("dependencies")
        } else if work.state == WorkState::Ready && !policy::eligible(board, project, work) {
            Some(match policy::blocker(board, work) {
                Some(policy::Blocker::ToolContract) => "tool_contract",
                _ => "not_startable",
            })
        } else {
            None
        };
        let attention = matches!(
            blocker,
            Some(
                "approval"
                    | "cancelled"
                    | "question"
                    | "review_previous_attempt"
                    | "blocked"
                    | "attempt_blocked"
                    | "tool_contract"
                    | "acceptance_unverified"
                    | "missing_evidence"
                    | "await_acceptance"
            )
        );
        let candidate = dispatch
            && work.record_revision != 0
            && work.state == WorkState::Ready
            && blocker.is_none();
        result.attention |= attention;
        result.accepted += usize::from(accepted);
        result.pending |= !work.paused
            && !attention
            && matches!(
                work.state,
                WorkState::Active | WorkState::Submitted | WorkState::Ready
            );
        let mut data = json!({
            "work_id":id, "record_revision":work.record_revision, "generation":work.generation,
            "state":work.state, "priority":work.priority, "candidate":candidate, "rework":correction,
            "dependencies":work.depends_on.len(), "dependencies_ready":dependencies,
            "open_questions":questions, "open_approvals":signals.approvals, "blocker":blocker,
            "accepted":accepted,
        });
        if work.state == WorkState::Accepted && !accepted {
            data["state"] = json!("acceptance_unverified");
        }
        if let Some(a) = outcome.attempt {
            data["attempt"] = json!({
                "state":a.state, "stopped":a.process_stopped,
                "steps":a.plan.steps.len(), "completed_steps":a.plan.steps.iter().filter(|step| step.completed).count(),
            });
        }
        if let Some(s) = outcome.evidence {
            data["submission"] = json!({
                "evidence":s.evidence.len(), "artifacts":s.artifacts.len(),
                "verification":s.artifact_verification.as_ref().map(|v| v.status),
                "owner_required":work.contract.user_acceptance_required,
            });
        }
        // Include changes outside the visible page and replacing an input
        // with another accepted submission. Never use global board churn.
        for dep in &work.depends_on {
            let input = &board.tickets[dep];
            marker.update(serde_json::to_vec(&(
                dep,
                input.record_revision,
                &input.accepted_submission,
            ))?);
        }
        marker.update(serde_json::to_vec(&(
            &data,
            work.contract_revision,
            signals.request_seq,
            outcome
                .attempt
                .map(|a| (&a.id, a.record_revision, a.plan.plan_revision)),
            outcome
                .evidence
                .or(signals.detached)
                .map(|s| (&s.id, s.updated_seq)),
        ))?);
        let rank = if attention {
            // A replacement submission or question is a new owner decision,
            // even when counts and the first page of tickets are identical.
            result.attention_marker.update(serde_json::to_vec(&(
                id,
                work.generation,
                work.contract_revision,
                blocker,
                signals.request_seq,
                outcome
                    .evidence
                    .or(signals.detached)
                    .map(|s| (&s.id, s.updated_seq)),
            ))?);
            0
        } else if candidate {
            1
        } else if accepted {
            3
        } else {
            2
        };
        result.include(Row {
            work,
            data,
            candidate,
            rank,
        });
    }
    Ok(result)
}
