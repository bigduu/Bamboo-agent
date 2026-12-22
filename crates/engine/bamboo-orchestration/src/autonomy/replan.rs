//! Bounded recovery guidance for stopped attempts owned by this Supervisor.
//! Never turn a failed execution, a plan edit, or a recovered checkpoint into
//! authorization to reopen Work. The Ticket writer remains the only arbiter.
use bamboo_domain::SessionMessageId;
use bamboo_tickets::{
    Assignment, AssignmentState, EffectState, RequestStatus, Snapshot, Ticket, WorkState,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const MAX_FAILURES: u8 = 3;
const MAX_EVIDENCE: usize = 16;

#[derive(Default, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct History(BTreeMap<String, Entry>);

#[derive(Serialize, Deserialize)]
struct Entry {
    epoch: u64,
    contract: u64,
    generation: u64,
    approach: String,
    plan: String,
    evidence: BTreeSet<String>,
    failures: u8,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Response {
    Investigate,
    ChangeApproach,
    RevisedPlanOnly,
    AlternateRoute,
    PreserveProgress,
    ReconcileEffects,
    Escalate,
}

impl Response {
    pub(super) fn instruction(&self) -> &'static str {
        match self {
            Self::Investigate => "Inspect the exact stopped attempt once. Identify the failure and choose a bounded investigation or a revised plan with fresh evidence.",
            Self::ChangeApproach => "The same approach failed again without more evidence. Choose a different authorized route or decompose the failing step. Explain what changes before acting. If neither fits, report the concrete blocker.",
            Self::RevisedPlanOnly => "The plan changed but the same execution failed without fresh evidence. Use a different authorized route or report the concrete blocker. A changed checklist does not prove progress.",
            Self::AlternateRoute => "A different route failed. Compare the observed failure with the previous one in a bounded investigation. Do not cycle back to a failed route. Report the unresolved blocker if no safe alternative remains.",
            Self::PreserveProgress => "The failed attempt recorded additional effects. Verify their receipts, preserve valid results and plan only the missing checks. Never replay a successful effect.",
            Self::ReconcileEffects => "The outcome is uncertain. Reconcile existing side effects with the authorized owner. Do not retry, reopen or reassign.",
            Self::Escalate => "The autonomous recovery limit is reached. Stop retries and report the exact blocker and required external decision.",
        }
    }
}

impl History {
    pub(super) fn valid(&self) -> bool {
        self.0.len() <= super::LIMIT
            && self.0.values().all(|entry| {
                entry.failures > 0
                    && entry.failures <= MAX_FAILURES
                    && entry.approach.len() <= 128
                    && entry.plan.len() <= 128
                    && entry.evidence.len() <= MAX_EVIDENCE
                    && entry.evidence.iter().all(|e| e.len() <= 128)
            })
    }

    pub(super) fn observe(
        &mut self,
        board: &Snapshot,
        work: &Ticket,
        expected: Option<&str>,
    ) -> Option<Response> {
        let id = expected?;
        if work.state != WorkState::Blocked
            || work.paused
            || work.archived
            || work.active_assignment.as_deref() != Some(id)
            || work.blocked.is_none()
            || work.current_submission.is_some()
        {
            return None;
        }
        let attempt = board.assignments.get(id)?;
        let intent = board.intents.get(&attempt.dispatch_key)?;
        let spec = &intent.immutable_spec;
        let receipt = attempt.runtime.as_ref()?;
        if receipt.dispatch_key != attempt.dispatch_key
            || intent.dispatch_key != attempt.dispatch_key
            || receipt.spec_hash != intent.spec_hash
            || attempt.id != id
            || attempt.work_id != work.id
            || !attempt.process_stopped
            || attempt.authority_epoch != board.authority_epoch
            || attempt.contract_revision != work.contract_revision
            || attempt.generation != work.generation
            || attempt.awaiting_request.is_some()
            || board
                .requests
                .values()
                .any(|request| request.work_id == work.id && request.status == RequestStatus::Open)
            || !matches!(
                attempt.state,
                AssignmentState::Failed | AssignmentState::OutcomeUnknown
            )
            || intent.assignment_id != id
            || spec.binding != board.binding
            || spec.assignment_id != id
            || spec.generation != work.generation
            || spec.work_id != work.id
            || spec.contract_revision != work.contract_revision
            || spec.authority_epoch != board.authority_epoch
            || intent.receipt.as_ref()? != receipt
        {
            return None;
        }
        let previous = self.0.get(&work.id).filter(|entry| {
            entry.epoch == board.authority_epoch && entry.contract == work.contract_revision
        });
        if previous.is_some_and(|entry| {
            entry.generation >= work.generation || entry.failures >= MAX_FAILURES
        }) || (self.0.len() >= super::LIMIT && !self.0.contains_key(&work.id))
        {
            return None;
        }
        // Exclude assignment IDs, run IDs and model-authored plan prose.
        let approach = SessionMessageId::stable(
            "objective-failed-approach",
            &json!([
                spec.managed_root.as_ref().map(|r| &r.model),
                spec.workspace.as_ref().map(|w| (&w.repo, &w.base_commit)),
                spec.contract.allowed_tools,
                spec.dependency_inputs,
                attempt
                    .effects
                    .values()
                    .filter(|effect| effect.state == EffectState::FailedBeforeEffect)
                    .map(|effect| &effect.action_fingerprint)
                    .collect::<BTreeSet<_>>()
            ]),
        )
        .to_string();
        // Retain only the digest. Plan text and completion flags cannot prove
        // progress or reset the failure budget.
        let plan = SessionMessageId::stable(
            "objective-local-plan",
            &json!(attempt
                .plan
                .steps
                .iter()
                .map(|s| s.title.trim())
                .collect::<Vec<_>>()),
        )
        .to_string();
        let mut evidence = previous
            .map(|entry| entry.evidence.clone())
            .unwrap_or_default();
        let before = evidence.len();
        observe_effects(attempt, &mut evidence);
        let failures = previous.map_or(1, |entry| entry.failures + 1);
        let response = if attempt.state == AssignmentState::OutcomeUnknown
            || attempt.effects.values().any(|effect| {
                matches!(
                    effect.state,
                    EffectState::Started | EffectState::OutcomeUnknown
                )
            }) {
            Response::ReconcileEffects
        } else if failures >= MAX_FAILURES {
            Response::Escalate
        } else if evidence.len() > before {
            Response::PreserveProgress
        } else if let Some(entry) = previous {
            if entry.approach != approach {
                Response::AlternateRoute
            } else if entry.plan != plan {
                Response::RevisedPlanOnly
            } else {
                Response::ChangeApproach
            }
        } else {
            Response::Investigate
        };
        self.0.insert(
            work.id.clone(),
            Entry {
                epoch: board.authority_epoch,
                contract: work.contract_revision,
                generation: work.generation,
                approach,
                plan,
                evidence,
                failures,
            },
        );
        Some(response)
    }
}

fn observe_effects(attempt: &Assignment, seen: &mut BTreeSet<String>) {
    for effect in attempt.effects.values().filter(|e| {
        e.state == EffectState::Succeeded
            && (e.artifact.is_some() || e.provider_receipt.as_ref().is_some_and(|r| !r.is_empty()))
    }) {
        if seen.len() >= MAX_EVIDENCE {
            break;
        }
        seen.insert(
            SessionMessageId::stable("verified-action", &json!(effect.action_fingerprint))
                .to_string(),
        );
    }
}
