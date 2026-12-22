//! Borrowed objective facts from a single authorized, published Ticket board.
//! No parallel state machine. Only the service can accept a submission or Goal.
use crate::{Assignment, LocalStep, Snapshot, Submission, Ticket, TicketKind, WorkState};
use std::collections::{BTreeMap, BTreeSet};

/// An outcome belongs to a Work contract revision. Internal tasks live on
/// the exact attempt. A submission can be current before the process stops.
#[derive(Debug)]
pub struct Outcome<'a> {
    pub work: &'a Ticket,
    pub attempt: Option<&'a Assignment>,
    pub evidence: Option<&'a Submission>,
    pub accepted: bool,
}

impl Outcome<'_> {
    pub fn tasks(&self) -> &[LocalStep] {
        self.attempt.map_or(&[], |a| a.plan.steps.as_slice())
    }
}

impl Snapshot {
    /// Local identity and settlement only. Never follow dependency edges here:
    /// delivery_submission compares the recorded inputs against these bindings.
    pub(crate) fn accepted_input(&self, id: &str) -> Option<&Submission> {
        let work = self.tickets.get(id)?;
        let submission = self.submissions.get(work.accepted_submission.as_ref()?)?;
        let attempt = crate::controls::matching_submission_assignment(self, work, submission)?;
        (work.kind == TicketKind::Work
            && work.scope_id == self.binding.scope_id
            && work.id == id
            && work.state == WorkState::Accepted
            && work.active_assignment.is_none()
            && work.accepted_submission.as_ref() == Some(&submission.id)
            && attempt.id == submission.assignment_id
            && attempt.process_stopped
            && attempt.dependency_inputs == submission.dependency_inputs
            && submission.effects_settled()
            && crate::submission_verification::check_acceptance(work, submission).is_ok())
        .then_some(submission)
    }

    /// Same input requirement for Scan, Ready and direct Start. The writer
    /// invalidates downstream assignments when an accepted input is revoked.
    pub fn dependencies_ready(&self, work: &Ticket) -> bool {
        work.depends_on
            .iter()
            .all(|id| self.accepted_input(id).is_some())
    }

    pub fn outcome(&self, work_id: &str) -> Option<Outcome<'_>> {
        let work = self.tickets.get(work_id)?;
        if work.kind != TicketKind::Work
            || work.id != work_id
            || work.scope_id != self.binding.scope_id
        {
            return None;
        }
        let submitted = work
            .current_submission
            .as_deref()
            .and_then(|id| self.delivery_submission(work_id, id))
            .and_then(|s| {
                crate::controls::matching_submission_assignment(self, work, s)
                    .filter(|a| {
                        a.id == s.assignment_id && a.dependency_inputs == s.dependency_inputs
                    })
                    .map(|a| (a, s))
            });
        let (attempt, evidence) = if let Some(id) = &work.active_assignment {
            (
                self.assignments.get(id).filter(|a| {
                    a.id == *id
                        && a.work_id == work_id
                        && a.contract_revision == work.contract_revision
                        && a.generation == work.generation
                }),
                None,
            )
        } else {
            submitted.unzip()
        };
        Some(Outcome {
            work,
            attempt,
            evidence,
            accepted: evidence.is_some() && self.accepted_input(work_id).is_some(),
        })
    }

    /// Bottom-up closure of accepted work, its prerequisites, and nested Goals.
    /// Each edge is consumed once. A missing input or cycle cannot unlock a node.
    /// Private Steps are progress records, never independent approval gates.
    pub fn completed_objectives(&self) -> BTreeSet<String> {
        let mut remaining = BTreeMap::<&str, usize>::new();
        let mut consumers = BTreeMap::<&str, Vec<&str>>::new();
        for (id, t) in &self.tickets {
            if t.kind == TicketKind::Step {
                continue;
            }
            if let Some(parent) = t.parent.as_deref() {
                *remaining.entry(parent).or_default() += 1;
                consumers.entry(id).or_default().push(parent);
            }
            if t.kind == TicketKind::Work {
                *remaining.entry(id).or_default() += t.depends_on.len();
                for input in &t.depends_on {
                    consumers.entry(input).or_default().push(id);
                }
            }
        }
        let mut pending: Vec<_> = self
            .tickets
            .keys()
            .map(String::as_str)
            .filter(|id| remaining.get(id).copied().unwrap_or_default() == 0)
            .collect();
        let mut complete = BTreeSet::new();
        while let Some(id) = pending.pop() {
            let Some(t) = self.tickets.get(id) else {
                continue;
            };
            if t.scope_id != self.binding.scope_id
                || t.id != id
                || t.state != WorkState::Accepted
                || match t.kind {
                    TicketKind::Work => !self.outcome(id).is_some_and(|outcome| outcome.accepted),
                    TicketKind::Goal => false,
                    TicketKind::Step => true,
                }
            {
                continue;
            }
            complete.insert(id.to_owned());
            if let Some(parents) = consumers.get(id) {
                for parent in parents {
                    let count = remaining.get_mut(parent).expect("registered edge");
                    *count -= 1;
                    if *count == 0 {
                        pending.push(parent);
                    }
                }
            }
        }
        complete
    }

    pub fn objective_complete(&self, id: &str) -> bool {
        self.completed_objectives().contains(id)
    }
}

impl Submission {
    pub(crate) fn effects_settled(&self) -> bool {
        !self.effects.values().any(|effect| {
            matches!(
                effect.state,
                crate::EffectState::Started | crate::EffectState::OutcomeUnknown
            )
        })
    }
}
