//! Target-specific guidance over an already scoped snapshot. A usable
//! route is still subject to admission, tool permissions and a live revision.
use crate::scoped_actions::ScopedAction;
use bamboo_tickets::{
    ArtifactVerificationStatus, EffectState, Snapshot, Ticket, TicketKind, WorkControlFacts,
    WorkState,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Start,
    Pause,
    Resume,
    Cancel,
    Reopen,
    Reject,
    UpdateContract,
    Replan,
    SetArtifactVerification,
    ResolveDraftQuestions,
    Accept,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Change {
    Pause,
    Resume,
    Cancel { submission_id: Option<String> },
    Reopen,
    Reject { submission_id: String },
    UpdateContract { allowed_tools: BTreeSet<String> },
}

impl Change {
    pub fn action(&self) -> Action {
        match self {
            Self::Pause => Action::Pause,
            Self::Resume => Action::Resume,
            Self::Cancel { .. } => Action::Cancel,
            Self::Reopen => Action::Reopen,
            Self::Reject { .. } => Action::Reject,
            Self::UpdateContract { .. } => Action::UpdateContract,
        }
    }
}

#[derive(Serialize)]
pub struct Decision {
    pub action: Action,
    pub route: &'static str,
    pub responsible: &'static str,
    pub blocker: Option<&'static str>,
    pub evidence: &'static str,
}

pub struct Context<'a> {
    pub board: &'a Snapshot,
    pub ticket: &'a Ticket,
    pub manager: bool,
    pub mutation: bool,
    pub dispatch: bool,
}

impl Context<'_> {
    // Contract edits, cancellation and reopening can revoke accepted inputs.
    // Keep cascades with the owner, even when the immediate card is local.
    fn has_consumers(&self) -> bool {
        let mut parent = self.ticket.parent.as_ref();
        while let Some(id) = parent {
            let Some(card) = self.board.tickets.get(id) else {
                return true;
            };
            if card.state == WorkState::Accepted {
                return true;
            }
            parent = card.parent.as_ref();
        }
        self.board.assignments.values().any(|assignment| {
            assignment
                .dependency_inputs
                .iter()
                .any(|input| input.work_id == self.ticket.id)
        })
    }

    pub fn decisions(&self) -> Vec<Decision> {
        use Action::*;
        [
            Start,
            Pause,
            Resume,
            Cancel,
            Reopen,
            Reject,
            UpdateContract,
            Replan,
            SetArtifactVerification,
            ResolveDraftQuestions,
            Accept,
        ]
        .map(|action| self.decision(action))
        .into()
    }

    pub fn scoped_actions(
        &self,
        owner: bool,
        read_only: bool,
    ) -> Vec<crate::scoped_actions::ScopedAction> {
        self.decisions()
            .into_iter()
            .filter(|d| !owner || !matches!(d.action, Action::UpdateContract | Action::Replan))
            .map(|d| {
                let decision = if owner {
                    self.evaluate(d.action, true)
                } else {
                    d
                };
                self.scoped_action(decision, owner, read_only)
            })
            .collect()
    }

    fn scoped_action(&self, decision: Decision, owner: bool, read_only: bool) -> ScopedAction {
        let viewer = if owner {
            "user"
        } else if self.manager {
            "project_manager"
        } else {
            "supervisor"
        };
        let reason = if read_only {
            Some("read_only")
        } else {
            decision.blocker
        };
        ScopedAction {
            target_kind: "ticket",
            target_id: self.ticket.id.clone(),
            display: self.ticket.contract.title.chars().take(96).collect(),
            action: serde_json::json!(decision.action)
                .as_str()
                .expect("serialized action")
                .to_owned(),
            responsible: decision.responsible,
            reason,
            allowed: reason.is_none() && decision.responsible == viewer,
            revision: Some(self.ticket.record_revision),
            reference: None,
            expires_at: None,
        }
    }

    /// A verified owner inspecting a submission also has the exact stopped
    /// Assignment proof. These additional gates apply to acceptance only.
    pub fn owner_submission_actions(&self, controls: &WorkControlFacts) -> [ScopedAction; 2] {
        let mut accept = self.evaluate(Action::Accept, true);
        if accept.blocker.is_none() {
            accept.blocker = self.acceptance_blocker(controls);
        }
        [
            self.scoped_action(accept, true, false),
            self.scoped_action(self.evaluate(Action::Reject, true), true, false),
        ]
    }

    fn acceptance_blocker(&self, controls: &WorkControlFacts) -> Option<&'static str> {
        let Some(submission) = self
            .ticket
            .current_submission
            .as_ref()
            .and_then(|id| self.board.submissions.get(id))
        else {
            return Some("no_current_submission");
        };
        if controls.submission_id.as_ref() != Some(&submission.id)
            || controls.assignment_id.as_ref() != Some(&submission.assignment_id)
            || controls.process_stopped.is_none()
        {
            return Some("invalid_submission");
        }
        if controls.process_stopped != Some(true) {
            return Some("await_stop");
        }
        if submission.effects.values().any(|effect| {
            matches!(
                effect.state,
                EffectState::Started | EffectState::OutcomeUnknown
            )
        }) {
            return Some("unsettled_effects");
        }
        if self
            .board
            .delivery_submission(&self.ticket.id, &submission.id)
            .is_none()
        {
            return Some("invalid_submission");
        }
        None
    }

    pub fn decision(&self, action: Action) -> Decision {
        self.evaluate(action, false)
    }

    /// A compact allowlist for the authenticated owner's board. This is
    /// presentation only. Every command still goes through the Host.
    pub fn owner_actions(&self) -> Vec<Action> {
        use Action::*;
        [
            Start,
            Pause,
            Resume,
            Cancel,
            Reopen,
            Reject,
            SetArtifactVerification,
            ResolveDraftQuestions,
            Accept,
        ]
        .into_iter()
        .filter(|&action| self.evaluate(action, true).blocker.is_none())
        .collect()
    }

    fn evaluate(&self, action: Action, owner: bool) -> Decision {
        use Action::*;
        use WorkState::*;
        let t = self.ticket;
        let idle = t.active_assignment.is_none() && t.current_submission.is_none();
        let editable = idle && matches!(t.state, Draft | Ready) && !t.paused && t.blocked.is_none();
        let submitted = t.state == Submitted
            && t.current_submission
                .as_ref()
                .and_then(|id| self.board.submissions.get(id))
                .is_some_and(|s| {
                    !s.stale
                        && s.generation == t.generation
                        && s.work_id == t.id
                        && s.contract_revision == t.contract_revision
                });
        let user_only = matches!(action, SetArtifactVerification | ResolveDraftQuestions)
            || (action == Accept && t.contract.user_acceptance_required);
        let owner_route = match action {
            Accept | Reject | Replan => "work_update",
            _ => "work_dispatch",
        };
        let (responsible, route) = if owner || user_only {
            ("user", "ticket_owner")
        } else if !self.manager || action == Accept {
            ("supervisor", owner_route)
        } else {
            (
                "project_manager",
                match action {
                    Start => "start",
                    Replan => "replan",
                    _ => "manage",
                },
            )
        };
        let blocker = if !self.mutation {
            Some("mutation_disabled")
        } else if t.kind != TicketKind::Work || t.archived {
            Some("not_managed_ticket")
        } else if !owner
            && self.manager
            && matches!(action, UpdateContract | Cancel | Reopen)
            && self.has_consumers()
        {
            Some("supervisor_must_review_dependents")
        } else {
            match action {
                Start if !self.dispatch => Some("dispatch_disabled"),
                Start if !editable => Some("not_idle"),
                Start if crate::project_scan::blocker(self.board, t).is_some() => {
                    Some("dispatch_blocked")
                }
                Pause if t.paused || !matches!(t.state, Draft | Ready | Active | Blocked) => {
                    Some("not_pausable")
                }
                Resume if !t.paused => Some("not_paused"),
                Resume | Reopen if t.active_assignment.is_some() => Some("await_stop"),
                Reopen if t.state != Cancelled => Some("not_cancelled"),
                Cancel if matches!(t.state, Accepted | Cancelled) => Some("terminal"),
                Reject | Accept if !submitted => Some("no_current_submission"),
                Accept
                    if t.current_submission
                        .as_ref()
                        .and_then(|id| self.board.submissions.get(id))
                        .and_then(|s| s.artifact_verification.as_ref())
                        .is_some_and(|v| v.status != ArtifactVerificationStatus::Passed) =>
                {
                    Some("artifact_unverified")
                }
                Replan | UpdateContract if !editable => Some("not_idle"),
                ResolveDraftQuestions
                    if !editable
                        || t.generation != 0
                        || !t
                            .draft_brief
                            .as_ref()
                            .is_some_and(|b| !b.open_questions.is_empty()) =>
                {
                    Some("no_pending_draft_questions")
                }
                SetArtifactVerification if !editable => Some("not_idle"),
                _ if user_only && !owner => Some("user_required"),
                Accept if self.manager && !owner => Some("supervisor_required"),
                _ => None,
            }
        };
        let (responsible, route) = if blocker == Some("supervisor_must_review_dependents") {
            ("supervisor", owner_route)
        } else {
            (responsible, route)
        };
        Decision {
            action,
            route,
            responsible,
            blocker,
            evidence: match action {
                Accept => "accepted_submission",
                Reject => "current_submission_and_reason",
                Start => "assignment_id",
                Pause | Cancel => "ticket_revision_and_confirmed_stop",
                _ => "ticket_revision",
            },
        }
    }
}
