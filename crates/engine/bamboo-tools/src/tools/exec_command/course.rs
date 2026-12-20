//! One prospective route and at most one evidence-driven change of course.
//! The user's request remains authoritative. Do not store free text or count
//! the chosen strategy, next action or a process exit as proof of success.
use super::{
    assumption::{Check, Decision, Reason},
    ExecCommandArgs, ExecSessionResult, ToolError,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Strategy {
    Inspect,
    Reproduce,
    Compare,
    Incremental,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Proof {
    Measurement,
    Behavior,
    Inspection,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Intent {
    goal: String,
    constraint: String,
    criterion: String,
    strategy: Strategy,
    proof: Proof,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Action {
    Measure,
    Change,
    Disclose,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Adapt {
    after: u64,
    action: Action,
    strategy: Option<Strategy>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Cause {
    Counterevidence,
    Unresolved,
    RepeatedDeferral,
    MissingMeasurement,
    UncheckedOutput,
    BehaviorFailed,
    BehaviorExpired,
}

#[derive(Clone, Copy, Serialize)]
struct Plan {
    command_id: u64,
    strategy: Strategy,
    proof: Proof,
}

#[derive(Clone, Copy, Serialize)]
struct Signal {
    after: u64,
    reason: Cause,
}

#[derive(Serialize)]
struct Response {
    command_id: u64,
    action: Action,
    strategy: Option<Strategy>,
}

#[derive(Default, Serialize)]
pub(super) struct Course {
    started: Option<u64>,
    deliveries: usize,
    plan: Option<Plan>,
    trigger: Option<Signal>,
    requested: bool,
    unanswered: bool,
    blocked: usize,
    response: Option<Response>,
    #[serde(skip)]
    deferred: bool,
    #[serde(skip)]
    decided: bool,
    #[serde(skip)]
    unsafe_probe: bool,
    #[serde(skip)]
    measured: bool,
    #[serde(skip)]
    output: Option<u64>,
    #[serde(skip)]
    behavior: bool,
}

fn strategy_schema() -> Value {
    json!({"type":"string","enum":["inspect","reproduce","compare","incremental"]})
}

impl Course {
    pub(super) fn checkpoint(&self) -> Option<(&'static str, Value)> {
        if self.plan.is_none() && self.deliveries < 2 {
            let line = json!({"type":"string","minLength":1,"maxLength":240});
            return Some((
                "intent",
                json!({
                    "type":"object","additionalProperties":false,
                    "description":"Initial foreground command. Give the requested outcome, a constraint to preserve, an observable pass criterion, initial strategy and how you will verify it. Use short factual labels (240 bytes each). No secrets or reasoning. For behavior use acceptance on a stable output.",
                    "properties":{"goal":line,"constraint":line,"criterion":line,"strategy":strategy_schema(),
                        "proof":{"type":"string","enum":["measurement","behavior","inspection"]}},
                    "required":["goal","constraint","criterion","strategy","proof"]
                }),
            ));
        }
        let signal = self.pending()?;
        let guidance=match signal.reason {
            Cause::Counterevidence=>"Your forecast was contradicted. Revisit the premise.",
            Cause::Unresolved=>"The prediction was inconclusive. Isolate a single independent measurement.",
            Cause::RepeatedDeferral=>"Deferring again adds no evidence. Reconsider the untested assumption.",
            Cause::MissingMeasurement=>"The planned measurement was deferred. Check the original or an independent control.",
            Cause::UncheckedOutput=>"The planned behavior check is missing. Use acceptance against the stable output.",
            Cause::BehaviorFailed=>"A behavior check failed or could not establish the criterion. Preserve working results.",
            Cause::BehaviorExpired=>"The prior behavior check expired. Safely check the current result against the same cases.",
        };
        Some((
            "adapt",
            json!({
                "type":"object","additionalProperties":false,
                "description":format!("{guidance} Address command {} in this batch. Set strategy ONLY for change and choose a different strategy. For measure provide an independent assumption prediction (source and claim) or acceptance. Use disclose for a gap. Never replay side effects.",signal.after),
                "properties":{"after":{"type":"integer","enum":[signal.after]},
                    "action":{"type":"string","enum":["measure","change","disclose"]},"strategy":strategy_schema()},
                "required":["after","action"]
            }),
        ))
    }

    fn pending(&self) -> Option<Signal> {
        self.trigger
            .filter(|_| self.requested && !self.unanswered && self.response.is_none())
    }

    pub(super) fn awaiting_change(&self) -> bool {
        self.pending().is_some()
    }

    pub(super) fn arm(&mut self) {
        if self.plan.is_some() && self.trigger.is_some() {
            self.requested = true;
        }
    }

    // Only the owner closing an actual tool batch can expire the request.
    // Counting rejected launches here would let a parallel sibling slip
    // through and miss errors that precede argument validation.
    pub(super) fn finish_batch(&mut self) {
        if self.awaiting_change() {
            self.unanswered = true;
        }
    }

    pub(super) fn admit(&mut self, args: &ExecCommandArgs) -> Result<(), ToolError> {
        if let Some(plan) = &args.intent {
            if [&plan.goal, &plan.constraint, &plan.criterion]
                .into_iter()
                .any(|s| s.trim().is_empty() || s.len() > 240 || s.chars().any(char::is_control))
            {
                return Err(ToolError::InvalidArguments("intent requires short nonblank goal, constraint and criterion lines (240 bytes each).".into()));
            }
        }
        let Some(signal) = self.pending() else {
            if args.adapt.is_some() {
                return Err(ToolError::InvalidArguments(
                    "No live course correction. Omit adapt.".into(),
                ));
            }
            return Ok(());
        };
        if let Some(a) = &args.adapt {
            let valid = match a.action {
                Action::Measure => {
                    a.strategy.is_none()
                        && (args.acceptance.is_some()
                            || matches!(&args.assumption,Some(Decision::Predict(p)) if p.has_independent_claim()))
                }
                Action::Change => {
                    a.strategy.is_some() && a.strategy != self.plan.map(|p| p.strategy)
                }
                Action::Disclose => a.strategy.is_none(),
            };
            if a.after == signal.after && valid {
                return Ok(());
            }
        }
        self.blocked = self.blocked.saturating_add(1);
        Err(ToolError::InvalidArguments(format!("Course correction required. Command not started. The one-batch request for adapt.after={} ends after this batch. Omit adapt on later commands. Check the unresolved premise independently or report the gap.",signal.after)))
    }

    // The first delivered intent wins, including when a parallel command
    // without a plan returned first. Older callers can still omit intent.
    // No execution is credited to a declaration before its delivery.
    pub(super) fn delivered(
        &mut self,
        id: u64,
        args: &ExecCommandArgs,
        receipt: &ExecSessionResult,
    ) {
        self.started.get_or_insert(id);
        self.deliveries = self.deliveries.saturating_add(1);
        if self.plan.is_none() {
            self.plan = args.intent.as_ref().map(|i| Plan {
                command_id: id,
                strategy: i.strategy,
                proof: i.proof,
            });
        }
        if let (Some(signal), Some(a)) = (self.pending(), &args.adapt) {
            if signal.after == a.after {
                self.response = Some(Response {
                    command_id: id,
                    action: a.action,
                    strategy: a.strategy,
                });
            }
        }
        if self.requested {
            return;
        }
        let Some(plan) = self.plan else { return };
        if let Some(check) = receipt.assumption_check {
            self.decided = true;
            self.unsafe_probe = false;
            match check {
                Check::Expected => {
                    self.measured = true;
                    if self.trigger.is_some_and(|s| {
                        matches!(
                            s.reason,
                            Cause::MissingMeasurement | Cause::RepeatedDeferral
                        )
                    }) {
                        self.trigger = None
                    }
                }
                Check::Alternative => self.signal(id, Cause::Counterevidence),
                _ => self.signal(id, Cause::Unresolved),
            }
        }
        if let Some(Decision::Defer(d)) = &args.assumption {
            self.decided = true;
            if matches!(d.defer, Reason::NoSafeProbe) {
                self.unsafe_probe = true;
                if self.trigger.is_some_and(|s| {
                    matches!(
                        s.reason,
                        Cause::MissingMeasurement
                            | Cause::RepeatedDeferral
                            | Cause::UncheckedOutput
                    )
                }) {
                    self.trigger = None;
                }
            } else if !self.unsafe_probe && !self.behavior && !self.measured {
                if self.deferred {
                    self.signal(id, Cause::RepeatedDeferral);
                } else if plan.proof == Proof::Measurement && receipt.assumption_check.is_none() {
                    self.signal(id, Cause::MissingMeasurement);
                }
            }
            self.deferred = true;
        }
        self.check_output();
    }

    // Prefer observed counterevidence to an unmet intention within a
    // parallel batch. Never move the target after exposing the checkpoint.
    fn signal(&mut self, id: u64, reason: Cause) {
        let priority = |cause| match cause {
            Cause::Counterevidence | Cause::BehaviorFailed => 3,
            Cause::Unresolved | Cause::BehaviorExpired => 2,
            Cause::UncheckedOutput | Cause::MissingMeasurement => 1,
            Cause::RepeatedDeferral => 0,
        };
        if !self.requested
            && self
                .trigger
                .is_none_or(|s| priority(reason) > priority(s.reason))
        {
            self.trigger = Some(Signal { after: id, reason });
        }
    }

    fn check_output(&mut self) {
        if self.decided
            && !self.unsafe_probe
            && !self.behavior
            && self.plan.is_some_and(|p| p.proof == Proof::Behavior)
        {
            if let Some(id) = self.output {
                self.signal(id, Cause::UncheckedOutput)
            }
        }
    }

    // A successful check for a different suite cannot retire a stale binding.
    pub(super) fn refreshed_all(&mut self) {
        if !self.requested
            && self
                .trigger
                .is_some_and(|s| s.reason == Cause::BehaviorExpired)
        {
            self.trigger = None;
        }
    }

    pub(super) fn terminal(&mut self, id: u64, has_output: bool, behavior: Option<&Value>) {
        if self.requested {
            return;
        }
        self.output = has_output.then_some(id);
        // Provisional advice must follow the latest candidate inventory,
        // including deletion, before the next eligible round arms it.
        if self
            .trigger
            .is_some_and(|s| s.reason == Cause::UncheckedOutput)
        {
            self.trigger = None;
        }
        match behavior.and_then(|r| r["outcome"].as_str()) {
            Some("passed") => {
                self.behavior = true;
                if self.trigger.is_some_and(|s| {
                    matches!(s.reason, Cause::UncheckedOutput | Cause::RepeatedDeferral)
                }) {
                    self.trigger = None;
                }
            }
            Some("recheck") => self.signal(id, Cause::BehaviorExpired),
            Some(_) => self.signal(id, Cause::BehaviorFailed),
            None => {}
        }
        self.check_output();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn armed() -> Course {
        let mut course = Course {
            plan: Some(Plan {
                command_id: 1,
                strategy: Strategy::Inspect,
                proof: Proof::Measurement,
            }),
            ..Default::default()
        };
        course.signal(2, Cause::Unresolved);
        course.arm();
        course
    }

    #[test]
    fn all_siblings_are_checked_then_a_missed_adjustment_cannot_rearm() {
        let mut course = armed();
        let plain = serde_json::from_value(json!({"cmd":"true"})).unwrap();
        for _ in 0..3 {
            assert!(course.admit(&plain).is_err());
            assert!(course.checkpoint().is_some());
        }
        course.finish_batch();
        course.arm();
        assert!(course.unanswered && course.response.is_none());
        assert!(course.checkpoint().is_none());
        assert!(course.admit(&plain).is_ok());
        let stale = serde_json::from_value(json!({
            "cmd":"true","adapt":{"after":2,"action":"disclose"}
        }))
        .unwrap();
        assert!(course.admit(&stale).is_err());
        assert_eq!(course.blocked, 3);
    }

    #[test]
    fn early_preflight_failure_expires_without_fabricating_a_response() {
        let mut course = Course::default();
        course.finish_batch();
        assert!(!course.unanswered);
        let mut course = armed();
        course.finish_batch();
        course.finish_batch();
        assert!(course.unanswered && course.response.is_none());
        assert_eq!(course.blocked, 0);
        assert!(course.pending().is_none());
    }

    #[test]
    fn observed_failure_wins_before_projection_then_trigger_is_immutable() {
        let mut course = Course {
            plan: Some(Plan {
                command_id: 1,
                strategy: Strategy::Inspect,
                proof: Proof::Behavior,
            }),
            decided: true,
            ..Default::default()
        };
        course.terminal(2, true, None);
        assert_eq!(course.trigger.unwrap().reason, Cause::UncheckedOutput);
        course.signal(3, Cause::Counterevidence);
        course.arm();
        course.terminal(4, true, Some(&json!({"outcome":"failed"})));
        assert_eq!(course.pending().unwrap().after, 3);
        assert_eq!(course.pending().unwrap().reason, Cause::Counterevidence);
    }

    #[test]
    fn deletion_and_fresh_behavior_supersede_unarmed_output_reminder() {
        let mut course = Course {
            plan: Some(Plan {
                command_id: 1,
                strategy: Strategy::Compare,
                proof: Proof::Behavior,
            }),
            decided: true,
            ..Default::default()
        };
        course.terminal(2, true, None);
        course.terminal(3, false, None);
        assert!(course.trigger.is_none());
        course.terminal(4, true, None);
        course.terminal(5, true, Some(&json!({"outcome":"passed"})));
        assert!(course.trigger.is_none());
        course.terminal(6, true, Some(&json!({"outcome":"recheck"})));
        assert_eq!(course.trigger.unwrap().reason, Cause::BehaviorExpired);
    }
}
