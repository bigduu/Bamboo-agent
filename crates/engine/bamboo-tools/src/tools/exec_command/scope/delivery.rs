//! Report the state of explicit checks at a single checkpoint. This is
//! evidence about those checks, never authority to discard a response.
use super::State;
use crate::tools::exec_command::recovery::Frame;
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::tools::exec_command) enum Condition {
    Pending,
    Verified,
    Contradicted,
    Expired,
    Inconclusive,
    Declared,
    Stale,
}

#[derive(Default, Serialize)]
struct Counts {
    pending: usize,
    verified: usize,
    contradicted: usize,
    expired: usize,
    inconclusive: usize,
    declared: usize,
    stale: usize,
}

impl Counts {
    fn record(&mut self, condition: Condition) {
        match condition {
            Condition::Pending => self.pending += 1,
            Condition::Verified => self.verified += 1,
            Condition::Contradicted => self.contradicted += 1,
            Condition::Expired => self.expired += 1,
            Condition::Inconclusive => self.inconclusive += 1,
            Condition::Declared => self.declared += 1,
            Condition::Stale => self.stale += 1,
        }
    }
}

#[derive(Serialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Status {
    Blocked,
    Clear,
    Unverified,
}

#[derive(Serialize)]
struct Measurement {
    candidate_id: usize,
    cases: usize,
    matched: Option<usize>,
}

#[derive(Serialize)]
pub(super) struct Delivery {
    status: Status,
    user: Option<Condition>,
    active_command: bool,
    #[serde(skip_serializing_if = "zero")]
    recheck_failed: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    measurement: Option<Measurement>,
    behavior: Counts,
}

fn zero(n: &usize) -> bool {
    *n == 0
}

impl State {
    // Sample under the scope lock *before* loading the checkpoint. A worker
    // publishes its checkpoint before marking itself done. Sampling in the
    // reverse order could certify an old frame if it finishes in between.
    pub(super) fn command_running(&self) -> bool {
        // A transient command may be changing the workspace after the
        // last checkpoint. Do not certify an in-flight inventory.
        super::selected(self, false).any(|shell| shell.status() == "running")
    }

    pub(super) fn delivery(&self, frame: Option<&Frame>, running: bool) -> Delivery {
        let expected = self.recovery.as_ref().is_some_and(|r| r.has_user_reference);
        let active_command = running && (expected || self.behavior.has_checks());
        let mut measurement = None;
        let user = expected.then(|| {
            let Some(frame) = frame.filter(|f| f.complete()) else {
                return Condition::Inconclusive;
            };
            let Some(check) = frame.user_check else {
                return Condition::Pending;
            };
            if !check.current {
                return Condition::Expired;
            }
            measurement = Some(Measurement {
                candidate_id: check.candidate_id,
                cases: check.cases,
                matched: check.matched,
            });
            match check.matched {
                Some(n) if n == check.cases => Condition::Verified,
                Some(_) => Condition::Contradicted,
                None => Condition::Inconclusive,
            }
        });
        let mut behavior = Counts::default();
        for condition in self.behavior.obligations(frame) {
            behavior.record(condition);
        }
        // A withdrawn or invalidated adverse measurement remains a recheck
        // obligation. A stale positive sample alone cannot block delivery.
        let recheck_failed = match frame {
            Some(f) if f.complete() => f.recheck_failed,
            _ => usize::from(self.behavior.has_protected_cases()),
        };
        let status = if active_command
            || recheck_failed > 0
            || user.is_some_and(|c| c != Condition::Verified)
            || behavior.contradicted > 0
            || behavior.expired > 0
            || (user.is_none() && behavior.inconclusive > 0)
        {
            Status::Blocked
        } else if user == Some(Condition::Verified) || behavior.verified > 0 {
            Status::Clear
        } else {
            Status::Unverified
        };
        Delivery {
            status,
            active_command,
            recheck_failed,
            user,
            measurement,
            behavior,
        }
    }
}

impl Delivery {
    pub(super) fn project(&self, view: &mut serde_json::Value) {
        if self.status == Status::Unverified && view["behavior"].is_null() {
            return;
        }
        view["delivery"] = serde_json::json!({"status":self.status,"user":self.user});
        if self.active_command {
            view["delivery"]["active_command"] = serde_json::json!(true);
        }
        if self.recheck_failed != 0 {
            view["delivery"]["recheck_failed"] = serde_json::json!(self.recheck_failed);
        }
        if let Some(check) = &self.measurement {
            view["delivery"]["measurement"] = serde_json::json!(check);
        }
        let adverse = self.behavior.contradicted
            + self.behavior.expired
            + if self.user.is_none() {
                self.behavior.inconclusive
            } else {
                0
            };
        if adverse != 0 {
            view["delivery"]["unresolved_suites"] = serde_json::json!(adverse);
        }
    }
}
