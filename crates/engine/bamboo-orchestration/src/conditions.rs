//! Only live observations by the Host may satisfy a condition. A successful
//! tool call, text in a handoff and a child exiting are never interchangeable.
use bamboo_domain::{
    ConditionKind as Kind, ConditionWait, Observation, Session, WaitCondition, WaitMode,
    WaitReceipt,
};
use chrono::{DateTime, Utc};
use std::collections::HashSet;

pub const DISPLAY: &str = "bamboo_condition_wait";
pub const DELIVERY: &str = "runtime.delivery_v1";
pub const LAST_WAIT: &str = "runtime.wait_receipt_v1";
pub const PROGRESS: &str = "runtime.progress_v1";

/// Admission for new model requests, shared by the facade and round dispatch.
/// Previously persisted process waits still use `validate` during recovery.
pub fn validate_model_wait(wait: &ConditionWait) -> Result<usize, &'static str> {
    if wait
        .conditions
        .iter()
        .any(|c| matches!(c.kind, Kind::ProcessExited | Kind::ProcessSucceeded))
        || matches!(wait.source(), Some(bamboo_domain::DeliverySource::Host {}))
    {
        return Err(
            "For commands, use write_stdin with the session_id from exec_command to check output, wait or stop.",
        );
    }
    let threshold = validate(wait)?;
    if wait.mode == WaitMode::Quorum {
        // Conditions are distinct. Each paired task can contribute at most
        // one match to a single observation, even if its state changes later.
        let pairs = wait
            .conditions
            .iter()
            .filter(|c| paired_task_ready(wait, c))
            .count();
        if threshold > wait.conditions.len() - pairs {
            return Err("Unreachable quorum: a task cannot be both ready and completed");
        }
    }
    Ok(threshold)
}

fn paired_task_ready(wait: &ConditionWait, condition: &WaitCondition) -> bool {
    condition.kind == Kind::TaskReady
        && wait
            .conditions
            .iter()
            .any(|other| other.kind == Kind::TaskCompleted && other.target == condition.target)
}

pub fn validate(w: &ConditionWait) -> Result<usize, &'static str> {
    let n = w.conditions.len();
    if !(1..=8).contains(&n) || !(1000..=21_600_000).contains(&w.deadline_ms) {
        return Err("Specify 1 to 8 conditions and deadline_ms between 1000 and 21600000");
    }
    let threshold = match (w.mode, w.quorum) {
        (WaitMode::All, None) => n,
        (WaitMode::Any, None) if !w.delivery => 1,
        (WaitMode::Quorum, Some(k)) if !w.delivery && (1..=n).contains(&k) => k,
        _ => return Err("Unreachable quorum or invalid mode. Delivery requires all conditions"),
    };
    if let Some(requirement) = &w.delivery_v3 {
        crate::delivery::validate(w, requirement)?;
        return Ok(threshold);
    }
    if w.delivery && w.conditions.iter().all(|c| c.kind == Kind::TaskCompleted) {
        return Err(
            "Task completion is reported progress. Include an independent delivery observation",
        );
    }
    let mut seen = HashSet::new();
    let mut pr = None;
    for c in &w.conditions {
        if matches!(
            c.kind,
            Kind::DeploymentSucceeded | Kind::ArtifactVerified | Kind::ReportPassed
        ) {
            return Err("This condition requires delivery_v3");
        }
        let id = &c.target;
        if !seen.insert(c)
            || id.len()
                > if matches!(c.kind, Kind::WorkerChanged | Kind::TicketChanged) {
                    256
                } else {
                    128
                }
            || id.is_empty()
            || id.trim() != id
            || id.chars().any(char::is_control)
        {
            return Err("Conditions need distinct, bounded targets");
        }
        if w.delivery
            && matches!(
                c.kind,
                Kind::TaskReady
                    | Kind::ProcessExited
                    | Kind::ApprovalResolved
                    | Kind::QuestionAnswered
                    | Kind::TicketChanged
                    | Kind::WorkerChanged
                    | Kind::ChildCompleted
            )
        {
            return Err("Readiness or termination alone cannot verify delivery");
        }
        if c.kind.forge() {
            if !id
                .parse::<u32>()
                .is_ok_and(|n| n > 0 && n.to_string() == *id)
            {
                return Err("Use an exact positive issue or pull number");
            }
            if c.kind != Kind::IssueClosed && pr.replace(id).is_some_and(|prev| prev != id) {
                return Err("Only one PR per revision");
            }
        }
        if w.mode == WaitMode::All && paired_task_ready(w, c) {
            return Err("A task cannot be both ready and completed");
        }
    }
    let forge = w.conditions.iter().any(|c| c.kind.forge());
    if forge != w.repository.is_some()
        || w.repository.as_deref().is_some_and(|s| {
            s.len() > 160
                || s.split('/').count() != 2
                || s.split('/').any(|v| {
                    v.is_empty()
                        || v == "."
                        || v == ".."
                        || !v
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
                })
        })
    {
        return Err("GitHub conditions require the workspace origin as repository owner/name");
    }
    if pr.is_some() {
        if !w.head.as_ref().is_some_and(|v| {
            v.len() == 40
                && v.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        }) || !w
            .base
            .as_ref()
            .is_some_and(|v| !v.is_empty() && v.len() <= 128 && !v.chars().any(char::is_control))
        {
            return Err(
                "PR observations require exact lowercase 40-character head and base branch",
            );
        }
    } else if w.head.is_some() || w.base.is_some() {
        return Err("Only PR observations accept head and base");
    }
    if !crate::delivery_targets::validate_scope(w) {
        return Err("Use delivery_task with delivery=true and an exact PR. Optional checkout must be workspace-relative");
    }
    Ok(threshold)
}

pub fn task(session: &Session, kind: Kind, target: &str) -> Observation {
    let Some(plan) = session
        .task_list
        .as_ref()
        .filter(|p| p.session_id == session.id)
    else {
        return Observation::Unavailable;
    };
    let graph = bamboo_domain::TaskGraph::new(&plan.items);
    let Some(state) = graph.state(target) else {
        return Observation::Unavailable;
    };
    match kind {
        Kind::TaskReady if state.ready => Observation::Satisfied,
        Kind::TaskCompleted if state.completed => Observation::Satisfied,
        Kind::TaskReady if state.completed => Observation::Failed,
        _ => Observation::Pending,
    }
}

pub fn decision(
    wait: &ConditionWait,
    observations: Vec<Observation>,
    now: DateTime<Utc>,
    expired: bool,
) -> Option<WaitReceipt> {
    let need = validate(wait).ok()?;
    if observations.len() != wait.conditions.len() {
        return None;
    }
    let satisfied = observations
        .iter()
        .filter(|v| **v == Observation::Satisfied)
        .count();
    let possible = satisfied
        + observations
            .iter()
            .filter(|v| **v == Observation::Pending)
            .count();
    // A change watch cannot recover its original identity by waiting for
    // an unrelated lane. Return the full snapshot for replanning without
    // counting a revoked cursor as success or changing delivery quorum.
    let invalidated = wait.mode == WaitMode::Any
        && wait.conditions.iter().zip(&observations).any(|(c, v)| {
            matches!(c.kind, Kind::WorkerChanged | Kind::TicketChanged)
                && matches!(v, Observation::Unavailable | Observation::RevisionChanged)
        });
    if !expired && !invalidated && satisfied < need && possible >= need {
        return None;
    }
    Some(WaitReceipt {
        evidence: Default::default(),
        request: wait.clone(),
        observations,
        observed_at: now,
        timed_out: expired,
        satisfied: !expired && satisfied >= need,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use Observation::*;
    #[test]
    fn open_is_enough_only_when_requested_and_a_stale_head_never_satisfies_merge() {
        let mut w:ConditionWait=serde_json::from_value(json!({"delivery":true,"base":"dev","repository":"example/repo","head":"a".repeat(40),"deadline_ms":60000,
            "conditions":[{"kind":"pr_created","target":"7"},{"kind":"pr_merged","target":"7"}]})).unwrap();
        assert!(decision(&w, vec![Satisfied, Pending], Utc::now(), false).is_none());
        for result in [Unavailable, Failed, RevisionChanged] {
            assert!(
                !decision(&w, vec![Satisfied, result], Utc::now(), false)
                    .unwrap()
                    .satisfied
            )
        }
        assert!(
            !decision(&w, vec![Satisfied, Satisfied], Utc::now(), true)
                .unwrap()
                .satisfied
        );
        assert!(
            decision(&w, vec![Satisfied, Satisfied], Utc::now(), false)
                .unwrap()
                .satisfied
        );
        w.conditions.pop();
        assert!(
            decision(&w, vec![Satisfied], Utc::now(), false)
                .unwrap()
                .satisfied
        );
        w.mode = WaitMode::Any;
        assert!(validate(&w).is_err());
    }
    #[test]
    fn task_quorum_cannot_require_ready_and_completed_in_one_observation() {
        let mut wait: ConditionWait = serde_json::from_value(json!({
            "mode": "quorum", "quorum": 2, "deadline_ms": 1000,
            "conditions": [
                {"kind": "task_ready", "target": "a"},
                {"kind": "task_completed", "target": "a"}
            ]
        }))
        .unwrap();
        let reason = "Unreachable quorum: a task cannot be both ready and completed";
        assert_eq!(validate_model_wait(&wait), Err(reason));

        // Persisted requests from an older Host must still be able to time out.
        let expired = decision(&wait, vec![Satisfied, Pending], Utc::now(), true).unwrap();
        assert!(expired.timed_out);
        assert!(!expired.satisfied);

        wait.conditions[1].target = "b".into();
        assert_eq!(validate_model_wait(&wait), Ok(2));
        wait.conditions.extend([
            WaitCondition {
                kind: Kind::TaskReady,
                target: "b".into(),
            },
            WaitCondition {
                kind: Kind::TaskCompleted,
                target: "a".into(),
            },
        ]);
        // Two independent pairs allow at most two matches, regardless of order.
        wait.quorum = Some(3);
        assert_eq!(validate_model_wait(&wait), Err(reason));
        wait.quorum = Some(2);
        assert_eq!(validate_model_wait(&wait), Ok(2));
        wait.mode = WaitMode::Any;
        wait.quorum = None;
        assert_eq!(validate_model_wait(&wait), Ok(1));
        wait.mode = WaitMode::All;
        assert_eq!(
            validate_model_wait(&wait),
            Err("A task cannot be both ready and completed")
        );
    }

    #[test]
    fn quorum_is_current_not_cumulative_and_rejects_duplicates() {
        let mut w:ConditionWait=serde_json::from_value(json!({"mode":"quorum","quorum":2,"deadline_ms":1000,
            "conditions":[{"kind":"process_exited","target":"a"},{"kind":"process_exited","target":"b"},{"kind":"process_exited","target":"c"}]})).unwrap();
        for sample in [[Satisfied, Pending, Failed], [Pending, Satisfied, Failed]] {
            assert!(decision(&w, sample.to_vec(), Utc::now(), false).is_none())
        }
        assert!(
            decision(&w, vec![Satisfied, Satisfied, Pending], Utc::now(), false)
                .unwrap()
                .satisfied
        );
        w.conditions[0] = w.conditions[1].clone();
        assert!(validate(&w).is_err());
        w.quorum = Some(4);
        assert!(validate(&w).is_err());
    }
}

#[cfg(test)]
mod host_requirements {
    use super::*;
    use serde_json::json;
    #[test]
    fn process_checks_require_an_owned_positive_exit_and_have_no_forge_fields() {
        let mut input = json!({"delivery":true,"delivery_task":"export","deadline_ms":15000,
            "delivery_v3":{"id":"integrity","revision":1,"source":{"provider":"host"}},
            "conditions":[{"kind":"process_succeeded","target":"owned-exec"}]});
        let valid = |v: &serde_json::Value| {
            serde_json::from_value::<ConditionWait>(v.clone()).is_ok_and(|w| validate(&w).is_ok())
        };
        assert!(valid(&input));
        for key in ["repository", "checkout", "head", "base"] {
            let mut invalid = input.clone();
            invalid[key] = json!("foreign");
            assert!(!valid(&invalid));
        }
        for kind in [
            "process_exited",
            "task_completed",
            "task_ready",
            "approval_resolved",
            "ticket_accepted",
            "pr_merged",
        ] {
            let mut invalid = input.clone();
            invalid["conditions"][0]["kind"] = json!(kind);
            assert!(!valid(&invalid));
        }
        input["delivery_v3"]["source"]["satisfied"] = json!(true);
        assert!(!valid(&input));
        let mut report = json!({"delivery":true,"deadline_ms":10000,"conditions":[{"kind":"task_completed","target":"export"}]});
        assert!(!valid(&report));
        report["delivery"] = json!(false);
        assert!(valid(&report));
    }
}
