//! Only live observations by the Host may satisfy a condition. A successful
//! tool call, text in a handoff and a child exiting are never interchangeable.
use bamboo_domain::{
    ConditionKind as Kind, ConditionWait, Observation, Session, TaskItemStatus, WaitMode,
    WaitReceipt,
};
use chrono::{DateTime, Utc};
use std::collections::HashSet;

pub const DISPLAY: &str = "bamboo_condition_wait";
pub const DELIVERY: &str = "runtime.delivery_v1";
pub const LAST_WAIT: &str = "runtime.wait_receipt_v1";
pub const PROGRESS: &str = "runtime.progress_v1";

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
        if w.mode == WaitMode::All
            && matches!(c.kind, Kind::TaskReady)
            && w.conditions
                .iter()
                .any(|x| x.kind == Kind::TaskCompleted && x.target == *id)
        {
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
    let Some(item) = plan.items.iter().find(|i| i.id == target) else {
        return Observation::Unavailable;
    };
    match kind {
        Kind::TaskReady
            if item.status == TaskItemStatus::Pending
                && !plan
                    .items
                    .iter()
                    .any(|i| i.parent_id.as_deref() == Some(target))
                && item.blockers.iter().all(|b| {
                    b.kind == bamboo_domain::TaskBlockerKind::Dependency
                        && !item.depends_on.is_empty()
                        && b.waiting_on
                            .as_ref()
                            .is_none_or(|id| item.depends_on.contains(id))
                })
                && item.depends_on.iter().all(|id| {
                    plan.items
                        .iter()
                        .any(|i| i.id == *id && i.status == TaskItemStatus::Completed)
                }) =>
        {
            Observation::Satisfied
        }
        Kind::TaskCompleted if item.status == TaskItemStatus::Completed => Observation::Satisfied,
        Kind::TaskReady if item.status == TaskItemStatus::Completed => Observation::Failed,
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
