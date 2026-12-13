//! Bounded projection for the owning session. Do not include raw commands,
//! transcripts, provider feedback, filesystem names or credentials.
use crate::conditions::{validate, DELIVERY, LAST_WAIT, PROGRESS};
use bamboo_domain::{ConditionKind, Observation, Session, TaskItemStatus, WaitReceipt};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};

pub fn delivery_open(session: &Session) -> bool {
    if session
        .agent_runtime_state
        .as_ref()
        .and_then(|r| r.waiting_for_bash.as_ref())
        .and_then(|w| w.conditions.as_ref())
        .is_some_and(|w| w.delivery)
    {
        return true;
    }
    session.metadata.get(DELIVERY).is_some_and(|data| {
        serde_json::from_str::<WaitReceipt>(data).map_or(true, |r| !verified(session, &r))
    })
}

/// A fallback (e.g. "the PR exists") must not silently erase a stronger
/// unfulfilled commitment. A new head for the same PR can be rechecked.
pub fn retains_requirements(session: &Session, next: &bamboo_domain::ConditionWait) -> bool {
    if !next.delivery || !delivery_open(session) {
        return true;
    }
    let Some(raw) = session.metadata.get(DELIVERY) else {
        return true;
    };
    let Ok(receipt) = serde_json::from_str::<WaitReceipt>(raw) else {
        return false;
    };
    let prior = receipt.request;
    prior
        .repository
        .as_ref()
        .is_none_or(|repo| next.repository.as_deref() == Some(repo.as_str()))
        && prior
            .base
            .as_ref()
            .is_none_or(|base| next.base.as_deref() == Some(base.as_str()))
        && prior.conditions.iter().all(|c| {
            next.conditions.contains(c)
                || (c.kind == ConditionKind::ProcessSucceeded
                    && next.conditions.iter().filter(|n| n.kind == c.kind).count()
                        >= prior.conditions.iter().filter(|n| n.kind == c.kind).count())
        })
}

fn verified(session: &Session, receipt: &WaitReceipt) -> bool {
    let w = &receipt.request;
    receipt.satisfied
        && !receipt.timed_out
        && w.delivery
        && validate(w).is_ok()
        && w.conditions.len() == receipt.observations.len()
        && w.conditions
            .iter()
            .zip(&receipt.observations)
            .all(|(c, o)| {
                *o == Observation::Satisfied
                    && (c.kind != ConditionKind::TaskCompleted
                        || crate::conditions::task(session, c.kind, &c.target)
                            == Observation::Satisfied)
            })
}

pub fn wait_state(session: &Session, now: DateTime<Utc>) -> Option<Value> {
    let rt = session.agent_runtime_state.as_ref()?;
    let (reason, ids, started, deadline, plan) = if let Some(wait) = &rt.waiting_for_bash {
        let kind = if wait.conditions.is_some() {
            "conditions"
        } else {
            "process"
        };
        let ids = wait
            .conditions
            .as_ref()
            .map(|w| w.conditions.iter().map(|c| c.target.clone()).collect())
            .unwrap_or_else(|| wait.bash_ids.clone());
        (
            kind,
            ids,
            wait.registered_at,
            wait.timeout_at,
            wait.conditions.as_ref(),
        )
    } else if let Some(wait) = &rt.waiting_for_children {
        (
            "children",
            wait.child_session_ids.clone(),
            wait.registered_at,
            wait.timeout_at,
            None,
        )
    } else {
        return None;
    };
    Some(
        json!({"reason":reason,"waited_on":ids.iter().take(8).collect::<Vec<_>>(),"started_at":started,
        "elapsed_seconds":(now-started).num_seconds().max(0),"next_deadline":deadline,"until":plan}),
    )
}

pub fn snapshot(session: &Session, now: DateTime<Utc>) -> Value {
    let read = |key| {
        session
            .metadata
            .get(key)
            .and_then(|raw| serde_json::from_str::<WaitReceipt>(raw).ok())
    };
    let delivery = read(DELIVERY);
    let open = delivery_open(session);
    let state = if open && session.last_run_status().as_deref() == Some("completed") {
        "completed_with_open_loops"
    } else if open {
        "awaiting_evidence"
    } else if delivery.is_some() {
        "verified"
    } else {
        "untracked"
    };
    let progress = session
        .metadata
        .get(PROGRESS)
        .and_then(|v| serde_json::from_str::<Value>(v).ok());
    let tasks = session
        .task_list
        .as_ref()
        .filter(|list| list.session_id == session.id);
    let ready = tasks.and_then(|list| crate::parent_work::select_parent_work(&list.items));
    let blocked = tasks
        .into_iter()
        .flat_map(|list| &list.items)
        .filter(|item| {
            item.id.len() <= 64
                && matches!(
                    item.status,
                    TaskItemStatus::Blocked | TaskItemStatus::Pending
                )
        })
        .filter_map(|item| {
            let deps: Vec<_> = item
                .depends_on
                .iter()
                .filter(|id| {
                    id.len() <= 64
                        && !tasks.is_some_and(|list| {
                            list.items.iter().any(|peer| {
                                peer.id == **id && peer.status == TaskItemStatus::Completed
                            })
                        })
                })
                .take(4)
                .collect();
            if deps.is_empty() && item.blockers.is_empty() && item.status != TaskItemStatus::Blocked
            {
                return None;
            }
            let reason = if !deps.is_empty() {
                json!("dependency")
            } else {
                item.blockers
                    .first()
                    .map(|b| json!(b.kind))
                    .unwrap_or(json!("unknown"))
            };
            Some(json!({"id":item.id,"reason":reason,"waiting_on":deps}))
        })
        .take(4)
        .collect::<Vec<_>>();
    let wait = wait_state(session, now);
    let next = if progress.as_ref().is_some_and(|p| p["stalled"] == true) {
        "change_strategy"
    } else if ready.is_some() {
        "advance_ready"
    } else if wait.is_some() {
        "await_event"
    } else if open {
        "verify_evidence"
    } else if !blocked.is_empty() {
        "resolve_blocker"
    } else {
        "none"
    };
    json!({"session_id":session.id,"created_at":session.created_at,"observed_at":now,
        "delivery_status":state,"delivery":delivery,"last_wait":read(LAST_WAIT),"wait":wait,"progress":progress,
        "ready":ready.map(|r|r.ready_task_ids).unwrap_or_default(),"blocked":blocked,"next_action":next})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_execution_is_not_proof_and_missing_observations_fail_closed() {
        let mut session = Session::new("caller", "model");
        session.set_last_run_status("completed");
        let now = Utc::now();
        assert_eq!(snapshot(&session, now)["delivery_status"], "untracked");
        let mut receipt = json!({"request":{"delivery":true,"conditions":[{"kind":"ticket_accepted","target":"a"}],"deadline_ms":5000},
            "observations":[],"observed_at":now,"timed_out":false,"satisfied":true});
        session
            .metadata
            .insert(DELIVERY.into(), receipt.to_string());
        assert_eq!(
            snapshot(&session, now)["delivery_status"],
            "completed_with_open_loops"
        );
        let mut plan: bamboo_domain::ConditionWait =
            serde_json::from_value(receipt["request"].clone()).unwrap();
        assert!(retains_requirements(&session, &plan));
        plan.conditions[0].target = "other".into();
        assert!(!retains_requirements(&session, &plan));
        plan.delivery = false;
        assert!(retains_requirements(&session, &plan));
        receipt["observations"] = json!(["satisfied"]);
        session
            .metadata
            .insert(DELIVERY.into(), receipt.to_string());
        assert_eq!(snapshot(&session, now)["delivery_status"], "verified");
    }
}
