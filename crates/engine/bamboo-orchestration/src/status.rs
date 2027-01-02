//! Bounded projection for the owning session. Do not include raw commands,
//! transcripts, provider feedback, filesystem names or credentials.
use crate::conditions::{validate, DELIVERY, LAST_WAIT, PROGRESS};
use bamboo_domain::{ConditionKind, Observation, Session, TaskItemStatus, WaitReceipt};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};

/// A receipt is evidence about a particular checkout. An unprobed or
/// inaccessible Git workspace cannot establish that it is still current.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Binding {
    Unavailable,
    Changed,
    Current,
}

pub fn repository_matches(raw: &str, expected: &str) -> bool {
    let normalized = raw
        .strip_prefix("git@github.com:")
        .map(|suffix| format!("ssh://git@github.com/{suffix}"));
    let Ok(parsed) = url::Url::parse(normalized.as_deref().unwrap_or(raw)) else {
        return false;
    };
    if !matches!(parsed.scheme(), "http" | "https" | "ssh" | "git")
        || !parsed
            .host_str()
            .is_some_and(|host| host.eq_ignore_ascii_case("github.com"))
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return false;
    }
    let path = parsed.path().trim_matches('/');
    path.strip_suffix(".git")
        .unwrap_or(path)
        .eq_ignore_ascii_case(expected)
}

pub fn delivery_open(session: &Session, binding: Binding) -> bool {
    legacy_open(session, binding) || session.metadata.contains_key(crate::delivery_targets::KEY)
}

fn legacy_open(session: &Session, binding: Binding) -> bool {
    if session
        .agent_runtime_state
        .as_ref()
        .and_then(|r| r.condition_plan())
        .is_some_and(|w| w.delivery)
    {
        return true;
    }
    session.metadata.get(DELIVERY).is_some_and(|data| {
        serde_json::from_str::<WaitReceipt>(data).map_or(true, |r| !verified(session, &r, binding))
    })
}

/// A fallback (e.g. "the PR exists") must not silently erase a stronger
/// unfulfilled commitment. A new head for the same PR can be rechecked.
pub fn retains_requirements(
    session: &Session,
    next: &bamboo_domain::ConditionWait,
    binding: Binding,
) -> bool {
    if next.delivery_task.is_some() {
        return crate::delivery_targets::accepts(session, next);
    }
    if !next.delivery || !legacy_open(session, binding) {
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

pub(crate) fn verified(session: &Session, receipt: &WaitReceipt, binding: Binding) -> bool {
    let w = &receipt.request;
    !w.unbound()
        && receipt.satisfied
        && !receipt.timed_out
        && w.delivery
        && (w.repository.is_none() || binding == Binding::Current)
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
    let (reason, ids, started, deadline, plan) = if let Some(wait) = &rt.waiting_for_conditions {
        (
            "conditions",
            wait.request
                .conditions
                .iter()
                .map(|c| c.target.clone())
                .collect(),
            wait.registered_at,
            Some(wait.deadline()),
            Some(&wait.request),
        )
    } else if let Some(wait) = &rt.waiting_for_bash {
        let kind = if wait.conditions.is_some() {
            "conditions"
        } else {
            "process"
        };
        let ids = wait.conditions.as_ref().map_or_else(
            || wait.bash_ids.clone(),
            |w| w.conditions.iter().map(|c| c.target.clone()).collect(),
        );
        (
            kind,
            ids,
            wait.registered_at,
            wait.timeout_at,
            wait.conditions.as_deref(),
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

/// A manager can follow wait timing without seeing targets, evidence, or a worker's checkout.
pub fn bounded_wait(session: &Session, now: DateTime<Utc>) -> Option<Value> {
    let state = wait_state(session, now)?;
    Some(json!({"wait":{
        "reason":state["reason"],
        "started_at":state["started_at"],
        "elapsed_seconds":state["elapsed_seconds"],
        "next_deadline":state["next_deadline"]
    }}))
}

pub fn snapshot(session: &Session, now: DateTime<Utc>) -> Value {
    checked_snapshot(session, now, Binding::Unavailable)
}

pub fn checked_snapshot(session: &Session, now: DateTime<Utc>, binding: Binding) -> Value {
    checked_targets(session, now, binding, &[])
}

pub fn checked_targets(
    session: &Session,
    now: DateTime<Utc>,
    binding: Binding,
    bindings: &[Binding],
) -> Value {
    assess_targets(session, now, binding, bindings).snapshot
}

/// Use the same evidence decision for the status response and the Goal gate.
pub struct DeliveryAssessment {
    pub snapshot: Value,
    pub open: bool,
}

pub fn assess_targets(
    session: &Session,
    now: DateTime<Utc>,
    binding: Binding,
    bindings: &[Binding],
) -> DeliveryAssessment {
    let read = |key| session.metadata_json::<WaitReceipt>(key);
    let mut delivery = read(DELIVERY);
    let targets = crate::delivery_targets::checked(session, now, bindings);
    let tasks = session.own_task_list();
    let graph = tasks.map(|list| bamboo_domain::TaskGraph::new(&list.items));
    // An observed process can prove execution while the owning Task
    // still has declared acceptance criteria outstanding.
    // Inspect every target so a separate open check cannot hide an unfinished
    // task. A task can own several of the (at most 16) delivery targets.
    let mut pending_tasks = Vec::new();
    let mut open = legacy_open(session, binding) || targets.is_none();
    for receipt in targets.iter().flatten() {
        let (true, Some(id)) = (receipt.satisfied, receipt.request.delivery_task.as_deref()) else {
            open = true;
            continue;
        };
        let item = tasks.and_then(|list| list.items.iter().find(|task| task.id == id));
        let state = graph.as_ref().and_then(|graph| graph.state(id));
        let Some((item, state)) = item.zip(state) else {
            open = true;
            continue;
        };
        if !state.completed
            && (state.group || !item.completion_criteria.is_empty())
            && !pending_tasks.contains(&id)
        {
            pending_tasks.push(id);
        }
    }
    open |= !pending_tasks.is_empty();
    if let Some(receipt) = delivery
        .as_mut()
        .filter(|r| r.request.repository.is_some() && binding != Binding::Current)
    {
        receipt.satisfied = false;
        for (c, v) in receipt
            .request
            .conditions
            .iter()
            .zip(&mut receipt.observations)
        {
            if c.kind.forge() && *v == Observation::Satisfied {
                *v = if binding == Binding::Changed {
                    Observation::RevisionChanged
                } else {
                    Observation::Unavailable
                };
            }
        }
    }
    if delivery.is_none() {
        delivery = targets.as_ref().and_then(|entries| entries.last().cloned());
    }
    let state = if open && session.last_run_status().as_deref() == Some("completed") {
        "completed_with_open_loops"
    } else if open {
        "awaiting_evidence"
    } else if delivery.is_some() {
        "verified"
    } else {
        "untracked"
    };
    let progress = session.metadata_json::<Value>(PROGRESS);
    let ready = tasks
        .zip(graph.as_ref())
        .and_then(|(list, graph)| crate::parent_work::select_with_graph(&list.items, graph));
    let process = tasks
        .zip(graph.as_ref())
        .and_then(|(list, graph)| crate::process::projection(session, list, graph));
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
            let state = graph.as_ref()?.state(&item.id)?;
            if state.ready {
                return None;
            }
            let mut deps: Vec<_> = state
                .waiting_on
                .iter()
                .copied()
                .filter(|id| id.len() <= 64)
                .collect();
            if deps.is_empty() {
                if let Some(parent) = state.held_by.filter(|id| id.len() <= 64) {
                    deps.push(parent);
                } else if state.group
                    && item.blockers.is_empty()
                    && item.status != TaskItemStatus::Blocked
                {
                    return None;
                }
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
    let mut view = json!({"session_id":session.id,"created_at":session.created_at,"observed_at":now,
        "delivery_targets":targets,"delivery_status":state,"delivery":delivery,"last_wait":read(LAST_WAIT),"wait":wait,"progress":progress,
        "ready":ready.map(|r|r.ready_task_ids).unwrap_or_default(),"blocked":blocked,"next_action":next});
    if !pending_tasks.is_empty() {
        view["pending_delivery_tasks"] = json!(pending_tasks);
    }
    if let Some(plan) = process {
        view["process_v1"] = plan;
    }
    DeliveryAssessment {
        snapshot: view,
        open,
    }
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
        let mut receipt = json!({"request":{"delivery":true,"conditions":[{"kind":"process_succeeded","target":"a"}],"deadline_ms":5000},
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
        assert!(retains_requirements(&session, &plan, Binding::Unavailable));
        // A restarted process may have a new handle, but a weaker predicate
        // cannot replace successful completion.
        plan.conditions[0].target = "other".into();
        assert!(retains_requirements(&session, &plan, Binding::Unavailable));
        plan.conditions[0].kind = ConditionKind::ProcessExited;
        assert!(!retains_requirements(&session, &plan, Binding::Unavailable));
        plan.delivery = false;
        assert!(retains_requirements(&session, &plan, Binding::Unavailable));
        receipt["observations"] = json!(["satisfied"]);
        session
            .metadata
            .insert(DELIVERY.into(), receipt.to_string());
        assert_eq!(snapshot(&session, now)["delivery_status"], "verified");
    }
}
