//! A cursor selects an observation, never a permission or a delivery receipt.
//! The Host revalidates Project, first-input admission and workspace on each read.
use bamboo_domain::{
    ConditionKind, Observation, ProjectId, Session, SessionCallerReference, SessionMessageId,
    WaitCondition,
};
use serde_json::json;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PendingInput {
    PlanApproval,
    Permission,
    Question,
    AwaitingResponse,
}

pub fn pending_input(worker: &Session) -> Option<PendingInput> {
    if worker
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.plan_mode.as_ref())
        .is_some_and(|plan| plan.status == bamboo_domain::PlanModeStatus::AwaitingApproval)
    {
        Some(PendingInput::PlanApproval)
    } else if bamboo_domain::pending_permission_occurrence(worker).is_some() {
        Some(PendingInput::Permission)
    } else if worker.has_pending_question() {
        Some(PendingInput::Question)
    } else if worker.last_run_status().as_deref() == Some("awaiting_response") {
        Some(PendingInput::AwaitingResponse)
    } else {
        None
    }
}

fn digest(value: serde_json::Value) -> String {
    let id = SessionMessageId::stable("worker-observation-v1", &value);
    id.as_str()
        .strip_prefix("stable-")
        .unwrap_or(id.as_str())
        .to_owned()
}

fn proof(
    caller: &SessionCallerReference,
    project: &ProjectId,
    worker: &Session,
    run: &str,
    state: &str,
) -> String {
    digest(json!([
        caller,
        project,
        SessionCallerReference::from(worker),
        worker.metadata.get(super::FIRST_INPUT_KEY),
        worker
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.last_human_input.as_ref()),
        run,
        state
    ]))
}

fn terminal(worker: &Session, live: Option<&str>) -> Option<String> {
    worker.last_run_status().filter(|v| {
        live.is_none()
            && matches!(
                v.as_str(),
                "completed" | "cancelled" | "failed" | "error" | "timeout"
            )
    })
}

/// The cursor only observes subsequent changes. Surface existing results
/// and unanswered prompts before the Manager subscribes to running peers.
pub fn next_action(worker: &Session, live: Option<&str>) -> &'static str {
    if pending_input(worker).is_some() {
        "route_input"
    } else if terminal(worker, live).is_some() {
        "review_result"
    } else if live.is_some() {
        "wait_for_change"
    } else {
        "inspect_status"
    }
}

// Ignore heartbeats, streaming deltas and ordinary tool calls. A pending
// occurrence may change without a run transition (for example a new prompt).
fn state(worker: &Session, live: Option<&str>) -> String {
    let pending = pending_input(worker);
    // The previous terminal checkpoint can remain on disk while a new
    // run is streaming. A verified live owner takes precedence.
    let terminal = terminal(worker, live);
    let request = worker.pending_question.as_ref().map(|q| {
        (
            &q.tool_call_id,
            bamboo_domain::latest_response_occurrence(worker, &q.tool_call_id),
        )
    });
    let answered = worker
        .metadata
        .get(bamboo_domain::CONSUMED_RESPONSE_OCCURRENCES_KEY);
    let tag = if pending.is_some() {
        'q'
    } else if terminal.is_some() {
        't'
    } else {
        'r'
    };
    format!(
        "{tag}{}",
        &digest(json!([pending, request, terminal, answered]))[..24]
    )
}

fn run(worker: &Session, live: Option<&str>) -> String {
    live.or_else(|| worker.host_run_id())
        .map(|id| digest(json!(id))[..24].to_owned())
        .unwrap_or_else(|| "-".into())
}

pub fn condition(
    caller: &SessionCallerReference,
    project: &ProjectId,
    worker: &Session,
    live: Option<&str>,
) -> Option<WaitCondition> {
    let state = state(worker, live);
    let run = run(worker, live);
    let proof = proof(caller, project, worker, &run, &state);
    let target = format!("{}:{run}:{state}:{proof}", worker.id);
    (target.len() <= 256).then_some(WaitCondition {
        kind: ConditionKind::WorkerChanged,
        target,
    })
}

pub fn session_id(target: &str) -> Option<&str> {
    target.rsplitn(4, ':').nth(3)
}

pub fn observe(
    caller: &SessionCallerReference,
    project: &ProjectId,
    worker: &Session,
    target: &str,
    live: Option<&str>,
) -> Observation {
    let mut parts = target.rsplitn(4, ':');
    let (Some(token), Some(previous), Some(started), Some(id)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Observation::Unavailable;
    };
    if id != worker.id || token != proof(caller, project, worker, started, previous) {
        return Observation::Unavailable;
    }
    let current = state(worker, live);
    let changed_run = run(worker, live) != started;
    if changed_run
        && started != "-"
        && (live.is_some() || worker.host_run_id().is_some())
        && previous.starts_with('r')
    {
        // A replacement run cannot stand in for the one being monitored.
        return Observation::RevisionChanged;
    }
    if current != previous || (changed_run && current.starts_with('t')) {
        Observation::Satisfied
    } else {
        Observation::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{ConditionWait, WaitMode};

    #[test]
    fn independent_lanes_wake_once_for_completion_question_and_denial_without_delivery() {
        let project = ProjectId::new();
        let caller = SessionCallerReference::from(&Session::new("pm", "test"));
        let mut workers = ["fast", "blocked", "slow"].map(|id| {
            let mut s = Session::new(id, "test");
            s.set_host_run_id("run1");
            s.set_last_run_status("running");
            s
        });
        let watch = |w: &Session| condition(&caller, &project, w, None).unwrap();
        let plan = ConditionWait {
            conditions: workers.iter().map(watch).collect(),
            mode: WaitMode::Any,
            deadline_ms: 10_000,
            delivery: false,
            head: None,
            base: None,
            quorum: None,
            repository: None,
        };
        let recovered: ConditionWait =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        let read = |i: usize, worker: &Session| {
            observe(
                &caller,
                &project,
                worker,
                &recovered.conditions[i].target,
                None,
            )
        };
        for stale in [Observation::RevisionChanged, Observation::Unavailable] {
            let obs = vec![stale, Observation::Pending, Observation::Pending];
            let receipt =
                crate::conditions::decision(&recovered, obs.clone(), chrono::Utc::now(), false)
                    .unwrap();
            assert!(!receipt.satisfied && !receipt.timed_out);
            assert_eq!(receipt.observations, obs);
        }
        workers[0].set_last_run_status("completed");
        workers[1].set_pending_question(
            "q".into(),
            "ask_user".into(),
            "private question".into(),
            vec![],
            true,
        );
        assert_eq!(pending_input(&workers[1]), Some(PendingInput::Question));
        let values: Vec<_> = workers
            .iter()
            .enumerate()
            .map(|(i, s)| read(i, s))
            .collect();
        assert_eq!(
            values,
            [
                Observation::Satisfied,
                Observation::Satisfied,
                Observation::Pending
            ]
        );
        assert!(
            crate::conditions::decision(&recovered, values, chrono::Utc::now(), false)
                .unwrap()
                .satisfied
        );
        let cursor = watch(&workers[1]);
        assert!(!cursor.target.contains("private"));
        assert_eq!(session_id(&cursor.target), Some("blocked"));
        let check = |s: &Session| observe(&caller, &project, s, &cursor.target, None);
        assert_eq!(check(&workers[1]), Observation::Pending);
        workers[1].pending_question = None;
        workers[1].set_last_run_status("cancelled");
        assert_eq!(check(&workers[1]), Observation::Satisfied);
        assert!(crate::conditions::validate(&ConditionWait {
            mode: WaitMode::All,
            delivery: true,
            ..plan
        })
        .is_err());
        workers[2].set_host_run_id("replacement");
        assert_eq!(read(2, &workers[2]), Observation::RevisionChanged);
        assert_eq!(
            check(&Session::new("blocked", "test")),
            Observation::Unavailable
        );
        assert_eq!(
            observe(
                &caller,
                &ProjectId::new(),
                &workers[1],
                &cursor.target,
                None
            ),
            Observation::Unavailable
        );
        assert_eq!(check(&workers[0]), Observation::Unavailable);
    }
}
