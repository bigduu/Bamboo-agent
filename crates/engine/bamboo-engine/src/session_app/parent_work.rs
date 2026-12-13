//! One scheduling opportunity after admitted partial results. The original
//! wait stays armed. A later broad wait can suspend on unchanged evidence.
use super::child_completion_recovery::{inbox_envelope, ordinary_child_replay_candidate};
use crate::session_app::child_session::{owned_tree, ChildSessionPort, MAX_CHILD_RESULT_BYTES};
use bamboo_domain::{
    ChildWaitPolicy, Message, Role, Session, SessionMessageBody, SessionMessageKind,
    SessionMessageSource,
};
use bamboo_orchestration::parent_work::select_parent_work;
use serde_json::{json, Value};

const RECENT_MESSAGES: usize = 64;
const MAX_CANDIDATES: usize = 4;

fn previous_offer(message: &Message, history: &[Message]) -> bool {
    if message.role != Role::Tool
        || message.tool_success != Some(true)
        || message.content.len() > MAX_CHILD_RESULT_BYTES
        || !message.content.contains("work_available")
    {
        return false;
    }
    let Some(id) = message.tool_call_id.as_deref() else {
        return false;
    };
    serde_json::from_str::<Value>(&message.content)
        .is_ok_and(|value| value["status"] == "work_available")
        && history.iter().rev().any(|m| {
            m.role == Role::Assistant
                && m.tool_calls
                    .iter()
                    .flatten()
                    .any(|call| call.id == id && call.function.name == "SubAgent")
        })
}

/// Read the admitted runtime envelope, never the Child's rendered answer.
/// Limit both history traversal and Host reads even for a very large fan-out.
fn completed_siblings(
    parent: &Session,
    active: &[String],
) -> Vec<(String, chrono::DateTime<chrono::Utc>)> {
    let Some(wait) = parent
        .agent_runtime_state
        .as_ref()
        .and_then(|state| state.waiting_for_children.as_ref())
    else {
        return vec![];
    };
    if wait.wait_for != ChildWaitPolicy::All
        || !active.iter().any(|id| wait.child_session_ids.contains(id))
    {
        return vec![];
    }
    let Some(admitted) = parent.session_inbox_admission() else {
        return vec![];
    };
    let mut completed = Vec::new();
    let tail = &parent.messages[parent.messages.len().saturating_sub(RECENT_MESSAGES)..];
    for (i, message) in tail.iter().enumerate().rev() {
        if previous_offer(message, &tail[..i]) {
            break;
        }
        if message.role != Role::User || !admitted.contains_str(&message.id) {
            continue;
        }
        let Some(envelope) = inbox_envelope(message) else {
            continue;
        };
        let SessionMessageBody::ChildOutcome(outcome) = &envelope.body else {
            continue;
        };
        let id = &outcome.child_session_id;
        if envelope.kind == SessionMessageKind::ChildOutcome
            && matches!(&envelope.source, SessionMessageSource::Runtime { subsystem } if subsystem == "child_completion_coordinator")
            && envelope.target_session_id == parent.id
            && envelope.created_at >= wait.registered_at
            && outcome.status == "completed"
            && id.len() <= 128
            && id.trim() == id
            && bamboo_domain::validate_supervisor_target_id(id).is_ok()
            && wait.child_session_ids.contains(id)
            && !wait.provisional_deliveries.contains_key(id)
            && !active.contains(id)
            && !completed.iter().any(|(seen, _)| seen == id)
            && bamboo_domain::is_matching_session_message(message, &envelope)
        {
            completed.push((id.clone(), envelope.created_at));
            if completed.len() == MAX_CANDIDATES {
                break;
            }
        }
    }
    completed
}

fn reusable_child(parent: &Session, child: &Session) -> bool {
    child.parent_created_at == Some(parent.created_at)
        && owned_tree::edge(
            parent,
            child,
            &parent.root_session_id,
            parent.project_id_meta().as_deref(),
        )
        .is_ok()
        && !parent
            .supervisor_management
            .as_ref()
            .is_some_and(|state| state.classifies_observer(parent, child))
        && ordinary_child_replay_candidate(child)
        && !child.has_pending_question()
        && child.last_run_status().as_deref() == Some("completed")
}

/// Advisory only. A follow-up still needs an explicit assignment, ordinary
/// SubAgent chat admission and the Host's current permission checks.
pub async fn parent_work_before_wait(
    port: &dyn ChildSessionPort,
    parent: &Session,
    active: &[String],
) -> Option<Value> {
    let tasks = parent
        .task_list
        .as_ref()
        .filter(|list| list.session_id == parent.id)?;
    let work = select_parent_work(&tasks.items)?;
    let mut reusable = Vec::new();
    for (id, completed_at) in completed_siblings(parent, active) {
        let Ok(child) = port.load_child_for_parent(&parent.id, &id).await else {
            continue;
        };
        if child.id == id
            && child.created_at <= completed_at
            && reusable_child(parent, &child)
            && !port.is_child_running(&id).await
            && !port.is_child_stop_unconfirmed(&child).await
        {
            reusable.push(id);
        }
    }
    if reusable.is_empty() {
        return None;
    }
    Some(json!({
        "status": "work_available",
        "ready_task_ids": work.ready_task_ids,
        "ready_count": work.ready_count,
        "blocked_task_ids": work.blocked_task_ids,
        "blocked_count": work.blocked_count,
        "reusable_targets": reusable,
        "active_count": active.len(),
        "note": "Advance a ready Task within your authority or send a full assignment to a suitable target via SubAgent chat. Unfinished children remain tracked. To suspend, wait for a specific target or repeat wait without new results."
    }))
}

#[cfg(test)]
mod tests {
    use super::super::{child_completion_envelope, runtime_resume_message, ChildCompletion};
    use super::*;
    use bamboo_domain::{FunctionCall, ToolCall, WaitingForChildrenState};
    use chrono::Utc;

    fn partial() -> Session {
        let mut parent = Session::new("parent", "model");
        let now = Utc::now();
        parent
            .agent_runtime_state
            .get_or_insert_default()
            .waiting_for_children = Some(WaitingForChildrenState::for_children(
            vec!["fast".into(), "slow".into()],
            ChildWaitPolicy::All,
            now,
        ));
        let completion = ChildCompletion {
            parent_session_id: parent.id.clone(),
            child_session_id: "fast".into(),
            status: "completed".into(),
            error: None,
            completed_at: now,
            source: None,
        };
        let presentation = runtime_resume_message(&completion, 1, Some("done"));
        let envelope =
            child_completion_envelope(&completion, now, Some("done".into()), &presentation);
        parent.add_message(envelope.to_provider_message().unwrap());
        parent.session_inbox_admission_mut().record(envelope.id, 1);
        parent
    }

    #[test]
    fn only_admitted_outcomes_of_this_all_wait_can_trigger_work() {
        let active = ["slow".into()];
        let mut parent = partial();
        assert_eq!(completed_siblings(&parent, &active)[0].0, "fast");
        assert!(completed_siblings(&parent, &["other".into()]).is_empty());
        assert!(completed_siblings(&parent, &["slow".into(), "fast".into()]).is_empty());
        let mut changed = parent.clone();
        changed.messages[0].content.push_str("edited");
        assert!(completed_siblings(&changed, &active).is_empty());
        let mut missing = parent.clone();
        *missing.session_inbox_admission_mut() = Default::default();
        assert!(completed_siblings(&missing, &active).is_empty());
        let runtime = parent.agent_runtime_state.as_mut().unwrap();
        runtime.waiting_for_children.as_mut().unwrap().wait_for = ChildWaitPolicy::Any;
        assert!(completed_siblings(&parent, &active).is_empty());
        let wait = parent
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .waiting_for_children
            .as_mut()
            .unwrap();
        wait.wait_for = ChildWaitPolicy::All;
        wait.registered_at += chrono::Duration::seconds(1);
        assert!(completed_siblings(&parent, &active).is_empty());
    }

    #[test]
    fn reuse_requires_the_same_parent_lifetime_and_an_ordinary_finished_child() {
        let parent = partial();
        let mut child = Session::new_child_of("fast", &parent, "model", "Review");
        child.set_last_run_status("completed");
        assert!(reusable_child(&parent, &child));
        let mut replaced = parent.clone();
        replaced.created_at -= chrono::Duration::seconds(1);
        assert!(!reusable_child(&replaced, &child));
        child.set_last_run_status("running");
        assert!(!reusable_child(&parent, &child));
        child.set_last_run_status("completed");
        child.set_subagent_type("guardian");
        assert!(!reusable_child(&parent, &child));
    }

    #[test]
    fn consume_the_opportunity_once_per_new_result() {
        let active = ["slow".into()];
        let mut parent = partial();
        let status = json!({"status":"work_available"}).to_string();
        parent.add_message(Message::user(status.clone()));
        parent.add_message(Message::tool_result("foreign", status.clone()));
        assert_eq!(completed_siblings(&parent, &active).len(), 1);
        parent.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "wait".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "SubAgent".into(),
                    arguments: json!({"intent":"wait"}).to_string(),
                },
            }]),
        ));
        parent.add_message(Message::tool_result("wait", status));
        assert!(completed_siblings(&parent, &active).is_empty());
        let mut next = partial();
        let result = next.messages.pop().unwrap();
        parent.session_inbox_admission_mut().record(
            bamboo_domain::SessionMessageId::parse(&result.id).unwrap(),
            2,
        );
        parent.add_message(result);
        assert_eq!(completed_siblings(&parent, &active).len(), 1);
    }
}
