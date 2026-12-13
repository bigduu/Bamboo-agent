//! One scheduling opportunity after admitted partial results. The original
//! wait stays armed. A later broad wait can suspend on unchanged evidence.
use super::child_completion_recovery::{inbox_envelope, ordinary_child_replay_candidate};
use crate::session_app::child_session::{owned_tree, result_projection, ChildSessionPort};
use bamboo_domain::{
    ChildWaitPolicy, Role, Session, SessionMessageBody, SessionMessageEnvelope, SessionMessageId,
    SessionMessageKind, SessionMessageSource,
};
use bamboo_orchestration::parent_work::select_parent_work;
use serde_json::{json, Value};

const RECENT_MESSAGES: usize = 64;
pub(crate) const MAX_CANDIDATES: usize = 4;

pub(crate) const PARENT_WORK_CONSIDERED: &str = "subagent_parent_work_considered";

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
        || active.is_empty()
        || !active.iter().all(|id| {
            wait.child_session_ids.contains(id) && !wait.provisional_deliveries.contains_key(id)
        })
    {
        return vec![];
    }
    let forwarded = bamboo_agent_core::tools::context::forwarded_parent_outcomes(&parent.id);
    let mut completed = Vec::new();
    for envelope in recent_outcomes(parent) {
        let SessionMessageBody::ChildOutcome(outcome) = &envelope.body else {
            continue;
        };
        let id = &outcome.child_session_id;
        if envelope.created_at >= wait.registered_at
            && forwarded
                .as_ref()
                .is_none_or(|ids| ids.contains(&envelope.id))
            && id.len() <= 128
            && id.trim() == id
            && bamboo_domain::validate_supervisor_target_id(id).is_ok()
            && wait.child_session_ids.contains(id)
            && !wait.provisional_deliveries.contains_key(id)
            && !active.contains(id)
            && !completed.iter().any(|(seen, _)| seen == id)
        {
            completed.push((id.clone(), envelope.created_at));
            if completed.len() == MAX_CANDIDATES {
                break;
            }
        }
    }
    completed
}

fn recent_outcomes(parent: &Session) -> impl Iterator<Item = SessionMessageEnvelope> + '_ {
    parent.messages.iter().rev().take(RECENT_MESSAGES)
        .take_while(|message| !(message.role == Role::Tool
            && message.metadata.as_ref().is_some_and(|metadata| metadata[PARENT_WORK_CONSIDERED] == true)))
        .filter_map(|message| {
            if message.role != Role::User || !parent.session_inbox_admission()?.contains_str(&message.id) {
                return None;
            }
            let envelope = inbox_envelope(message)?;
            (envelope.kind == SessionMessageKind::ChildOutcome
                && matches!(&envelope.source, SessionMessageSource::Runtime { subsystem } if subsystem == "child_completion_coordinator")
                && envelope.target_session_id == parent.id
                && matches!(&envelope.body, SessionMessageBody::ChildOutcome(outcome) if outcome.status == "completed")
                && bamboo_domain::is_matching_session_message(message, &envelope)).then_some(envelope)
        })
}

fn ready_tasks(parent: &Session) -> Option<Value> {
    let tasks = parent
        .task_list
        .as_ref()
        .filter(|list| list.session_id == parent.id)?;
    let work = select_parent_work(&tasks.items)?;
    Some(json!({
        "ready_task_ids": work.ready_task_ids,
        "ready_count": work.ready_count,
        "blocked_task_ids": work.blocked_task_ids,
        "blocked_count": work.blocked_count,
    }))
}

/// A Worker owns its Task plan and tool receipts. Only recent outcome IDs
/// cross the bridge. The Host independently checks admission and idleness.
pub fn worker_parent_work(parent: &Session) -> Option<(Vec<SessionMessageId>, Value)> {
    let work = ready_tasks(parent)?;
    let ids = recent_outcomes(parent)
        .take(MAX_CANDIDATES)
        .map(|event| event.id)
        .collect::<Vec<_>>();
    (!ids.is_empty()).then_some((ids, work))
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
        && result_projection::ordinary_completed_child(child)
}

/// Advisory only. A follow-up still needs an explicit assignment, ordinary
/// SubAgent chat admission and the Host's current permission checks.
pub async fn parent_work_before_wait(
    port: &dyn ChildSessionPort,
    parent: &Session,
    active: &[String],
) -> Option<Value> {
    let mut work =
        if bamboo_agent_core::tools::context::forwarded_parent_outcomes(&parent.id).is_some() {
            // The Worker fills in the Task projection from its own snapshot.
            json!({})
        } else {
            ready_tasks(parent)?
        };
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
            && port.is_child_idle_for_followup(&id).await
        {
            reusable.push(id);
        }
    }
    if reusable.is_empty() {
        return None;
    }
    work["status"] = json!("work_available");
    work["reusable_targets"] = json!(reusable);
    work["active_count"] = json!(active.len());
    work["note"] = json!("Advance a ready Task within your authority or send a full assignment to a suitable target via SubAgent chat. Unfinished children remain tracked. To suspend, wait for a specific target or repeat wait without new results.");
    Some(work)
}

#[cfg(test)]
mod tests {
    use super::super::{child_completion_envelope, runtime_resume_message, ChildCompletion};
    use super::*;
    use bamboo_domain::{Message, WaitingForChildrenState};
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
        assert!(completed_siblings(&parent, &["slow".into(), "untracked".into()]).is_empty());
        assert!(completed_siblings(&parent, &[]).is_empty());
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

    #[tokio::test]
    async fn parent_work_forwarding_needs_both_worker_and_host_evidence() {
        use bamboo_agent_core::tools::context::AssistantToolCallBatch;
        let host = partial();
        let mut worker = host.clone();
        worker.agent_runtime_state = None;
        assert!(worker_parent_work(&worker).is_none());
        worker.set_task_list(
            bamboo_tools::TaskTool::task_list_from_args(
                &json!({"tasks":[{"id":"local","content":"worker-only task","status":"pending"}]}),
                &worker.id,
            )
            .unwrap(),
        );
        let (ids, work) = worker_parent_work(&worker).unwrap();
        assert!(host.task_list.is_none());
        assert_eq!(work["ready_task_ids"], json!(["local"]));
        assert_eq!(ids[0].as_str(), host.messages[0].id);
        for (selected, expected) in [(ids, 1), (vec![SessionMessageId::new()], 0)] {
            let call = bamboo_domain::ToolCall {
                id: "wait".into(),
                tool_type: "function".into(),
                function: bamboo_domain::FunctionCall {
                    name: "SubAgent".into(),
                    arguments: json!({"intent":"wait"}).to_string(),
                },
            };
            let batch = AssistantToolCallBatch::from_forwarded_checkpoint(
                &host,
                &SessionMessageId::new(),
                call,
            )
            .with_forwarded_outcomes(selected);
            AssistantToolCallBatch::scope(Some(batch), async {
                assert_eq!(completed_siblings(&host, &["slow".into()]).len(), expected);
            })
            .await;
        }
        // Receipt exists only in the Worker's store. A fresh Assistant batch
        // must fall back to an ordinary wait while the Host remains unchanged.
        let mut receipt = Message::tool_result("wait", "work available");
        receipt.metadata = Some(json!({(PARENT_WORK_CONSIDERED): true}));
        worker.add_message(receipt);
        assert!(worker_parent_work(&worker).is_none());
        assert_eq!(completed_siblings(&host, &["slow".into()]).len(), 1);
    }

    #[test]
    fn consume_the_opportunity_once_per_new_result() {
        let active = ["slow".into()];
        let mut parent = partial();
        let status = json!({"status":"work_available"}).to_string();
        parent.add_message(Message::user(status.clone()));
        parent.add_message(Message::tool_result("foreign", status.clone()));
        assert_eq!(completed_siblings(&parent, &active).len(), 1);
        let mut receipt = Message::tool_result(
            "wait",
            format!("{status}\n<post_tool_use_feedback>ok</post_tool_use_feedback>"),
        );
        receipt.metadata = Some(json!({(PARENT_WORK_CONSIDERED): true}));
        parent.add_message(receipt);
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
