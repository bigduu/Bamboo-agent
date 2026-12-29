//! A broad wait can yield once for admitted outcomes or newly ready Tasks.
//! A receipt preserves the observation across restart. Never disarm siblings.
use super::child_completion_recovery::{inbox_envelope, ordinary_child_result_candidate};
use crate::session_app::child_session::{owned_tree, result_projection, ChildSessionPort};
use bamboo_domain::{
    ChildWaitPolicy, Role, Session, SessionMessageBody, SessionMessageEnvelope, SessionMessageId,
    SessionMessageKind, SessionMessageSource,
};
use bamboo_orchestration::parent_work::{
    decide_parent_wait, select_parent_work, ParentWaitDecision,
};
use bamboo_orchestration::worker_matching::Route;
use serde_json::{json, Value};

const RECENT_MESSAGES: usize = 64;
pub(crate) const MAX_CANDIDATES: usize = 4;

pub(crate) const PARENT_WORK_CONSIDERED: &str = "subagent_parent_work_considered";

pub(crate) const PARENT_READY_IDS: &str = "subagent_parent_ready_ids";

pub(crate) fn ready_ids(parent: &Session) -> Vec<String> {
    parent
        .task_list
        .as_ref()
        .filter(|list| list.session_id == parent.id)
        .and_then(|list| select_parent_work(&list.items))
        .map(|work| work.ready_task_ids)
        .unwrap_or_default()
}

pub(crate) const PARENT_WAIT_ALL: &str = "subagent_wait_all";

/// Two successful single-target waits have identical public receipts even
/// when both name the same Child. Bind the original calls to the Host's
/// suspension markers and the live registration before sharing an observation.
fn named_pair(parent: &Session, wait: &bamboo_domain::WaitingForChildrenState) -> bool {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Request<'a> {
        intent: &'a str,
        target: &'a str,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Receipt<'a> {
        status: &'a str,
        waiting_on: u8,
        already_terminal_count: u8,
        wait_for: &'a str,
        runtime_control: &'a str,
    }

    let [.., assistant, first, second] = parent.messages.as_slice() else {
        return false;
    };
    let Some([a, b]) = assistant.tool_calls.as_deref() else {
        return false;
    };
    if assistant.role != Role::Assistant
        || assistant.id.is_empty()
        || assistant.compressed
        || assistant.created_at > wait.registered_at
        || first.created_at < wait.registered_at
        || second.created_at < first.created_at
        || wait.timeout_at.is_some_and(|t| t <= chrono::Utc::now())
        || first.id == second.id
        || a.id == b.id
        || wait.registered_by_tool_call_id.as_deref() != Some(a.id.as_str())
    {
        return false;
    }
    let targets = [(a, first), (b, second)].map(|(call, result)| {
        let meta = result.metadata.as_ref()?;
        let args = call.function.arguments.trim();
        let request: Request<'_> = serde_json::from_str(args).ok()?;
        let receipt: Receipt<'_> = serde_json::from_str(&result.content).ok()?;
        (!call.id.trim().is_empty()
            && call.tool_type == "function"
            && call.function.name == "SubAgent"
            && result.role == Role::Tool
            && result.tool_call_id.as_ref() == Some(&call.id)
            && result.tool_success == Some(true)
            && !result.compressed
            && !result.id.is_empty()
            && result.id != assistant.id
            && result.tool_calls.is_none()
            && meta["tool_name"] == "SubAgent"
            && meta["success"] == true
            && meta[PARENT_WAIT_ALL] == false
            && meta.get(PARENT_WORK_CONSIDERED).is_none()
            && args.starts_with('{')
            && request.intent == "wait"
            && bamboo_domain::validate_supervisor_target_id(request.target).is_ok()
            && wait.child_session_ids.iter().any(|id| id == request.target)
            && result.content.trim_start().starts_with('{')
            && receipt.status == "waiting"
            && receipt.waiting_on == 1
            && receipt.already_terminal_count == 0
            && receipt.wait_for == "all"
            && receipt.runtime_control == "waiting_for_children")
            .then_some(request.target)
    });
    matches!(targets, [Some(x), Some(y)] if x != y)
}

/// Only share the bounded publication window. Named calls never qualify
/// for broad-wait scheduling advice or alter which children are awaited.
pub(crate) fn explicit_pair_wait(
    parent: &Session,
) -> Option<&bamboo_domain::WaitingForChildrenState> {
    let runtime = parent.agent_runtime_state.as_ref()?;
    let wait = runtime.waiting_for_children.as_ref()?;
    let message = parent.messages.last()?;
    let metadata = message.metadata.as_ref()?;
    (wait.wait_for == ChildWaitPolicy::All
        && wait.child_session_ids.len() == 2
        && wait.provisional_deliveries.is_empty()
        && message.created_at >= wait.registered_at
        && message.role == Role::Tool
        && message.tool_success == Some(true)
        && message
            .tool_call_id
            .as_deref()
            .is_some_and(|id| !id.is_empty())
        && parent.parent_session_id.is_none()
        && bamboo_domain::SessionCallerReference::from(parent).is_ordinary_root()
        && !crate::ticket_runtime::is_managed_work_root(parent)
        && runtime.plan_mode.is_none()
        && parent.task_list.is_none()
        && !parent.has_pending_question()
        && !parent.has_pending_injected_messages()
        && !runtime.has_background_wait()
        && ((metadata[PARENT_WAIT_ALL] == true && metadata[PARENT_WORK_CONSIDERED] == true)
            || (metadata[PARENT_WAIT_ALL] == false && named_pair(parent, wait))))
    .then_some(wait)
}

/// A pre-launch arm keeps its original tag even if a later explicit wait
/// selects a different scope. Consult only a successful suspension receipt
/// since this wait began, never text from the model or a tool preview.
pub(super) fn permits_progress_check(
    parent: &Session,
    wait: &bamboo_domain::WaitingForChildrenState,
) -> bool {
    for msg in parent.messages.iter().rev().take(RECENT_MESSAGES) {
        if msg.role != Role::Tool
            || msg.created_at < wait.registered_at
            || msg.tool_success != Some(true)
            || msg.tool_call_id.as_deref().is_none_or(str::is_empty)
        {
            continue;
        }
        let Some(meta) = &msg.metadata else { continue };
        if let Some(broad) = meta.get(PARENT_WAIT_ALL) {
            return broad == true && meta[PARENT_WORK_CONSIDERED] == true;
        }
        if msg.tool_call_id == wait.registered_by_tool_call_id
            && meta[PARENT_WORK_CONSIDERED] == true
        {
            return true;
        }
    }
    // Automatic group waits without an explicit tool have no target.
    wait.child_session_ids.len() > 1 && wait.registered_by_tool_call_id.is_none()
}

// Only a newly visible ready ID matters. Activity, note edits and repeating
// an unchanged Task update cannot keep a Parent awake.
fn newly_ready(parent: &Session) -> bool {
    let Some(receipt) = parent
        .messages
        .iter()
        .rev()
        .take(RECENT_MESSAGES)
        .find(|m| {
            m.role == Role::Tool
                && m.metadata
                    .as_ref()
                    .is_some_and(|meta| meta[PARENT_WORK_CONSIDERED] == true)
        })
    else {
        return false;
    };
    if parent
        .agent_runtime_state
        .as_ref()
        .and_then(|r| r.waiting_for_children.as_ref())
        .is_some_and(|wait| receipt.created_at < wait.registered_at)
    {
        return false;
    }
    let Some(previous) = receipt
        .metadata
        .as_ref()
        .and_then(|meta| meta[PARENT_READY_IDS].as_array())
    else {
        return false;
    };
    ready_ids(parent)
        .iter()
        .any(|id| !previous.iter().any(|old| old == id))
}

/// Read the admitted runtime envelope, never the Child's rendered answer.
/// Limit both history traversal and Host reads even for a very large fan-out.
fn terminal_siblings(
    parent: &Session,
    active: &[String],
) -> Vec<(String, chrono::DateTime<chrono::Utc>, String)> {
    sibling_outcomes(parent, active, false)
}

fn sibling_outcomes(
    parent: &Session,
    active: &[String],
    include_handled: bool,
) -> Vec<(String, chrono::DateTime<chrono::Utc>, String)> {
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
    for envelope in recent_outcomes(parent, include_handled) {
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
            && !completed.iter().any(|(seen, _, _)| seen == id)
        {
            completed.push((id.clone(), envelope.created_at, outcome.status.clone()));
            if completed.len() == MAX_CANDIDATES {
                break;
            }
        }
    }
    completed
}

fn recent_outcomes(
    parent: &Session,
    include_handled: bool,
) -> impl Iterator<Item = SessionMessageEnvelope> + '_ {
    parent
        .messages
        .iter()
        .rev()
        .take(RECENT_MESSAGES)
        .take_while(move |message| {
            include_handled
                || !(message.role == Role::Tool
                    && message
                        .metadata
                        .as_ref()
                        .is_some_and(|metadata| metadata[PARENT_WORK_CONSIDERED] == true))
        })
        .filter_map(|message| admitted_outcome(parent, message))
}

/// A completed batch can clear the wait before the next model request. Use
/// only the new, admitted tail event. Never infer completion from answer text.
pub(crate) fn released_member_event(parent: &Session) -> Option<&str> {
    let message = parent.messages.last()?;
    admitted_outcome(parent, message)?;
    Some(&message.id)
}

pub(crate) fn admitted_outcome(
    parent: &Session,
    message: &bamboo_domain::Message,
) -> Option<SessionMessageEnvelope> {
    if message.role != Role::User || !parent.session_inbox_admission()?.contains_str(&message.id) {
        return None;
    }
    let envelope = inbox_envelope(message)?;
    (envelope.kind == SessionMessageKind::ChildOutcome
                && matches!(&envelope.source, SessionMessageSource::Runtime { subsystem } if subsystem == "child_completion_coordinator")
                && envelope.target_session_id == parent.id
                && matches!(&envelope.body, SessionMessageBody::ChildOutcome(outcome) if outcome.status == "completed" || super::is_error_like(&outcome.status))
                && bamboo_domain::is_matching_session_message(message, &envelope)).then_some(envelope)
}

/// Request-local Tasks stay with their owner, including in an isolated
/// Worker. An invalid binding must never be treated as an absent plan.
fn scheduling_decision(parent: &Session, fresh_results: bool) -> Option<Value> {
    let items = match &parent.task_list {
        Some(list) if list.session_id != parent.id => return None,
        Some(list) => Some(list.items.as_slice()),
        None => None,
    };
    match decide_parent_wait(items, fresh_results) {
        ParentWaitDecision::Wait => None,
        ParentWaitDecision::ReviewResults => Some(json!({
            "status": "results_available",
            "note": "Review the new Child results and advance independent work within your authority. Unfinished children remain tracked. Wait for a specific target or repeat wait to suspend.",
        })),
        ParentWaitDecision::Advance(work) => Some(json!({
            "status": "work_available",
            "ready_task_ids": work.ready_task_ids,
            "ready_count": work.ready_count,
            "blocked_task_ids": work.blocked_task_ids,
            "blocked_count": work.blocked_count,
        })),
    }
}

/// A Worker owns its Task plan and tool receipts. Only recent outcome IDs
/// cross the bridge. The Host independently checks admission and idleness.
pub fn worker_parent_work(parent: &Session) -> Option<(Vec<SessionMessageId>, Value)> {
    let selected = |handled| {
        recent_outcomes(parent, handled)
            .take(MAX_CANDIDATES)
            .map(|event| event.id)
            .collect::<Vec<_>>()
    };
    let mut ids = selected(false);
    let recheck = ids.is_empty() && newly_ready(parent);
    if recheck {
        ids = selected(true);
    }
    let mut work = scheduling_decision(parent, !ids.is_empty())?;
    if recheck {
        work["newly_ready"] = json!(true);
    }
    Some((ids, work))
}

pub(super) async fn followup_route(
    port: &dyn ChildSessionPort,
    parent: &Session,
    child: &Session,
    unavailable: Option<&[(String, chrono::DateTime<chrono::Utc>)]>,
    valid_profile: bool,
) -> Route {
    let workspace = |s: &Session| s.workspace_path_meta().or_else(|| s.workspace.clone());
    if !valid_profile {
        Route::CheckTools
    } else if workspace(parent) != workspace(child) {
        Route::WorkspaceChanged
    } else if unavailable.as_ref().is_none_or(|members| {
        members
            .iter()
            .any(|(id, birth)| id == &child.id && *birth == child.created_at)
    }) {
        Route::Blocked
    } else if child.has_runtime_wait()
        || port.is_child_running(&child.id).await
        || port.is_child_stop_unconfirmed(child).await
        || !port.is_child_idle_for_followup(&child.id).await
    {
        Route::Busy
    } else {
        Route::ContinueAssignment
    }
}

pub(super) fn ordinary_terminal_sibling(parent: &Session, child: &Session, status: &str) -> bool {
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
        && ordinary_child_result_candidate(child)
        && child.last_run_status().as_deref() == Some(status)
        && result_projection::ordinary_result_contract(child)
}

/// Advisory only. A follow-up still needs an explicit assignment, ordinary
/// SubAgent chat admission and the Host's current permission checks.
pub async fn parent_work_before_wait(
    port: &dyn ChildSessionPort,
    parent: &Session,
    active: &[String],
) -> Option<Value> {
    let candidates = terminal_siblings(parent, active);
    let plan_event = newly_ready(parent)
        && parent
            .agent_runtime_state
            .as_ref()
            .and_then(|state| state.waiting_for_children.as_ref())
            .is_some_and(|wait| {
                wait.wait_for == ChildWaitPolicy::All
                    && !active.is_empty()
                    && active.iter().all(|id| {
                        wait.child_session_ids.contains(id)
                            && !wait.provisional_deliveries.contains_key(id)
                    })
            })
        && bamboo_agent_core::tools::context::forwarded_parent_outcomes(&parent.id).is_none();
    let mut work =
        if bamboo_agent_core::tools::context::forwarded_parent_outcomes(&parent.id).is_some() {
            // Preserve the existing bridge acknowledgement. The Worker replaces
            // it with its own decision only after the Host confirms shared evidence.
            json!({"status":"work_available"})
        } else {
            scheduling_decision(parent, plan_event || !candidates.is_empty())?
        };
    let mut completed = Vec::new();
    // A new Task may match a previously considered Worker. Recheck that
    // Worker without repeating its outcome or presenting it as newly done.
    let mut matches = Vec::new();
    let mut failed = Vec::new();
    // Preserve results on an uncertain board, but never recommend a
    // potentially retired member for another assignment.
    let unavailable = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        port.unavailable_team_members(parent),
    )
    .await
    .ok()
    .flatten();
    let observations = if plan_event {
        sibling_outcomes(parent, active, true)
    } else {
        candidates.clone()
    };
    let items: &[bamboo_domain::TaskItem] = parent
        .task_list
        .as_ref()
        .filter(|list| list.session_id == parent.id && work["ready_task_ids"].is_array())
        .map_or(&[], |list| list.items.as_slice());
    // Read once, only after the Parent has work and a possible route.
    // A busy board has a short read budget and never wakes the Parent.
    let contributions =
        if !items.is_empty() && observations.iter().any(|(_, _, s)| s == "completed") {
            tokio::time::timeout(
                std::time::Duration::from_millis(500),
                port.worker_contributions(parent),
            )
            .await
            .unwrap_or_default()
        } else {
            Vec::new()
        };
    let mut batch = bamboo_orchestration::batch::Batch::with_contributions(items, contributions);
    for (id, completed_at, status) in observations {
        let fresh = candidates.iter().any(|(target, _, _)| target == &id);
        if !fresh && status != "completed" {
            continue;
        }
        let Ok(child) = port.load_child_for_parent(&parent.id, &id).await else {
            continue;
        };
        if child.id != id
            || child.created_at > completed_at
            || !ordinary_terminal_sibling(parent, &child, &status)
        {
            continue;
        }
        if super::is_error_like(&status) {
            failed.push(json!({"target":id,"status":status}));
            continue;
        }
        // Queued input, a reservation or an outstanding question blocks
        // reuse, but does not invalidate an already admitted result.
        let profile =
            crate::session_app::child_session::named_profile::named_profile_tool_names(&child);
        let route = followup_route(
            port,
            parent,
            &child,
            unavailable.as_deref(),
            profile.is_ok(),
        )
        .await;
        let fit = batch.consider(
            &child,
            route,
            profile.as_ref().ok().and_then(|p| p.as_deref()),
        );
        if fresh {
            completed.push(id.clone());
        }
        matches.push((id, fit));
    }
    if completed.is_empty() && failed.is_empty() && !plan_event {
        return None;
    }
    if !failed.is_empty() {
        work["failed_targets"] = json!(failed);
    }
    if plan_event {
        work["newly_ready"] = json!(true);
    }
    if work["status"] == "work_available" {
        work["note"] = json!("Advance a ready Task within your authority. Only listed reusable targets are candidates for a follow-up via SubAgent chat. Unfinished children remain tracked. Wait for a specific target or repeat wait to suspend.");
    }
    work["completed_targets"] = json!(completed);
    matches.sort_by_key(|(_, fit)| std::cmp::Reverse(fit.priority()));
    let reusable: Vec<_> = matches
        .iter()
        .filter(|(_, fit)| fit.route == Route::ContinueAssignment)
        .map(|(id, _)| id)
        .collect();
    work["reusable_targets"] = json!(reusable);
    work["worker_matches"] = json!(matches
        .iter()
        .map(|(id, fit)| json!({"target":id,"match":fit}))
        .collect::<Vec<_>>());
    if work["ready_task_ids"].is_array() {
        work["assignments"] = json!(batch.suggestions());
    }
    work["active_count"] = json!(active.len());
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
    fn prior_team_survives_compacted_history_and_reopen_without_an_active_wait() {
        let mut parent = partial();
        parent.agent_runtime_state = None;
        parent.messages[0].compressed = true;
        for _ in 0..80 {
            parent.add_message(Message::assistant("working", None));
        }
        parent.add_message(Message::user("continue with the next batch"));
        let restored: Session =
            serde_json::from_slice(&serde_json::to_vec(&parent).unwrap()).unwrap();
        assert_eq!(recent_outcomes(&restored, true).count(), 0);
        let candidates = super::super::team_continuity::previous_members(&restored);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].0, "fast");
    }

    #[test]
    fn released_member_after_final_wait_requires_a_fresh_admission() {
        let mut parent = partial();
        parent
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .waiting_for_children = None;
        assert!(terminal_siblings(&parent, &[]).is_empty());
        assert!(released_member_event(&parent).is_some());
        let mut forged = parent.clone();
        *forged.session_inbox_admission_mut() = Default::default();
        assert!(released_member_event(&forged).is_none());
        parent.add_message(Message::user("new question"));
        assert!(released_member_event(&parent).is_none());
    }

    #[test]
    fn only_admitted_outcomes_of_this_all_wait_can_trigger_work() {
        let active = ["slow".into()];
        let mut parent = partial();
        assert_eq!(terminal_siblings(&parent, &active)[0].0, "fast");
        assert!(terminal_siblings(&parent, &["other".into()]).is_empty());
        assert!(terminal_siblings(&parent, &["slow".into(), "untracked".into()]).is_empty());
        assert!(terminal_siblings(&parent, &[]).is_empty());
        assert!(terminal_siblings(&parent, &["slow".into(), "fast".into()]).is_empty());
        let mut changed = parent.clone();
        changed.messages[0].content.push_str("edited");
        assert!(terminal_siblings(&changed, &active).is_empty());
        let mut missing = parent.clone();
        *missing.session_inbox_admission_mut() = Default::default();
        assert!(terminal_siblings(&missing, &active).is_empty());
        let runtime = parent.agent_runtime_state.as_mut().unwrap();
        runtime.waiting_for_children.as_mut().unwrap().wait_for = ChildWaitPolicy::Any;
        assert!(terminal_siblings(&parent, &active).is_empty());
        let wait = parent
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .waiting_for_children
            .as_mut()
            .unwrap();
        wait.wait_for = ChildWaitPolicy::All;
        wait.registered_at += chrono::Duration::seconds(1);
        assert!(terminal_siblings(&parent, &active).is_empty());
    }

    #[test]
    fn progress_requires_the_same_parent_lifetime_and_an_ordinary_finished_child() {
        let parent = partial();
        let mut child = Session::new_child_of("fast", &parent, "model", "Review");
        child.set_last_run_status("completed");
        assert!(ordinary_terminal_sibling(&parent, &child, "completed"));
        let mut replaced = parent.clone();
        replaced.created_at -= chrono::Duration::seconds(1);
        assert!(!ordinary_terminal_sibling(&replaced, &child, "completed"));
        child.set_last_run_status("running");
        assert!(!ordinary_terminal_sibling(&parent, &child, "completed"));
        child.set_last_run_status("completed");
        child.set_subagent_type("guardian");
        assert!(!ordinary_terminal_sibling(&parent, &child, "completed"));
    }

    #[test]
    fn a_later_question_prevents_replay_and_reuse_but_preserves_the_admitted_result() {
        use super::super::child_completion_recovery::ordinary_child_replay_candidate;
        let parent = partial();
        let mut child = Session::new_child_of("fast", &parent, "model", "Review");
        child.set_last_run_status("completed");
        assert!(ordinary_child_replay_candidate(&child));
        child.set_pending_question(
            "question".into(),
            "AskUser".into(),
            "Continue?".into(),
            vec![],
            true,
        );
        assert!(child.has_runtime_wait());
        assert!(!ordinary_child_replay_candidate(&child));
        assert!(ordinary_terminal_sibling(&parent, &child, "completed"));
    }

    #[tokio::test]
    async fn parent_work_forwarding_needs_both_worker_and_host_evidence() {
        use bamboo_agent_core::tools::context::AssistantToolCallBatch;
        let host = partial();
        let mut worker = host.clone();
        worker.agent_runtime_state = None;
        let (review_ids, review) = worker_parent_work(&worker).unwrap();
        assert_eq!(review["status"], "results_available");
        assert!(review.get("ready_task_ids").is_none());
        worker.set_task_list(
            bamboo_tools::TaskTool::task_list_from_args(
                &json!({"tasks":[{"id":"local","content":"worker-only task","status":"pending"}]}),
                &worker.id,
            )
            .unwrap(),
        );
        let (ids, work) = worker_parent_work(&worker).unwrap();
        assert_eq!(ids, review_ids);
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
                assert_eq!(terminal_siblings(&host, &["slow".into()]).len(), expected);
            })
            .await;
        }
        // Receipt exists only in the Worker's store. A fresh Assistant batch
        // must fall back to an ordinary wait while the Host remains unchanged.
        let mut receipt = Message::tool_result("wait", "work available");
        receipt.metadata = Some(json!({(PARENT_WORK_CONSIDERED): true}));
        worker.add_message(receipt);
        assert!(worker_parent_work(&worker).is_none());
        assert_eq!(terminal_siblings(&host, &["slow".into()]).len(), 1);
    }

    #[test]
    fn revised_readiness_survives_restart_and_ignores_unchanged_work() {
        let mut parent = partial();
        let mut plan = bamboo_tools::TaskTool::task_list_from_args(
            &json!({"tasks":[{"id":"review","content":"Review","status":"in_progress"},
                {"id":"apply","content":"Apply","status":"pending","depends_on":["review"]}]}),
            &parent.id,
        )
        .unwrap();
        parent.set_task_list(plan.clone());
        let mut receipt = Message::tool_result("wait", "waiting");
        receipt.metadata =
            Some(json!({(PARENT_WORK_CONSIDERED): true, (PARENT_READY_IDS): ready_ids(&parent)}));
        parent.add_message(receipt.clone());
        assert!(!newly_ready(&parent));
        plan.items[0].status = bamboo_domain::TaskItemStatus::Completed;
        parent.set_task_list(plan);
        let mut restored: Session =
            serde_json::from_slice(&serde_json::to_vec(&parent).unwrap()).unwrap();
        assert!(newly_ready(&restored));
        assert!(terminal_siblings(&restored, &["slow".into()]).is_empty());
        assert_eq!(sibling_outcomes(&restored, &["slow".into()], true).len(), 1);
        assert_eq!(
            worker_parent_work(&restored).unwrap().1["newly_ready"],
            true
        );
        assert_eq!(
            worker_parent_work(&restored).unwrap().1["ready_task_ids"],
            json!(["apply"])
        );
        receipt.metadata =
            Some(json!({(PARENT_WORK_CONSIDERED): true, (PARENT_READY_IDS): ready_ids(&restored)}));
        restored.add_message(receipt);
        assert!(!newly_ready(&restored));
        assert!(worker_parent_work(&restored).is_none());
    }

    #[test]
    fn failed_sibling_is_a_distinct_event_and_never_a_successful_result() {
        let mut parent = partial();
        let now = chrono::Utc::now();
        let completion = ChildCompletion {
            parent_session_id: parent.id.clone(),
            child_session_id: "fast".into(),
            status: "error".into(),
            error: Some("failure".into()),
            completed_at: now,
            source: None,
        };
        let presentation = runtime_resume_message(&completion, 1, None);
        let envelope = child_completion_envelope(&completion, now, None, &presentation);
        parent.add_message(envelope.to_provider_message().unwrap());
        parent.session_inbox_admission_mut().record(envelope.id, 2);
        let events = terminal_siblings(&parent, &["slow".into()]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].2, "error");
        let mut child = Session::new_child_of("fast", &parent, "model", "test");
        child.set_last_run_status("error");
        assert!(ordinary_terminal_sibling(&parent, &child, "error"));
        assert!(!ordinary_terminal_sibling(&parent, &child, "completed"));
    }

    #[test]
    fn latest_suspension_controls_scope_when_a_launch_keeps_the_original_tag() {
        let mut parent = partial();
        let mut wait = parent
            .agent_runtime_state
            .as_ref()
            .unwrap()
            .waiting_for_children
            .clone()
            .unwrap();
        wait.registered_by_tool_call_id = Some("launch".into());
        let mut broad = Message::tool_result("later", "waiting");
        broad.metadata = Some(json!({(PARENT_WORK_CONSIDERED):true, (PARENT_WAIT_ALL):true}));
        parent.add_message(broad);
        assert!(permits_progress_check(&parent, &wait));
        let mut targeted = Message::tool_result("selected", "waiting");
        targeted.metadata = Some(json!({(PARENT_WAIT_ALL):false}));
        parent.add_message(targeted);
        assert!(!permits_progress_check(&parent, &wait));
        wait.registered_at = Utc::now() + chrono::TimeDelta::seconds(1);
        parent.messages.pop();
        assert!(!permits_progress_check(&parent, &wait));
    }

    #[test]
    fn consume_the_opportunity_once_per_new_result() {
        let active = ["slow".into()];
        let mut parent = partial();
        let status = json!({"status":"work_available"}).to_string();
        parent.add_message(Message::user(status.clone()));
        parent.add_message(Message::tool_result("foreign", status.clone()));
        assert_eq!(terminal_siblings(&parent, &active).len(), 1);
        let mut receipt = Message::tool_result(
            "wait",
            format!("{status}\n<post_tool_use_feedback>ok</post_tool_use_feedback>"),
        );
        receipt.metadata = Some(json!({(PARENT_WORK_CONSIDERED): true}));
        parent.add_message(receipt);
        assert!(terminal_siblings(&parent, &active).is_empty());
        let mut next = partial();
        let result = next.messages.pop().unwrap();
        parent.session_inbox_admission_mut().record(
            bamboo_domain::SessionMessageId::parse(&result.id).unwrap(),
            2,
        );
        parent.add_message(result);
        assert_eq!(terminal_siblings(&parent, &active).len(), 1);
    }
}
