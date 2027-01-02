//! A goal is an admitted Supervisor assignment, independent of any Project.
//! Its instruction is part of the stable create request fingerprint.
use bamboo_domain::{Message, Role, Session, TaskGraph, TaskItemStatus, TaskList};
use serde_json::Value;

pub const INSTRUCTION: &str = concat!(
            "Manage this single goal in this Session. Keep the user's constraints and acceptance criteria. ",
            "Create a Task graph with one independently verifiable step per work item. Use dependsOn for prerequisites. ",
            "For parallel work use one isolated SubAgent per ready step in bounded waves, with disjoint writes. ",
            "Keep detailed evidence in its Worker. Advance independent work, then use SubAgent intent=wait for outstanding children. Avoid status polling. ",
            "On timeout or failure check the affected child and any side effects. Continue the same child for safe corrections. Never repeat an uncertain write. ",
            "Review actual evidence before marking criteriaMet. Resolve local blockers, escalate missing authority, decisions and unresolved risks. ",
            "Deliver one summary with the result, evidence and remaining risks. Preserve any required user acceptance.\n\nGoal\n"
        );

/// Stable create prefix for a graph that has already been planned.
pub const READY_INSTRUCTION: &str = concat!(
    "Host owns the saved read-only Task graph and dispatches Workers from Inbox receipts. ",
    "Do not recreate the graph, duplicate launches or poll. If Host dispatch is unavailable, report the blocker. ",
    "Check evidence against each criterion, keep required user approval and summarize the outcome and remaining risks.\n\nGoal\n"
);

/// This is a scheduling hint only. It cannot grant supervision, authorize a
/// tool or select a Project. A user pasting the template has no subscription.
pub fn active(session: &Session) -> bool {
    let Some(ledger) = session
        .runtime_metadata
        .as_ref()
        .and_then(|m| m.supervised_root_outcomes.as_ref())
    else {
        return false;
    };
    let Some(current) = ledger.facts.last() else {
        return false;
    };
    if current.result.is_some()
        || !current.questions.is_empty()
        || session.has_pending_question()
        || ledger.root_session_id != session.id
        || ledger.root_created_at != session.created_at
    {
        return false;
    }
    // A correction can have its own subscription. Require the same caller
    // and reset generation as the original assignment.
    let Some(input) = ledger.material_inputs(current).next() else {
        return false;
    };
    let Some(origin) = input.supervisor_origin.as_ref() else {
        return false;
    };
    let Some(first) = ledger.facts.first() else {
        return false;
    };
    first.conversation_reset_sha256 == current.conversation_reset_sha256
        && first.inputs.first().is_some_and(|root| {
            root.supervisor_origin.as_ref().is_some_and(|creator| {
                creator.material_notifications_requested()
                    && creator.supervisor() == origin.supervisor()
            }) && session.messages.iter().any(|m| {
                m.role == Role::User
                    && m.id == root.receipt_id.as_str()
                    && (m.content.starts_with(INSTRUCTION)
                        || m.content.starts_with(READY_INSTRUCTION))
            })
        })
}

pub fn last_dispatch(session: &Session) -> Option<Vec<String>> {
    let index = session
        .messages
        .iter()
        .rposition(|m| m.role != Role::Tool)?;
    dispatched(&session.messages[index..])
}

/// Collect one complete batch of successful launches. No inference from
/// unpaired tools, partial output, a failed Task mutation or an inspection.
pub fn dispatched(batch: &[Message]) -> Option<Vec<String>> {
    let (assistant, rows) = batch.split_first()?;
    let calls = assistant.tool_calls.as_ref()?;
    if assistant.role != Role::Assistant || rows.len() != calls.len() {
        return None;
    }
    let mut children = Vec::new();
    let mut ids = std::collections::BTreeSet::new();
    for call in calls {
        if call.id.is_empty() || !ids.insert(&call.id) {
            return None;
        }
        let row = rows
            .iter()
            .find(|m| m.role == Role::Tool && m.tool_call_id.as_deref() == Some(&call.id))?;
        let name = call.function.name.as_str();
        if row.tool_success != Some(true) || row.metadata.as_ref()?["tool_name"] != name {
            return None;
        }
        match name {
            "Task" => continue,
            "SubAgent" => {}
            _ => return None,
        }
        let args: Value = serde_json::from_str(&call.function.arguments).ok()?;
        let result: Value = serde_json::from_str(&row.content).ok()?;
        let id = result["actor_id"].as_str()?;
        if id.trim().is_empty()
            || !args["message"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
            || !(args["intent"].is_null() || args["intent"] == "chat")
        {
            return None;
        }
        match result["observed_status"].as_str()? {
            "running_in_background" if args["target"].is_null() => {}
            "queued" if args["target"] == id && result["delivery_message_id"].is_string() => {}
            _ => return None,
        }
        children.push(id.to_owned());
    }
    children.sort();
    (!children.is_empty() && !children.windows(2).any(|pair| pair[0] == pair[1]))
        .then_some(children)
}

/// Derive the next wave from the validated graph every time. A receipt is
/// never enough to satisfy a completion criterion.
pub fn progress(plan: &TaskList) -> Option<String> {
    let graph = TaskGraph::new(&plan.items);
    graph.validate().ok()?;
    let mut ready = Vec::new();
    let mut running = Vec::new();
    let mut blocked = Vec::new();
    let mut complete = 0;
    for item in &plan.items {
        let state = graph.state(&item.id)?;
        match item.status {
            TaskItemStatus::Completed if state.completed => complete += 1,
            TaskItemStatus::InProgress => running.push(&item.id),
            TaskItemStatus::Blocked => blocked.push(&item.id),
            TaskItemStatus::Pending if state.executable() => ready.push(&item.id),
            _ => {}
        }
    }
    Some(
        serde_json::json!({"total": plan.items.len(), "completed":complete,
        "ready":ready, "in_progress":running, "blocked":blocked})
        .to_string(),
    )
}

const JOIN: &str = bamboo_domain::SupervisedChildWait::JOIN;

/// A receipt is written only after successful registration. An inherited
/// targeted wait cannot become a join over different children.
pub fn mark_join(
    session: &mut Session,
    runtime: &bamboo_domain::session::runtime_state::AgentRuntimeState,
    targets: &[String],
) {
    let Some(wait) = runtime.waiting_for_children.as_ref() else {
        return;
    };
    if wait.wait_for == bamboo_domain::ChildWaitPolicy::All
        && !wait.child_session_ids.is_empty()
        && wait
            .child_session_ids
            .iter()
            .all(|id| targets.binary_search(id).is_ok())
        && wait.provisional_deliveries.is_empty()
    {
        let Some(through) = session
            .session_inbox_admission()
            .map(|c| c.last_admitted_sequence)
        else {
            return;
        };
        let Some(run_id) = session
            .runtime_metadata
            .as_ref()
            .and_then(|m| m.supervised_root_outcomes.as_ref())
            .and_then(|ledger| ledger.facts.last())
            .map(|f| &f.run_id)
        else {
            return;
        };
        if let Some(meta) = session
            .messages
            .last_mut()
            .and_then(|row| row.metadata.as_mut())
        {
            meta[JOIN] = serde_json::json!({"run_id":run_id, "admitted_through":through,"registered_at": wait.registered_at, "targets": wait.child_session_ids});
        }
    }
}

pub fn owns_join(meta: &Value, wait: &bamboo_domain::WaitingForChildrenState) -> bool {
    meta.get(JOIN).is_some_and(|v| {
        v["registered_at"] == serde_json::json!(wait.registered_at)
            && v["targets"] == serde_json::json!(wait.child_session_ids)
    })
}

/// In a status-only transaction, reopening accepted work can invalidate a
/// completed descendant, its group, and later waves. TaskGraph already
/// propagates incomplete prerequisites and held groups transitively. Do not
/// mask a newly requested illegal advance. Normal validation must reject it.
pub fn invalidate(previous: &TaskList, next: &mut TaskList, updates: &[Value]) -> Vec<String> {
    use TaskItemStatus::{Completed, InProgress, Pending};
    if previous.items.len() != next.items.len()
        || previous.items.iter().zip(&next.items).any(|(a, b)| {
            a.id != b.id || a.depends_on != b.depends_on || a.parent_id != b.parent_id
        })
        || !previous
            .items
            .iter()
            .zip(&next.items)
            .any(|(a, b)| a.status == Completed && b.status != Completed)
    {
        return vec![];
    }
    let graph = TaskGraph::new(&next.items);
    if graph.validate().is_err() {
        return vec![];
    }
    let explicit: std::collections::HashSet<_> = updates
        .iter()
        .filter_map(|x| x["id"].as_str().map(str::trim))
        .collect();
    let affected: Vec<_> = next
        .items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            let state = graph.state(&item.id)?;
            let stale = match item.status {
                Completed => !state.completed,
                InProgress => state.held_by.is_some() || !state.waiting_on.is_empty(),
                _ => false,
            };
            (stale
                && !explicit.contains(item.id.as_str())
                && previous.items[index].status == item.status)
                .then_some(index)
        })
        .collect();
    affected.into_iter().map(|i| {
        let item = &mut next.items[i];
        item.transition_to(Pending, Some("Upstream task reopened. Prior evidence is historical. Recheck before accepting."), None);
        item.id.clone()
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{FunctionCall, TaskItem, ToolCall};
    use serde_json::json;

    fn plan() -> TaskList {
        let now = chrono::Utc::now();
        let items = [
            ("count", None),
            ("zone", Some("count")),
            ("pallets", Some("zone")),
            ("bill", Some("pallets")),
            ("elsewhere", None),
        ]
        .into_iter()
        .map(|(id, upstream)| TaskItem {
            id: id.into(),
            status: TaskItemStatus::Completed,
            depends_on: upstream.into_iter().map(String::from).collect(),
            ..Default::default()
        })
        .collect();
        TaskList {
            session_id: "root".into(),
            title: "inventory".into(),
            items,
            created_at: now,
            updated_at: now,
        }
    }

    #[test]
    fn rework_invalidates_the_chain_but_leaves_other_sites_ready_for_delivery() {
        let before = plan();
        let mut after = before.clone();
        after.items[0].status = TaskItemStatus::InProgress;
        assert_eq!(
            invalidate(&before, &mut after, &[json!({"id":"count"})]),
            ["zone", "pallets", "bill"]
        );
        assert_eq!(after.items[4].status, TaskItemStatus::Completed);
        assert!(after.items[1..4]
            .iter()
            .all(|item| item.transitions.len() == 1));
        let summary = |p: &TaskList| serde_json::from_str::<Value>(&progress(p).unwrap()).unwrap();
        assert_eq!(summary(&after)["ready"], json!([]));
        after.items[0].status = TaskItemStatus::Completed;
        assert_eq!(summary(&after)["ready"], json!(["zone"]));
        assert_eq!(summary(&after)["completed"], 2);
        assert!(invalidate(&before, &mut after, &[]).is_empty());
    }

    #[test]
    fn conflicting_acceptance_is_left_for_the_graph_validator() {
        let before = plan();
        let mut after = before.clone();
        after.items[0].status = TaskItemStatus::Pending;
        invalidate(&before, &mut after, &[json!({"id":"bill"})]);
        assert_eq!(after.items[3].status, TaskItemStatus::Completed);
        assert!(
            !TaskGraph::new(&after.items)
                .state("bill")
                .unwrap()
                .completed
        );
        after.items[0].depends_on.push("zone".into());
        assert!(progress(&after).is_none());
    }

    #[test]
    fn join_requires_matched_complete_tool_receipts_and_a_subscription() {
        let mut session = Session::new("plain", "fixture");
        session.add_message(Message::user(INSTRUCTION));
        assert!(!active(&session));
        let tool = |id: &str, name: &str, args: Value| ToolCall {
            id: id.into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: args.to_string(),
            },
        };
        let result = |id: &str, name: &str, data: Value| {
            let mut m = Message::tool_result(id, data.to_string());
            m.metadata = Some(json!({"tool_name":name}));
            m
        };
        let mut batch = vec![
            Message::assistant(
                "",
                Some(vec![
                    tool("advance", "Task", json!({"updates":[]})),
                    tool("a", "SubAgent", json!({"message":"count"})),
                    tool(
                        "b",
                        "SubAgent",
                        json!({"intent":"chat","message":"correct","target":"worker-b"}),
                    ),
                ]),
            ),
            result("advance", "Task", json!({})),
            result(
                "b",
                "SubAgent",
                json!({"observed_status":"queued","actor_id":"worker-b","delivery_message_id":"again"}),
            ),
            result(
                "a",
                "SubAgent",
                json!({"observed_status":"running_in_background","actor_id":"worker-a"}),
            ),
        ];
        assert_eq!(dispatched(&batch).unwrap(), ["worker-a", "worker-b"]);
        assert!(dispatched(&batch[..3]).is_none());
        batch[1].tool_success = Some(false);
        assert!(dispatched(&batch).is_none());
        batch[1].tool_success = Some(true);
        batch[2].content =
            json!({"observed_status":"queued","actor_id":"other","delivery_message_id":"again"})
                .to_string();
        assert!(dispatched(&batch).is_none());
    }
}
