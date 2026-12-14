//! Bounded structural views of the current plan. Free-form text, notes,
//! command output, tool arguments and credentials stay out of these views.
use bamboo_domain::{Session, TaskGraph, TaskList};
use serde_json::{json, Value};
use std::collections::HashMap;

const LIMIT: usize = 32;
fn safe(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= 64 && !id.chars().any(char::is_control)
}
fn visible(item: &bamboo_domain::TaskItem) -> bool {
    safe(&item.id)
        && item.parent_id.as_deref().is_none_or(safe)
        && item.depends_on.len() <= 64
        && item.depends_on.iter().all(|id| safe(id))
}

pub(crate) fn projection(
    session: &Session,
    list: &TaskList,
    graph: &TaskGraph<'_>,
) -> Option<Value> {
    if list.items.is_empty() {
        return None;
    }
    let steps:Vec<_>=list.items.iter().take(LIMIT).filter(|i|visible(i)).filter_map(|item| {
        let state=graph.state(&item.id)?;
        Some(json!({"id":item.id,"parent":item.parent_id,"depends_on":item.depends_on,
            "group":state.group,"status":item.status,"ready":state.ready,"completed":state.completed,
            "held_by":state.held_by.filter(|id|safe(id)),"criteria":item.completion_criteria.len(),
            "evidence":item.evidence.len(),"phase":item.phase,"priority":item.priority}))
    }).collect();
    Some(
        json!({"revision":session.task_list_version_meta().unwrap_or_else(||"0".into()),
        "created_at":list.created_at,"total":list.items.len(),"valid":graph.validate().is_ok(),"steps":steps}),
    )
}

/// Explicit review request only. Replace every identifier, omit examples
/// and results, and never emit an incomplete outline or executable workflow.
pub fn review_outline(session: &Session) -> Option<Value> {
    let list = session
        .task_list
        .as_ref()
        .filter(|l| l.session_id == session.id)?;
    if !(1..=LIMIT).contains(&list.items.len()) || !list.items.iter().all(visible) {
        return None;
    }
    TaskGraph::new(&list.items).validate().ok()?;
    let index: HashMap<_, _> = list
        .items
        .iter()
        .enumerate()
        .map(|(i, t)| (t.id.as_str(), i + 1))
        .collect();
    let number = |id: &str| index[id];
    let steps: Vec<_> = list
        .items
        .iter()
        .map(|t| {
            json!({
                "step":number(&t.id),"parent":t.parent_id.as_deref().map(number),
                "after":t.depends_on.iter().map(|id|number(id)).collect::<Vec<_>>(),
                "phase":t.phase,"criteria_to_define":t.completion_criteria.len()
            })
        })
        .collect();
    Some(json!({"review_only":true,"steps":steps}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{conditions::task, status::snapshot};
    use bamboo_domain::{ConditionKind, Observation, TaskEvidence, TaskItem, TaskItemStatus};
    use chrono::Utc;

    #[test]
    fn scheduling_waits_inspection_and_reuse_share_one_plan() {
        let now = Utc::now();
        let mut owner = Session::new("private-session", "model");
        let items = vec![
            TaskItem {
                id: "input".into(),
                ..Default::default()
            },
            TaskItem {
                id: "batch".into(),
                depends_on: vec!["input".into()],
                ..Default::default()
            },
            TaskItem {
                id: "private-id".into(),
                description: "private work".into(),
                notes: "private notes".into(),
                parent_id: Some("batch".into()),
                completion_criteria: vec!["private criterion".into()],
                evidence: vec![TaskEvidence {
                    summary: "private output".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ];
        owner.set_task_list(TaskList {
            session_id: owner.id.clone(),
            title: "private".into(),
            created_at: now,
            updated_at: now,
            items,
        });
        owner.set_task_list_version_meta("19");
        let view = snapshot(&owner, now);
        assert_eq!(view["process_v1"]["revision"], "19");
        assert_eq!(view["process_v1"]["steps"][2]["held_by"], "batch");
        assert_eq!(view["ready"], json!(["input"]));
        assert_eq!(view["blocked"][1]["waiting_on"], json!(["input"]));
        assert!(!view.to_string().contains("private notes"));
        assert_eq!(
            task(&owner, ConditionKind::TaskReady, "private-id"),
            Observation::Pending
        );
        owner.task_list.as_mut().unwrap().items[0].status = TaskItemStatus::Completed;
        assert_eq!(
            task(&owner, ConditionKind::TaskReady, "private-id"),
            Observation::Satisfied
        );
        assert_eq!(snapshot(&owner, now)["ready"], json!(["private-id"]));
        let outline = review_outline(&owner).unwrap();
        assert!(!outline.to_string().contains("private"));
        assert_eq!(outline["steps"][1]["after"], json!([1]));
        assert_eq!(outline["steps"][2]["parent"], 2);
        assert_eq!(outline["steps"][2]["criteria_to_define"], 1);
        let list = owner.task_list.as_mut().unwrap();
        list.items[0].parent_id = Some("batch".into());
        assert!(review_outline(&owner).is_none());
        owner.task_list.as_mut().unwrap().session_id = "peer".into();
        assert!(review_outline(&owner).is_none());
        assert!(snapshot(&owner, now).get("process_v1").is_none());
    }
}
