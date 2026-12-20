//! An approval can revise one existing step or admit one retry. Never
//! deserialize arbitrary Task arguments, prompts, or tool calls from a card.
use bamboo_domain::{Session, TaskGraph, TaskItemStatus, TaskList, TaskPhase, TaskPriority};
use bamboo_tools::TaskTool;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum Intent {
    Replan {
        session_birth: DateTime<Utc>,
        replan: Revision,
    },
    Retry {
        session_birth: DateTime<Utc>,
        retry: Retry,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Revision {
    expected_version: u64,
    reason: String,
    changes: [Patch; 1],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Patch {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    approach: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    priority: Option<TaskPriority>,
    #[serde(skip_serializing_if = "Option::is_none")]
    phase: Option<TaskPhase>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Retry {
    id: String,
    expected_version: u64,
}

pub(super) struct Checked {
    pub operation: &'static str,
    pub task_id: String,
    pub version: u64,
    pub summary: String,
    pub snapshot: bamboo_domain::TaskRequestGuard,
    pub edit: Option<TaskList>,
}

impl Intent {
    pub(super) fn check(&self, session: &Session) -> Option<Checked> {
        let (operation, birth, id, version) = match self {
            Self::Replan {
                session_birth,
                replan,
            } => (
                "replan",
                session_birth,
                &replan.changes[0].id,
                replan.expected_version,
            ),
            Self::Retry {
                session_birth,
                retry,
            } => ("retry", session_birth, &retry.id, retry.expected_version),
        };
        let plan = session.task_list.as_ref()?;
        if *birth != session.created_at
            || plan.session_id != session.id
            || session.task_list_version_meta()?.parse::<u64>().ok()? != version
            || version.checked_add(1).is_none()
            || id.is_empty()
            || id.len() > 64
            || !id
                .chars()
                .all(|c| c.is_alphanumeric() || "_.:-".contains(c))
        {
            return None;
        }
        let item = plan.items.iter().find(|i| &i.id == id)?;
        if item.description.trim().is_empty()
            || !matches!(
                item.status,
                TaskItemStatus::Pending | TaskItemStatus::Blocked
            )
        {
            return None;
        }
        let graph = TaskGraph::new(&plan.items);
        graph.validate().ok()?;
        let (details, edit) = match self {
            Self::Replan { replan, .. } => {
                let patch = &replan.changes[0];
                if patch
                    .approach
                    .as_ref()
                    .is_some_and(|a| a.trim().is_empty() || a.len() > 512 || a.trim() != a)
                {
                    return None;
                }
                let args = json!({"replan": replan});
                let (next, _) =
                    TaskTool::task_list_with_feedback(&args, &session.id, Some(plan), None).ok()?;
                let changed = next.items.iter().find(|i| &i.id == id)?;
                if changed.active_form == item.active_form
                    && changed.phase == item.phase
                    && changed.priority == item.priority
                {
                    return None;
                }
                let mut lines = vec![format!("Task.replan · {}", item.description)];
                if changed.active_form != item.active_form {
                    lines.push(format!(
                        "Approach · {} → {}",
                        json!(item.active_form.as_deref().unwrap_or("–")),
                        json!(changed.active_form)
                    ));
                }
                if changed.priority != item.priority {
                    lines.push(format!(
                        "Priority · {} → {}",
                        bamboo_domain::task_priority_label(&item.priority),
                        bamboo_domain::task_priority_label(&changed.priority)
                    ));
                }
                if changed.phase != item.phase {
                    lines.push(format!(
                        "Phase · {} → {}",
                        bamboo_domain::task_phase_label(&item.phase),
                        bamboo_domain::task_phase_label(&changed.phase)
                    ));
                }
                lines.push(format!("Reason · {}", json!(replan.reason)));
                (lines.join("\n"), Some(next))
            }
            Self::Retry { .. } => {
                let node = graph.state(id)?;
                if item.status != TaskItemStatus::Blocked
                    || node.group
                    || node.held_by.is_some()
                    || !node.waiting_on.is_empty()
                {
                    return None;
                }
                (
                    format!(
                        "Task.retry · {}\nPriority · {} · Phase · {}\n{}",
                        item.description,
                        bamboo_domain::task_priority_label(&item.priority),
                        bamboo_domain::task_phase_label(&item.phase),
                        item.active_form.as_deref().unwrap_or_default()
                    ),
                    None,
                )
            }
        };
        let snapshot = bamboo_domain::TaskRequestGuard::capture(session)?;
        Some(Checked {
            operation,
            task_id: id.clone(),
            version,
            summary: format!("{id} · v{version}\n{details}"),
            snapshot,
            edit,
        })
    }
}
