//! Advisory scheduling for the Parent's own Task list. Only a Task update can
//! satisfy a dependency. A Child finishing never advances a Task by itself.
use bamboo_domain::{TaskBlockerKind, TaskItem, TaskItemStatus, TaskPriority};
use std::collections::HashSet;

/// Bound the observation independently of parallelism and the number of Tasks.
const PREVIEW: usize = 4;

#[derive(Debug, PartialEq, Eq)]
pub struct ParentWork {
    pub ready_task_ids: Vec<String>,
    pub blocked_task_ids: Vec<String>,
    pub ready_count: usize,
    pub blocked_count: usize,
}

/// Preserve list order within a priority. Avoid suggesting both a grouping
/// task and its descendants, or presenting an active assignment as free work.
pub fn select_parent_work(items: &[TaskItem]) -> Option<ParentWork> {
    let mut seen = HashSet::new();
    let mut parents = HashSet::new();
    let mut completed = HashSet::new();
    for item in items {
        if item.id.trim().is_empty() || !seen.insert(item.id.as_str()) {
            return None;
        }
        if let Some(parent) = item.parent_id.as_deref() {
            parents.insert(parent);
        }
        if item.status == TaskItemStatus::Completed {
            completed.insert(item.id.clone());
        }
    }

    let mut ready = Vec::new();
    let mut blocked = Vec::new();
    for item in items {
        if parents.contains(item.id.as_str())
            || item.id.len() > 64
            || item.id.chars().any(char::is_control)
        {
            continue;
        }
        match item.status {
            TaskItemStatus::InProgress | TaskItemStatus::Completed => continue,
            TaskItemStatus::Pending
                if item.dependencies_ready(&completed)
                    // Dependency history survives a reset to pending. A
                    // multi-dependency blocker has no single waiting_on ID.
                    && item.blockers.iter().all(|blocker| {
                        blocker.kind == TaskBlockerKind::Dependency
                            && blocker.waiting_on.as_ref().map_or(!item.depends_on.is_empty(), |id| completed.contains(id))
                    }) =>
            {
                ready.push(item);
            }
            TaskItemStatus::Blocked | TaskItemStatus::Pending => blocked.push(item),
        }
    }
    if ready.is_empty() {
        return None;
    }
    ready.sort_by_key(|item| match item.priority {
        TaskPriority::Critical => 0,
        TaskPriority::High => 1,
        TaskPriority::Medium => 2,
        TaskPriority::Low => 3,
    });
    let preview = |tasks: &[&TaskItem]| {
        tasks
            .iter()
            .take(PREVIEW)
            .map(|item| item.id.clone())
            .collect()
    };
    Some(ParentWork {
        ready_count: ready.len(),
        blocked_count: blocked.len(),
        ready_task_ids: preview(&ready),
        blocked_task_ids: preview(&blocked),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::TaskBlocker;

    fn task(id: &str) -> TaskItem {
        TaskItem {
            id: id.into(),
            ..TaskItem::default()
        }
    }

    #[test]
    fn only_ready_pending_leaves_are_offered() {
        let mut tasks = [
            "group", "done", "running", "waiting", "blocked", "missing", "external", "next",
        ]
        .map(task);
        tasks[1].status = TaskItemStatus::Completed;
        tasks[2].status = TaskItemStatus::InProgress;
        tasks[3].depends_on.push("running".into());
        tasks[4].status = TaskItemStatus::Blocked;
        tasks[5].depends_on.push("unknown".into());
        tasks[6].blockers.push(TaskBlocker::default());
        tasks[7].parent_id = Some("group".into());
        tasks[7].depends_on.push("done".into());
        let work = select_parent_work(&tasks).unwrap();
        assert_eq!(work.ready_task_ids, ["next"]);
        assert_eq!(
            work.blocked_task_ids,
            ["waiting", "blocked", "missing", "external"]
        );
        tasks[7].status = TaskItemStatus::InProgress;
        assert_eq!(select_parent_work(&tasks), None);
    }

    #[test]
    fn pending_work_can_resume_after_recorded_dependencies_finish() {
        let mut tasks = ["input", "next"].map(task);
        tasks[1].depends_on.push("input".into());
        for waiting_on in [Some("input".into()), None] {
            tasks[1].blockers.push(TaskBlocker {
                kind: TaskBlockerKind::Dependency,
                summary: "Inputs required".into(),
                waiting_on,
            });
        }
        tasks[0].status = TaskItemStatus::InProgress;
        assert_eq!(select_parent_work(&tasks), None);
        tasks[0].status = TaskItemStatus::Completed;
        tasks[1].status = TaskItemStatus::Blocked;
        assert_eq!(select_parent_work(&tasks), None);
        tasks[1].transition_to(TaskItemStatus::Pending, None, None);
        assert_eq!(select_parent_work(&tasks).unwrap().ready_task_ids, ["next"]);
        tasks[1].blockers[0].waiting_on = Some("missing".into());
        assert_eq!(select_parent_work(&tasks), None);
        tasks[1].blockers[0].kind = TaskBlockerKind::UserInput;
        tasks[1].blockers[0].waiting_on = Some("input".into());
        assert_eq!(select_parent_work(&tasks), None);
    }

    #[test]
    fn priorities_are_stable_and_previews_bounded() {
        let mut tasks = ["a", "b", "c", "d", "e", "f"].map(task);
        tasks[0].priority = TaskPriority::Low;
        tasks[2].priority = TaskPriority::High;
        tasks[5].priority = TaskPriority::Critical;
        let work = select_parent_work(&tasks).unwrap();
        assert_eq!(work.ready_task_ids, ["f", "c", "b", "d"]);
        assert_eq!(work.ready_count, 6);
        assert_eq!(work.blocked_count, 0);
    }

    #[test]
    fn ambiguous_or_cyclic_tasks_do_not_keep_a_parent_awake() {
        assert_eq!(select_parent_work(&[task("x"), task("x")]), None);
        assert_eq!(select_parent_work(&[task(&"x".repeat(65))]), None);
        let mut tasks = ["a", "b"].map(task);
        tasks[0].depends_on.push("b".into());
        tasks[1].depends_on.push("a".into());
        assert_eq!(select_parent_work(&tasks), None);
    }
}
