use chrono::{DateTime, Utc};
use serde::Serialize;

use bamboo_domain::{TaskItem, TaskItemStatus, TaskList};

/// Task list response for frontend
#[derive(Serialize)]
pub struct TaskListResponse {
    pub session_id: String,
    pub title: Option<String>,
    pub items: Vec<TaskItem>,
    pub progress: TaskProgress,
    pub version: u64,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// Progress information
#[derive(Serialize)]
pub struct TaskProgress {
    pub completed: usize,
    pub total: usize,
    pub percentage: u8,
}

pub(super) fn to_task_list_response(
    session_id: String,
    task_list: Option<TaskList>,
    version: u64,
) -> TaskListResponse {
    let (title, items, created_at, updated_at) = match task_list {
        Some(list) => (
            Some(list.title),
            list.items,
            Some(list.created_at),
            Some(list.updated_at),
        ),
        None => (None, Vec::new(), None, None),
    };
    let completed = items
        .iter()
        .filter(|item| matches!(item.status, TaskItemStatus::Completed))
        .count();
    let total = items.len();

    TaskListResponse {
        session_id,
        title,
        items,
        progress: TaskProgress {
            completed,
            total,
            percentage: completion_percentage(completed, total),
        },
        version,
        created_at,
        updated_at,
    }
}

pub(super) fn completion_percentage(completed: usize, total: usize) -> u8 {
    if total == 0 {
        return 0;
    }
    ((completed as f32 / total as f32) * 100.0) as u8
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{TaskBlocker, TaskBlockerKind, TaskItemStatus};

    #[test]
    fn test_task_item_response_serialization() {
        let item = TaskItem {
            id: "task-1".to_string(),
            description: "Test task".to_string(),
            status: TaskItemStatus::Pending,
            ..TaskItem::default()
        };

        let json = serde_json::to_string(&item).unwrap();
        assert!(json.contains("\"id\":\"task-1\""));
        assert!(json.contains("\"Test task\""));
    }

    #[test]
    fn test_task_item_response_with_dependencies() {
        let item = TaskItem {
            id: "task-2".to_string(),
            description: "Dependent task".to_string(),
            status: TaskItemStatus::Pending,
            depends_on: vec!["task-1".to_string()],
            ..TaskItem::default()
        };

        let json = serde_json::to_string(&item).unwrap();
        assert!(json.contains("\"depends_on\":[\"task-1\"]"));
    }

    #[test]
    fn test_task_item_response_with_notes() {
        let item = TaskItem {
            id: "task-3".to_string(),
            description: "Task with notes".to_string(),
            status: TaskItemStatus::InProgress,
            notes: "This is a note".to_string(),
            blockers: vec![TaskBlocker {
                kind: TaskBlockerKind::External,
                summary: "Waiting for CI".to_string(),
                waiting_on: Some("build #42".to_string()),
            }],
            ..TaskItem::default()
        };

        let json = serde_json::to_string(&item).unwrap();
        assert!(json.contains("\"This is a note\""));
        assert!(json.contains("\"waiting_on\":\"build #42\""));
    }

    #[test]
    fn test_task_item_response_skips_empty_fields() {
        let item = TaskItem {
            id: "task-4".to_string(),
            description: "Clean task".to_string(),
            status: TaskItemStatus::Completed,
            ..TaskItem::default()
        };

        let json = serde_json::to_string(&item).unwrap();
        assert!(json.contains("\"status\":\"completed\""));
    }

    #[test]
    fn test_task_list_response_serialization() {
        let item = TaskItem {
            id: "item-1".to_string(),
            description: "Task 1".to_string(),
            status: TaskItemStatus::Completed,
            ..TaskItem::default()
        };

        let list = TaskList {
            session_id: "stored".into(),
            title: "My Task List".into(),
            items: vec![item],
            created_at: "2026-01-01T00:00:00Z".parse().unwrap(),
            updated_at: "2026-01-02T00:00:00Z".parse().unwrap(),
        };

        let response = to_task_list_response("session-1".into(), Some(list), 3);
        let json = serde_json::to_value(response).unwrap();
        assert_eq!(json["session_id"], "session-1");
        assert_eq!(json["title"], "My Task List");
        assert_eq!(json["items"][0]["id"], "item-1");
        assert_eq!(json["progress"]["percentage"], 100);
        assert_eq!(json["version"], 3);
        assert_eq!(json["created_at"], "2026-01-01T00:00:00Z");
        assert_eq!(json["updated_at"], "2026-01-02T00:00:00Z");
    }

    #[test]
    fn absent_list_keeps_the_session_and_version() {
        let response = to_task_list_response("session-1".into(), None, 4);
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            serde_json::json!({
                "session_id": "session-1", "version": 4, "items": [],
                "title": null, "created_at": null, "updated_at": null,
                "progress": { "completed": 0, "total": 0, "percentage": 0 }
            })
        );
    }

    #[test]
    fn test_completion_percentage_zero_total() {
        let percentage = completion_percentage(0, 0);
        assert_eq!(percentage, 0);
    }

    #[test]
    fn test_completion_percentage_half() {
        let percentage = completion_percentage(1, 2);
        assert_eq!(percentage, 50);
    }

    #[test]
    fn test_completion_percentage_full() {
        let percentage = completion_percentage(5, 5);
        assert_eq!(percentage, 100);
    }

    #[test]
    fn test_completion_percentage_rounding() {
        let percentage = completion_percentage(1, 3);
        assert_eq!(percentage, 33);
    }
}
