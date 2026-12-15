use tokio::sync::mpsc;

use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::{ToolCall, ToolResult};
use bamboo_agent_core::{AgentEvent, Session};
use bamboo_domain::{SessionCallerReference, TaskItemStatus};

pub(super) async fn track_task_progress(
    task_context: &mut Option<TaskLoopContext>,
    event_tx: &mpsc::Sender<AgentEvent>,
    session: &Session,
    tool_call: &ToolCall,
    result: &ToolResult,
    round: usize,
) {
    let Some(ctx) = task_context else {
        return;
    };

    // IMPORTANT: First auto-update status (may set active_item)
    // Then track tool execution (so first tool is recorded)
    let target_id = ctx.update_status_for_tool(&tool_call.function.name, result);
    ctx.track_tool_call(tool_call, result, round as u32);

    if let Some(event) = target_id
        .as_deref()
        .and_then(|item_id| build_progress_event(ctx, session, item_id))
    {
        let _ = event_tx.send(event).await;
    }
}

fn build_progress_event(
    ctx: &TaskLoopContext,
    session: &Session,
    item_id: &str,
) -> Option<AgentEvent> {
    let target_item = ctx.items.iter().find(|item| item.id == item_id)?;

    // Publish completion only from the committed snapshot.
    // Keep the last live progress visible until the ordinary Root commits.
    if target_item.status == TaskItemStatus::Completed
        && SessionCallerReference::from(session).is_ordinary_root()
    {
        return None;
    }

    Some(AgentEvent::TaskListItemProgress {
        session_id: session.id.clone(),
        item_id: target_item.id.clone(),
        status: target_item.status.clone(),
        tool_calls_count: target_item.tool_calls.len(),
        version: ctx.version,
        item: ctx.task_item_snapshot(&target_item.id),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::config::AgentLoopConfig;
    use crate::runtime::runner::session_finalize::finalize_session;
    use crate::runtime::task_context::TaskLoopItem;
    use bamboo_agent_core::tools::FunctionCall;
    use bamboo_domain::{
        AgentRuntimeState, Storage, TaskBlocker, TaskBlockerKind, TaskItem, TaskList,
    };
    use bamboo_storage::{LockedSessionStore, SessionStoreV2};
    use chrono::Utc;
    use std::sync::Arc;

    #[test]
    fn progress_event_carries_the_rich_item_and_monotonic_version() {
        let now = Utc::now();
        let ctx = TaskLoopContext {
            session_id: "root".to_string(),
            items: vec![TaskLoopItem {
                id: "deploy".to_string(),
                description: "Deploy release".to_string(),
                status: TaskItemStatus::Blocked,
                blockers: vec![TaskBlocker {
                    kind: TaskBlockerKind::External,
                    summary: "Release approval pending".to_string(),
                    waiting_on: Some("operator".to_string()),
                }],
                ..TaskLoopItem::default()
            }],
            active_item_id: Some("deploy".to_string()),
            current_round: 3,
            max_rounds: Some(20),
            created_at: now,
            updated_at: now,
            version: 8,
            base_plan_digest: None,
            task_list_dirty: false,
        };

        let child = Session::new_child("child", "root", "model", "Child");
        let event = build_progress_event(&ctx, &child, "deploy").expect("progress event");
        assert!(matches!(
            event,
            AgentEvent::TaskListItemProgress {
                session_id,
                version: 8,
                item: Some(item),
                ..
            } if session_id == "child"
                && item.blockers[0].waiting_on.as_deref() == Some("operator")
        ));
    }

    #[tokio::test]
    async fn ordinary_root_progress_and_completion_match_task_readback() {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(SessionStoreV2::new(directory.path().into()).await.unwrap());
        let repository = Arc::new(crate::SessionRepository::new(
            Default::default(),
            store.clone(),
            Arc::new(LockedSessionStore::new(store.clone())),
        ));
        let now = Utc::now();
        let mut session = Session::new("root", "model");
        session.set_task_list(TaskList {
            session_id: "root".into(),
            title: "Plan".into(),
            items: vec![
                TaskItem {
                    id: "prepare".into(),
                    status: TaskItemStatus::Completed,
                    ..Default::default()
                },
                TaskItem {
                    id: "read".into(),
                    description: "Read fixture".into(),
                    status: TaskItemStatus::InProgress,
                    ..Default::default()
                },
            ],
            created_at: now,
            updated_at: now,
        });
        session.set_task_list_version_meta("1");
        store.save_session(&session).await.unwrap();
        let mut session = repository.load("root").await.unwrap();
        let mut context = TaskLoopContext::from_session(&session);
        let mut call = ToolCall {
            id: "reader".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Read".into(),
                arguments: "{}".into(),
            },
        };
        let result = ToolResult::text(true, "fixture");
        let (tx, mut rx) = mpsc::channel(8);
        for round in 1..=4 {
            call.id = format!("reader-{round}");
            track_task_progress(&mut context, &tx, &session, &call, &result, round).await;
        }
        assert!(!context.as_ref().unwrap().is_all_completed());
        let readback = repository.load("root").await.unwrap();
        assert_eq!(readback.task_list_version_meta().as_deref(), Some("1"));
        let stored_status = &readback.task_list.as_ref().unwrap().items[1].status;
        assert_eq!(*stored_status, TaskItemStatus::InProgress);
        let mut latest_live_version = 0;
        for count in 1..=4 {
            let AgentEvent::TaskListItemProgress {
                session_id,
                item_id,
                status,
                tool_calls_count,
                version,
                item: Some(item),
            } = rx.try_recv().expect("live progress for each recorded tool")
            else {
                panic!("expected a Task item progress event");
            };
            assert_eq!(session_id, "root");
            assert_eq!(item_id, "read");
            assert_eq!(&status, stored_status);
            assert_eq!(&item.status, stored_status);
            assert_eq!(tool_calls_count, count);
            assert_eq!(item.evidence.len(), count);
            let source = format!("reader-{count}");
            assert_eq!(
                item.evidence.last().unwrap().tool_call_id.as_deref(),
                Some(source.as_str())
            );
            assert!(version > latest_live_version);
            latest_live_version = version;
        }
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        assert!(context
            .as_ref()
            .unwrap()
            .format_for_prompt()
            .contains("[tool_call_id: reader-4]"));
        context
            .as_mut()
            .unwrap()
            .update_item_status("read", TaskItemStatus::Completed);
        assert!(context.as_ref().unwrap().is_all_completed());
        finalize_session(
            context,
            &mut session,
            &tx,
            "root",
            &AgentLoopConfig {
                persistence: Some(repository.clone()),
                ..Default::default()
            },
            None,
            true,
            &mut AgentRuntimeState::new("root"),
        )
        .await;
        let AgentEvent::TaskListUpdated {
            task_list,
            version: Some(version),
        } = rx.try_recv().expect("snapshot after commit")
        else {
            panic!("expected a committed Task list");
        };
        assert!(version > latest_live_version);
        assert_eq!(task_list.items[1].status, TaskItemStatus::Completed);
        assert_eq!(task_list.items[1].evidence.len(), 4);
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::TaskListCompleted { version: Some(completed), total_tool_calls: 4, .. })
                if completed == version
        ));
        let reopened = store.load_session("root").await.unwrap().unwrap();
        let cached = repository.load("root").await.unwrap();
        let expected = serde_json::to_value(task_list).unwrap();
        for snapshot in [cached, reopened] {
            assert_eq!(snapshot.task_list_version_meta(), Some(version.to_string()));
            let prompt = snapshot.format_task_list_for_prompt();
            assert!(prompt.contains("[tool_call_id: reader-4]"));
            assert_eq!(serde_json::to_value(snapshot.task_list).unwrap(), expected);
        }
    }
}
