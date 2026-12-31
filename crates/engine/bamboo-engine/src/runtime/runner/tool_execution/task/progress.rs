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

    use bamboo_domain::{
        AgentRuntimeState, Storage, TaskBlocker, TaskBlockerKind, TaskItem, TaskList,
    };
    use bamboo_storage::{LockedSessionStore, SessionStoreV2};
    use chrono::Utc;
    use std::sync::Arc;

    async fn write_task(
        session: &mut Session,
        context: &mut Option<TaskLoopContext>,
        tx: &mpsc::Sender<AgentEvent>,
        config: &AgentLoopConfig,
        args: serde_json::Value,
    ) -> ToolResult {
        use bamboo_agent_core::{Tool, ToolCtx, ToolOutcome};

        let call = ToolCall::function("plan", "Task", args.to_string());
        let ToolOutcome::Completed(result) = bamboo_tools::TaskTool::new()
            .invoke(args, ToolCtx::none("plan"))
            .await
            .unwrap()
        else {
            panic!("expected Task validation")
        };
        let id = session.id.clone();
        super::super::maybe_handle_taskwrite(&call, &result, session, &id, tx, config, context)
            .await
            .unwrap_or(result)
    }

    #[tokio::test]
    async fn failed_task_replacement_cannot_complete_during_finalization() {
        struct RejectPlan;
        #[async_trait::async_trait]
        impl bamboo_domain::RuntimeSessionPersistence for RejectPlan {
            async fn save_runtime_session(&self, _: &mut Session) -> std::io::Result<()> {
                Ok(())
            }

            async fn save_task_plan(&self, _: &mut Session) -> std::io::Result<()> {
                Err(std::io::Error::other("Task write failed"))
            }
        }

        let root = "failed-task-replacement";
        let config = AgentLoopConfig {
            persistence: Some(Arc::new(RejectPlan)),
            ..Default::default()
        };
        for existing in [false, true] {
            let mut session = Session::new(root, "model");
            if existing {
                session.set_task_list(TaskList::at(
                    root.into(),
                    "Original".into(),
                    vec![TaskItem::new(
                        "red".into(),
                        "Check red".into(),
                        TaskItemStatus::InProgress,
                    )],
                    Utc::now(),
                ));
                session.set_task_list_version_meta("8");
            }
            let before = serde_json::to_value(&session.task_list).unwrap();
            let version = session.task_list_version_meta();
            let mut context = TaskLoopContext::from_session(&session);
            let (tx, mut rx) = mpsc::channel(8);
            let result = write_task(
                &mut session,
                &mut context,
                &tx,
                &config,
                serde_json::json!({"tasks":[
                    {"id":"red","content":"Check red","status":"completed"}
                ]}),
            )
            .await;
            finalize_session(
                context,
                None,
                &mut session,
                &tx,
                root,
                &config,
                None,
                false,
                &mut AgentRuntimeState::new(root),
            )
            .await;
            assert!(matches!(rx.try_recv(), Ok(AgentEvent::Complete { .. })));
            assert!(rx.try_recv().is_err());
            assert!(!result.success);
            assert!(result.result.contains("could not be saved"));
            assert_eq!(serde_json::to_value(&session.task_list).unwrap(), before);
            assert_eq!(session.task_list_version_meta(), version);
        }
    }

    #[tokio::test]
    async fn reopened_task_completes_once_after_the_direct_write_commits() {
        let directory = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::shared_for_test(directory.path()).await;
        let root = "reopened-task";
        let mut session = Session::new(root, "model");
        session.set_task_list(TaskList::at(
            root.into(),
            "Check".into(),
            vec![TaskItem::new(
                "red".into(),
                "Check red".into(),
                TaskItemStatus::Completed,
            )],
            Utc::now(),
        ));
        session.set_task_list_version_meta("8");
        store.save_session(&session).await.unwrap();
        let config = AgentLoopConfig {
            persistence: Some(Arc::new(LockedSessionStore::new(store))),
            ..Default::default()
        };
        let mut context = TaskLoopContext::from_session(&session);
        let (tx, mut rx) = mpsc::channel(16);
        for update in [
            serde_json::json!({"id":"red","status":"in_progress"}),
            serde_json::json!({"id":"red","status":"completed","evidence":"Rechecked"}),
        ] {
            let result = write_task(
                &mut session,
                &mut context,
                &tx,
                &config,
                serde_json::json!({"updates":[update]}),
            )
            .await;
            assert!(result.success, "{}", result.result);
        }
        let saved = SessionStoreV2::for_test(directory.path())
            .await
            .expect_session(root)
            .await;
        assert_eq!(saved.task_list_version_meta().as_deref(), Some("10"));
        assert_eq!(
            saved.task_list.unwrap().items[0].status,
            TaskItemStatus::Completed
        );
        finalize_session(
            context,
            Some(8),
            &mut session,
            &tx,
            root,
            &config,
            None,
            false,
            &mut AgentRuntimeState::new(root),
        )
        .await;
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::TaskListUpdated {
                version: Some(9),
                ..
            })
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::TaskListUpdated {
                version: Some(10),
                ..
            })
        ));
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::TaskListCompleted {
                version: Some(10),
                ..
            })
        ));
        assert!(matches!(rx.try_recv(), Ok(AgentEvent::Complete { .. })));
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn resumed_task_tracks_success_after_reloading_repeated_read_failures() {
        use bamboo_domain::TaskGraph;
        use serde_json::json;

        let directory = tempfile::tempdir().unwrap();
        let store = SessionStoreV2::shared_for_test(directory.path()).await;
        let repository = Arc::new(crate::SessionRepository::new(
            Default::default(),
            store.clone(),
            Arc::new(LockedSessionStore::new(store.clone())),
        ));
        let id = "resume-root";
        store
            .save_session(&Session::new(id, "model"))
            .await
            .unwrap();
        let mut session = repository.load(id).await.unwrap();
        let config = AgentLoopConfig {
            persistence: Some(repository),
            ..Default::default()
        };
        let (tx, mut rx) = mpsc::channel(16);
        let mut context = None;
        let create = json!({"tasks":[{"id":"red","content":"Check red","status":"in_progress"}]});
        assert!(
            write_task(&mut session, &mut context, &tx, &config, create)
                .await
                .success
        );
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::TaskListUpdated { .. })
        ));
        for round in 1..=3 {
            let call = ToolCall::function(format!("missing-{round}"), "Read", "{}");
            track_task_progress(
                &mut context,
                &tx,
                &session,
                &call,
                &ToolResult::text(false, "sample missing"),
                round,
            )
            .await;
            assert!(matches!(
                rx.try_recv(),
                Ok(AgentEvent::TaskListItemProgress { .. })
            ));
        }
        finalize_session(
            context,
            None,
            &mut session,
            &tx,
            id,
            &config,
            None,
            true,
            &mut AgentRuntimeState::new(id),
        )
        .await;
        assert!(matches!(
            rx.try_recv(),
            Ok(AgentEvent::TaskListUpdated { .. })
        ));
        let cold = SessionStoreV2::for_test(directory.path()).await;
        let mut session = cold.load_session(id).await.unwrap().unwrap();
        let blocked = session.task_list.as_ref().unwrap().items[0].clone();
        assert_eq!(blocked.status, TaskItemStatus::Blocked);
        assert_eq!(blocked.blockers.len(), 1);
        assert_eq!(blocked.blockers[0].kind, TaskBlockerKind::ToolFailure);
        assert_eq!(blocked.evidence.len(), 3);

        let mut context = TaskLoopContext::from_session(&session);
        let resume = json!({"updates":[{"id":"red","status":"in_progress"}]});
        let result = write_task(&mut session, &mut context, &tx, &config, resume).await;
        assert!(result.success, "{}", result.result);
        let AgentEvent::TaskListUpdated { task_list, .. } = rx.try_recv().unwrap() else {
            panic!("expected resumed snapshot")
        };
        let saved = SessionStoreV2::for_test(directory.path())
            .await
            .expect_session(id)
            .await;
        assert_eq!(json!(saved.task_list), json!(task_list));
        assert_eq!(task_list.items[0].status, TaskItemStatus::InProgress);
        assert!(
            task_list.items[0].blockers.is_empty(),
            "{:?}",
            task_list.items[0].blockers
        );
        assert!(TaskGraph::new(&task_list.items)
            .state("red")
            .unwrap()
            .executable());
        assert_eq!(
            context.as_ref().unwrap().active_item_id.as_deref(),
            Some("red")
        );

        let read = ToolCall::function("found-red", "Read", "{}");
        track_task_progress(
            &mut context,
            &tx,
            &session,
            &read,
            &ToolResult::text(true, "red sample"),
            4,
        )
        .await;
        let AgentEvent::TaskListItemProgress {
            item_id,
            item: Some(item),
            ..
        } = rx.try_recv().unwrap()
        else {
            panic!("missing progress on resumed item")
        };
        assert_eq!(item_id, "red");
        let receipt = item.evidence.last().unwrap();
        assert_eq!(receipt.tool_call_id.as_deref(), Some("found-red"));
        assert_eq!(receipt.success, Some(true));

        let finish =
            json!({"updates":[{"id":"red","status":"completed","evidence":"Red checked"}]});
        let result = write_task(&mut session, &mut context, &tx, &config, finish).await;
        assert!(result.success, "{}", result.result);
        let saved = SessionStoreV2::for_test(directory.path())
            .await
            .expect_session(id)
            .await;
        let done = &saved.task_list.as_ref().unwrap().items[0];
        assert_eq!(done.status, TaskItemStatus::Completed);
        assert!(done.blockers.is_empty());
        assert!(done.evidence.starts_with(&blocked.evidence));
        assert!(done.transitions.starts_with(&blocked.transitions));
        assert_eq!(done.transitions.len(), blocked.transitions.len() + 2);
        for prompt in [
            saved.format_task_list_for_prompt(),
            context.unwrap().format_for_prompt(),
        ] {
            assert!(
                prompt.contains("Red checked") && prompt.contains("[tool_call_id: found-red]"),
                "{prompt}"
            );
            assert!(!prompt.contains("Blocked by:"));
        }
    }

    #[tokio::test]
    async fn resumed_task_still_requires_its_unfinished_prerequisite() {
        let mut session = Session::new("root", "model");
        let mut step = TaskItem::new("red".into(), "Check red".into(), TaskItemStatus::Blocked);
        step.depends_on.push("prepare".into());
        step.add_blocker(TaskBlocker {
            kind: TaskBlockerKind::ToolFailure,
            summary: "sample missing".into(),
            ..Default::default()
        });
        let prepare = TaskItem::new("prepare".into(), "Prepare".into(), TaskItemStatus::Pending);
        session.set_task_list(TaskList::at(
            "root".into(),
            "Plan".into(),
            vec![prepare, step],
            Utc::now(),
        ));
        let mut context = TaskLoopContext::from_session(&session);
        let (tx, mut rx) = mpsc::channel(4);
        let resume = serde_json::json!({"updates":[{"id":"red","status":"in_progress"}]});
        let before = serde_json::to_value(&session.task_list).unwrap();
        let result = write_task(
            &mut session,
            &mut context,
            &tx,
            &AgentLoopConfig::default(),
            resume,
        )
        .await;
        assert!(
            !result.success && result.result.contains("prerequisites"),
            "{}",
            result.result
        );
        assert_eq!(serde_json::to_value(&session.task_list).unwrap(), before);
        assert!(context.unwrap().active_item_id.is_none());
        assert!(rx.try_recv().is_err());
    }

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
        let store = SessionStoreV2::shared_for_test(directory.path()).await;
        let repository = Arc::new(crate::SessionRepository::new(
            Default::default(),
            store.clone(),
            Arc::new(LockedSessionStore::new(store.clone())),
        ));
        let now = Utc::now();
        let mut session = Session::new("root", "model");
        session.set_task_list(TaskList::at(
            "root".into(),
            "Plan".into(),
            vec![
                TaskItem {
                    id: "prepare".into(),
                    status: TaskItemStatus::Completed,
                    ..Default::default()
                },
                TaskItem::new(
                    "read".into(),
                    "Read fixture".into(),
                    TaskItemStatus::InProgress,
                ),
            ],
            now,
        ));
        session.set_task_list_version_meta("1");
        store.save_session(&session).await.unwrap();
        let mut session = repository.load("root").await.unwrap();
        let mut context = TaskLoopContext::from_session(&session);
        let mut call = ToolCall::function("reader", "Read", "{}");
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
            None,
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
        let reopened = store.expect_session("root").await;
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
