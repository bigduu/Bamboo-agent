use super::*;

fn snapshot(status: TaskItemStatus, version: u64) -> TaskListResponse {
    TaskListResponse {
        session_id: "root".to_string(),
        title: Some("Tasks".to_string()),
        items: vec![TaskItem {
            id: "one".to_string(),
            description: "Ship".to_string(),
            status,
            ..TaskItem::default()
        }],
        progress: TaskProgress {
            completed: usize::from(status == TaskItemStatus::Completed),
            total: 1,
            percentage: if status == TaskItemStatus::Completed {
                100
            } else {
                0
            },
        },
        version,
        ..TaskListResponse::default()
    }
}

#[tokio::test]
async fn cold_snapshot_is_bound_to_the_exact_session_and_refresh_epoch() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("child".to_string());
    app.chat.task_progress.begin_refresh("child");
    app.task_plan_epoch = 4;

    app.handle_event(AppEvent::TaskPlanSnapshotLoaded {
        epoch: 3,
        session_id: "child".to_string(),
        plan_revision: 0,
        result: Ok((snapshot(TaskItemStatus::Blocked, 6), None)),
    })
    .await
    .unwrap();
    app.handle_event(AppEvent::TaskPlanSnapshotLoaded {
        epoch: 4,
        session_id: "other".to_string(),
        plan_revision: 0,
        result: Ok((snapshot(TaskItemStatus::Blocked, 6), None)),
    })
    .await
    .unwrap();
    assert!(app.chat.task_progress.task_list.is_none());

    app.handle_event(AppEvent::TaskPlanSnapshotLoaded {
        epoch: 4,
        session_id: "child".to_string(),
        plan_revision: 0,
        result: Ok((
            snapshot(TaskItemStatus::Blocked, 6),
            Some(PlanModeState {
                entered_at: "2026-08-16T00:00:00Z".to_string(),
                pre_permission_mode: "default".to_string(),
                plan_file_path: Some("plans/child.md".to_string()),
                status: PlanModeStatus::Reviewing,
            }),
        )),
    })
    .await
    .unwrap();
    assert_eq!(
        app.chat.task_progress.owner_session_id.as_deref(),
        Some("root")
    );
    assert_eq!(app.chat.task_progress.version, 6);
    assert_eq!(
        app.chat.run_status.plan.status,
        Some(PlanModeStatus::Reviewing)
    );
}

#[tokio::test]
async fn late_http_plan_snapshot_cannot_reopen_a_plan_closed_by_live_event() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("child".to_string());
    app.chat.task_progress.begin_refresh("child");
    app.task_plan_epoch = 4;

    app.handle_sse_event(AgentEvent::PlanModeExited {
        session_id: "child".to_string(),
        approved: true,
        plan: Some("# Approved".to_string()),
        restored_mode: Some("default".to_string()),
    })
    .unwrap();
    assert_eq!(app.chat.run_status.plan_revision, 1);

    app.handle_event(AppEvent::TaskPlanSnapshotLoaded {
        epoch: 4,
        session_id: "child".to_string(),
        plan_revision: 0,
        result: Ok((
            snapshot(TaskItemStatus::Pending, 4),
            Some(PlanModeState {
                entered_at: "2026-08-16T00:00:00Z".to_string(),
                pre_permission_mode: "default".to_string(),
                plan_file_path: Some("plans/child.md".to_string()),
                status: PlanModeStatus::Reviewing,
            }),
        )),
    })
    .await
    .unwrap();

    assert!(!app.chat.run_status.plan.active);
    assert_eq!(
        app.chat.run_status.plan.last_outcome.as_deref(),
        Some("approved")
    );
    assert_eq!(app.chat.task_progress.version, 4);
}

#[test]
fn nested_child_task_delta_updates_only_its_shared_parent_list() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.chat.session_id = Some("root".to_string());
    app.chat.task_progress.begin_refresh("root");
    app.chat
        .task_progress
        .install_snapshot("root", snapshot(TaskItemStatus::Pending, 1));

    app.handle_sse_event(AgentEvent::SubAgentEvent {
        child_session_id: "child-a".to_string(),
        event: Box::new(AgentEvent::TaskListItemProgress {
            session_id: "child-a".to_string(),
            item_id: "one".to_string(),
            status: TaskItemStatus::Completed,
            tool_calls_count: 1,
            version: 2,
            item: None,
        }),
    })
    .unwrap();
    assert_eq!(
        app.chat.task_progress.task_list.as_ref().unwrap().items[0].status,
        TaskItemStatus::Completed
    );

    app.handle_sse_event(AgentEvent::SubAgentEvent {
        child_session_id: "child-a".to_string(),
        event: Box::new(AgentEvent::TaskListItemProgress {
            session_id: "child-b".to_string(),
            item_id: "one".to_string(),
            status: TaskItemStatus::Blocked,
            tool_calls_count: 2,
            version: 3,
            item: None,
        }),
    })
    .unwrap();
    assert_eq!(
        app.chat.task_progress.task_list.as_ref().unwrap().items[0].status,
        TaskItemStatus::Completed
    );
}

#[test]
fn plan_exit_events_distinguish_approval_from_rejection() {
    let mut app = App::new(BambooClient::new("http://127.0.0.1:0"));
    app.handle_sse_event(AgentEvent::PlanModeExited {
        session_id: "root".to_string(),
        approved: false,
        plan: Some("# Plan".to_string()),
        restored_mode: Some("default".to_string()),
    })
    .unwrap();
    assert_eq!(
        app.chat.run_status.plan.last_outcome.as_deref(),
        Some("rejected or exited")
    );

    app.handle_sse_event(AgentEvent::PlanModeExited {
        session_id: "root".to_string(),
        approved: true,
        plan: Some("# Approved".to_string()),
        restored_mode: Some("default".to_string()),
    })
    .unwrap();
    assert_eq!(
        app.chat.run_status.plan.last_outcome.as_deref(),
        Some("approved")
    );
}
