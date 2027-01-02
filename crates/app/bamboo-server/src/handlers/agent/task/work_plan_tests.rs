use crate::test_http::TestApp as _;
use actix_web::{http::StatusCode, test as http_test};
use bamboo_domain::{Session, TaskItem, TaskItemStatus, TaskList};
const TICKET_DISPATCH_KEY: &str = "ticket.runtime.dispatch.v1";
const TICKET_LOCAL_PLAN_KEY: &str = "ticket.local_plan.v1";
use serde_json::Value;

fn plan(session_id: &str, item_id: &str) -> TaskList {
    TaskList::for_test(
        session_id.into(),
        format!("Plan for {session_id}"),
        vec![TaskItem::new(
            item_id.into(),
            format!("Purpose for {item_id}"),
            TaskItemStatus::InProgress,
        )],
    )
}

async fn check_child_task_queries(local_work_plan: bool, has_child_plan: bool) {
    let home = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(home.path().to_path_buf());
    let state = crate::AppState::test_data(home.path()).await;
    let mut root = Session::new("task-query-root", "fixture-model");
    root.task_list = Some(plan(&root.id, "supervisor-only"));
    root.set_task_list_version_meta("91");
    state.storage.save_session(&root).await.unwrap();
    let mut child = Session::new_child_of("task-query-child", &root, "fixture-model", "Worker");
    if local_work_plan {
        // This read-only fixture is the projection installed by the existing
        // trusted Work Task adapter; it grants no execution capability.
        let key = if has_child_plan {
            TICKET_LOCAL_PLAN_KEY
        } else {
            TICKET_DISPATCH_KEY
        };
        child.metadata.insert(key.into(), "work-assignment".into());
    }
    // Exercise a legacy Child copy with a persisted Root owner as well.
    child.task_list = has_child_plan.then(|| {
        plan(
            if local_work_plan { &child.id } else { &root.id },
            "worker-only",
        )
    });
    if local_work_plan || has_child_plan {
        child.set_task_list_version_meta("7");
    }
    state.storage.save_session(&child).await.unwrap();
    assert!(
        !state.sessions.contains_key(&child.id),
        "exercise the persisted read path"
    );
    let app = crate::test_http::app(state.clone(), crate::routes::configure_routes).await;

    for path in [
        format!("/api/v1/task/{}", child.id),
        format!("/api/v1/sessions/{}/task", child.id),
    ] {
        let response = app.get(&path).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = http_test::read_body_json(response).await;
        assert_eq!(body["session_id"], child.id, "{path}: {body}");
        assert_eq!(
            body["version"],
            if local_work_plan || has_child_plan {
                7
            } else {
                0
            }
        );
        if !has_child_plan {
            assert!(body["title"].is_null());
            assert_eq!(body["items"], serde_json::json!([]));
            assert_eq!(body["progress"]["total"], 0);
        } else {
            assert_eq!(body["items"][0]["id"], "worker-only");
            assert_eq!(body["progress"]["total"], 1);
        }

        let exists_path = format!("{path}/exists");
        let response = app.get(&exists_path).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = http_test::read_body_json(response).await;
        assert_eq!(body["session_id"], child.id);
        assert_eq!(body["has_task_list"], has_child_plan);
    }
    state.shutdown().await;
}

#[test]
fn native_work_task_queries_return_the_child_plan_and_revision() {
    let future = Box::pin(check_child_task_queries(true, true));
    actix_web::rt::System::new().block_on(future);
}

#[test]
fn native_work_without_local_tasks_does_not_inherit_supervisor_purpose() {
    let future = Box::pin(check_child_task_queries(true, false));
    actix_web::rt::System::new().block_on(future);
}

#[test]
fn ordinary_child_task_queries_read_only_the_childs_plan() {
    for has_child_plan in [false, true] {
        let future = Box::pin(check_child_task_queries(false, has_child_plan));
        actix_web::rt::System::new().block_on(future);
    }
}
