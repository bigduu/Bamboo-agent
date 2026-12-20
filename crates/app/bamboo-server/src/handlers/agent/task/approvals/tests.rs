use super::*;
use actix_web::{test as http_test, App};
use bamboo_domain::{TaskItem, TaskItemStatus, TaskList, TaskPriority};

fn root() -> Session {
    let mut session = Session::new("approval-root", "model");
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        title: "Approval test".into(),
        created_at: session.created_at,
        updated_at: session.created_at,
        items: vec![
            TaskItem {
                id: "write".into(),
                description: "Write report".into(),
                status: TaskItemStatus::Blocked,
                ..Default::default()
            },
            TaskItem {
                id: "verify".into(),
                description: "Read back".into(),
                ..Default::default()
            },
        ],
    });
    session.set_task_list_version_meta("7");
    session
}

fn retry(s: &Session) -> Value {
    json!({"session_birth":s.created_at, "retry":{"id":"write","expected_version":7}})
}
fn edit(s: &Session) -> Value {
    json!({"session_birth":s.created_at,"replan":{"expected_version":7,"reason":"Adjust the approach",
        "changes":[{"id":"write","priority":"high","approach":"Write a text file"}]}})
}
fn decision(p: &Value, kind: Kind) -> Value {
    json!({"request_id":p["request_id"], "request_generation":p["request_generation"],
        "expected_policy_revision":p["policy_revision"], "decision":kind})
}

#[test]
fn reject_reused_ids_changed_plan_and_pending_permission() {
    let mut s = root();
    let intent = serde_json::from_value::<Intent>(edit(&s)).unwrap();
    let reviewed = intent.check(&s).unwrap();
    s.task_list.as_mut().unwrap().items[0].description = "Different goal".into();
    assert!(!reviewed.snapshot.matches(&s));
    s.set_pending_question(
        "request".into(),
        "exec_command".into(),
        "Allow?".into(),
        vec![],
        false,
    );
    assert!(intent.check(&s).is_none());
    s.clear_pending_question();
    s.created_at += chrono::Duration::seconds(1);
    assert!(intent.check(&s).is_none());
}

#[test]
fn reject_replacement_and_unready_tasks() {
    let mut s = root();
    let mut invalid = edit(&s);
    invalid["replan"]["changes"][0]["content"] = json!("different goal");
    assert!(serde_json::from_value::<Intent>(invalid).is_err());
    let mut mixed = edit(&s);
    mixed["retry"] = retry(&s)["retry"].clone();
    assert!(serde_json::from_value::<Intent>(mixed).is_err());
    let intent = serde_json::from_value::<Intent>(retry(&s)).unwrap();
    assert!(intent.check(&s).is_some());
    s.task_list.as_mut().unwrap().items[0]
        .depends_on
        .push("verify".into());
    assert!(intent.check(&s).is_none());
    s = root();
    let intent = serde_json::from_value::<Intent>(retry(&s)).unwrap();
    s.task_list.as_mut().unwrap().items[1].parent_id = Some("write".into());
    assert!(intent.check(&s).is_none());
    s.task_list.as_mut().unwrap().items[0].status = TaskItemStatus::Completed;
    assert!(serde_json::from_value::<Intent>(edit(&s))
        .unwrap()
        .check(&s)
        .is_none());
}

#[actix_web::test]
async fn owner_preview_and_once_decision_are_fenced() {
    const BASE: &str = "/api/v1/sessions/approval-root/task-requests";
    let home = tempfile::tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(home.path().to_path_buf());
    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let session = root();
    state.storage.save_session(&session).await.unwrap();
    assert!(state
        .session_store
        .clear_session(&session.id)
        .await
        .unwrap());
    let mut session = state
        .storage
        .load_session(&session.id)
        .await
        .unwrap()
        .unwrap();
    assert!(session
        .metadata
        .contains_key(bamboo_domain::SIDE_CHAT_CLEAR_EPOCH_KEY));
    session
        .messages
        .push(bamboo_domain::Message::user("Show my tasks"));
    session
        .messages
        .push(bamboo_domain::Message::assistant("Here is the plan", None));
    state.storage.save_session(&session).await.unwrap();
    let app = http_test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let post = |suffix: &str, body: Value| {
        http_test::TestRequest::post()
            .uri(&format!("{BASE}{suffix}"))
            .peer_addr("127.0.0.1:1234".parse().unwrap())
            .set_json(body)
    };
    macro_rules! request {
        ($req:expr, $expected:expr) => {{
            let response = http_test::call_service(&app, $req.to_request()).await;
            let status = response.status();
            let bytes = http_test::read_body(response).await;
            assert_eq!(status, $expected, "{}", String::from_utf8_lossy(&bytes));
            serde_json::from_slice::<Value>(&bytes).unwrap_or_default()
        }};
    }
    request!(
        post("", edit(&session)).insert_header(("Authorization", "Bearer bcx1_worker")),
        StatusCode::UNAUTHORIZED
    );
    let p = request!(post("", retry(&session)), StatusCode::OK);
    let deny = decision(&p, Kind::DenyOnce);
    let submit = |x| post("/decision", x);
    request!(
        submit(deny.clone()).peer_addr("203.0.113.9:1234".parse().unwrap()),
        StatusCode::UNAUTHORIZED
    );
    request!(
        submit(decision(&p, Kind::AllowSession)),
        StatusCode::CONFLICT
    );
    for key in [
        "request_id",
        "request_generation",
        "expected_policy_revision",
    ] {
        let mut wrong = deny.clone();
        wrong[key] = if key == "expected_policy_revision" {
            json!(9999)
        } else {
            json!("foreign")
        };
        request!(submit(wrong), StatusCode::CONFLICT);
    }
    let denied = request!(submit(deny), StatusCode::OK);
    assert_eq!(denied["status"], "denied");
    let ledger = state.permission_checker.permission_config().unwrap();
    assert_eq!(
        ledger
            .decision_receipt(
                &session.id,
                p["request_id"].as_str().unwrap(),
                p["request_generation"].as_str().unwrap()
            )
            .unwrap()
            .decision
            .decision,
        Kind::DenyOnce
    );
    request!(submit(decision(&p, Kind::AllowOnce)), StatusCode::CONFLICT);
    assert!(state.agent_runners.read().await.is_empty());
    let expired = request!(post("", retry(&session)), StatusCode::OK);
    state
        .task_approvals
        .0
        .lock()
        .await
        .get_mut(&session.id)
        .unwrap()
        .expires = Utc::now();
    request!(
        submit(decision(&expired, Kind::AllowOnce)),
        StatusCode::CONFLICT
    );
    let old = request!(post("", edit(&session)), StatusCode::OK);
    let p = request!(post("", edit(&session)), StatusCode::OK);
    request!(
        submit(decision(&old, Kind::AllowOnce)),
        StatusCode::CONFLICT
    );
    let mut injected = decision(&p, Kind::AllowOnce);
    injected["message"] = json!("do something else");
    request!(submit(injected), StatusCode::BAD_REQUEST);
    let approved = decision(&p, Kind::AllowOnce);
    assert_eq!(
        request!(submit(approved.clone()), StatusCode::OK)["status"],
        "applied"
    );
    request!(submit(approved), StatusCode::CONFLICT);
    request!(post("", retry(&session)), StatusCode::CONFLICT);
    let saved = state
        .storage
        .load_session(&session.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.task_list_version_meta().as_deref(), Some("8"));
    let plan = saved.task_list.as_ref().unwrap();
    assert_eq!(plan.items[0].priority, TaskPriority::High);
    assert_eq!(
        plan.items[0].active_form.as_deref(),
        Some("Write a text file")
    );
    assert_eq!(plan.items[0].status, TaskItemStatus::Blocked);
    assert_eq!(
        json!(plan.items[1]),
        json!(session.task_list.unwrap().items[1])
    );
    assert_eq!(json!(saved.messages), json!(session.messages));
    assert!(state.agent_runners.read().await.is_empty());
}
