//! Native recurrence uses persisted receipts, not the text of test reports.
use super::*;
use bamboo_domain::{
    storage::{DerivedSessionScope, RepairCase, RepairRunner, TestAttempt},
    FunctionCall, ToolCall,
};
use sha2::{Digest, Sha256};

const RUNNER: RepairRunner = RepairRunner::Rust;
const FAILURE: [u8; 32] = [7; 32];

fn attempt(session: &mut Session, name: &str, failure: Option<[u8; 32]>) -> TestAttempt {
    let index = session.messages.len() - 1;
    let task = session
        .messages
        .iter()
        .rev()
        .find(|m| m.role == bamboo_domain::Role::User)
        .unwrap();
    let row = TestAttempt {
        runner: RUNNER,
        task: Sha256::digest(&task.id).into(),
        section: None,
        workspace: Sha256::digest(bamboo_config::paths::path_to_display_string(
            &std::fs::canonicalize(session.workspace_path_meta().unwrap()).unwrap(),
        ))
        .into(),
        call: Sha256::digest(name).into(),
        tests: [2; 32],
        suite: [3; 32],
        failure,
    };
    let call = ToolCall {
        id: name.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "exec_command".into(),
            arguments: json!({"cmd":RUNNER.command()}).to_string(),
        },
    };
    let mut tool = Message::tool_result_with_status(name, "private: tests passed", true);
    tool.metadata = Some(
        json!({"tool_name":"exec_command","elapsed_ms":1,"is_mutating":true,"auto_approved":false,"success":true}),
    );
    session.messages.splice(
        index..index,
        [Message::assistant("", Some(vec![call])), tool],
    );
    row
}

async fn save(state: &AppState, session: &Session, rows: &[TestAttempt], training: bool) {
    let scope = DerivedSessionScope::for_session(session).unwrap();
    let project = session.project_id_meta().unwrap();
    state.storage.save_session(session).await.unwrap();
    for row in rows {
        state
            .storage
            .save_test_attempt(&scope, &project, row.clone())
            .await
            .unwrap();
    }
    if training {
        let red = &rows[0];
        state
            .storage
            .save_repair_case(
                &scope,
                &project,
                RepairCase {
                    runner: RUNNER,
                    evidence: [1; 32],
                    task: red.task,
                    section: None,
                    tests: red.tests,
                    before: [4; 32],
                    after: [5; 32],
                    changed_files: Some(1),
                    regression: FAILURE,
                    controls: [6; 32],
                    failed_call: red.call,
                    passed_call: rows[1].call,
                },
            )
            .await
            .unwrap();
    }
}

fn correction(session: &mut Session, at: DateTime<Utc>) -> [TestAttempt; 2] {
    append(session, at, "Fix the library", "Done");
    append(
        session,
        at + chrono::Duration::minutes(1),
        "Still wrong. Fix it and rerun tests.",
        "Done",
    );
    [
        attempt(session, "red", Some(FAILURE)),
        attempt(session, "green", None),
    ]
}

#[actix_web::test]
async fn compares_first_tests_excluding_retries_missing_receipts_and_repairs() {
    let root = tempfile::tempdir().unwrap();
    let (state, mut session) =
        fixture(root.path(), MemoryStore::new(root.path().join("data"))).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let at = session.created_at;
    let later = at + chrono::Duration::days(1);
    session.messages.clear();
    let source = correction(&mut session, at);
    save(&state, &session, &source, true).await;
    let mut earlier = peer(&session, "before");
    append(
        &mut earlier,
        at - chrono::Duration::days(1),
        "Run the tests",
        "Done",
    );
    let red = attempt(&mut earlier, "one", Some(FAILURE));
    save(&state, &earlier, &[red], false).await;
    let mut sample = peer(&session, "after");
    let mut rows = Vec::new();
    for (name, failure) in [
        ("retry", Some(FAILURE)),
        ("pass", None),
        ("other", Some([9; 32])),
        ("unknown", None),
        ("moved", None),
        ("changed", None),
        ("other-suite", None),
    ] {
        append(&mut sample, later, "Run the tests", "Done");
        let mut row = attempt(&mut sample, name, failure);
        match name {
            "moved" => row.workspace = [0; 32],
            "changed" => row.tests = [0; 32],
            "other-suite" => row.suite = [0; 32],
            _ => {}
        }
        if name != "unknown" {
            rows.push(row);
        }
        if matches!(name, "retry" | "unknown") {
            rows.push(attempt(&mut sample, &format!("{name}-second"), None));
        }
    }
    save(&state, &sample, &rows, false).await;
    let mut trained = peer(&session, "trained");
    let training = correction(&mut trained, later);
    save(&state, &trained, &training, true).await;
    let get = || {
        test::TestRequest::get()
            .uri("/api/v1/sessions/format-review/correction-evidence")
            .peer_addr("127.0.0.1:1234".parse().unwrap())
            .to_request()
    };
    let view: Value = test::call_and_read_body_json(&app, get()).await;
    assert_eq!(view["candidate"]["kind"], "rust_repair");
    let run = |sessions: Value| {
        post(json!({"revision":view["revision"],"metric":"test_failure","sessions":sessions}))
            .to_request()
    };
    let response = test::call_service(&app, run(json!(["before", "after", "trained"]))).await;
    assert_eq!(response.status(), StatusCode::OK);
    let result: Value = test::read_body_json(response).await;
    assert_eq!(
        result,
        json!({
            "sessions":3,"corrections":1,"training_turns":2,"overlapping":0,
            "before":{"evaluated":1,"recurrences":1,"passed":0,"other_failures":0,"abstained":0,"failure_rate":1.0},
            "after":{"evaluated":3,"recurrences":1,"passed":1,"other_failures":1,"abstained":4,"failure_rate":1.0/3.0},
        })
    );
    let empty: Value = test::call_and_read_body_json(&app, run(json!(["trained"]))).await;
    assert_eq!(empty["after"]["evaluated"], 0);
    assert_eq!(empty["after"].get("failure_rate"), Some(&Value::Null));
    // A pair explaining both a test repair and a changed JSON wrapper
    // cannot be selected or counted as an independent first failure.
    trained.messages[1].content = FENCE.into();
    trained.messages.last_mut().unwrap().content = RAW.into();
    state.storage.save_session(&trained).await.unwrap();
    assert_eq!(
        test::call_service(&app, run(json!(["trained"])))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    exchange(&mut session, "Another request", "OK");
    state.storage.save_session(&session).await.unwrap();
    assert_eq!(
        test::call_service(&app, run(json!(["before"])))
            .await
            .status(),
        StatusCode::CONFLICT
    );
}

#[actix_web::test]
async fn repair_without_two_consistent_attempts_is_not_an_anchor() {
    let root = tempfile::tempdir().unwrap();
    let (state, mut session) =
        fixture(root.path(), MemoryStore::new(root.path().join("data"))).await;
    let at = session.created_at;
    session.messages.clear();
    let mut source = correction(&mut session, at);
    source[1].suite = [0; 32];
    save(&state, &session, &source, true).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let get = test::TestRequest::get()
        .uri("/api/v1/sessions/format-review/correction-evidence")
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .to_request();
    let view: Value = test::call_and_read_body_json(&app, get).await;
    assert_eq!(view["candidate"]["kind"], "rust_repair");
    let req =
        post(json!({"revision":view["revision"],"metric":"test_failure","sessions":["missing"]}))
            .to_request();
    assert_eq!(
        test::call_service(&app, req).await.status(),
        StatusCode::CONFLICT
    );
}
