use super::super::shadow::tests::{exchange, fixture};
use super::*;
use actix_web::{test, App};
use bamboo_domain::{storage::RepairRunner, FunctionCall, Message, Session, ToolCall};
use bamboo_llm::{LLMProvider, OpenAIProvider, ProviderRegistry};
use bamboo_memory::memory_store::{MemoryScope, MemoryStore};
use sha2::{Digest, Sha256};
use std::{collections::HashMap, sync::Arc};

const URL: &str = "/api/v1/sessions/format-review/correction-evidence";

fn get() -> test::TestRequest {
    test::TestRequest::get()
        .uri(URL)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
}

fn page(query: &str) -> test::TestRequest {
    get().uri(&format!("{URL}?{query}"))
}

fn newer_json(session: &mut Session) {
    exchange(session, "private newer task", "```json\n[42]\n```");
    exchange(session, "private newer correction", "[42]");
}

fn post(body: Value) -> test::TestRequest {
    test::TestRequest::post()
        .uri(URL)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .set_json(body)
}

fn run(id: &str, runner: RepairRunner) -> [Message; 2] {
    let call = ToolCall {
        id: id.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "exec_command".into(),
            arguments: json!({"cmd":runner.command()}).to_string(),
        },
    };
    let mut result = Message::tool_result_with_status(id, "private tool output", true);
    result.metadata = Some(
        json!({"elapsed_ms":2,"is_mutating":true,"auto_approved":false,"tool_name":"exec_command","success":true}),
    );
    [Message::assistant("", Some(vec![call])), result]
}

fn repair(session: &mut Session, runner: RepairRunner) -> RepairCase {
    session.messages.clear();
    exchange(session, "Trim spaces in this Go package.", "Done");
    exchange(
        session,
        "Wrong. Fix the Go source and rerun the tests.",
        "Tests pass",
    );
    session.messages.splice(
        3..3,
        run("red", runner).into_iter().chain(run("green", runner)),
    );
    RepairCase {
        runner,
        evidence: [1; 32],
        task: Sha256::digest(&session.messages[2].id).into(),
        section: None,
        tests: [2; 32],
        before: [3; 32],
        after: [4; 32],
        changed_files: Some(1),
        regression: [5; 32],
        controls: [6; 32],
        failed_call: Sha256::digest("red").into(),
        passed_call: Sha256::digest("green").into(),
    }
}

async fn fast(state: &AppState, provider: Arc<dyn LLMProvider>) {
    let mut config = state.config.write().await;
    config.provider = "fixture".into();
    config.defaults = Some(
        serde_json::from_value(json!({
            "chat":{"provider":"fixture","model":"main"},
            "fast":{"provider":"fixture","model":"small"}
        }))
        .unwrap(),
    );
    state.provider_registry.replace_with(ProviderRegistry::new(
        HashMap::from([("fixture".into(), provider)]),
        "fixture".into(),
    ));
}

#[actix_web::test]
async fn go_requires_an_ordered_scoped_receipt_and_explicit_owner_decision() {
    let root = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(root.path().join("data"));
    let (state, mut session) = fixture(root.path(), store.clone()).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let case = repair(&mut session, RepairRunner::Go);
    state.storage.save_session(&session).await.unwrap();
    let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    assert_eq!(view, json!({"candidate":null}));
    let project = session.project_id_meta().unwrap();
    let scope = DerivedSessionScope::for_session(&session).unwrap();
    let bound = store.for_project(&bamboo_domain::ProjectId::parse(&project).unwrap());
    for invalid in [
        RepairCase {
            task: [0; 32],
            ..case.clone()
        },
        RepairCase {
            section: Some([0; 32]),
            ..case.clone()
        },
        RepairCase {
            changed_files: None,
            ..case.clone()
        },
        RepairCase {
            failed_call: case.passed_call,
            passed_call: case.failed_call,
            ..case.clone()
        },
        RepairCase {
            passed_call: [0; 32],
            ..case.clone()
        },
    ] {
        assert!(bound.review_evidence(&session, &[invalid]).is_none());
    }
    state
        .storage
        .save_repair_case(&scope, &project, case)
        .await
        .unwrap();
    let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    assert_eq!(view["candidate"]["kind"], "go_repair");
    assert_eq!(view["candidate"]["changed_files"], 1);
    for text in [
        "private",
        "Trim spaces",
        "Wrong.",
        "Tests pass",
        "failed_call",
        "regression_hash",
    ] {
        assert!(!view.to_string().contains(text));
    }
    let approve = json!({"action":"propose","revision":view["revision"],"confirm":"go_repair"});
    for req in [get(), post(approve.clone())] {
        let unauthorized = req
            .insert_header(("Authorization", "Bearer bcx1_worker"))
            .to_request();
        assert_eq!(
            test::call_service(&app, unauthorized).await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let mut wrong = approve.clone();
    wrong["confirm"] = json!("raw_json");
    assert_eq!(
        test::call_service(&app, post(wrong).to_request())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    let mut forged = approve.clone();
    forged["instruction"] = json!("activate");
    assert_eq!(
        test::call_service(&app, post(forged).to_request())
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    session.messages[4].content = "edited".into();
    state.storage.save_session(&session).await.unwrap();
    assert_eq!(
        test::call_service(&app, post(approve).to_request())
            .await
            .status(),
        StatusCode::CONFLICT
    );
    session.messages[3].tool_calls.as_mut().unwrap()[0]
        .function
        .arguments = "{}".into();
    state.storage.save_session(&session).await.unwrap();
    let none: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    assert_eq!(none, json!({"candidate":null}));
}

#[actix_web::test]
async fn paged_history_is_owner_only_ordered_and_bound_to_the_current_scope() {
    let root = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(root.path().join("data"));
    let (state, mut session) = fixture(root.path(), store.clone()).await;
    session.messages.truncate(6);
    newer_json(&mut session);
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let worker = page("limit=1").insert_header(("Authorization", "Bearer bcx1_worker"));
    assert_eq!(
        test::call_service(&app, worker.to_request()).await.status(),
        StatusCode::UNAUTHORIZED
    );
    for invalid in [
        "limit=0",
        "limit=21",
        "offset=-1",
        "limit=1&limit=1",
        "scope=project",
    ] {
        assert_eq!(
            test::call_service(&app, page(invalid).to_request())
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let latest: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    let first: Value = test::call_and_read_body_json(&app, page("limit=1").to_request()).await;
    let second: Value = test::call_and_read_body_json(&app, page("offset=1").to_request()).await;
    assert_eq!(first, json!({"items":[latest], "next_offset":1}));
    assert_eq!(latest["candidate"]["request_index"], 6);
    let older = &second["items"][0];
    assert_eq!(older["candidate"]["request_index"], 2);
    assert_ne!(older["revision"], latest["revision"]);
    assert_eq!(second, json!({"items":[older], "next_offset":null}));
    let all: Value = test::call_and_read_body_json(&app, page("offset=0").to_request()).await;
    assert_eq!(all, json!({"items":[latest,older],"next_offset":null}));
    assert!(!all.to_string().contains("private"));
    assert!(!all.to_string().contains("只返回 JSON。"));
    let empty: Value = test::call_and_read_body_json(&app, page("offset=10000").to_request()).await;
    assert_eq!(empty, json!({"items":[],"next_offset":null}));

    let stale = || {
        post(json!({"action":"classify","revision":older["revision"],"send_user_text":true}))
            .to_request()
    };
    let nested = root.path().join("project").join("nested");
    std::fs::create_dir(&nested).unwrap();
    let mut moved = session.clone();
    moved.set_workspace_path_meta(nested.to_string_lossy());
    state.storage.save_session(&moved).await.unwrap();
    let moved_page: Value =
        test::call_and_read_body_json(&app, page("offset=1").to_request()).await;
    assert_eq!(moved_page["items"][0]["candidate"], older["candidate"]);
    assert_ne!(moved_page["items"][0]["revision"], older["revision"]);
    assert_eq!(
        test::call_service(&app, stale()).await.status(),
        StatusCode::CONFLICT
    );
    exchange(&mut session, "another request", "another answer");
    state.storage.save_session(&session).await.unwrap();
    assert_eq!(
        test::call_service(&app, stale()).await.status(),
        StatusCode::CONFLICT
    );
}

#[actix_web::test]
async fn only_send_the_indexed_user_pair_with_current_consent() {
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    let root = tempfile::tempdir().unwrap();
    // Auto Dream's first tick can read this saved transcript through the same
    // fast provider. Isolate the consent test before starting the Host.
    let home = root.path().join("host");
    std::fs::create_dir(&home).unwrap();
    std::fs::write(
        home.join("config.json"),
        json!({"memory":{"auto_dream_enabled":false}}).to_string(),
    )
    .unwrap();
    let store = MemoryStore::new(root.path().join("data"));
    let (state, mut session) = fixture(root.path(), store).await;
    // Both labels pass the adapter's wording checks. Only the wrapper
    // change is supported by the transcript, so the host must veto Go.
    session.messages.truncate(4);
    exchange(
        &mut session,
        "Fix the Go source and rerun tests. Return raw JSON without fences.",
        r#"{"private_record":42}"#,
    );
    newer_json(&mut session);
    state.storage.save_session(&session).await.unwrap();
    fast(
        &state,
        Arc::new(OpenAIProvider::new("synthetic").with_base_url(server.uri())),
    )
    .await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let older: Value = test::call_and_read_body_json(&app, page("offset=1").to_request()).await;
    let view = &older["items"][0];
    assert_eq!(view["candidate"]["kind"], "raw_json");
    assert_eq!(view["candidate"]["request_index"], 2);
    assert_eq!(view["candidate"]["correction_index"], 4);
    let classify = |revision: &Value, send: bool| {
        post(json!({"action":"classify","send_user_text":send,"revision":revision})).to_request()
    };
    for req in [
        classify(&view["revision"], false),
        classify(&json!("stale"), true),
    ] {
        assert_eq!(
            test::call_service(&app, req).await.status(),
            StatusCode::CONFLICT
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
    for (label, expected) in [("GO_REPAIR", "abstained"), ("RAW_JSON", "nominated")] {
        let body = format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"delta":{"content":label},"finish_reason":"stop"}]})
        );
        let mock = Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(body, "text/event-stream"))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        let answer: Value =
            test::call_and_read_body_json(&app, classify(&view["revision"], true)).await;
        assert_eq!(answer["status"], expected);
        assert_eq!(
            answer["nomination"],
            json!((label == "RAW_JSON").then_some("raw_json"))
        );
        let requests = mock.received_requests().await;
        let payload: Value = requests[0].body_json().unwrap();
        assert!(!payload.to_string().contains("private"));
        let pair: Value =
            serde_json::from_str(payload["messages"][1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(
            pair,
            json!({"request":session.messages[2].content,"correction":session.messages[4].content})
        );
    }
}

#[actix_web::test]
#[ignore = "requires BAMBOO_P34_SIGNED_HOME with a validation-capable plugin"]
async fn signed_repair_proposes_one_fixed_ungraded_procedure() {
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    for (runner, kind) in [
        (RepairRunner::Go, "go_repair"),
        (RepairRunner::Rust, "rust_repair"),
        (RepairRunner::Typescript, "typescript_repair"),
    ] {
        signed_proposal(runner, kind).await;
    }
}

async fn signed_proposal(runner: RepairRunner, kind: &str) {
    let root = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(root.path().join("data")).with_plugin_home(
        std::env::var_os("BAMBOO_P34_SIGNED_HOME").unwrap().into(),
        Default::default(),
    );
    let (state, mut session) = fixture(root.path(), store.clone()).await;
    let case = repair(&mut session, runner);
    newer_json(&mut session);
    state.storage.save_session(&session).await.unwrap();
    let project = session.project_id_meta().unwrap();
    let scope = DerivedSessionScope::for_session(&session).unwrap();
    state
        .storage
        .save_repair_case(&scope, &project, case)
        .await
        .unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let latest: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    assert_eq!(latest["candidate"]["kind"], "raw_json");
    let older: Value = test::call_and_read_body_json(&app, page("offset=1").to_request()).await;
    let view = &older["items"][0];
    assert_eq!(view["candidate"]["kind"], kind);
    let approve = || {
        post(json!({"action":"propose","revision":view["revision"],"confirm":kind})).to_request()
    };
    let pending: Value = test::call_and_read_body_json(&app, approve()).await;
    assert_eq!(pending["status"], "pending");
    let again: Value = test::call_and_read_body_json(&app, approve()).await;
    assert_eq!(again, pending);
    let bound = store.for_project(&bamboo_domain::ProjectId::parse(&project).unwrap());
    let item = bound
        .read_lesson(MemoryScope::Project, pending["id"].as_str().unwrap())
        .await
        .unwrap()
        .reflection;
    assert_eq!(
        (
            item.status,
            item.observations,
            item.successes,
            item.failures
        ),
        (None, 1, 0, 0)
    );
    assert_eq!(item.experience.content, view["candidate"]["instruction"]);
    assert!(!json!(item.experience).to_string().contains("private"));
    assert!(bound
        .recall_lessons(MemoryScope::Project, runner.command())
        .await
        .unwrap()
        .is_empty());
}

#[actix_web::test]
async fn repair_local_only_runners_never_classify_or_accept_cross_runner_receipts() {
    for (runner, kind) in [
        (RepairRunner::Rust, "rust_repair"),
        (RepairRunner::Typescript, "typescript_repair"),
    ] {
        let server = wiremock::MockServer::start().await;
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("host");
        std::fs::create_dir(&home).unwrap();
        std::fs::write(
            home.join("config.json"),
            json!({"memory":{"auto_dream_enabled":false}}).to_string(),
        )
        .unwrap();
        let store = MemoryStore::new(root.path().join("data"));
        let (state, mut session) = fixture(root.path(), store.clone()).await;
        let case = repair(&mut session, runner);
        state.storage.save_session(&session).await.unwrap();
        let project = session.project_id_meta().unwrap();
        let scope = DerivedSessionScope::for_session(&session).unwrap();
        let bound = store.for_project(&bamboo_domain::ProjectId::parse(&project).unwrap());
        assert!(bound
            .review_evidence(
                &session,
                &[RepairCase {
                    runner: RepairRunner::Go,
                    ..case.clone()
                }]
            )
            .is_none());
        assert!(bound
            .review_evidence(
                &session,
                &[RepairCase {
                    changed_files: Some(2),
                    ..case.clone()
                }]
            )
            .is_none());
        state
            .storage
            .save_repair_case(&scope, &project, case)
            .await
            .unwrap();
        fast(
            &state,
            Arc::new(OpenAIProvider::new("synthetic").with_base_url(server.uri())),
        )
        .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
        assert_eq!(view["candidate"]["kind"], kind);
        for action in [
            json!({"action":"classify","revision":view["revision"],"send_user_text":true}),
            json!({"action":"propose","revision":view["revision"],"confirm":"go_repair"}),
        ] {
            assert_eq!(
                test::call_service(&app, post(action).to_request())
                    .await
                    .status(),
                StatusCode::CONFLICT
            );
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }
}
