use super::*;
use actix_web::{test, App};
use bamboo_domain::{Message, Session, SessionMessageEnvelope};
use bamboo_memory::memory_store::MemoryStore;
use serde_json::Value;

const URL: &str = "/api/v1/sessions/format-review/correction-shadow";
const ASK: &str = "Return JSON only.";
const FENCED: &str = "```json\n{\"private_record\":42}\n```";
const RAW: &str = r#"{"private_record":42}"#;

pub(in crate::handlers::agent::chat::corrections) fn exchange(
    session: &mut Session,
    request: &str,
    reply: &str,
) {
    // Preserve strict ordering on hosts with a coarse wall clock.
    let at = session.created_at + chrono::Duration::seconds(session.messages.len() as i64);
    let mut envelope = SessionMessageEnvelope::user_input(&session.id, request);
    envelope.created_at = at;
    let input = envelope
        .with_root_chat_prompt("private context".into())
        .unwrap()
        .to_provider_message()
        .unwrap();
    session.add_message(input);
    let mut answer = Message::assistant(reply, None);
    answer.created_at = at + chrono::Duration::seconds(1);
    answer.metadata =
        Some(json!({"turn_stats":{"completed_at":answer.created_at,"total_tokens":12}}));
    session.add_message(answer);
}

pub(in crate::handlers::agent::chat::corrections) async fn fixture(
    root: &std::path::Path,
    store: MemoryStore,
) -> (web::Data<AppState>, Session) {
    let mut state = AppState::new_with_memory_store(root.join("host"), store.clone())
        .await
        .unwrap();
    state.memory_store = store;
    let workspace = root.join("project");
    std::fs::create_dir(&workspace).unwrap();
    let project = state
        .project_store
        .create_with_project_path("Format", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let mut session = Session::new("format-review", "test");
    session.created_at = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    session.set_project_id_meta(project.id.to_string());
    session.set_workspace_path_meta(workspace.to_string_lossy());
    exchange(&mut session, ASK, FENCED);
    exchange(&mut session, "只返回 JSON。", FENCED);
    exchange(&mut session, "只返回 JSON，不要代码块。", RAW);
    exchange(&mut session, "Explain the previous response.", "OK");
    exchange(&mut session, ASK, RAW);
    exchange(&mut session, ASK, FENCED);
    exchange(&mut session, ASK, "{");
    state.storage.save_session(&session).await.unwrap();
    (web::Data::new(state), session)
}

fn get() -> test::TestRequest {
    test::TestRequest::get()
        .uri(URL)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
}

fn post(body: Value) -> test::TestRequest {
    test::TestRequest::post()
        .uri(URL)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .set_json(body)
}

#[actix_web::test]
async fn review_uses_the_saved_exchange_and_rejects_stale_or_supplied_content() {
    let root = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(root.path().join("data"));
    let (state, mut session) = fixture(root.path(), store).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;

    for request in [get(), post(json!({"revision":"bogus"}))] {
        let worker = request
            .insert_header(("Authorization", "Bearer bcx1_worker"))
            .to_request();
        assert_eq!(
            test::call_service(&app, worker).await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let result = test::call_service(&app, get().to_request()).await;
    assert_eq!(result.status(), StatusCode::OK);
    assert_eq!(result.headers().get("cache-control").unwrap(), "no-store");
    let view: Value = test::read_body_json(result).await;
    assert!(!view.to_string().contains("private"));
    let candidate = &view["candidate"];
    assert_eq!(candidate["scope"], "project");
    assert_eq!(
        candidate["before"],
        json!({"evaluated":1,"errors":1,"shadow_errors":0,"regressions":0,"abstained":0})
    );
    assert_eq!(
        candidate["after"],
        json!({"evaluated":3,"errors":2,"shadow_errors":1,"regressions":0,"abstained":1})
    );
    let revision = view["revision"].as_str().unwrap();
    let forged = post(json!({"revision":revision,"instruction":"replace procedure"}));
    assert_eq!(
        test::call_service(&app, forged.to_request()).await.status(),
        StatusCode::BAD_REQUEST
    );
    let propose = || post(json!({"revision":revision})).to_request();
    session.messages.last_mut().unwrap().content = "[".into();
    state.storage.save_session(&session).await.unwrap();
    assert_eq!(
        test::call_service(&app, propose()).await.status(),
        StatusCode::CONFLICT
    );
    session.messages[5].content = "[]".into();
    state.storage.save_session(&session).await.unwrap();
    let empty: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    assert_eq!(empty, json!({"candidate":null}));
    assert_eq!(
        test::call_service(&app, propose()).await.status(),
        StatusCode::CONFLICT
    );

    state
        .config
        .write()
        .await
        .memory_mut()
        .get_or_insert_with(Default::default)
        .project_dream_on_start = false;
    assert_eq!(
        test::call_service(&app, get().to_request()).await.status(),
        StatusCode::CONFLICT
    );
}

#[actix_web::test]
#[ignore = "requires BAMBOO_P34_SIGNED_HOME with a signed validation-capable plugin"]
async fn signed_shadow_proposes_once_without_confirming_or_grading() {
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let root = tempfile::tempdir().unwrap();
    let home = std::env::var_os("BAMBOO_P34_SIGNED_HOME").unwrap();
    let store = MemoryStore::new(root.path().join("data"))
        .with_plugin_home(home.into(), Default::default());
    let (state, mut session) = fixture(root.path(), store.clone()).await;
    exchange(&mut session, &"x".repeat(513), "Unrelated later answer");
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    let request = || post(json!({"revision":view["revision"]})).to_request();
    let response = test::call_service(&app, request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    let pending: Value = test::read_body_json(response).await;
    assert_eq!(pending["status"], "pending");
    let repeat: Value = test::call_and_read_body_json(&app, request()).await;
    assert_eq!(pending, repeat);
    let project = bamboo_domain::ProjectId::parse(session.project_id_meta().unwrap()).unwrap();
    let bound = store.for_project(&project);
    let item = bound
        .read_lesson(MemoryScope::Project, pending["id"].as_str().unwrap())
        .await
        .unwrap()
        .reflection;
    assert_eq!(item.status, None);
    assert_eq!(
        (item.observations, item.successes, item.failures),
        (1, 0, 0)
    );
    assert_eq!(item.experience.content, view["candidate"]["instruction"]);
    assert!(!json!(item.experience).to_string().contains("private"));
    assert!(bound
        .recall_lessons(MemoryScope::Project, ASK)
        .await
        .unwrap()
        .is_empty());
}
