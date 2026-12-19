//! The Goal resume precondition uses the same durable revision as session detail.
use actix_web::{
    http::{header, StatusCode},
    test, web, App,
};
use bamboo_agent_core::ToolSchema;
use bamboo_domain::{ActorDirectoryPort, Message, Session};
use bamboo_engine::model_config_helper::GOLD_CONFIG_METADATA_KEY;
use bamboo_engine::runtime::goal_state::{
    ensure_goal_state, read_goal_state, write_goal_state, GoalRuntimeStatus,
};
use bamboo_llm::{Config, LLMError, LLMProvider, LLMStream, ProviderRegistry};
use bamboo_memory::memory_store::MemoryStore;
use bamboo_server::{configure_routes, AppState};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Default)]
struct LocalProvider(AtomicUsize);

#[async_trait::async_trait]
impl LLMProvider for LocalProvider {
    async fn chat_stream(
        &self,
        _: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(LLMError::Auth("Stop after local admission".into()))
    }
}

fn saved_session(id: &str) -> Session {
    let mut session = Session::new(id, "model");
    session.title_generated = true;
    session
        .metadata
        .insert("provider".into(), "local-goal".into());
    session.set_last_run_status("completed");
    session
}

fn set_goal(session: &mut Session, objective: &str) {
    session.metadata.insert(
        GOLD_CONFIG_METADATA_KEY.into(),
        json!({"enabled":true,"auto_continue_enabled":true,"goal":objective}).to_string(),
    );
    let mut goal = ensure_goal_state(session, objective);
    goal.status = GoalRuntimeStatus::BudgetLimited;
    write_goal_state(session, goal);
    session.metadata_version += 1;
}

#[actix_web::test]
async fn explicit_goal_resume_honors_the_confirmed_session_etag() {
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(LocalProvider::default());
    let mut config = Config::from_data_dir(Some(home.path().into()));
    config.provider = "local-goal".into();
    let memory = config.memory_mut().get_or_insert_with(Default::default);
    memory.auto_dream_enabled = false;
    memory.gardener_enabled = false;
    memory.dedup_gardener_enabled = false;
    memory.ledger_distillation_enabled = false;
    let state = web::Data::new(
        AppState::new_with_provider_and_memory_store(
            home.path().into(),
            config,
            provider.clone(),
            MemoryStore::new(home.path().join("jiandu")),
        )
        .await
        .unwrap(),
    );
    state.provider_registry.replace_with(ProviderRegistry::new(
        std::collections::HashMap::from([(
            "local-goal".into(),
            provider.clone() as Arc<dyn LLMProvider>,
        )]),
        "local-goal".into(),
    ));
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;

    let id = "goal-revision";
    let detail = format!("/api/v1/sessions/{id}");
    let resume = format!("{detail}/goal/resume");
    let get = || test::TestRequest::get().uri(&detail).to_request();
    let mut session = saved_session(id);
    set_goal(&mut session, "Review draft A");
    state.storage.save_session(&session).await.unwrap();
    let original = test::call_service(&app, get()).await;
    assert_eq!(original.status(), StatusCode::OK);
    let confirmed = original
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(confirmed, "\"1\"");

    // A different client replaces A with an independently resumable B.
    set_goal(&mut session, "Review draft B");
    state.storage.save_session(&session).await.unwrap();
    let current = test::call_service(&app, get()).await;
    assert_eq!(current.status(), StatusCode::OK);
    let fresh = current
        .headers()
        .get(header::ETAG)
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(fresh, "\"2\"");
    let before = state.storage.load_session(id).await.unwrap().unwrap();
    let attempt = state
        .session_store
        .inspect_actor(id)
        .await
        .unwrap()
        .actor
        .current_attempt;
    for (tags, status) in [
        (vec![confirmed], StatusCode::PRECONDITION_FAILED),
        (vec!["W/\"2\""], StatusCode::BAD_REQUEST),
        (vec!["*"], StatusCode::BAD_REQUEST),
        (vec!["2"], StatusCode::BAD_REQUEST),
        (vec!["\"02\""], StatusCode::BAD_REQUEST),
        (vec!["\"+2\""], StatusCode::BAD_REQUEST),
        (vec!["\"2\", \"1\""], StatusCode::BAD_REQUEST),
        (vec![fresh, fresh], StatusCode::BAD_REQUEST),
        (vec![""], StatusCode::BAD_REQUEST),
    ] {
        let mut request = test::TestRequest::post().uri(&resume);
        for tag in &tags {
            request = request.append_header((header::IF_MATCH, *tag));
        }
        let result = test::call_service(&app, request.to_request()).await;
        assert_eq!(result.status(), status, "{tags:?}");
        if status == StatusCode::PRECONDITION_FAILED {
            assert_eq!(result.headers().get(header::ETAG).unwrap(), fresh);
            let body: Value = test::read_body_json(result).await;
            assert_eq!(body["current_version"], 2);
        }
    }
    let after = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(before).unwrap(),
        serde_json::to_value(after).unwrap()
    );
    assert_eq!(
        state
            .session_store
            .inspect_actor(id)
            .await
            .unwrap()
            .actor
            .current_attempt,
        attempt
    );
    assert!(!state.agent_runners.read().await.contains_key(id));
    assert!(state
        .session_inbox
        .inspect(id)
        .await
        .unwrap()
        .oldest_generation
        .is_none());
    assert_eq!(provider.0.load(Ordering::SeqCst), 0);

    // A matching ETag cannot override a disabled Goal.
    let mut disabled = saved_session("disabled-goal");
    set_goal(&mut disabled, "Hold draft C");
    disabled.metadata.insert(
        GOLD_CONFIG_METADATA_KEY.into(),
        json!({"enabled":true, "auto_continue_enabled":false, "goal":"Hold draft C"}).to_string(),
    );
    state.storage.save_session(&disabled).await.unwrap();
    let response = test::call_service(
        &app,
        test::TestRequest::post()
            .uri("/api/v1/sessions/disabled-goal/goal/resume")
            .insert_header((header::IF_MATCH, confirmed))
            .to_request(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(provider.0.load(Ordering::SeqCst), 0);

    for (id, tag) in [
        (id, Some(fresh)),
        ("unconditional-goal", None),
        ("slash-goal", None),
    ] {
        if tag.is_none() {
            let mut session = saved_session(id);
            set_goal(&mut session, "Review draft B");
            state.storage.save_session(&session).await.unwrap();
        }
        let mut request = if id == "slash-goal" {
            test::TestRequest::post()
                .uri("/api/v1/chat")
                .set_json(json!({"session_id":id, "message":"/goal resume", "model":"model"}))
        } else {
            test::TestRequest::post().uri(&format!("/api/v1/sessions/{id}/goal/resume"))
        };
        if let Some(tag) = tag {
            request = request.insert_header((header::IF_MATCH, tag));
        }
        let response = test::call_service(&app, request.to_request()).await;
        let status = response.status();
        let body: Value = test::read_body_json(response).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["goal_command"]["action"], "resume");
        let saved = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(read_goal_state(&saved).unwrap().objective, "Review draft B");
        assert_eq!(
            saved
                .messages
                .iter()
                .filter(|m| m
                    .metadata
                    .as_ref()
                    .is_some_and(|v| v["runtime_kind"] == "goal_recovery_resume"))
                .count(),
            1
        );
    }
}
