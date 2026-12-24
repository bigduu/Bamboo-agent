use super::*;

#[actix_web::test]
async fn test_get_available_tools_endpoint() {
    let state = crate::e2e::common::create_test_app().await;

    let app = test::init_service(App::new().app_data(state).route(
        "/v1/skills/available-tools",
        web::get().to(skill::get_available_tools),
    ))
    .await;

    let req = test::TestRequest::get()
        .uri("/v1/skills/available-tools")
        .to_request();

    let resp = test::call_service(&app, req).await;

    assert!(resp.status().is_success());

    let body = test::read_body(resp).await;
    let result: serde_json::Value =
        serde_json::from_slice(&body).expect("Response should be valid JSON");

    // Should have tools array
    assert!(result.is_object());
    assert!(result.get("tools").is_some());
    assert!(result["tools"].is_array());
}

#[actix_web::test]
async fn test_get_filtered_tools_endpoint() {
    let state = crate::e2e::common::create_test_app().await;

    let app = test::init_service(App::new().app_data(state).route(
        "/v1/skills/filtered-tools",
        web::get().to(skill::get_filtered_tools),
    ))
    .await;

    let req = test::TestRequest::get()
        .uri("/v1/skills/filtered-tools")
        .to_request();

    let resp = test::call_service(&app, req).await;

    assert!(resp.status().is_success());

    let body = test::read_body(resp).await;
    let result: serde_json::Value =
        serde_json::from_slice(&body).expect("Response should be valid JSON");

    // Should have tools array
    assert!(result.is_object());
    assert!(result.get("tools").is_some());
    assert!(result["tools"].is_array());
}

async fn assert_filtered_tools_alias(key: &str, id: &str) {
    use bamboo_skills::runtime_metadata::{
        SKILL_RUNTIME_ACTIVATION_GENERATION_KEY, SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY,
        SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY,
    };

    let state = crate::e2e::common::create_test_app().await;
    let app = test::init_service(App::new().app_data(state.clone()).route(
        "/v1/skills/filtered-tools",
        web::get().to(skill::get_filtered_tools),
    ))
    .await;
    let uri = format!("/v1/skills/filtered-tools?{key}={id}");
    let request = || test::TestRequest::get().uri(&uri).to_request();
    let resp = test::call_service(&app, request()).await;
    assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
    let body: serde_json::Value = test::read_body_json(resp).await;
    assert!(body["tools"].is_array());

    // Ignoring the query key would still return the default tools after this save.
    let mut session = bamboo_agent_core::Session::new(id, "model");
    for (field, value) in [
        (SKILL_RUNTIME_ACTIVATION_GENERATION_KEY, "42"),
        (
            SKILL_RUNTIME_SELECTED_SKILL_REVISIONS_KEY,
            r#"{"review":9}"#,
        ),
        (SKILL_RUNTIME_SELECTED_SKILL_IDS_KEY, r#"["review"]"#),
    ] {
        session.metadata.insert(field.to_owned(), value.to_owned());
    }
    state.storage.save_session(&session).await.unwrap();
    let resp = test::call_service(&app, request()).await;
    assert_eq!(resp.status(), actix_web::http::StatusCode::BAD_REQUEST);
    let body: serde_json::Value = test::read_body_json(resp).await;
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("retry as a new activation"));
}

#[actix_web::test]
async fn test_get_filtered_tools_with_chat_id() {
    assert_filtered_tools_alias("chat_id", "test-chat-123").await;
}

#[actix_web::test]
async fn test_get_filtered_tools_with_session_id() {
    assert_filtered_tools_alias("session_id", "test-session-123").await;
}
