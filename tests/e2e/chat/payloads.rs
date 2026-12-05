use super::*;
use actix_web::http::StatusCode;

#[actix_web::test]
async fn chat_accepts_execution_options_and_returns_a_turn_receipt() {
    let (_data, state) = chat_state().await;
    let app = test::init_service(App::new().app_data(state).configure(agent_routes)).await;
    let session_id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::post()
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .uri("/api/v1/chat")
        .set_json(json!({
            "message": "Hello", "message_id": "first-message", "session_id": session_id,
            "model":"seed-model", "execution":{"no_human_approver":true}
        }))
        .to_request();
    let receipt: serde_json::Value = test::call_and_read_body_json(&app, req).await;
    assert_eq!(receipt["session_id"], session_id, "{receipt}");
    assert_eq!(receipt["status"], "started", "{receipt}");
    assert_eq!(receipt["message_id"], "first-message");
    assert!(receipt["run_id"].is_string());
    assert!(receipt["stream_url"].is_string());
}

#[actix_web::test]
async fn chat_rejects_empty_or_ambiguous_submissions() {
    let (_data, state) = chat_state().await;
    let app = test::init_service(App::new().app_data(state).configure(agent_routes)).await;
    let req = test::TestRequest::post().uri("/api/v1/chat").to_request();
    assert!(test::call_service(&app, req)
        .await
        .status()
        .is_client_error());
    let req = test::TestRequest::post()
        .uri("/api/v1/chat")
        .set_json(json!({
            "action":"resume","session_id":"one","message":"a new turn"
        }))
        .to_request();
    assert_eq!(
        test::call_service(&app, req).await.status(),
        StatusCode::BAD_REQUEST
    );
}

#[actix_web::test]
async fn retired_execute_post_paths_are_absent_from_the_host() {
    let (_data, state) = chat_state().await;
    let app = test::init_service(App::new().app_data(state).configure(agent_routes)).await;
    for path in ["/api/v1/execute/one", "/api/v1/sessions/one/execute"] {
        let req = test::TestRequest::post()
            .uri(path)
            .set_json(json!({}))
            .to_request();
        assert_eq!(
            test::call_service(&app, req).await.status(),
            StatusCode::NOT_FOUND,
            "{path}"
        );
    }
}
