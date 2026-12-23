use super::*;
use crate::e2e::common::create_test_app;

#[actix_web::test]
async fn test_events_endpoint_exists() {
    let state = create_test_app().await;
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::get().uri(&format!("/api/v1/events/{id}"));
    let body = crate::e2e::common::expect_missing_session(state.clone(), req).await;
    assert_eq!(body["session_id"], id);
}

#[actix_web::test]
async fn test_events_content_type() {
    let state = create_test_app().await;
    let id = uuid::Uuid::new_v4().to_string();
    let mut session = Session::new(id.clone(), "test-model");
    session.add_message(Message::user("hi"));
    session.add_message(Message::assistant("hello", None));
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state)
            .configure(bamboo_agent::server::configure_routes),
    )
    .await;
    let req = test::TestRequest::get()
        .uri(&format!("/api/v1/events/{id}"))
        .to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
    assert!(resp
        .headers()
        .get(actix_web::http::header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("text/event-stream"));
}

#[actix_web::test]
async fn test_events_with_different_sessions() {
    let state = create_test_app().await;
    for _ in 0..3 {
        let id = uuid::Uuid::new_v4().to_string();
        let req = test::TestRequest::get().uri(&format!("/api/v1/events/{id}"));
        let body = crate::e2e::common::expect_missing_session(state.clone(), req).await;
        assert_eq!(body["session_id"], id);
    }
}
