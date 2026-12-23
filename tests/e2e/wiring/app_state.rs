use super::*;

#[actix_web::test]
async fn test_anthropic_messages_does_not_require_extra_app_state() {
    let state = crate::e2e::common::create_test_app().await;
    let app = test::init_service(App::new().app_data(state).configure(configure_routes)).await;

    // Missing JSON must reach the extractor. An unregistered route would return 404.
    // If state wiring is broken (missing/wrong Data type), Actix returns 500.
    let req = test::TestRequest::post()
        .uri("/anthropic/v1/messages")
        .to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(
        resp.status(),
        actix_web::http::StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
}

#[actix_web::test]
async fn test_openai_chat_completions_does_not_require_extra_app_state() {
    let state = crate::e2e::common::create_test_app().await;
    let app = test::init_service(App::new().app_data(state).configure(configure_routes)).await;

    let req = test::TestRequest::post()
        .uri("/openai/v1/chat/completions")
        .to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(
        resp.status(),
        actix_web::http::StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
}
