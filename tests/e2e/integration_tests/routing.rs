use super::*;

#[actix_web::test]
async fn test_full_api_routing() {
    let state = crate::e2e::common::create_test_app().await;

    let app = test::init_service(App::new().app_data(state).configure(agent_routes)).await;

    // Test health endpoint as basic connectivity check
    let req = test::TestRequest::get().uri("/api/v1/health").to_request();

    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());
}

#[actix_web::test]
async fn test_all_endpoints_respond() {
    let state = crate::e2e::common::create_test_app().await;

    let app = test::init_service(App::new().app_data(state).configure(agent_routes)).await;

    let session_id = uuid::Uuid::new_v4().to_string();

    for path in [
        format!("history/{session_id}"),
        format!("task/{session_id}"),
        format!("task/{session_id}/exists"),
        format!("respond/{session_id}/pending"),
    ] {
        let req = test::TestRequest::get()
            .uri(&format!("/api/v1/{path}"))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            actix_web::http::StatusCode::NOT_FOUND,
            "{path}"
        );
        let body: serde_json::Value = test::read_body_json(resp).await;
        assert_eq!(body["error"]["message"], "Session not found", "{path}");
    }
    for path in [
        "metrics/summary",
        "metrics/by-model",
        "metrics/sessions",
        "metrics/daily",
        "metrics/v2/summary",
        "metrics/v2/timeline",
        "mcp/servers",
        "mcp/tools",
    ] {
        let req = test::TestRequest::get()
            .uri(&format!("/api/v1/{path}"))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK, "{path}");
        let body: serde_json::Value = test::read_body_json(resp).await;
        match path {
            "metrics/summary" => assert_eq!(body["total_sessions"], 0),
            "metrics/v2/summary" => assert_eq!(body["chat"]["total_sessions"], 0),
            "mcp/servers" => assert!(body["servers"].is_array()),
            "mcp/tools" => assert!(body["tools"].is_array()),
            _ => assert!(body.is_array(), "{path}"),
        }
    }
}
