use super::*;
use crate::e2e::common::create_test_app;

#[actix_web::test]
async fn test_stop_multiple_sessions() {
    let state = create_test_app().await;
    for _ in 0..3 {
        let id = uuid::Uuid::new_v4().to_string();
        let req = test::TestRequest::post().uri(&format!("/api/v1/stop/{id}"));
        let body = crate::e2e::common::request_json(
            state.clone(),
            req,
            actix_web::http::StatusCode::NOT_FOUND,
        )
        .await;
        assert_eq!(body["success"], false);
        assert_eq!(body["message"], "No active agent execution found");
    }
}
