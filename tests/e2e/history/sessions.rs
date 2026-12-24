use super::*;
use crate::e2e::common::create_test_app;

#[actix_web::test]
async fn test_history_with_multiple_sessions() {
    let state = create_test_app().await;
    for _ in 0..3 {
        let id = uuid::Uuid::new_v4().to_string();
        let req = test::TestRequest::get().uri(&format!("/api/v1/history/{id}"));
        let body = crate::e2e::common::expect_missing_session(state.clone(), req).await;
        assert_eq!(body["session_id"], id);
    }
}
