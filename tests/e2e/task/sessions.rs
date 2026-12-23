use super::*;
use crate::e2e::common::create_test_app;

#[actix_web::test]
async fn test_task_endpoints_with_different_sessions() {
    let state = create_test_app().await;
    for _ in 0..3 {
        let id = uuid::Uuid::new_v4().to_string();
        let req = test::TestRequest::get().uri(&format!("/api/v1/task/{id}"));
        crate::e2e::common::expect_missing_session(state.clone(), req).await;
        let req = test::TestRequest::get().uri(&format!("/api/v1/task/{id}/exists"));
        crate::e2e::common::expect_missing_session(state.clone(), req).await;
    }
}
