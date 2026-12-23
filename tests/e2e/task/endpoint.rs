use super::*;
use crate::e2e::common::create_test_app;

#[actix_web::test]
async fn test_get_task_list_endpoint() {
    let state = create_test_app().await;
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::get().uri(&format!("/api/v1/task/{id}"));
    crate::e2e::common::expect_missing_session(state.clone(), req).await;
}

#[actix_web::test]
async fn test_has_task_list_endpoint() {
    let state = create_test_app().await;
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::get().uri(&format!("/api/v1/task/{id}/exists"));
    crate::e2e::common::expect_missing_session(state.clone(), req).await;
}
