use super::*;
use crate::e2e::common::create_test_app;

#[actix_web::test]
async fn test_delete_nonexistent_session() {
    let state = create_test_app().await;
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::delete().uri(&format!("/api/v1/sessions/{id}"));
    crate::e2e::common::expect_missing_session(state.clone(), req).await;
}
