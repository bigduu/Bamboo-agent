use super::*;

#[actix_web::test]
async fn test_mcp_connect_server() {
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::post().uri(&format!("/api/v1/mcp/servers/{id}/connect"));
    assert_unknown_server(req, &id).await;
}

#[actix_web::test]
async fn test_mcp_disconnect_server() {
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::post().uri(&format!("/api/v1/mcp/servers/{id}/disconnect"));
    assert_unknown_server(req, &id).await;
}

#[actix_web::test]
async fn test_mcp_refresh_tools() {
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::post().uri(&format!("/api/v1/mcp/servers/{id}/refresh"));
    // The refresh handler currently wraps manager failures as internal errors.
    let body = request_json(
        create_test_app().await,
        req,
        StatusCode::INTERNAL_SERVER_ERROR,
    )
    .await;
    assert_eq!(
        body["error"]["message"],
        format!("Failed to refresh tools: Server not found: {id}")
    );
}

#[actix_web::test]
async fn test_mcp_get_server_tools() {
    let id = uuid::Uuid::new_v4().to_string();
    let req = test::TestRequest::get().uri(&format!("/api/v1/mcp/servers/{id}/tools"));
    assert_unknown_server(req, &id).await;
}
