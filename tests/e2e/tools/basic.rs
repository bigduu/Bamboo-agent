use super::*;

#[actix_web::test]
async fn test_execute_tool_endpoint_exists() {
    let inner = successful_tool(json!({
        "tool_name": "GetFileInfo",
        "parameters": [{"name":"path","value":"."}]
    }))
    .await;
    let info: Value = serde_json::from_str(inner["result"].as_str().unwrap()).unwrap();
    assert_eq!(info["exists"], true);
}

#[actix_web::test]
async fn test_execute_tool_with_valid_input() {
    let inner = successful_tool(json!({
        "tool_name": "GetFileInfo",
        "parameters": [{"name":"path","value":"."}],
        "session_id": "test-session"
    }))
    .await;
    let info: Value = serde_json::from_str(inner["result"].as_str().unwrap()).unwrap();
    assert_eq!(info["is_dir"], true);
}

#[actix_web::test]
async fn test_execute_tool_requires_body() {
    request_body(
        create_test_app().await,
        test::TestRequest::post().uri(EXECUTE),
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
    )
    .await;
}

#[actix_web::test]
async fn test_execute_tool_with_invalid_tool_name() {
    let req = test::TestRequest::post().uri(EXECUTE).set_json(json!({
        "tool_name": "nonexistent_tool",
        "parameters": []
    }));
    let body = request_json(create_test_app().await, req, StatusCode::NOT_FOUND).await;
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("Tool 'nonexistent_tool' not found"));
}

#[actix_web::test]
async fn test_execute_tool_with_missing_required_parameter() {
    let req = test::TestRequest::post().uri(EXECUTE).set_json(json!({
        "tool_name": "read_file",
        "parameters": []
    }));
    let body = request_json(create_test_app().await, req, StatusCode::BAD_REQUEST).await;
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("missing field `file_path`"));
}

#[actix_web::test]
async fn test_execute_tool_with_json_parameter() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("listed.txt"), "demo").unwrap();
    let inner = successful_tool(json!({"tool_name":"list_directory","parameters":[
     {"name":"path","value":dir.path().to_str().unwrap()},{"name":"recursive","value":"false"}
    ]}))
    .await;
    let listing = inner["result"].as_str().unwrap();
    assert_eq!(listing.lines().count(), 1);
    assert!(listing.trim().ends_with("listed.txt"));
}

#[actix_web::test]
async fn test_execute_tool_response_format() {
    let inner = successful_tool(json!({
        "tool_name": "GetFileInfo",
        "parameters": [{"name":"path","value":"."}],
        "session_id": "test-session"
    }))
    .await;
    assert_eq!(inner["display_preference"], "json");
}
