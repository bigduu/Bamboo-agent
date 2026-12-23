use super::*;

#[actix_web::test]
async fn archive_context_tool_endpoint_responds() {
    reject_bad_parameters(json!({
        "tool_name": "archive_context",
        "parameters": {}
    }))
    .await;
    let req = test::TestRequest::post()
        .uri(EXECUTE)
        .set_json(json!({"tool_name":"archive_context","parameters":[]}));
    let body = request_json(create_test_app().await, req, StatusCode::BAD_REQUEST).await;
    assert!(body["error"]["message"]
        .as_str()
        .unwrap()
        .contains("'archive_context' is lifecycle-only"));
}

#[actix_web::test]
async fn archive_context_schema_has_no_instruction_field() {
    use bamboo_agent_core::tools::Tool;

    let tool = bamboo_server::server_tools::ArchiveContextTool;
    assert_eq!(tool.name(), "archive_context");
    let schema = tool.parameters_schema();
    assert_eq!(schema["properties"], json!({}));
    assert_eq!(schema["additionalProperties"], false);
}
