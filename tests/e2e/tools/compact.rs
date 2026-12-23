use super::*;

#[actix_web::test]
async fn compact_context_tool_endpoint_responds() {
    reject_bad_parameters(json!({
        "tool_name": "compact_context",
        "parameters": {}
    }))
    .await;
    let result = successful_tool(json!({"tool_name":"compact_context","parameters":[]})).await;
    assert!(result["result"]
        .as_str()
        .unwrap()
        .starts_with("Context compression requested."));
}

#[actix_web::test]
async fn compact_context_tool_with_instructions_endpoint_responds() {
    reject_bad_parameters(json!({
        "tool_name": "compact_context",
        "parameters": {
            "instructions": "Preserve all variable names"
        }
    }))
    .await;
    let result = successful_tool(json!({
        "tool_name": "compact_context",
        "parameters": [{"name":"instructions","value":"Preserve all variable names"}]
    }))
    .await;
    assert!(result["result"].as_str().unwrap().starts_with(
        "Context compression requested with instructions: Preserve all variable names."
    ));
}

#[actix_web::test]
async fn compact_context_tool_schema_and_name() {
    use bamboo_agent_core::tools::Tool;
    let tool = bamboo_server::server_tools::CompactContextTool;
    assert_eq!(tool.name(), "compact_context");
    let schema = tool.parameters_schema();
    assert!(schema
        .get("properties")
        .unwrap()
        .get("instructions")
        .is_some());
}
