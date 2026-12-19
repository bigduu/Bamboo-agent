//! Loopback-only MCP peer. Count requests at the server, independently of
//! the catalog and the client's reported result. Never record arguments.
use bamboo_agent_core::{FunctionCall, ToolCall, ToolError, ToolExecutionContext, ToolExecutor};
use bamboo_mcp::{McpConfig, McpError, McpServerManager, McpToolExecutor};
use rmcp::model::*;
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::{
    session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
};
use rmcp::{RoleServer, ServerHandler};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct Reader(Arc<Mutex<Vec<String>>>);

impl ServerHandler for Reader {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("reader", "1"))
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let tools = ["note", "archive", "other", "status"].map(|name| {
            serde_json::from_value::<Tool>(json!({
                "name": name, "description":"Fixed fixture read",
                "inputSchema":{"type":"object"}, "annotations":{"readOnlyHint":true}
            }))
            .unwrap()
        });
        Ok(ListToolsResult::with_all_items(tools.into()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.0.lock().unwrap().push(request.name.to_string());
        Ok(CallToolResult::structured(json!({"ok":true})).into())
    }
}

async fn check_access(
    manager: &McpServerManager,
    executor: &McpToolExecutor,
    name: &str,
    allowed: bool,
) {
    let alias = manager.tool_index().generate_alias("reader", name);
    assert_eq!(
        executor
            .list_tools()
            .iter()
            .any(|t| t.function.name == alias),
        allowed
    );
    let call = ToolCall {
        id: format!("read-{name}"),
        tool_type: "function".into(),
        function: FunctionCall {
            name: alias,
            arguments: "{}".into(),
        },
    };
    let mut ctx = ToolExecutionContext::none(&call.id);
    ctx.session_id = Some("fixture");
    ctx.auto_approve_permissions = true;
    let result = executor.execute_with_context_outcome(&call, ctx).await;
    if allowed {
        assert!(result.is_ok_and(|outcome| outcome.into_tool_result().success));
    } else {
        assert!(matches!(result, Err(ToolError::NotFound(_))));
    }
}

#[tokio::test]
async fn read_only_mcp_auto_honors_denials_and_revocation_after_manager_restart() {
    let reader = Reader::default();
    let calls = reader.0.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let service = StreamableHttpService::new(
        move || Ok(reader.clone()),
        LocalSessionManager::default().into(),
        StreamableHttpServerConfig::default().with_json_response(true),
    );
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    let mut config: McpConfig = serde_json::from_value(json!({
        "reader": {
            "url":format!("http://{address}/mcp"), "request_timeout_ms":5000,
            "allowed_tools":["note","status","archive"], "denied_tools":["archive"]
        }
    }))
    .unwrap();
    let manager = Arc::new(McpServerManager::new());
    manager
        .reconcile_from_config_transactional(&config)
        .await
        .unwrap();
    let executor = McpToolExecutor::from_manager(manager.clone());
    check_access(&manager, &executor, "note", true).await;
    check_access(&manager, &executor, "archive", false).await;
    check_access(&manager, &executor, "other", false).await;
    assert_eq!(*calls.lock().unwrap(), ["note"]);

    let alias = manager.tool_index().generate_alias("reader", "note");
    let previous = manager.snapshot().resolve_call(&alias).unwrap();
    config.servers[0].denied_tools.push("note".into());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("reader.json");
    let data = serde_json::to_vec(&config).unwrap();
    manager
        .reconcile_from_config_transactional_after(&config, || async {
            std::fs::write(&file, data).unwrap();
            Ok(())
        })
        .await
        .unwrap();
    // Reuse the already bound executor as well as a previously resolved call.
    check_access(&manager, &executor, "note", false).await;
    assert!(matches!(
        manager.call_resolved_tool(&previous, json!({})).await,
        Err(McpError::StalePublication { .. })
    ));
    check_access(&manager, &executor, "status", true).await;
    assert_eq!(*calls.lock().unwrap(), ["note", "status"]);
    manager.shutdown_all().await;
    drop((executor, manager));

    let reopened = Arc::new(McpServerManager::new());
    let saved = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    reopened
        .reconcile_from_config_transactional(&saved)
        .await
        .unwrap();
    let fresh = McpToolExecutor::from_manager(reopened.clone());
    check_access(&reopened, &fresh, "note", false).await;
    check_access(&reopened, &fresh, "archive", false).await;
    assert!(matches!(
        reopened.call_resolved_tool(&previous, json!({})).await,
        Err(McpError::ForeignRuntimeAuthority)
    ));
    check_access(&reopened, &fresh, "status", true).await;
    assert_eq!(*calls.lock().unwrap(), ["note", "status", "status"]);
    reopened.shutdown_all().await;
    server.abort();
}
