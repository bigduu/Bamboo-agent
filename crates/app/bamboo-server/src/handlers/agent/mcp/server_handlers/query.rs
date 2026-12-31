use actix_web::{http::StatusCode, web, HttpResponse, Responder};

use crate::app_state::AppState;
use crate::error::json_error;

use super::super::api_types::{to_api_config, McpServerApiRecord, ServerListResponse};

/// Lists all MCP servers and their status
///
/// # HTTP Route
/// `GET /mcp/servers`
pub async fn list_servers(state: web::Data<AppState>) -> impl Responder {
    let configured = state.config.read().await.mcp.servers.clone();
    let snapshot = state.mcp_manager.snapshot();
    let servers = configured
        .iter()
        .map(|server| server_record(server, &snapshot))
        .collect();

    HttpResponse::Ok().json(ServerListResponse { servers })
}

/// Gets details of a specific MCP server
///
/// # HTTP Route
/// `GET /mcp/servers/{server_id}`
pub async fn get_server(state: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let server_id = path.into_inner();

    let Some(server_cfg) = state
        .config
        .read()
        .await
        .mcp
        .servers
        .iter()
        .find(|server| server.id == server_id)
        .cloned()
    else {
        return json_error(
            StatusCode::NOT_FOUND,
            format!("Server '{}' not found", server_id),
        );
    };

    HttpResponse::Ok().json(server_record(&server_cfg, &state.mcp_manager.snapshot()))
}

fn server_record(
    server_cfg: &bamboo_mcp::McpServerConfig,
    snapshot: &bamboo_mcp::McpRuntimeSnapshot,
) -> McpServerApiRecord {
    let runtime = snapshot.server_info(&server_cfg.id).unwrap_or_default();
    McpServerApiRecord {
        id: server_cfg.id.clone(),
        name: server_cfg.name.clone(),
        enabled: server_cfg.enabled,
        status: runtime.status.to_string(),
        tool_count: runtime.tool_count,
        last_error: runtime.last_error.clone(),
        restart_count: runtime.restart_count,
        config: to_api_config(server_cfg),
        runtime,
    }
}

#[cfg(test)]
mod tests {
    use crate::test_http::TestApp as _;
    use actix_web::{http::StatusCode, test};
    use serde_json::Value;
    use tempfile::tempdir;

    use crate::routes::configure_routes;
    use crate::AppState;

    /// `GET /api/v1/mcp/servers/{id}` for an unknown server must use the
    /// canonical nested error envelope (`{"error": {"message", "type"}}`),
    /// not the old flat `{"error": "<string>"}` shape. #251/#507.
    #[actix_web::test]
    async fn get_server_not_found_uses_canonical_error_envelope() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = AppState::test_data(temp_dir.path()).await;
        let app = crate::test_http::app(state.clone(), configure_routes).await;

        let resp = app.get("/api/v1/mcp/servers/does-not-exist").await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body["error"]["type"], "api_error");
        assert_eq!(
            body["error"]["message"],
            "Server 'does-not-exist' not found"
        );
    }
}
