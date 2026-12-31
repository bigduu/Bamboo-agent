use crate::error::json_error;
use actix_web::{http::StatusCode, web, HttpResponse, Responder};

use crate::app_state::{AppState, McpEditor};

use super::super::mutation_error_response;

/// Connects/reconnects to an MCP server
///
/// # HTTP Route
/// `POST /mcp/servers/{server_id}/connect`
pub async fn connect_server(state: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let server_id = path.into_inner();

    let editor = McpEditor::from(state.get_ref());
    if let Err(error) = editor.connect(&server_id).await {
        return mutation_error_response(error);
    }

    let snapshot = editor.mcp_manager.snapshot();
    let info = snapshot.server_info(&server_id).unwrap_or_default();
    let message = if info.status == bamboo_mcp::ServerStatus::Ready {
        "Server connected"
    } else {
        "Server configured but not ready. Check MCP status"
    };
    HttpResponse::Ok().json(serde_json::json!({
        "message": message,
        "server_id": server_id,
        "status": info.status,
        "tool_count": info.tool_count
    }))
}

/// Disconnects an MCP server
///
/// # HTTP Route
/// `POST /mcp/servers/{server_id}/disconnect`
pub async fn disconnect_server(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> impl Responder {
    let server_id = path.into_inner();

    let response_server_id = server_id.clone();
    if let Err(error) = state
        .update_legacy_mcp_config(std::collections::BTreeSet::new(), move |mcp| {
            let Some(cfg) = mcp.servers.iter_mut().find(|server| server.id == server_id) else {
                return Err(crate::error::AppError::NotFound(format!(
                    "Server '{}'",
                    server_id
                )));
            };
            cfg.enabled = false;
            Ok(())
        })
        .await
    {
        return mutation_error_response(error);
    }

    HttpResponse::Ok().json(serde_json::json!({
        "message": "Server disconnected",
        "server_id": response_server_id
    }))
}

/// Refreshes tools from an MCP server
///
/// # HTTP Route
/// `POST /mcp/servers/{server_id}/refresh`
pub async fn refresh_tools(state: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let server_id = path.into_inner();

    match state.mcp_manager.refresh_tools(&server_id).await {
        Ok(_) => {
            let tool_count = state
                .mcp_manager
                .get_server_info(&server_id)
                .map(|info| info.tool_count)
                .unwrap_or(0);

            HttpResponse::Ok().json(serde_json::json!({
                "message": "Tools refreshed",
                "server_id": server_id,
                "tool_count": tool_count
            }))
        }
        Err(e) => json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Failed to refresh tools: {}", e),
        ),
    }
}
