use actix_web::{http::StatusCode, web, HttpResponse, Responder};
use bamboo_mcp::McpRuntimeSnapshot;

use super::api_types::{ToolInfo, ToolListResponse};
use crate::app_state::AppState;
use crate::error::json_error;

/// Lists all MCP tools from all servers
///
/// # HTTP Route
/// `GET /mcp/tools`
pub async fn list_tools(state: web::Data<AppState>) -> impl Responder {
    tool_list_response(&state.mcp_manager.snapshot(), None)
}

/// Lists tools for a specific MCP server
///
/// # HTTP Route
/// `GET /mcp/servers/{server_id}/tools`
pub async fn get_server_tools(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> impl Responder {
    let server_id = path.into_inner();
    let snapshot = state.mcp_manager.snapshot();

    if snapshot.server_info(&server_id).is_none() {
        return json_error(
            StatusCode::NOT_FOUND,
            format!("Server '{}' not found", server_id),
        );
    }
    tool_list_response(&snapshot, Some(&server_id))
}

fn tool_list_response(snapshot: &McpRuntimeSnapshot, server_id: Option<&str>) -> HttpResponse {
    let tools = snapshot
        .aliases()
        .into_iter()
        .filter(|alias| server_id.is_none_or(|id| alias.server_id == id))
        .filter_map(|alias| {
            let tool = snapshot.tool(&alias.server_id, &alias.original_name)?;
            Some(ToolInfo {
                alias: alias.alias,
                server_id: alias.server_id,
                original_name: alias.original_name,
                description: tool.description,
                parameters: tool.parameters,
            })
        })
        .collect();

    HttpResponse::Ok().json(ToolListResponse { tools })
}
