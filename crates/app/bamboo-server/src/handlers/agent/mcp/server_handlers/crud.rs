use actix_web::{web, HttpResponse, Responder};

use crate::app_state::AppState;

use super::super::api_types::ServerRequest;
use super::super::mutation_error_response;

/// Adds a new MCP server
///
/// # HTTP Route
/// `POST /mcp/servers`
pub async fn add_server(
    state: web::Data<AppState>,
    req: web::Json<ServerRequest>,
) -> impl Responder {
    save_server(state, None, req.into_inner()).await
}

pub async fn update_server(
    state: web::Data<AppState>,
    path: web::Path<String>,
    req: web::Json<ServerRequest>,
) -> impl Responder {
    save_server(state, Some(path.into_inner()), req.into_inner()).await
}

async fn save_server(
    state: web::Data<AppState>,
    id: Option<String>,
    request: ServerRequest,
) -> HttpResponse {
    let (mut config, changes) = match request {
        ServerRequest::Managed {
            config,
            credential_changes,
        } => (config, Some(credential_changes)),
        ServerRequest::Internal(config) => (config, None),
        ServerRequest::Mainstream(flat) => match flat.into_internal(id.clone()) {
            Ok(config) => (config, None),
            Err(error) => {
                return HttpResponse::BadRequest()
                    .json(serde_json::json!({ "error": crate::error::error_value(error) }))
            }
        },
    };
    let updating = id.is_some();
    if let Some(id) = id {
        config.id = id;
    }
    let server_id = config.id.clone();
    let force_restart = std::collections::BTreeSet::from([server_id.clone()]);
    if let Err(error) = state
        .update_legacy_mcp_config(force_restart, move |mcp| {
            let existing = mcp.servers.iter_mut().find(|server| server.id == config.id);
            if let Some(changes) = changes {
                changes.apply(&mut config, existing.as_deref())?;
            }
            if let Some(slot) = existing {
                *slot = config;
            } else {
                mcp.servers.push(config);
            }
            Ok(())
        })
        .await
    {
        return mutation_error_response(error);
    }
    let (mut response, message) = if updating {
        (HttpResponse::Ok(), "Server updated")
    } else {
        (HttpResponse::Created(), "Server saved")
    };
    response.json(serde_json::json!({ "message": message, "server_id": server_id }))
}

/// Deletes an MCP server (stops and removes it)
///
/// # HTTP Route
/// `DELETE /mcp/servers/{server_id}`
pub async fn delete_server(state: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let server_id = path.into_inner();

    let response_server_id = server_id.clone();
    if let Err(error) = state
        .update_legacy_mcp_config(std::collections::BTreeSet::new(), move |mcp| {
            mcp.servers.retain(|server| server.id != server_id);
            Ok(())
        })
        .await
    {
        return mutation_error_response(error);
    }

    HttpResponse::Ok().json(serde_json::json!({
        "message": "Server removed",
        "server_id": response_server_id
    }))
}
