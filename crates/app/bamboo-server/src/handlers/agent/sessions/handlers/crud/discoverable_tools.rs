use actix_web::{http::StatusCode, web, HttpResponse, Result};
use bamboo_agent_core::Session;
use bamboo_domain::ResultContext;

use crate::app_state::AppState;
use crate::error::json_error;
use crate::handlers::agent::sessions::session_not_found;

use super::super::super::types::{ActivateDiscoverableToolsRequest, DiscoverableToolsResponse};

/// `GET /api/v1/sessions/{session_id}/discoverable-tools`
///
/// List all discoverable tools and indicate which ones are currently
/// activated for the session.
pub async fn list_discoverable_tools(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let session_id = path.into_inner();

    let session = match state.storage.load_session(&session_id).await {
        Ok(Some(s)) => s,
        Ok(None) => {
            return Ok(session_not_found(&session_id));
        }
        Err(error) => {
            return Ok(json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to load session: {error}"),
            ));
        }
    };

    let all_tools = bamboo_tools::exposure::list_discoverable_tools();
    let activated = bamboo_tools::exposure::activated_discoverable_tools(&session);

    let tools: Vec<_> = all_tools
        .into_iter()
        .map(|name| {
            serde_json::json!({
                "name": name,
                "activated": activated.contains(name),
            })
        })
        .collect();

    Ok(HttpResponse::Ok().json(DiscoverableToolsResponse {
        session_id,
        tools,
        activated: activated.into_iter().collect(),
    }))
}

/// `POST /api/v1/sessions/{session_id}/discoverable-tools`
///
/// Activate discoverable tools for the session.
pub async fn activate_discoverable_tools(
    state: web::Data<AppState>,
    path: web::Path<String>,
    req: web::Json<ActivateDiscoverableToolsRequest>,
) -> Result<HttpResponse> {
    update_discoverable_tools(&state, path.into_inner(), |session| {
        bamboo_tools::exposure::activate_discoverable_tools(session, &req.tools)
    })
    .await
}

/// `DELETE /api/v1/sessions/{session_id}/discoverable-tools`
///
/// Deactivate discoverable tools for the session.
pub async fn deactivate_discoverable_tools(
    state: web::Data<AppState>,
    path: web::Path<String>,
    req: web::Json<ActivateDiscoverableToolsRequest>,
) -> Result<HttpResponse> {
    update_discoverable_tools(&state, path.into_inner(), |session| {
        bamboo_tools::exposure::deactivate_discoverable_tools(session, &req.tools)
    })
    .await
}

async fn update_discoverable_tools(
    state: &AppState,
    session_id: String,
    update: impl FnOnce(&mut Session),
) -> Result<HttpResponse> {
    let Some(mut session) = state
        .storage
        .load_session(&session_id)
        .await
        .map_err_context(
            "Failed to load session",
            crate::error::json_internal_server_error,
        )?
    else {
        return Ok(session_not_found(&session_id));
    };

    update(&mut session);
    session.updated_at = chrono::Utc::now();

    state
        .persistence
        .merge_save_runtime(&mut session)
        .await
        .map_err_context(
            "Failed to save session",
            crate::error::json_internal_server_error,
        )?;

    let activated = bamboo_tools::exposure::activated_discoverable_tools(&session);
    state.sessions.insert(
        session_id.clone(),
        std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session)),
    );

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "session_id": session_id,
        "activated": activated,
    })))
}
