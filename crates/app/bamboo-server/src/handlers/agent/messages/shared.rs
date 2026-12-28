use actix_web::{HttpResponse, Result};
use chrono::Utc;

use bamboo_agent_core::Session;

use crate::app_state::{AgentStatus, AppState};
use crate::error::{error_value, json_internal_server_error, ResponseResult};

// Storage failures propagate to Actix. Missing and busy sessions return
// an ordinary HTTP response with the session id.
pub(super) async fn editable_session(
    state: &AppState,
    session_id: &str,
) -> Result<ResponseResult<Session>> {
    let running = state
        .agent_runners
        .read()
        .await
        .get(session_id)
        .is_some_and(|runner| matches!(runner.status, AgentStatus::Running));
    if running {
        return Ok(Err(HttpResponse::Conflict()
            .json(serde_json::json!({
                "error": error_value("Session is currently running"),
                "session_id": session_id,
            }))
            .into()));
    }
    let session = state
        .storage
        .load_session(session_id)
        .await
        .map_err(|e| json_internal_server_error(format!("Failed to load session: {e}")))?;
    Ok(session.ok_or_else(|| {
        HttpResponse::NotFound()
            .json(serde_json::json!({
                "error": error_value("Session not found"),
                "session_id": session_id,
            }))
            .into()
    }))
}

pub(super) fn missing_message(session_id: &str, message_id: &str) -> HttpResponse {
    HttpResponse::NotFound().json(serde_json::json!({
        "error": error_value("Message not found"),
        "session_id": session_id,
        "message_id": message_id,
    }))
}

pub(super) async fn commit_message_change(
    state: &AppState,
    session_id: &str,
    message_id: &str,
    mut session: Session,
) -> Result<HttpResponse> {
    session.clear_derived_context_state();
    let count = session.messages.len();
    save_and_cache_session(state, session_id, session).await?;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "success": true,
        "session_id": session_id,
        "message_id": message_id,
        "message_count": count,
    })))
}

pub(super) async fn save_and_cache_session(
    state: &AppState,
    session_id: &str,
    mut session: Session,
) -> Result<()> {
    session.updated_at = Utc::now();
    state
        .persistence
        .merge_save_runtime(&mut session)
        .await
        .map_err(|e| json_internal_server_error(format!("Failed to save session: {e}")))?;

    state.sessions.insert(
        session_id.to_string(),
        std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session)),
    );
    Ok(())
}
