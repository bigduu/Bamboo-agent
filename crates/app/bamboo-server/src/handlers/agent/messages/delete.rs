use actix_web::{web, HttpResponse, Result};

use super::shared::{commit_message_change, editable_session, missing_message};
use crate::app_state::AppState;

/// `DELETE /api/v1/sessions/{session_id}/messages/{message_id}`
pub async fn delete_message(
    state: web::Data<AppState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (session_id, message_id) = path.into_inner();

    let mut session = match editable_session(&state, &session_id).await? {
        Ok(session) => session,
        Err(response) => return Ok(*response),
    };

    let before = session.messages.len();
    session.messages.retain(|message| message.id != message_id);

    if before == session.messages.len() {
        return Ok(missing_message(&session_id, &message_id));
    }

    commit_message_change(&state, &session_id, &message_id, session).await
}
