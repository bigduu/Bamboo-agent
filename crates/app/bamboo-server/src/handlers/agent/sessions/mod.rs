//! Session management endpoints (V2 index-backed).

use crate::app_state::{AgentStatus, AppState};
use actix_web::{http::StatusCode, web, HttpMessage, HttpRequest, HttpResponse};

pub(crate) mod content_search;
pub(crate) mod file_preview;
mod handlers;
mod types;

pub(crate) const PROJECT_CATEGORY_LIST_FEATURE: &str = "sessions.project_category_list.v1";
pub(crate) const CONTENT_SEARCH_FEATURE: &str = "sessions.content_search.v1";

pub(crate) use handlers::spawn_automatic_session_archive;
pub(crate) use handlers::Reviews;
pub use handlers::{
    activate_discoverable_tools, archive_session, cancel_session_compaction, cancel_summary_review,
    cleanup_sessions, clear_session, compact_session, copy_session, create_session,
    deactivate_discoverable_tools, fork_session, get_attachment, get_compaction_history,
    get_session, get_session_compaction, get_session_create_operation, get_system_prompt_snapshot,
    inspect_session_version_migration, list_discoverable_tools, list_sessions,
    migrate_session_version, patch_session, preview_session_archives, recover_root_mode,
    regenerate_session_title, respond_to_compaction, restore_session_archive, run_project_dream,
    running_sessions_snapshot, select_root_mode, start_summary_review, summary_review_status,
    update_compaction_history,
};
pub use types::{
    ActivateDiscoverableToolsRequest, CleanupRequest, CopySessionResponse, CreateSessionRequest,
    CreateSessionResponse, DiscoverableToolsResponse, GetSessionResponse, ListSessionsResponse,
    PatchSessionRequest, RunningSessionEntry, RunningSessionsResponse, SessionActivity,
    SessionCreateOperationError, SessionCreateOperationResponse, SessionCreateOperationStatus,
    SessionSummary, SessionSystemPromptResponse,
};

pub(super) async fn process_busy(state: &AppState, id: &str) -> bool {
    if crate::handlers::agent::events::execute_startup_is_in_flight(state, id) {
        return true;
    }
    let runner = state.agent_runners.read().await.get(id).cloned();
    match runner {
        Some(runner) => {
            matches!(runner.status, AgentStatus::Pending | AgentStatus::Running)
                || runner.root_reset_admission_reserved()
                || state
                    .session_activation_router
                    .owns_run(id, &runner.run_id)
                    .await
        }
        None => false,
    }
}

pub(super) async fn owner_authorized(state: &web::Data<AppState>, request: &HttpRequest) -> bool {
    // Worker middleware may remove the original header after verifying it.
    // Its retained run context must never become Host-owner access on loopback.
    if request
        .extensions()
        .get::<crate::codex_run_tokens::CodexRunAuthContext>()
        .is_some()
    {
        return false;
    }
    crate::handlers::agent::actor_snapshot::host_owner_authorized(state, request).await
}

pub(super) async fn require_owner(
    state: &web::Data<AppState>,
    request: &HttpRequest,
) -> Result<(), HttpResponse> {
    if owner_authorized(state, request).await {
        Ok(())
    } else {
        Err(crate::error::json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        ))
    }
}

pub(super) fn session_not_found(session_id: &str) -> HttpResponse {
    HttpResponse::NotFound().json(crate::error::session_error_body(
        "Session not found",
        session_id,
    ))
}

#[cfg(test)]
mod tests;
