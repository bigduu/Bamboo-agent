//! Session management endpoints (V2 index-backed).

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
pub(super) use handlers::{owner_authorized, process_busy};
pub use types::{
    ActivateDiscoverableToolsRequest, CleanupRequest, CopySessionResponse, CreateSessionRequest,
    CreateSessionResponse, DiscoverableToolsResponse, GetSessionResponse, ListSessionsResponse,
    PatchSessionRequest, RunningSessionEntry, RunningSessionsResponse, SessionActivity,
    SessionCreateOperationError, SessionCreateOperationResponse, SessionCreateOperationStatus,
    SessionSummary, SessionSystemPromptResponse,
};

pub(super) fn session_not_found(session_id: &str) -> actix_web::HttpResponse {
    actix_web::HttpResponse::NotFound().json(serde_json::json!({
        "error": crate::error::error_value("Session not found"),
        "session_id": session_id,
    }))
}

#[cfg(test)]
mod tests;
