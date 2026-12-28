use actix_web::{http::StatusCode, HttpResponse};

mod copy;
mod create;
mod discoverable_tools;
mod patch;
mod query;
mod regenerate_title;
mod root_mode;
mod running;
mod running_snapshot;
mod system_prompt;
mod version_migration;

#[cfg(test)]
mod tests;

pub use copy::{copy_session, fork_session};
pub use create::{create_session, get_session_create_operation};
pub use discoverable_tools::{
    activate_discoverable_tools, deactivate_discoverable_tools, list_discoverable_tools,
};
pub use patch::patch_session;
pub use query::{get_session, list_sessions};
pub use regenerate_title::regenerate_session_title;
pub use root_mode::{recover_root_mode, select_root_mode};
pub use running_snapshot::running_sessions_snapshot;
pub use system_prompt::get_system_prompt_snapshot;
pub use version_migration::{inspect_session_version_migration, migrate_session_version};
pub(in crate::handlers::agent) use version_migration::{owner_authorized, process_busy};

fn operation_error(status: StatusCode, code: &str, message: &str) -> HttpResponse {
    HttpResponse::build(status)
        .insert_header(("Cache-Control", "no-store"))
        .json(serde_json::json!({
            "error": { "type": "api_error", "code": code, "message": message }
        }))
}
