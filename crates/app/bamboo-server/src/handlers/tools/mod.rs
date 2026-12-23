//! Tool execution API controller.
//!
//! This module provides HTTP endpoints for directly executing agent tools
//! without running the full agent loop. This is useful for testing tools
//! or using Bamboo's built-in utilities standalone.
//!
//! # Endpoint
//!
//! `POST /api/v1/tools/execute`
//!
//! # Available Tools
//!
//! - **File Operations**: `read_file`, `write_file`, `list_directory`, `file_exists`, `get_file_info`
//! - **Git Operations**: `git_status`, `git_diff`
//! - **Command Execution**: `execute_command`
//! - **Workspace**: `set_workspace`, `get_current_dir`
//!
//! # Example
//!
//! ```bash
//! curl -X POST http://localhost:9562/api/v1/tools/execute \
//!   -H "Content-Type: application/json" \
//!   -d '{
//!     "tool_name": "read_file",
//!     "parameters": [
//!       {"name": "path", "value": "/path/to/file.txt"}
//!     ]
//!   }'
//! ```

mod models;
mod request;
mod response;

#[cfg(test)]
mod tests;

use actix_web::{web, HttpResponse};

use bamboo_agent_core::tools::{ToolExecutionContext, ToolExecutionSessionFlags};

use crate::app_state::AppState;
use crate::error::AppError;

pub use models::{
    ToolExecutionRequest, ToolExecutionResponse, ToolExecutionResultPayload, ToolParameter,
};

fn enforce_plan_tool_gate(
    session_flags: ToolExecutionSessionFlags,
    tool_name: &str,
) -> Result<(), AppError> {
    if session_flags.plan_read_only && !bamboo_tools::orchestrator::plan_mode_allows_tool(tool_name)
    {
        return Err(AppError::ToolExecutionError(format!(
            "Plan mode: {tool_name} operation blocked"
        )));
    }
    Ok(())
}

/// Resolve direct-dispatch flags without changing the historical meaning of
/// `session_id`: Read/Edit callers may use an opaque id solely as their safety
/// ledger correlation key. A persisted session contributes its typed posture;
/// an unknown id inherits only the configured process posture.
fn direct_tool_session_flags(
    configured_mode: bamboo_domain::PermissionMode,
    session: Option<&bamboo_agent_core::Session>,
) -> ToolExecutionSessionFlags {
    if let Some(session) = session {
        return ToolExecutionSessionFlags::from_session_and_configured_mode(
            session,
            configured_mode,
        );
    }

    let resolution = bamboo_domain::resolve_permission_mode(
        bamboo_domain::SessionPermissionMode::Default,
        configured_mode,
    );
    ToolExecutionSessionFlags {
        bypass_permissions: resolution.bypass_permissions(),
        auto_approve_permissions: resolution.suppress_approval_prompts(),
        plan_read_only: resolution.effective == bamboo_domain::PermissionMode::Plan,
    }
}

/// Execute a tool directly without agent loop.
///
/// This endpoint allows direct execution of Bamboo's built-in tools
/// for testing or standalone use cases.
///
/// # HTTP Method
///
/// `POST /api/v1/tools/execute`
///
/// # Request Body
///
/// JSON-encoded [`ToolExecutionRequest`]
///
/// # Response
///
/// - `200 OK` - Tool executed successfully, returns [`ToolExecutionResponse`]
/// - `400 Bad Request` - Invalid request or parameters
/// - `404 Not Found` - Tool not found
/// - `500 Internal Server Error` - Tool execution failed
///
/// # Available Tools
///
/// - `read_file` - Read file contents
/// - `write_file` - Write file contents
/// - `execute_command` - Execute shell command
/// - `list_directory` - List directory contents
/// - `file_exists` - Check if file exists
/// - `get_file_info` - Get file metadata
/// - `git_status` - Get git repository status
/// - `git_diff` - Get git diff
/// - And more...
///
/// # Parameter Parsing
///
/// Parameters values are automatically parsed as JSON if possible.
/// If parsing fails, they're treated as plain strings.
///
/// # Example
///
/// ```bash
/// curl -X POST http://localhost:9562/api/v1/tools/execute \
///   -H "Content-Type: application/json" \
///   -d '{
///     "tool_name": "read_file",
///     "parameters": [
///       {"name": "path", "value": "/path/to/file.txt"}
///     ]
///   }'
/// ```
pub async fn execute_tool(
    req: actix_web::HttpRequest,
    app_state: web::Data<AppState>,
    payload: web::Json<ToolExecutionRequest>,
) -> Result<HttpResponse, AppError> {
    let ToolExecutionRequest {
        tool_name,
        parameters,
        session_id,
    } = payload.into_inner();

    let canonical_tool_name = request::dispatch_name(&req, &tool_name, |alias| {
        app_state.mcp_manager.snapshot().contains_exact_alias(alias)
    })?;
    let session_id = request::trimmed_session_id(session_id.as_deref());
    request::validate_direct_dispatch_support(&canonical_tool_name)?;
    request::validate_session_context_requirement(&canonical_tool_name, session_id)?;
    let args = request::parse_arguments(parameters);
    let call = request::build_tool_call(canonical_tool_name, args)?;

    let configured_mode = app_state
        .permission_checker
        .permission_config()
        .map(|config| config.mode())
        .unwrap_or_default();
    let persisted_session = if let Some(session_id) = session_id {
        // A genuine storage failure is still an API error. `Ok(None)` is not:
        // this endpoint has always accepted opaque ids for the Read/Edit ledger.
        app_state.session_repo.try_load(session_id).await?
    } else {
        None
    };
    let session_flags = direct_tool_session_flags(configured_mode, persisted_session.as_ref());

    enforce_plan_tool_gate(session_flags, &call.function.name)?;

    let root_tools = app_state.tools_for(crate::tools::ToolSurface::Root);
    let available_tool_schemas = std::sync::Arc::<[_]>::from(root_tools.list_tools());
    let result = root_tools
        .execute_with_context(
            &call,
            ToolExecutionContext {
                executing_supervisor: None,
                session_id,
                root_session_id: persisted_session.as_ref().map(|session| {
                    if session.root_session_id.trim().is_empty() {
                        session.id.as_str()
                    } else {
                        session.root_session_id.as_str()
                    }
                }),
                tool_call_id: &call.id,
                event_tx: None,
                available_tool_schemas: Some(&available_tool_schemas),
                bypass_permissions: session_flags.bypass_permissions,
                auto_approve_permissions: session_flags.auto_approve_permissions,
                plan_read_only: session_flags.plan_read_only,
                can_async_resume: false,
                bash_completion_sink: None,
                pre_parsed_args: None,
            },
        )
        .await
        .map_err(|err| AppError::ToolExecutionError(err.to_string()))?;

    let response = response::build_execution_response(tool_name, result)?;
    Ok(HttpResponse::Ok().json(response))
}

/// Configure tool execution routes.
///
/// This function registers the tool execution endpoint with the Actix-web
/// service configuration.
pub fn config(cfg: &mut web::ServiceConfig) {
    cfg.route("/tools/execute", web::post().to(execute_tool));
}
