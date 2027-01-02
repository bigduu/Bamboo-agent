//! Shared admission and replay identity for the default Supervisor's personal tools.

use bamboo_agent_core::tools::{context::assistant_tool_call_for_dispatch, ToolCtx, ToolError};
use bamboo_domain::{Session, Storage, DEFAULT_SUPERVISOR_SESSION_ID};
use bamboo_tools::permission::current_permission_replay_generation;
use serde_json::json;

/// Return the freshly validated caller snapshot, never a session inferred from an ID.
pub async fn current_supervisor(
    storage: &dyn Storage,
    ctx: &ToolCtx,
) -> Result<Session, ToolError> {
    ToolError::fail_if(
        ctx.executing_supervisor_for(DEFAULT_SUPERVISOR_SESSION_ID)
            .is_none(),
        "Personal tools require the current Supervisor",
    )?;
    crate::session_inspector::host_discovery::require_current_user_supervisor(storage, ctx).await
}

/// Stable across retries of one checkpointed call. A later assistant message
/// may legitimately reuse a provider call ID for a different request.
pub fn request_id(ctx: &ToolCtx, name: &str) -> Result<String, ToolError> {
    scoped_request_id(ctx, name, DEFAULT_SUPERVISOR_SESSION_ID)
}

pub fn scoped_request_id(ctx: &ToolCtx, name: &str, session_id: &str) -> Result<String, ToolError> {
    let call_id = ctx.tool_call_id.as_ref();
    let key = if let Some(generation) = current_permission_replay_generation(session_id, call_id) {
        // Approval resumes have no active assistant batch. The Host binds
        // the parked call to the same request generation on each retry.
        json!(["approval", generation, call_id])
    } else {
        let (message_id, _) = assistant_tool_call_for_dispatch(session_id, call_id, name)
            .ok_or_else(|| ToolError::execution("Cannot identify the original request"))?;
        json!(["assistant", message_id.as_ref(), call_id])
    };
    Ok(bamboo_domain::sha256_hex(key.to_string().as_bytes()))
}
