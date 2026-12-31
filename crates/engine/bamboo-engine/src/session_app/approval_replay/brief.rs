//! A permission pause ends the live batch. Recover one original member chat
//! only when both the checkpoint and the Host's retained operation agree.
use super::{
    find_permission_replay_target, retained_operation, retained_request, PermissionReplayOrigin,
};
use bamboo_agent_core::tools::{
    context::{assistant_tool_call_for_dispatch, AssistantToolCallBatch, ToolExecutionContext},
    retained_tool_execution_for, ToolCall,
};
use bamboo_domain::{Session, SessionMessageId};
use serde_json::Value;

const KEY: &str = "permission.assignment_brief_origin.v1";

fn has_brief(call: &ToolCall) -> bool {
    call.function.name == "SubAgent"
        && call.function.arguments.len() <= bamboo_domain::MAX_CHILD_PACKET_INPUT_BYTES
        && serde_json::from_str::<Value>(&call.function.arguments)
            .is_ok_and(|args| args.get("shared_brief").is_some())
}

/// History alone cannot recover an original batch's ambiguous or failed IDs.
pub(super) fn bind(origin: &PermissionReplayOrigin, metadata: &mut Value) {
    if origin.execution_name != "SubAgent" || !has_brief(&origin.tool_call) {
        return;
    }
    if let Some((assistant, raw)) =
        assistant_tool_call_for_dispatch(&origin.session_id, &origin.tool_call.id, "SubAgent")
    {
        if raw == origin.tool_call.function.arguments {
            metadata[KEY] = Value::String(assistant.to_string());
        }
    }
}

pub(crate) fn restore(
    session: &Session,
    call: &ToolCall,
    ctx: ToolExecutionContext<'_>,
) -> Option<AssistantToolCallBatch> {
    if !has_brief(call) || ctx.tool_call_id != call.id || ctx.session_id != Some(&session.id) {
        return None;
    }
    let generation =
        bamboo_tools::permission::current_permission_replay_generation(&session.id, &call.id)?;
    let target = find_permission_replay_target(session, &call.id, Some(&generation))?;
    // restore verifies the lifetime, unique result, original bytes, nearest
    // preceding call, typed generation and absence of a newer same-ID call.
    let operation = retained_operation(session, &target).ok()??;
    let execution = retained_tool_execution_for(call, "SubAgent").ok()??;
    if target.tool_call != *call
        || operation.execution_name() != "SubAgent"
        || !operation.has_execution_contract_record()
        || operation.execution_contract_known() != execution.contract_known()
        || operation.execution_contract() != execution.execution_contract()
        || retained_request(session, &target).ok()??.tool_name != "SubAgent"
        || ctx.to_tool_ctx().executing_caller_for(&session.id) != Some(operation.caller())
    {
        return None;
    }
    let result = session.messages.get(target.result_message_index)?;
    let id = SessionMessageId::parse(result.metadata_value(KEY)?.as_str()?).ok()?;
    let row = session.messages[..target.result_message_index]
        .iter()
        .rev()
        .find(|row| {
            row.tool_calls
                .as_ref()
                .is_some_and(|calls| calls.iter().any(|c| c.id == call.id))
        })?;
    if row.id != id.as_str()
        || session.messages.iter().filter(|m| m.id == row.id).count() != 1
        || row.compressed
        || row.compressed_by_event_id.is_some()
        || row.compression_level != 0
    {
        return None;
    }
    Some(AssistantToolCallBatch::from_forwarded_checkpoint(
        session,
        &id,
        call.clone(),
    ))
}
