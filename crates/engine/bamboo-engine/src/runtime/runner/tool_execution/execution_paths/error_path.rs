use bamboo_agent_core::{AgentEvent, Message};

use super::super::{events, per_call::ToolExecutionApplyContext, tool_error_collector};

pub(in super::super) async fn handle_tool_execution_error(
    ctx: &mut ToolExecutionApplyContext<'_>,
    error_message: &str,
    checkpointed_failure: bool,
) {
    ctx.state
        .mark_tool_execution_error(error_message.to_string());

    events::send_event_with_metrics(
        ctx.event_tx,
        ctx.metrics_collector,
        ctx.session_id,
        ctx.round_id,
        AgentEvent::ToolError {
            tool_call_id: ctx.tool_call.id.clone(),
            error: error_message.to_string(),
        },
    )
    .await;

    if !checkpointed_failure {
        ctx.session.add_message(Message::tool_result_with_status(
            ctx.tool_call.id.clone(),
            format!("Error: {error_message}"),
            false,
        ));
    }
    tool_error_collector::record_hard_error(
        ctx.session_id,
        ctx.round,
        ctx.tool_call,
        error_message,
        ctx.config.app_data_dir.as_deref(),
    )
    .await;
}
