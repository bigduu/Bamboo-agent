use tokio::sync::mpsc;

use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::tools::{ToolCall, ToolResult};
use bamboo_agent_core::{AgentEvent, Session};

mod progress;
mod taskwrite;

pub(super) async fn track_task_progress(
    task_context: &mut Option<TaskLoopContext>,
    event_tx: &mpsc::Sender<AgentEvent>,
    session: &Session,
    tool_call: &ToolCall,
    result: &ToolResult,
    round: usize,
) {
    // The provisional acknowledgement for a status-only update does not
    // count as work on the active step.
    if tool_call.function.name == "Task"
        && serde_json::from_str::<serde_json::Value>(&tool_call.function.arguments)
            .is_ok_and(|args| args["updates"].is_array() || args["replan"].is_object())
    {
        return;
    }
    progress::track_task_progress(task_context, event_tx, session, tool_call, result, round).await;
}

pub(in crate::runtime::runner) use taskwrite::maybe_handle_taskwrite;

#[cfg(test)]
mod tests;
