//! Task lifecycle helpers for the agent loop runner.

use tokio::sync::mpsc;

use crate::runtime::config::AgentLoopConfig;
use crate::runtime::task_context::TaskLoopContext;
use bamboo_agent_core::{AgentEvent, Session};

mod evaluation;
mod finalize;

pub(in crate::runtime::runner) use evaluation::{
    apply_task_evaluation_result, build_async_task_evaluation_request,
    execute_async_task_evaluation, AsyncTaskEvaluationRequest, AsyncTaskEvaluationResult,
};

/// Ordinary writes and evaluations must publish the same valid Task states.
pub(super) fn validate_task_progress(plan: &bamboo_domain::TaskList) -> Result<(), String> {
    use bamboo_domain::{TaskGraph, TaskItemStatus};

    let graph = TaskGraph::new(&plan.items);
    graph
        .validate()
        .map_err(|error| format!("Invalid Task graph. {error}"))?;
    for item in &plan.items {
        let state = graph.state(&item.id).expect("validated Task");
        let invalid = match item.status {
            TaskItemStatus::InProgress => !state.waiting_on.is_empty() || state.held_by.is_some(),
            TaskItemStatus::Completed => !state.completed,
            _ => false,
        };
        if invalid {
            return Err(format!(
                "Resolve prerequisites and unfinished children before advancing Task {}",
                item.id
            ));
        }
    }
    Ok(())
}

pub(super) async fn finalize_task_context(
    task_context: Option<TaskLoopContext>,
    session: &mut Session,
    event_tx: &mpsc::Sender<AgentEvent>,
    session_id: &str,
    config: &AgentLoopConfig,
) {
    finalize::finalize_task_context(task_context, session, event_tx, session_id, config).await;
}
