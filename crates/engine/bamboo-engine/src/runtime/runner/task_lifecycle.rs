//! Task lifecycle helpers for the agent loop runner.

mod evaluation;
mod finalize;

pub(in crate::runtime::runner) use evaluation::{
    apply_task_evaluation_result, build_async_task_evaluation_request,
    execute_async_task_evaluation, AsyncTaskEvaluationRequest, AsyncTaskEvaluationResult,
    TaskEvaluationMetrics,
};
pub(super) use finalize::finalize_task_context;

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
