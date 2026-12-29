// TaskList Evaluation Module
// 在 Agent Loop 每轮结束时，让 LLM 评估任务进度

use bamboo_domain::TaskItemStatus;

mod executor;
mod message_builder;
mod schema;
#[cfg(test)]
mod token_estimation;
mod update_parsing;

/// 评估结果
#[derive(Debug, Clone)]
pub struct TaskEvaluationResult {
    /// 是否需要评估（有 in_progress 的任务）
    pub needs_evaluation: bool,
    /// LLM 建议更新的项目
    pub updates: Vec<TaskItemUpdate>,
    /// LLM 的推理说明
    pub reasoning: String,
    /// Estimated prompt tokens consumed by the evaluation call
    pub prompt_tokens: u64,
    /// Estimated completion tokens consumed by the evaluation call
    pub completion_tokens: u64,
}

#[derive(Debug, Clone)]
pub struct TaskItemUpdate {
    pub item_id: String,
    pub status: TaskItemStatus,
    pub notes: Option<String>,
    pub evidence: Option<String>,
    pub blocker: Option<String>,
    pub criteria_met: Option<Vec<String>>,
}

/// Evaluate every suggestion against the same snapshot. Finishing one step
/// in a response cannot make another step eligible in that response.
pub(super) fn retain_eligible_updates(
    ctx: &super::task_context::TaskLoopContext,
    updates: &mut Vec<TaskItemUpdate>,
) {
    use std::collections::HashSet;

    if updates.is_empty() {
        return;
    }
    let graph = ctx.graph();
    if graph.validate().is_err() {
        updates.clear();
        return;
    }
    let mut active = HashSet::new();
    let mut unfinished_groups = HashSet::new();
    for item in &ctx.items {
        let state = graph.state(&item.id).expect("validated Task");
        if item.status == TaskItemStatus::InProgress
            && state.waiting_on.is_empty()
            && state.held_by.is_none()
        {
            active.insert(item.id.as_str());
        }
        if let Some(parent) = item.parent_id.as_deref() {
            if !state.completed {
                unfinished_groups.insert(parent);
            }
        }
    }
    updates.retain(|update| {
        let id = update.item_id.as_str();
        let eligible = match update.status {
            TaskItemStatus::Completed => !unfinished_groups.contains(id),
            TaskItemStatus::Blocked => true,
            _ => false,
        };
        eligible && active.remove(id)
    });
}

pub(crate) use executor::evaluate_task_progress_with_dispatch;
pub use executor::{evaluate_task_progress, TaskEvaluationFrame};
pub use message_builder::build_task_evaluation_messages;
pub use schema::get_task_evaluation_tools;

#[cfg(test)]
mod tests;
