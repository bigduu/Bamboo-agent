use bamboo_domain::task::{
    append_task_feedback, append_task_tags, task_status_icon, truncate_for_prompt,
};
use bamboo_domain::TaskItemStatus;

use super::TaskLoopContext;

impl TaskLoopContext {
    /// Generate context for prompt injection
    pub fn format_for_prompt(&self) -> String {
        if self.items.is_empty() {
            return String::new();
        }

        // With no configured round cap the run is unlimited: show the current
        // round alone rather than a misleading denominator.
        let header = match self.max_rounds {
            Some(max_rounds) => {
                format!(" (Round {}/{})", self.current_round + 1, max_rounds)
            }
            None => format!(" (Round {})", self.current_round + 1),
        };
        let mut output = format!("\n\n## Current Task List{header}\n");

        let graph = self.graph();
        for item in &self.items {
            output.push_str(&format!(
                "\n{} {}: {}",
                task_status_icon(&item.status),
                item.id,
                item.description
            ));

            if !item.tool_calls.is_empty() {
                output.push_str(&format!(" ({} tool calls)", item.tool_calls.len()));
            }

            let mut tags = Vec::new();
            if let Some(state) = graph.state(&item.id) {
                if let Some(parent) = state.held_by {
                    tags.push(format!("held_by={parent}"));
                }
                if state.group {
                    tags.push("group".to_string());
                }
            }
            append_task_tags(
                &mut output,
                tags,
                &item.phase,
                &item.priority,
                item.parent_id.as_deref(),
                &item.depends_on,
            );

            let description = item.description.trim();
            if item.status != TaskItemStatus::Completed {
                if let Some(active_form) = item
                    .active_form
                    .as_deref()
                    .filter(|value| !value.is_empty() && value.trim() != description)
                {
                    output.push_str(&format!(
                        "\n    {}: {}",
                        if item.status == TaskItemStatus::InProgress {
                            "Active"
                        } else {
                            "Approach"
                        },
                        truncate_for_prompt(active_form, 140)
                    ));
                }
            }

            if !item.completion_criteria.is_empty() {
                let criteria = item
                    .completion_criteria
                    .iter()
                    .enumerate()
                    .map(|(index, criterion)| format!("c{}: {}", index + 1, criterion.trim()))
                    .collect::<Vec<_>>()
                    .join(" | ");
                output.push_str(&format!("\n    Completion Criteria: {criteria}"));
            }

            append_task_feedback(
                &mut output,
                &item.blockers,
                &item.evidence,
                &item.notes,
                item.active_form.as_deref(),
                description,
            );
        }

        let completed = self
            .items
            .iter()
            .filter(|item| matches!(item.status, TaskItemStatus::Completed))
            .count();

        output.push_str(&format!(
            "\n\nProgress: {}/{} tasks completed",
            completed,
            self.items.len()
        ));

        output
    }
}
