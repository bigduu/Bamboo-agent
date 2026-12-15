use bamboo_agent_core::tools::ToolResult;
use bamboo_domain::task::{TaskBlocker, TaskBlockerKind};
use bamboo_domain::TaskItemStatus;
use chrono::Utc;

use super::{TaskLoopContext, TaskLoopItem};

impl TaskLoopContext {
    /// Auto-match tool to task item based on keywords
    pub fn auto_match_tool_to_item(&mut self, tool_name: &str) {
        if self.active_item_id.is_some() {
            return;
        }

        let tool_lower = tool_name.to_lowercase();
        let graph = self.graph();
        let matching_item_id = self
            .items
            .iter()
            .find(|item| {
                if !graph.state(&item.id).is_some_and(|s| s.executable()) {
                    return false;
                }
                let desc_lower = item.description.to_lowercase();
                desc_lower.contains(&tool_lower)
                    || (tool_lower.contains("file") && desc_lower.contains("file"))
                    || (tool_lower.contains("command")
                        && (desc_lower.contains("run") || desc_lower.contains("execute")))
            })
            .map(|item| item.id.clone());

        if let Some(item_id) = matching_item_id {
            self.set_active_item(&item_id);
        }
    }

    /// Auto-update status based on the tool execution result.
    pub fn auto_update_status(&mut self, tool_name: &str, result: &ToolResult) {
        self.update_status_for_tool(tool_name, result);
    }

    /// Auto-update status and return the task targeted by this tool result.
    pub(crate) fn update_status_for_tool(
        &mut self,
        tool_name: &str,
        result: &ToolResult,
    ) -> Option<String> {
        if self.active_item_id.is_none() {
            self.auto_match_tool_to_item(tool_name);
        }

        let active_id = self.active_item_id.clone()?;
        // Tool history is evidence for evaluation. A successful read, even
        // repeated many times, says nothing about the requested outcome.
        if result.success {
            return Some(active_id);
        }
        let item = self.items.iter_mut().find(|item| item.id == active_id)?;
        if Self::should_mark_blocked(item) {
            let mut summary = format!("Tool `{tool_name}` failed repeatedly");
            let detail = result.result.trim();
            if !detail.is_empty() {
                let clipped: String = detail.chars().take(120).collect();
                summary.push_str(&format!(": {clipped}"));
                if detail.chars().count() > 120 {
                    summary.push('…');
                }
            }
            Self::add_item_blocker(
                item,
                TaskBlocker {
                    kind: TaskBlockerKind::ToolFailure,
                    summary,
                    waiting_on: None,
                },
            );
            if Self::transition_item(
                item,
                TaskItemStatus::Blocked,
                Some("Auto-updated after repeated tool failures"),
                Some(self.current_round),
            ) {
                self.version += 1;
                self.updated_at = Utc::now();
            }
        }
        Some(active_id)
    }

    /// Determine if item should be marked as blocked.
    fn should_mark_blocked(item: &TaskLoopItem) -> bool {
        let recent_failures = item
            .tool_calls
            .iter()
            .rev()
            .take(2)
            .filter(|record| !record.success)
            .count();
        recent_failures >= 2
    }
}
