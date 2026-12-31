use bamboo_agent_core::tools::{ToolCall, ToolResult};
use bamboo_domain::task::{TaskBlocker, TaskBlockerKind, TaskEvidence, TaskEvidenceKind};
use bamboo_domain::TaskItemStatus;
use chrono::Utc;

use super::{TaskLoopContext, ToolCallRecord};

fn summarize_tool_result(tool_name: &str, result: &ToolResult, max_chars: usize) -> String {
    let status_text = if result.success {
        "succeeded"
    } else {
        "failed"
    };
    let mut summary = format!("Tool `{tool_name}` {status_text}");
    let detail = result.result.trim();
    if !detail.is_empty() {
        let clipped: String = detail.chars().take(max_chars).collect();
        if detail.chars().count() > max_chars {
            summary.push_str(&format!(": {}…", clipped.trim_end()));
        } else {
            summary.push_str(&format!(": {clipped}"));
        }
    }
    summary
}

impl TaskLoopContext {
    /// Track tool execution
    ///
    /// Records a tool call and associates it with the active task item.
    pub fn track_tool_execution(&mut self, tool_name: &str, result: &ToolResult, round: u32) {
        self.record_tool_execution(tool_name, None, result, round);
    }

    pub(crate) fn track_tool_call(&mut self, call: &ToolCall, result: &ToolResult, round: u32) {
        self.record_tool_execution(&call.function.name, Some(&call.id), result, round);
    }

    fn record_tool_execution(
        &mut self,
        tool_name: &str,
        call_id: Option<&str>,
        result: &ToolResult,
        round: u32,
    ) {
        self.current_round = round;

        let record = ToolCallRecord {
            round,
            tool_name: tool_name.to_string(),
            success: result.success,
            timestamp: Utc::now(),
        };

        if let Some(ref active_id) = self.active_item_id {
            if let Some(item) = self.items.iter_mut().find(|item| &item.id == active_id) {
                item.tool_calls.push(record);
                TaskEvidence {
                    kind: TaskEvidenceKind::ToolCall,
                    summary: summarize_tool_result(tool_name, result, 160),
                    reference: None,
                    tool_name: Some(tool_name.to_string()),
                    tool_call_id: call_id
                        .filter(|id| TaskEvidence::valid_tool_call_id(id))
                        .map(str::to_owned),
                    round: Some(round),
                    success: Some(result.success),
                }
                .append_to(&mut item.evidence);
                self.updated_at = Utc::now();
                self.version += 1;
            }
        }
    }

    /// Set active task item
    ///
    /// Moves the previous active item back to pending and activates a new item.
    pub fn set_active_item(&mut self, item_id: &str) {
        if self.active_item_id.as_deref() == Some(item_id) {
            return;
        }

        let Some(target_index) = self.items.iter().position(|item| item.id == item_id) else {
            return;
        };

        let graph = self.graph();
        let Some(state) = graph.state(item_id) else {
            return;
        };
        // Inherited holds are lifted by the ancestor. Never persist a
        // synthetic blocker on a child that would outlive its parent.
        if state.held_by.is_some()
            || state.group
            || (!state.executable() && state.waiting_on.is_empty())
        {
            return;
        }
        if !state.waiting_on.is_empty() {
            let (summary, waiting_on) = match state.waiting_on.as_slice() {
                [id] => (
                    format!("Waiting for dependency `{id}` to complete"),
                    Some((*id).to_owned()),
                ),
                ids => (
                    format!("Waiting for dependencies to complete: {}", ids.join(", ")),
                    None,
                ),
            };
            let item = &mut self.items[target_index];
            let mut changed = TaskBlocker {
                kind: TaskBlockerKind::Dependency,
                summary,
                waiting_on,
            }
            .insert_into(&mut item.blockers);
            changed |= item.transition_to(
                TaskItemStatus::Blocked,
                Some("Cannot start task before dependencies are completed"),
                self.current_round,
            );
            if changed {
                self.updated_at = Utc::now();
                self.version += 1;
            }
            return;
        }

        if let Some(previous_id) = &self.active_item_id {
            if let Some(item) = self.items.iter_mut().find(|item| &item.id == previous_id) {
                item.transition_to(
                    TaskItemStatus::Pending,
                    Some("Task focus switched to another item"),
                    self.current_round,
                );
            }
        }

        self.active_item_id = Some(item_id.to_string());
        self.items[target_index].transition_to(
            TaskItemStatus::InProgress,
            Some("Task marked as active"),
            self.current_round,
        );

        self.updated_at = Utc::now();
        self.version += 1;
    }

    /// Update item status manually
    pub fn update_item_status(&mut self, item_id: &str, status: TaskItemStatus) {
        if let Some(item) = self.items.iter_mut().find(|item| item.id == item_id) {
            let changed = item.transition_to(status, None, self.current_round);
            if item.status == TaskItemStatus::InProgress {
                self.active_item_id = Some(item_id.to_string());
            } else if self.active_item_id.as_deref() == Some(item_id) {
                self.active_item_id = None;
            }

            if changed {
                self.updated_at = Utc::now();
                self.version += 1;
            }
        }
    }

    /// Apply an evaluated task update and report whether it changed the context.
    pub fn apply_evaluated_update(
        &mut self,
        item_id: &str,
        status: TaskItemStatus,
        notes: Option<&str>,
        evidence: Option<&str>,
        blocker: Option<&str>,
    ) -> bool {
        let previous_version = self.version;
        self.update_item_status(item_id, status);
        if let Some(note) = notes.and_then(bamboo_domain::trim_nonempty) {
            if let Some(item) = self.items.iter_mut().find(|item| item.id == item_id) {
                bamboo_domain::task::append_task_note(&mut item.notes, note);
                self.updated_at = Utc::now();
                self.version += 1;
            }
        }
        self.append_structured_feedback(item_id, evidence, blocker);
        self.version != previous_version
    }

    pub fn append_structured_feedback(
        &mut self,
        item_id: &str,
        evidence: Option<&str>,
        blocker: Option<&str>,
    ) {
        let Some(item) = self.items.iter_mut().find(|item| item.id == item_id) else {
            return;
        };
        let evidence = evidence.and_then(bamboo_domain::trim_nonempty);
        let blocker = blocker.and_then(bamboo_domain::trim_nonempty);
        if let Some(summary) = evidence {
            TaskEvidence {
                kind: TaskEvidenceKind::Observation,
                summary: summary.to_string(),
                round: Some(self.current_round),
                ..TaskEvidence::default()
            }
            .append_to(&mut item.evidence);
        }
        if let Some(summary) = blocker {
            TaskBlocker {
                kind: TaskBlockerKind::Unknown,
                summary: summary.to_string(),
                waiting_on: None,
            }
            .insert_into(&mut item.blockers);
        }
        // The feedback itself advances the version, even for a known blocker.
        if evidence.is_some() || blocker.is_some() {
            self.updated_at = Utc::now();
            self.version += 1;
        }
    }
}
