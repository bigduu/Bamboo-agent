use crate::session::types::Message;
use serde::{Deserialize, Serialize};

const CONTEXT_BLOCK_START_MARKER: &str = "<!-- BAMBOO_CONTEXT_BLOCK_START -->";
const CONTEXT_BLOCK_END_MARKER: &str = "<!-- BAMBOO_CONTEXT_BLOCK_END -->";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextBlock {
    pub block_type: ContextBlockType,
    pub priority: ContextBlockPriority,
    pub stability: ContextBlockStability,
    pub title: String,
    pub content: String,
    pub metadata: Option<serde_json::Value>,
}

impl ContextBlock {
    pub fn new(
        block_type: ContextBlockType,
        priority: ContextBlockPriority,
        stability: ContextBlockStability,
        title: impl Into<String>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            block_type,
            priority,
            stability,
            title: title.into(),
            content: content.into(),
            metadata: None,
        }
    }

    /// Tool guidance rebuilt for the current round, outside the stable frame.
    pub fn round_tool_guide(title: impl Into<String>, content: impl Into<String>) -> Self {
        Self::new(
            ContextBlockType::ToolGuide,
            ContextBlockPriority::High,
            ContextBlockStability::RoundDynamic,
            title,
            content,
        )
    }

    pub fn with_metadata(mut self, metadata: Option<serde_json::Value>) -> Self {
        self.metadata = metadata;
        self
    }

    pub fn render_runtime_context_text(&self) -> String {
        format!(
            "{CONTEXT_BLOCK_START_MARKER}\n\
context_type: {}\n\
priority: {}\n\
stability: {}\n\
title: {}\n\n\
Host-provided context.\n\n\
{}\n\
{CONTEXT_BLOCK_END_MARKER}",
            self.block_type.as_str(),
            self.priority.as_str(),
            self.stability.as_str(),
            self.title.trim(),
            self.content.trim(),
        )
    }

    pub fn render_runtime_context_message(&self) -> Message {
        let mut message = Message::user(self.render_runtime_context_text());
        message.metadata = Some(serde_json::json!({
            "bamboo_context_block": {
                "type": self.block_type,
                "priority": self.priority,
                "stability": self.stability,
                "title": self.title,
            }
        }));
        message.never_compress = true;
        message
    }
}

crate::wire_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    pub enum ContextBlockType {
        /// System base identity / persona (the `base` system block).
        Base => "base",
        /// Framework-invariant operating directives folded on top of base.
        CoreDirectives => "core_directives",
        /// Authoritative identity of the Session currently executing the model.
        ///
        /// This is model-visible, but never an authorization input: runtime tools
        /// must continue to scope access from their host-provided execution context.
        SessionIdentity => "session_identity",
        /// Explicit, root-only delegation guidance selected for this Session.
        RootOrchestration => "root_orchestration",
        Workspace => "workspace",
        /// Per-round Project-shared resource inventory. Project identity itself is
        /// carried by the stable Project marker in the system prompt.
        ProjectResources => "project_resources",
        InstructionOverlay => "instruction_overlay",
        ToolGuide => "tool_guide",
        SkillContext => "skill_context",
        WorkflowRuntime => "workflow_runtime",
        ConversationSummary => "conversation_summary",
        /// Source-linked user revisions, projected independently of model summaries.
        UserConstraints => "user_constraints",
        /// Non-semantic marker that exact older Session messages exist outside the
        /// active provider transcript and are available through self-history tools.
        HistoryBoundary => "history_boundary",
        TaskSnapshot => "task_snapshot",
        ExternalMemory => "external_memory",
        MemoryRecall => "memory_recall",
        PlanModeState => "plan_mode_state",
        PlanRuntimeState => "plan_runtime_state",
        /// Per-round session-goal block (placed in the volatile tail so a goal
        /// change never invalidates the cached prefix).
        GoalState => "goal_state",
        /// Context injected by session lifecycle hooks for the current run.
        AgentHookContext => "agent_hook_context",
        EnvSnapshot => "env_snapshot",
        RecoverySnapshot => "recovery_snapshot",
    }
}

crate::wire_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum ContextBlockPriority {
        Critical => "critical",
        High => "high",
        Medium => "medium",
        Low => "low",
    }
}

crate::wire_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ContextBlockStability {
        Stable => "stable",
        SessionStable => "session_stable",
        RoundDynamic => "round_dynamic",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_runtime_context_message_marks_metadata_and_never_compress() {
        let block = ContextBlock::new(
            ContextBlockType::TaskSnapshot,
            ContextBlockPriority::High,
            ContextBlockStability::RoundDynamic,
            "Current Task Snapshot",
            "- build prompt envelope skeleton",
        );

        let rendered = block.render_runtime_context_message();

        assert!(rendered.content.contains("BAMBOO_CONTEXT_BLOCK_START"));
        assert!(rendered.content.contains("context_type: task_snapshot"));
        assert!(rendered.content.contains("Host-provided context."));
        assert!(rendered.content.contains("Current Task Snapshot"));
        assert!(rendered
            .content
            .contains("- build prompt envelope skeleton"));
        assert!(rendered.never_compress);
        assert!(rendered.metadata.is_some());
    }
}
