//! Bamboo session domain — Session, Message, Role, TaskList, and supporting types.

/// Host-owned schedule for repeating a prompt in the current Session.
pub const PACED_LOOP_METADATA_KEY: &str = "runtime.paced_loop";
/// Last checkpointed outcome of a specific scheduled Session execution.
pub const PACED_LOOP_OUTCOME_METADATA_KEY: &str = "runtime.paced_loop_outcome";
/// Captured model and unattended execution policy for a Schedule occurrence.
pub const SCHEDULE_NATIVE_POLICY_METADATA_KEY: &str = "runtime.schedule_native_policy_v1";
/// Schedule's latest execution checkpoint, committed with the Main transcript.
pub const SCHEDULE_NATIVE_CHECKPOINT_METADATA_KEY: &str = "runtime.schedule_native_checkpoint_v1";
/// Durable suspension owned by the desktop managed-update handoff.
pub const PLANNED_UPDATE_SUSPEND_REASON: &str = "planned_update";

pub mod actor;
pub mod actor_snapshot;
pub mod admission;
pub mod authority;
mod background_exec_stop;
pub mod budget_types;
pub mod caller;
mod child_steering;
mod child_wait_expiry;
pub mod compatibility;
pub mod composition;
mod conditions;
mod delivery;
pub use delivery::*;
pub mod context_block;
pub mod conversation_generation;
pub mod conversation_reset;
pub mod history;
pub mod hook_types;
pub mod host_registry;
mod idle_child_draft;
pub mod inbox;
pub mod loop_control_request;
pub mod message_part;
mod message_summary;
pub mod model_context;
pub mod parent_question;
pub mod parent_question_checkpoint;
pub mod parent_request;
pub mod permission;
pub mod persistence;
pub mod prompt_block;
pub mod provider_transcript;
pub mod response_control;
pub mod root_mode_transition;
pub mod runtime_metadata;
pub mod runtime_metadata_access;
pub use conditions::*;
pub mod runtime_state;
pub mod scoped_loop_control;
pub mod supervised_root_outcome;
pub mod supervisor_management;
pub mod task;
mod task_graph;
pub use task_graph::*;
pub use terminal_runtime::is_terminal_child_status;
mod terminal_runtime;
pub mod tool_authority;
pub mod tool_types;
pub mod types;

// Re-exports for ergonomic access
pub use actor::*;
pub use actor_snapshot::*;
pub use admission::*;
pub use authority::*;
pub use background_exec_stop::*;
pub use budget_types::{
    BudgetStrategy, ContextPressureUsage, ProviderPromptUsage, TokenBudget, TokenBudgetUsage,
    TokenUsageBreakdown,
};
pub use caller::*;
pub use child_steering::*;
pub use child_wait_expiry::*;
pub use compatibility::*;
pub use composition::*;
pub use context_block::*;
pub use conversation_generation::*;
pub use conversation_reset::*;
pub use hook_types::*;
pub use host_registry::*;
pub use idle_child_draft::IdleChildDraftCall;
pub use inbox::*;
pub use loop_control_request::{parse_loop_control_request, LoopControlRequest};
pub use message_part::{ImageUrlRef, MessagePart};
pub use message_summary::{
    is_post_compaction_recovery, message_summary_archive_message_ids,
    message_summary_archive_prefix_ids, validate_message_summary_tool_protocol,
    MessageSummaryToolProtocolError,
};
pub use model_context::*;
pub use parent_question::*;
pub use parent_question_checkpoint::*;
pub use parent_request::*;
pub use permission::*;
pub use persistence::*;
pub use prompt_block::{CacheControl, PromptBlock};
pub use provider_transcript::*;
pub use response_control::*;
pub use root_mode_transition::*;
pub use runtime_metadata::SessionRuntimeMetadata;
pub use runtime_state::*;
pub use scoped_loop_control::*;
pub use supervised_root_outcome::*;
pub use supervisor_management::*;
pub use task::*;
pub use tool_authority::*;
pub use tool_types::{FunctionCall, ToolCall};
pub use types::*;

#[cfg(test)]
mod compatibility_boundary_tests;
