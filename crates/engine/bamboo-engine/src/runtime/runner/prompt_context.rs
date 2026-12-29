//! System prompt context helpers used by the agent loop runner.

mod external_memory;
mod goal;
pub(super) mod lesson_recall;
mod plan_mode;
mod plan_runtime;
mod system_sections;
mod task;

pub(crate) use external_memory::{
    refresh_external_memory_context, PromptMemoryExposureProvenance, EXTERNAL_MEMORY_RENDERED_KEY,
    PROMPT_MEMORY_OBSERVABILITY_KEY,
};

/// The ledger agenda and context usage for this round, carried by the
/// existing volatile `ExternalMemory` block.
pub(crate) use external_memory::rendered_external_memory_section as render_external_memory_section;
pub(super) use external_memory::strip_existing_external_memory;
/// Render the session-goal section body (for the volatile [`GoalState`] block).
pub(crate) use goal::render_goal_section;
/// Strip a legacy goal block from a (possibly persisted) system prompt.
pub(super) use goal::strip_existing_goal;
/// Render the plan-mode section text from session state (`None` when inactive).
/// The agent loop builds this into a volatile `PlanModeState` block rather than
/// injecting it into the system message.
pub(crate) use plan_mode::render_plan_mode_section;
pub(super) use plan_mode::strip_existing_plan_mode_instructions;
/// Render the durable plan-execution context text from session state plus
/// persisted plan artifacts (`None` when plan mode is inactive). Built into a
/// volatile `PlanRuntimeState` block.
pub(crate) use plan_runtime::build_plan_runtime_context as render_plan_runtime_section;
pub(super) use plan_runtime::strip_existing_plan_runtime_context;
pub(super) use system_sections::{
    append_core_agent_directives, merge_system_prompt_with_contexts,
    strip_existing_core_directives, strip_existing_env_context, strip_existing_skill_context,
    strip_existing_tool_guide_context,
};
pub(super) use task::strip_existing_task_list;

#[cfg(test)]
mod tests;
