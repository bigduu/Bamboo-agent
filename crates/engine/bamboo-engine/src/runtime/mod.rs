//! Agent execution runtime: loop, stream handling, task evaluation.

pub mod agent;
pub mod complexity_classifier;
pub mod config;
pub mod context;
#[doc(hidden)]
pub mod context_compaction;
pub mod counted_loop;
pub mod execution;
pub(crate) mod final_evidence;
pub mod goal_recovery;
pub mod goal_restart;
pub mod goal_state;
pub mod gold_evaluation;
pub mod guardian_state;
pub mod hooks;
#[doc(hidden)]
pub mod host_gold;
pub mod loop_control;
pub mod managers;
pub mod model_roster;
#[doc(hidden)]
pub mod paced_loop_wakeup;
pub(crate) mod planned_update;
pub mod runner;
#[allow(clippy::module_inception)]
pub mod runtime;
pub mod stream;
pub mod task_context;
pub mod task_evaluation;
mod token_estimation;
mod tool_evidence;

pub use agent::{Agent, AgentBuilder};
pub use bamboo_domain::RuntimeSessionPersistence;
pub use complexity_classifier::{ComplexityClassifier, TaskComplexity};
pub use config::{
    ApprovalDelegate, ChildApprovalOutcome, ChildApprovalRequest, DisabledFilterResolver,
    DisabledFilterSets, GoldConfig, GuardianConfig, GuardianSpawner, ImageFallbackConfig,
    ImageFallbackMode,
};
// `AgentLoopConfig` is intentionally NOT re-exported: its fields are `pub(crate)`,
// so it is unconstructible outside the engine. Internal call sites reach it via
// `crate::runtime::config::AgentLoopConfig`. External code drives the loop only
// through `AgentRuntime::execute`.
pub use counted_loop::CountedLoopConfig;
pub use execution::runner_state::{AgentRunner, AgentStatus};
pub use hooks::{
    test_lifecycle_handler, test_lifecycle_shell_command, HookRunner, LifecycleHookEvent,
    LifecycleHookTestOutput, LifecycleScriptRunner, ScriptHook, ShellCommandHook, ShellHookEvent,
    ShellHookTestOutput,
};
pub use loop_control::{LoopControlConfig, SupervisorLoopControlGrant};
pub use managers::{
    LifecycleManager, LlmManager, MemoryManager, MiniLoopExecutor, PromptManager, ToolManager,
};
pub use model_roster::{ModelRoster, RoleModel};
pub use runtime::{AgentRuntime, AgentRuntimeBuilder, ExecuteRequest, ExecuteRequestBuilder};
pub use task_context::TaskLoopContext;
pub use task_evaluation::{evaluate_task_progress, TaskEvaluationResult};

#[cfg(test)]
mod tests;
