//! Bamboo engine — runtime, agent loop, and orchestration.

// The lib-test harness checks Send through the complete guarded tool-dispatch
// future. Its nested task-local scopes exceed the default trait recursion depth.
#![cfg_attr(test, recursion_limit = "256")]

// Compile each constant pattern once on first use. Keep the declarations
// next to their parsers and identify a broken pattern at initialization.
macro_rules! regex_patterns {
    ($($(#[$doc:meta])* $name:ident = $pattern:expr $(, $error:literal)?;)+) => {
        $(
            $(#[$doc])*
            static $name: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
                regex::Regex::new($pattern).expect(regex_patterns!(@error $name $(, $error)?))
            });
        )+
    };
    (@error $name:ident, $error:literal) => { $error };
    (@error $name:ident) => { concat!(stringify!($name), " must compile") };
}

pub mod app_context;
pub mod auto_dream;
mod auto_dream_privacy;
pub mod capability_discovery;
pub mod events;
pub mod external_agents;
pub mod gardener;
pub mod gold_auto_answer;
pub mod ledger_gardener;
pub mod llm_summarizer;
pub mod message_hooks;
pub mod model_areas;
pub mod model_config_helper;
pub mod placement_scheduler;
pub mod project_context;
pub mod prompt_defaults;
pub mod resolved_defaults;
pub mod runtime;
pub mod sdk;
pub mod session_activation;
pub mod session_app;
pub mod session_cache;
pub mod ticket_runtime;
pub mod ticket_token_budget;
pub mod ticket_worker_plan;
pub use session_cache::SessionSnapshot;
pub mod session_messaging;
pub mod session_repository;
pub use session_repository::SessionRepository;
#[cfg(feature = "test-utils")]
pub mod test_utils;
pub mod title_gen;
pub mod token_usage_log;
pub mod workflow_run;
pub use token_usage_log::TokenUsageRecord;
pub use workflow_run::{
    AgentStepPort, AgentStepResult, FileWorkflowRunRepository, NamedAgentSpec, PermissionDecision,
    WorkflowDefinitionPort, WorkflowPolicyPort, WorkflowPolicyTarget, WorkflowRunEngine,
    WorkflowRunError, WorkflowRunRepository, WorkflowSecretMaterial, WorkflowSecretResolverPort,
    WorkflowSessionPermissionPort,
};

pub use app_context::AgentSessionContext;
pub use runtime::execution::agent_spawn::{read_cached_session, SessionCache};
pub use session_activation::{
    SessionActivationLaunch, SessionActivationReserveOutcome, SessionActivationRouter,
    SessionActivationSpawner, SessionRunRegistration, SessionRunRegistrationError,
};
pub use session_app::child_completion_coordinator::ChildCompletionCoordinator;
pub use session_messaging::{
    SessionMessagingMetrics, SessionMessagingMetricsSnapshot, SessionMessenger,
    SessionMessengerAdmission, SessionMessengerError, SessionMessengerReceipt,
    SessionPeerDeliveryReceipt,
};

// Re-export commonly used types from agent (via dependency)
pub use bamboo_agent_core::{
    AgentError, AgentEvent, AgentHook, FunctionCall, FunctionSchema, Message, MessageContent,
    MessagePart, MessagePhase, PromptSnapshot, Role, Session, TokenUsage, Tool, ToolCall,
    ToolError, ToolExecutionContext, ToolExecutor, ToolRegistry, ToolResult, ToolSchema,
};

// Re-export hook contracts and runtime persistence so consumers can configure
// lifecycle hooks without depending on the domain crate directly.
pub use bamboo_domain::{
    AgentHookPoint, HookPayload, HookResult, HookToolOutcome, RuntimeSessionPersistence,
};
pub use runtime::agent::{AgentBuilder, DirectExecutionLease};
// `AgentLoopConfig` is intentionally NOT re-exported: its fields are `pub(crate)`,
// so it cannot be constructed outside the engine. Execution funnels solely through
// `AgentRuntime::execute`.
pub use runtime::config::{
    ApprovalDelegate, AuxiliaryModelConfig, BashResumeHook, ChildApprovalOutcome,
    ChildApprovalRequest, DisabledFilterResolver, DisabledFilterSets, GuardianConfig,
    GuardianSpawner, ImageFallbackConfig, ImageFallbackMode,
};
pub use runtime::counted_loop::CountedLoopConfig;
pub use runtime::execution::runner_state::{AgentRunner, AgentStatus};
pub use runtime::execution::{
    VisibleAssistantMessage, VisibleMessageEvent, VisibleMessageEventKind, VisibleMessageSnapshot,
    VisibleMessageStream,
};
pub use runtime::hooks::{
    test_lifecycle_handler, test_lifecycle_shell_command, HookRunner, LifecycleHookEvent,
    LifecycleHookTestOutput, LifecycleScriptRunner, ScriptHook, ShellCommandHook, ShellHookEvent,
    ShellHookTestOutput,
};
pub use runtime::loop_control::{LoopControlConfig, SupervisorLoopControlGrant};
pub use runtime::managers::{
    LifecycleManager, LlmManager, MemoryManager, MiniLoopExecutor, PromptManager, ToolManager,
};
pub use runtime::model_roster::{ModelRoster, RoleModel};
pub use runtime::runtime::{
    AgentRuntime, AgentRuntimeBuilder, ExecuteRequest, ExecuteRequestBuilder,
};
pub use runtime::task_context::TaskLoopContext;
pub use runtime::task_evaluation::{evaluate_task_progress, TaskEvaluationResult};
pub use runtime::Agent;

// Re-export from the ergonomic SDK surface (anti-fork single spawn core).
pub use sdk::runner::{child_runner, ChildRunner, RunChildInput};
pub use sdk::spawn::run_child_spawn;

// Sub-module re-exports for engine's own runtime modules
pub mod runner {
    pub use crate::runtime::runner::*;
}
pub mod context {
    pub use crate::runtime::context::*;
}
pub mod execution {
    pub use crate::runtime::execution::*;
}
pub mod config {
    pub use crate::runtime::config::*;
}
pub mod hooks {
    pub use crate::runtime::hooks::*;
}
pub mod managers {
    pub use crate::runtime::managers::*;
}
pub mod stream {
    pub use crate::runtime::stream::*;
}
pub mod task_context {
    pub use crate::runtime::task_context::*;
}
pub mod task_evaluation {
    pub use crate::runtime::task_evaluation::*;
}
pub mod agent {
    pub use crate::runtime::agent::*;
}

#[cfg(test)]
mod inherited_wait_regression_tests;
