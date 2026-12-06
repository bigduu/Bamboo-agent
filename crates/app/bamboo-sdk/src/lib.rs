//! Ergonomic top-level Agent SDK facade for the Bamboo agent framework.
//!
//! This crate is the thin, ergonomic entry point over the engine runtime. It
//! depends only on the lower layers (`bamboo-engine`, `bamboo-infrastructure`,
//! `bamboo-tools`, `bamboo-agent-core`, `bamboo-domain`) and **never** on
//! `bamboo-server`, so it can be reused freely by server/engine code without a
//! circular dependency.
//!
//! See [`agent`] for the full surface; the most common entry points are
//! [`Agent`] and [`AgentBuilder`].

#![allow(clippy::module_inception)]

pub mod agent;

// Mirror the public facade re-exports the root crate previously exposed.
pub use agent::{
    inspect_loop, CountedLoopConfig, ExecuteRequestBuilder, LoopControlConfig, LoopControlReceipt,
    LoopStatusSnapshot, TaskListStop, TaskListStopObservation, TaskListStopOutcome,
    TestCommandStop, TestCommandStopObservation, TestCommandStopOutcome, UpstreamRetry,
    WorkspaceFileStop, WorkspaceFileStopObservation, WorkspaceFileStopOutcome,
};
pub use agent::{
    Agent, AgentBuilder, AgentHook, AgentHookPoint, HookPayload, HookResult, HookRunner,
    HookToolOutcome, LifecycleHookEvent, LifecycleHookTestOutput, LifecycleScriptRunner,
    PermissionMode, RuntimeAgent, RuntimeAgentBuilder, ScriptHook, SdkError, SdkSkillInput,
    SessionActivationDisposition, SessionActivationError, SessionActivationLaunch,
    SessionActivationPolicy, SessionActivationPort, SessionActivationReserveOutcome,
    SessionActivationRouter, SessionActivationSpawner, SessionChildOutcome, SessionInboxBacklog,
    SessionInboxClaim, SessionInboxError, SessionInboxLimits, SessionInboxPort,
    SessionInboxReceipt, SessionMessageBody, SessionMessageContent, SessionMessageEnvelope,
    SessionMessageId, SessionMessageKind, SessionMessageSource, SessionMessagingMetrics,
    SessionMessagingMetricsSnapshot, SessionMessenger, SessionMessengerAdmission,
    SessionMessengerError, SessionMessengerReceipt, SessionProviderMessage, SessionRunRegistration,
    SessionRunRegistrationError, SessionRuntimeInstruction, ShellCommandHook, ShellHookEvent,
};
pub use agent::{FileSessionInbox, SessionIndexEntry};
pub use agent::{
    SessionAuthorityConflict, SessionAuthorityIdentity, SupervisorBootstrapReceipt,
    SupervisorLinkObservation, SupervisorManagedLink, SupervisorManagementMutation,
    SupervisorManagementReceipt, SupervisorManagementRequest, SupervisorManagementState,
    SupervisorReference, SupervisorScopeObservation, SupervisorSessionService,
    DEFAULT_SUPERVISOR_SESSION_ID, MAX_SUPERVISOR_LINKS, MAX_SUPERVISOR_PROJECTS,
    MAX_SUPERVISOR_SESSION_ID_BYTES, SUPERVISOR_MANAGEMENT_SCHEMA_VERSION,
};

// Tool catalog surfaced by `agent::mod`.
pub use agent::{
    builtin_tool_names, builtin_tool_specs, BuiltinTool, ToolSpec, CANONICAL_TOOL_NAMES,
};
