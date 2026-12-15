//! Server-only tools and tool executors.
//!
//! These tools are registered only when running the Bamboo HTTP server.
//! They may depend on `AppState` components (storage, schedulers, etc.).
//!
//! Framework-agnostic tools (MemoryTool, OverlayToolExecutor, SubAgentTool,
//! etc.) live in the `bamboo-server-tools` crate. This module re-exports them
//! for convenience and keeps the server-bound glue (`ChildSessionAdapter`,
//! `ScheduleTasksTool`) that wires those tools to `AppState` via ports.

// Re-export framework-agnostic tools from the bamboo-server-tools crate.
pub use bamboo_server_tools::{
    assemble_legacy_skill_tools, ArchiveContextTool, AskAgentTool, ClusterTool, CompactContextTool,
    DeployAgentTool, DeployedRegistry, LedgerScheduleBridge, LedgerTool,
    LegacySkillContextRegistry, LoadSkillTool, MemoryTool, NotificationDispatcher, NotifyTool,
    OverlayToolExecutor, ProjectTool, ProjectWorkspaceTool, ReadSkillResourceTool,
    SessionInspectorTool, SubAgentTool, ToolSurface, ToolSurfaceFactory,
};

pub mod browser;
pub mod browser_eval;
pub mod child_session_adapter;
pub(crate) mod diagnostics;
pub(crate) mod extensions;
pub mod model_catalog;
pub mod notify_dispatcher;
pub mod ticket_dispatch_adapter;
pub mod ticket_tools;

// Integration tests that wire `SubAgentTool` to a real `ChildSessionAdapter`
// (the tool itself + its pure unit tests live in `bamboo-server-tools`).
#[cfg(test)]
mod sub_agent_tests;

pub type SubagentModelResolver = std::sync::Arc<
    dyn Fn(String) -> futures::future::BoxFuture<'static, Option<bamboo_domain::ProviderModelRef>>
        + Send
        + Sync,
>;
pub type OptionalSubagentModelResolver = Option<SubagentModelResolver>;

// Re-export server-specific tool types for convenience
pub use browser::BrowserTool;
pub use browser_eval::BrowserEvalTool;
pub use child_session_adapter::ChildSessionAdapter;
pub use model_catalog::RegistryModelCatalog;
pub use notify_dispatcher::ServerNotificationDispatcher;
