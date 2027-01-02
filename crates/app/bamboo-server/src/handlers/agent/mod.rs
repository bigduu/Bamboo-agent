//! Core agent API handlers
//!
//! These handlers provide the core agent functionality including
//! chat, execution, event streaming, session management, and MCP.

// Name each public field once, keeping the response independent of private
// snapshot fields (for example a schedule's terminal marker and log monitor).
macro_rules! snapshot_view {
    ($source:ty => $(#[$attr:meta])* pub struct $view:ident {
        $($(#[$field_attr:meta])* pub $field:ident: $ty:ty,)+
    }) => {
        $(#[$attr])*
        pub struct $view {
            $($(#[$field_attr])* pub $field: $ty,)+
        }

        impl From<$source> for $view {
            fn from(source: $source) -> Self {
                Self { $($field: source.$field,)+ }
            }
        }
    };
}

pub mod actor_snapshot;
pub(crate) mod background_command;
pub mod bootstrap;
pub mod browser;
pub mod chat;
pub mod child_approval;
pub mod dead_letters;
pub mod delete;
pub mod dev;
pub(crate) mod draft_completion;
pub mod events;
pub mod execute;
pub mod guidance;
pub mod health;
pub mod history;
pub mod ledger;
pub(crate) mod llm_diagnostics;
pub(crate) mod local_chat;
pub mod mcp;
pub mod messages;
pub mod metrics;
pub mod named_agent_catalog;
pub mod notifications;
pub(crate) mod paced_loop;
pub mod plugin;
pub(crate) mod proactive;
pub mod projects;
pub mod prompt_presets;
pub mod respond;
pub mod run_output;
pub mod schedules;
pub mod sessions;
pub(crate) mod side_chat;
pub mod stop;
pub mod stream;
pub mod subagent_snapshot;
pub mod supervisor;
pub mod task;
pub mod tickets;
pub mod traces;
pub mod worktrees;
pub mod ws_v2;

async fn running_session_ids(
    state: &crate::app_state::AppState,
) -> std::collections::HashSet<String> {
    use crate::app_state::AgentStatus;
    state
        .agent_runners
        .read()
        .await
        .iter()
        .filter(|(_, runner)| matches!(runner.status, AgentStatus::Running))
        .map(|(id, _)| id.clone())
        .collect()
}
