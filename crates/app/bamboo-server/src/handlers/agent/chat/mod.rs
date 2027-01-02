//! Chat API handler for creating and managing agent conversations.
//!
//! This module provides the HTTP endpoint for initiating chat sessions with the AI agent.

pub(crate) mod corrections;
mod handler;
mod task_retry;
mod turn;
mod types;

#[cfg(test)]
pub(crate) use handler::admit_for_execute;
#[cfg(test)]
pub use handler::handler;
pub(crate) use handler::{recover_first_chat, resume_goal};
pub(crate) use handler::{GoalCommandResponse, HttpExecuteAdmission};
pub(crate) use task_retry::start_task_retry;
pub(crate) use turn::{submit, Admission as ChatAdmission};
pub use types::{ChatImage, ChatRequest, ChatResponse};

/// Translate legacy Ultra to an ordinary tier using the execution path's
/// exact ceiling. Some model routes do not accept a named reasoning tier.
pub(crate) fn legacy_ultra_effort(
    state: &crate::app_state::AppState,
    config: &bamboo_config::Config,
    selected: Option<&bamboo_domain::ProviderModelRef>,
    model: &str,
) -> Option<bamboo_domain::ReasoningEffort> {
    let provider = selected.map_or_else(
        || config.effective_default_provider(),
        |target| &target.provider,
    );
    let provider_type = bamboo_engine::model_config_helper::resolve_provider_type(
        config,
        provider,
        &state.provider_registry,
    );
    bamboo_engine::runner::ultra_reasoning_effort(
        provider_type.as_deref(),
        selected.map_or(model, |target| &target.model),
    )
}
