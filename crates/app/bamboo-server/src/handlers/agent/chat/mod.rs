//! Chat API handler for creating and managing agent conversations.
//!
//! This module provides the HTTP endpoint for initiating chat sessions with the AI agent.

mod handler;
mod turn;
mod types;

#[cfg(test)]
pub(crate) use handler::admit_for_execute;
#[cfg(test)]
pub use handler::handler;
pub(crate) use handler::{recover_first_chat, resume_goal};
pub(crate) use handler::{GoalCommandResponse, HttpExecuteAdmission};
pub(crate) use turn::submit;
pub use types::{ChatImage, ChatRequest, ChatResponse};

#[cfg(test)]
mod tests;
