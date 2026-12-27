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
