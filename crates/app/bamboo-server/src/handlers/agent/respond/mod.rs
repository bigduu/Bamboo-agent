//! User response API handler for interactive agent questions.
//!
//! This module provides HTTP endpoints for submitting user responses
//! when the agent asks questions via the `conclusion_with_options` tool.

mod handlers;
mod session;
mod types;

pub(crate) use handlers::{capture_approval_handoff, decide_delegated_approval, ApprovalDeadlines};
pub use handlers::{
    get_pending_question, list_supervisor_approval_cards, submit_permission_decision,
    submit_response,
};
pub use types::RespondRequest;
