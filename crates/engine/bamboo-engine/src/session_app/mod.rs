//! Session management application logic.

pub mod approval_replay;
pub mod category_suggestion;
pub mod chat;
pub mod child_completion_coordinator;
pub(crate) mod child_result_frame;
pub mod child_session;
pub(crate) mod child_wait_policy;
pub mod correction_intent;
pub mod delivery;
pub mod errors;
pub mod execute;
pub mod execution_prep;
pub mod metadata;
pub mod no_progress;
pub mod provider_model;
pub mod repository;
pub mod resolution;
pub mod respond;
pub mod resume;
pub mod session_create;
pub mod skill_input;
pub mod write_scope;
pub use crate::runtime::runner::session_setup::legacy_skill_history::{
    plan_legacy_skill_history, LegacySkillHistoryPlan,
};
pub mod supervisor;
pub mod system_prompt;
pub mod truncation;
pub mod types;
