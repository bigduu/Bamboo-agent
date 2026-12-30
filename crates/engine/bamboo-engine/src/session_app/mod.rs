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

/// Roles gaining a peer channel do not gain control of another run. Use the
/// same restriction for model schemas and the canonical sender at dispatch.
pub fn peer_messages_only(session: &bamboo_domain::Session) -> bool {
    use child_session::named_profile::{has_named_profile, NATIVE_LEAF_ROLE_HINT};

    session.is_project_manager_session()
        || crate::ticket_runtime::is_managed_work_root(session)
        || (session.kind == bamboo_domain::SessionKind::Child
            && (has_named_profile(session)
                || session.metadata.contains_key(NATIVE_LEAF_ROLE_HINT)
                || session
                    .metadata
                    .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
                || session
                    .metadata
                    .contains_key(bamboo_domain::CHILD_PACKET_BINDING_KEY)
                || session
                    .metadata
                    .contains_key(bamboo_domain::CHILD_PACKET_REQUIRED_KEY)))
}
