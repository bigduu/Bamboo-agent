//! Optional Host port for observing and requesting cancellation of one Root run.
//!
//! A caller/target observation is a selector, not authority. Implementations
//! must retain canonical Supervisor and target-lifetime guards through the
//! exact-owner signal. A signal is not proof of final termination.

use async_trait::async_trait;
use bamboo_agent_core::tools::{ToolError, ToolResult};
use bamboo_domain::{
    AdmissionGate, SessionCallerReference, SessionInboxReceipt, SupervisorCurrentUserTarget,
};

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManagedOutcomeTarget {
    pub target_ref: SupervisorCurrentUserTarget,
    pub expected_run_id: String,
    pub after_sequence: u64,
    #[serde(default)]
    pub after_blocker_cursor: Option<u64>,
}

pub fn validate_outcome_targets(targets: &[ManagedOutcomeTarget]) -> Result<(), ToolError> {
    use bamboo_orchestration::managed_session::MAX_OUTCOME_TARGETS;
    let mut seen = std::collections::HashSet::new();
    if !(2..=MAX_OUTCOME_TARGETS).contains(&targets.len())
        || !targets
            .iter()
            .all(|entry| seen.insert(&entry.target_ref.session_id))
    {
        return Err(ToolError::InvalidArguments(format!(
            "wait_outcomes requires 2 to {MAX_OUTCOME_TARGETS} distinct Root Sessions"
        )));
    }
    Ok(())
}

#[async_trait]
pub trait SupervisedRootRunPort: Send + Sync {
    fn supports_delivery_verification(&self) -> bool {
        false
    }

    async fn verify_delivery(
        &self,
        _caller: &SessionCallerReference,
        _target: &SupervisorCurrentUserTarget,
        _expected_run_id: &str,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::Execution(
            "managed_delivery_verification_unavailable".into(),
        ))
    }

    async fn observe_run(
        &self,
        caller: &SessionCallerReference,
        target: &SupervisorCurrentUserTarget,
    ) -> Result<ToolResult, ToolError>;

    async fn observe_admission(
        &self,
        _caller: &SessionCallerReference,
        _target: &SupervisorCurrentUserTarget,
        _receipt: &SessionInboxReceipt,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::Execution(
            "managed_root_admission_unavailable".into(),
        ))
    }

    async fn wait_run(
        &self,
        _caller: &SessionCallerReference,
        _target: &SupervisorCurrentUserTarget,
        _expected_run_id: &str,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::Execution("managed_root_wait_unavailable".into()))
    }

    async fn wait_outcomes(
        &self,
        _caller: &SessionCallerReference,
        _targets: &[ManagedOutcomeTarget],
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::Execution(
            "managed_root_outcome_wait_unavailable".into(),
        ))
    }

    async fn decide_approval(
        &self,
        _caller: &SessionCallerReference,
        _target: String,
        _reference: &str,
        _decision: bamboo_tools::permission::PermissionDecisionKind,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::Execution(
            "managed_approval_handoff_unavailable".into(),
        ))
    }

    async fn cancel_run(
        &self,
        caller: &SessionCallerReference,
        target: &SupervisorCurrentUserTarget,
        expected_run_id: &str,
        gate: AdmissionGate,
    ) -> Result<ToolResult, ToolError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_outcomes_bound_the_whole_batch_and_reject_nonadjacent_duplicates() {
        let selection = |id: usize| {
            let session = bamboo_domain::Session::new(format!("root-{id}"), "local");
            ManagedOutcomeTarget {
                target_ref: SupervisorCurrentUserTarget::capture(&session).unwrap(),
                expected_run_id: format!("run-{id}"),
                after_sequence: 0,
                after_blocker_cursor: None,
            }
        };
        let all: Vec<_> = (0..9).map(selection).collect();
        assert!(validate_outcome_targets(&all[..1]).is_err());
        assert!(validate_outcome_targets(&all[..8]).is_ok());
        assert!(validate_outcome_targets(&all).is_err());
        assert!(validate_outcome_targets(&[selection(0), selection(1), selection(0)]).is_err());
    }
}
