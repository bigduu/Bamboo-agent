//! Host run identity and terminal read-model projection. These values are not
//! execution authority: Storage validates the current incarnation/activation.

use std::borrow::Cow;

use super::Session;
use crate::{AgentRuntimeState, AgentStatusState};

const RUNTIME_MIRROR: &str = "agent.runtime.state";
const HOST_RUN_ID: &str = "runtime.host_run_id";

/// Terminal child runs as recorded in the session index. Unknown statuses stay active.
pub fn is_terminal_child_status(status: &str) -> bool {
    matches!(
        status,
        "completed" | "error" | "timeout" | "cancelled" | "skipped"
    )
}

impl Session {
    /// Read only the compatibility mirror. Malformed and missing entries
    /// are distinct for callers that must verify the recorded run identity.
    pub fn legacy_runtime_state(&self) -> serde_json::Result<Option<AgentRuntimeState>> {
        self.metadata
            .get(RUNTIME_MIRROR)
            .map(|raw| serde_json::from_str(raw))
            .transpose()
    }

    /// Borrow the typed state, decoding legacy metadata only when it is absent.
    pub fn runtime_state(&self) -> Option<Cow<'_, AgentRuntimeState>> {
        self.agent_runtime_state
            .as_ref()
            .map(Cow::Borrowed)
            .or_else(|| self.legacy_runtime_state().ok().flatten().map(Cow::Owned))
    }

    /// Check both identities before publishing a repair or acquiring ownership.
    pub fn checked_runtime_id(&self) -> Result<Option<String>, &'static str> {
        let legacy = self
            .legacy_runtime_state()
            .map_err(|_| "runtime identity mirror is invalid")?;
        let typed = self.agent_runtime_state.as_ref();
        if typed
            .zip(legacy.as_ref())
            .is_some_and(|(a, b)| a.run_id != b.run_id)
        {
            return Err("runtime identity mirror differs");
        }
        Ok(typed.or(legacy.as_ref()).map(|state| state.run_id.clone()))
    }

    /// Refresh the compatibility copy after a host-side state transition.
    /// Leave it untouched if no typed state is present or serialization fails.
    pub fn sync_runtime_state_mirror(&mut self) {
        if let Some(raw) = self
            .agent_runtime_state
            .as_ref()
            .and_then(|state| serde_json::to_string(state).ok())
        {
            self.set_raw_metadata(RUNTIME_MIRROR, raw);
        }
    }

    /// A managed replacement must explicitly resume this Root before normal
    /// execution or Inbox wake can take ownership of its parked round.
    pub fn is_parked_for_planned_update(&self) -> bool {
        let parked = |state: &AgentRuntimeState| {
            state
                .suspension
                .as_ref()
                .is_some_and(|wait| wait.reason == super::PLANNED_UPDATE_SUSPEND_REASON)
        };
        self.metadata
            .get("runtime.suspend_reason")
            .is_some_and(|reason| reason == super::PLANNED_UPDATE_SUSPEND_REASON)
            || self.runtime_state().as_deref().is_some_and(parked)
    }

    /// Shape of a saved managed resume before the successor enters execution.
    /// Its Actor provenance and checkpoint revision are verified by Storage.
    pub fn is_initializing_planned_update_resume(&self) -> bool {
        self.last_run_status().as_deref() == Some("running")
            && self
                .agent_runtime_state
                .as_ref()
                .is_some_and(|state| state.status == AgentStatusState::Initializing)
            && !self.has_runtime_wait()
    }

    pub fn host_run_id(&self) -> Option<&str> {
        self.raw_metadata(HOST_RUN_ID)
    }

    pub fn set_host_run_id(&mut self, run_id: &str) {
        self.set_raw_metadata(HOST_RUN_ID, run_id);
        self.set_raw_metadata(
            "runtime.host_launch_generation",
            self.child_launch_generation().to_string(),
        );
        // Materialize the new Host runtime before its completion source can
        // bind the pipeline identity. Keep durable waits and accounting.
        if self.agent_runtime_state.is_none() {
            self.agent_runtime_state = self.legacy_runtime_state().ok().flatten();
        }
        if !self.has_runtime_wait() {
            let state = self
                .agent_runtime_state
                .get_or_insert_with(|| AgentRuntimeState::new(&self.id));
            state.status = AgentStatusState::Initializing;
            self.sync_runtime_state_mirror();
        }
    }

    pub fn host_run_matches_launch(&self) -> bool {
        match self.metadata.get("runtime.host_launch_generation") {
            Some(value) => value.parse::<u64>().ok() == Some(self.child_launch_generation()),
            None => self.host_run_id().is_none(),
        }
    }

    /// Project child and command waits from the current field or legacy mirror.
    pub fn persisted_wait_presence(&self) -> (bool, bool) {
        let presence = |state: &AgentRuntimeState| {
            (
                state.waiting_for_children.is_some(),
                state.has_background_wait(),
            )
        };
        self.runtime_state()
            .as_deref()
            .map(presence)
            .unwrap_or_default()
    }

    /// A completed activation may have handed execution to a durable wait.
    /// Neither a successful Worker return nor an absent runner clears it.
    pub fn has_runtime_wait(&self) -> bool {
        self.pending_question.is_some()
            || self
                .metadata
                .get("runtime.suspend_reason")
                .is_some_and(|s| !s.trim().is_empty())
            || self.runtime_state().is_some_and(|state| {
                state.status == AgentStatusState::Suspended
                    || state.suspension.is_some()
                    || state.waiting_for_children.is_some()
                    || state.has_background_wait()
                    || state
                        .plan_mode
                        .as_ref()
                        .is_some_and(|plan| plan.status == crate::PlanModeStatus::AwaitingApproval)
            })
    }

    /// Project an already trusted final outcome, preserving round/accounting
    /// data and the legacy mirror. Never infer terminal truth from typed state.
    pub fn synchronize_terminal_runtime_status(&mut self) {
        if self.has_runtime_wait() {
            return;
        }
        let status = match self.last_run_status().as_deref() {
            Some("completed" | "skipped") => AgentStatusState::Completed,
            Some("cancelled") => AgentStatusState::Cancelled,
            Some("error" | "failed" | "timeout") => AgentStatusState::Failed,
            _ => return,
        };
        if self.agent_runtime_state.is_none() {
            self.agent_runtime_state = self.legacy_runtime_state().ok().flatten();
        }
        // Legacy sources can bind the absence of a runtime identity. Adding
        // one after sealing would invalidate their exact completion proof.
        if self.agent_runtime_state.is_none()
            && self
                .metadata
                .contains_key("runtime.child_completion_source_v1")
        {
            return;
        }
        let state = self
            .agent_runtime_state
            .get_or_insert_with(|| AgentRuntimeState::new(&self.id));
        state.status = status;
        state.tools.active_tool_calls = 0;
        self.sync_runtime_state_mirror();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_reads_take_precedence_but_commits_require_consistent_run_identity() {
        let mut session = Session::new("session", "model");
        assert_eq!(session.checked_runtime_id(), Ok(None));
        assert!(session.runtime_state().is_none());

        session.agent_runtime_state = Some(AgentRuntimeState::new("previous"));
        session.sync_runtime_state_mirror();
        session.agent_runtime_state = None;
        assert!(matches!(session.runtime_state(), Some(Cow::Owned(_))));
        assert_eq!(session.checked_runtime_id(), Ok(Some("previous".into())));

        let mut current = AgentRuntimeState::new("current");
        current.status = AgentStatusState::Suspended;
        session.agent_runtime_state = Some(current);
        assert!(matches!(session.runtime_state(), Some(Cow::Borrowed(_))));
        assert!(session.has_runtime_wait());
        assert_eq!(
            session.checked_runtime_id(),
            Err("runtime identity mirror differs")
        );

        session.metadata.insert(RUNTIME_MIRROR.into(), "{".into());
        assert!(session.has_runtime_wait());
        assert_eq!(
            session.checked_runtime_id(),
            Err("runtime identity mirror is invalid")
        );

        session.sync_runtime_state_mirror();
        assert_eq!(session.checked_runtime_id(), Ok(Some("current".into())));
        session.agent_runtime_state = None;
        assert!(session.has_runtime_wait());
    }
}
