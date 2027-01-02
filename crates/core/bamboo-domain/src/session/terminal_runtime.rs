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

// Apply only on persisted Session reads. Fresh requests still go through
// strict admission. Never turn a retired predicate into delivery evidence.
fn restore_waits(mut state: AgentRuntimeState) -> AgentRuntimeState {
    fn discard(wait: &mut super::ConditionWait) -> bool {
        let previous = wait.conditions.len();
        wait.conditions
            .retain(|c| c.kind != super::ConditionKind::Retired);
        if matches!(wait.source(), Some(super::DeliverySource::Retired { .. })) {
            return true;
        }
        // Delivery requires every original observation. Keep no weaker
        // substitute if even one of those observations is no longer available.
        previous != wait.conditions.len()
            && (wait.delivery
                || wait.conditions.is_empty()
                || wait.quorum.is_some_and(|n| n > wait.conditions.len()))
    }

    let mut removed = None;
    if state
        .waiting_for_conditions
        .as_mut()
        .is_some_and(|w| discard(&mut w.request))
    {
        state.waiting_for_conditions = None;
        removed = Some("waiting_for_conditions");
    }
    if let Some(old) = state.waiting_for_bash.as_mut() {
        if old.conditions.as_deref_mut().is_some_and(discard) {
            old.conditions = None;
            if old.bash_ids.is_empty() {
                state.waiting_for_bash = None;
                removed = Some("waiting_for_bash");
            }
        }
    }
    let Some(reason) = removed else {
        return state;
    };
    if !state.has_background_wait()
        && state.waiting_for_children.is_none()
        && state.suspension.as_ref().is_none_or(|s| s.reason == reason)
    {
        state.suspension = None;
        if state.status == AgentStatusState::Suspended {
            state.status = AgentStatusState::Idle;
        }
    }
    state
}

pub(super) fn restored_runtime<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<AgentRuntimeState>, D::Error> {
    use serde::Deserialize;
    Ok(Option::<AgentRuntimeState>::deserialize(d)?.map(restore_waits))
}

impl Session {
    /// Read only the compatibility mirror. Malformed and missing entries
    /// are distinct for callers that must verify the recorded run identity.
    pub fn legacy_runtime_state(&self) -> serde_json::Result<Option<AgentRuntimeState>> {
        self.metadata
            .get(RUNTIME_MIRROR)
            .map(|raw| serde_json::from_str(raw).map(restore_waits))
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
    fn retired_waits_cannot_suspend_a_restored_session_or_complete_a_live_condition() {
        use serde_json::json;
        for legacy in [false, true] {
            for (mixed, delivery) in [(false, false), (true, false), (true, true)] {
                let mut session = Session::new("ordinary", "model");
                let mut runtime = serde_json::to_value(AgentRuntimeState::new("saved")).unwrap();
                let mut conditions = vec![
                    json!({"kind":"ticket_accepted","target":"d7e94fa8-7d20-4872-bf55-f3bbf84c6976"}),
                ];
                if mixed {
                    conditions.push(json!({"kind":"task_completed","target":"change"}));
                }
                let request =
                    json!({"deadline_ms":5000,"delivery":delivery,"conditions":conditions});
                let now = chrono::Utc::now();
                let reason = if legacy {
                    "waiting_for_bash"
                } else {
                    "waiting_for_conditions"
                };
                runtime["status"] = json!("suspended");
                runtime["suspension"] =
                    json!({"reason":reason,"suspended_at":now,"resumable":true});
                runtime[reason] = if legacy {
                    json!({"registered_at":now,"conditions":request,"timeout_at":null})
                } else {
                    json!({"registered_at":now,"request":request})
                };
                session.set_raw_metadata(RUNTIME_MIRROR, runtime.to_string());
                let mut doc = serde_json::to_value(&session).unwrap();
                doc["agent_runtime_state"] = runtime;
                let loaded: Session = serde_json::from_value(doc).unwrap();
                let state = loaded.runtime_state().unwrap();
                assert_eq!(
                    state.as_ref(),
                    &loaded.legacy_runtime_state().unwrap().unwrap()
                );
                let still_waiting = mixed && !delivery;
                assert_eq!(state.has_background_wait(), still_waiting);
                if still_waiting {
                    let remaining = &state.condition_plan().unwrap().conditions;
                    assert_eq!(remaining.len(), 1);
                    assert_eq!(remaining[0].target, "change");
                    assert_eq!(state.status, AgentStatusState::Suspended);
                } else {
                    assert!(state.suspension.is_none());
                    assert_eq!(state.status, AgentStatusState::Idle);
                }
            }
        }
    }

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
