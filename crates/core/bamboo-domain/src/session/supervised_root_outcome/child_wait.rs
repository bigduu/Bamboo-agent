//! A managed Root may park many times while its children finish. Keep the
//! membership of each actual wait beside its suspended run. Only the owned
//! Inbox writer can carry the original notification request to a successor.
use super::*;
use crate::{AgentStatusState, SessionMessageSource};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupervisedChildWait {
    registered_at: DateTime<Utc>,
    admitted_through: u64,
    targets: Vec<String>,
}

impl SupervisedChildWait {
    /// Only the runner writes this marker, after the locked wait commit.
    /// The coordinator can legitimately clear the lease before the final
    /// writer sees Main. Preserve evidence of that exact join, never rearm it.
    pub const JOIN: &'static str = "goal_child_join_v1";

    pub(super) fn released(main: &Session, fence: &ActorActivationFence) -> Option<Self> {
        let runtime = main.agent_runtime_state.as_ref()?;
        let receipt = main.messages.last()?;
        let meta = receipt.metadata.as_ref()?;
        let join = meta.get(Self::JOIN)?;
        if main.id != fence.actor_id
            || (runtime.run_id != main.id && runtime.run_id != fence.run_id)
            || runtime.waiting_for_children.is_some()
            || runtime.has_background_wait()
            || runtime
                .suspension
                .as_ref()
                .is_some_and(|s| s.reason != "waiting_for_children")
            || main
                .metadata
                .get("runtime.suspend_reason")
                .is_some_and(|s| s != "waiting_for_children")
            || main.has_pending_question()
            || main.root_final_message_candidate.is_some()
            || receipt.role != Role::Tool
            || receipt.tool_success != Some(true)
            || !matches!(
                meta["tool_name"].as_str(),
                Some("SubAgent" | "Task" | "session_message")
            )
            || join["run_id"] != fence.run_id
            || join["admitted_through"] != main.session_inbox_admission()?.last_admitted_sequence
        {
            return None;
        }
        let proof = Self {
            registered_at: serde_json::from_value(join["registered_at"].clone()).ok()?,
            admitted_through: join["admitted_through"].as_u64()?,
            targets: serde_json::from_value(join["targets"].clone()).ok()?,
        };
        proof.valid().then_some(proof)
    }

    pub(super) fn capture(main: &Session, fence: &ActorActivationFence) -> Option<Self> {
        let runtime = main.agent_runtime_state.as_ref()?;
        let wait = runtime.waiting_for_children.as_ref()?;
        // Ordinary Root pipelines can retain the Session ID across activations.
        // The owned final writer has already matched the exact Actor fence.
        if main.id != fence.actor_id
            || (runtime.run_id != main.id && runtime.run_id != fence.run_id)
            || runtime.status != AgentStatusState::Suspended
            || runtime.has_background_wait()
            || main.has_pending_question()
            || main
                .metadata
                .get("runtime.suspend_reason")
                .is_some_and(|reason| reason != "waiting_for_children")
            || runtime
                .suspension
                .as_ref()
                .is_some_and(|s| s.reason != "waiting_for_children")
        {
            return None;
        }
        let proof = Self {
            registered_at: wait.registered_at,
            admitted_through: main.session_inbox_admission()?.last_admitted_sequence,
            targets: wait.child_session_ids.clone(),
        };
        proof.valid().then_some(proof)
    }

    pub(super) fn valid(&self) -> bool {
        self.admitted_through > 0
            && !self.targets.is_empty()
            && self.targets.iter().all(|id| !id.trim().is_empty())
    }

    fn matches(
        &self,
        envelope: &SessionMessageEnvelope,
        predecessor: &SupervisedRootOutcomeFact,
        main: &Session,
    ) -> bool {
        if let Some(expiry) = envelope.child_wait_expiry() {
            return expiry.matches_lifetime(main)
                && expiry.actor_activation_id == predecessor.activation_id
                && (expiry.run_id == main.id || expiry.run_id == predecessor.run_id)
                && expiry.wait.registered_at == self.registered_at
                && expiry.wait.child_session_ids == self.targets;
        }
        coordinator_child(envelope).is_some_and(|child| {
            let fenced = envelope.child_outcome_waits_for_run(&predecessor.run_id);
            if self.targets.iter().any(|id| id == child)
                && envelope.created_at >= self.registered_at
            {
                return fenced || direct_child_correlation(envelope, child);
            }
            // The first new child may finish while other creates in this
            // same wave are still being admitted. A stale chat/rework of
            // an old child cannot use this path.
            if (fenced || direct_child_correlation(envelope, child))
                && envelope.created_at <= self.registered_at
                && self.fast_goal_launch(main, predecessor, child, envelope.created_at)
            {
                return true;
            }
            // A fast child can leave the active set before wait-all takes
            // its snapshot. Its fenced result may head the successor queue.
            fenced && self.launched_before_wait_all(main, predecessor, child, envelope.created_at)
        })
    }

    fn fast_goal_launch(
        &self,
        main: &Session,
        predecessor: &SupervisedRootOutcomeFact,
        child: &str,
        completed: DateTime<Utc>,
    ) -> bool {
        let Some(join) = main
            .messages
            .last()
            .and_then(|m| m.metadata.as_ref())
            .and_then(|m| m.get(Self::JOIN))
        else {
            return false;
        };
        if join["run_id"] != predecessor.run_id
            || join["admitted_through"] != self.admitted_through
            || join["registered_at"] != serde_json::json!(self.registered_at)
            || join["targets"] != serde_json::json!(self.targets)
        {
            return false;
        }
        let Some(start) = main.messages.iter().rposition(|m| m.role != Role::Tool) else {
            return false;
        };
        let dispatch = &main.messages[start];
        let receipts = &main.messages[start + 1..];
        if dispatch.role != Role::Assistant || completed < dispatch.created_at {
            return false;
        }
        dispatch.tool_calls.as_ref().is_some_and(|calls| {
            calls.len() == receipts.len()
                && calls.iter().any(|call| {
                    call.function.name == "SubAgent"
                        && serde_json::from_str::<serde_json::Value>(&call.function.arguments)
                            .is_ok_and(|a| a["target"].is_null() && a["message"].is_string())
                        && receipts.iter().any(|row| {
                            row.tool_success == Some(true)
                                && row.tool_call_id.as_deref() == Some(&call.id)
                                && row
                                    .metadata
                                    .as_ref()
                                    .is_some_and(|m| m["tool_name"] == "SubAgent")
                                && serde_json::from_str::<serde_json::Value>(&row.content)
                                    .is_ok_and(|r| {
                                        r["actor_id"] == child
                                            && r["observed_status"] == "running_in_background"
                                    })
                        })
                })
        })
    }

    fn launched_before_wait_all(
        &self,
        main: &Session,
        predecessor: &SupervisedRootOutcomeFact,
        child: &str,
        completed_at: DateTime<Utc>,
    ) -> bool {
        if completed_at > self.registered_at {
            return false;
        }
        let Some(trigger) = predecessor.inputs.first() else {
            return false;
        };
        let Some(start) = main
            .messages
            .iter()
            .rposition(|m| m.id == trigger.receipt_id.as_str())
        else {
            return false;
        };
        let Some((wait, before)) = main.messages[start + 1..].split_last() else {
            return false;
        };
        let successful_tool = |row: &Message| {
            row.role == Role::Tool
                && row.tool_success == Some(true)
                && row
                    .metadata
                    .as_ref()
                    .is_some_and(|meta| meta["tool_name"] == "SubAgent")
        };
        successful_tool(wait)
            && wait
                .metadata
                .as_ref()
                .is_some_and(|meta| meta["subagent_wait_all"] == true)
            && completed_at >= main.messages[start].created_at
            && before.iter().any(|m| {
                successful_tool(m)
                    && serde_json::from_str::<serde_json::Value>(&m.content).is_ok_and(|r| {
                        r["actor_id"] == child && r["observed_status"] == "running_in_background"
                    })
            })
    }
}

fn direct_child_correlation(envelope: &SessionMessageEnvelope, child: &str) -> bool {
    envelope
        .correlation_id
        .as_deref()
        .and_then(|value| value.strip_prefix("child_completion:"))
        == Some(child)
}

/// This classifies an already owned, admitted input. It neither opens the
/// Runtime startup route nor treats the child's prose as proof of success.
pub(super) fn coordinator_child(envelope: &SessionMessageEnvelope) -> Option<&str> {
    let SessionMessageBody::ChildOutcome(body) = &envelope.body else {
        return None;
    };
    let child = body.child_session_id.as_str();
    let meta = &body.provider_message.as_ref()?.metadata;
    (envelope.kind == SessionMessageKind::ChildOutcome
        && matches!(&envelope.source, SessionMessageSource::Runtime { subsystem } if subsystem == "child_completion_coordinator")
        && envelope.id.as_str().strip_prefix("stable-").is_some_and(crate::is_lowercase_hex_64)
        && !child.trim().is_empty() && child != envelope.target_session_id
        && matches!(body.status.as_str(), "completed" | "error" | "cancelled" | "timeout" | "skipped")
        && meta.get("runtime_kind").and_then(|v| v.as_str()) == Some("child_completion_resume")
        && meta.get("child_session_id").and_then(|v| v.as_str()) == Some(child)
        && meta.get("child_status").and_then(|v| v.as_str()) == Some(body.status.as_str())
        && meta.get("child_completion_source").filter(|v| !v.is_null()).is_none_or(|source| {
            source["parent_session_id"] == envelope.target_session_id
                && source["child_session_id"] == child && source["status"] == body.status
        })
        && (direct_child_correlation(envelope, child)
            || envelope.correlation_id.as_deref().and_then(|value| value.strip_prefix("child_completion_after_run:")).is_some_and(valid_run_id)))
    .then_some(child)
}

impl SupervisedRootOutcomes {
    /// A sibling may already be fenced for the next activation when a
    /// partially resumed Manager starts a correction and parks again.
    /// Only the previous join, its intervening admitted siblings, and the
    /// exact fence on the delayed result can prove that this is the same job.
    fn delayed_sibling(
        &self,
        current: &SupervisedRootOutcomeFact,
        wait: &SupervisedChildWait,
        main: &Session,
        event: &SessionMessageEnvelope,
    ) -> bool {
        let Some(child) = coordinator_child(event) else {
            return false;
        };
        let Some(earlier) = self.facts.iter().rev().nth(1) else {
            return false;
        };
        let Some(batch) = &earlier.child_wait else {
            return false;
        };
        if current.resumed_from != Some(earlier.sequence)
            || earlier.conversation_reset_sha256 != current.conversation_reset_sha256
            || !event.child_outcome_waits_for_run(&current.run_id)
            || event.created_at < batch.registered_at
            || event.created_at > wait.registered_at
            || !batch.targets.iter().any(|id| id == child)
            || current.inputs.is_empty()
        {
            return false;
        }
        let members: std::collections::BTreeSet<_> =
            batch.targets.iter().map(String::as_str).collect();
        let admitted: std::collections::BTreeMap<_, _> = main
            .messages
            .iter()
            .filter(|m| m.role == Role::User)
            .map(|m| (m.id.as_str(), m))
            .collect();
        current.inputs.iter().all(|input| {
            input.supervisor_origin.is_none()
                && input.generation > batch.admitted_through
                && admitted
                    .get(input.receipt_id.as_str())
                    .and_then(|m| m.metadata.as_ref())
                    .and_then(|m| m.get("session_message"))
                    .and_then(|marker| {
                        serde_json::from_value::<SessionMessageEnvelope>(marker.clone()).ok()
                    })
                    .is_some_and(|prior| {
                        prior.id == input.receipt_id
                            && prior.target_session_id == main.id
                            && prior.created_at >= batch.registered_at
                            && coordinator_child(&prior)
                                .is_some_and(|id| id != child && members.contains(id))
                    })
        })
    }

    /// The first admitted input of the immediate successor must belong to the
    /// wait. A newer user turn, an unrelated child or a replay cannot inherit it.
    pub fn reserve_child_wait_resume(
        &mut self,
        fence: &ActorActivationFence,
        main: &Session,
        completion: &SessionMessageEnvelope,
        generation: u64,
    ) -> Result<bool, &'static str> {
        let Some(predecessor) = self.facts.last() else {
            return Ok(false);
        };
        let Some(wait) = &predecessor.child_wait else {
            return Ok(false);
        };
        let reset = main
            .conversation_reset_sha256()
            .map_err(|_| "Root outcome Main generation is invalid")?;
        if main.id != self.root_session_id
            || main.created_at != self.root_created_at
            || completion.target_session_id != main.id
            || main.has_pending_question()
            || main.session_inbox_admission().is_none_or(|cursor| {
                cursor.last_admitted_sequence != wait.admitted_through
                    || cursor.contains(&completion.id)
            })
            || generation <= wait.admitted_through
            || predecessor.conversation_reset_sha256 != reset
            || predecessor.run_id == fence.run_id
            || predecessor.attempt.checked_add(1) != Some(fence.attempt)
            || predecessor.lease_epoch >= fence.lease_epoch
            || self.material_inputs(predecessor).next().is_none()
            || (!wait.matches(completion, predecessor, main)
                && !self.delayed_sibling(predecessor, wait, main, completion))
        {
            return Ok(false);
        }
        self.reserve_with_predecessor(fence, reset.as_deref(), Some(predecessor.sequence))?;
        Ok(true)
    }
}
