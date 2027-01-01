//! The first decision on a fresh assignment or direct parent follow-up.
//! Consulting an existing member does not require authority to create one.
use super::{untargeted_chat, AgentLoopConfig, Callable, RequestRoutes, Session, SessionRole};
use crate::session_app::child_session::result_projection::plain_child_report_message;
use bamboo_domain::{
    MessagePhase, Role, SessionMessageBody, SessionMessageEnvelope, SessionMessageKind,
    SessionMessageSource,
};
use serde::Deserialize;

impl RequestRoutes<'_> {
    pub(super) fn starts_assignment(&self, config: &AgentLoopConfig) -> bool {
        let child = self.session;
        let budget = config.run_budget;
        let generation = child.child_launch_generation();
        if !matches!(
            self.policy.role,
            SessionRole::Child | SessionRole::RestrictedChild
        ) || generation == 0
            || child.is_child_launch_cancelled(generation)
            || child.has_runtime_wait()
            || child.has_pending_injected_messages()
            || child.has_pending_question()
            || child.conversation_summary.is_some()
            || child.agent_runtime_state.as_ref().is_some_and(|s| {
                s.round.current_round != 0
                    || s.round.total_tool_calls != 0
                    || s.round.total_subagents_spawned != 0
                    || s.round.total_prompt_tokens != 0
                    || s.round.total_completion_tokens != 0
            })
            || budget.max_rounds.is_some_and(|n| n <= 1)
            || budget.max_tool_calls == Some(0)
            || budget.max_total_tokens == Some(0)
        {
            return false;
        }
        if generation > 1 {
            return parent_followup(child);
        }
        let Some((input, prefix)) = child.messages.split_last() else {
            return false;
        };
        child
            .session_inbox_admission()
            .and_then(|a| a.latest_admitted_id())
            .is_none()
            && bamboo_domain::is_new_user_request(input)
            && !input.compressed
            && input.metadata_value("session_message").is_none()
            && prefix.iter().all(|m| m.role == Role::System)
    }

    pub(super) fn worker_advice(&self, config: &AgentLoopConfig) -> Option<&'static str> {
        let child = self.session;
        if self.policy.role != SessionRole::Child
            || self.policy.max_depth.is_none()
            || self.route("SubAgent", Some("chat")) != Callable
            || child.subagent_type().as_deref() != Some("worker")
            || config.run_budget.max_subagents == Some(0)
            || !untargeted_chat(self.eligible)
            || !untargeted_chat(self.wire)
            || !self.starts_assignment(config)
        {
            return None;
        }
        if child.child_launch_generation() > 1 {
            return Some(
                " Current evidence. Format if asked. Split only as explicitly authorized now within budget.",
            );
        }
        // Avoid turning a split into a chain of relays. Depth affects wording only.
        Some(if child.spawn_depth == 1 {
            " As Worker, split only as explicitly authorized within budget. Honor named roles."
        } else {
            " Keep your role. Avoid full handoffs. Split as explicitly authorized within budget."
        })
    }
}

// Reused members receive an Inbox message rather than a new assignment frame.
// Only the immediate transition from a final reply to a direct parent message
// is eligible. A higher launch generation alone can also mean retry or wake.
fn parent_followup(child: &Session) -> bool {
    let [.., reply, input] = child.messages.as_slice() else {
        return false;
    };
    let Some(cursor) = child.session_inbox_admission() else {
        return false;
    };
    let Some(receipt) = cursor.receipt_for(&input.id) else {
        return false;
    };
    if cursor.latest_admitted_id() != Some(&receipt.id)
        || cursor.last_observed_sequence != receipt.generation
        || cursor.last_admitted_sequence != receipt.generation
        || reply.role != Role::Assistant
        || reply.phase != Some(MessagePhase::FinalAnswer)
        || !plain_child_report_message(reply)
        || (reply.metadata.is_some() && !reply.has_only_final_reply_turn_stats())
        || reply.created_at < child.created_at
        || input.created_at < reply.created_at
        || input.role != Role::User
        || !plain_child_report_message(input)
    {
        return false;
    }
    let Some(marker) = input.metadata_value("session_message") else {
        return false;
    };
    let Ok(peer) = SessionMessageEnvelope::deserialize(marker) else {
        return false;
    };
    peer.kind == SessionMessageKind::PeerMessage
        && peer.created_at == input.created_at
        && peer.target_session_id == child.id
        && matches!(&peer.source, SessionMessageSource::Session { session_id }
            if child.parent_session_id.as_ref() == Some(session_id))
        && peer.thread_id.is_none()
        && peer.in_reply_to.is_none()
        && peer.attempt.is_none()
        && peer.correlation_id.is_none()
        && matches!(&peer.body, SessionMessageBody::Content(body)
            if body.parts.is_empty() && body.skill_request.is_none() && body.root_orchestration_prompt.is_none())
        && bamboo_domain::is_matching_session_message(input, &peer)
}
