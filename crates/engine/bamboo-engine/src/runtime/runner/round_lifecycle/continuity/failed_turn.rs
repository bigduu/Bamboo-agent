//! A failed run can leave two consecutive human inputs on the next wire.
//! Carry a fact across startup, never an instruction to retry or cancel.
use crate::runtime::config::UntrustedExecutionInputs;
use crate::runtime::config::{sdk_message_digest, AgentLoopConfig};
use bamboo_domain::{
    ContextBlock, ContextBlockPriority, ContextBlockStability, ContextBlockType, Message, Role,
    Session, SessionInboxReceipt,
};
use bamboo_orchestration::session_capabilities::{SessionCapabilities, SessionRole};

/// An opaque receipt for a previously failed direct chat. An admission
/// observation only. It neither authorizes work nor modifies history.
#[derive(Clone)]
pub struct FailedTurn {
    receipt: SessionInboxReceipt,
    digest: [u8; 32],
    checkpoint: chrono::DateTime<chrono::Utc>,
}

fn direct_input(session: &Session, row: &Message) -> bool {
    !row.compressed
        && row.compression_level == 0
        && super::admitted_envelope(session, row).is_some_and(|input| {
            input.thread_id.is_none()
                && input.in_reply_to.is_none()
                && input.attempt.is_none()
                && input.correlation_id.is_none()
        })
}

pub(crate) fn unique_index(rows: &[Message], row: &Message) -> Option<usize> {
    let mut found = rows.iter().enumerate().filter(|(_, m)| m.id == row.id);
    let (index, candidate) = found.next()?;
    (candidate == row && found.next().is_none()).then_some(index)
}

fn ordinary(session: &Session) -> bool {
    bamboo_domain::SessionCallerReference::from(session).is_ordinary_root()
        && session.supervisor_management.is_none()
        && !session.is_project_manager_session()
        && !session.root_orchestration_only_enabled()
        && session.parent_created_at.is_none()
        && !crate::ticket_runtime::is_managed_work_root(session)
}

impl UntrustedExecutionInputs {
    /// Bind the pre-delivery witness only to its own fresh HTTP admission.
    /// Admission-only, replay, resume and queued handoffs have no witness.
    pub fn bind_failed_turn(&mut self, failed: &FailedTurn, id: &str, generation: u64) {
        if failed.receipt.generation.checked_add(1) == Some(generation)
            && matches!(self.observations(), [input] if input.input_id() == id)
        {
            self.failed_turn = Some(failed.clone());
        }
    }
}

impl FailedTurn {
    /// Observe the authoritative session under the chat admission lock,
    /// before constructing or delivering a new input. Startup is too late:
    /// queued handoffs can see an error that occurred after their submission.
    pub fn capture(session: &Session) -> Option<Self> {
        if session.last_run_status().as_deref() != Some("error")
            || session.last_run_error().is_none_or(|e| e.trim().is_empty())
            || !ordinary(session)
            || session.has_runtime_wait()
            || session.has_pending_injected_messages()
            || session.agent_runtime_state.as_ref()?.status
                != bamboo_domain::AgentStatusState::Failed
            || session.task_list.as_ref().is_some_and(|list| {
                list.items
                    .iter()
                    .any(|item| item.status != bamboo_domain::TaskItemStatus::Completed)
            })
        {
            return None;
        }
        let (row, prior) = session.messages.split_last()?;
        let cursor = session.session_inbox_admission()?;
        let receipt = cursor.receipt_for(&row.id)?;
        if cursor.latest_admitted_id()? != &receipt.id
            || receipt.generation != cursor.last_observed_sequence
            || receipt.generation != cursor.last_admitted_sequence
            || session
                .agent_runtime_state
                .as_ref()?
                .last_human_input
                .as_ref()?
                .at
                != row.created_at
            || !direct_input(session, row)
            || prior.last().is_some_and(|m| match m.role {
                Role::Assistant => m.tool_calls.as_ref().is_some_and(|calls| !calls.is_empty()),
                Role::System => false,
                _ => true,
            })
        {
            return None;
        }
        Some(Self {
            receipt,
            digest: sdk_message_digest(row),
            checkpoint: chrono::Utc::now(),
        })
    }

    fn anchor(
        &self,
        session: &Session,
        visible: &[Message],
        current: &SessionInboxReceipt,
    ) -> Option<usize> {
        let cursor = session.session_inbox_admission()?;
        if current.generation != self.receipt.generation.checked_add(1)?
            || cursor.latest_admitted_id()? != &current.id
            || cursor.receipt_for(self.receipt.id.as_str())? != self.receipt
            || cursor.receipt_for(current.id.as_str())? != *current
        {
            return None;
        }
        let i = session
            .messages
            .windows(2)
            .position(|w| w[0].id == self.receipt.id.as_str() && w[1].id == current.id.as_str())?;
        let (previous, next) = (&session.messages[i], &session.messages[i + 1]);
        // Already queued input can be handed off while status still says error.
        // Do not infer a fresh request from admission order or from its text.
        if next.created_at <= self.checkpoint
            || sdk_message_digest(previous) != self.digest
            || !direct_input(session, next)
        {
            return None;
        }
        let index = unique_index(visible, next)?;
        (unique_index(visible, previous)? + 1 == index).then_some(index)
    }
}

pub(crate) fn boundary<'a>(
    config: &AgentLoopConfig,
    session: &Session,
    visible: &'a [Message],
) -> Option<(&'a Message, ContextBlock)> {
    let inputs = config.initial_untrusted_inputs()?;
    let failed = inputs.failed_turn.as_ref()?;
    let [input] = inputs.observations() else {
        return None;
    };
    let receipt = crate::runtime::managers::lifecycle::root_human_input_receipt(config, session)?;
    if input.input_id() != receipt.id.as_str()
        || !ordinary(session)
        || SessionCapabilities::observe(
            session,
            config.capability_observations,
            config.permission_mode.unwrap_or_default(),
            config.guidance_active_run_id.as_deref(),
            config.ticket_worker_plan.is_some(),
            false,
        )
        .role
            != SessionRole::Root
        || config.active_goal().is_some()
        || config.paced_loop_turn.is_some()
        || config.effective_counted_loop().is_some()
    {
        return None;
    }
    let index = failed.anchor(session, visible, &receipt)?;
    let block = ContextBlock::new(
        ContextBlockType::RecoverySnapshot,
        ContextBlockPriority::High,
        ContextBlockStability::RoundDynamic,
        "New input after an unsuccessful turn",
        "The previous run ended in error without an assistant reply. Follow the next user message as the current request. Continue the earlier task if requested. Do not assume earlier work succeeded.",
    );
    Some((&visible[index], block))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::SessionMessageEnvelope;

    fn push(session: &mut Session, text: &str, generation: u64) -> SessionInboxReceipt {
        let mut input = SessionMessageEnvelope::user_input(&session.id, text);
        input.created_at =
            session.updated_at.max(chrono::Utc::now()) + chrono::Duration::microseconds(1);
        session.add_message(input.to_provider_message().unwrap());
        session.updated_at = input.created_at + chrono::Duration::microseconds(1);
        session
            .agent_runtime_state
            .get_or_insert_with(|| bamboo_domain::AgentRuntimeState::new("test"))
            .set_last_human_input(bamboo_domain::HumanInputMark::user(input.created_at));
        session
            .session_inbox_admission_mut()
            .record(input.id.clone(), generation);
        SessionInboxReceipt {
            id: input.id,
            generation,
        }
    }

    fn rejected() -> Session {
        let mut session = Session::new("root", "model");
        push(&mut session, "previous request", 1);
        session.set_last_run_status("error");
        session.agent_runtime_state.as_mut().unwrap().status =
            bamboo_domain::AgentStatusState::Failed;
        session.set_last_run_error("synthetic provider error");
        session
    }

    #[test]
    fn failed_turn_marks_only_the_live_projection_of_two_separate_inputs() {
        let mut session = rejected();
        let prior = FailedTurn::capture(&session);
        let next = push(&mut session, "continue", 2);
        session.set_last_run_status("running");
        session.clear_last_run_error();
        assert_eq!(
            prior.and_then(|p| p.anchor(&session, &session.messages, &next)),
            Some(session.messages.len() - 1)
        );
    }

    #[test]
    fn requires_a_terminal_failure_and_one_unanswered_direct_input() {
        for status in ["pending", "running", "suspended", "completed", "cancelled"] {
            let mut session = rejected();
            session.set_last_run_status(status);
            assert!(FailedTurn::capture(&session).is_none());
        }
        let mut session = rejected();
        session.clear_last_run_error();
        assert!(FailedTurn::capture(&session).is_none());
        let mut session = rejected();
        session.agent_runtime_state = None;
        assert!(FailedTurn::capture(&session).is_none());
        let mut session = rejected();
        session.session_inbox_admission_mut().last_observed_sequence += 1;
        assert!(FailedTurn::capture(&session).is_none());
        let mut session = rejected();
        push(&mut session, "one more", 2);
        assert!(FailedTurn::capture(&session).is_none());
        let mut session = rejected();
        session.add_message(Message::tool_result("call", "done"));
        assert!(FailedTurn::capture(&session).is_none());
        let mut session = rejected();
        session.messages.last_mut().unwrap().content = "edited".into();
        assert!(FailedTurn::capture(&session).is_none());
    }

    #[test]
    fn refuses_queue_overlap_or_a_different_current_receipt() {
        let mut session = rejected();
        let mut prior = FailedTurn::capture(&session).unwrap();
        let next = push(&mut session, "previous request", 2);
        assert!(prior.anchor(&session, &session.messages, &next).is_some());
        let mut wrong = next.clone();
        wrong.generation += 1;
        assert!(prior.anchor(&session, &session.messages, &wrong).is_none());
        prior.checkpoint = session.messages.last().unwrap().created_at;
        assert!(prior.anchor(&session, &session.messages, &next).is_none());
        prior.checkpoint += chrono::Duration::seconds(1);
        assert!(prior.anchor(&session, &session.messages, &next).is_none());
    }

    #[test]
    fn requires_unchanged_visible_originals_and_current_ownership() {
        let mut session = rejected();
        let prior = FailedTurn::capture(&session).unwrap();
        let next = push(&mut session, "new task", 2);
        let mut duplicate = session.messages.clone();
        duplicate.push(duplicate.last().unwrap().clone());
        assert!(prior.anchor(&session, &duplicate, &next).is_none());
        let mut visible = session.messages.clone();
        let last = visible.len() - 1;
        visible[last - 1].compressed = true;
        assert!(prior.anchor(&session, &visible, &next).is_none());
        assert!(prior.anchor(&session, &visible[last..], &next).is_none());
        session.add_message(Message::assistant("ok", None));
        assert!(prior.anchor(&session, &session.messages, &next).is_some());
        push(&mut session, "later", 3);
        assert!(prior.anchor(&session, &session.messages, &next).is_none());
    }

    #[test]
    fn excludes_guidance_and_nonstandard_modes() {
        let mut session = rejected();
        let mut msg = SessionMessageEnvelope::user_input(&session.id, "guidance");
        msg.correlation_id = Some("session-guidance".into());
        assert!(!direct_input(&session, &msg.to_provider_message().unwrap()));
        session.set_root_orchestration_only(true).unwrap();
        assert!(FailedTurn::capture(&session).is_none());
        session.set_root_orchestration_only(false).unwrap();
        session.parent_created_at = Some(session.created_at);
        assert!(FailedTurn::capture(&session).is_none());
    }
}
