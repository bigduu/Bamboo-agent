use std::{collections::HashMap, io};

use bamboo_domain::{
    ChildWaitPolicy, CommittedChildWaitExpiry, Message, Role, Session, SessionInboxError,
    SessionKind, SessionMessageBody, SessionMessageEnvelope, SessionMessageId, SessionMessageKind,
    SessionMessageSource, WaitingForChildrenState,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;

use super::{
    child_completion_id, is_error_like, is_terminal_child_status, read_runtime_state,
    ChildCompletion, ChildCompletionCoordinator, ChildCompletionSource,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReleasedChildReplay {
    Retry,
    Settled,
    PreparedNewOutcome,
}

#[derive(Deserialize)]
struct SubAgentWaitCall {
    action: String,
    child_session_ids: Option<Vec<String>>,
    wait_for: Option<ChildWaitPolicy>,
}

#[derive(Deserialize)]
struct SubAgentWaitResult {
    status: String,
    runtime_control: String,
    parent_session_id: String,
    child_session_ids: Vec<String>,
    wait_for: ChildWaitPolicy,
}

enum HistoricalWait<'a> {
    Absent,
    AwaitingToolResult,
    Accepted {
        call_id: &'a str,
        called_at: DateTime<Utc>,
        result: SubAgentWaitResult,
    },
}

pub(super) enum ReleasedWaitEvidence {
    Absent,
    Pending,
    Confirmed,
}

pub(super) fn ordinary_child_replay_candidate(child: &Session) -> bool {
    !child.has_runtime_wait() && ordinary_child_result_candidate(child)
}

/// A new wait prevents replay or reuse. It does not revoke an outcome
/// that was already delivered to the Parent by the completion coordinator.
pub(super) fn ordinary_child_result_candidate(child: &Session) -> bool {
    child.kind == SessionKind::Child
        && !matches!(
            child.subagent_type().as_deref(),
            Some("guardian" | "planner")
        )
        && !child
            .metadata
            .contains_key(crate::ticket_runtime::TICKET_DISPATCH_KEY)
        && !child
            .metadata
            .get(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
            .is_some_and(|value| value == "true")
}

pub(super) fn can_replay_after_child_wait(parent: &Session) -> bool {
    let runtime = read_runtime_state(parent);
    runtime.waiting_for_children.is_none()
        && !runtime.has_background_wait()
        && !parent.has_pending_question()
}

pub(super) fn inbox_envelope(message: &Message) -> Option<SessionMessageEnvelope> {
    let marker = message.metadata.as_ref()?.get("session_message")?;
    serde_json::from_value(marker.clone()).ok()
}

/// A successor fence can outlive the assignment that produced it. If the
/// parent inspected that result and reused the same Child before it yielded,
/// the old grant may now be the only pending wake for a newer, explicit wait.
/// Leave the grant and its position intact. The new completion (or steering)
/// will activate the parent and admit both messages in their original order.
impl ChildCompletionCoordinator {
    pub(super) async fn defer_prior_child_interrupt(
        &self,
        inbox: &dyn bamboo_domain::SessionInboxPort,
        parent_id: &str,
        backlog: bamboo_domain::SessionInboxBacklog,
    ) -> bool {
        if backlog.pending != 1 || backlog.claimed != 0 || !backlog.interrupt_pending() {
            return false;
        }
        let Ok(Some(parent)) = self.storage.load_runtime_control_plane(parent_id).await else {
            return false;
        };
        let Some(wait) = followup_wait(&parent, Utc::now()) else {
            return false;
        };
        let id = &wait.child_session_ids[0];
        let Ok(pending) = inbox.pending_child_outcomes(parent_id, id).await else {
            return false;
        };
        let [old] = pending.as_slice() else {
            return false;
        };
        let Some((birth, generation)) = prior_success(old, &parent, wait) else {
            return false;
        };

        // The Host publishes the next launch before an Inbox follow-up can
        // reach the new Child transcript. Check that generation directly.
        let Ok(Some(child)) = self
            .storage
            .load_child_wait_session(&parent, id, false)
            .await
        else {
            return false;
        };
        if child.id != *id
            || !super::waited_child_matches_parent(&child, &parent)
            || child.parent_created_at != Some(parent.created_at)
            || child.created_at != birth
            || child.created_at > old.created_at
            || !ordinary_child_replay_candidate(&child)
            || !child.authority_identity.is_ordinary()
            || child.child_launch_generation() <= generation
            || child.is_child_launch_cancelled(child.child_launch_generation())
            || !matches!(
                child.last_run_status().as_deref(),
                Some("pending" | "running")
            )
        {
            return false;
        }

        // A racing completion releases the wait and a mixed backlog can
        // carry an independent interrupt. New reservations retry after NoWork.
        let Ok(Some(current)) = self.storage.load_runtime_control_plane(parent_id).await else {
            return false;
        };
        current.created_at == parent.created_at
            && followup_wait(&current, Utc::now()) == Some(wait)
            && inbox
                .inspect(parent_id)
                .await
                .is_ok_and(|now| now == backlog)
    }
}

fn followup_wait(parent: &Session, now: DateTime<Utc>) -> Option<&WaitingForChildrenState> {
    let runtime = parent.agent_runtime_state.as_ref()?;
    let wait = runtime.waiting_for_children.as_ref()?;
    (parent.kind == SessionKind::Root
        && parent.authority_identity.is_ordinary()
        && !parent.has_pending_question()
        && !runtime.has_background_wait()
        && runtime.status == bamboo_domain::AgentStatusState::Suspended
        && runtime
            .suspension
            .as_ref()
            .is_none_or(|s| s.reason == "waiting_for_children")
        && parent
            .metadata
            .get("runtime.suspend_reason")
            .is_none_or(|reason| reason == "waiting_for_children")
        && !runtime
            .plan_mode
            .as_ref()
            .is_some_and(|plan| plan.status == bamboo_domain::PlanModeStatus::AwaitingApproval)
        && wait.wait_for == ChildWaitPolicy::All
        && wait.child_session_ids.len() == 1
        && wait.provisional_deliveries.is_empty()
        && wait
            .registered_by_tool_call_id
            .as_ref()
            .is_some_and(|s| !s.is_empty())
        && wait.timeout_at.is_none_or(|deadline| deadline > now))
    .then_some(wait)
}

const CHILD_LAUNCH: &str = "child_completion_launch";

fn fenced_success(old: &SessionMessageEnvelope) -> bool {
    matches!(&old.body, SessionMessageBody::ChildOutcome(outcome)
        if outcome.status == "completed" && outcome.error.is_none())
        && old.correlation_id.as_deref().is_some_and(|value| {
            value
                .strip_prefix("child_completion_after_run:")
                .is_some_and(|run| !run.is_empty() && old.child_outcome_waits_for_run(run))
        })
}

/// Optional scheduling evidence for new fenced outcomes only. Never expand
/// the result budget, mutate a historical receipt or expose launch IDs in text.
pub(super) fn bind_child_launch(
    envelope: &mut SessionMessageEnvelope,
    child: &Session,
    completion: &ChildCompletion,
    max_bytes: usize,
) {
    if !fenced_success(envelope)
        || !ordinary_child_replay_candidate(child)
        || child.child_launch_generation() == 0
        || completion.source.is_none()
        || ChildCompletionSource::from_committed_session(child) != completion.source
    {
        return;
    }
    let mut bound = envelope.clone();
    let SessionMessageBody::ChildOutcome(outcome) = &mut bound.body else {
        return;
    };
    let Some(provider) = outcome.provider_message.as_mut() else {
        return;
    };
    provider.metadata.insert(
        CHILD_LAUNCH.into(),
        serde_json::json!([child.created_at, child.child_launch_generation()]),
    );
    if super::fits_delivery_budget(&bound, max_bytes) {
        *envelope = bound;
    }
}

fn prior_success(
    old: &SessionMessageEnvelope,
    parent: &Session,
    wait: &WaitingForChildrenState,
) -> Option<(DateTime<Utc>, u64)> {
    let SessionMessageBody::ChildOutcome(outcome) = &old.body else {
        return None;
    };
    if old.target_session_id != parent.id
        || old.created_at >= wait.registered_at
        || old.created_at < parent.created_at
        || !fenced_success(old)
        || outcome.child_session_id != wait.child_session_ids[0]
    {
        return None;
    }
    let marker = outcome
        .provider_message
        .as_ref()?
        .metadata
        .get(CHILD_LAUNCH)?;
    serde_json::from_value(marker.clone()).ok()
}

fn has_new_child_input_after(
    child: &Session,
    parent: &Session,
    released_at: DateTime<Utc>,
) -> bool {
    child.messages.iter().any(|message| {
        if message.role != Role::User || message.created_at <= released_at {
            return false;
        }
        let Some(envelope) = inbox_envelope(message) else {
            return !message
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata["hidden_from_ui"] == true);
        };
        envelope.target_session_id == child.id
            && (envelope.source == SessionMessageSource::User
                || (envelope.kind == SessionMessageKind::PeerMessage
                    && matches!(&envelope.source, SessionMessageSource::Session { session_id }
                        if session_id == &parent.id)))
            && bamboo_domain::is_matching_session_message(message, &envelope)
    })
}

/// The successful tool result retains the exact accepted wait membership.
/// Use the originating call time since the first result can race the tool
/// reply's transcript commit.
fn short_circuit_wait<'a>(
    parent: &'a Session,
    late: &ChildCompletion,
    child_birth: DateTime<Utc>,
) -> HistoricalWait<'a> {
    let mut calls = HashMap::new();
    let mut selected: Option<(&str, DateTime<Utc>, SubAgentWaitResult)> = None;
    for message in &parent.messages {
        if message.role == Role::Assistant
            && message.created_at >= child_birth
            && message.created_at <= late.completed_at
        {
            for call in message.tool_calls.iter().flatten() {
                if call.function.name != "SubAgent" {
                    continue;
                }
                let Ok(args) = serde_json::from_str::<SubAgentWaitCall>(&call.function.arguments)
                else {
                    continue;
                };
                if args.action == "wait"
                    && args
                        .child_session_ids
                        .as_ref()
                        .is_none_or(|ids| ids.is_empty() || ids.contains(&late.child_session_id))
                {
                    calls.insert(
                        call.id.as_str(),
                        (message.created_at, args.wait_for.unwrap_or_default()),
                    );
                }
            }
        } else if message.role == Role::Tool {
            let Some(call_id) = message.tool_call_id.as_deref() else {
                continue;
            };
            let Some((called_at, policy)) = calls.remove(call_id) else {
                continue;
            };
            if message.tool_success != Some(true) {
                continue;
            }
            let Ok(result) = serde_json::from_str::<SubAgentWaitResult>(&message.content) else {
                continue;
            };
            if result.status == "waiting"
                && result.runtime_control == "waiting_for_children"
                && result.parent_session_id == parent.id
                && result.wait_for == policy
                && result.child_session_ids.contains(&late.child_session_id)
                && selected
                    .as_ref()
                    .is_none_or(|(_, previous, _)| called_at >= *previous)
            {
                selected = Some((call_id, called_at, result));
            }
        }
    }
    // The runner checkpoints an Assistant tool call before dispatching it.
    // Its reply can still be in flight after an Any/FirstError wait clears.
    if calls.values().any(|(called_at, policy)| {
        *policy != ChildWaitPolicy::All
            && selected
                .as_ref()
                .is_none_or(|(_, selected_at, _)| called_at >= selected_at)
    }) {
        return HistoricalWait::AwaitingToolResult;
    }
    match selected {
        Some((call_id, called_at, result)) if result.wait_for != ChildWaitPolicy::All => {
            HistoricalWait::Accepted {
                call_id,
                called_at,
                result,
            }
        }
        _ => HistoricalWait::Absent,
    }
}

fn sealed_outcome(
    child: &Session,
    source: &ChildCompletionSource,
) -> (ChildCompletion, SessionMessageId) {
    let completion = ChildCompletion {
        parent_session_id: source.parent_session_id.clone(),
        child_session_id: child.id.clone(),
        status: source.status.clone(),
        error: child.last_run_error(),
        completed_at: child.updated_at,
        source: Some(source.clone()),
    };
    let id = child_completion_id(
        &completion,
        child.updated_at,
        source.committed_result_text(child),
        false,
    );
    (completion, id)
}

impl ChildCompletionCoordinator {
    /// The targeted wait receipt followed immediately by an admitted sibling
    /// outcome proves an interruption, not a second wait or a human takeover.
    /// This is only scheduling evidence. Never consume or rewrite a grant here.
    pub(super) async fn targeted_wait_interrupt(
        &self,
        parent: &Session,
        target: Option<&Session>,
        completed_at: DateTime<Utc>,
    ) -> Option<u64> {
        use super::parent_work::{admitted_outcome, ordinary_terminal_sibling, PARENT_WAIT_ALL};
        let runtime = parent.agent_runtime_state.as_ref()?;
        let wait = runtime.waiting_for_children.as_ref()?;
        let target = target?;
        let [.., receipt, notice] = parent.messages.as_slice() else {
            return None;
        };
        let call_id = wait.registered_by_tool_call_id.as_deref()?;
        let meta = receipt.metadata.as_ref()?;
        // The first provider turn can still have startup's Initializing
        // checkpoint. The router must independently verify the live owner.
        if crate::ticket_runtime::is_managed_work_root(parent)
            || !matches!(
                runtime.status,
                bamboo_domain::AgentStatusState::Idle
                    | bamboo_domain::AgentStatusState::Initializing
                    | bamboo_domain::AgentStatusState::Running
            )
            || runtime.plan_mode.is_some()
            || runtime.suspension.is_some()
            || parent.metadata.contains_key("runtime.suspend_reason")
            || wait
                .timeout_at
                .is_some_and(|deadline| deadline <= Utc::now())
            || !ordinary_terminal_sibling(parent, target, "completed")
            || target.is_child_launch_cancelled(target.child_launch_generation())
            || receipt.role != Role::Tool
            || receipt.tool_success != Some(true)
            || call_id.is_empty()
            || receipt.tool_call_id.as_deref() != Some(call_id)
            || receipt.created_at < wait.registered_at
            || meta["tool_name"] != "SubAgent"
            || meta[PARENT_WAIT_ALL] != false
        {
            return None;
        }
        let event = admitted_outcome(parent, notice)?;
        let SessionMessageBody::ChildOutcome(outcome) = &event.body else {
            return None;
        };
        let admission = parent.session_inbox_admission()?;
        if event.created_at < wait.registered_at
            || event.created_at > completed_at
            || outcome.child_session_id == target.id
            || outcome.status != "completed"
            || outcome.error.is_some()
            || event
                .correlation_id
                .as_deref()?
                .strip_prefix("child_completion:")?
                != outcome.child_session_id
            || admission.latest_admitted_id() != Some(&event.id)
        {
            return None;
        }
        // An actor may have been reused with the same answer. Reconstruct
        // the exact Inbox identity from its committed terminal source.
        let sibling = self
            .storage
            .load_child_wait_session(parent, &outcome.child_session_id, true)
            .await
            .ok()??;
        let source = ChildCompletionSource::from_committed_session(&sibling)?;
        if !ordinary_terminal_sibling(parent, &sibling, "completed")
            || sibling.is_child_launch_cancelled(sibling.child_launch_generation())
            || !ordinary_child_replay_candidate(&sibling)
            || !source.matches_parent(&sibling, parent)
            || source.result_message_id.is_none()
            || sealed_outcome(&sibling, &source).1 != event.id
        {
            return None;
        }
        let inbox = self.agent.session_inbox()?;
        let generation = admission.receipt_for(&notice.id)?.generation;
        let queue = inbox.inspect(&parent.id).await.ok()?;
        (queue.pending == 0
            && queue.claimed == 0
            && queue.generation == generation
            && inbox.was_admitted(&parent.id, &event.id).await.ok()?)
        .then_some(generation)
    }

    /// Reconcile an ordinary Child whose publication was interrupted after
    /// a short-circuit wait release. False retains the current terminal
    /// generation for another pass by the Host's existing recovery loop.
    pub async fn replay_terminal_child_outcome(&self, child: &Session) -> io::Result<bool> {
        if !ordinary_child_replay_candidate(child) {
            return Ok(true);
        }
        let Some(source) = ChildCompletionSource::from_committed_session(child)
            .filter(|source| is_terminal_child_status(&source.status))
        else {
            return Ok(true);
        };
        let (completion, id) = sealed_outcome(child, &source);
        let inbox = self
            .agent
            .session_inbox()
            .ok_or_else(|| io::Error::other("Child outcome recovery requires the Session Inbox"))?;
        match inbox.was_admitted(&completion.parent_session_id, &id).await {
            Ok(true) | Err(SessionInboxError::TargetNotFound(_)) => return Ok(true),
            Ok(false) => {}
            Err(error) => return Err(io::Error::other(error)),
        }
        if self
            .agent_runners
            .read()
            .await
            .get(&child.id)
            .is_some_and(|runner| runner.child_completion_publication_is_live(&source))
        {
            return Ok(false);
        }

        let mut disposition = ReleasedChildReplay::Retry;
        Box::pin(self.handle_child_completion(
            completion.clone(),
            None,
            Some(&mut disposition),
            None,
        ))
        .await;
        if disposition == ReleasedChildReplay::PreparedNewOutcome {
            self.publish_completion(completion, |_| async {}).await;
        }
        Ok(disposition != ReleasedChildReplay::Retry)
    }

    pub(super) async fn released_wait_evidence(
        &self,
        parent: &Session,
        child: &Session,
        late: &ChildCompletion,
    ) -> io::Result<ReleasedWaitEvidence> {
        let (call_id, called_at, wait) = match short_circuit_wait(parent, late, child.created_at) {
            HistoricalWait::Accepted {
                call_id,
                called_at,
                result,
            } => (call_id, called_at, result),
            HistoricalWait::AwaitingToolResult => return Ok(ReleasedWaitEvidence::Pending),
            HistoricalWait::Absent => return Ok(ReleasedWaitEvidence::Absent),
        };
        let Some(inbox) = self.agent.session_inbox() else {
            return Ok(ReleasedWaitEvidence::Pending);
        };
        let expired_wait = |expired: &WaitingForChildrenState| {
            expired.registered_by_tool_call_id.as_deref() == Some(call_id)
        };
        if CommittedChildWaitExpiry::from_session(parent)
            .is_some_and(|proof| expired_wait(&proof.expiry.wait))
        {
            return Ok(ReleasedWaitEvidence::Absent);
        }
        let from_wait_interval = |envelope: &SessionMessageEnvelope| {
            envelope.target_session_id == parent.id
                && envelope.created_at >= called_at
                && envelope.created_at <= late.completed_at
                && matches!(&envelope.source, SessionMessageSource::Runtime { subsystem }
                    if subsystem == "child_completion_coordinator")
        };
        let predecessor = |envelope: &SessionMessageEnvelope| {
            from_wait_interval(envelope)
                && matches!(&envelope.body, SessionMessageBody::ChildOutcome(outcome)
                if outcome.child_session_id != child.id
                    && wait.child_session_ids.contains(&outcome.child_session_id)
                    && (match wait.wait_for {
                        ChildWaitPolicy::Any => is_terminal_child_status(&outcome.status),
                        ChildWaitPolicy::FirstError => is_error_like(&outcome.status),
                        ChildWaitPolicy::All => false,
                    }))
        };
        let mut evidence = ReleasedWaitEvidence::Absent;
        for message in &parent.messages {
            let Some(envelope) = inbox_envelope(message) else {
                continue;
            };
            if envelope
                .child_wait_expiry()
                .is_some_and(|expiry| expired_wait(&expiry.wait))
                && bamboo_domain::is_matching_session_message(message, &envelope)
                && inbox
                    .was_admitted(&parent.id, &envelope.id)
                    .await
                    .map_err(io::Error::other)?
            {
                return Ok(ReleasedWaitEvidence::Absent);
            }
            if !from_wait_interval(&envelope)
                || !bamboo_domain::is_matching_session_message(message, &envelope)
            {
                continue;
            }
            let SessionMessageBody::ChildOutcome(outcome) = &envelope.body else {
                continue;
            };
            if outcome.child_session_id == child.id
                && inbox
                    .was_admitted(&parent.id, &envelope.id)
                    .await
                    .map_err(io::Error::other)?
            {
                // The Child has already reported since this wait was armed.
                // A subsequent run of the same Session needs its own wait.
                return Ok(ReleasedWaitEvidence::Absent);
            }
            if !predecessor(&envelope) {
                continue;
            }
            let Some(sibling) = self
                .storage
                .load_child_wait_session(parent, &outcome.child_session_id, false)
                .await?
            else {
                continue;
            };
            if sibling.created_at > called_at
                || sibling
                    .parent_created_at
                    .is_some_and(|birth| birth != parent.created_at)
            {
                continue;
            }
            if inbox
                .was_admitted(&parent.id, &envelope.id)
                .await
                .map_err(io::Error::other)?
            {
                // The committed Child seal covers its inputs. A resident may
                // have accepted a new assignment even if its original result
                // never reached the parent's Inbox.
                if has_new_child_input_after(child, parent, envelope.created_at) {
                    return Ok(ReleasedWaitEvidence::Absent);
                }
                evidence = ReleasedWaitEvidence::Confirmed;
            } else if matches!(evidence, ReleasedWaitEvidence::Absent) {
                evidence = ReleasedWaitEvidence::Pending;
            }
        }
        if !matches!(evidence, ReleasedWaitEvidence::Absent) {
            return Ok(evidence);
        }
        // The release can have committed while its first outcome is still
        // queued. The Inbox owns that earlier outcome and its activation.
        for sibling_id in wait.child_session_ids.iter().filter(|id| *id != &child.id) {
            if inbox
                .pending_child_outcomes(&parent.id, sibling_id)
                .await
                .map_err(io::Error::other)?
                .iter()
                .any(predecessor)
            {
                return Ok(ReleasedWaitEvidence::Pending);
            }
        }
        // The preceding outcome may have committed and ACKed since this
        // Parent snapshot was loaded. Retry only if that snapshot changed.
        if self
            .storage
            .load_runtime_control_plane(&parent.id)
            .await?
            .is_some_and(|current| current.updated_at != parent.updated_at)
        {
            return Ok(ReleasedWaitEvidence::Pending);
        }
        Ok(ReleasedWaitEvidence::Absent)
    }
}
