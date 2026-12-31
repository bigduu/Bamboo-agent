//! Child-session completion notification primitives.
//!
//! The engine owns child runner lifecycle, but parent resume policy lives in the
//! server/application layer.  This module defines the small callback boundary
//! between them so child completion is event-driven without making the engine
//! depend on `AppState`.

use async_trait::async_trait;
use bamboo_agent_core::{Message, Role, Session, SessionKind};
use bamboo_domain::{ChildContextBinding, MessagePhase, WaitingForChildrenState};
use bamboo_storage::local_chat::DELEGATION_LINEAGE_ORIGIN;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::Arc;

mod peer_exchange;

const TERMINAL_SOURCE_KEY: &str = "runtime.child_completion_source_v1";
const MAX_PENDING_TERMINAL_SOURCE_BYTES: usize = 8192;
pub(crate) const CHILD_WAIT_WATCHDOG_SUBSYSTEM: &str = "child_wait_watchdog";
pub(crate) const CHILD_DELIVERY_PROOF_TIMEOUT: &str =
    "Host child delivery proof commitment timed out";
pub(crate) const CHILD_PROGRESS_INSTRUCTION: &str = "child_progress_check";
pub(crate) const CHILD_STOP_UNCONFIRMED_INSTRUCTION: &str = "child_stop_unconfirmed";
pub(crate) const RECONCILED_CHILD_FAILURE_ERROR: &str =
    "The Child's activation lease expired without a confirmed Host completion. The Host may have restarted. Verify the outcome before retrying.";

pub const LOCAL_CHAT_DELEGATION_ROLE: &str = "local-chat-text";

pub fn is_local_chat_delegation_parent(session: &Session) -> bool {
    session.kind == SessionKind::Root
        && session
            .metadata
            .get("session.origin.v1")
            .is_some_and(|origin| origin == DELEGATION_LINEAGE_ORIGIN)
}

/// A committed terminal snapshot, or an error-only observation of a repaired
/// Child run for an exact parent wait.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildCompletionSource {
    pub activation_run_id: String,
    pub child_session_id: String,
    pub child_created_at: DateTime<Utc>,
    pub parent_session_id: String,
    pub assignment_sha256: Option<String>,
    pub project_id: Option<String>,
    pub runtime_run_id: Option<String>,
    pub input_sha256: String,
    pub status: String,
    pub error_sha256: Option<String>,
    pub last_assistant: Option<ChildCompletionMessageSource>,
    pub result_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reconciled_failure: Option<ReconciledChildFailure>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReconciledChildFailure {
    failed_at: DateTime<Utc>,
    wait_authority_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChildCompletionMessageSource {
    pub message_id: String,
    pub message_sha256: String,
}

/// Keep the existing source key (and its merge protection) while withholding
/// the seal until the separate Host receipt proof has been committed. A plain
/// source reader rejects this envelope, including after a process restart.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingDeliverySource {
    pending_confirmation: ChildCompletionSource,
}

fn digest(value: impl Serialize) -> Option<String> {
    Some(bamboo_domain::sha256_hex(&serde_json::to_vec(&value).ok()?))
}

fn source_project(session: &Session) -> Option<Option<String>> {
    use crate::project_context::{ProjectContextResolver, SessionProjectIdentity};
    match ProjectContextResolver::session_project_identity(session) {
        SessionProjectIdentity::Unassigned => Some(None),
        SessionProjectIdentity::Assigned(id) => Some(Some(id.to_string())),
        SessionProjectIdentity::Invalid { .. } => None,
    }
}

fn last_assistant(session: &Session) -> Option<(usize, &Message)> {
    session
        .messages
        .iter()
        .enumerate()
        .rev()
        .find(|(_, m)| m.role == Role::Assistant)
}

fn message_source(message: &Message) -> Option<ChildCompletionMessageSource> {
    Some(ChildCompletionMessageSource {
        message_id: message.id.clone(),
        message_sha256: digest(message)?,
    })
}

fn current_final(session: &Session, index: usize, message: &Message) -> bool {
    !message.id.is_empty()
        && !message.content.trim().is_empty()
        && message.phase != Some(MessagePhase::Commentary)
        && message.tool_calls.as_ref().is_none_or(Vec::is_empty)
        && !message.compressed
        && message.compressed_by_event_id.is_none()
        && message.compression_level == 0
        && !session.messages[index + 1..]
            .iter()
            .any(|m| m.role == Role::User)
}

impl ChildCompletionSource {
    /// Stage the source in the same snapshot as the terminal save. Callers may
    /// publish it ONLY after save success and `from_committed_session` validates
    /// the lock-reconciled snapshot. Never stamp a reloaded successor snapshot.
    pub(crate) fn prepare(
        session: &mut Session,
        activation_run_id: &str,
        prior_message_ids: &HashSet<String>,
    ) {
        session.metadata.remove(TERMINAL_SOURCE_KEY);
        let source = (|| {
            let status = session.last_run_status()?;
            if session.kind != SessionKind::Child
                || activation_run_id.is_empty()
                || !bamboo_domain::is_terminal_child_status(status.as_str())
            {
                return None;
            }
            let mut source = Self::capture(
                session,
                activation_run_id,
                status,
                session.last_run_error().as_deref(),
            )?;
            let assistant = last_assistant(session);
            source.result_message_id = assistant
                .filter(|(index, message)| {
                    !prior_message_ids.contains(&message.id)
                        && current_final(session, *index, message)
                })
                .map(|(_, message)| message.id.clone());
            source.last_assistant = assistant
                .map(|(_, message)| message_source(message))
                .transpose_option()?;
            Some(source)
        })();
        if let Some(source) = source
            .and_then(|s| serde_json::to_string(&s).ok())
            .filter(|s| s.len() <= 4096)
        {
            session.set_raw_metadata(TERMINAL_SOURCE_KEY, source);
        }
    }

    fn capture(
        session: &Session,
        activation_run_id: &str,
        status: String,
        error: Option<&str>,
    ) -> Option<Self> {
        let binding = ChildContextBinding::from_session(session).ok()?;
        Some(Self {
            activation_run_id: activation_run_id.into(),
            child_session_id: session.id.clone(),
            child_created_at: session.created_at,
            parent_session_id: session.parent_session_id.clone()?,
            assignment_sha256: binding.map(|binding| binding.assignment_sha256),
            project_id: source_project(session)?,
            runtime_run_id: crate::runtime::runner::state_bridge::read_runtime_state(session)
                .map(|state| state.run_id),
            input_sha256: digest(
                session
                    .messages
                    .iter()
                    .filter(|message| message.role == Role::User)
                    .collect::<Vec<_>>(),
            )?,
            status,
            error_sha256: error.map(digest).transpose_option()?,
            last_assistant: None,
            result_message_id: None,
            reconciled_failure: None,
        })
    }

    /// Construct an error-only source after Storage confirms the failed Actor.
    /// The original transcript remains unsealed.
    pub(crate) fn for_reconciled_failure(
        child: &Session,
        parent: &Session,
        wait: &WaitingForChildrenState,
        failed_at: DateTime<Utc>,
    ) -> Option<Self> {
        let mut source = Self::capture(
            child,
            child.host_run_id()?,
            "error".into(),
            Some(RECONCILED_CHILD_FAILURE_ERROR),
        )?;
        source.reconciled_failure = Some(ReconciledChildFailure {
            failed_at,
            wait_authority_sha256: digest((
                parent.created_at,
                parent.conversation_reset_sha256().ok()?,
                wait.registered_at,
                child.child_launch_generation(),
                child.metadata.get("runtime.reconciled_activation_fence")?,
            ))?,
        });
        Some(source)
    }

    pub(crate) fn reconciled_failure_at(&self) -> Option<DateTime<Utc>> {
        self.reconciled_failure
            .as_ref()
            .map(|failure| failure.failed_at)
    }

    /// This only observes a successful caller-owned canonical save, or a later
    /// durable snapshot. Reading a seal does not certify a separate activation.
    pub(crate) fn from_committed_session(session: &Session) -> Option<Self> {
        let raw = session.metadata.get(TERMINAL_SOURCE_KEY)?;
        if raw.len() > 4096 {
            return None;
        }
        let source: Self = serde_json::from_str(raw).ok()?;
        source.matches_snapshot(session).then_some(source)
    }

    #[cfg(feature = "test-utils")]
    pub fn prepare_terminal_source_for_test(
        session: &mut Session,
        activation_run_id: &str,
    ) -> Option<Self> {
        Self::prepare(session, activation_run_id, &HashSet::new());
        Self::from_committed_session(session)
    }

    /// Withhold a prepared terminal seal during the transcript/proof gap.
    /// Non-terminal handoffs have no source and need no deferred publication.
    pub(crate) fn defer_for_durable_delivery(
        session: &mut Session,
        activation_run_id: &str,
    ) -> Result<bool, String> {
        if !Self::has_source_record(session) {
            return Ok(false);
        }
        let source = Self::from_committed_session(session)
            .filter(|source| source.activation_run_id == activation_run_id)
            .ok_or_else(|| "Child delivery source does not match the final snapshot".to_string())?;
        let pending = serde_json::to_string(&PendingDeliverySource {
            pending_confirmation: source,
        })
        .map_err(|error| error.to_string())?;
        session.set_raw_metadata(TERMINAL_SOURCE_KEY, pending);
        Ok(true)
    }

    /// Observe the staged source without changing the caller's publication phase.
    pub(crate) fn pending_for_delivery(session: &Session, run_id: &str) -> Option<Self> {
        let raw = session.metadata.get(TERMINAL_SOURCE_KEY)?;
        if raw.len() > MAX_PENDING_TERMINAL_SOURCE_BYTES {
            return None;
        }
        let source = serde_json::from_str::<PendingDeliverySource>(raw)
            .ok()?
            .pending_confirmation;
        (source.activation_run_id == run_id && source.matches_snapshot(session)).then_some(source)
    }

    /// Unwrap only the exact staged activation after its Host proof is known
    /// committed. The caller must checkpoint this mutation before publishing
    /// completion or ACKing delivery. Already-published legacy sources are inert.
    pub(crate) fn publish_after_durable_delivery(
        session: &mut Session,
        activation_run_id: &str,
    ) -> Result<bool, String> {
        let Some(raw) = session.metadata.get(TERMINAL_SOURCE_KEY) else {
            return Ok(false);
        };
        if raw.len() > MAX_PENDING_TERMINAL_SOURCE_BYTES {
            return Err("Pending Child delivery source exceeds its size bound".into());
        }
        let pending = match serde_json::from_str::<PendingDeliverySource>(raw) {
            Ok(pending) => pending,
            // A historical published source can legitimately stop matching
            // after a successor starts. It requires no publication mutation.
            Err(_) => {
                return serde_json::from_str::<Self>(raw)
                    .map(|_| false)
                    .map_err(|_| "Pending Child delivery source is malformed".to_string());
            }
        };
        let source = pending.pending_confirmation;
        if source.activation_run_id != activation_run_id || !source.matches_snapshot(session) {
            return Err("Pending Child delivery source does not match this activation".into());
        }
        let raw = serde_json::to_string(&source).map_err(|error| error.to_string())?;
        if raw.len() > 4096 {
            return Err("Child delivery source exceeds its size bound".into());
        }
        session.set_raw_metadata(TERMINAL_SOURCE_KEY, raw);
        Ok(true)
    }

    pub(crate) fn has_source_record(session: &Session) -> bool {
        session.metadata.contains_key(TERMINAL_SOURCE_KEY)
    }

    /// Observe a record change before validating it against the full transcript.
    pub(crate) fn replay_record_fingerprint(session: &Session) -> Option<[u8; 32]> {
        let raw = session.metadata.get(TERMINAL_SOURCE_KEY)?;
        (raw.len() <= MAX_PENDING_TERMINAL_SOURCE_BYTES)
            .then(|| Sha256::digest(raw.as_bytes()).into())
    }

    /// A successor must retire an older pending publication before dispatch.
    /// Unknown/malformed records stay fail-closed rather than being erased.
    pub(crate) fn retire_pending_delivery_for_successor(
        session: &mut Session,
        activation_run_id: &str,
    ) -> bool {
        let retire = session
            .metadata
            .get(TERMINAL_SOURCE_KEY)
            .filter(|raw| raw.len() <= MAX_PENDING_TERMINAL_SOURCE_BYTES)
            .and_then(|raw| serde_json::from_str::<PendingDeliverySource>(raw).ok())
            .is_some_and(|pending| {
                pending.pending_confirmation.activation_run_id != activation_run_id
            });
        if retire {
            session.metadata.remove(TERMINAL_SOURCE_KEY);
        }
        retire
    }

    pub(crate) fn after_final_save(session: &Session, saved: bool) -> Option<Self> {
        saved
            .then(|| Self::from_committed_session(session))
            .flatten()
    }

    /// Only a running checkpoint for the same execution may still be waiting
    /// on the original local write. This never certifies a completion.
    pub(crate) fn matches_staged_execution(&self, session: &Session) -> bool {
        session.last_run_status().as_deref() == Some("running")
            && session.last_run_error().is_none()
            && self.matches_execution(session)
    }

    /// A timeout replaces the intended status and error, leaving the pending
    /// record intact. Match its execution only for a progress notice. Never
    /// return the unpublished source or allow it to supply a result.
    pub(crate) fn delivery_timed_out(session: &Session, parent: &Session) -> bool {
        if session.last_run_status().as_deref() != Some("error")
            || session.last_run_error().as_deref() != Some(CHILD_DELIVERY_PROOF_TIMEOUT)
        {
            return false;
        }
        session
            .metadata
            .get(TERMINAL_SOURCE_KEY)
            .filter(|raw| raw.len() <= MAX_PENDING_TERMINAL_SOURCE_BYTES)
            .and_then(|raw| serde_json::from_str::<PendingDeliverySource>(raw).ok())
            .is_some_and(|pending| {
                let source = pending.pending_confirmation;
                source.matches_execution(session) && source.matches_parent(session, parent)
            })
    }

    fn matches_snapshot(&self, session: &Session) -> bool {
        session.last_run_status().as_deref() == Some(self.status.as_str())
            && session.last_run_error().map(digest).transpose_option()
                == Some(self.error_sha256.clone())
            && self.matches_execution(session)
    }

    fn matches_execution(&self, session: &Session) -> bool {
        let Some(binding) = ChildContextBinding::from_session(session).ok() else {
            return false;
        };
        self.reconciled_failure.is_none()
            && session.kind == SessionKind::Child
            && session.host_run_matches_launch()
            && session
                .host_run_id()
                .is_none_or(|run| run == self.activation_run_id)
            && session.id == self.child_session_id
            && session.created_at == self.child_created_at
            && session.parent_session_id.as_deref() == Some(self.parent_session_id.as_str())
            && binding.map(|b| b.assignment_sha256) == self.assignment_sha256
            && source_project(session) == Some(self.project_id.clone())
            && crate::runtime::runner::state_bridge::read_runtime_state(session).map(|s| s.run_id)
                == self.runtime_run_id
            && digest(
                session
                    .messages
                    .iter()
                    .filter(|m| m.role == Role::User)
                    .collect::<Vec<_>>(),
            )
            .as_deref()
                == Some(self.input_sha256.as_str())
            && last_assistant(session)
                .map(|(_, m)| message_source(m))
                .transpose_option()
                == Some(self.last_assistant.clone())
            && self.result_message_id.as_ref().is_none_or(|id| {
                last_assistant(session).is_some_and(|(index, m)| {
                    &m.id == id
                        && current_final(session, index, m)
                        && session.messages.iter().filter(|m| &m.id == id).count() == 1
                })
            })
    }

    pub(crate) fn matches_completion(&self, completion: &ChildCompletion) -> bool {
        self.child_session_id == completion.child_session_id
            && self.parent_session_id == completion.parent_session_id
            && self.status == completion.status
            && completion.error.clone().map(digest).transpose_option()
                == Some(self.error_sha256.clone())
    }

    pub(crate) fn account_event_id(&self) -> Option<String> {
        serde_json::to_value(self).ok().map(|source| {
            bamboo_domain::SessionMessageId::stable("child_completion_notification", &source)
                .to_string()
        })
    }

    pub(crate) fn matches_parent(&self, child: &Session, parent: &Session) -> bool {
        if child.parent_session_id.as_deref() != Some(parent.id.as_str()) {
            return false;
        }
        match ChildContextBinding::from_session(child) {
            Ok(None) => true,
            Ok(Some(binding)) => {
                binding.validate_parent_sources(parent).is_ok()
                    && source_project(child) == source_project(parent)
                    && child.root_session_id == parent.root_session_id
                    && parent.spawn_depth.checked_add(1) == Some(child.spawn_depth)
            }
            Err(_) => false,
        }
    }

    pub(crate) fn result(&self, child: &Session, parent: &Session) -> Option<String> {
        if Self::from_committed_session(child).as_ref() != Some(self)
            || !self.matches_parent(child, parent)
        {
            return None;
        }
        self.committed_result_text(child).map(str::to_owned)
    }

    /// Read the exact result from an already committed Child transcript.
    pub fn read_committed_result<'a>(child: &'a Session, parent: &Session) -> Option<&'a str> {
        let source = Self::from_committed_session(child)?;
        if source.status != "completed" || !source.matches_parent(child, parent) {
            return None;
        }
        source.committed_result_text(child)
    }

    /// Read the result text after validating this source against the Child snapshot.
    pub(crate) fn committed_result_text<'a>(&self, child: &'a Session) -> Option<&'a str> {
        let id = self.result_message_id.as_ref()?;
        child
            .messages
            .iter()
            .find(|m| &m.id == id)
            .map(|m| m.content.as_str())
    }
}

// Option<Option<T>> has no standard transpose; keep serialization failures
// distinct from the legitimate absence of a source field.
trait TransposeOption<T> {
    fn transpose_option(self) -> Option<Option<T>>;
}
impl<T> TransposeOption<T> for Option<Option<T>> {
    fn transpose_option(self) -> Option<Option<T>> {
        match self {
            Some(value) => value.map(Some),
            None => Some(None),
        }
    }
}

/// Terminal child-session completion recorded by the child runner lifecycle.
#[derive(Debug, Clone)]
pub struct ChildCompletion {
    pub parent_session_id: String,
    pub child_session_id: String,
    /// One of: completed | cancelled | error | skipped | timeout.
    pub status: String,
    pub error: Option<String>,
    pub completed_at: DateTime<Utc>,
    /// None for synthetic/early failures or an unsuccessful terminal save.
    pub source: Option<ChildCompletionSource>,
}

/// Application-layer callback invoked when a child session reaches a terminal
/// state. Implementations must be idempotent: duplicate completion events for
/// the same child can occur when watchdog timeout races normal runner teardown.
#[async_trait]
pub trait ChildCompletionHandler: Send + Sync {
    async fn on_child_completed(&self, completion: ChildCompletion);

    /// Repair a missed callback after a confirmed cancellation, without
    /// broadcasting another completion or admitting an unsolicited outcome.
    async fn reconcile_cancelled_child_wait(&self, _child: &Session) {}

    /// Host account publication is independent of the completion callback.
    #[doc(hidden)]
    fn child_completion_account_sink(&self) -> Option<&Arc<crate::events::AccountEventSink>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn final_child() -> Session {
        let mut child = Session::new_child("child", "parent", "model", "Child");
        child.add_message(Message::user("assignment A"));
        child.add_message(Message::assistant("answer A", None));
        child.set_last_run_status("completed");
        child
    }

    #[test]
    fn seal_rejects_different_host_uuid_and_newer_cancelled_launch_with_same_outcome() {
        let mut child = final_child();
        child.set_host_run_id("host-A");
        child.set_last_run_status("cancelled");
        child.synchronize_terminal_runtime_status();
        ChildCompletionSource::prepare(&mut child, "host-A", &HashSet::new());
        assert!(ChildCompletionSource::from_committed_session(&child).is_some());
        let mut successor = child.clone();
        successor.set_host_run_id("host-B");
        successor.set_last_run_status("cancelled");
        successor.synchronize_terminal_runtime_status();
        assert!(ChildCompletionSource::from_committed_session(&successor).is_none());
        child.advance_child_launch_generation().unwrap();
        child.cancel_child_launch_generation();
        assert!(ChildCompletionSource::from_committed_session(&child).is_none());
    }

    #[test]
    fn seal_rejects_failed_save_and_overwrites_worker_supplied_provenance() {
        let mut child = final_child();
        child.metadata.insert(
            TERMINAL_SOURCE_KEY.into(),
            "{\"activation_run_id\":\"forged\"}".into(),
        );
        ChildCompletionSource::prepare(&mut child, "host-run-A", &HashSet::new());
        assert!(ChildCompletionSource::after_final_save(&child, false).is_none());
        let source = ChildCompletionSource::after_final_save(&child, true).unwrap();
        assert_eq!(source.activation_run_id, "host-run-A");
        assert_eq!(
            source
                .result(&child, &Session::new("parent", "model"))
                .as_deref(),
            Some("answer A")
        );
    }

    #[test]
    fn seal_never_imports_an_older_answer_when_run_produced_none() {
        let mut child = final_child();
        let prior = child.messages.iter().map(|m| m.id.clone()).collect();
        child.set_last_run_status("error");
        child.set_last_run_error("provider failed before output");
        ChildCompletionSource::prepare(&mut child, "host-run-B", &prior);
        let source = ChildCompletionSource::after_final_save(&child, true).unwrap();
        assert!(source.result_message_id.is_none());
        assert!(source
            .result(&child, &Session::new("parent", "model"))
            .is_none());
    }

    #[test]
    fn pending_delivery_source_survives_restart_without_publishing_success() {
        let mut child = final_child();
        ChildCompletionSource::prepare(&mut child, "host-run-A", &HashSet::new());
        assert!(
            ChildCompletionSource::defer_for_durable_delivery(&mut child, "host-run-A").unwrap()
        );
        child.set_last_run_status("running");
        let mut cold: Session =
            serde_json::from_slice(&serde_json::to_vec(&child).unwrap()).unwrap();
        assert!(ChildCompletionSource::has_source_record(&cold));
        assert!(ChildCompletionSource::from_committed_session(&cold).is_none());
        assert!(
            ChildCompletionSource::publish_after_durable_delivery(&mut cold, "host-run-A").is_err()
        );

        cold.set_last_run_status("completed");
        assert!(
            ChildCompletionSource::publish_after_durable_delivery(&mut cold, "other-run").is_err()
        );
        assert!(ChildCompletionSource::from_committed_session(&cold).is_none());
        assert!(
            ChildCompletionSource::publish_after_durable_delivery(&mut cold, "host-run-A").unwrap()
        );
        assert_eq!(
            ChildCompletionSource::from_committed_session(&cold)
                .unwrap()
                .activation_run_id,
            "host-run-A"
        );
    }

    #[test]
    fn pending_delivery_source_rejects_changed_snapshot_and_prepare_replaces_it() {
        let mut child = final_child();
        ChildCompletionSource::prepare(&mut child, "host-run-A", &HashSet::new());
        ChildCompletionSource::defer_for_durable_delivery(&mut child, "host-run-A").unwrap();
        child.messages[1].content.push_str("changed");
        assert!(
            ChildCompletionSource::publish_after_durable_delivery(&mut child, "host-run-A")
                .is_err()
        );
        assert!(ChildCompletionSource::from_committed_session(&child).is_none());

        ChildCompletionSource::prepare(&mut child, "host-run-B", &HashSet::new());
        assert_eq!(
            ChildCompletionSource::from_committed_session(&child)
                .unwrap()
                .activation_run_id,
            "host-run-B"
        );
    }

    #[test]
    fn published_historical_source_is_untouched_during_successor_recovery() {
        let mut child = final_child();
        ChildCompletionSource::prepare(&mut child, "host-run-A", &HashSet::new());
        let source = child.metadata.get(TERMINAL_SOURCE_KEY).cloned();
        child.set_last_run_status("running");
        child.add_message(Message::user("successor task"));
        child.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::new("host-run-B"));
        assert!(
            !ChildCompletionSource::publish_after_durable_delivery(&mut child, "host-run-A")
                .unwrap()
        );
        assert_eq!(child.metadata.get(TERMINAL_SOURCE_KEY), source.as_ref());
        assert_eq!(child.last_run_status().as_deref(), Some("running"));
    }

    #[test]
    fn successor_retires_only_another_well_formed_pending_delivery() {
        let mut child = final_child();
        ChildCompletionSource::prepare(&mut child, "host-run-A", &HashSet::new());
        ChildCompletionSource::defer_for_durable_delivery(&mut child, "host-run-A").unwrap();
        assert!(
            !ChildCompletionSource::retire_pending_delivery_for_successor(&mut child, "host-run-A")
        );
        assert!(ChildCompletionSource::has_source_record(&child));
        assert!(
            ChildCompletionSource::retire_pending_delivery_for_successor(&mut child, "host-run-B")
        );
        assert!(!ChildCompletionSource::has_source_record(&child));
        child.metadata.insert(
            TERMINAL_SOURCE_KEY.into(),
            "{\"pending_confirmation\":{}}".into(),
        );
        assert!(
            !ChildCompletionSource::retire_pending_delivery_for_successor(&mut child, "host-run-B")
        );
        assert!(ChildCompletionSource::has_source_record(&child));
        assert!(ChildCompletionSource::from_committed_session(&child).is_none());
    }

    #[test]
    fn seal_rejects_birth_input_result_and_binding_mutations() {
        let mut child = final_child();
        ChildCompletionSource::prepare(&mut child, "host-run-A", &HashSet::new());
        for mutation in 0..6 {
            let mut changed = child.clone();
            match mutation {
                0 => changed.created_at += chrono::Duration::seconds(1),
                1 => changed.messages[0].content.push_str("changed"),
                2 => changed.messages[1].content.push_str("changed"),
                3 => {
                    changed.messages.pop();
                }
                4 => changed.messages.push(changed.messages[1].clone()),
                _ => {
                    changed
                        .metadata
                        .insert(bamboo_domain::CHILD_PACKET_REQUIRED_KEY.into(), "v1".into());
                }
            }
            assert!(
                ChildCompletionSource::from_committed_session(&changed).is_none(),
                "mutation {mutation}"
            );
        }
        child
            .metadata
            .insert(bamboo_domain::CHILD_PACKET_REQUIRED_KEY.into(), "v1".into());
        ChildCompletionSource::prepare(&mut child, "host-run-B", &HashSet::new());
        assert!(
            !child.metadata.contains_key(TERMINAL_SOURCE_KEY),
            "invalid binding cannot retain an old seal"
        );
    }
}
