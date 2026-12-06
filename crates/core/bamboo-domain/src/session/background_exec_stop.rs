use std::{borrow::Cow, io};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{
    AgentRuntimeState, HumanInputMark, Role, Session, WaitingForBashState,
    SIDE_CHAT_CLEAR_EPOCH_KEY,
};

/// Per-command receipts written by the Host's background Stop transaction.
pub const BACKGROUND_EXEC_STOP_RECEIPT_PREFIX: &str = "runtime.background_exec_stop.";
pub const ROOT_RUNTIME_OBSERVATION_KEY: &str = "runtime.root_writer_observation_v1";

/// A shell handle is owned by a Session. Permission to resume from its
/// terminal result belongs to the exact Run and wait that handed it off.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackgroundExecWaitOwner {
    session_id: String,
    conversation: BackgroundExecConversation,
    root_writer_fence: Option<String>,
    host_run_id: Option<String>,
    run_id: String,
    human_input: Option<HumanInputMark>,
    wait: WaitingForBashState,
}

impl BackgroundExecWaitOwner {
    pub fn capture(session: &Session, handle: &str) -> Option<Self> {
        let runtime = background_exec_runtime(session)?;
        let owner = Self {
            session_id: session.id.clone(),
            conversation: BackgroundExecConversation::capture(session).ok()?,
            root_writer_fence: root_writer_fence(session),
            host_run_id: session.host_run_id().map(str::to_owned),
            run_id: runtime.run_id.clone(),
            human_input: runtime.last_human_input.clone(),
            wait: runtime.waiting_for_bash.clone()?,
        };
        let run_id = owner.host_run_id.as_deref().unwrap_or(&owner.run_id);
        if run_id.is_empty()
            || owner
                .human_input
                .as_ref()
                .is_some_and(|mark| mark.at > owner.wait.registered_at)
            || (owner.root_writer_fence.is_none()
                && session
                    .background_exec_wait_run_id(handle)
                    .is_some_and(|recorded| recorded != run_id))
        {
            return None;
        }
        owner.matches_wait(session, handle).then_some(owner)
    }

    pub fn matches_wait(&self, session: &Session, handle: &str) -> bool {
        self.current_runtime(session, handle)
            .is_some_and(|runtime| runtime.waiting_for_bash.as_ref() == Some(&self.wait))
    }

    pub fn matches_conversation(&self, session: &Session) -> bool {
        self.session_id == session.id && self.conversation.matches(session)
    }

    /// The exact wait can already have been cleared to permit its successor.
    /// A new Run, Human input, replacement wait, or Stop supersedes the receipt.
    pub fn permits_completion(&self, session: &Session, handle: &str) -> bool {
        self.current_runtime(session, handle)
            .is_some_and(|runtime| {
                runtime
                    .waiting_for_bash
                    .as_ref()
                    .is_none_or(|wait| wait == &self.wait)
            })
    }

    /// Once the exact input has been checkpointed, its successor has replaced
    /// the writer fence. This scope must be used with canonical receipt proof.
    pub fn permits_checkpoint_recovery(&self, session: &Session, handle: &str) -> bool {
        self.scoped_runtime(session, handle)
            .is_some_and(|runtime| runtime.waiting_for_bash.is_none())
    }

    fn current_runtime<'a>(
        &self,
        session: &'a Session,
        handle: &str,
    ) -> Option<Cow<'a, AgentRuntimeState>> {
        self.scoped_runtime(session, handle)
            .filter(|_| self.root_writer_fence == root_writer_fence(session))
    }

    fn scoped_runtime<'a>(
        &self,
        session: &'a Session,
        handle: &str,
    ) -> Option<Cow<'a, AgentRuntimeState>> {
        let runtime = background_exec_runtime(session)?;
        (matches!(self.wait.bash_ids.as_slice(), [id] if id == handle)
            && self.matches_conversation(session)
            && self.host_run_id.as_deref() == session.host_run_id()
            && self.run_id == runtime.run_id
            && self.human_input == runtime.last_human_input
            && !session
                .metadata
                .contains_key(&format!("{BACKGROUND_EXEC_STOP_RECEIPT_PREFIX}{handle}")))
        .then_some(runtime)
    }
}

/// Read the fence hash of the Root writer that published this canonical runtime.
pub fn root_writer_fence(session: &Session) -> Option<String> {
    #[derive(Deserialize)]
    struct RuntimeObservation {
        fence_sha256: String,
    }
    let raw = session.metadata.get(ROOT_RUNTIME_OBSERVATION_KEY)?;
    serde_json::from_str::<RuntimeObservation>(raw)
        .ok()
        .map(|observation| observation.fence_sha256)
}

fn background_exec_runtime(session: &Session) -> Option<Cow<'_, AgentRuntimeState>> {
    session
        .agent_runtime_state
        .as_ref()
        .map(Cow::Borrowed)
        .or_else(|| {
            serde_json::from_str(session.metadata.get("agent.runtime.state")?)
                .ok()
                .map(Cow::Owned)
        })
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundExecStopReceipt {
    pub conversation: BackgroundExecConversation,
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_run_id: Option<String>,
    pub confirmed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_output: Option<BackgroundExecTerminalOutput>,
}

/// The bounded recent output shared by live and retained command observations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundExecOutputPreview {
    pub output: String,
    pub output_truncated: bool,
    pub last_output_at: Option<DateTime<Utc>>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundExecTerminalOutput {
    pub preview: BackgroundExecOutputPreview,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    pub confirmed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundExecConversation {
    session_created_at: DateTime<Utc>,
    conversation_reset_sha256: Option<String>,
    legacy_clear_epoch: Option<String>,
}

impl BackgroundExecConversation {
    pub fn capture(session: &Session) -> io::Result<Self> {
        Ok(Self {
            session_created_at: session.created_at,
            conversation_reset_sha256: session
                .conversation_reset_sha256()
                .map_err(io::Error::other)?,
            legacy_clear_epoch: session.metadata.get(SIDE_CHAT_CLEAR_EPOCH_KEY).cloned(),
        })
    }

    pub fn matches(&self, session: &Session) -> bool {
        session.created_at == self.session_created_at
            && session.metadata.get(SIDE_CHAT_CLEAR_EPOCH_KEY) == self.legacy_clear_epoch.as_ref()
            && session
                .conversation_reset_sha256()
                .is_ok_and(|reset| reset == self.conversation_reset_sha256)
    }
}

impl BackgroundExecStopReceipt {
    /// Read the physical Stop confirmation for one original managed Run.
    /// The Host validates the command handle when creating this receipt.
    pub fn confirms_run(session: &Session, run_id: &str, run_reset_sha256: Option<&str>) -> bool {
        let Ok(conversation) = BackgroundExecConversation::capture(session) else {
            return false;
        };
        if conversation.conversation_reset_sha256.as_deref() != run_reset_sha256 {
            return false;
        }
        session.metadata.iter().any(|(key, value)| {
            let Some(handle) = key
                .strip_prefix(BACKGROUND_EXEC_STOP_RECEIPT_PREFIX)
                .filter(|handle| !handle.is_empty())
            else {
                return false;
            };
            serde_json::from_str::<Self>(value).is_ok_and(|receipt| {
                receipt.confirmed
                    && receipt.conversation == conversation
                    && receipt
                        .native_run_id
                        .as_deref()
                        .or_else(|| session.background_exec_wait_run_id(handle))
                        .or(receipt.run_id.as_deref())
                        == Some(run_id)
            })
        })
    }
}

impl Session {
    /// A pending completion written by an older Host can be recovered only
    /// while its original handoff still ends this conversation.
    pub fn has_legacy_background_exec_completion_wait(
        &self,
        handle: &str,
        completed_at: DateTime<Utc>,
    ) -> bool {
        let Some(notice) = self.messages.last().filter(|message| {
            message.role == Role::Assistant && message.created_at <= completed_at
        }) else {
            return false;
        };
        let Some(metadata) = notice.metadata.as_ref() else {
            return false;
        };
        if metadata["runtime_kind"] != "background_exec_wait"
            || metadata["source"] != "runtime"
            || metadata["exec_session_id"].as_str() != Some(handle)
        {
            return false;
        }
        let Some(runtime) = background_exec_runtime(self) else {
            return false;
        };
        let run_id = self.host_run_id().unwrap_or(&runtime.run_id);
        !run_id.is_empty()
            && (root_writer_fence(self).is_some()
                || metadata["run_id"].as_str().is_none_or(|run| run == run_id))
            && runtime
                .last_human_input
                .as_ref()
                .is_none_or(|mark| mark.at <= notice.created_at)
            && runtime
                .waiting_for_bash
                .as_ref()
                .is_none_or(|wait| matches!(wait.bash_ids.as_slice(), [id] if id == handle))
            && !self
                .metadata
                .contains_key(&format!("{BACKGROUND_EXEC_STOP_RECEIPT_PREFIX}{handle}"))
    }

    pub fn background_exec_wait_notice(&self, handle: &str) -> Option<&super::Message> {
        self.messages.iter().rev().find(|message| {
            message.role == Role::Assistant
                && message.metadata.as_ref().is_some_and(|metadata| {
                    metadata["runtime_kind"] == "background_exec_wait"
                        && metadata["source"] == "runtime"
                        && metadata["exec_session_id"].as_str() == Some(handle)
                })
        })
    }

    /// The latest wait marker for this command records its owning Run.
    /// Older Stop receipts can recover that identity from the retained notice.
    pub fn background_exec_wait_run_id(&self, handle: &str) -> Option<&str> {
        self.background_exec_wait_notice(handle)?
            .metadata
            .as_ref()?
            .get("run_id")?
            .as_str()
            .filter(|run_id| !run_id.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confirmed_stop_requires_the_original_run_and_conversation() {
        let mut session = Session::new("managed-root", "test-model");
        let key =
            format!("{BACKGROUND_EXEC_STOP_RECEIPT_PREFIX}00000000-0000-4000-8000-000000000001");
        let mut receipt = BackgroundExecStopReceipt {
            conversation: BackgroundExecConversation::capture(&session).unwrap(),
            run_id: Some("original-run".into()),
            native_run_id: None,
            confirmed: false,
            terminal_output: None,
        };
        session
            .metadata
            .insert(key.clone(), serde_json::to_string(&receipt).unwrap());
        assert!(!BackgroundExecStopReceipt::confirms_run(
            &session,
            "original-run",
            None
        ));

        receipt.confirmed = true;
        session
            .metadata
            .insert(key, serde_json::to_string(&receipt).unwrap());
        assert!(BackgroundExecStopReceipt::confirms_run(
            &session,
            "original-run",
            None
        ));
        assert!(!BackgroundExecStopReceipt::confirms_run(
            &session,
            "successor-run",
            None
        ));
        assert!(!BackgroundExecStopReceipt::confirms_run(
            &session,
            "original-run",
            Some("different-canonical-reset")
        ));

        session
            .metadata
            .insert(SIDE_CHAT_CLEAR_EPOCH_KEY.into(), "new-clear".into());
        assert!(!BackgroundExecStopReceipt::confirms_run(
            &session,
            "original-run",
            None
        ));
    }

    #[test]
    fn native_stop_uses_its_recorded_run_with_or_without_a_retained_wait() {
        const HANDLE: &str = "00000000-0000-4000-8000-000000000001";
        let mut session = Session::new("managed-root", "test-model");
        let key = format!("{BACKGROUND_EXEC_STOP_RECEIPT_PREFIX}{HANDLE}");
        let mut receipt = BackgroundExecStopReceipt {
            conversation: BackgroundExecConversation::capture(&session).unwrap(),
            run_id: None,
            native_run_id: None,
            confirmed: true,
            terminal_output: None,
        };
        session
            .metadata
            .insert(key.clone(), serde_json::to_string(&receipt).unwrap());
        let mut notice =
            crate::Message::assistant("Test command was moved to the background.", None);
        notice.metadata = Some(serde_json::json!({
            "runtime_kind": "background_exec_wait",
            "source": "runtime",
            "exec_session_id": HANDLE,
            "run_id": "native-run",
        }));
        session.add_message(notice);
        assert!(BackgroundExecStopReceipt::confirms_run(
            &session,
            "native-run",
            None
        ));
        assert!(!BackgroundExecStopReceipt::confirms_run(
            &session,
            "unrelated-run",
            None
        ));

        receipt.native_run_id = Some("native-run".into());
        session
            .metadata
            .insert(key, serde_json::to_string(&receipt).unwrap());
        session.messages.clear();
        assert!(BackgroundExecStopReceipt::confirms_run(
            &session,
            "native-run",
            None
        ));
    }
}
