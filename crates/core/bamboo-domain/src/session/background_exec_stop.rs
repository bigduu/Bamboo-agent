use std::io;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::{Role, Session, SIDE_CHAT_CLEAR_EPOCH_KEY};

/// Per-command receipts written by the Host's background Stop transaction.
pub const BACKGROUND_EXEC_STOP_RECEIPT_PREFIX: &str = "runtime.background_exec_stop.";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackgroundExecStopReceipt {
    pub conversation: BackgroundExecConversation,
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_run_id: Option<String>,
    pub confirmed: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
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
    pub(super) fn confirms_run(
        session: &Session,
        run_id: &str,
        run_reset_sha256: Option<&str>,
    ) -> bool {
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
    /// The latest native wait marker for this command records its owning Run.
    /// Older Stop receipts can recover that identity from the retained notice.
    pub fn background_exec_wait_run_id(&self, handle: &str) -> Option<&str> {
        self.messages
            .iter()
            .rev()
            .filter(|message| message.role == Role::Assistant)
            .filter_map(|message| message.metadata.as_ref())
            .find(|metadata| {
                metadata["runtime_kind"] == "background_exec_wait"
                    && metadata["source"] == "runtime"
                    && metadata["exec_session_id"].as_str() == Some(handle)
            })?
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
