use std::io;

use sha2::{Digest, Sha256};

use super::{
    model_context::sha256_hex, Session, SessionCallerReference, SessionKind,
    SIDE_CHAT_CLEAR_EPOCH_KEY,
};

/// The source of one explicit idle Child creation. The Child ID addresses the
/// tool call; the separate request digest detects reuse with changed input.
#[derive(Clone)]
pub struct IdleChildDraftCall {
    parent: SessionCallerReference,
    parent_project: Option<String>,
    clear_epoch: Option<String>,
    child_id: String,
    request_sha256: String,
}

impl IdleChildDraftCall {
    pub fn is_idle_create_request(args: &serde_json::Value, allow_resident: bool) -> bool {
        matches!(
            args.get("action").and_then(serde_json::Value::as_str),
            None | Some("create")
        ) && args.get("auto_run").and_then(serde_json::Value::as_bool) == Some(false)
            && (allow_resident
                || args
                    .get("lifecycle")
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    != Some("resident"))
    }

    pub fn supports_parent(parent: &SessionCallerReference) -> bool {
        match parent.kind {
            SessionKind::Root => parent.is_ordinary_root(),
            SessionKind::Child => parent.authority_identity.is_ordinary(),
        }
    }

    pub fn new(
        parent: &Session,
        assistant_message_id: &str,
        tool_call_id: &str,
        args: &serde_json::Value,
    ) -> io::Result<Self> {
        if assistant_message_id.trim().is_empty() || tool_call_id.trim().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "idle Child draft requires an Assistant message and tool call id",
            ));
        }
        let clear_epoch = parent.metadata.get(SIDE_CHAT_CLEAR_EPOCH_KEY).cloned();
        let identity = serde_json::to_vec(&(
            "bamboo/idle-child-draft/v1",
            &parent.id,
            parent.created_at,
            &parent.conversation_reset,
            &clear_epoch,
            assistant_message_id,
            tool_call_id,
        ))?;
        let digest = Sha256::digest(identity);
        let mut child_id_bytes = [0; 16];
        child_id_bytes.copy_from_slice(&digest[..16]);
        let child_id = uuid::Builder::from_custom_bytes(child_id_bytes)
            .into_uuid()
            .to_string();
        let mut args = args.clone();
        args.sort_all_objects();
        let request_sha256 = sha256_hex(&serde_json::to_vec(&args)?);
        Ok(Self {
            parent: SessionCallerReference::from(parent),
            parent_project: parent.project_id_meta(),
            clear_epoch,
            child_id,
            request_sha256,
        })
    }

    pub fn parent(&self) -> &SessionCallerReference {
        &self.parent
    }

    pub fn matches_parent(&self, parent: &Session) -> bool {
        self.parent.matches_session(parent)
            && self.parent_project == parent.project_id_meta()
            && self.clear_epoch.as_ref() == parent.metadata.get(SIDE_CHAT_CLEAR_EPOCH_KEY)
    }

    pub fn child_id(&self) -> &str {
        &self.child_id
    }

    pub fn request_sha256(&self) -> &str {
        &self.request_sha256
    }
}
