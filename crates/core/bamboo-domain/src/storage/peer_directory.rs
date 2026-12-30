//! Observations for contacting a peer. No transcript or physical address.
use crate::{Session, SessionCallerReference, SessionKind};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::io;

/// A bounded page of logical Session addresses in one local user namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SessionPeerPage {
    pub targets: Vec<SessionPeerEntry>,
    pub next_cursor: Option<String>,
}

/// The receiver keeps its own execution and workspace authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SessionPeerEntry {
    pub session_id: String,
    pub parent_session_id: Option<String>,
    pub project_id: Option<String>,
    pub kind: SessionKind,
    pub title: String,
    pub requires_queue_only: bool,
    pub peer_ref: String,
}

impl SessionPeerEntry {
    /// Bind an observation to the selected lifetime. Delivery rechecks the
    /// original caller and recipient independently, even for a known reference.
    pub fn reference(session: &Session) -> io::Result<String> {
        let identity = SessionCallerReference::from(session);
        let bytes = serde_json::to_vec(&("bamboo.peer.v1", identity, session.project_id_meta()))?;
        Ok(hex::encode(Sha256::digest(bytes)))
    }

    /// A title is untrusted display text. Only the logical ID and reference
    /// participate in addressing. Keep the workspace and reset ledger private.
    pub fn capture(session: &Session) -> io::Result<Self> {
        let mut title = session.title[..session.title.floor_char_boundary(256)].to_owned();
        title.retain(|c| !c.is_control());
        Ok(Self {
            session_id: session.id.clone(),
            parent_session_id: session.parent_session_id.clone(),
            project_id: session.project_id_meta(),
            kind: session.kind,
            title,
            requires_queue_only: session
                .metadata
                .contains_key(crate::session::inbox::TICKET_DISPATCH_KEY),
            peer_ref: Self::reference(session)?,
        })
    }
}
