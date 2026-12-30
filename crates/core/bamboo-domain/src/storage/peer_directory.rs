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
        // Compact SubAgent titles can be the first line of a private assignment.
        // Project before directory matching so a query cannot probe that line.
        // A rename advances title_version even when title_generated stays true.
        let mut title = if session.kind == SessionKind::Child
            && session.title_generated
            && session.title_version == 0
            && session
                .metadata
                .get("spawned_by")
                .is_some_and(|s| s == "SubAgent")
        {
            const PUBLIC_ROLES: &[&str] = &[
                "worker",
                "explorer",
                "reviewer",
                "independent-reviewer",
                "implementer",
            ];
            let role = session.subagent_type();
            let label = role
                .as_deref()
                .filter(|name| {
                    session
                        .metadata
                        .get("subagent_type")
                        .is_none_or(|old| old == *name)
                })
                .filter(|name| PUBLIC_ROLES.contains(name))
                .unwrap_or("child");
            let id = &session.id;
            let start = id.ceil_char_boundary(id.len().saturating_sub(8));
            format!("{label} · {}", &id[start..])
        } else {
            session.title[..session.title.floor_char_boundary(256)].to_owned()
        };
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_initial_delegated_titles_use_a_known_role_or_generic_label() -> io::Result<()> {
        let mut child = Session::new_child("abc", "root", "model", "Named child");
        child
            .metadata
            .insert("subagent_type".into(), "worker".into());
        assert_eq!(SessionPeerEntry::capture(&child)?.title, "Named child");

        // Older SubAgent sessions only carry the legacy role in metadata.
        child
            .metadata
            .insert("spawned_by".into(), "SubAgent".into());
        assert_eq!(SessionPeerEntry::capture(&child)?.title, "worker · abc");
        child.set_subagent_type("worker");
        child
            .metadata
            .insert("subagent_type".into(), "reviewer".into());
        assert_eq!(SessionPeerEntry::capture(&child)?.title, "child · abc");
        child.set_subagent_type("private-profile");
        assert_eq!(SessionPeerEntry::capture(&child)?.title, "child · abc");
        child.title_generated = false;
        assert_eq!(SessionPeerEntry::capture(&child)?.title, "Named child");
        Ok(())
    }
}
