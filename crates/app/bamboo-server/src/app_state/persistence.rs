use std::sync::Arc;

use bamboo_domain::{is_matching_session_message, Message, Session, SessionMessageEnvelope};
use bamboo_engine::{SessionRepository, SessionSnapshot};

use super::AppState;

/// Parent transcripts also require the exact provider rendering of the envelope.
pub(super) fn is_canonical_session_message(
    message: &Message,
    envelope: &SessionMessageEnvelope,
) -> bool {
    is_matching_session_message(message, envelope)
        && envelope.to_provider_message().ok().is_some_and(|expected| {
            serde_json::to_value(message).ok() == serde_json::to_value(expected).ok()
        })
}

pub(super) fn publish_saved_session(sessions: &SessionRepository, saved: &Session) {
    sessions.cache().insert(
        saved.id.clone(),
        Arc::new(SessionSnapshot::new(saved.clone())),
    );
}

/// Parent outcomes require a durable record. Never fall back to a cached
/// session, and publish the saved snapshot under the same session lock.
pub(super) async fn mutate_existing_session(
    sessions: &SessionRepository,
    session_id: &str,
    mutate: impl FnOnce(&mut Session) -> Result<(), ()> + Send,
) -> Result<Session, ()> {
    sessions
        .persistence()
        .mutate_runtime_session_and_publish(
            session_id,
            || None,
            mutate,
            |saved| publish_saved_session(sessions, saved),
        )
        .await
        .map_err(|_| ())??
        .ok_or(())
}

impl AppState {
    /// Save a complete session to persistent storage.
    ///
    /// Uses [`bamboo_storage::LockedSessionStore::merge_save_runtime`]
    /// so any concurrent UI edits to the authoritative metadata group (`title`,
    /// `title_version`, `title_generated`, `pinned`, `metadata_version`) are preserved when our
    /// runtime-side `metadata_version` does not strictly exceed disk's.
    ///
    /// # Arguments
    ///
    /// * `session` - Session object to save (mutated in-place to reflect the
    ///   merged authoritative metadata values).
    pub async fn save_session(&self, session: &mut bamboo_agent_core::Session) {
        if let Err(error) = self.persistence.merge_save_runtime(session).await {
            tracing::warn!("[{}] Failed to save session: {}", session.id, error);
        }
    }
}
