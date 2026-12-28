//! Shared storage boundary for direct-parent questions and permissions.
//! Each outcome validates its own envelope, deadline and transition under
//! the session lock. Only a Parent write acquires the bound writer.
use bamboo_domain::{is_matching_session_message, Session, SessionMessageEnvelope};
use bamboo_engine::{SessionRepository, SessionSnapshot};
use std::sync::Arc;

pub(super) fn canonical(
    message: &bamboo_domain::Message,
    envelope: &SessionMessageEnvelope,
) -> bool {
    is_matching_session_message(message, envelope)
        && envelope.to_provider_message().ok().is_some_and(|expected| {
            serde_json::to_value(message).ok() == serde_json::to_value(expected).ok()
        })
}

pub(super) fn publish(sessions: &SessionRepository, saved: &Session) {
    sessions.cache().insert(
        saved.id.clone(),
        Arc::new(SessionSnapshot::new(saved.clone())),
    );
}

/// Never synthesize a missing session or accept an uncommitted cached answer.
/// Keep publication inside the durable store's critical section.
pub(super) async fn update_existing(
    sessions: &SessionRepository,
    id: &str,
    mutate: impl FnOnce(&mut Session) -> Result<(), ()> + Send,
) -> Result<Session, ()> {
    sessions
        .persistence()
        .mutate_runtime_session_and_publish(id, || None, mutate, |saved| publish(sessions, saved))
        .await
        .map_err(|_| ())??
        .ok_or(())
}

pub(super) async fn update_parent(
    sessions: &SessionRepository,
    id: &str,
    mutate: impl FnOnce(&mut Session) -> Result<(), ()> + Send,
) -> Result<Session, ()> {
    let writer = sessions
        .bind_parent_outcome_writer(id)
        .await
        .map_err(|_| ())?;
    let saved = update_existing(writer.repository(), id, mutate).await?;
    writer.finish().await.map_err(|_| ())?;
    Ok(saved)
}
