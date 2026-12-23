//! Host-local observations only. Never deserialize receipts from message or
//! Session metadata, model output, exports, or the metrics database.
use super::{MemoryScope, MemoryStore};
use bamboo_domain::{Role, Session};
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

#[derive(Clone, PartialEq, Eq)]
pub struct ExposedLesson {
    pub lesson_id: String,
    /// Bounded display text for an authorized correction preview only.
    pub title: String,
    pub scope: MemoryScope,
    /// None for legacy plugin responses. Never upgrade a missing generation
    /// through a later read to use this observation for feedback.
    pub generation: Option<String>,
}

impl std::fmt::Debug for ExposedLesson {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExposedLesson")
            .field("scope", &self.scope)
            .field("versioned", &self.generation.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct LessonExposure {
    pub session_id: String,
    pub session_birth: DateTime<Utc>,
    pub input_id: String,
    pub reply_id: String,
    /// Exact UTF-8 content bindings. A retained message ID after editing
    /// must not allow a new input or answer to reuse a previous observation.
    pub input_sha256: [u8; 32],
    pub reply_sha256: [u8; 32],
    pub round_id: String,
    pub project_id: Option<String>,
    /// Resolved Session Section even when a Project or Global lesson won.
    pub section_id: Option<String>,
    pub items: Vec<ExposedLesson>,
}

impl std::fmt::Debug for LessonExposure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LessonExposure")
            .field("items", &self.items)
            .finish_non_exhaustive()
    }
}

// Share only among clones of this Host's Jiandu handle. Eviction and restart
// fail closed. The plugin and its backing directory never receive this data.
const MAX_RECENT_REPLIES: usize = 1024;
#[derive(Clone, Default)]
pub(super) struct RecentExposures(Arc<Mutex<VecDeque<LessonExposure>>>);

impl std::fmt::Debug for RecentExposures {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecentExposures(..)")
    }
}

impl MemoryStore {
    /// Engine seam for an accepted provider request. Multiple attempts with
    /// the same round ID may produce different (or discarded) reply IDs.
    pub fn record_lesson_exposure(&self, receipt: LessonExposure) {
        if let Ok(mut recent) = self.exposures.0.lock() {
            if recent.len() == MAX_RECENT_REPLIES {
                recent.pop_front();
            }
            recent.push_back(receipt);
        }
    }

    /// Look up a committed reply in the caller's authoritative Session. This
    /// is evidence of prompt exposure only. Callers must still check the
    /// current Project, Section, generation, permissions, and user decision.
    pub fn lesson_exposure_for_reply(
        &self,
        session: &Session,
        reply_id: &str,
    ) -> Option<LessonExposure> {
        let receipt = self
            .exposures
            .0
            .lock()
            .ok()?
            .iter()
            .rev()
            .find(|receipt| {
                receipt.session_id == session.id
                    && receipt.session_birth == session.created_at
                    && receipt.reply_id == reply_id
            })?
            .clone();
        if receipt.project_id != session.project_id_meta() {
            return None;
        }
        let reply = session
            .messages
            .iter()
            .rposition(|m| m.role == Role::Assistant && m.id == reply_id)?;
        let input = session.messages[..reply]
            .iter()
            .rev()
            .find(|m| bamboo_domain::is_new_user_request(m))
            .filter(|m| m.id == receipt.input_id)?;
        let digest = |content: &str| -> [u8; 32] { Sha256::digest(content.as_bytes()).into() };
        (digest(&input.content) == receipt.input_sha256
            && digest(&session.messages[reply].content) == receipt.reply_sha256)
            .then_some(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::Message;

    #[test]
    fn receipt_needs_the_original_host_session_input_and_reply() {
        let tmp = tempfile::tempdir().unwrap();
        let host = MemoryStore::new(tmp.path());
        let mut session = Session::new("session", "model");
        let input = Message::user("private question");
        session.add_message(input.clone());
        let reply = Message::assistant("private answer", None);
        let receipt = LessonExposure {
            session_id: session.id.clone(),
            session_birth: session.created_at,
            input_id: input.id.clone(),
            reply_id: reply.id.clone(),
            input_sha256: Sha256::digest(input.content.as_bytes()).into(),
            reply_sha256: Sha256::digest(reply.content.as_bytes()).into(),
            round_id: "round".into(),
            project_id: None,
            section_id: None,
            items: vec![ExposedLesson {
                lesson_id: "lesson".into(),
                title: "private title".into(),
                scope: MemoryScope::Global,
                generation: Some("generation-secret".into()),
            }],
        };
        host.record_lesson_exposure(receipt.clone());
        let lookup = |s: &Session| host.clone().lesson_exposure_for_reply(s, &reply.id);
        assert!(lookup(&session).is_none(), "discarded answer");
        session.add_message(reply.clone());
        assert_eq!(lookup(&session), Some(receipt.clone()));
        let mut resume = Message::user("hidden retry");
        resume.metadata = Some(serde_json::json!({"runtime_kind":"retry_resume"}));
        let mut resumed = session.clone();
        resumed.messages.insert(1, resume);
        assert_eq!(lookup(&resumed), Some(receipt));
        for newer in [
            Message::user("other question"),
            Message::user_with_parts(
                "",
                vec![bamboo_domain::MessagePart::ImageUrl {
                    image_url: bamboo_domain::ImageUrlRef {
                        url: "data:image/png;base64,AA==".into(),
                        detail: None,
                    },
                }],
            ),
        ] {
            let mut changed = resumed.clone();
            changed.messages.insert(1, newer);
            assert!(lookup(&changed).is_none(), "intervening user turn");
        }
        assert!(!format!("{host:?}").contains("generation-secret"));
        assert!(MemoryStore::new(tmp.path())
            .lesson_exposure_for_reply(&session, &reply.id)
            .is_none());
        let mut changed = session.clone();
        changed.id.push_str("-fork");
        assert!(lookup(&changed).is_none());
        changed = session.clone();
        changed.set_project_id_meta("elsewhere");
        assert!(lookup(&changed).is_none());
        changed = session.clone();
        changed.created_at += chrono::Duration::seconds(1);
        assert!(lookup(&changed).is_none());
        for i in 0..2 {
            changed = session.clone();
            changed.messages[i].content.push(' ');
            assert!(lookup(&changed).is_none());
        }
        session.messages[0].id = "other".into();
        assert!(lookup(&session).is_none());
    }

    #[test]
    fn generation_is_host_only_even_when_lessons_are_serialized_for_tools() {
        let wire = serde_json::json!({
            "id":"a", "scope":"project", "title":"t", "content":"rule", "score":1.0,
            "generation":"generation-secret",
        });
        let lesson: super::super::Lesson = serde_json::from_value(wire).unwrap();
        assert_eq!(lesson.generation.as_deref(), Some("generation-secret"));
        assert!(!serde_json::to_string(&lesson)
            .unwrap()
            .contains("generation-secret"));
    }
}
