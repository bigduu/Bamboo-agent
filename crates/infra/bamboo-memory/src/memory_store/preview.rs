use super::{Lesson, LessonExposure, MemoryScope, MemoryStore, MAX_MEMORY_QUERY_CHARS};
use bamboo_domain::{is_new_user_request, Message, MessagePart, Session};
use serde::{Deserialize, Serialize};
use std::io;

mod rollout;
mod validation;
pub use rollout::*;
pub use validation::*;

#[derive(Serialize)]
pub struct LessonExamples {
    pub positive: Vec<Vec<String>>,
    pub negative: Vec<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PreviewAction {
    Consider,
    Correction,
    TemporaryOverride,
    Reversal,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PreviewOutcome {
    Applicable,
    Excluded,
    Unknown,
    #[serde(skip)]
    Unsupported,
    #[serde(skip)]
    Unbound,
    #[serde(skip)]
    Vetoed,
}

pub struct LessonPreview {
    lesson: Lesson,
    outcome: PreviewOutcome,
}

impl LessonPreview {
    pub fn id(&self) -> &str {
        &self.lesson.id
    }

    pub fn outcome(&self) -> PreviewOutcome {
        self.outcome
    }

    pub fn into_applicable(self) -> Option<Lesson> {
        (self.outcome == PreviewOutcome::Applicable).then_some(self.lesson)
    }
}

/// A host decision for one observed revision and one exact user input.
pub struct LessonDecision {
    input: PreviewInput,
    id: String,
    generation: String,
    action: PreviewAction,
    lane: Option<String>,
}

#[derive(PartialEq, Eq)]
struct PreviewInput {
    root: std::path::PathBuf,
    birth: String,
    input_id: String,
    input_digest: [u8; 32],
    locator: String,
}

impl MemoryStore {
    fn allows_preview_scope(&self, session: &Session, scope: MemoryScope) -> bool {
        self.store.project.is_some()
            && self.store.project == session.project_id_meta()
            && session.allows_model_tool_execution("memory")
            && match scope {
                MemoryScope::Project => true,
                MemoryScope::Section => self.store.section.is_some(),
                _ => false,
            }
    }

    fn preview_input<'a>(
        &self,
        session: &'a Session,
        scope: MemoryScope,
    ) -> Option<(PreviewInput, &'a Message)> {
        if !self.allows_preview_scope(session, scope) {
            return None;
        }
        let message = session
            .messages
            .iter()
            .rev()
            .find(|m| is_new_user_request(m))?;
        if message.content.trim().is_empty()
            || message
                .content
                .chars()
                .nth(MAX_MEMORY_QUERY_CHARS)
                .is_some()
            || message.content_parts.as_deref().is_some_and(
                |parts| !matches!(parts, [MessagePart::Text { text }] if text == &message.content),
            )
        {
            return None;
        }
        let input = PreviewInput {
            root: self.data_dir(),
            birth: session.root_mode_birth_token(),
            input_id: message.id.clone(),
            input_digest: LessonExposure::message_digest(message),
            locator: self.locator(scope),
        };
        Some((input, message))
    }

    /// Bind the host's explicit choice on the authorized Project or Section view.
    pub fn lesson_decision(
        &self,
        session: &Session,
        lesson: &Lesson,
        action: PreviewAction,
    ) -> Option<LessonDecision> {
        let generation = lesson
            .generation
            .as_ref()
            .filter(|g| !g.trim().is_empty())?;
        Some(LessonDecision {
            input: self.preview_input(session, lesson.scope)?.0,
            id: lesson.id.clone(),
            generation: generation.clone(),
            action,
            lane: None,
        })
    }

    /// Attach examples to a confirmed revision. Never exposed through the Memory tool.
    pub async fn set_lesson_examples(
        &self,
        lesson: &Lesson,
        examples: &LessonExamples,
    ) -> io::Result<()> {
        let generation = lesson
            .generation
            .as_deref()
            .ok_or(io::ErrorKind::Unsupported)?;
        if self
            .pending_withdrawal(lesson.scope, &lesson.id, Some(generation))
            .await?
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let args = (lesson.scope, &lesson.id, generation, examples);
        if !self.store.call::<bool>("set_lesson_examples", args).await? {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    /// Shadow only. Require a current Consider decision and no competing veto.
    /// Read only the requested scope. Never fall back to a broader scope.
    pub async fn preview_lessons(
        &self,
        session: &Session,
        scope: MemoryScope,
        decisions: &[LessonDecision],
    ) -> io::Result<Vec<LessonPreview>> {
        let Some((input, message)) = self.preview_input(session, scope) else {
            return Ok(Vec::new());
        };
        let query = message.content.trim();
        let mut recalled = self.prompt_lessons(scope, query).await?;
        self.filter_once(session, &mut recalled)?;
        let mut previews = Vec::new();
        for lesson in recalled {
            let outcome = self
                .preview_candidate(&input, &lesson, decisions, query)
                .await?;
            previews.push(LessonPreview { lesson, outcome });
        }
        Ok(previews)
    }

    async fn preview_candidate(
        &self,
        input: &PreviewInput,
        lesson: &Lesson,
        decisions: &[LessonDecision],
        query: &str,
    ) -> io::Result<PreviewOutcome> {
        let Some(generation) = lesson.generation.as_deref() else {
            return Ok(PreviewOutcome::Unsupported);
        };
        let mut matches = decisions
            .iter()
            .filter(|d| d.lane.is_none() || d.action != PreviewAction::Consider)
            .filter(|d| &d.input == input && d.id == lesson.id && d.generation == generation)
            .peekable();
        if matches.peek().is_none() {
            return Ok(PreviewOutcome::Unbound);
        }
        if matches.any(|d| d.action != PreviewAction::Consider) {
            return Ok(PreviewOutcome::Vetoed);
        }
        let args = (lesson.scope, &lesson.id, generation, query);
        match self.store.call("preview_lesson", args).await {
            Err(e) if e.kind() == io::ErrorKind::Unsupported => Ok(PreviewOutcome::Unsupported),
            result => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_store::SectionId;
    use bamboo_domain::ProjectId;
    use PreviewAction::*;

    #[tokio::test]
    async fn only_current_same_section_decisions_can_authorize_a_preview() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path());
        let project = ProjectId::parse("amber").unwrap();
        let team = store.for_section(&project, &SectionId::parse("team").unwrap());
        let other = store.for_section(&project, &SectionId::parse("other").unwrap());
        let mut session = Session::new("session", "model");
        session.set_project_id_meta("amber");
        session.add_message(Message::user("import missing"));
        let lesson = Lesson {
            scope: MemoryScope::Section,
            id: "validation".into(),
            generation: Some("current".into()),
            title: "Import".into(),
            content: "Reject missing values".into(),
            score: 1.0,
        };
        let (input, message) = team.preview_input(&session, lesson.scope).unwrap();
        let allow = || team.lesson_decision(&session, &lesson, Consider).unwrap();
        let elsewhere = other.lesson_decision(&session, &lesson, Consider).unwrap();
        let preview = async |decisions: &[LessonDecision]| {
            team.preview_candidate(&input, &lesson, decisions, &message.content)
                .await
        };
        assert_eq!(
            preview(&[elsewhere]).await.unwrap(),
            PreviewOutcome::Unbound
        );
        for action in [Correction, TemporaryOverride, Reversal] {
            let veto = team.lesson_decision(&session, &lesson, action).unwrap();
            assert_eq!(
                preview(&[veto, allow()]).await.unwrap(),
                PreviewOutcome::Vetoed
            );
        }
        for newer in [
            Message::user("导".repeat(MAX_MEMORY_QUERY_CHARS + 1)),
            Message::user_with_parts(
                "import missing",
                vec![MessagePart::Text {
                    text: "font".into(),
                }],
            ),
            Message::user(""),
        ] {
            session.add_message(newer);
            assert!(team.lesson_decision(&session, &lesson, Consider).is_none());
        }
    }
}
