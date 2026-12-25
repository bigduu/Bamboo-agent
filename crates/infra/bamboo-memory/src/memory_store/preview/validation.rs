//! Trusted host only. The host selects independent inputs and expectations and
//! observes execution. Neither tool arguments nor model assertions are evidence.
use super::{Lesson, LessonDecision, MemoryScope, MemoryStore, PreviewOutcome};
use crate::memory_store::{
    normalize_retrieval_terms, DurableMemoryStatus, Experience, GuardedReflection, LearningKind,
    SectionId, MAX_MEMORY_TITLE_LEN, MAX_RETRIEVAL_TERM_CHARS,
};
use bamboo_domain::Session;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io;

#[derive(Clone, Copy)]
pub struct OutputComparison<'a> {
    pub expected: &'a str,
    pub observed: &'a str,
}

impl OutputComparison<'_> {
    fn matches(self) -> bool {
        !self.expected.trim().is_empty() && self.expected == self.observed
    }

    fn fixes(self, original: &str) -> bool {
        !original.trim().is_empty() && original != self.expected && self.matches()
    }
}

/// Only the user-approved procedure fields go to Jiandu. The original output
/// and the host's comparison stay local and grant no confirmation or evidence.
pub struct ProcedureCorrection<'a> {
    pub title: &'a str,
    pub instruction: &'a str,
    pub triggers: Vec<String>,
    pub original: &'a str,
    pub fix: OutputComparison<'a>,
}

fn valid_procedure(procedure: &Experience) -> bool {
    procedure.kind == LearningKind::Procedure
        && (1..=MAX_MEMORY_TITLE_LEN).contains(&procedure.title.trim().chars().count())
        && (1..=1000).contains(&procedure.content.trim().chars().count())
        && (1..=12).contains(&procedure.triggers.len())
        && procedure
            .triggers
            .iter()
            .all(|term| (1..=MAX_RETRIEVAL_TERM_CHARS).contains(&term.trim().chars().count()))
}

pub enum LessonCheck<'a> {
    Positive {
        applied: bool,
        output: OutputComparison<'a>,
    },
    Negative {
        applied: bool,
        output: OutputComparison<'a>,
    },
    Regression {
        applied: bool,
        defect: OutputComparison<'a>,
        replay: OutputComparison<'a>,
        controls: &'a [OutputComparison<'a>],
    },
}

#[derive(Serialize)]
struct Evidence {
    case_id: String,
    kind: &'static str,
    passed: bool,
}

impl LessonCheck<'_> {
    fn evaluate(self, input: &str, outcome: PreviewOutcome) -> io::Result<Evidence> {
        use PreviewOutcome::*;
        match outcome {
            Unsupported => return Err(io::ErrorKind::Unsupported.into()),
            Unbound | Vetoed => return Err(io::ErrorKind::PermissionDenied.into()),
            Applicable | Excluded | Unknown => {}
        }
        let (kind, passed) = match self {
            Self::Positive { applied, output } => (
                "positive",
                outcome == Applicable && applied && output.matches(),
            ),
            Self::Negative { applied, output } => (
                "negative",
                outcome == Excluded && !applied && output.matches(),
            ),
            Self::Regression {
                applied,
                defect,
                replay,
                controls,
            } => (
                "regression",
                outcome == Applicable
                    && applied
                    && defect.matches()
                    && replay.fixes(defect.observed)
                    && !controls.is_empty()
                    && controls.iter().all(|control| control.matches()),
            ),
        };
        Ok(Evidence {
            case_id: format!("{:x}", Sha256::digest(input)),
            kind,
            passed,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValidationTier {
    Candidate,
    Verified,
    SkillReady,
    Blocked,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LessonValidation {
    pub tier: ValidationTier,
    pub positive: u32,
    pub negative: u32,
    pub regression: u32,
}

impl LessonValidation {
    fn decode(wire: serde_json::Value) -> io::Result<Self> {
        use ValidationTier::*;
        if !wire["tier"].is_string() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let report: Self = serde_json::from_value(wire)?;
        let expected = match (report.positive, report.negative, report.regression) {
            (0, _, _) | (_, 0, _) | (_, _, 0) => Candidate,
            (1, _, _) | (_, 1, _) => Verified,
            _ => SkillReady,
        };
        let total =
            u64::from(report.positive) + u64::from(report.negative) + u64::from(report.regression);
        if total > 256 || (report.tier != Blocked && report.tier != expected) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(report)
    }
}

/// Transient display data. Recompute on each request. This grants no execution
/// or installation rights and contains no generation or validation inputs.
pub struct SkillPreview<'a> {
    pub project: &'a str,
    pub section: Option<&'a SectionId>,
    pub lesson_id: String,
    pub procedure: Experience,
    pub validation: LessonValidation,
}

impl MemoryStore {
    /// Propose a pending procedure. The host separately records explicit
    /// Feedback::Confirmed on this generation and assigns lesson examples.
    pub async fn propose_correction(
        &self,
        session: &Session,
        scope: MemoryScope,
        correction: ProcedureCorrection<'_>,
    ) -> io::Result<GuardedReflection> {
        let (input, _) = self
            .preview_input(session, scope)
            .ok_or(io::ErrorKind::PermissionDenied)?;
        self.submit_procedure(scope, input.birth, correction).await
    }

    /// Recheck a saved exchange against the reviewed snapshot. Later turns
    /// need not qualify as live preview queries for this historical repair.
    pub async fn propose_saved_format_correction(
        &self,
        session: &Session,
        scope: MemoryScope,
        revision: &str,
    ) -> io::Result<GuardedReflection> {
        use crate::{
            memory_store::shadow,
            response_format::{candidate, replay},
        };
        if !self.allows_preview_scope(session, scope) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let report = shadow::analyze(session, candidate, replay)
            .filter(|r| {
                r.revision == revision && r.before.regressions == 0 && r.after.regressions == 0
            })
            .ok_or(io::ErrorKind::PermissionDenied)?;
        self.submit_procedure(scope, session.root_mode_birth_token(), report.candidate)
            .await
    }

    async fn submit_procedure(
        &self,
        scope: MemoryScope,
        birth: String,
        correction: ProcedureCorrection<'_>,
    ) -> io::Result<GuardedReflection> {
        if !correction.fix.fixes(correction.original) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let procedure = Experience {
            kind: LearningKind::Procedure,
            title: correction.title.trim().to_owned(),
            content: correction.instruction.trim().to_owned(),
            triggers: correction.triggers,
        };
        self.submit_pending(scope, birth, procedure).await
    }

    async fn submit_pending(
        &self,
        scope: MemoryScope,
        birth: String,
        mut procedure: Experience,
    ) -> io::Result<GuardedReflection> {
        if !valid_procedure(&procedure) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut triggers = normalize_retrieval_terms(&procedure.triggers, 12);
        if triggers.len() != procedure.triggers.len() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        triggers.sort();
        procedure.triggers = triggers;
        let proposal = self
            .store
            .call::<GuardedReflection>("propose_correction", (scope, birth, &procedure))
            .await?
            .validate(None)?;
        if proposal.reflection.status.is_some() || proposal.reflection.experience != procedure {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        if self
            .pending_withdrawal(scope, &proposal.reflection.id, Some(&proposal.generation))
            .await?
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(proposal)
    }

    /// Replay the exact current request in a trusted test session. A negative
    /// case can target a known lesson even when normal recall would omit it.
    pub async fn record_lesson_check(
        &self,
        session: &Session,
        lesson: &Lesson,
        decisions: &[LessonDecision],
        check: LessonCheck<'_>,
    ) -> io::Result<LessonValidation> {
        let scope = lesson.scope;
        let id = &lesson.id;
        let generation = lesson
            .generation
            .as_deref()
            .ok_or(io::ErrorKind::Unsupported)?;
        let (input, message) = self
            .preview_input(session, scope)
            .ok_or(io::ErrorKind::PermissionDenied)?;
        let query = message.content.trim();
        let outcome = self
            .preview_candidate(&input, lesson, decisions, query)
            .await?;
        let evidence = check.evaluate(query, outcome)?;
        if self.pending_withdrawal(scope, id, Some(generation)).await?
            || self.skipped_for_input(session, scope, id, generation)?
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let report = self
            .store
            .call("record_lesson_check", (scope, id, generation, &evidence))
            .await
            .and_then(LessonValidation::decode)?;
        if !evidence.passed && report.tier != ValidationTier::Blocked {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(report)
    }

    /// Explicit owner review on the host-resolved view. Bind selections to
    /// the exact input and generation without disclosing either to clients.
    pub async fn owner_skill_previews<'a>(
        &'a self,
        session: &'a Session,
        workspace: &str,
        selection: Option<&str>,
    ) -> io::Result<Vec<(String, SkillPreview<'a>)>> {
        let scope = if self.store.section.is_some() {
            MemoryScope::Section
        } else {
            MemoryScope::Project
        };
        let Some((input, message)) = self.preview_input(session, scope) else {
            return Ok(Vec::new());
        };
        let mut results = Vec::new();
        for lesson in self.prompt_lessons(scope, message.content.trim()).await? {
            if lesson.scope != scope {
                continue;
            }
            let Some(decision) =
                self.lesson_decision(session, &lesson, super::PreviewAction::Consider)
            else {
                continue;
            };
            let binding = serde_json::json!([
                "correction-skill-draft-v1",
                workspace,
                session.id,
                input.birth,
                input.input_id,
                input.input_digest,
                input.locator,
                lesson.id,
                lesson.generation
            ]);
            let revision = format!("{:x}", Sha256::digest(binding.to_string()));
            if selection.is_some_and(|s| s != revision) {
                continue;
            }
            if let Some(preview) = self.preview_skill(session, &lesson, &[decision]).await? {
                results.push((revision, preview));
            }
        }
        Ok(results)
    }

    /// Recheck the current request, all host vetoes, a freshly recalled
    /// procedure and its validation status. Never render caller-supplied text.
    pub async fn preview_skill<'a>(
        &'a self,
        session: &'a Session,
        lesson: &Lesson,
        decisions: &[LessonDecision],
    ) -> io::Result<Option<SkillPreview<'a>>> {
        let Some(generation) = lesson.generation.as_deref() else {
            return Ok(None);
        };
        self.preview_skill_revision(session, lesson.scope, &lesson.id, generation, decisions)
            .await
    }

    pub(super) async fn preview_skill_revision<'a>(
        &'a self,
        session: &'a Session,
        scope: MemoryScope,
        id: &str,
        generation: &str,
        decisions: &[LessonDecision],
    ) -> io::Result<Option<SkillPreview<'a>>> {
        let Some(candidate) = self
            .preview_lessons(session, scope, decisions)
            .await?
            .into_iter()
            .filter_map(|preview| preview.into_applicable())
            .find(|l| l.id == id && l.generation.as_deref() == Some(generation))
        else {
            return Ok(None);
        };
        let Some((procedure, validation)) = self.ready_skill(scope, id, generation).await? else {
            return Ok(None);
        };
        if procedure.content != candidate.content
            || procedure.title != candidate.title
            || self.skipped_for_input(session, scope, id, generation)?
        {
            return Ok(None);
        }
        Ok(Some(SkillPreview {
            project: self
                .store
                .project
                .as_deref()
                .ok_or(io::ErrorKind::PermissionDenied)?,
            section: self
                .store
                .section
                .as_ref()
                .filter(|_| scope == MemoryScope::Section),
            lesson_id: candidate.id,
            procedure,
            validation,
        }))
    }

    pub(super) async fn ready_skill(
        &self,
        scope: MemoryScope,
        id: &str,
        generation: &str,
    ) -> io::Result<Option<(Experience, LessonValidation)>> {
        let current = self.read_lesson(scope, id).await?;
        let procedure = current.reflection.experience;
        if current.generation != generation
            || current.reflection.status != Some(DurableMemoryStatus::Active)
            || !valid_procedure(&procedure)
        {
            return Ok(None);
        }
        let validation = match self
            .store
            .call("lesson_validation", (scope, id, generation))
            .await
        {
            Err(e) if e.kind() == io::ErrorKind::Unsupported => return Ok(None),
            result => LessonValidation::decode(result?)?,
        };
        if validation.tier != ValidationTier::SkillReady
            || self.pending_withdrawal(scope, id, Some(generation)).await?
        {
            return Ok(None);
        }
        Ok(Some((procedure, validation)))
    }
}

mod evidence;
pub use evidence::{EvidenceKind, EvidenceReview};

#[cfg(test)]
mod tests;
