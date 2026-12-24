use crate::memory_store::{
    DurableMemoryStatus, Experience, GuardedReflection, LearningKind, Lesson, LessonCheck,
    LessonDecision, MemoryStore, OutputComparison, ProcedureCorrection, MAX_MEMORY_QUERY_CHARS,
};
use bamboo_domain::{is_new_user_request, Session};
use std::{collections::HashSet, io};

const MAX_CANDIDATES: usize = 8;
const MAX_CHECKS: usize = 32;

#[derive(Clone, Copy)]
pub struct RepairCase<'a> {
    pub input: &'a str,
    pub expected: &'a str,
}

/// A trusted host supplies all cases and the original observation.
/// Only the failing case and observation are visible to the generator.
pub struct RepairPlan<'a> {
    pub failure: RepairCase<'a>,
    pub observed: &'a str,
    pub controls: &'a [RepairCase<'a>],
    pub independent: &'a [RepairCase<'a>],
}

/// Register deterministic, bounded, side-effect-free operations in the host.
/// A suggestion can select an exact instruction. The operation receives only a case input.
pub struct RepairProgram<'a> {
    pub instruction: &'a str,
    pub run: fn(&str) -> io::Result<String>,
}

impl RepairPlan<'_> {
    fn validate(&self) -> io::Result<()> {
        let mut inputs = HashSet::new();
        if self.observed.trim().is_empty()
            || self.observed == self.failure.expected
            || self.controls.is_empty()
            || self.independent.is_empty()
            || self.controls.len() + self.independent.len() > MAX_CHECKS
            || std::iter::once(&self.failure)
                .chain(self.controls)
                .chain(self.independent)
                .any(|case| {
                    case.expected.trim().is_empty()
                        || case.input.is_empty()
                        || case.input.chars().nth(MAX_MEMORY_QUERY_CHARS).is_some()
                        || case.input.trim() != case.input
                        || !inputs.insert(case.input)
                })
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
}

impl RepairProgram<'_> {
    fn preserves(&self, cases: &[RepairCase<'_>]) -> io::Result<bool> {
        for case in cases {
            if (self.run)(case.input)? != case.expected {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn lookup<'a>(
    programs: &'a [RepairProgram<'a>],
    instruction: &str,
) -> io::Result<&'a RepairProgram<'a>> {
    let mut matches = programs.iter().filter(|p| p.instruction == instruction);
    let program = matches.next().ok_or(io::ErrorKind::InvalidInput)?;
    if matches.next().is_some()
        || instruction.is_empty()
        || instruction != instruction.trim()
        || instruction.chars().nth(1000).is_some()
    {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    Ok(program)
}

fn unique_repair<'a>(
    plan: &RepairPlan<'_>,
    original: &RepairProgram<'_>,
    suggestions: Vec<String>,
    programs: &'a [RepairProgram<'a>],
) -> io::Result<Option<(&'a str, String)>> {
    if suggestions.len() > MAX_CANDIDATES {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut seen = HashSet::new();
    let mut winner = None;
    for instruction in suggestions {
        let program = lookup(programs, &instruction)?;
        if program.instruction == original.instruction || !seen.insert(program.instruction) {
            continue;
        }
        let output = (program.run)(plan.failure.input)?;
        if output == plan.failure.expected
            && program.preserves(plan.controls)?
            && program.preserves(plan.independent)?
        {
            if winner.is_some() {
                return Ok(None);
            }
            winner = Some((program.instruction, output));
        }
    }
    Ok(winner)
}

impl MemoryStore {
    async fn repair_source(
        &self,
        session: &Session,
        lesson: &Lesson,
        decisions: &[LessonDecision],
    ) -> io::Result<Option<Experience>> {
        let Some(recalled) = self
            .preview_lessons(session, lesson.scope, decisions)
            .await?
            .into_iter()
            .filter_map(|preview| preview.into_applicable())
            .find(|l| l.id == lesson.id && l.generation == lesson.generation)
        else {
            return Ok(None);
        };
        let current = self.read_lesson(lesson.scope, &recalled.id).await?;
        let source = current.reflection.experience;
        Ok((Some(current.generation) == recalled.generation
            && current.reflection.status == Some(DurableMemoryStatus::Active)
            && source.kind == LearningKind::Procedure
            && source.content == recalled.content
            && source.title == recalled.title)
            .then_some(source))
    }

    /// Reproduce the current request's failure and block the original generation
    /// before generating up to eight alternatives. Check up to 32 distinct control
    /// and independent inputs. Only a unique fix becomes a pending proposal.
    /// Confirmation, examples and validation remain separate host actions.
    pub async fn repair_procedure(
        &self,
        session: &Session,
        lesson: &Lesson,
        decisions: &[LessonDecision],
        plan: RepairPlan<'_>,
        generate: impl FnOnce(&Experience, RepairCase<'_>, &str) -> io::Result<Vec<String>>,
        programs: &[RepairProgram<'_>],
    ) -> io::Result<Option<GuardedReflection>> {
        plan.validate()?;
        if session
            .messages
            .iter()
            .rev()
            .find(|m| is_new_user_request(m))
            .is_none_or(|m| m.content.trim() != plan.failure.input)
        {
            return Ok(None);
        }
        let Some(source) = self.repair_source(session, lesson, decisions).await? else {
            return Ok(None);
        };
        let original = lookup(programs, &source.content)?;
        let observed = (original.run)(plan.failure.input)?;
        if observed != plan.observed {
            return Ok(None);
        }
        let check = LessonCheck::Positive {
            applied: true,
            output: OutputComparison {
                expected: plan.failure.expected,
                observed: &observed,
            },
        };
        self.record_lesson_check(session, lesson, decisions, check)
            .await?;
        if !original.preserves(plan.controls)? {
            return Ok(None);
        }
        let suggestions = generate(&source, plan.failure, &observed)?;
        let Some((instruction, output)) = unique_repair(&plan, original, suggestions, programs)?
        else {
            return Ok(None);
        };
        if self
            .repair_source(session, lesson, decisions)
            .await?
            .as_ref()
            != Some(&source)
        {
            return Ok(None);
        }
        let correction = ProcedureCorrection {
            title: &source.title,
            instruction,
            triggers: source.triggers,
            original: &observed,
            fix: OutputComparison {
                expected: plan.failure.expected,
                observed: &output,
            },
        };
        let proposal = self
            .propose_correction(session, lesson.scope, correction)
            .await?;
        let pending = &proposal.reflection;
        if pending.id == lesson.id
            || Some(&proposal.generation) == lesson.generation.as_ref()
            || pending.successes != 0
            || pending.failures != 0
            || pending.observations != 1
        {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        Ok(Some(proposal))
    }
}

#[cfg(test)]
mod tests;
