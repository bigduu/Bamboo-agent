use super::{
    Lesson, LessonDecision, MemoryScope, MemoryStore, PreviewAction, PreviewInput, SkillPreview,
};
use bamboo_domain::Session;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::io;

mod intent;
pub use intent::SkillIntent;

#[cfg(test)]
mod tests;

#[derive(PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillRef {
    pub id: String,
    pub generation: String,
}

impl SkillRef {
    fn from_lesson(scope: MemoryScope, lesson: &Lesson) -> io::Result<Self> {
        let generation = lesson
            .generation
            .as_ref()
            .ok_or(io::ErrorKind::Unsupported)?;
        if lesson.scope != scope || generation.trim().is_empty() || lesson.id.trim().is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(Self {
            id: lesson.id.clone(),
            generation: generation.clone(),
        })
    }

    fn wire(&self) -> Value {
        json!({"id":self.id,"generation":self.generation})
    }
}

/// Effective assignment for one scope and lane. A disabled lane keeps its
/// revision so stale writers cannot recreate the previous assignment.
#[derive(PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkillRollout {
    pub revision: Option<String>,
    pub stable: Option<SkillRef>,
    pub trial: Option<SkillRef>,
    pub percent: u8,
}

impl SkillRollout {
    fn decode(value: Value) -> io::Result<Self> {
        if value.as_object().is_none_or(|map| map.len() != 4)
            || ["stable", "trial"].iter().any(|key| value[key].is_array())
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let state: Self = serde_json::from_value(value)?;
        if state
            .revision
            .as_ref()
            .is_some_and(|rev| rev.trim().is_empty())
            || (state.stable.is_some() && state.revision.is_none())
            || !state.valid_assignment()
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(state)
    }

    fn valid_assignment(&self) -> bool {
        if self
            .references()
            .any(|r| r.id.trim().is_empty() || r.generation.trim().is_empty())
        {
            return false;
        }
        match (&self.stable, &self.trial) {
            (_, None) => self.percent == 0,
            (Some(stable), Some(trial)) => {
                stable.id != trial.id && (1..=100).contains(&self.percent)
            }
            (None, Some(_)) => false,
        }
    }

    fn references(&self) -> impl Iterator<Item = &SkillRef> {
        self.stable.iter().chain(&self.trial)
    }

    fn select(&self, input: &PreviewInput, lane: &str) -> Option<&SkillRef> {
        let hash = Sha256::digest(format!(
            "skill-rollout-v1\0{}\0{}\0{lane}",
            input.birth, input.locator
        ));
        let bucket = u32::from_be_bytes([hash[0], hash[1], hash[2], hash[3]]) % 100;
        if bucket < u32::from(self.percent) {
            self.trial.as_ref()
        } else {
            self.stable.as_ref()
        }
    }
}

fn valid_lane(lane: &str) -> bool {
    (1..=64).contains(&lane.len())
        && lane
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_'))
}

impl MemoryStore {
    pub async fn skill_rollout(&self, scope: MemoryScope, lane: &str) -> io::Result<SkillRollout> {
        if self.store.project.is_none()
            || !matches!(scope, MemoryScope::Project | MemoryScope::Section)
            || (scope == MemoryScope::Section && self.store.section.is_none())
            || !valid_lane(lane)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let state = SkillRollout::decode(self.store.call("skill_rollout", (scope, lane)).await?)?;
        for item in state.references() {
            if self
                .pending_withdrawal(scope, &item.id, Some(&item.generation))
                .await?
            {
                return Ok(SkillRollout {
                    revision: state.revision.clone(),
                    stable: None,
                    trial: None,
                    percent: 0,
                });
            }
        }
        Ok(state)
    }

    /// An explicit host assignment. Pass the last observed revision, or None
    /// for an untouched lane. Pass no lessons to disable the lane.
    pub async fn set_skill_rollout(
        &self,
        scope: MemoryScope,
        lane: &str,
        expected_revision: Option<&str>,
        stable: Option<&Lesson>,
        trial: Option<(&Lesson, u8)>,
    ) -> io::Result<SkillRollout> {
        let mut desired = SkillRollout {
            revision: None,
            stable: stable
                .map(|l| SkillRef::from_lesson(scope, l))
                .transpose()?,
            trial: trial
                .map(|(l, _)| SkillRef::from_lesson(scope, l))
                .transpose()?,
            percent: trial.map_or(0, |(_, percent)| percent),
        };
        if !desired.valid_assignment() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let before = self.skill_rollout(scope, lane).await?;
        if before.revision.as_deref() != expected_revision {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        for item in desired.references() {
            if self
                .ready_skill(scope, &item.id, &item.generation)
                .await?
                .is_none()
            {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
        }
        let args = (
            scope,
            lane,
            expected_revision,
            desired.stable.as_ref().map(SkillRef::wire),
            desired.trial.as_ref().map(SkillRef::wire),
            desired.percent,
        );
        let after = SkillRollout::decode(self.store.call("set_skill_rollout", args).await?)?;
        desired.revision = after.revision.clone();
        if desired != after || (after != before && after.revision == before.revision) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(after)
    }

    /// Bind the host decision to a single lane, lesson generation and input.
    pub fn rollout_decision(
        &self,
        session: &Session,
        lesson: &Lesson,
        intent: &SkillIntent<'_>,
        action: PreviewAction,
    ) -> Option<LessonDecision> {
        let (_, message) = self.preview_input(session, lesson.scope)?;
        if !valid_lane(intent.lane)
            || (action == PreviewAction::Consider && !intent.matches(&message.content))
        {
            return None;
        }
        let mut decision = self.lesson_decision(session, lesson, action)?;
        decision.lane = Some(intent.lane.to_owned());
        Some(decision)
    }

    /// Display only. A changed assignment, unbound selection or veto withholds
    /// the entire preview, even when the other revision would qualify.
    pub async fn preview_rollout<'a>(
        &'a self,
        session: &'a Session,
        scope: MemoryScope,
        intent: &SkillIntent<'_>,
        decisions: &[LessonDecision],
    ) -> io::Result<Option<SkillPreview<'a>>> {
        let Some((input, message)) = self.preview_input(session, scope) else {
            return Ok(None);
        };
        if !intent.matches(&message.content)
            || decisions
                .iter()
                .any(|d| d.input == input && d.action != PreviewAction::Consider)
        {
            return Ok(None);
        }
        let state = match self.skill_rollout(scope, intent.lane).await {
            Err(e) if e.kind() == io::ErrorKind::Unsupported => return Ok(None),
            other => other?,
        };
        let Some(chosen) = state.select(&input, intent.lane) else {
            return Ok(None);
        };
        if !decisions.iter().any(|d| {
            d.input == input
                && d.lane.as_deref() == Some(intent.lane)
                && d.id == chosen.id
                && d.generation == chosen.generation
        }) {
            return Ok(None);
        }
        let selected = LessonDecision {
            input,
            id: chosen.id.clone(),
            generation: chosen.generation.clone(),
            action: PreviewAction::Consider,
            lane: None,
        };
        let preview = self
            .preview_skill_revision(session, scope, &chosen.id, &chosen.generation, &[selected])
            .await?;
        if preview.is_none() || self.skill_rollout(scope, intent.lane).await? != state {
            return Ok(None);
        }
        for item in state.references() {
            if self.skipped_for_input(session, scope, &item.id, &item.generation)? {
                return Ok(None);
            }
        }
        Ok(preview)
    }
}
