//! Only the host can submit evidence. The wire generation is never part of
//! a serializable reflection returned through the Memory tool.
use super::{Experience, Feedback, GuardedReflection, MemoryScope, MemoryStore};
use std::io;

mod repair;
pub use repair::{RepairCase, RepairPlan, RepairProgram};

impl MemoryStore {
    pub async fn supports_guarded_feedback(&self) -> io::Result<bool> {
        self.store.supports_feedback().await
    }

    pub async fn reflect_guarded(
        &self,
        scope: MemoryScope,
        session: &str,
        experience: Experience,
    ) -> io::Result<GuardedReflection> {
        let proposal = self
            .store
            .call::<GuardedReflection>("reflect_guarded", (scope, session, experience))
            .await?;
        proposal.validate(None)
    }

    pub async fn read_lesson(&self, scope: MemoryScope, id: &str) -> io::Result<GuardedReflection> {
        self.store
            .call::<GuardedReflection>("read_lesson", (scope, id))
            .await?
            .validate(Some(id))
    }

    pub async fn record_feedback_guarded(
        &self,
        scope: MemoryScope,
        id: &str,
        generation: &str,
        event: &str,
        outcome: Feedback,
    ) -> io::Result<GuardedReflection> {
        if generation.trim().is_empty() || id.trim().is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if outcome != Feedback::Corrected
            && self.pending_withdrawal(scope, id, Some(generation)).await?
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.store
            .call::<GuardedReflection>(
                "record_feedback_guarded",
                (scope, id, generation, event, outcome),
            )
            .await?
            .validate(Some(id))
    }
}

impl GuardedReflection {
    pub(super) fn validate(self, id: Option<&str>) -> io::Result<Self> {
        if self.generation.trim().is_empty()
            || self.reflection.id.trim().is_empty()
            || id.is_some_and(|id| id != self.reflection.id)
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(self)
    }
}
