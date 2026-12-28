//! Supervised facts belong to durable Main. Only a fenced Root may update
//! them and only its retained Inbox lease may derive an input transition.

use super::*;
use bamboo_domain::{SupervisedRootOutcomeResult as ResultKind, SupervisedRootOutcomes};
use root_actor_runtime::RootActorWriteProof;

pub(super) fn conflict(reason: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        bamboo_domain::SessionAuthorityConflict(reason.to_string()),
    )
}

fn tracked(session: &Session) -> Option<&SupervisedRootOutcomes> {
    session
        .runtime_metadata
        .as_ref()?
        .supervised_root_outcomes
        .as_ref()
}

fn outcome_source(main: Option<&Session>) -> io::Result<&Session> {
    main.ok_or_else(|| conflict("Root outcome source Main is missing"))
}

impl FullSaveState {
    pub(super) async fn reconcile_outcomes(
        self: Box<Self>,
        guards: &Arc<DefaultWriterGuards>,
    ) -> io::Result<Box<Self>> {
        let Some(actor) = guards.root_actor.as_ref() else {
            if tracked(&self.candidate) != self.previous_main.as_ref().and_then(tracked) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    bamboo_domain::SessionAuthorityConflict(
                        "Root outcome facts require a fenced Main transition".into(),
                    ),
                ));
            }
            return Ok(self);
        };
        // Reject a missing Main before scheduling any writer job. Moving
        // the existing box through the job keeps both transcripts in place.
        let durable = outcome_source(self.previous_main.as_ref())?;
        let (mut save, mut outcomes, binding) = if let Some(input) = guards.input.clone() {
            let actor = actor.clone();
            SessionStoreV2::default_writer_job(guards, move || {
                let (outcomes, binding) = input.outcomes_after_input(
                    &actor,
                    outcome_source(self.previous_main.as_ref())?,
                    self.previous_sidecar.as_ref(),
                )?;
                Ok((self, outcomes, binding))
            })
            .await?
        } else {
            let outcomes = tracked(durable).cloned();
            (self, outcomes, None)
        };
        let durable = outcome_source(save.previous_main.as_ref())?;
        let candidate = &mut save.candidate;
        if let Some(facts) = &mut outcomes {
            resume_permissions(facts, durable, candidate, actor, guards)?;
        }

        // The candidate belongs to this save. On error reconciliation drops
        // the entire box before any candidate publication can occur.
        let prior = tracked(durable);
        let changed =
            tracked(candidate) != outcomes.as_ref() || prior.is_some() || binding.is_some();
        if let Some(prior) = prior {
            rebase_supervised_input_transcript(candidate, durable, prior)?;
        }
        if guards.root_outcome_finalized {
            if guards.input.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Root input and final outcome cannot share a transition",
                ));
            }
            if let Some(facts) = &mut outcomes {
                finalize(facts, durable, candidate, actor)?;
            }
        }
        if changed {
            if let Some(binding) = binding {
                let key = bamboo_domain::session::managed_workspace_binding_key(
                    &actor.owner().fence.run_id,
                );
                candidate.metadata.insert(key, binding);
            }
            if outcomes.is_some() || candidate.runtime_metadata.is_some() {
                candidate
                    .runtime_metadata
                    .get_or_insert_with(Default::default)
                    .supervised_root_outcomes = outcomes;
            }
        }
        Ok(save)
    }
}

fn resume_permissions(
    facts: &mut SupervisedRootOutcomes,
    durable: &Session,
    candidate: &Session,
    actor: &RootActorWriteProof,
    guards: &DefaultWriterGuards,
) -> io::Result<()> {
    let fence = &actor.owner().fence;
    if guards.input.is_none() {
        if let Some(response) = bamboo_domain::consumed_pending_permission(durable, candidate) {
            let reset = durable
                .conversation_reset_sha256()
                .map_err(|error| other_io_error(error.to_string()))?;
            facts
                .reserve_permission_resume(fence, reset.as_deref(), &response)
                .map_err(io::Error::other)?;
        }
    }
    if let Some(response) = &guards.once_response_handoff {
        let reset = durable
            .conversation_reset_sha256()
            .map_err(io::Error::other)?;
        facts
            .recover_permission_resume(fence, reset.as_deref(), response)
            .map_err(io::Error::other)?;
    }
    Ok(())
}

fn finalize(
    outcomes: &mut SupervisedRootOutcomes,
    durable: &Session,
    main: &Session,
    actor: &RootActorWriteProof,
) -> io::Result<()> {
    let fence = &actor.owner().fence;
    if outcomes
        .facts
        .last()
        .is_some_and(|fact| fact.result.is_none() && fact.run_id != fence.run_id)
    {
        let reset = durable.conversation_reset_sha256().map_err(conflict)?;
        outcomes
            .mark_predecessor_interrupted(fence, reset.as_deref())
            .map_err(conflict)?;
    }
    if !outcomes
        .facts
        .iter()
        .any(|fact| fact.run_id == fence.run_id)
    {
        return Ok(());
    }
    let result = match main.last_run_status().as_deref() {
        Some("completed") => ResultKind::Completed,
        Some("error") => ResultKind::Failed,
        Some("cancelled") => ResultKind::Cancelled,
        Some("suspended") => ResultKind::Suspended,
        _ => return Err(conflict("final Root status is unavailable")),
    };
    if result == ResultKind::Suspended
        && outcomes
            .facts
            .last()
            .is_some_and(|fact| fact.run_id == fence.run_id && fact.result.is_none())
    {
        if let Some(question) = bamboo_domain::pending_permission_occurrence(main) {
            outcomes
                .record_question(fence, &question)
                .map_err(io::Error::other)?;
        }
    }
    outcomes
        .finalize_from_main(fence, result, main)
        .map_err(conflict)?;
    Ok(())
}
