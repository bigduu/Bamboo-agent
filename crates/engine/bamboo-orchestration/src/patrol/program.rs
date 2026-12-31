//! Program-only patrol over the existing checkpoint and current Host facts.
//!
//! There is no model, budget, provider or delivery capability in this entrypoint.
//! An escalation is a pending intent: only the separately authorized delivery
//! adapter may increment its attempts or acknowledge it. Outstanding diagnostic
//! requests and settlement debt remain intact for their original adapters.

use super::{
    report, status, CheckpointPort, Clock, Error, ObservationPort, Policy, PortError, Report,
    Scope, StoredCheckpoint, TickStep,
};

/// Trusted caller selection, not read authority or a recovered policy grant.
pub struct ProgramSelection<'a> {
    pub project_id: &'a bamboo_domain::ProjectId,
    pub work_ids: &'a [String],
}

/// One bounded program pass. Construction neither installs a policy nor starts
/// a worker; callers still supply fresh authorized observations and canonical CAS.
pub struct ProgramPatrol {
    patrol: super::Patrol,
}

impl ProgramPatrol {
    pub fn new(policy: Policy) -> Result<Self, Error> {
        Ok(Self {
            patrol: super::Patrol::new(policy, None)?,
        })
    }

    /// Bounded assembly used by the existing Ready worker. Reads the current
    /// canonical attempt for the selected Project/Works and leaves all Ticket
    /// facts untouched. Only a changed snapshot or due check writes the journal.
    pub fn tick_project(
        &self,
        service: &bamboo_tickets::TicketService,
        authority: &bamboo_tickets::Authority,
        selection: &ProgramSelection<'_>,
        clock: &dyn Clock,
        checkpoints: &mut dyn CheckpointPort,
    ) -> Result<usize, Error> {
        self.tick_project_with_observations(
            service,
            authority,
            selection,
            clock,
            checkpoints,
            &mut |scope| super::host::read_observation(service, authority, scope),
        )
    }

    /// The outer Host may prepare runtime samples before this synchronous pass.
    /// The factory is a read projection, not authority: the same fixed Ticket
    /// snapshot, per-chunk authorization and exact Scope checks still apply.
    pub fn tick_project_with_observations(
        &self,
        service: &bamboo_tickets::TicketService,
        authority: &bamboo_tickets::Authority,
        selection: &ProgramSelection<'_>,
        clock: &dyn Clock,
        checkpoints: &mut dyn CheckpointPort,
        observations: &mut dyn FnMut(&Scope) -> Result<super::host::TicketObservation, PortError>,
    ) -> Result<usize, Error> {
        self.visit_project_with_observations(
            service,
            authority,
            selection,
            clock,
            checkpoints,
            observations,
            &mut |scope, checkpoints, observations, _existing| {
                self.tick(scope, clock, checkpoints, observations)
                    .map(|_| ())
            },
        )
    }

    /// Visit only due, currently authorized scopes through the same bounded
    /// Ready selection. The outer Host can supply the staged semantic pass.
    #[allow(clippy::too_many_arguments)]
    pub fn visit_project_with_observations(
        &self,
        service: &bamboo_tickets::TicketService,
        authority: &bamboo_tickets::Authority,
        selection: &ProgramSelection<'_>,
        clock: &dyn Clock,
        checkpoints: &mut dyn CheckpointPort,
        observations: &mut dyn FnMut(&Scope) -> Result<super::host::TicketObservation, PortError>,
        visit: &mut dyn FnMut(
            &Scope,
            &mut dyn CheckpointPort,
            &mut dyn ObservationPort,
            Option<&StoredCheckpoint>,
        ) -> Result<(), Error>,
    ) -> Result<usize, Error> {
        if selection.work_ids.len() > bamboo_tickets::CLAIM_CANDIDATE_LIMIT
            || selection.work_ids.iter().any(|id| !super::valid_id(id))
            || selection
                .work_ids
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != selection.work_ids.len()
        {
            return Err(Error::InvalidConfiguration);
        }
        if !matches!(
            authority.principal(),
            bamboo_tickets::Principal::Runtime | bamboo_tickets::Principal::Supervisor { .. }
        ) {
            return Err(PortError::Denied.into());
        }
        let (commit, snapshot) = service.published().map_err(|_| PortError::Unavailable)?;
        let health = service.health();
        // Ready permits 64 Works; the canonical inspect API bounds each read
        // to 32. Authorize every chunk against one fixed snapshot before any
        // journal write, without relaxing that API's limit.
        for work_ids in selection.work_ids.chunks(32) {
            let inspected = service
                .work_inspect_sections(
                    authority,
                    work_ids,
                    &bamboo_tickets::InspectOptions {
                        sections: std::collections::BTreeSet::new(),
                        depth: 0,
                        budget_bytes: 65_536,
                        fixed_commit: Some(commit.clone()),
                    },
                )
                .map_err(super::host::ticket_error)?;
            if inspected.snapshot.commit != commit {
                return Err(PortError::Conflict.into());
            }
        }
        let mut checked = 0;
        for work_id in selection.work_ids {
            let (_, current) = service.published().map_err(|_| PortError::Unavailable)?;
            // Settlement can advance HEAD without changing any execution fact.
            if current.execution_facts_revision() != snapshot.execution_facts_revision()
                || current.binding != snapshot.binding
                || current.seq < snapshot.seq
                || service.health() != health
            {
                return Err(PortError::Conflict.into());
            }
            if snapshot.project.links.get(work_id) != Some(selection.project_id) {
                return Err(PortError::Denied.into());
            }
            let assignment = super::host::current_assignment_id(&snapshot, work_id)?;
            let Some(assignment) = assignment else {
                continue;
            };
            let scope = super::host::scope_for_assignment(
                service,
                authority,
                selection.project_id.as_str(),
                work_id,
                &assignment,
            )?;
            let mut observation = observations(&scope)?;
            if observation.scope() != &scope {
                return Err(PortError::Denied.into());
            }
            let existing = checkpoints.load(&scope)?;
            if let Some(stored) = &existing {
                super::validate_checkpoint(&stored.checkpoint, &scope)?;
                if stored.version == 0 {
                    return Err(Error::InvalidCheckpoint);
                }
                if stored.checkpoint.last_check_ms > clock.now_ms() {
                    return Err(Error::ClockRegression);
                }
                if stored.checkpoint.source_revision == snapshot.execution_facts_revision()
                    && stored.checkpoint.next_check_ms > clock.now_ms()
                {
                    continue;
                }
            }
            visit(&scope, checkpoints, &mut observation, existing.as_ref())?;
            checked += 1;
        }
        Ok(checked)
    }

    /// Read current facts even when semantic adapters are unavailable. A saved
    /// checkpoint never authorizes a read, dispatch, model call or Ticket update.
    ///
    /// Active diagnostic operations and unsettled charges require their exact
    /// original adapters. Report NeedsSupervisor without changing their request,
    /// reservation, phase or delivery receipt, even after observed progress.
    pub fn tick(
        &self,
        scope: &Scope,
        clock: &dyn Clock,
        checkpoints: &mut dyn CheckpointPort,
        observations: &mut dyn ObservationPort,
    ) -> Result<Report, Error> {
        let (mut cp, mut version) = self.patrol.begin_tick(scope, clock, checkpoints)?;
        let observation = observations.observation(scope, cp.cursor)?;
        // No provider, budget or outbox capability crosses this boundary.
        let outcome = match self.patrol.advance(&mut cp, &observation, None)? {
            TickStep::Report(status) => status,
            TickStep::Deliver => status(&cp),
            TickStep::Prepare | TickStep::Reconcile => return Err(Error::InvalidCheckpoint),
        };
        self.patrol.save(checkpoints, &mut version, &mut cp)?;
        Ok(report(&cp, outcome))
    }
}
