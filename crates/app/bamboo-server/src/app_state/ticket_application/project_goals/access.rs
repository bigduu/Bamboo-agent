use super::*;
use bamboo_domain::{SessionCallerReference, SupervisorReference, DEFAULT_SUPERVISOR_SESSION_ID};
use bamboo_orchestration::managed_session::project_worker::progress;
use std::collections::BTreeSet;

fn disabled_for_goals(references: &BTreeSet<String>, mode: Mode) -> bool {
    references.iter().any(|raw| {
        bamboo_domain::resolve_disabled_tool_reference_name(raw.trim(), |n| {
            matches!(n, "project_manager_work" | "work_dispatch" | "work_inspect")
        })
        .is_some_and(|name| {
            matches!(name.as_str(), "project_manager_work" | "work_inspect")
                || (mode == Mode::Manage && name == "work_dispatch")
        })
    })
}

impl DispatchFence {
    // Called inside the synchronous Start transaction. A pending writer
    // must not deadlock the ledger or let an old dispatch policy through.
    pub(in crate::app_state::ticket_application) fn validate_commit(
        &self,
        app: &TicketApplication,
    ) -> bamboo_tickets::Result<()> {
        use bamboo_tickets::Error as TicketError;
        let config = app
            .config
            .try_read()
            .map_err(|_| TicketError::RevisionConflict)?;
        if !config.features.ticket_mutation
            || !config.features.ticket_dispatch
            || disabled_for_goals(&config.disabled_tool_references(), Mode::Manage)
        {
            return Err(TicketError::denied("Project dispatch disabled"));
        }
        if !self.valid() {
            return Err(TicketError::RevisionConflict);
        }
        Ok(())
    }
}

impl TicketApplication {
    pub(super) fn goal_project(&self, id: &ProjectId) -> Result<ProjectManifest, Error> {
        let host = self.project_work_host().map_err(|_| Error::Unavailable)?;
        project_manager::active_project(&host.creator.projects, id).map_err(|_| Error::Forbidden)
    }

    async fn goal_supervisor(&self) -> Result<SupervisorReference, Error> {
        let owner = self
            .storage
            .load_root_authority(DEFAULT_SUPERVISOR_SESSION_ID)
            .await?
            .ok_or(Error::Forbidden)?;
        let reference = SupervisorReference {
            session_id: owner.id.clone(),
            incarnation_id: owner.supervisor_incarnation_id().ok_or(Error::Forbidden)?,
        };
        let current = self
            .storage
            .inspect_supervisor_current_user_scope(&reference)
            .await
            .map_err(|_| Error::Forbidden)?;
        if owner.id != DEFAULT_SUPERVISOR_SESSION_ID
            || current.created_at != owner.created_at
            || self
                .storage
                .find_host_session_scope(&SessionCallerReference::from(&owner))
                .await?
                .is_some()
        {
            return Err(Error::Forbidden);
        }
        Ok(reference)
    }

    pub(in crate::app_state::ticket_application) async fn verify_personal_bot(
        &self,
        session: &Session,
    ) -> Result<(), Error> {
        let owner = self.goal_supervisor().await?;
        if owner.session_id != session.id
            || Some(owner.incarnation_id) != session.supervisor_incarnation_id()
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    async fn goal_permission(&self, manager: &Session, mode: Mode) -> Result<(), Error> {
        let mut disabled = self.config.read().await.disabled_tool_references();
        if let Some(raw) = manager.metadata.get("disabled_tools") {
            let names: Vec<String> = serde_json::from_str(raw).map_err(|_| Error::Forbidden)?;
            disabled.extend(names);
        }
        if manager.check_execution_compatibility().is_err()
            || !manager.is_project_manager_session()
            || disabled_for_goals(&disabled, mode)
            || manager.has_plan_overlay()
        {
            return Err(Error::Forbidden);
        }
        if mode == Mode::Manage {
            if manager
                .agent_runtime_state
                .as_ref()
                .is_some_and(|state| state.read_only)
            {
                return Err(Error::Forbidden);
            }
            self.require_managed_work_enabled()
                .await
                .map_err(|_| Error::Forbidden)?;
        }
        Ok(())
    }

    pub(super) async fn authorize_goal(
        &self,
        original: &ProjectManifest,
        entry: &Entry,
    ) -> Result<Identity, Error> {
        let host = self.project_work_host().map_err(|_| Error::Unavailable)?;
        let target = &entry.goal.target;
        target.validate()?;
        if entry.goal.mode == Mode::Manage {
            self.require_managed_work_enabled()
                .await
                .map_err(|_| Error::Forbidden)?;
        }
        if entry.scope != scope(original) {
            return Err(Error::Conflict);
        }
        // Validate the selected scope before reserving a new Manager Root.
        if !target.ticket_ids.is_empty() {
            evidence::validate_selection(self, original, &target.ticket_ids)
                .await
                .map_err(|_| Error::Invalid)?;
        }
        let manager_id = if let Some(existing) = &entry.identity {
            // A failed resume must not install a new Manager over a missing
            // or incompatible Root, even temporarily.
            existing.manager.clone()
        } else {
            project_manager::ensure_manager(
                &host.creator.projects,
                &host.persistence,
                &self.config,
                &host.creator.account,
                &original.id,
            )
            .await
            .map_err(|_| Error::Forbidden)?
            .id
        };
        let manager = self
            .storage
            .load_execution_admission_snapshot(&manager_id)
            .await?
            .ok_or(Error::Forbidden)?;
        let current = self.goal_project(&original.id)?;
        if scope(&current) != entry.scope || !project_manager::manager_matches(&current, &manager) {
            return Err(Error::Conflict);
        }
        self.goal_permission(&manager, entry.goal.mode).await?;
        // An owner may enable an observation before ever opening Personal
        // Bot on a Host without Tickets. Bind its persistent identity now.
        // Neither a background check nor a resume may create a replacement.
        if entry.identity.is_none() && self.service.get().is_none() {
            let model = {
                let config = self.config.read().await;
                bamboo_engine::model_config_helper::get_default_model_from_config(&config)
                    .unwrap_or_default()
            };
            bamboo_engine::session_app::supervisor::SupervisorSessionService::new(
                self.storage.clone(),
            )
            .get_or_create_default(&model)
            .await
            .map_err(|_| Error::Forbidden)?;
        }
        let identity = Identity {
            scope: entry.scope.clone(),
            manager: manager.id.clone(),
            conversation: SessionConversationFence::capture(&manager)?,
            supervisor: self.goal_supervisor().await?,
        };
        // A cold resume must not transfer authority across session clears,
        // replacement Managers or another Supervisor incarnation.
        if entry.identity.as_ref().is_some_and(|old| old != &identity) {
            return Err(Error::Forbidden);
        }
        Ok(identity)
    }

    pub(super) async fn current_review(&self, project: &ProjectManifest, entry: &Entry) -> bool {
        let Some(identity) = entry.identity.as_ref() else {
            return false;
        };
        let Ok(Some(manager)) = self
            .storage
            .load_runtime_control_plane(&identity.manager)
            .await
        else {
            return false;
        };
        if !identity.conversation.matches(&manager)
            || !project_manager::manager_matches(project, &manager)
            || self.goal_supervisor().await.ok().as_ref() != Some(&identity.supervisor)
        {
            return false;
        }
        evidence::observe(self, project, &entry.goal.target.ticket_ids)
            .await
            .is_ok_and(|facts| facts.accepted && Some(&facts.marker) == entry.marker.as_ref())
    }

    pub(super) async fn goal_manager(
        &self,
        project: &ProjectManifest,
        identity: &Identity,
        mode: Mode,
        monitor_only: bool,
    ) -> Result<Session, Reason> {
        let host = self.project_work_host().map_err(|_| Reason::Source)?;
        let manager = self
            .storage
            .load_execution_admission_snapshot(&identity.manager)
            .await
            .map_err(|_| Reason::Source)?
            .ok_or(Reason::Permission)?;
        let current = self
            .goal_project(&project.id)
            .map_err(|_| Reason::Permission)?;
        if scope(&current) != identity.scope
            || current.revision != project.revision
            || !project_manager::manager_matches(&current, &manager)
            || !identity.conversation.matches(&manager)
            || self
                .goal_supervisor()
                .await
                .map_err(|_| Reason::Permission)?
                != identity.supervisor
        {
            return Err(Reason::Permission);
        }
        if monitor_only {
            if !self.can_monitor_cold_project(&project.id, &manager).await {
                return Err(Reason::Owner);
            }
        } else if self
            .project_activity(&project.id)
            .await
            .map_err(|_| Reason::Source)?
            .paused
            || !self.project_admission.manager_allowed(&manager)
        {
            return Err(Reason::Permission);
        }
        if progress::pending_input(&manager).is_some() {
            return Err(Reason::Owner);
        }
        self.goal_permission(&manager, mode)
            .await
            .map_err(|_| Reason::Permission)?;
        let runs = host.runs.get().ok_or(Reason::Source)?;
        if manager.is_parked_for_planned_update()
            || manager.has_runtime_wait()
            || runs
                .router
                .has_activation_owner_or_reservation(&manager.id)
                .await
        {
            return Err(Reason::Busy);
        }
        Ok(manager)
    }
}
