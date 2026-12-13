//! Owner-directed Work dispatch into an existing ordinary Root.
use super::*;
use bamboo_domain::ProjectId;
use bamboo_engine::session_app::provider_model::session_effective_model_ref;

use crate::app_state::ticket_application::{project_manager, project_scan};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindWorkSession {
    pub operation_id: uuid::Uuid,
    pub project_id: ProjectId,
    pub work_id: String,
    pub expected_record_revision: u64,
    pub session_id: String,
    pub session_created_at: chrono::DateTime<chrono::Utc>,
}

impl TicketApplication {
    pub async fn bind_work_session(
        &self,
        principal: Principal,
        request: BindWorkSession,
    ) -> Result<Value> {
        if !matches!(principal, Principal::User { .. }) || request.operation_id.is_nil() {
            return Err(Error::ScopeDenied(
                "User-directed Work binding required".into(),
            ));
        }
        // The User action selects the target. Only the canonical Supervisor is
        // the durable sender of the Work contract and source of its ACK.
        let (service, _) = self.authority(principal).await?;
        let host = self.managed_work_host.get().ok_or_else(host_unavailable)?;
        let (binding, supervisor) = ticket_runtime::verified_scope_binding_for_service(
            self.storage.as_ref(),
            &service,
            DEFAULT_SUPERVISOR_SESSION_ID,
        )
        .await?;
        let authority = Authority::from_verified_host(
            binding,
            Principal::Supervisor {
                session_id: supervisor.id.clone(),
            },
        );
        let key = format!("bind-work-session/{}", request.operation_id);
        let (_, snapshot) = service.published()?;
        if let Some(receipt) = snapshot.receipts.get(&key) {
            let assignment = receipt
                .ids
                .get("assignment")
                .and_then(|id| snapshot.assignments.get(id))
                .ok_or(Error::IdempotencyConflict)?;
            let spec = &snapshot.intents[&assignment.dispatch_key].immutable_spec;
            let target = spec
                .managed_root
                .as_ref()
                .ok_or(Error::IdempotencyConflict)?;
            if spec.work_id != request.work_id
                || target.project_id != request.project_id
                || target.existing.as_ref().is_none_or(|existing| {
                    existing.session.session_id != request.session_id
                        || existing.session.created_at != request.session_created_at
                        || existing.work_record_revision != request.expected_record_revision
                })
            {
                return Err(Error::IdempotencyConflict);
            }
            let command = serde_json::from_str(&receipt.canonical_request)?;
            return self
                .enqueue_receipt(&service, &command, receipt.clone())
                .await;
        }

        self.require_managed_work_enabled().await?;
        let project = project_manager::active_project(&host.creator.projects, &request.project_id)?;
        let ticket = snapshot
            .tickets
            .get(&request.work_id)
            .filter(|_| snapshot.project.links.get(&request.work_id) == Some(&project.id))
            .ok_or_else(|| Error::ScopeDenied("Work is outside this Project".into()))?;
        if ticket.record_revision != request.expected_record_revision {
            return Err(Error::RevisionConflict);
        }
        if ticket.kind != TicketKind::Work
            || ticket.archived
            || ticket.paused
            || ticket.active_assignment.is_some()
            || !matches!(ticket.state, WorkState::Draft | WorkState::Ready)
        {
            return Err(Error::InvalidTransition(
                "Work must be an unpaused Draft or Ready card".into(),
            ));
        }
        let root = self
            .storage
            .load_execution_admission_snapshot(&request.session_id)
            .await?
            .filter(|session| session.created_at == request.session_created_at)
            .ok_or_else(|| Error::ScopeDenied("Original Session is unavailable".into()))?;
        let path = root
            .workspace_path_meta()
            .ok_or_else(|| Error::ResourceBlocked("Session has no explicit worktree".into()))?;
        if !SessionCallerReference::from(&root).is_ordinary_root()
            || root.project_id_meta().as_deref() != Some(project.id.as_str())
            || project_manager::manager_matches(&project, &root)
        {
            return Err(Error::ScopeDenied(
                "Select an ordinary Session in this Project".into(),
            ));
        }
        if ticket_runtime::read_dispatch(&root)?.is_some() {
            return Err(Error::ResourceBlocked(
                "This Session is already a Work execution Session".into(),
            ));
        }
        require_existing_context_idle(&root)?;
        let runs = host.runs.get().ok_or_else(host_unavailable)?;
        if runs
            .router
            .has_activation_owner_or_reservation(&root.id)
            .await
            || runs
                .runners
                .read()
                .await
                .get(&root.id)
                .is_some_and(|runner| {
                    matches!(
                        runner.status,
                        crate::app_state::AgentStatus::Pending
                            | crate::app_state::AgentStatus::Running
                    )
                })
        {
            return Err(Error::ResourceBlocked(
                "Wait for the current Session run to finish".into(),
            ));
        }

        let workspace_projects = Arc::clone(&host.creator.projects);
        let workspace_project = project.clone();
        let (binding, workspace) = tokio::task::spawn_blocking(move || {
            project_manager::selected_workspace(
                &workspace_projects,
                &workspace_project,
                Some(&path),
            )
        })
        .await
        .map_err(|error| Error::AuthorityUnavailable(error.to_string()))??;
        bamboo_engine::ticket_worker_plan::files::verify_workspace(workspace.clone()).await?;
        let projects = &host.creator.projects;
        if projects
            .find_workspace_owner_for_path(&workspace.worktree)
            .map_err(|error| Error::ScopeDenied(error.to_string()))?
            .is_none_or(|owner| owner.id != project.id)
        {
            return Err(Error::ScopeDenied(
                "Session worktree belongs to another Project".into(),
            ));
        }
        let canonical = crate::project_context::validate_explicit_session_workspace_with_resolver(
            projects,
            Some(&project.id),
            &workspace.worktree,
            &host.creator.workspace,
        )
        .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        if canonical != Path::new(&workspace.worktree) {
            return Err(Error::ScopeDenied(
                "Session worktree is not canonical".into(),
            ));
        }
        project_scan::verify_required_inputs(&service, ticket, &workspace).await?;
        let latest_context = snapshot
            .project
            .work_contexts
            .get(&ticket.id)
            .and_then(|hash| snapshot.project.contexts.get(hash));
        if latest_context
            .is_some_and(|context| context.workspace_binding.path != workspace.worktree)
        {
            return Err(Error::ResourceBlocked(
                "Work is prepared for another worktree".into(),
            ));
        }
        let context = ProjectContextSnapshot {
            project_id: project.id.clone(),
            project_revision: project.revision,
            resource_revision: project.resource_revision,
            workspace_binding: binding,
            contract_revision: ticket.contract_revision,
            contract: ticket.contract.clone(),
            sources: latest_context
                .map_or_else(Default::default, |context| context.sources.clone()),
        };
        self.validate_project_context(&project.id, Some(&context), true)?;
        let mut operations = Vec::new();
        if latest_context != Some(&context) {
            operations.push(Operation::SetProjectContext {
                work_id: ticket.id.clone(),
                context,
            });
        }
        if ticket.state == WorkState::Draft {
            operations.push(Operation::Ready {
                work_id: ticket.id.clone(),
            });
        }
        operations.push(Operation::Start {
            work_id: ticket.id.clone(),
            temp_id: "assignment".into(),
            workspace: Some(workspace),
        });
        let command = Command {
            operation_id: key,
            binding: snapshot.binding.clone(),
            expected_seq: snapshot.seq,
            expected_epoch: snapshot.authority_epoch,
            operations,
            source: None,
        };
        let model = host.existing_model(&*self.config.read().await, &root)?;
        let caller = SessionCallerReference::from(&supervisor);
        host.creator
            .check_original_caller(&caller)
            .await
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        self.record_update_dispatch().await?;

        let receipt = {
            let _guard = host.persistence.acquire_lock(&root.id).await;
            host.creator
                .store
                .bind_idle_work_root(&host.inbox, &root.id, |current, prior_activation_id| {
                    let existing = ExistingWorkRoot {
                        session: SessionCallerReference::from(&root),
                        metadata_version: root.metadata_version,
                        updated_at: root.updated_at,
                        work_record_revision: request.expected_record_revision,
                        prior_run_id: ExistingWorkRoot::run_id(&root).map(str::to_owned),
                        prior_activation_id,
                        prior_writer_fence: bamboo_domain::session::root_writer_fence(&root),
                        task_projection_base: ExistingWorkRoot::next_task_projection_base(&root)?,
                    };
                    if !existing.matches_checkpoint(current) {
                        return Err(Error::ResourceBlocked(
                            "The Session changed before binding".into(),
                        ));
                    }
                    require_existing_context_idle(current)?;
                    let target = ManagedWorkRoot {
                        operation_id: request.operation_id,
                        caller,
                        scope_revision: 0,
                        project_id: project.id,
                        model,
                        thinking_mode: Some(current.root_thinking_mode()),
                        section_id: None,
                        existing: Some(existing),
                    };
                    let receipt = service.dispatch_managed_work(
                        &authority,
                        &command,
                        &|spec| {
                            managed_work::validate_start(spec)?;
                            if !managed_work::matches_root(&target, spec, current) {
                                return Err(Error::ScopeDenied(
                                    "Session and Work workspace differ".into(),
                                ));
                            }
                            Ok(target.clone())
                        },
                        &|packet| {
                            managed_work::format_instruction(
                                packet,
                                bamboo_engine::session_messaging::MAX_SUPERVISOR_FOLLOWUP_BYTES,
                            )
                            .map(|_| ())
                        },
                    )?;
                    let published = service.published()?.1;
                    let assignment = published
                        .assignments
                        .get(&receipt.ids["assignment"])
                        .ok_or(Error::IdempotencyConflict)?;
                    let spec = &published.intents[&assignment.dispatch_key].immutable_spec;
                    if spec.managed_root.as_ref() != Some(&target) {
                        return Err(Error::IdempotencyConflict);
                    }
                    let dispatch =
                        ticket_runtime::dispatch_binding(&service, &assignment.dispatch_key, spec)?;
                    Ok((serde_json::to_string(&dispatch)?, receipt))
                })
                .await
                .map_err(existing_bind_error)?
        };
        self.enqueue_receipt(&service, &command, receipt).await
    }

    pub(super) async fn deliver_existing_work(
        &self,
        host: &ManagedWorkHost,
        service: &TicketService,
        spec: &DispatchSpec,
        dispatch: &ticket_runtime::TicketDispatchBinding,
        target: &ManagedWorkRoot,
        existing: &ExistingWorkRoot,
    ) -> Result<ticket_runtime::DispatchObservation> {
        use ticket_runtime::DispatchObservation;

        let id = &existing.session.session_id;
        let load = || async {
            host.creator
                .store
                .load_runtime_control_plane(id)
                .await?
                .filter(|root| managed_work::matches_root(target, spec, root))
                .ok_or_else(|| Error::ScopeDenied("Original Work Session changed".into()))
        };
        let root = {
            let _guard = host.persistence.acquire_lock(id).await;
            let root = load().await?;
            if ticket_runtime::read_dispatch(&root)?.as_ref() != Some(dispatch) {
                // A crash may have committed the Ticket intent before the
                // physical Root write. Repair only its original idle checkpoint.
                host.creator
                    .store
                    .bind_idle_work_root(&host.inbox, id, |current, activation| {
                        if !existing.matches_checkpoint(current)
                            || existing.prior_activation_id != activation
                            || !managed_work::matches_root(target, spec, current)
                        {
                            return Err(Error::ResourceBlocked(
                                "The Session changed before binding".into(),
                            ));
                        }
                        require_existing_context_idle(current)?;
                        ticket_runtime::require_dispatch_permission(service, dispatch)?;
                        Ok((serde_json::to_string(dispatch)?, ()))
                    })
                    .await
                    .map_err(existing_bind_error)?;
                load().await?
            } else {
                root
            }
        };
        host.creator.repo.load_merged_checked(id).await?;
        ticket_runtime::require_dispatch_permission(service, dispatch)?;
        let supervisor = target.supervisor().ok_or_else(host_unavailable)?;
        let operation = target.operation_id.to_string();
        let message = managed_work::first_instruction(
            service,
            spec,
            bamboo_engine::session_messaging::MAX_SUPERVISOR_FOLLOWUP_BYTES,
        )?;
        if ticket_runtime::read_dispatch(&root)?.as_ref() != Some(dispatch) {
            return Err(Error::ScopeDenied("Ticket binding changed".into()));
        }
        let observed_target = SupervisorCurrentUserTarget::capture(&root)
            .map_err(|error| Error::ScopeDenied(error.into()))?;
        let delivery = host
            .creator
            .messenger
            .supervisor_input(
                &target.caller,
                &supervisor,
                &observed_target,
                &operation,
                &message,
                bamboo_domain::session::inbox::SupervisorInput::BoundTicket {
                    expected_dispatch: root
                        .metadata
                        .get(ticket_runtime::TICKET_DISPATCH_KEY)
                        .ok_or_else(|| Error::ScopeDenied("Ticket binding disappeared".into()))?,
                },
            )
            .await;
        let receipt = match delivery {
            Ok(receipt) => receipt.delivery,
            Err(
                bamboo_engine::SessionMessengerError::Activation { receipt, .. }
                | bamboo_engine::SessionMessengerError::ActivationEligibility { receipt, .. },
            ) => receipt,
            Err(error) => return Err(Error::AuthorityUnavailable(error.to_string())),
        };
        let observed = ticket_runtime::query_dispatch(
            self.storage.as_ref(),
            service,
            &dispatch.dispatch_key,
            spec,
        )
        .await?;
        let DispatchObservation::Pending { session_id, .. } = observed else {
            return Ok(observed);
        };
        if receipt.generation == 0 || target.input_id(&session_id).as_ref() != Some(&receipt.id) {
            return Err(Error::ScopeDenied("Work input identity changed".into()));
        }
        Ok(DispatchObservation::Pending {
            session_id,
            first_input: Some(bamboo_domain::ObserverSupervisedRootInput {
                receipt_id: receipt.id,
                generation: receipt.generation,
                operation_id: bamboo_domain::SessionMessageId::parse(operation)
                    .map_err(|error| Error::ScopeDenied(error.to_string()))?,
            }),
        })
    }
}

impl ManagedWorkHost {
    fn existing_model(&self, config: &Config, root: &Session) -> Result<ProviderModelRef> {
        let mut model = match session_effective_model_ref(root) {
            Some(model) => model,
            None => ProviderModelRef::new(config.effective_default_provider(), &root.model),
        };
        model.provider = resolve_provider_routing_key(config, &model.provider, &self.providers)
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        if model.model.trim().is_empty() || model.model == "unknown" {
            return Err(Error::ScopeDenied("Session has no execution model".into()));
        }
        model.reasoning_effort = root.reasoning_effort;
        Ok(model)
    }
}

fn require_existing_context_idle(root: &Session) -> Result<()> {
    use bamboo_engine::runtime::{counted_loop, goal_state};

    let goal_running =
        goal_state::read_goal_state(root).is_some_and(|state| state.status.is_active());
    let loop_pending = counted_loop::read_loop_state(root)
        .map_err(|error| Error::ResourceBlocked(error.to_string()))?
        .is_some_and(|state| {
            matches!(
                state.status,
                counted_loop::LoopStatus::Running | counted_loop::LoopStatus::Finalizing
            )
        });
    if goal_running || loop_pending || root.is_parked_for_planned_update() {
        return Err(Error::ResourceBlocked(
            "Finish or stop the Session's active Goal or Loop first".into(),
        ));
    }
    Ok(())
}

fn existing_bind_error(error: Error) -> Error {
    match error {
        Error::Io(error) if error.kind() == io::ErrorKind::WouldBlock => {
            Error::ResourceBlocked(error.to_string())
        }
        error => error,
    }
}
