//! Host wiring for the explicit Supervisor Work Start route.
use super::*;

mod existing;
use bamboo_domain::{
    ActorDirectoryError, ActorDirectoryPort, ProjectStatus, ProviderModelRef, Session,
    SessionCallerReference, SupervisorCurrentUserTarget,
};
use bamboo_engine::model_config_helper::{
    get_fast_model_for_provider, get_reasoning_effort_for_provider, resolve_provider_routing_key,
};
use bamboo_engine::session_app::child_session::ChildSessionPort;
use bamboo_orchestration::managed_work::{self, routing};
use bamboo_server_tools::session_control::root_creation::SupervisedRootCreateRequest;
use bamboo_server_tools::session_control::root_run::SupervisedRootRunPort;
pub use existing::BindWorkSession;
use std::collections::BTreeMap;

use crate::app_state::supervised_root_create::SupervisedRootCreator;
use crate::app_state::supervised_root_run::SupervisedRootRunController;

#[derive(Clone)]
pub(super) struct ManagedWorkHost {
    pub(super) creator: Arc<SupervisedRootCreator>,
    pub(super) persistence: Arc<bamboo_storage::LockedSessionStore>,
    pub(super) providers: Arc<bamboo_llm::ProviderRegistry>,
    pub(super) inbox: Arc<bamboo_storage::FileSessionInbox>,
    pub(super) runs: OnceLock<Arc<SupervisedRootRunController>>,
}

impl TicketApplication {
    pub(in crate::app_state) fn bind_managed_work_host(
        &self,
        creator: Arc<SupervisedRootCreator>,
        persistence: Arc<bamboo_storage::LockedSessionStore>,
        providers: Arc<bamboo_llm::ProviderRegistry>,
        inbox: Arc<bamboo_storage::FileSessionInbox>,
    ) {
        let _ = self.managed_work_host.set(ManagedWorkHost {
            creator,
            persistence,
            providers,
            inbox,
            runs: OnceLock::new(),
        });
    }

    pub(in crate::app_state) fn bind_managed_work_runs(
        &self,
        runs: Arc<SupervisedRootRunController>,
    ) {
        if let Some(host) = self.managed_work_host.get() {
            let _ = host.runs.set(runs);
        }
    }

    pub(in crate::app_state) fn managed_work_service(
        &self,
    ) -> std::sync::Weak<OnceLock<Arc<TicketService>>> {
        Arc::downgrade(&self.service)
    }

    pub(crate) async fn dispatch_from_supervisor(
        &self,
        principal: Principal,
        command: &Command,
        caller: Option<&SessionCallerReference>,
        preflight: Option<routing::Requirements>,
    ) -> Result<Value> {
        let [Operation::Start {
            work_id, workspace, ..
        }] = command.operations.as_slice()
        else {
            if preflight.is_some() {
                return Err(Error::InvalidTransition(
                    "preflight requires exactly one Start".into(),
                ));
            }
            return self
                .dispatch_managed_start(principal, command, caller, None, None)
                .await;
        };
        let (service, authority) = self.authority(principal.clone()).await?;
        let (_, board) = service.published()?;
        let bamboo_orchestration::dispatch::Admission::Prepare(starts) =
            bamboo_orchestration::dispatch::decide(&board, command)?
        else {
            // A preview never admits, resumes or acknowledges an old dispatch.
            if preflight.is_some() {
                return Err(Error::IdempotencyConflict);
            }
            return self
                .dispatch_managed_start(principal, command, caller, None, None)
                .await;
        };
        let route = routing::select(
            &board,
            work_id,
            workspace.is_some(),
            preflight.as_ref(),
            chrono::Utc::now().timestamp_millis().max(0) as u64,
        )?;
        drop(board);
        if preflight.is_none() || workspace.is_some() {
            return self
                .dispatch_managed_start(principal, command, caller, None, preflight.map(|_| route))
                .await;
        }
        let caller = caller
            .ok_or_else(|| Error::ScopeDenied("original Work dispatch caller missing".into()))?;
        let supervisor = self.preview_caller(caller).await?;
        self.require_managed_work_enabled().await?;
        self.preflight_ticket_starts(starts).await?;
        self.validate_project_operations(&service, command)?;
        let adapter = self.adapter.get().ok_or_else(|| {
            Error::AuthorityUnavailable("Ticket Child adapter unavailable".into())
        })?;
        if adapter.scheduler.acquire().is_none() {
            return Err(Error::AuthorityUnavailable(
                "Ticket Child scheduler unavailable".into(),
            ));
        }
        // Resolve the same role as create_ticket_child_action. The eventual
        // queue owner checks the frozen profile and current launch again.
        if let Some(profile) = adapter
            .resolve_named_profile(&supervisor, "worker")
            .await
            .map_err(|e| Error::ScopeDenied(e.to_string()))?
        {
            if !profile.supports_tool("Task") {
                return Err(Error::ScopeDenied(
                    "Native Work requires Task in the selected worker profile".into(),
                ));
            }
        }
        let _permit = self
            .update_admission
            .enter()
            .await
            .map_err(|e| Error::ResourceBlocked(e.to_string()))?;
        self.require_managed_work_enabled().await?;
        self.preview_caller(caller).await?;
        service.preview_start(&authority, command, None)?;
        Ok(preview_response(command, route))
    }

    async fn preview_caller(&self, caller: &SessionCallerReference) -> Result<Session> {
        self.storage
            .load_root_authority(&caller.session_id)
            .await?
            .filter(|root| {
                root.supervisor_incarnation_id().is_some() && caller.matches_session(root)
            })
            .ok_or_else(|| Error::ScopeDenied("Work preview caller changed".into()))
    }

    pub(super) async fn dispatch_managed_start(
        &self,
        principal: Principal,
        command: &Command,
        caller: Option<&SessionCallerReference>,
        placement: Option<(
            &bamboo_domain::ProjectManifest,
            Option<&str>,
            &project_manager::native_run::Initiator<'_>,
        )>,
        preview: Option<routing::Route>,
    ) -> Result<Value> {
        let starts: Vec<_> = command
            .operations
            .iter()
            .filter_map(|operation| match operation {
                Operation::Start { workspace, .. } => Some(workspace.as_ref()),
                _ => None,
            })
            .collect();
        // The existing workspace-free Work route also handles legacy rework.
        // An explicit worktree selects the independent Session admission below.
        if placement.is_none()
            && preview.is_none()
            && starts.iter().all(|workspace| workspace.is_none())
        {
            return self.dispatch(principal, command).await;
        }
        if command.operations.len() > 64 {
            return Err(Error::ContextBudgetExceeded);
        }
        let caller = caller
            .ok_or_else(|| Error::ScopeDenied("original Work dispatch caller missing".into()))?;
        let (service, authority) = self.authority(principal).await?;
        let (_, snapshot) = service.published()?;
        let host = self.managed_work_host.get().ok_or_else(host_unavailable)?;
        let supervisor = host
            .creator
            .check_original_caller(caller)
            .await
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        if let bamboo_orchestration::dispatch::Admission::Replay(_) =
            bamboo_orchestration::dispatch::decide(&snapshot, command)?
        {
            if preview.is_some() {
                return Err(Error::IdempotencyConflict);
            }
            self.record_update_dispatch().await?;
            host.creator
                .check_original_caller(caller)
                .await
                .map_err(|error| Error::ScopeDenied(error.to_string()))?;
            let receipt = if let Some((project, _, initiator)) = placement {
                initiator.verify(self, project).await?;
                let _project = initiator.retain_for_start(self, project)?;
                // The replay path can include an atomic context adoption.
                service.dispatch_managed_work(
                    &authority,
                    command,
                    &|_| Err(Error::RevisionConflict),
                    &|_| Err(Error::RevisionConflict),
                )?
            } else {
                service.work_dispatch(&authority, command)?
            };
            return self.enqueue_receipt(&service, command, receipt).await;
        }
        self.require_managed_work_enabled().await?;
        let reference = bamboo_domain::SupervisorReference {
            session_id: supervisor.id.clone(),
            incarnation_id: supervisor
                .supervisor_incarnation_id()
                .ok_or_else(|| Error::ScopeDenied("canonical Work Supervisor required".into()))?,
        };
        let scope = host
            .creator
            .store
            .inspect_supervisor_current_user_scope(&reference)
            .await?;
        let (model, thinking_mode, worktrees) = {
            let config = self.config.read().await;
            (
                host.fast_model(&config)?,
                config
                    .features
                    .work_ultra_by_default
                    .then_some(bamboo_domain::RootThinkingMode::Ultra),
                config.worktrees.clone(),
            )
        };
        let mut projects = BTreeMap::new();
        for workspace in starts {
            let workspace = workspace.ok_or_else(|| {
                Error::ScopeDenied("Managed Work requires an explicit isolated worktree".into())
            })?;
            bamboo_engine::ticket_worker_plan::files::verify_workspace(workspace.clone()).await?;
            let owner = host
                .creator
                .projects
                .workspace_owner_for_project(
                    &workspace.worktree,
                    placement.map(|(project, _, _)| &project.id),
                )
                .map_err(|error| Error::ScopeDenied(error.to_string()))?;
            let Some(project) = owner.filter(|p| p.status == ProjectStatus::Active) else {
                let source = host
                    .creator
                    .projects
                    .workspace_owner_for_project(
                        &workspace.repo,
                        placement.map(|(project, _, _)| &project.id),
                    )
                    .map_err(|error| Error::ScopeDenied(error.to_string()))?
                    .filter(|p| p.status == ProjectStatus::Active);
                let required = source.as_ref().map_or_else(
                    || format!("an active Project owning {}", workspace.repo),
                    |p| format!("Project {} ({})", p.id, p.name),
                );
                let root = crate::handlers::agent::worktrees::dispatch_root(
                    &worktrees,
                    source.as_ref().map(|p| &p.id),
                )
                .map_or_else(
                    || "Set a persistent worktree root.".to_owned(),
                    |root| format!("Use configured root {root}."),
                );
                return Err(Error::ScopeDenied(format!(
                    "Worktree {} must be bound to {required}. {root} Use work_project_manager action prepare_worktree before dispatch.",
                    workspace.worktree
                )));
            };
            let path = crate::project_context::validate_explicit_session_workspace_with_resolver(
                &host.creator.projects,
                Some(&project.id),
                &workspace.worktree,
                &host.creator.workspace,
            )
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
            if path != Path::new(&workspace.worktree) {
                return Err(Error::ScopeDenied("Worktree path must be canonical".into()));
            }
            crate::handlers::agent::worktrees::check_dispatch_root(
                &worktrees,
                &project.id,
                &path,
                false,
            )
            .map_err(Error::ScopeDenied)?;
            if placement.is_some_and(|(expected, _, _)| expected.id != project.id) {
                return Err(Error::ScopeDenied(
                    "Managed Work workspace belongs to another Project".into(),
                ));
            }
            projects.insert(workspace.worktree.clone(), project.id);
        }
        if let [Operation::Start {
            work_id,
            workspace: Some(workspace),
            ..
        }] = command.operations.as_slice()
        {
            let work = snapshot
                .tickets
                .get(work_id)
                .ok_or(Error::RevisionConflict)?;
            project_scan::verify_required_inputs(&service, work, workspace).await?;
        }
        self.validate_project_operations(&service, command)?;
        if preview.is_none() {
            self.record_update_dispatch().await?;
        }
        host.creator
            .check_original_caller(caller)
            .await
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        if let Some((project, _, initiator)) = placement {
            initiator.verify(self, project).await?;
        }
        self.require_managed_work_enabled().await?;
        self.validate_project_operations(&service, command)?;
        let owner_coding_operation =
            placement.and_then(|(_, _, initiator)| initiator.owner_coding_operation());
        let select_root = |spec: &DispatchSpec| {
            managed_work::validate_start(spec)?;
            let project_id = spec
                .workspace
                .as_ref()
                .and_then(|workspace| projects.get(&workspace.worktree))
                .cloned()
                .ok_or_else(|| Error::ScopeDenied("Worktree Project changed".into()))?;
            Ok(ManagedWorkRoot {
                owner_coding_operation,
                operation_id: uuid::Uuid::new_v4(),
                caller: caller.clone(),
                scope_revision: scope.legacy_state_revision,
                project_id,
                model: model.clone(),
                thinking_mode,
                section_id: placement.and_then(|(_, section, _)| section.map(str::to_owned)),
                existing: None,
            })
        };
        let validate_input = |packet: &WorkContextPacket| {
            // Recheck under the Ticket transaction lock. The owner may have
            // paused this Project while the dispatch waited to acquire it.
            if let Some((_, _, initiator)) = placement {
                initiator.validate_commit(self)?;
            }
            managed_work::format_run_instruction(
                packet,
                owner_coding_operation.is_some(),
                bamboo_engine::session_messaging::MAX_SUPERVISOR_FOLLOWUP_BYTES,
            )
            .map(|_| ())
        };
        if let Some(route) = preview {
            host.runs.get().ok_or_else(host_unavailable)?;
            let _permit = self
                .update_admission
                .enter()
                .await
                .map_err(|e| Error::ResourceBlocked(e.to_string()))?;
            self.preview_caller(caller).await?;
            service.preview_start(&authority, command, Some((&select_root, &validate_input)))?;
            return Ok(preview_response(command, route));
        }
        let receipt = {
            let _project = match placement {
                Some((project, _, initiator)) => initiator.retain_for_start(self, project)?,
                None => None,
            };
            service.dispatch_managed_work(&authority, command, &select_root, &validate_input)?
        };
        self.enqueue_receipt(&service, command, receipt).await
    }

    pub(super) async fn require_managed_work_enabled(&self) -> Result<()> {
        let config = self.config.read().await;
        if !config.features.ticket_mutation || !config.features.ticket_dispatch {
            return Err(Error::AuthorityUnavailable(
                "Work dispatch is disabled".into(),
            ));
        }
        Ok(())
    }

    pub(super) async fn ensure_managed_work(
        &self,
        service: &TicketService,
        key: &str,
        spec: &DispatchSpec,
    ) -> Result<ticket_runtime::DispatchObservation> {
        use ticket_runtime::DispatchObservation;
        let observation =
            ticket_runtime::query_dispatch(self.storage.as_ref(), service, key, spec).await?;
        if !matches!(
            observation,
            DispatchObservation::Missing | DispatchObservation::Pending { .. }
        ) {
            return Ok(observation);
        }
        self.require_managed_work_enabled().await?;
        let host = self.managed_work_host.get().ok_or_else(host_unavailable)?;
        let dispatch = ticket_runtime::dispatch_binding(service, key, spec)?;
        ticket_runtime::require_dispatch_permission(service, &dispatch)?;
        let snapshot = service.published()?.1;
        self.validate_dispatch_project_context(&snapshot, spec)?;
        let target = spec.managed_root.as_ref().expect("managed dispatch");
        if snapshot
            .project
            .links
            .get(&spec.work_id)
            .is_some_and(|project_id| project_id != &target.project_id)
        {
            return Err(Error::ScopeDenied(
                "managed Root Project differs from the Work Project".into(),
            ));
        }
        let workspace = spec
            .workspace
            .as_ref()
            .ok_or_else(|| Error::ScopeDenied("Worktree missing".into()))?;
        bamboo_engine::ticket_worker_plan::files::verify_workspace(workspace.clone()).await?;
        if let Some(existing) = &target.existing {
            return self
                .deliver_existing_work(host, service, spec, &dispatch, target, existing)
                .await;
        }
        let request = SupervisedRootCreateRequest {
            operation_id: target.operation_id,
            expected_state_revision: target.scope_revision,
            project_id: Some(target.project_id.clone()),
            workspace_path: Some(workspace.worktree.clone()),
            message: managed_work::first_instruction(
                service,
                spec,
                bamboo_engine::session_messaging::MAX_SUPERVISOR_FOLLOWUP_BYTES,
            )?,
            title: Some(spec.contract.title.trim().chars().take(256).collect()),
            notify_on_material_event: false,
            thinking_mode: None,
        };
        let result = host
            .creator
            .create_managed_work(service, spec, &dispatch, request)
            .await
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        let response: Value = serde_json::from_str(&result.result)?;
        if response["admitted"] != true {
            return Ok(DispatchObservation::OutcomeUnknown {
                receipt: None,
                reason: response["code"]
                    .as_str()
                    .unwrap_or("work_creation_unconfirmed")
                    .into(),
            });
        }
        let observed =
            ticket_runtime::query_dispatch(self.storage.as_ref(), service, key, spec).await?;
        let DispatchObservation::Pending { session_id, .. } = observed else {
            return Ok(observed);
        };
        let receipt_id = target
            .input_id(&session_id)
            .filter(|id| response["receipt_id"].as_str() == Some(id.as_str()))
            .ok_or_else(|| Error::ScopeDenied("managed Root input identity changed".into()))?;
        let generation = response["generation"]
            .as_u64()
            .filter(|generation| *generation != 0)
            .ok_or_else(|| Error::ScopeDenied("managed Root input generation missing".into()))?;
        let operation_id = bamboo_domain::SessionMessageId::parse(target.operation_id.to_string())
            .map_err(|error| Error::ScopeDenied(error.to_string()))?;
        Ok(DispatchObservation::Pending {
            session_id,
            first_input: Some(bamboo_domain::ObserverSupervisedRootInput {
                receipt_id,
                generation,
                operation_id,
            }),
        })
    }
}

impl ManagedWorkHost {
    pub(super) async fn cancel(&self, service: &TicketService, key: &str) -> Result<()> {
        let (_, snapshot) = service.published()?;
        let intent = &snapshot.intents[key];
        let assignment = &snapshot.assignments[&intent.assignment_id];
        if assignment.process_stopped
            || !matches!(
                assignment.state,
                AssignmentState::Cancelling | AssignmentState::OutcomeUnknown
            )
        {
            return Ok(());
        }
        let (_, supervisor) = ticket_runtime::verified_scope_binding_for_service(
            self.creator.store.as_ref(),
            service,
            &snapshot.binding.supervisor_session_id,
        )
        .await?;
        let target = intent
            .immutable_spec
            .managed_root
            .as_ref()
            .expect("managed cancellation");
        let Some(receipt) = &assignment.runtime else {
            if let Some(existing) = &target.existing {
                let spec = &intent.immutable_spec;
                let id = &existing.session.session_id;
                let dispatch = ticket_runtime::dispatch_binding(service, key, spec)?;
                let root = {
                    let _guard = self.persistence.acquire_lock(id).await;
                    self.creator.store.load_runtime_control_plane(id).await?
                };
                // An unrelated Root or a Root without this marker was never
                // launched by this Work. Cancellation must leave it alone.
                if let Some(root) = root.as_ref() {
                    if ticket_runtime::read_dispatch(root)?.as_ref() == Some(&dispatch) {
                        if !managed_work::matches_root(target, spec, root) {
                            return Err(Error::ScopeDenied("Original Work Session changed".into()));
                        }
                        self.stop_unadmitted_root(
                            &supervisor,
                            id,
                            Some(root),
                            existing.prior_activation_id.as_deref(),
                        )
                        .await?;
                    }
                }
                return managed_work::confirm_unadmitted_stop(service, key, spec);
            }
            // The creation claim prevents a late first input. The cancelled
            // Ticket cannot admit a new Work run while the Host proves closure.
            let (digest, id) =
                bamboo_domain::host_session_create_identity(&target.caller, target.operation_id)
                    .map_err(|error| Error::ScopeDenied(error.into()))?;
            let _creation = self.creator.operations.lock(&digest).await?;
            let operation = self.creator.operations.load_for_status(&digest).await?;
            let spec = &intent.immutable_spec;
            let dispatch = ticket_runtime::dispatch_binding(service, key, spec)?;
            let matches = |root: &Session| {
                operation.as_ref().is_some_and(|record| {
                    record.session_id == id && record.created_at == root.created_at
                }) && managed_work::matches_root(target, spec, root)
                    && ticket_runtime::read_dispatch(root).ok().flatten().as_ref()
                        == Some(&dispatch)
            };
            let root = self.creator.store.load_runtime_control_plane(&id).await?;
            match &root {
                Some(root) if matches(root) => {}
                None if operation.as_ref().is_none_or(|record| {
                    record.session_id == id && record.supervised_delivery.is_none()
                }) => {}
                _ => {
                    return Err(Error::ScopeDenied(
                        "reserved Work Root lifetime changed".into(),
                    ))
                }
            }
            self.stop_unadmitted_root(&supervisor, &id, root.as_ref(), None)
                .await?;
            let current = self.creator.store.load_runtime_control_plane(&id).await?;
            if current.as_ref().map(|root| root.created_at)
                != root.as_ref().map(|root| root.created_at)
                || current.as_ref().is_some_and(|root| !matches(root))
            {
                return Err(Error::ScopeDenied(
                    "reserved Work Root lifetime changed".into(),
                ));
            }
            return managed_work::confirm_unadmitted_stop(service, key, spec);
        };
        let admission = intent.managed_admission.as_ref().ok_or_else(|| {
            Error::ScopeDenied("managed Work cancellation has no exact admission".into())
        })?;
        let expected = ticket_runtime::dispatch_binding(service, key, &intent.immutable_spec)?;
        let root = self
            .creator
            .store
            .load_runtime_control_plane(&receipt.session_id)
            .await?
            .filter(|root| {
                root.created_at == admission.target_created_at
                    && managed_work::matches_root(target, &intent.immutable_spec, root)
                    && ticket_runtime::read_dispatch(root).ok().flatten().as_ref()
                        == Some(&expected)
            })
            .ok_or_else(|| {
                Error::ScopeDenied("managed Work cancellation lifetime changed".into())
            })?;
        let root = SupervisorCurrentUserTarget::capture(&root)
            .map_err(|error| Error::ScopeDenied(error.into()))?;
        // The committed Work cancellation is the Host's authority. The
        // canonical Root control still fences the exact target birth and run.
        let result = self
            .runs
            .get()
            .ok_or_else(host_unavailable)?
            .cancel_run(
                &SessionCallerReference::from(&supervisor),
                &root,
                &receipt.run_id,
                bamboo_domain::AdmissionGate::default(),
            )
            .await
            .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        if !result.success {
            return Err(Error::AuthorityUnavailable(
                "managed Work exact cancellation unconfirmed".into(),
            ));
        }
        Ok(())
    }

    async fn stop_unadmitted_root(
        &self,
        supervisor: &Session,
        id: &str,
        root: Option<&Session>,
        prior_activation_id: Option<&str>,
    ) -> Result<()> {
        let runs = self.runs.get().ok_or_else(host_unavailable)?;
        let runner = runs.runners.read().await.get(id).cloned();
        if let Some(runner) = runner {
            let root =
                root.ok_or_else(|| Error::ScopeDenied("unadmitted Root disappeared".into()))?;
            let target = SupervisorCurrentUserTarget::capture(root)
                .map_err(|error| Error::ScopeDenied(error.into()))?;
            // A pending or already-finalizing owner can refuse the signal.
            // The retained runner must prove prelaunch abandonment or join.
            let _ = runs
                .cancel_run(
                    &SessionCallerReference::from(supervisor),
                    &target,
                    &runner.run_id,
                    bamboo_domain::AdmissionGate::default(),
                )
                .await;
            runner.wait_for_managed_work_root_stop(root).await?;
            return Ok(());
        }
        match self.creator.store.inspect_actor(id).await {
            Ok(actor)
                if actor.activation.as_ref().is_none_or(|activation| {
                    prior_activation_id == Some(activation.activation_id.as_str())
                        && !activation.status.is_live()
                }) => {}
            Err(ActorDirectoryError::NotFound(_)) if root.is_none() => {}
            _ => {
                return Err(Error::AuthorityUnavailable(
                    "unadmitted Work Actor has no confirmed stop".into(),
                ));
            }
        }
        if runs.router.has_activation_owner_or_reservation(id).await
            || runs.runners.read().await.contains_key(id)
        {
            return Err(Error::AuthorityUnavailable(
                "unadmitted Work Root activation is still pending".into(),
            ));
        }
        Ok(())
    }

    fn fast_model(&self, config: &Config) -> Result<ProviderModelRef> {
        let configured = config
            .defaults
            .as_ref()
            .map(|defaults| defaults.fast.as_ref().unwrap_or(&defaults.chat));
        let provider = resolve_provider_routing_key(
            config,
            configured.map_or(config.provider.as_str(), |model| &model.provider),
            &self.providers,
        )
        .map_err(|error| Error::AuthorityUnavailable(error.to_string()))?;
        let model = configured
            .map(|model| model.model.clone())
            .or_else(|| get_fast_model_for_provider(config, &provider))
            .filter(|model| !model.trim().is_empty())
            .ok_or_else(|| {
                Error::AuthorityUnavailable("configured Fast route unavailable".into())
            })?;
        Ok(ProviderModelRef {
            model,
            reasoning_effort: config
                .features
                .work_execution
                .reasoning_effort
                .or_else(|| configured.and_then(|model| model.reasoning_effort))
                .or_else(|| get_reasoning_effort_for_provider(config, &provider)),
            provider,
        })
    }
}

fn host_unavailable() -> Error {
    Error::AuthorityUnavailable("managed Work Root Host unavailable".into())
}

fn preview_response(command: &Command, route: routing::Route) -> Value {
    json!({"status":"preflight_only","route":route,"expected_seq":command.expected_seq,
        "expected_epoch":command.expected_epoch, "dispatched":false, "reserved":false})
}
