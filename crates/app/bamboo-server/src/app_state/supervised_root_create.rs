//! Scoped Roots share one creation receipt, workspace/Project, candidate and
//! publication flow. Supervisor management and finite Host creation retain
//! distinct final authority and Inbox ports; neither is a second create chain.

use std::{io, path::PathBuf, sync::Arc};

use async_trait::async_trait;
use bamboo_agent_core::tools::{ToolError, ToolResult};
use bamboo_agent_core::workspace_state::{
    preview_default_session_workspace_dir, preview_pin_workspace_path,
};
use bamboo_domain::{
    RootThinkingMode, Session, SessionActivationDisposition, Storage, SupervisorReference,
};
use bamboo_engine::project_context::{WorkspaceSource, WORKSPACE_SOURCE_METADATA_KEY};
use bamboo_engine::ticket_runtime::{self, TicketDispatchBinding};
use bamboo_engine::{SessionMessenger, SessionMessengerError, SessionRepository};
use bamboo_server_tools::session_control::root_creation::{
    SupervisedRootCreatePort, SupervisedRootCreateRequest,
};
use serde_json::{json, Value};
use tokio::sync::RwLock;

#[path = "supervised_root_create_authority.rs"]
mod authority;
use authority::CreationAuthority;
#[cfg(test)]
pub(super) use authority::HostRootFirstInputPort;
pub(super) use authority::ProjectManagerRootProof;

use super::session_create_operations::{
    key_digest, payload_fingerprint, SessionCreateOperationRecord, SessionCreateOperationStore,
    StoredOperationStatus, SupervisedRootDelivery,
};

#[derive(Clone)]
pub(super) struct SupervisedRootCreator {
    pub store: Arc<bamboo_storage::SessionStoreV2>,
    pub operations: Arc<SessionCreateOperationStore>,
    pub projects: Arc<bamboo_projects::ProjectStore>,
    pub workspace: bamboo_agent_core::workspace_state::WorkspaceResolver,
    pub project_context: Arc<bamboo_engine::project_context::ProjectContextResolver>,
    pub config: Arc<RwLock<bamboo_llm::Config>>,
    pub repo: SessionRepository,
    pub messenger: Arc<SessionMessenger>,
    pub account: Arc<bamboo_engine::events::AccountEventSink>,
}

struct ManagedRootCreation {
    service: bamboo_tickets::TicketService,
    spec: bamboo_tickets::DispatchSpec,
    dispatch: TicketDispatchBinding,
}

fn managed_work_fingerprint(
    fingerprint: &str,
    dispatch: &TicketDispatchBinding,
) -> Result<String, ToolError> {
    payload_fingerprint(&(fingerprint, dispatch)).map_err(ToolError::invalid_arguments)
}

fn restore_historical_managed_work_input(
    authority: &CreationAuthority,
    request: &mut SupervisedRootCreateRequest,
    contract: &bamboo_tickets::Contract,
    dispatch: &TicketDispatchBinding,
    stored_fingerprint: &str,
) -> Result<bool, ToolError> {
    let Some(message) = bamboo_orchestration::managed_work::legacy_task_only_instruction_for_replay(
        &request.message,
        contract,
    ) else {
        return Ok(false);
    };
    let historical = SupervisedRootCreateRequest {
        message,
        ..request.clone()
    };
    let (_, _, historical_fingerprint) = authority.operation_identity(&historical)?;
    if managed_work_fingerprint(&historical_fingerprint, dispatch)? != stored_fingerprint {
        return Ok(false);
    }
    // The first input might already have been staged with the historical bytes.
    *request = historical;
    Ok(true)
}

fn blocked(
    operation_id: uuid::Uuid,
    target: Option<&str>,
    stage: &str,
    code: &str,
    message: impl ToString,
) -> ToolResult {
    ToolResult::text(false, json!({
        "action":"create", "operation_id":operation_id,
        "target_session_id":target, "stage":stage, "code":code,
        "message":message.to_string(), "admitted":null,
        "retry":"Inspect this exact operation/target; retry the complete unchanged request after resolving the blocker. Do not allocate a second worker to recover an uncertain creation."
    }).to_string())
}

fn workspace_code(error: &crate::project_context::SessionWorkspaceValidationError) -> &'static str {
    use crate::project_context::SessionWorkspaceValidationError;
    match error {
        SessionWorkspaceValidationError::Invalid { .. } => "workspace_invalid",
        SessionWorkspaceValidationError::Conflict { .. }
        | SessionWorkspaceValidationError::Store(
            bamboo_projects::ProjectStoreError::AmbiguousWorkspace(_),
        ) => "project_workspace_conflict",
        SessionWorkspaceValidationError::Unbound { .. } => "project_workspace_unbound",
        SessionWorkspaceValidationError::ProjectArchived { .. } => "project_archived",
        SessionWorkspaceValidationError::ProjectUnavailable { .. } => "project_unavailable",
        SessionWorkspaceValidationError::Store(_) => "project_store_unavailable",
    }
}

fn io_code(error: &std::io::Error) -> &'static str {
    if error.to_string() == "host_session_create_pending_root_absent_requires_recovery" {
        return "creation_recovery_required";
    }
    match error.kind() {
        std::io::ErrorKind::PermissionDenied => "scope_denied",
        std::io::ErrorKind::WouldBlock => "scope_revision_conflict",
        std::io::ErrorKind::InvalidInput | std::io::ErrorKind::InvalidData => "authority_invalid",
        _ => "storage_unavailable",
    }
}

#[async_trait]
impl SupervisedRootCreatePort for SupervisedRootCreator {
    async fn scope_observed(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
    ) -> Result<ToolResult, ToolError> {
        self.caller_port().scope(caller).await
    }

    async fn create_observed(
        &self,
        caller: &bamboo_domain::SessionCallerReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError> {
        self.caller_port().create(caller, request).await
    }

    async fn scope(&self, supervisor: &SupervisorReference) -> Result<ToolResult, ToolError> {
        self.creation_scope(supervisor, false).await
    }

    async fn create(
        &self,
        supervisor: &SupervisorReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError> {
        request.validate()?;
        // A response timeout or cancelled originating tool future must not drop
        // the operation claim between the three existing durable boundaries.
        let service = self.clone();
        let supervisor = supervisor.clone();
        tokio::spawn(async move { service.create_inner(&supervisor, request).await })
            .await
            .map_err(|error| {
                ToolError::Execution(format!("supervised Root creation task failed: {error}"))
            })?
    }
}

impl SupervisedRootCreator {
    pub(super) async fn creation_scope(
        &self,
        supervisor: &SupervisorReference,
        observed: bool,
    ) -> Result<ToolResult, ToolError> {
        let scope = self
            .store
            .inspect_supervisor_current_user_scope(supervisor)
            .await
            .map_err(|error| ToolError::Execution(format!("{}: {error}", io_code(&error))))?;
        let legacy = self
            .store
            .inspect_supervisor_scope(supervisor)
            .await
            .map_err(ToolError::execution)?;
        let projects: Vec<_> = self.projects.list()
            .map_err(|error| ToolError::Execution(format!("Project catalog unavailable: {error}")))?
            .into_iter().map(|project| json!({
                "id":project.id,"name":project.name,"status":project.status,
                "project_path":project.project_path,"workspace_bindings":project.workspace_bindings,
            })).collect();
        if self
            .store
            .inspect_supervisor_current_user_scope(supervisor)
            .await
            .map_err(ToolError::execution)?
            != scope
        {
            return Err(ToolError::execution(
                "Supervisor scope changed during observation",
            ));
        }
        Ok(ToolResult::text(true, json!({
            "action":"scope", "supervisor":scope.supervisor,
            "authority":"current_user", "state_revision":scope.legacy_state_revision,
            "orchestration_revision":scope.orchestration_revision,
            "allowed_projects":legacy.allowed_projects, "legacy_scope_is_authorization":false,
            "projects":projects, "requires_project_authorization":false,
            "create_route_exposed":true, "project_scope_configured":true, "create_unassigned":observed,
            "create_material_notifications":self.messenger.inbox().supports_root_creation_material_notifications(),
            "code":"current_user_scope_ready", "owner_action":null,
            "work_scope":{
                "availability":"not_observed", "status_path":"/api/v1/tickets/scope",
                "note":"Formal Work retains its own feature, binding and health checks. Initialize only with the current canonical can_initialize payload; this observation never initializes Work or changes worker permissions."
            },
            "note":"The canonical Supervisor manages Projects and Sessions in this application's current user domain in Standard and Ultra. For Project work, select the intended Project from projects and pass its id as project_id together with its registered project_path or an explicitly requested bound workspace as workspace_path. The Host validates both and persists the Project assignment used by the new Session's Project memory. For a standalone assignment, omit both fields on an observed creation call and the Host selects the Session's own workspace. An observed dispatch starts the Session in the Supervisor's current permission mode. After creation each worker owns its tool and approval permissions. Legacy lists are compatibility metadata, never an OS/file grant."
        }).to_string()))
    }

    pub(super) async fn create_managed_work(
        &self,
        service: &bamboo_tickets::TicketService,
        spec: &bamboo_tickets::DispatchSpec,
        dispatch: &TicketDispatchBinding,
        mut request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError> {
        let target = spec
            .managed_root
            .as_ref()
            .ok_or_else(|| ToolError::execution("managed Work target missing"))?;
        request.thinking_mode = target.thinking_mode;
        request.validate()?;
        if request.project_id.is_none() {
            return Err(ToolError::invalid_arguments(
                "managed Work Root creation requires a Project and workspace",
            ));
        }
        let authority = CreationAuthority::Supervisor {
            reference: target
                .supervisor()
                .ok_or_else(|| ToolError::execution("managed Work Supervisor missing"))?,
            original_caller: Some(target.caller.clone()),
        };
        let creator = self.clone();
        let managed = ManagedRootCreation {
            service: service.clone(),
            spec: spec.clone(),
            dispatch: dispatch.clone(),
        };
        tokio::spawn(async move {
            creator
                .create_authorized_inner(&authority, request, Some(&managed))
                .await
        })
        .await
        .map_err(|error| {
            ToolError::Execution(format!("managed Work Root creation task failed: {error}"))
        })?
    }

    async fn create_inner(
        &self,
        supervisor: &SupervisorReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError> {
        let authority = CreationAuthority::legacy_supervisor(supervisor.clone());
        self.create_authorized_inner(&authority, request, None)
            .await
    }

    async fn create_authorized_inner(
        &self,
        authority: &CreationAuthority,
        mut request: SupervisedRootCreateRequest,
        managed: Option<&ManagedRootCreation>,
    ) -> Result<ToolResult, ToolError> {
        if request.thinking_mode == Some(RootThinkingMode::Ultra)
            && !matches!(
                authority,
                CreationAuthority::Supervisor {
                    original_caller: Some(_),
                    ..
                }
            )
        {
            return Err(ToolError::invalid_arguments("Ultra creation requires an observed Supervisor creating an independent execution Session"));
        }
        let operation_id = request.operation_id;
        let (digest, reserved_id, mut fingerprint) = authority.operation_identity(&request)?;
        if let Some(managed) = managed {
            fingerprint = managed_work_fingerprint(&fingerprint, &managed.dispatch)?;
        }
        let state_revision = match authority.validate_request(self, &request).await {
            Ok(revision) => revision,
            Err(error) => {
                return Ok(blocked(
                    operation_id,
                    None,
                    "authorization",
                    error.code,
                    error.message,
                ))
            }
        };
        let _claim = self.operations.lock(&digest).await.map_err(|error| {
            ToolError::Execution(format!("creation claim unavailable: {error}"))
        })?;
        if let Some(managed) = managed {
            ticket_runtime::require_dispatch_permission(&managed.service, &managed.dispatch)
                .map_err(ToolError::execution)?;
        }
        let mut existing = if authority.retains_operation() {
            // An observed caller's exact operation truth is never expired by a
            // retry. Its reserved birth survives restart and grant rotation.
            self.operations.load_for_status(&digest).await
        } else {
            self.operations.load_claimed(&digest).await
        }
        .map_err(|error| ToolError::Execution(format!("creation receipt unavailable: {error}")))?;
        if let Some(existing) = &existing {
            if existing.session_id != reserved_id {
                return Ok(blocked(
                    operation_id,
                    None,
                    "reservation",
                    "operation_identity_conflict",
                    "Creation receipt does not match its reserved operation UUID",
                ));
            }
            if existing.payload_fingerprint != fingerprint {
                let historical = match managed {
                    Some(managed) => restore_historical_managed_work_input(
                        authority,
                        &mut request,
                        &managed.spec.contract,
                        &managed.dispatch,
                        &existing.payload_fingerprint,
                    )?,
                    None => false,
                };
                if !historical {
                    return Ok(blocked(
                        operation_id,
                        Some(&existing.session_id),
                        "reservation",
                        "idempotency_conflict",
                        "The operation UUID is already bound to a different request",
                    ));
                }
            }
        }
        if request.notify_on_material_event
            && !self
                .messenger
                .inbox()
                .supports_root_creation_material_notifications()
            && existing
                .as_ref()
                .is_none_or(|operation| operation.status != StoredOperationStatus::Succeeded)
        {
            return Ok(blocked(
                operation_id,
                existing
                    .as_ref()
                    .map(|operation| operation.session_id.as_str()),
                "authorization",
                "notification_scope_unavailable",
                "First-input material notifications are unavailable on this Host",
            ));
        }
        if authority.retains_operation() {
            if let Some(operation) = existing
                .as_mut()
                .filter(|record| record.expires_at.is_some())
            {
                // The original executing caller and operation payload were
                // validated above. Pin that receipt before any terminal return.
                operation.expires_at = None;
                self.operations.save(operation).await.map_err(|error| {
                    ToolError::Execution(format!(
                        "Host creation receipt retention unavailable: {error}"
                    ))
                })?;
            }
        }
        if let Some(operation) = existing
            .as_ref()
            .filter(|operation| operation.status == StoredOperationStatus::Failed)
        {
            return Ok(blocked(operation_id, Some(&operation.session_id), "receipt", "creation_failed",
                "This creation has a terminal failure receipt; inspect it before starting a distinct operation"));
        }
        let replayed = existing.is_some();
        if !replayed && state_revision != request.expected_state_revision {
            return Ok(blocked(
                operation_id,
                None,
                "authorization",
                "scope_revision_conflict",
                "Creation scope changed; reload scope before a new creation operation",
            ));
        }
        let mut operation = existing.unwrap_or_else(|| {
            let mut operation =
                SessionCreateOperationRecord::pending(digest, fingerprint, reserved_id);
            if matches!(
                authority,
                CreationAuthority::Supervisor {
                    original_caller: None,
                    ..
                }
            ) && managed.is_none()
            {
                operation.supervisor_execution_permission_mode = Some(
                    bamboo_orchestration::managed_session::DEFAULT_SUPERVISOR_EXECUTION_PERMISSION_MODE,
                );
            }
            operation
        });
        let id = operation.session_id.clone();
        if !replayed {
            if let Some(selector) = &request.ready_from {
                let CreationAuthority::Supervisor {
                    original_caller: Some(caller),
                    ..
                } = authority
                else {
                    return Err(ToolError::InvalidArguments(
                        "ready_from requires an observed Supervisor".into(),
                    ));
                };
                if managed.is_some() {
                    return Err(ToolError::InvalidArguments(
                        "ready_from cannot replace managed Work".into(),
                    ));
                }
                let source = self
                    .store
                    .load_task_control_plane(&caller.session_id)
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Task source read failed: {error}"))
                    })?
                    .filter(|session| caller.matches_session(session))
                    .ok_or_else(|| ToolError::Execution("Task source caller changed".into()))?;
                operation.goal_tasks =
                    Some(Box::new(selector.snapshot(&source).map_err(|error| {
                        ToolError::InvalidArguments(error.into())
                    })?));
            }
        }
        if operation.goal_tasks.as_ref().map(|graph| &graph.source) != request.ready_from.as_ref()
            || operation
                .goal_tasks
                .as_ref()
                .is_some_and(|graph| graph.validate().is_err())
        {
            return Ok(blocked(
                operation_id,
                Some(&id),
                "receipt",
                "invalid_task_snapshot",
                "The reserved Task snapshot is missing or invalid",
            ));
        }
        let workspace = if let Some(path) = request.workspace_path.as_deref() {
            match crate::project_context::validate_explicit_session_workspace_with_resolver(
                &self.projects,
                request.project_id.as_ref(),
                path,
                &self.workspace,
            ) {
                Ok(workspace) => workspace,
                Err(error) => {
                    return Ok(blocked(
                        operation_id,
                        replayed.then_some(id.as_str()),
                        "workspace",
                        workspace_code(&error),
                        error,
                    ))
                }
            }
        } else {
            match self.standalone_workspace(&id) {
                Ok(workspace) => workspace,
                Err(error) => {
                    return Ok(blocked(
                        operation_id,
                        replayed.then_some(id.as_str()),
                        "workspace",
                        "workspace_invalid",
                        error,
                    ));
                }
            }
        };
        if let Err(error) = authority.validate_workspace(&request, &workspace) {
            return Ok(blocked(
                operation_id,
                replayed.then_some(id.as_str()),
                "workspace",
                error.code,
                error.message,
            ));
        }
        let model =
            managed.and_then(|managed| managed.spec.managed_root.as_ref().map(|root| &root.model));
        let mut candidate = self
            .build_candidate(&operation, &request, &workspace, authority, model)
            .await?;
        if let Some(managed) = managed {
            candidate.metadata.insert(
                ticket_runtime::TICKET_DISPATCH_KEY.into(),
                serde_json::to_string(&managed.dispatch).map_err(ToolError::execution)?,
            );
        } else {
            if let Err(error) = self
                .project_context
                .refresh_session_prompt_read_only(&mut candidate)
                .await
            {
                return Ok(blocked(
                    operation_id,
                    replayed.then_some(id.as_str()),
                    "workspace",
                    "project_context_unavailable",
                    error,
                ));
            }
            if request.project_id.is_none()
                && candidate.workspace_path_meta().as_deref()
                    != Some(bamboo_config::paths::path_to_display_string(&workspace).as_str())
            {
                return Ok(blocked(
                    operation_id,
                    replayed.then_some(id.as_str()),
                    "workspace",
                    "workspace_invalid",
                    "Standalone Session workspace changed during resolution",
                ));
            }
        }
        if !replayed && !matches!(authority, CreationAuthority::ProjectManager { .. }) {
            // Reserve the same UUID and immutable birth before any Root/link
            // side effect, reusing the normal creation operation store/claim.
            let save = match authority {
                CreationAuthority::Supervisor {
                    original_caller: Some(caller),
                    ..
                } if managed.is_none() => {
                    let reserved = &mut operation;
                    let worker = &mut candidate;
                    self.store
                        .with_supervisor_dispatch_permission_mode(caller, |mode| async move {
                            reserved.supervisor_execution_permission_mode = Some(mode);
                            self.operations.save(reserved).await?;
                            worker
                                .agent_runtime_state
                                .get_or_insert_with(Default::default)
                                .set_permission_mode(mode);
                            Ok(())
                        })
                        .await
                }
                _ => self.operations.save(&operation).await,
            };
            save.map_err(|error| {
                ToolError::Execution(format!("creation reservation unavailable: {error}"))
            })?;
        }
        let relation = match authority
            .create_root(self, &request, &candidate, replayed, &operation)
            .await
        {
            Ok(relation) => relation,
            Err(error) => {
                return Ok(blocked(
                    operation_id,
                    Some(&id),
                    if authority.is_host() {
                        "creation"
                    } else {
                        "creation_or_link"
                    },
                    io_code(&error),
                    error,
                ))
            }
        };
        if let Some(managed) = managed {
            let spec = &managed.spec;
            let canonical = self
                .store
                .load_runtime_control_plane(&id)
                .await
                .map_err(ToolError::execution)?;
            let matches = canonical.as_ref().is_some_and(|session| {
                session.created_at == operation.created_at
                    && spec.managed_root.as_ref().is_some_and(|target| {
                        bamboo_orchestration::managed_work::matches_root(target, spec, session)
                    })
                    && ticket_runtime::read_dispatch(session)
                        .ok()
                        .flatten()
                        .as_ref()
                        == Some(&managed.dispatch)
            });
            if !matches {
                return Ok(blocked(
                    operation_id,
                    Some(&id),
                    "creation",
                    "work_root_conflict",
                    "The canonical Root differs from its reserved Work lifetime",
                ));
            }
        }
        if operation.status == StoredOperationStatus::Succeeded {
            let Some(delivery) = operation.supervised_delivery.as_ref() else {
                return Ok(blocked(
                    operation_id,
                    Some(&id),
                    "receipt",
                    "authority_invalid",
                    "Completed creation has no first-input receipt",
                ));
            };
            return Ok(completed(
                &request,
                &candidate,
                relation.state_revision,
                relation.link_revision,
                relation.linked,
                delivery,
                true,
            ));
        }
        if let Some(section_id) = managed
            .and_then(|creation| creation.spec.managed_root.as_ref())
            .and_then(|target| target.section_id.as_deref())
        {
            let project_id = request.project_id.as_ref().expect("managed Work Project");
            match crate::handlers::agent::projects::assign_managed_section(
                &self.projects,
                project_id,
                &candidate,
                section_id,
            ) {
                Ok(Some(revision)) => {
                    self.account.record(
                        None,
                        &bamboo_agent_core::AgentEvent::ProjectUpdated {
                            project_id: project_id.to_string(),
                            revision,
                        },
                    );
                }
                Ok(None) => {}
                Err(error) => {
                    return Ok(blocked(
                        operation_id,
                        Some(&id),
                        "section",
                        "project_section_pending",
                        error,
                    ))
                }
            }
        }
        // Repair only rebuildable projections, then merge through the existing
        // no-regression repository. Never replace an active cache snapshot.
        if let Err(error) = self.publish_created(&id).await {
            return Ok(blocked(
                operation_id,
                Some(&id),
                "creation_projection",
                "projection_pending",
                error,
            ));
        }
        // A preflight never replaces the concrete port's final held-lock
        // authority. Keep the original caller/token through that handoff.
        if let Err(error) = authority.validate_request(self, &request).await {
            return Ok(blocked(
                operation_id,
                Some(&id),
                "first_input",
                error.code,
                error.message,
            ));
        }
        if let Some(managed) = managed {
            ticket_runtime::require_dispatch_permission(&managed.service, &managed.dispatch)
                .map_err(ToolError::execution)?;
        }
        let result = authority
            .first_input(self, &request, &candidate, operation.goal_tasks.as_deref())
            .await;
        let (receipt, activation) = match result {
            Ok(receipt) => (
                receipt.delivery,
                match receipt.activation {
                    Some(SessionActivationDisposition::ActiveNotified) => "active_notified",
                    Some(SessionActivationDisposition::ActivationReserved) => "activation_reserved",
                    Some(SessionActivationDisposition::ActivationCoalesced) => {
                        "activation_coalesced"
                    }
                    None => "delivery_not_pending",
                },
            ),
            Err(SessionMessengerError::Activation { receipt, .. }) => {
                (receipt, "activation_pending")
            }
            Err(SessionMessengerError::ActivationEligibility { receipt, .. }) => {
                (receipt, "activation_retry_required")
            }
            Err(error) => {
                return Ok(blocked(
                    operation_id,
                    Some(&id),
                    "first_input",
                    "first_input_pending",
                    error,
                ))
            }
        };
        let delivery = SupervisedRootDelivery {
            receipt_id: receipt.id.to_string(),
            generation: receipt.generation,
            activation: activation.into(),
        };
        operation.supervised_delivery = Some(delivery.clone());
        if !matches!(
            activation,
            "activation_pending" | "activation_retry_required"
        ) {
            operation.mark_succeeded();
            if authority.retains_operation() {
                // Observed operation identity is permanent even when a grant
                // or conversation rotates. Missing receipts are not new ops.
                operation.expires_at = None;
            }
        }
        let mut response = completed(
            &request,
            &candidate,
            relation.state_revision,
            relation.link_revision,
            relation.linked,
            &delivery,
            replayed,
        );
        if self.operations.save(&operation).await.is_err() {
            // Admission is known durable even if this outer projection failed.
            let mut value: Value =
                serde_json::from_str(&response.result).expect("local creation receipt JSON");
            value["code"] = json!("receipt_pending");
            value["note"] = json!("First input is durable. Retry the complete unchanged request to reconcile this creation receipt; do not create another worker.");
            response.result = value.to_string();
        }
        Ok(response)
    }

    async fn build_candidate(
        &self,
        operation: &SessionCreateOperationRecord,
        request: &SupervisedRootCreateRequest,
        workspace: &std::path::Path,
        authority: &CreationAuthority,
        model: Option<&bamboo_domain::ProviderModelRef>,
    ) -> Result<Session, ToolError> {
        use bamboo_engine::session_app::session_create::{
            build_new_session, CreateSessionConfig, CreateSessionInput,
        };
        let config = self.config.read().await;
        let model = model.or_else(|| match authority {
            CreationAuthority::Supervisor { .. } | CreationAuthority::ProjectManager { .. } => {
                config.defaults.as_ref().map(|defaults| &defaults.chat)
            }
            CreationAuthority::Host { .. } => None,
        });
        let mut candidate = build_new_session(
            &CreateSessionInput {
                project_id: request.project_id.clone(),
                title: request.title.clone(),
                model_ref: model.cloned(),
                workspace_path: Some(bamboo_config::paths::path_to_display_string(workspace)),
                permission_mode: Some(
                    operation
                        .supervisor_execution_permission_mode
                        .unwrap_or_default(),
                ),
                ..CreateSessionInput::new(operation.session_id.clone())
            },
            &CreateSessionConfig {
                default_model: config.get_model(),
                default_reasoning_effort: config.get_reasoning_effort(),
                global_default_prompt:
                    bamboo_engine::prompt_defaults::read_global_default_system_prompt_template(),
                builtin_fallback_prompt: super::DEFAULT_BASE_PROMPT,
            },
        );
        if let Some(mode) = request.thinking_mode {
            candidate
                .set_root_orchestration_only(mode.enabled())
                .map_err(ToolError::invalid_arguments)?;
        }
        if request.project_id.is_none() {
            candidate.metadata.insert(
                WORKSPACE_SOURCE_METADATA_KEY.into(),
                WorkspaceSource::Session.as_str().into(),
            );
        }
        // The existing reservation supplies an immutable retry birth as well
        // as the UUID. A recreated or unrelated lifetime can never match it.
        candidate.created_at = operation.created_at;
        candidate.updated_at = operation.created_at;
        // Canonical creation provenance for the session directory: this root
        // was created through the Supervisor creation route. Independent of
        // management links (which this route deliberately does not mint) and
        // durable across restarts. Metadata is an observation label, never a
        // grant.
        let origin = if let CreationAuthority::ProjectManager { caller, .. } = authority {
            use bamboo_orchestration::managed_session::project_worker;
            // Publication can precede delivery. Persist the expected address
            // now so a Manager can check the actual Inbox receipt afterwards.
            let (first, _) = bamboo_domain::host_root_first_input_identity(
                caller,
                request.operation_id,
                &candidate,
            )
            .map_err(|reason| ToolError::InvalidArguments(reason.into()))?;
            candidate
                .metadata
                .insert(project_worker::FIRST_INPUT_KEY.into(), first.to_string());
            project_worker::WORKER_ORIGIN
        } else {
            "supervisor_created"
        };
        candidate
            .metadata
            .insert("session.origin.v1".into(), origin.into());
        Ok(candidate)
    }

    fn standalone_workspace(&self, id: &str) -> io::Result<PathBuf> {
        let config = self
            .workspace
            .workspace_root_config()
            .ok_or_else(|| io::Error::other("Session workspace root is unavailable"))?;
        let root = preview_pin_workspace_path(&config.root, &config.root, true);
        let workspace = preview_default_session_workspace_dir(&root, id);
        match std::fs::symlink_metadata(&workspace) {
            Ok(metadata) if metadata.is_dir() => Ok(workspace),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(workspace),
            Err(error) => Err(error),
            Ok(_) => Err(io::Error::other(
                "Session workspace is not a plain directory",
            )),
        }
    }

    async fn publish_created(&self, id: &str) -> std::io::Result<()> {
        self.store
            .recover_root_session_from_disk(id)
            .await?
            .ok_or_else(|| std::io::Error::other("reserved Root is unavailable"))?;
        let session = self
            .repo
            .load_merged_checked(id)
            .await?
            .ok_or_else(|| std::io::Error::other("reserved Root is unavailable"))?;
        let workspace = session
            .workspace_path_meta()
            .ok_or_else(|| io::Error::other("reserved Root has no workspace"))?;
        let (workspace, source) = if session.project_id_meta().is_none() {
            let expected = self.standalone_workspace(id)?;
            if bamboo_config::paths::path_to_display_string(&expected) != workspace {
                return Err(io::Error::other("reserved Session workspace changed"));
            }
            self.workspace.materialize_resolved_workspace(&expected)?;
            if expected.canonicalize()? != expected {
                return Err(io::Error::other("reserved Session workspace changed"));
            }
            (expected, WorkspaceSource::Session)
        } else {
            (workspace.into(), WorkspaceSource::Explicit)
        };
        self.workspace
            .publish_resolved_workspace(id, workspace, source.as_str());
        let event = bamboo_agent_core::AgentEvent::SessionCreated {
            session_id: id.into(),
            project_id: session.project_id_meta(),
            category: session.category().map(str::to_owned),
            title: session.title.clone(),
            kind: session.kind,
            created_at: session.created_at,
        };
        if !self.account.record_confirmed(Some(id), &event).await {
            return Err(std::io::Error::other(
                "SessionCreated publication is unavailable",
            ));
        }
        Ok(())
    }
}

fn completed(
    request: &SupervisedRootCreateRequest,
    target: &Session,
    state_revision: u64,
    link_revision: Option<u64>,
    linked: Option<bool>,
    delivery: &SupervisedRootDelivery,
    replayed: bool,
) -> ToolResult {
    let mut response = json!({
        "action":"create", "operation_id":request.operation_id, "target_session_id":target.id,
        "project_id":request.project_id, "created_durable":true, "linked":linked,
        "state_revision":state_revision, "link_revision":link_revision,
        "admitted":true, "receipt_id":delivery.receipt_id, "generation":delivery.generation,
        "activation":delivery.activation, "replayed":replayed,
        "code":if matches!(delivery.activation.as_str(), "activation_pending" | "activation_retry_required") {
            delivery.activation.as_str()
        } else {"admitted"},
        "note":if delivery.activation == "delivery_not_pending" {
            "The first input has a durable historical admission and is no longer pending. This admission attempt requested no activation. This does not prove consumption, successful execution or task completion. No target rights or management link are inferred."
        } else if linked == Some(true) {
            "Creation, relationship and first input are durable, not task completion. A replay is historical admission, not a new run or current activation status. Retry exactly this request for uncertain activation. No Work/Ticket, isolated worktree, Supervisor context or additional permission is created. Recovery uses the existing 24-hour terminal receipt window."
        } else {
            "Creation and first input are durable, not task completion. No management link or target grant is created. A replay is historical admission, not a new run or current activation status. Retry only the unchanged request with its original operation UUID. The Host reservation remains retained across grant and conversation changes."
        }
    });
    if linked.is_none() {
        response["management_link_changed"] = json!(false);
    }
    if delivery.activation == "delivery_not_pending" {
        response["activation_requested"] = json!(false);
    }
    if request.notify_on_material_event {
        response["notify_on_material_event"] = json!(true);
        if !replayed
            && matches!(
                delivery.activation.as_str(),
                "active_notified" | "activation_reserved" | "activation_coalesced"
            )
        {
            response["note"] = json!(bamboo_orchestration::managed_session::DISPATCH_CONFIRMATION);
        }
        if let Ok(reference) = bamboo_domain::SupervisorCurrentUserTarget::capture(target) {
            response["current_user_target"] = json!(reference);
        }
    }
    ToolResult::text(
        delivery.activation != "activation_retry_required",
        response.to_string(),
    )
}

#[cfg(test)]
#[path = "supervised_root_create_contract_tests.rs"]
mod tests;
