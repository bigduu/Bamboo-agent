//! Caller selection and Host integration for the one existing Root-create flow.

use super::*;
use bamboo_domain::{host_session_create_identity, HostSessionScopeToken, SessionCallerReference};
use bamboo_engine::SessionPeerDeliveryReceipt;
use bamboo_server_tools::session_control::root_creation::SessionRootCreatePort;

/// A create-purpose Inbox adapter, distinct from target SendPeer or management.
/// The implementation must revalidate the retained token, original caller and
/// reserved Root under the canonical final Inbox guards and preserve receipts
/// on activation failure. Possession of a creation receipt is never permission.
#[async_trait]
pub(in crate::app_state) trait HostRootFirstInputPort: Send + Sync {
    async fn deliver(
        &self,
        token: &HostSessionScopeToken,
        caller: &SessionCallerReference,
        operation_id: uuid::Uuid,
        reserved_root: &Session,
        message: &str,
    ) -> Result<SessionPeerDeliveryReceipt, SessionMessengerError>;
}

struct CanonicalHostRootFirstInput(Arc<SessionMessenger>);

#[async_trait]
impl HostRootFirstInputPort for CanonicalHostRootFirstInput {
    async fn deliver(
        &self,
        token: &HostSessionScopeToken,
        caller: &SessionCallerReference,
        operation_id: uuid::Uuid,
        reserved_root: &Session,
        message: &str,
    ) -> Result<SessionPeerDeliveryReceipt, SessionMessengerError> {
        self.0
            .send_host_root_first_input(token, caller, operation_id, reserved_root, message)
            .await
    }
}

#[derive(Clone)]
pub(super) struct CallerRootCreator {
    creator: SupervisedRootCreator,
    first_input: Option<Arc<dyn HostRootFirstInputPort>>,
}

#[derive(Clone)]
pub(super) enum CreationAuthority {
    Supervisor {
        reference: SupervisorReference,
        original_caller: Option<SessionCallerReference>,
    },
    ProjectManager {
        caller: SessionCallerReference,
        project_id: bamboo_domain::ProjectId,
        project_path: String,
    },
    Host {
        caller: SessionCallerReference,
        token: HostSessionScopeToken,
        first_input: Option<Arc<dyn HostRootFirstInputPort>>,
    },
}

pub(super) struct CreationPublication {
    pub state_revision: u64,
    pub link_revision: Option<u64>,
    pub linked: Option<bool>,
}

pub(super) struct CreationAuthorizationError {
    pub code: &'static str,
    pub message: String,
}

impl CreationAuthorizationError {
    fn io(error: std::io::Error) -> Self {
        Self {
            code: io_code(&error),
            message: error.to_string(),
        }
    }
    fn blocked(code: &'static str, message: impl ToString) -> Self {
        Self {
            code,
            message: message.to_string(),
        }
    }
}

impl SupervisedRootCreator {
    /// All framework assemblies share the same canonical create-purpose Inbox.
    /// Missing backend support fails closed at its final admission boundary.
    pub(in crate::app_state) fn caller_port(&self) -> Arc<dyn SessionRootCreatePort> {
        self.with_host_first_input(Arc::new(CanonicalHostRootFirstInput(
            self.messenger.clone(),
        )))
    }

    #[cfg(test)]
    pub(in crate::app_state) fn unconfigured_caller_port(&self) -> Arc<dyn SessionRootCreatePort> {
        Arc::new(CallerRootCreator {
            creator: self.clone(),
            first_input: None,
        })
    }

    pub(in crate::app_state) fn with_host_first_input(
        &self,
        first_input: Arc<dyn HostRootFirstInputPort>,
    ) -> Arc<dyn SessionRootCreatePort> {
        Arc::new(CallerRootCreator {
            creator: self.clone(),
            first_input: Some(first_input),
        })
    }

    pub(in crate::app_state) async fn create_project_manager_session(
        &self,
        caller: SessionCallerReference,
        project_id: bamboo_domain::ProjectId,
        project_path: String,
        operation_id: uuid::Uuid,
        title: Option<String>,
        message: String,
    ) -> Result<ToolResult, ToolError> {
        let request = SupervisedRootCreateRequest {
            operation_id,
            expected_state_revision: 0,
            project_id: Some(project_id.clone()),
            workspace_path: Some(project_path.clone()),
            title,
            message,
            notify_on_material_event: false,
            thinking_mode: None,
        };
        request.validate()?;
        let authority = CreationAuthority::ProjectManager {
            caller,
            project_id,
            project_path,
        };
        let creator = self.clone();
        tokio::spawn(async move {
            creator
                .create_authorized_inner(&authority, request, None)
                .await
        })
        .await
        .map_err(|error| {
            ToolError::Execution(format!("Project Manager creation task failed: {error}"))
        })?
    }

    pub(in crate::app_state) async fn check_original_caller(
        &self,
        caller: &SessionCallerReference,
    ) -> Result<Session, ToolError> {
        let current = self
            .store
            .load_execution_admission_snapshot(&caller.session_id)
            .await
            .map_err(|error| {
                ToolError::Execution(format!("Root caller admission unavailable: {error}"))
            })?
            .ok_or_else(|| ToolError::Execution("Root caller is unavailable".into()))?;
        current
            .check_execution_compatibility()
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        if !caller.matches_session(&current) {
            return Err(ToolError::Execution(
                "Root caller lifetime, generation or authority changed".into(),
            ));
        }
        Ok(current)
    }
}

impl CallerRootCreator {
    async fn authority(
        &self,
        caller: &SessionCallerReference,
    ) -> Result<CreationAuthority, ToolError> {
        let current = self.creator.check_original_caller(caller).await?;
        if let Some(incarnation_id) = current.supervisor_incarnation_id() {
            let reference = SupervisorReference {
                session_id: current.id,
                incarnation_id,
            };
            self.creator
                .store
                .inspect_supervisor_current_user_scope(&reference)
                .await
                .map_err(|error| ToolError::Execution(error.to_string()))?;
            return Ok(CreationAuthority::Supervisor {
                reference,
                original_caller: Some(caller.clone()),
            });
        }
        // Lookup errors, revocation, stale identity and any installed finite
        // grant are terminal here. None means this caller was never installed.
        match self
            .creator
            .store
            .find_host_session_scope(caller)
            .await
            .map_err(|error| {
                ToolError::Execution(format!("Host Root scope unavailable: {error}"))
            })? {
            Some(token) => Ok(CreationAuthority::Host {
                caller: caller.clone(),
                token,
                first_input: self.first_input.clone(),
            }),
            None => {
                let incarnation_id = current.supervisor_incarnation_id().ok_or_else(|| {
                    ToolError::Execution("session_root_scope_unavailable: this caller has no explicit Host Root creation scope".into())
                })?;
                Ok(CreationAuthority::Supervisor {
                    reference: SupervisorReference {
                        session_id: current.id,
                        incarnation_id,
                    },
                    original_caller: Some(caller.clone()),
                })
            }
        }
    }
}

#[async_trait]
impl SessionRootCreatePort for CallerRootCreator {
    async fn creation_available(&self, caller: &SessionCallerReference) -> bool {
        // The hot path has no finite grant. Avoid loading Sessions, listing
        // Projects or constructing a scope response in that case.
        if caller.authority_identity.is_ordinary()
            && (self.first_input.is_none()
                || !matches!(
                    self.creator.store.find_host_session_scope(caller).await,
                    Ok(Some(_))
                ))
        {
            return false;
        }
        self.scope(caller).await.is_ok_and(|scope| scope.success)
    }

    async fn scope(&self, caller: &SessionCallerReference) -> Result<ToolResult, ToolError> {
        self.authority(caller).await?.scope(&self.creator).await
    }

    async fn create(
        &self,
        caller: &SessionCallerReference,
        request: SupervisedRootCreateRequest,
    ) -> Result<ToolResult, ToolError> {
        request.validate()?;
        let authority = self.authority(caller).await?;
        if !authority.first_input_available() {
            return Ok(blocked(request.operation_id, None, "first_input", "host_root_first_input_unavailable",
                "This Host has no canonical create-purpose first-input port; no Root creation was started"));
        }
        let service = self.creator.clone();
        tokio::spawn(async move {
            service
                .create_authorized_inner(&authority, request, None)
                .await
        })
        .await
        .map_err(|error| {
            ToolError::Execution(format!("caller Root creation task failed: {error}"))
        })?
    }
}

impl CreationAuthority {
    pub(super) fn legacy_supervisor(reference: SupervisorReference) -> Self {
        Self::Supervisor {
            reference,
            original_caller: None,
        }
    }

    pub(super) fn is_host(&self) -> bool {
        matches!(self, Self::Host { .. } | Self::ProjectManager { .. })
    }

    pub(super) fn retains_operation(&self) -> bool {
        // Verified model-facing Supervisor calls retain the original operation
        // just like finite Host calls. A legacy reference-only caller keeps
        // its old terminal window; it cannot refresh original caller proof.
        self.is_host()
            || matches!(
                self,
                Self::Supervisor {
                    original_caller: Some(_),
                    ..
                }
            )
    }

    pub(super) fn first_input_available(&self) -> bool {
        !matches!(
            self,
            Self::Host {
                first_input: None,
                ..
            }
        )
    }

    /// Freeze only immutable lifetime plus the entire request. A replacement
    /// grant or a new conversation never changes an existing operation's key.
    pub(super) fn operation_identity(
        &self,
        request: &SupervisedRootCreateRequest,
    ) -> Result<(String, String, String), ToolError> {
        let (digest, reserved_id, fingerprint) = match self {
            Self::Supervisor { reference, .. } => {
                let digest = key_digest(&format!(
                    "supervised-root:v1\0{}\0{}\0{}",
                    reference.session_id, reference.incarnation_id, request.operation_id
                ));
                let reserved_id = uuid::Uuid::parse_str(&digest[..32])
                    .expect("SHA-256 prefix is a simple UUID")
                    .to_string();
                let fingerprint = payload_fingerprint(&(reference, request));
                (digest, reserved_id, fingerprint)
            }
            Self::ProjectManager { caller, .. } => {
                let (digest, reserved_id) =
                    host_session_create_identity(caller, request.operation_id)
                        .map_err(|error| ToolError::InvalidArguments(error.into()))?;
                (
                    digest,
                    reserved_id,
                    payload_fingerprint(&(
                        "project-manager-root:v1",
                        &caller.session_id,
                        caller.created_at,
                        request,
                    )),
                )
            }
            Self::Host { caller, .. } => {
                let (digest, reserved_id) =
                    host_session_create_identity(caller, request.operation_id)
                        .map_err(|error| ToolError::InvalidArguments(error.into()))?;
                let fingerprint = match &caller.authority_identity {
                    // Preserve the already retained legacy operation across
                    // never-installed -> explicit Host scope selection changes.
                    bamboo_domain::SessionAuthorityIdentity::Supervisor { incarnation_id } => {
                        payload_fingerprint(&(
                            SupervisorReference {
                                session_id: caller.session_id.clone(),
                                incarnation_id: *incarnation_id,
                            },
                            request,
                        ))
                    }
                    bamboo_domain::SessionAuthorityIdentity::Ordinary => {
                        payload_fingerprint(&(&caller.session_id, caller.created_at, request))
                    }
                };
                (digest, reserved_id, fingerprint)
            }
        };
        Ok((
            digest,
            reserved_id,
            fingerprint.map_err(|error| ToolError::InvalidArguments(error.to_string()))?,
        ))
    }

    async fn current_revision(&self, creator: &SupervisedRootCreator) -> Result<u64, ToolError> {
        match self {
            Self::Supervisor {
                reference,
                original_caller,
            } => {
                if let Some(caller) = original_caller {
                    creator.check_original_caller(caller).await?;
                }
                creator
                    .store
                    .inspect_supervisor_scope(reference)
                    .await
                    .map(|scope| scope.state_revision)
                    .map_err(|error| ToolError::Execution(format!("{}: {error}", io_code(&error))))
            }
            Self::ProjectManager {
                caller,
                project_id,
                project_path,
            } => {
                let session = creator.check_original_caller(caller).await?;
                let project = creator
                    .projects
                    .get_read_only(project_id)
                    .map_err(|error| ToolError::Execution(error.to_string()))?;
                if project.status != bamboo_domain::ProjectStatus::Active
                    || !super::super::ticket_application::project_manager::manager_matches(
                        &project, &session,
                    )
                    || project.project_path.as_deref() != Some(project_path.as_str())
                    || creator
                        .store
                        .find_host_session_scope(caller)
                        .await
                        .map_err(|error| ToolError::Execution(error.to_string()))?
                        .is_some()
                {
                    return Err(ToolError::Execution(
                        "Project Manager binding or workspace changed".into(),
                    ));
                }
                Ok(0)
            }
            Self::Host { caller, token, .. } => {
                creator.check_original_caller(caller).await?;
                let current = creator
                    .store
                    .find_host_session_scope(caller)
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Host Root scope unavailable: {error}"))
                    })?
                    .ok_or_else(|| {
                        ToolError::Execution(
                            "Host Root scope is unavailable; no fallback is permitted".into(),
                        )
                    })?;
                if !current.same_installation(token) {
                    return Err(ToolError::Execution("Host Root scope was replaced; start a fresh admission with the unchanged request".into()));
                }
                // The integrated finite read validates publication, caller,
                // Project and complete lineage while holding canonical guards.
                creator
                    .store
                    .list_host_scoped_targets(token, caller)
                    .await
                    .map_err(|error| {
                        ToolError::Execution(format!("Host Root scope validation failed: {error}"))
                    })?;
                Ok(token.binding().revision)
            }
        }
    }

    pub(super) async fn scope(
        &self,
        creator: &SupervisedRootCreator,
    ) -> Result<ToolResult, ToolError> {
        match self {
            Self::Supervisor {
                reference,
                original_caller,
            } => {
                self.current_revision(creator).await?;
                let result = creator
                    .creation_scope(reference, original_caller.is_some())
                    .await?;
                if let Some(caller) = original_caller {
                    creator.check_original_caller(caller).await?;
                }
                Ok(result)
            }
            Self::ProjectManager { .. } => Err(ToolError::Execution(
                "Use the Project Manager's own Session actions".into(),
            )),
            Self::Host { token, .. } => {
                let revision = self.current_revision(creator).await?;
                let creates: Vec<_> = token.binding().creates.values().collect();
                let available = self.first_input_available()
                    && !creates.is_empty()
                    && creates
                        .iter()
                        .any(|permit| permit.created_target_rights.is_empty());
                Ok(ToolResult::text(available, json!({
                    "action":"scope", "authority":"host_finite", "state_revision":revision,
                    "create_route_exposed":available, "creation_permits":creates,
                    "create_material_notifications":false,
                    "code":if !self.first_input_available() { "host_root_first_input_unavailable" }
                        else if creates.is_empty() { "host_root_create_not_granted" }
                        else if !available { "host_created_target_rights_unsupported" }
                        else { "host_root_create_configured" },
                    "note":"Only these exact operation UUID/Project/workspace permits authorize creation. The observation, creation receipt and created Root imply no target rights, management link or task completion."
                }).to_string()))
            }
        }
    }

    pub(super) async fn validate_request(
        &self,
        creator: &SupervisedRootCreator,
        request: &SupervisedRootCreateRequest,
    ) -> Result<u64, CreationAuthorizationError> {
        if request.notify_on_material_event
            && !matches!(
                self,
                Self::Supervisor {
                    original_caller: Some(_),
                    ..
                }
            )
        {
            return Err(CreationAuthorizationError::blocked(
                "notification_scope_unavailable",
                "First-input notifications require the original executing Supervisor",
            ));
        }
        match self {
            Self::Supervisor {
                reference,
                original_caller,
            } => {
                if let Some(caller) = original_caller {
                    creator
                        .check_original_caller(caller)
                        .await
                        .map_err(|error| {
                            CreationAuthorizationError::blocked("scope_denied", error)
                        })?;
                } else if request.project_id.is_none() {
                    return Err(CreationAuthorizationError::blocked(
                        "scope_denied",
                        "Standalone creation requires the original executing Supervisor",
                    ));
                }
                let scope = creator
                    .store
                    .inspect_supervisor_current_user_scope(reference)
                    .await
                    .map_err(CreationAuthorizationError::io)?;
                Ok(scope.legacy_state_revision)
            }
            Self::ProjectManager {
                project_id,
                project_path,
                ..
            } => {
                if request.project_id.as_ref() != Some(project_id)
                    || request.workspace_path.as_ref() != Some(project_path)
                {
                    return Err(CreationAuthorizationError::blocked(
                        "scope_denied",
                        "Create inside the bound Project and its current directory",
                    ));
                }
                self.current_revision(creator)
                    .await
                    .map_err(|error| CreationAuthorizationError::blocked("scope_denied", error))
            }
            Self::Host { token, .. } => {
                let revision = self
                    .current_revision(creator)
                    .await
                    .map_err(|error| CreationAuthorizationError::blocked("scope_denied", error))?;
                if !self.first_input_available() {
                    return Err(CreationAuthorizationError::blocked(
                        "host_root_first_input_unavailable",
                        "This Host has no canonical create-purpose first-input port",
                    ));
                }
                let permit = token
                    .binding()
                    .creates
                    .get(&request.operation_id)
                    .filter(|scope| Some(&scope.project_id) == request.project_id.as_ref())
                    .ok_or_else(|| {
                        CreationAuthorizationError::blocked(
                            "scope_denied",
                            "This exact creation operation and Project are not granted",
                        )
                    })?;
                if !permit.created_target_rights.is_empty() {
                    return Err(CreationAuthorizationError::blocked(
                        "host_created_target_rights_unsupported",
                        "Created-target rights require a separate explicit Host installation",
                    ));
                }
                Ok(revision)
            }
        }
    }

    pub(super) fn validate_workspace(
        &self,
        request: &SupervisedRootCreateRequest,
        canonical_workspace: &std::path::Path,
    ) -> Result<(), CreationAuthorizationError> {
        if let Self::Host { token, .. } = self {
            // Keep the original request bytes for idempotency. A legacy retry
            // may use an alias of the same already-bound physical workspace.
            let workspace = bamboo_config::paths::path_to_display_string(canonical_workspace);
            let project = request.project_id.as_ref().ok_or_else(|| {
                CreationAuthorizationError::blocked(
                    "scope_denied",
                    "Host creation requires a Project",
                )
            })?;
            token
                .binding()
                .create(request.operation_id, project, &workspace)
                .map_err(|error| CreationAuthorizationError::blocked("scope_denied", error))?;
        }
        Ok(())
    }

    pub(super) async fn create_root(
        &self,
        creator: &SupervisedRootCreator,
        request: &SupervisedRootCreateRequest,
        candidate: &Session,
        replayed: bool,
        operation: &SessionCreateOperationRecord,
    ) -> std::io::Result<CreationPublication> {
        match self {
            Self::Supervisor {
                reference,
                original_caller,
            } => {
                let relation = match original_caller {
                    Some(caller) => {
                        creator
                            .store
                            .create_and_attach_supervised_root_observed(
                                caller,
                                reference,
                                request.expected_state_revision,
                                candidate,
                            )
                            .await
                    }
                    None => {
                        creator
                            .store
                            .create_and_attach_supervised_root(
                                reference,
                                request.expected_state_revision,
                                candidate,
                            )
                            .await
                    }
                }?;
                Ok(CreationPublication {
                    state_revision: relation.state_revision,
                    link_revision: relation.link_revision,
                    linked: relation.link_revision.map(|_| true),
                })
            }
            Self::ProjectManager {
                caller,
                project_id,
                project_path,
            } => {
                let proof = ProjectManagerRootProof {
                    projects: &creator.projects,
                    project_id,
                    project_path,
                };
                creator
                    .store
                    .create_project_manager_root(
                        &proof,
                        caller,
                        request.operation_id,
                        candidate,
                        replayed,
                        async {
                            if !replayed {
                                creator.operations.save(operation).await?;
                            }
                            Ok(())
                        },
                    )
                    .await?;
                Ok(CreationPublication {
                    state_revision: 0,
                    link_revision: None,
                    linked: None,
                })
            }
            Self::Host { caller, token, .. } => {
                creator
                    .store
                    .create_host_scoped_root(
                        token,
                        caller,
                        request.operation_id,
                        (!replayed).then_some(request.expected_state_revision),
                        candidate,
                    )
                    .await?;
                Ok(CreationPublication {
                    state_revision: token.binding().revision,
                    link_revision: None,
                    linked: None,
                })
            }
        }
    }

    pub(super) async fn first_input(
        &self,
        creator: &SupervisedRootCreator,
        request: &SupervisedRootCreateRequest,
        candidate: &Session,
    ) -> Result<SessionPeerDeliveryReceipt, SessionMessengerError> {
        match self {
            Self::Supervisor {
                reference,
                original_caller,
            } => match original_caller {
                Some(caller) => {
                    creator
                        .messenger
                        .supervisor_root_first_input_observed(
                            caller,
                            reference,
                            request.operation_id,
                            candidate,
                            &request.message,
                            request.notify_on_material_event,
                        )
                        .await
                }
                None => creator
                    .messenger
                    .supervisor_followup(
                        reference,
                        candidate,
                        &request.operation_id.to_string(),
                        &request.message,
                    )
                    .await
                    .map(Into::into),
            },
            Self::ProjectManager {
                caller,
                project_id,
                project_path,
            } => {
                let proof = ProjectManagerRootProof {
                    projects: &creator.projects,
                    project_id,
                    project_path,
                };
                creator
                    .messenger
                    .send_project_manager_root_first_input(
                        &proof,
                        caller,
                        request.operation_id,
                        candidate,
                        &request.message,
                    )
                    .await
            }
            Self::Host {
                caller,
                token,
                first_input: Some(port),
            } => {
                port.deliver(
                    token,
                    caller,
                    request.operation_id,
                    candidate,
                    &request.message,
                )
                .await
            }
            Self::Host {
                first_input: None, ..
            } => Err(SessionMessengerError::Storage(
                "host_root_first_input_unavailable".into(),
            )),
        }
    }
}

pub(in crate::app_state) struct ProjectManagerRootProof<'a> {
    pub(in crate::app_state) projects: &'a bamboo_projects::ProjectStore,
    pub(in crate::app_state) project_id: &'a bamboo_domain::ProjectId,
    pub(in crate::app_state) project_path: &'a str,
}

impl bamboo_domain::ProjectManagerRootProof for ProjectManagerRootProof<'_> {
    fn retain(
        &self,
        manager: &Session,
        reserved_root: &Session,
    ) -> io::Result<Box<dyn Send + Sync>> {
        let deny = || {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Project Manager binding or workspace changed",
            )
        };
        let lease = self
            .projects
            .retain_for_manager_admission(self.project_id)
            .map_err(|error| match error {
                bamboo_projects::ProjectStoreError::Io(cause)
                    if cause.kind() == io::ErrorKind::WouldBlock =>
                {
                    cause
                }
                _ => deny(),
            })?;
        let project = &lease.manifest;
        if project.status != bamboo_domain::ProjectStatus::Active
            || !super::super::ticket_application::project_manager::manager_matches(project, manager)
            || project.project_path.as_deref() != Some(self.project_path)
            || reserved_root.project_id_meta().as_deref() != Some(self.project_id.as_str())
        {
            return Err(deny());
        }
        let root = std::path::Path::new(self.project_path)
            .canonicalize()
            .map_err(|_| deny())?;
        if reserved_root.workspace_path_meta().as_deref()
            != Some(bamboo_config::paths::path_to_display_string(&root).as_str())
        {
            return Err(deny());
        }
        Ok(Box::new(lease))
    }
}
