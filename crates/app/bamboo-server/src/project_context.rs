//! Adapter from the authoritative `bamboo-projects` store into the engine's
//! secret-free Project context seam.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bamboo_agent_core::storage::Storage;
use bamboo_domain::{ProjectId, Session, SessionKind};
use bamboo_engine::project_context::{
    ProjectContextError, ProjectContextSource, ProjectDescriptor, ProjectPromptDescriptions,
};
use bamboo_engine::session_app::execution_prep::ResolvedExecutionWorkspace;
use bamboo_orchestration::session_capabilities::ManagerScope;
use bamboo_projects::{ProjectStore, ProjectStoreError};

#[derive(Debug, thiserror::Error)]
pub enum ProjectWorkspaceValidationError {
    #[error("{message}")]
    Invalid {
        code: &'static str,
        workspace: String,
        message: String,
    },
    #[error(
        "workspace '{workspace}' belongs to Project '{owner_project_id}', not session Project '{session_project_id}'"
    )]
    Conflict {
        workspace: String,
        owner_project_id: ProjectId,
        session_project_id: String,
    },
    #[error("failed to resolve workspace Project ownership: {0}")]
    Store(#[from] ProjectStoreError),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum SessionWorkspaceValidationError {
    #[error("{message}")]
    Invalid { workspace: String, message: String },
    #[error(
        "workspace '{workspace}' belongs to Project '{owner_project_id}', not session Project '{session_project_id}'"
    )]
    Conflict {
        workspace: String,
        owner_project_id: ProjectId,
        session_project_id: String,
    },
    #[error("workspace '{workspace}' is not bound to assigned Project '{session_project_id}'")]
    Unbound {
        workspace: String,
        session_project_id: ProjectId,
    },
    #[error("assigned Project '{project_id}' is archived")]
    ProjectArchived { project_id: ProjectId },
    #[error("assigned Project '{project_id}' is unavailable")]
    ProjectUnavailable { project_id: ProjectId },
    #[error("failed to resolve workspace Project ownership: {0}")]
    Store(#[from] ProjectStoreError),
}

fn workspace_conflict_response(
    workspace: String,
    owner_project_id: ProjectId,
    session_project_id: &str,
) -> actix_web::HttpResponse {
    actix_web::HttpResponse::Conflict().json(serde_json::json!({
        "error": {
            "type": "api_error",
            "code": "project_workspace_conflict",
            "message": "Workspace belongs to another Project"
        },
        "workspace": workspace,
        "owner_project_id": owner_project_id,
        "session_project_id": session_project_id,
    }))
}

fn invalid_workspace_response(
    code: &'static str,
    workspace: String,
    message: String,
) -> actix_web::HttpResponse {
    let mut response = if code.starts_with("project_path_") {
        actix_web::HttpResponse::Conflict()
    } else {
        actix_web::HttpResponse::BadRequest()
    };
    response.json(serde_json::json!({
        "error": { "type": "api_error", "code": code, "message": message },
        "workspace": workspace,
    }))
}

impl ProjectWorkspaceValidationError {
    pub(crate) fn into_resource_error(self) -> crate::error::AppError {
        use crate::error::AppError;
        match self {
            Self::Invalid { .. }
            | Self::Conflict { .. }
            | Self::Store(ProjectStoreError::AmbiguousWorkspace(_)) => {
                AppError::BadRequest(self.to_string())
            }
            Self::Store(error) => AppError::InternalError(anyhow::anyhow!(error)),
        }
    }

    /// The caller decides how much of a storage failure may be disclosed.
    /// Ambiguity is a client-visible conflict, not an internal storage failure.
    pub(crate) fn into_assignment_response(
        self,
    ) -> Result<actix_web::HttpResponse, ProjectStoreError> {
        match self {
            Self::Invalid {
                code,
                workspace,
                message,
            } => Ok(invalid_workspace_response(code, workspace, message)),
            Self::Conflict {
                workspace,
                owner_project_id,
                session_project_id,
            } => Ok(workspace_conflict_response(
                workspace,
                owner_project_id,
                &session_project_id,
            )),
            Self::Store(ProjectStoreError::AmbiguousWorkspace(error)) => {
                Ok(workspace_ambiguity_response(error))
            }
            Self::Store(error) => Err(error),
        }
    }

    pub(crate) fn into_session_response(self) -> actix_web::Result<actix_web::HttpResponse> {
        self.into_assignment_response().map_err(|error| {
            crate::error::json_internal_server_error(format!(
                "Failed to validate workspace Project ownership: {error}"
            ))
        })
    }
}

pub(crate) fn workspace_ambiguity_response(
    error: bamboo_domain::WorkspaceAmbiguity,
) -> actix_web::HttpResponse {
    actix_web::HttpResponse::Conflict().json(serde_json::json!({
        "error": {
            "type": "api_error",
            "code": "project_workspace_conflict",
            "message": "Select a Project registered for this workspace"
        },
        "workspace": error.workspace,
        "candidate_project_ids": error.candidate_project_ids,
        "session_project_id": error.session_project_id.as_ref().map_or("unassigned", ProjectId::as_str),
    }))
}

pub(crate) fn session_workspace_error_response(
    error: SessionWorkspaceValidationError,
) -> actix_web::HttpResponse {
    match error {
        SessionWorkspaceValidationError::Invalid { workspace, message } => {
            invalid_workspace_response("workspace_invalid", workspace, message)
        }
        SessionWorkspaceValidationError::Conflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => workspace_conflict_response(workspace, owner_project_id, &session_project_id),
        SessionWorkspaceValidationError::Unbound {
            workspace,
            session_project_id,
        } => actix_web::HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_workspace_unbound",
                "message": "Workspace must be bound to the session Project before switching"
            },
            "workspace": workspace,
            "session_project_id": session_project_id,
        })),
        SessionWorkspaceValidationError::ProjectArchived { project_id } => {
            actix_web::HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "project_archived",
                    "message": "Archived Projects cannot switch session workspaces"
                },
                "project_id": project_id,
            }))
        }
        SessionWorkspaceValidationError::ProjectUnavailable { project_id } => {
            actix_web::HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "project_unavailable",
                    "message": "Assigned Project is unavailable"
                },
                "project_id": project_id,
            }))
        }
        SessionWorkspaceValidationError::Store(ProjectStoreError::AmbiguousWorkspace(error)) => {
            workspace_ambiguity_response(error)
        }
        SessionWorkspaceValidationError::Store(error) => {
            tracing::error!(%error, "failed to validate session workspace Project ownership");
            crate::error::json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to validate workspace Project ownership",
            )
        }
    }
}

pub(crate) fn project_context_error_response(
    error: ProjectContextError,
) -> actix_web::HttpResponse {
    project_context_error_with_log(error, |error| {
        tracing::error!(%error, "failed to resolve Project context");
    })
}

pub(crate) fn project_context_error_with_log(
    error: ProjectContextError,
    log_internal: impl FnOnce(&ProjectContextError),
) -> actix_web::HttpResponse {
    match error {
        ProjectContextError::WorkspaceConflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => workspace_conflict_response(workspace, owner_project_id, session_project_id.as_str()),
        ProjectContextError::AmbiguousWorkspace(error) => {
            crate::project_context::workspace_ambiguity_response(error)
        }
        ProjectContextError::UnassignedWorkspaceConflict {
            workspace,
            owner_project_id,
        } => workspace_conflict_response(workspace, owner_project_id, "unassigned"),
        ProjectContextError::WorkspaceInvalid { workspace, message } => {
            invalid_workspace_response("workspace_invalid", workspace, message)
        }
        ProjectContextError::InvalidProjectIdentity { raw, message } => {
            actix_web::HttpResponse::BadRequest().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "invalid_project_identity",
                    "message": format!(
                        "Session carries an invalid Project identity '{raw}': {message}"
                    )
                }
            }))
        }
        ProjectContextError::ProjectUnavailable { project_id } => {
            actix_web::HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "project_unavailable",
                    "message": "Assigned Project is unavailable"
                },
                "project_id": project_id,
            }))
        }
        ProjectContextError::ProjectPathMissing { project_id } => {
            actix_web::HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "project_path_missing",
                    "message": "Assigned Project has no configured project_path"
                },
                "project_id": project_id,
            }))
        }
        ProjectContextError::ProjectPathUnavailable {
            project_id,
            project_path,
            message,
        } => actix_web::HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_path_unavailable",
                "message": message
            },
            "project_id": project_id,
            "project_path": project_path,
        })),
        error @ (ProjectContextError::Source(_) | ProjectContextError::IdentityMismatch { .. }) => {
            log_internal(&error);
            crate::error::json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to resolve Project context",
            )
        }
    }
}

/// Commands and the Workflow catalog expose the same diagnostic for a bad
/// Project identity. Clone and publish requests intentionally redact it.
pub(crate) fn resource_project_id(
    session: &Session,
) -> Result<Option<ProjectId>, crate::error::AppError> {
    use bamboo_engine::project_context::{ProjectContextResolver, SessionProjectIdentity};
    match ProjectContextResolver::session_project_identity(session) {
        SessionProjectIdentity::Assigned(id) => Ok(Some(id)),
        SessionProjectIdentity::Unassigned => Ok(None),
        SessionProjectIdentity::Invalid { raw, message } => {
            Err(crate::error::AppError::BadRequest(format!(
                "Session carries an invalid Project identity '{raw}': {message}"
            )))
        }
    }
}

pub(crate) fn inherits_project_workspace(session: &Session) -> bool {
    use bamboo_engine::project_context::{WorkspaceSource, WORKSPACE_SOURCE_METADATA_KEY};
    session
        .metadata
        .get(WORKSPACE_SOURCE_METADATA_KEY)
        .map(String::as_str)
        == Some(WorkspaceSource::ProjectDefault.as_str())
}

/// A saved Project default is a snapshot. Only a session override takes
/// precedence over the Project's current path.
pub(crate) fn session_workspace_override(session: &Session) -> Option<String> {
    if inherits_project_workspace(session) {
        None
    } else {
        session.workspace_path_meta()
    }
}

/// Resolve confinement before checking ownership, without mutating the global
/// workspace registry or session metadata. HTTP creation paths must call this
/// before any workspace/session side effect.
pub fn validate_workspace_assignment(
    store: &ProjectStore,
    session_project_id: Option<&ProjectId>,
    requested_workspace: Option<&str>,
) -> Result<Option<std::path::PathBuf>, ProjectWorkspaceValidationError> {
    validate_workspace_assignment_with(
        store,
        session_project_id,
        requested_workspace,
        bamboo_agent_core::workspace_state::preview_workspace_path,
        false,
    )
}

pub fn validate_workspace_assignment_with_resolver(
    store: &ProjectStore,
    session_project_id: Option<&ProjectId>,
    requested_workspace: Option<&str>,
    workspace_resolver: &bamboo_agent_core::workspace_state::WorkspaceResolver,
) -> Result<Option<std::path::PathBuf>, ProjectWorkspaceValidationError> {
    validate_workspace_assignment_with(
        store,
        session_project_id,
        requested_workspace,
        |workspace| workspace_resolver.preview_workspace_path(workspace),
        false,
    )
}

/// Mark an explicit or default path registered only for its exact owner.
/// Recheck at launch, after resolving the path against this Host's root.
pub(crate) fn execution_workspace<'a>(
    store: &ProjectStore,
    project_id: Option<&ProjectId>,
    path: Option<&'a std::path::Path>,
    source: bamboo_engine::project_context::WorkspaceSource,
) -> Result<Option<ResolvedExecutionWorkspace<'a>>, ProjectStoreError> {
    use bamboo_engine::project_context::WorkspaceBindingStatus;
    let Some(path) = path else {
        return Ok(None);
    };
    let registered = if let Some(project_id) = project_id {
        let display = bamboo_config::paths::path_to_display_string(path);
        store
            .workspace_owner_for_project(&display, Some(project_id))?
            .is_some_and(|owner| owner.id == *project_id)
    } else {
        false
    };
    let binding_status = if registered {
        WorkspaceBindingStatus::Registered
    } else {
        WorkspaceBindingStatus::Unregistered
    };
    Ok(Some(ResolvedExecutionWorkspace {
        path,
        source,
        binding_status,
    }))
}

/// Validate an explicit session Workspace switch.
///
/// This is stricter than the generic creation/runtime resolver: an assigned
/// session may switch only to a path already registered to its active Project.
/// The API never binds a path as a side effect. Unassigned sessions may switch
/// to an unregistered path, but still cannot borrow another Project's binding.
pub(crate) fn validate_explicit_session_workspace_with_resolver(
    store: &ProjectStore,
    session_project_id: Option<&ProjectId>,
    requested_workspace: &str,
    workspace_resolver: &bamboo_agent_core::workspace_state::WorkspaceResolver,
) -> Result<std::path::PathBuf, SessionWorkspaceValidationError> {
    let requested_workspace = requested_workspace.trim();
    if requested_workspace.is_empty() {
        return Err(SessionWorkspaceValidationError::Invalid {
            workspace: String::new(),
            message: "Workspace path must be a non-empty existing directory".to_string(),
        });
    }

    if let Some(project_id) = session_project_id {
        match store.get(project_id) {
            Ok(project) if project.status == bamboo_domain::ProjectStatus::Active => {}
            Ok(_) => {
                return Err(SessionWorkspaceValidationError::ProjectArchived {
                    project_id: project_id.clone(),
                });
            }
            Err(ProjectStoreError::NotFound(_)) => {
                return Err(SessionWorkspaceValidationError::ProjectUnavailable {
                    project_id: project_id.clone(),
                });
            }
            Err(error) => return Err(SessionWorkspaceValidationError::Store(error)),
        }
    }

    let final_workspace = validate_workspace_assignment_with_resolver(
        store,
        session_project_id,
        Some(requested_workspace),
        workspace_resolver,
    )
    .map_err(|error| match error {
        ProjectWorkspaceValidationError::Invalid {
            workspace, message, ..
        } => SessionWorkspaceValidationError::Invalid { workspace, message },
        ProjectWorkspaceValidationError::Conflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => SessionWorkspaceValidationError::Conflict {
            workspace,
            owner_project_id,
            session_project_id,
        },
        ProjectWorkspaceValidationError::Store(error) => {
            SessionWorkspaceValidationError::Store(error)
        }
    })?
    .ok_or_else(|| SessionWorkspaceValidationError::Invalid {
        workspace: requested_workspace.to_string(),
        message: "Workspace path must be a non-empty existing directory".to_string(),
    })?;

    let display = bamboo_config::paths::path_to_display_string(&final_workspace);
    let owner = match store.workspace_owner_for_project(&display, session_project_id) {
        Ok(owner) => owner,
        Err(ProjectStoreError::Validation(message))
        | Err(ProjectStoreError::InvalidPathComponent(message)) => {
            return Err(SessionWorkspaceValidationError::Invalid {
                workspace: display,
                message,
            });
        }
        Err(error) => return Err(SessionWorkspaceValidationError::Store(error)),
    };
    match (session_project_id, owner) {
        (Some(session_project_id), Some(owner)) if owner.id == *session_project_id => {
            Ok(final_workspace)
        }
        (Some(session_project_id), Some(owner)) => Err(SessionWorkspaceValidationError::Conflict {
            workspace: display,
            owner_project_id: owner.id,
            session_project_id: session_project_id.to_string(),
        }),
        (Some(session_project_id), None) => Err(SessionWorkspaceValidationError::Unbound {
            workspace: display,
            session_project_id: session_project_id.clone(),
        }),
        (None, Some(owner)) => Err(SessionWorkspaceValidationError::Conflict {
            workspace: display,
            owner_project_id: owner.id,
            session_project_id: "unassigned".to_string(),
        }),
        (None, None) => Ok(final_workspace),
    }
}

/// Validate a proposed authoritative Project path with the same
/// canonicalization, confinement, and ownership rules used at session
/// resolution time. `project_id` is `None` during create and the existing
/// stable ID during a CAS update.
pub fn validate_project_path_candidate_with_resolver(
    store: &ProjectStore,
    project_id: Option<&ProjectId>,
    project_path: &str,
    workspace_resolver: &bamboo_agent_core::workspace_state::WorkspaceResolver,
) -> Result<std::path::PathBuf, ProjectWorkspaceValidationError> {
    validate_workspace_assignment_with(
        store,
        project_id,
        Some(project_path),
        |workspace| workspace_resolver.preview_workspace_path(workspace),
        true,
    )?
    .ok_or_else(|| ProjectWorkspaceValidationError::Invalid {
        code: "project_path_missing",
        workspace: project_path.to_string(),
        message: "Project path must be a non-empty existing directory".to_string(),
    })
}

fn validate_workspace_assignment_with(
    store: &ProjectStore,
    session_project_id: Option<&ProjectId>,
    requested_workspace: Option<&str>,
    resolve_workspace: impl FnOnce(std::path::PathBuf) -> std::path::PathBuf,
    explicit_is_project_path: bool,
) -> Result<Option<std::path::PathBuf>, ProjectWorkspaceValidationError> {
    let explicit_workspace = requested_workspace
        .map(str::trim)
        .filter(|workspace| !workspace.is_empty());
    if explicit_is_project_path && explicit_workspace.is_none() {
        return Err(ProjectWorkspaceValidationError::Invalid {
            code: "project_path_missing",
            workspace: requested_workspace.unwrap_or_default().to_string(),
            message: "Project path must be a non-empty existing directory".to_string(),
        });
    }
    let (requested_workspace, is_project_default, is_persisted_project_default) =
        if let Some(workspace) = explicit_workspace {
            (workspace.to_string(), explicit_is_project_path, false)
        } else if let Some(project_id) = session_project_id {
            let project = store.get(project_id)?;
            let Some(project_path) = project.project_path else {
                return Err(ProjectWorkspaceValidationError::Invalid {
                    code: "project_path_missing",
                    workspace: String::new(),
                    message: format!("Project '{project_id}' has no configured project_path"),
                });
            };
            (project_path, true, true)
        } else {
            return Ok(None);
        };
    let requested_path = std::path::Path::new(&requested_workspace);
    if !requested_path.exists() {
        return Err(ProjectWorkspaceValidationError::Invalid {
            code: if is_project_default {
                "project_path_unavailable"
            } else {
                "workspace_not_found"
            },
            workspace: requested_workspace,
            message: if is_project_default {
                "Project path does not exist".to_string()
            } else {
                "Workspace path does not exist".to_string()
            },
        });
    }
    if !requested_path.is_dir() {
        return Err(ProjectWorkspaceValidationError::Invalid {
            code: if is_project_default {
                "project_path_unavailable"
            } else {
                "workspace_not_directory"
            },
            workspace: requested_workspace,
            message: if is_project_default {
                "Project path is not a directory".to_string()
            } else {
                "Workspace path is not a directory".to_string()
            },
        });
    }
    if is_persisted_project_default {
        let metadata = std::fs::symlink_metadata(requested_path).map_err(|error| {
            ProjectWorkspaceValidationError::Invalid {
                code: "project_path_unavailable",
                workspace: requested_workspace.clone(),
                message: format!("Project path metadata is unavailable: {error}"),
            }
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(ProjectWorkspaceValidationError::Invalid {
                code: "project_path_unavailable",
                workspace: requested_workspace,
                message: "Configured Project path is no longer a plain directory".to_string(),
            });
        }
    }
    let canonical =
        requested_path
            .canonicalize()
            .map_err(|_| ProjectWorkspaceValidationError::Invalid {
                code: if is_project_default {
                    "project_path_unavailable"
                } else {
                    "workspace_invalid"
                },
                workspace: requested_workspace.clone(),
                message: if is_project_default {
                    "Project path could not be canonicalized".to_string()
                } else {
                    "Workspace path could not be canonicalized".to_string()
                },
            })?;
    if is_persisted_project_default && canonical != requested_path {
        return Err(ProjectWorkspaceValidationError::Invalid {
            code: "project_path_unavailable",
            workspace: requested_workspace,
            message:
                "Configured Project path no longer resolves to its registered canonical directory"
                    .to_string(),
        });
    }
    let final_workspace = resolve_workspace(canonical.clone());
    let final_workspace = final_workspace.canonicalize().unwrap_or(final_workspace);
    let display = bamboo_config::paths::path_to_display_string(&final_workspace);
    if is_project_default && final_workspace != canonical {
        return Err(ProjectWorkspaceValidationError::Invalid {
            code: "project_path_unavailable",
            workspace: requested_workspace,
            message: format!(
                "Workspace confinement redirected the Project path to '{}'",
                final_workspace.display()
            ),
        });
    }
    // Registration can share an exact root. ProjectStore revalidates the
    // complete set (including ancestors and duplicates) under the registry lock.
    let ownership = if explicit_is_project_path {
        let mut registrations = store.find_workspace_owners_for_path(&display)?;
        if registrations
            .iter()
            .all(|project| project.workspace_roots().any(|root| root == display))
        {
            return Ok(Some(final_workspace));
        }
        // Choosing a different Project cannot fix a nested registration.
        // A unique owner may still move its own primary root in a CAS update.
        if registrations.len() > 1 {
            return Err(ProjectWorkspaceValidationError::Invalid {
                code: "project_path_conflict",
                workspace: display,
                message: "Project path is nested below a shared workspace root".to_string(),
            });
        }
        Ok(registrations.pop())
    } else {
        store.workspace_owner_for_project(&display, session_project_id)
    };
    let owner = match ownership {
        Ok(owner) => owner,
        Err(ProjectStoreError::Validation(message))
        | Err(ProjectStoreError::InvalidPathComponent(message)) => {
            return Err(ProjectWorkspaceValidationError::Invalid {
                code: if is_project_default {
                    "project_path_unavailable"
                } else {
                    "workspace_invalid"
                },
                workspace: display,
                message,
            });
        }
        Err(error) => return Err(ProjectWorkspaceValidationError::Store(error)),
    };
    let Some(owner) = owner else {
        return Ok(Some(final_workspace));
    };
    if session_project_id == Some(&owner.id) {
        return Ok(Some(final_workspace));
    }
    Err(ProjectWorkspaceValidationError::Conflict {
        workspace: display,
        owner_project_id: owner.id,
        session_project_id: session_project_id
            .map(ToString::to_string)
            .unwrap_or_else(|| "unassigned".to_string()),
    })
}

pub struct ProjectStoreContextSource {
    store: Arc<ProjectStore>,
    storage: Option<Arc<dyn Storage>>,
}

enum ManagerObservation<'a> {
    Scope(&'a Session),
    WorkerAssignment,
}

impl ProjectStoreContextSource {
    pub fn new(store: Arc<ProjectStore>) -> Self {
        Self {
            store,
            storage: None,
        }
    }

    pub fn with_session_storage(mut self, storage: Arc<dyn Storage>) -> Self {
        self.storage = Some(storage);
        self
    }

    async fn active_project(
        &self,
        id: &ProjectId,
    ) -> bamboo_projects::ProjectStoreResult<Option<bamboo_domain::ProjectManifest>> {
        let store = self.store.clone();
        let requested = id.clone();
        let project = tokio::task::spawn_blocking(move || store.get_read_only(&requested))
            .await
            .map_err(std::io::Error::other)??;
        Ok(
            (project.id == *id && project.status == bamboo_domain::ProjectStatus::Active)
                .then_some(project),
        )
    }

    // A normal ProjectStore::get can briefly hold the writer lock for repairs.
    // Only retry a contended primary read. No proof may cross a wait.
    async fn observe_active_project<F: std::future::Future<Output = ()>>(
        &self,
        id: &ProjectId,
        observation: ManagerObservation<'_>,
        mut wait: impl FnMut(Duration) -> F,
    ) -> Option<bamboo_domain::ProjectManifest> {
        let mut delays = [1, 2, 4, 8, 16, 32, 64].into_iter();
        loop {
            // Scope requires current Manager control on every attempt. A Worker
            // checks both peers only after the manifest identifies its Manager.
            if let ManagerObservation::Scope(session) = observation {
                let current = self
                    .storage
                    .as_ref()?
                    .load_runtime_control_plane(&session.id)
                    .await
                    .ok()??;
                if !bamboo_domain::SessionCallerReference::from(session).matches_session(&current)
                    || !current.is_project_manager_session()
                    || current.project_id_meta().as_deref() != Some(id.as_str())
                {
                    return None;
                }
            }
            match self.active_project(id).await {
                Ok(project) => return project,
                Err(ProjectStoreError::Io(error))
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || fs2::lock_contended_error()
                            .raw_os_error()
                            .is_some_and(|code| error.raw_os_error() == Some(code)) =>
                {
                    wait(Duration::from_millis(delays.next()?)).await;
                }
                Err(_) => return None,
            }
        }
    }

    async fn manager_scope_with_backoff<F: std::future::Future<Output = ()>>(
        &self,
        id: &ProjectId,
        session: &Session,
        wait: impl FnMut(Duration) -> F,
    ) -> Option<ManagerScope> {
        let project = self
            .observe_active_project(id, ManagerObservation::Scope(session), wait)
            .await?;
        if !crate::app_state::ticket_application::project_manager::manager_matches(
            &project, session,
        ) {
            return None;
        }
        Some(if project.project_path.is_some() {
            ManagerScope::Workspace
        } else if project.workspace_roots().next().is_some() {
            ManagerScope::BoundWorkspaces
        } else {
            ManagerScope::BoardOnly
        })
    }

    async fn worker_manager_with_backoff<F: std::future::Future<Output = ()>>(
        &self,
        id: &ProjectId,
        worker: &Session,
        wait: impl FnMut(Duration) -> F,
    ) -> Option<bamboo_domain::SessionCallerReference> {
        let storage = self.storage.as_ref()?;
        let project = self
            .observe_active_project(id, ManagerObservation::WorkerAssignment, wait)
            .await?;
        let manager_id = project.project_manager.as_ref()?.session_id.to_string();
        let manager = storage
            .load_same_project_root_peer(
                &bamboo_domain::SessionCallerReference::from(worker),
                &manager_id,
            )
            .await
            .ok()?;
        (manager.is_project_manager_session()
            && crate::app_state::ticket_application::project_manager::manager_matches(
                &project, &manager,
            ))
        .then(|| bamboo_domain::SessionCallerReference::from(&manager))
    }

    async fn lookup_project(
        &self,
        project_id: &ProjectId,
        session: Option<&Session>,
    ) -> Result<Option<(ProjectDescriptor, ProjectPromptDescriptions)>, ProjectContextError> {
        let manifest = match self.store.get(project_id) {
            Ok(project) => project,
            Err(ProjectStoreError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(ProjectContextError::Source(error.to_string())),
        };
        let resources = self
            .store
            .resource_summary(project_id)
            .map_err(|error| ProjectContextError::Source(error.to_string()))?;
        let descriptions = if let Some(root) = session.filter(|root| root.kind == SessionKind::Root)
        {
            let section = match self.storage.as_deref() {
                Some(storage) => manifest.resolve_root_section(root, storage).await.cloned(),
                None => None,
            };
            ProjectPromptDescriptions {
                project: manifest.description.clone(),
                section,
            }
        } else {
            ProjectPromptDescriptions::default()
        };
        let descriptor = ProjectDescriptor {
            id: manifest.id,
            name: manifest.name,
            project_path: manifest.project_path.map(std::path::PathBuf::from),
            home: self.store.paths().project_home(project_id),
            workspace_bindings: manifest.workspace_bindings,
            resources,
        };
        Ok(Some((descriptor, descriptions)))
    }

    fn workspace_facts_with_owner(
        &self,
        project_id: &ProjectId,
        owner: impl FnOnce() -> Result<Option<ProjectId>, ProjectStoreError>,
    ) -> Result<Option<bamboo_engine::project_context::ProjectWorkspaceFacts>, ProjectContextError>
    {
        let manifest = match self.store.get(project_id) {
            Ok(project) => project,
            Err(ProjectStoreError::NotFound(_)) => return Ok(None),
            Err(error) => return Err(ProjectContextError::Source(error.to_string())),
        };
        let owner = owner().map_err(|error| ProjectContextError::Source(error.to_string()))?;
        // Owner lookup reads the registry independently. Do not combine its
        // result with a manifest that changed during that read. Project CAS
        // revisions also make an archive/restore or resource-change ABA fail.
        let current = self
            .store
            .get(project_id)
            .map_err(|error| ProjectContextError::Source(error.to_string()))?;
        if current != manifest {
            return Err(ProjectContextError::Source(
                "Project changed while resolving Work workspace ownership".into(),
            ));
        }
        Ok(Some(
            bamboo_engine::project_context::ProjectWorkspaceFacts {
                project_id: manifest.id,
                status: manifest.status,
                resource_revision: manifest.resource_revision,
                project_path: manifest.project_path,
                workspace_bindings: manifest.workspace_bindings,
                owner,
            },
        ))
    }
}

#[async_trait]
impl ProjectContextSource for ProjectStoreContextSource {
    async fn manager_scope(&self, id: &ProjectId, session: &Session) -> Option<ManagerScope> {
        self.manager_scope_with_backoff(id, session, tokio::time::sleep)
            .await
    }

    async fn worker_manager(
        &self,
        id: &ProjectId,
        worker: &Session,
    ) -> Option<bamboo_domain::SessionCallerReference> {
        self.worker_manager_with_backoff(id, worker, tokio::time::sleep)
            .await
    }

    async fn workspace_facts(
        &self,
        project_id: &ProjectId,
        workspace: &std::path::Path,
    ) -> Result<Option<bamboo_engine::project_context::ProjectWorkspaceFacts>, ProjectContextError>
    {
        self.workspace_facts_with_owner(project_id, || {
            self.store
                .workspace_owner_for_project(
                    &bamboo_config::paths::path_to_display_string(workspace),
                    Some(project_id),
                )
                .map(|owner| owner.map(|project| project.id))
        })
    }

    async fn find_project(
        &self,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectDescriptor>, ProjectContextError> {
        Ok(self
            .lookup_project(project_id, None)
            .await?
            .map(|(project, _)| project))
    }

    async fn find_session_project(
        &self,
        project_id: &ProjectId,
        session: &Session,
    ) -> Result<Option<(ProjectDescriptor, ProjectPromptDescriptions)>, ProjectContextError> {
        self.lookup_project(project_id, Some(session)).await
    }

    async fn list_projects(&self) -> Result<Vec<ProjectDescriptor>, ProjectContextError> {
        let project_ids = self
            .store
            .list()
            .map_err(|error| ProjectContextError::Source(error.to_string()))?
            .into_iter()
            .map(|project| project.id)
            .collect::<Vec<_>>();
        let mut projects = Vec::with_capacity(project_ids.len());
        for project_id in project_ids {
            if let Some(project) = self.find_project(&project_id).await? {
                projects.push(project);
            }
        }
        Ok(projects)
    }

    async fn find_workspace_owner(
        &self,
        workspace: &std::path::Path,
    ) -> Result<Option<ProjectId>, ProjectContextError> {
        self.scoped_workspace_owner(workspace, None).await
    }

    async fn scoped_workspace_owner(
        &self,
        workspace: &std::path::Path,
        project_id: Option<&ProjectId>,
    ) -> Result<Option<ProjectId>, ProjectContextError> {
        let display = bamboo_config::paths::path_to_display_string(workspace);
        self.store
            .workspace_owner_for_project(&display, project_id)
            .map(|owner| owner.map(|project| project.id))
            .map_err(|error| match error {
                ProjectStoreError::AmbiguousWorkspace(ambiguity) => ambiguity.into(),
                other => ProjectContextError::Source(other.to_string()),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[actix_web::test]
    async fn workspace_ambiguity_keeps_candidates_while_io_goes_back_to_the_caller() {
        let candidates = vec![ProjectId::new(), ProjectId::new()];
        let error = ProjectStoreError::AmbiguousWorkspace(bamboo_domain::WorkspaceAmbiguity {
            workspace: "/shared".into(),
            session_project_id: None,
            candidate_project_ids: candidates.clone(),
        });
        let response = ProjectWorkspaceValidationError::Store(error)
            .into_assignment_response()
            .unwrap();
        assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
        let bytes = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], "project_workspace_conflict");
        assert_eq!(body["session_project_id"], "unassigned");
        assert_eq!(body["candidate_project_ids"], serde_json::json!(candidates));

        let error = ProjectStoreError::Io(std::io::Error::other("store offline"));
        assert!(matches!(
            ProjectWorkspaceValidationError::Store(error).into_assignment_response(),
            Err(ProjectStoreError::Io(_))
        ));
    }

    async fn registered_manager() -> (
        tempfile::TempDir,
        ProjectStoreContextSource,
        bamboo_domain::ProjectManifest,
        Session,
    ) {
        let home = tempfile::tempdir().unwrap();
        let store = Arc::new(ProjectStore::open(home.path()).unwrap());
        let project = store.create("Current", None).unwrap();
        let storage = Arc::new(
            bamboo_storage::SessionStoreV2::new(home.path().to_owned())
                .await
                .unwrap(),
        );
        let source =
            ProjectStoreContextSource::new(store.clone()).with_session_storage(storage.clone());
        let id = uuid::Uuid::new_v4();
        let mut session = Session::new(id.to_string(), "model");
        session.set_project_id_meta(project.id.to_string());
        session.metadata.insert(
            bamboo_domain::PROJECT_MANAGER_SESSION_HINT.into(),
            session.id.clone(),
        );
        storage.save_session(&session).await.unwrap();
        assert!(source.manager_scope(&project.id, &session).await.is_none());
        let registered = store
            .update(&project.id, project.revision, |project| {
                project.project_manager = Some(bamboo_domain::ProjectManagerBinding {
                    session_id: id,
                    created_at: session.created_at,
                });
                Ok(())
            })
            .unwrap();
        (home, source, registered, session)
    }

    #[tokio::test]
    async fn manager_observation_requires_active_project_and_exact_current_lifetime() {
        let (_home, source, project, session) = registered_manager().await;
        let store = &source.store;
        let other = store.create("Other", None).unwrap();
        let id = project.project_manager.as_ref().unwrap().session_id;
        assert_eq!(
            source.manager_scope(&project.id, &session).await,
            Some(ManagerScope::BoardOnly)
        );
        assert!(source.manager_scope(&other.id, &session).await.is_none());
        let mut stale = session.clone();
        stale.created_at -= chrono::Duration::seconds(1);
        assert!(source.manager_scope(&project.id, &stale).await.is_none());
        let moved = store
            .update(&project.id, project.revision, |project| {
                project.project_manager.as_mut().unwrap().session_id = uuid::Uuid::new_v4();
                Ok(())
            })
            .unwrap();
        assert!(source.manager_scope(&project.id, &session).await.is_none());
        let restored = store
            .update(&project.id, moved.revision, |project| {
                project.project_manager.as_mut().unwrap().session_id = id;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            source.manager_scope(&project.id, &session).await,
            Some(ManagerScope::BoardOnly)
        );
        store.archive(&project.id, restored.revision).unwrap();
        assert!(source.manager_scope(&project.id, &session).await.is_none());
    }

    #[cfg(any(unix, windows))]
    fn hold_project_lock(store: &ProjectStore, id: &ProjectId) -> std::fs::File {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(store.paths().project_home(id).join(".project.lock"))
            .unwrap();
        fs2::FileExt::lock_exclusive(&file).unwrap();
        file
    }

    #[cfg(any(unix, windows))]
    fn release_project_lock(writer: &mut Option<std::fs::File>) {
        let file = writer.take().expect("one contended read");
        fs2::FileExt::unlock(&file).unwrap();
    }

    #[cfg(any(unix, windows))]
    async fn save_project_worker(source: &ProjectStoreContextSource, id: &ProjectId) -> Session {
        let mut worker = Session::new(uuid::Uuid::new_v4().to_string(), "model");
        worker.set_project_id_meta(id.to_string());
        worker.metadata.insert(
            "session.origin.v1".into(),
            bamboo_orchestration::managed_session::project_worker::WORKER_ORIGIN.into(),
        );
        source
            .storage
            .as_ref()
            .unwrap()
            .save_session(&worker)
            .await
            .unwrap();
        worker
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn worker_observation_retries_only_a_busy_manifest_and_bounds_the_wait() {
        let (_home, source, project, manager) = registered_manager().await;
        let id = &project.id;
        let worker = save_project_worker(&source, id).await;
        let mut writer = Some(hold_project_lock(&source.store, id));
        let observed = source
            .worker_manager_with_backoff(id, &worker, |_| {
                release_project_lock(&mut writer);
                std::future::ready(())
            })
            .await;
        assert!(writer.is_none());
        assert_eq!(
            observed,
            Some(bamboo_domain::SessionCallerReference::from(&manager))
        );
        let mut stale = worker.clone();
        stale.created_at -= chrono::Duration::seconds(1);
        assert!(source.worker_manager(id, &stale).await.is_none());

        let writer = hold_project_lock(&source.store, id);
        let mut waited = Duration::ZERO;
        let observed = source
            .worker_manager_with_backoff(id, &worker, |delay| {
                waited += delay;
                assert!(waited <= Duration::from_millis(127));
                std::future::ready(())
            })
            .await;
        assert!(observed.is_none());
        assert!(!waited.is_zero());
        fs2::FileExt::unlock(&writer).unwrap();

        let path = source.store.paths().manifest_path(id);
        std::fs::write(&path, b"invalid").unwrap();
        let observed = source
            .worker_manager_with_backoff(id, &worker, |_| async {
                panic!("unexpected retry of a damaged manifest")
            })
            .await;
        assert!(observed.is_none());
        assert_eq!(std::fs::read(&path).unwrap(), b"invalid");
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn worker_observation_checks_current_binding_and_peers_after_contention() {
        let (_home, source, project, _manager) = registered_manager().await;
        let id = &project.id;
        let worker = save_project_worker(&source, id).await;
        let mut writer = Some(hold_project_lock(&source.store, id));
        let observed = source
            .worker_manager_with_backoff(id, &worker, |_| {
                release_project_lock(&mut writer);
                source
                    .store
                    .update(id, project.revision, |project| {
                        project.project_manager = None;
                        Ok(())
                    })
                    .unwrap();
                std::future::ready(())
            })
            .await;
        assert!(writer.is_none());
        assert!(observed.is_none());

        let (_home, source, project, mut manager) = registered_manager().await;
        let id = &project.id;
        let worker = save_project_worker(&source, id).await;
        let mut writer = Some(hold_project_lock(&source.store, id));
        let storage = source.storage.as_ref().unwrap();
        manager
            .metadata
            .remove(bamboo_domain::PROJECT_MANAGER_SESSION_HINT);
        let observed = source
            .worker_manager_with_backoff(id, &worker, |_| {
                release_project_lock(&mut writer);
                async { storage.save_session(&manager).await.unwrap() }
            })
            .await;
        assert!(writer.is_none());
        assert!(observed.is_none());
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn manager_observation_retries_only_a_busy_manifest_and_bounds_the_wait() {
        let (_home, source, project, session) = registered_manager().await;
        let id = &project.id;
        // Release only after the real nonblocking read has lost the lock.
        let mut writer = Some(hold_project_lock(&source.store, id));
        let scope = source
            .manager_scope_with_backoff(id, &session, |_| {
                release_project_lock(&mut writer);
                std::future::ready(())
            })
            .await;
        assert!(writer.is_none());
        assert_eq!(scope, Some(ManagerScope::BoardOnly));

        let writer = hold_project_lock(&source.store, id);
        let mut waited = Duration::ZERO;
        let scope = source
            .manager_scope_with_backoff(id, &session, |delay| {
                waited += delay;
                assert!(waited <= Duration::from_millis(127));
                std::future::ready(())
            })
            .await;
        assert!(scope.is_none());
        assert!(!waited.is_zero());
        fs2::FileExt::unlock(&writer).unwrap();

        // A damaged primary must not trigger a retry or fallback to backup.
        std::fs::write(source.store.paths().manifest_path(id), b"invalid").unwrap();
        let scope = source
            .manager_scope_with_backoff(id, &session, |_| async {
                panic!("unexpected retry of an invalid manifest")
            })
            .await;
        assert!(scope.is_none());
    }

    #[cfg(any(unix, windows))]
    #[tokio::test]
    async fn manager_observation_rechecks_binding_and_control_after_contention() {
        let (_home, source, project, session) = registered_manager().await;
        let id = &project.id;
        let mut writer = Some(hold_project_lock(&source.store, id));
        let scope = source
            .manager_scope_with_backoff(id, &session, |_| {
                release_project_lock(&mut writer);
                source
                    .store
                    .update(id, project.revision, |project| {
                        project.project_manager = None;
                        Ok(())
                    })
                    .unwrap();
                std::future::ready(())
            })
            .await;
        assert!(writer.is_none());
        assert!(scope.is_none());

        let (_home, source, project, session) = registered_manager().await;
        let id = &project.id;
        let mut writer = Some(hold_project_lock(&source.store, id));
        let mut ordinary = session.clone();
        ordinary
            .metadata
            .remove(bamboo_domain::PROJECT_MANAGER_SESSION_HINT);
        let storage = source.storage.as_ref().unwrap();
        let scope = source
            .manager_scope_with_backoff(id, &session, |_| {
                release_project_lock(&mut writer);
                async { storage.save_session(&ordinary).await.unwrap() }
            })
            .await;
        assert!(writer.is_none());
        assert!(scope.is_none());
        assert!(source.manager_scope(id, &ordinary).await.is_none());
    }

    #[test]
    fn work_workspace_facts_reject_project_changes_during_owner_lookup() {
        for archive in [true, false] {
            let home = tempfile::tempdir().unwrap();
            let workspace = tempfile::tempdir().unwrap();
            let store = Arc::new(ProjectStore::open(home.path()).unwrap());
            let project = store
                .create_with_project_path(
                    "Work owner",
                    None,
                    workspace.path().to_string_lossy(),
                    Vec::new(),
                )
                .unwrap();
            let source = ProjectStoreContextSource::new(store.clone());
            let result = source.workspace_facts_with_owner(&project.id, || {
                if archive {
                    store.archive(&project.id, project.revision)?;
                } else {
                    store.bump_resource_revision(&project.id, project.revision)?;
                }
                store
                    .find_workspace_owner_for_path(&workspace.path().to_string_lossy())
                    .map(|owner| owner.map(|project| project.id))
            });
            assert!(
                matches!(result, Err(ProjectContextError::Source(_))),
                "must reject mixed Project revisions (archive={archive})"
            );
        }
    }

    #[tokio::test]
    async fn work_workspace_facts_read_current_unchanged_project() {
        let home = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let store = Arc::new(ProjectStore::open(home.path()).unwrap());
        let project = store
            .create_with_project_path(
                "Work owner",
                None,
                workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let source = ProjectStoreContextSource::new(store.clone());
        let facts = source
            .workspace_facts(&project.id, workspace.path())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(facts.project_id, project.id);
        assert_eq!(facts.owner, Some(project.id));
        assert_eq!(facts.status, project.status);
        assert_eq!(facts.resource_revision, project.resource_revision);
        assert_eq!(facts.project_path, project.project_path);
        assert_eq!(facts.workspace_bindings, project.workspace_bindings);
    }

    #[test]
    fn confinement_final_path_is_the_authority_for_ownership_and_persistence() {
        let data = tempfile::tempdir().expect("data");
        let raw = tempfile::tempdir().expect("raw workspace");
        let confined = tempfile::tempdir().expect("confined workspace");
        std::fs::write(raw.path().join("raw-only.txt"), "RAW MUST NOT BE USED")
            .expect("raw fixture");
        std::fs::write(confined.path().join("final-only.txt"), "FINAL").expect("final fixture");
        let store = ProjectStore::open(data.path()).expect("Project store");
        let owner = store
            .create_with_bindings(
                "Owner",
                None,
                vec![bamboo_domain::WorkspaceBinding {
                    path: confined.path().to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .expect("owner Project");
        let other = store.create("Other", None).expect("other Project");

        let resolved = validate_workspace_assignment_with(
            &store,
            Some(&owner.id),
            Some(raw.path().to_string_lossy().as_ref()),
            |_| confined.path().to_path_buf(),
            false,
        )
        .expect("same owner");
        assert_eq!(
            resolved.as_deref(),
            Some(confined.path().canonicalize().unwrap().as_path())
        );
        assert!(resolved
            .as_ref()
            .is_some_and(|path| path.join("final-only.txt").exists()));
        assert!(!resolved
            .as_ref()
            .is_some_and(|path| path.join("raw-only.txt").exists()));

        let conflict = validate_workspace_assignment_with(
            &store,
            Some(&other.id),
            Some(raw.path().to_string_lossy().as_ref()),
            |_| confined.path().to_path_buf(),
            false,
        )
        .expect_err("final workspace owner must win over the raw request");
        assert!(matches!(
            conflict,
            ProjectWorkspaceValidationError::Conflict {
                owner_project_id,
                ..
            } if owner_project_id == owner.id
        ));
    }

    #[test]
    fn assigned_omission_uses_project_path_and_reports_unconfigured_legacy_project() {
        let data = tempfile::tempdir().expect("data");
        let project_path = tempfile::tempdir().expect("Project path");
        let foreign_default = tempfile::tempdir().expect("foreign default");
        let store = ProjectStore::open(data.path()).expect("Project store");
        let project = store
            .create_with_project_path(
                "Configured",
                None,
                project_path.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("configured Project");

        let resolved = validate_workspace_assignment_with(
            &store,
            Some(&project.id),
            None,
            |_| foreign_default.path().to_path_buf(),
            false,
        )
        .expect_err("confinement must not silently relocate project_path");
        assert!(matches!(
            resolved,
            ProjectWorkspaceValidationError::Invalid {
                code: "project_path_unavailable",
                ..
            }
        ));

        let resolved = validate_workspace_assignment_with(
            &store,
            Some(&project.id),
            None,
            |workspace| workspace,
            false,
        )
        .expect("Project path fallback");
        assert_eq!(
            resolved.as_deref(),
            Some(project_path.path().canonicalize().unwrap().as_path())
        );

        let legacy = store.create("Legacy", None).expect("legacy Project");
        let error = validate_workspace_assignment_with(
            &store,
            Some(&legacy.id),
            None,
            |workspace| workspace,
            false,
        )
        .expect_err("unconfigured Project must fail closed");
        assert!(matches!(
            error,
            ProjectWorkspaceValidationError::Invalid {
                code: "project_path_missing",
                ..
            }
        ));
    }

    #[cfg(unix)]
    #[test]
    fn assigned_omission_rejects_project_path_replaced_by_symlink() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().expect("root");
        let data = root.path().join("data");
        let project_path = root.path().join("project");
        let replacement = root.path().join("replacement");
        std::fs::create_dir_all(&project_path).expect("Project path");
        std::fs::create_dir_all(&replacement).expect("replacement");
        let store = ProjectStore::open(&data).expect("Project store");
        let project = store
            .create_with_project_path(
                "Configured",
                None,
                project_path.to_string_lossy(),
                Vec::new(),
            )
            .expect("configured Project");

        std::fs::remove_dir(&project_path).expect("remove original Project path");
        symlink(&replacement, &project_path).expect("replace Project path with symlink");

        let error = validate_workspace_assignment_with(
            &store,
            Some(&project.id),
            None,
            |workspace| workspace,
            false,
        )
        .expect_err("persisted Project path must not follow a replacement symlink");
        assert!(matches!(
            error,
            ProjectWorkspaceValidationError::Invalid {
                code: "project_path_unavailable",
                ..
            }
        ));
    }
}
