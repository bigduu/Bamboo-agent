//! Adapter from the authoritative `bamboo-projects` store into the engine's
//! secret-free Project context seam.

use std::sync::Arc;

use async_trait::async_trait;
use bamboo_agent_core::storage::Storage;
use bamboo_domain::{ProjectId, ResultContext, Session, SessionKind};
use bamboo_engine::project_context::{
    ProjectContextError, ProjectContextSource, ProjectDescriptor, ProjectPromptDescriptions,
};
use bamboo_engine::session_app::execution_prep::ResolvedExecutionWorkspace;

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

fn workspace_conflict_response(
    workspace: &str,
    owner_project_id: &ProjectId,
    session_project_id: &str,
) -> actix_web::HttpResponse {
    actix_web::HttpResponse::Conflict().json(crate::error::api_error_body!(
        "project_workspace_conflict",
        "Workspace belongs to another Project",
        "workspace": workspace,
        "owner_project_id": owner_project_id,
        "session_project_id": session_project_id,
    ))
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
}

pub(crate) fn project_workspace_error_response(
    error: ProjectWorkspaceValidationError,
) -> Result<actix_web::HttpResponse, ProjectStoreError> {
    match error {
        ProjectWorkspaceValidationError::Invalid {
            code,
            workspace,
            message,
        } => {
            let mut response = if code.starts_with("project_path_") {
                actix_web::HttpResponse::Conflict()
            } else {
                actix_web::HttpResponse::BadRequest()
            };
            Ok(response.json(crate::error::api_error_body!(code, message, "workspace": workspace)))
        }
        ProjectWorkspaceValidationError::Conflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => Ok(workspace_conflict_response(
            &workspace,
            &owner_project_id,
            &session_project_id,
        )),
        ProjectWorkspaceValidationError::Store(ProjectStoreError::AmbiguousWorkspace(error)) => {
            Ok(workspace_ambiguity_response(error))
        }
        ProjectWorkspaceValidationError::Store(error) => Err(error),
    }
}

pub(crate) fn session_workspace_error_response(
    error: SessionWorkspaceValidationError,
) -> actix_web::HttpResponse {
    match error {
        SessionWorkspaceValidationError::Invalid { workspace, message } => {
            project_context_error_response(ProjectContextError::WorkspaceInvalid {
                workspace,
                message,
            })
        }
        SessionWorkspaceValidationError::Conflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => workspace_conflict_response(&workspace, &owner_project_id, &session_project_id),
        SessionWorkspaceValidationError::Unbound {
            workspace,
            session_project_id,
        } => actix_web::HttpResponse::Conflict().json(crate::error::api_error_body!(
            "project_workspace_unbound",
            "Workspace must be bound to the session Project before switching",
            "workspace": workspace,
            "session_project_id": session_project_id,
        )),
        SessionWorkspaceValidationError::ProjectArchived { project_id } => {
            actix_web::HttpResponse::Conflict().json(crate::error::api_error_body!(
                "project_archived",
                "Archived Projects cannot switch session workspaces",
                "project_id": project_id,
            ))
        }
        SessionWorkspaceValidationError::ProjectUnavailable { project_id } => {
            project_context_error_response(ProjectContextError::ProjectUnavailable { project_id })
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
    render_project_context_error(error, |error| {
        tracing::error!(%error, "failed to resolve Project context");
    })
}

pub(crate) fn render_project_context_error(
    error: ProjectContextError,
    log_failure: impl FnOnce(&ProjectContextError),
) -> actix_web::HttpResponse {
    match error {
        ProjectContextError::WorkspaceConflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => {
            workspace_conflict_response(&workspace, &owner_project_id, session_project_id.as_str())
        }
        ProjectContextError::AmbiguousWorkspace(error) => workspace_ambiguity_response(error),
        ProjectContextError::UnassignedWorkspaceConflict {
            workspace,
            owner_project_id,
        } => workspace_conflict_response(&workspace, &owner_project_id, "unassigned"),
        ProjectContextError::WorkspaceInvalid { workspace, message } => {
            actix_web::HttpResponse::BadRequest().json(crate::error::api_error_body!(
                "workspace_invalid",
                message,
                "workspace": workspace,
            ))
        }
        ProjectContextError::InvalidProjectIdentity { raw, message } => {
            actix_web::HttpResponse::BadRequest().json(crate::error::api_error_body!(
                "invalid_project_identity",
                format!("Session carries an invalid Project identity '{raw}': {message}"),
            ))
        }
        ProjectContextError::ProjectUnavailable { project_id } => {
            actix_web::HttpResponse::Conflict().json(crate::error::api_error_body!(
                "project_unavailable",
                "Assigned Project is unavailable",
                "project_id": project_id,
            ))
        }
        ProjectContextError::ProjectPathMissing { project_id } => {
            actix_web::HttpResponse::Conflict().json(crate::error::api_error_body!(
                "project_path_missing",
                "Assigned Project has no configured project_path",
                "project_id": project_id,
            ))
        }
        ProjectContextError::ProjectPathUnavailable {
            project_id,
            project_path,
            message,
        } => actix_web::HttpResponse::Conflict().json(crate::error::api_error_body!(
            "project_path_unavailable",
            message,
            "project_id": project_id,
            "project_path": project_path,
        )),
        error @ (ProjectContextError::Source(_) | ProjectContextError::IdentityMismatch { .. }) => {
            log_failure(&error);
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
    use bamboo_engine::project_context::ProjectContextResolver;
    ProjectContextResolver::checked_project_id(session, |raw, message| {
        crate::error::AppError::BadRequest(format!(
            "Session carries an invalid Project identity '{raw}': {message}"
        ))
    })
}

pub(crate) fn inherits_project_workspace(session: &Session) -> bool {
    use bamboo_engine::project_context::{WorkspaceSource, WORKSPACE_SOURCE_METADATA_KEY};
    session.raw_metadata(WORKSPACE_SOURCE_METADATA_KEY)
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

impl From<ProjectWorkspaceValidationError> for SessionWorkspaceValidationError {
    fn from(error: ProjectWorkspaceValidationError) -> Self {
        match error {
            ProjectWorkspaceValidationError::Invalid {
                workspace, message, ..
            } => Self::Invalid { workspace, message },
            ProjectWorkspaceValidationError::Conflict {
                workspace,
                owner_project_id,
                session_project_id,
            } => Self::Conflict {
                workspace,
                owner_project_id,
                session_project_id,
            },
            ProjectWorkspaceValidationError::Store(error) => Self::Store(error),
        }
    }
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
    let missing = || SessionWorkspaceValidationError::Invalid {
        workspace: requested_workspace.to_string(),
        message: "Workspace path must be a non-empty existing directory".to_string(),
    };
    if requested_workspace.is_empty() {
        return Err(missing());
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
    )?
    .ok_or_else(missing)?;

    // Recheck ownership after resolution. An assigned Session cannot switch to
    // an unregistered directory even when generic path validation would pass.
    let display = bamboo_config::paths::path_to_display_string(&final_workspace);
    let owner = store.workspace_owner_for_project(&display, session_project_id);
    let registered =
        check_workspace_owner(owner, &display, session_project_id, "workspace_invalid")?;
    if let (Some(project_id), false) = (session_project_id, registered) {
        return Err(SessionWorkspaceValidationError::Unbound {
            workspace: display,
            session_project_id: project_id.clone(),
        });
    }
    Ok(final_workspace)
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
    .ok_or_else(|| missing_project_path(project_path))
}

fn missing_project_path(path: &str) -> ProjectWorkspaceValidationError {
    ProjectWorkspaceValidationError::Invalid {
        code: "project_path_missing",
        workspace: path.to_owned(),
        message: "Project path must be a non-empty existing directory".to_owned(),
    }
}

fn validate_workspace_assignment_with(
    store: &ProjectStore,
    session_project_id: Option<&ProjectId>,
    requested_workspace: Option<&str>,
    resolve_workspace: impl FnOnce(std::path::PathBuf) -> std::path::PathBuf,
    explicit_is_project_path: bool,
) -> Result<Option<std::path::PathBuf>, ProjectWorkspaceValidationError> {
    let explicit_workspace = requested_workspace.and_then(bamboo_domain::trim_nonempty);
    if explicit_is_project_path && explicit_workspace.is_none() {
        return Err(missing_project_path(
            requested_workspace.unwrap_or_default(),
        ));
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
    let path_code = |code| {
        if is_project_default {
            "project_path_unavailable"
        } else {
            code
        }
    };
    let path_error = |code, detail: &str| {
        let kind = if is_project_default {
            "Project"
        } else {
            "Workspace"
        };
        ProjectWorkspaceValidationError::Invalid {
            code: path_code(code),
            workspace: requested_workspace.clone(),
            message: format!("{kind} path {detail}"),
        }
    };
    if !requested_path.exists() {
        return Err(path_error("workspace_not_found", "does not exist"));
    }
    if !requested_path.is_dir() {
        return Err(path_error("workspace_not_directory", "is not a directory"));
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
    let canonical = requested_path
        .canonicalize()
        .map_err(|_| path_error("workspace_invalid", "could not be canonicalized"))?;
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
    check_workspace_owner(
        ownership,
        &display,
        session_project_id,
        path_code("workspace_invalid"),
    )?;
    Ok(Some(final_workspace))
}

// False is an unregistered path, never an ownership conflict.
fn check_workspace_owner(
    ownership: Result<Option<bamboo_domain::ProjectManifest>, ProjectStoreError>,
    workspace: &str,
    session_project_id: Option<&ProjectId>,
    invalid_code: &'static str,
) -> Result<bool, ProjectWorkspaceValidationError> {
    match ownership {
        Ok(None) => Ok(false),
        Ok(Some(owner)) if session_project_id == Some(&owner.id) => Ok(true),
        Ok(Some(owner)) => Err(ProjectWorkspaceValidationError::Conflict {
            workspace: workspace.to_owned(),
            owner_project_id: owner.id,
            session_project_id: session_project_id
                .map_or_else(|| "unassigned".to_string(), ToString::to_string),
        }),
        Err(
            ProjectStoreError::Validation(message)
            | ProjectStoreError::InvalidPathComponent(message),
        ) => Err(ProjectWorkspaceValidationError::Invalid {
            code: invalid_code,
            workspace: workspace.to_owned(),
            message,
        }),
        Err(error) => Err(error.into()),
    }
}

pub struct ProjectStoreContextSource {
    storage: Option<Arc<dyn Storage>>,
    store: Arc<ProjectStore>,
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
            .map_err_text(ProjectContextError::Source)?;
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
        let owner = owner().map_err_text(ProjectContextError::Source)?;
        // Owner lookup reads the registry independently. Do not combine its
        // result with a manifest that changed during that read. Project CAS
        // revisions also make an archive/restore or resource-change ABA fail.
        let current = self
            .store
            .get(project_id)
            .map_err_text(ProjectContextError::Source)?;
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
            .map_err_text(ProjectContextError::Source)?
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
        let response =
            project_workspace_error_response(ProjectWorkspaceValidationError::Store(error))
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
            project_workspace_error_response(ProjectWorkspaceValidationError::Store(error)),
            Err(ProjectStoreError::Io(_))
        ));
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
                vec![bamboo_domain::WorkspaceBinding::path_only(
                    confined.path().to_string_lossy().into_owned(),
                )],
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

// Historical sessions retain their original access boundary.
