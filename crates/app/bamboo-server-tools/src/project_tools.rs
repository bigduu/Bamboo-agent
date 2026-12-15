//! Project-aware `Workspace` and `Project` tools.
//!
//! These are server overlays: they keep the framework Workspace semantics but
//! enrich every response with stable Project identity and enforce the global
//! workspace binding invariant after confinement has resolved the final path.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use bamboo_agent_core::{Session, Tool, ToolClass, ToolCtx, ToolError, ToolOutcome, ToolResult};
use bamboo_domain::{ProjectId, ProjectManifest, ProjectStatus, WorkspaceBinding};
use bamboo_engine::project_context::{
    ProjectContextResolver, SessionProjectIdentity, WorkspaceSource, WORKSPACE_SOURCE_METADATA_KEY,
};
use bamboo_engine::SessionRepository;
use bamboo_projects::{ProjectStore, ProjectStoreError};
use serde_json::{json, Value};

pub mod workspace_diagnostics;
mod workspace_io;
use tracing::Instrument;
use workspace_diagnostics::WorkspaceDiagnostic;

#[derive(Debug)]
enum EffectiveProjectWorkspaceError {
    Missing,
    Unavailable(String),
    WorkspaceInvalid { workspace: String, message: String },
}

fn canonical_project_path(
    project: &ProjectManifest,
    workspace_resolver: &bamboo_agent_core::workspace_state::WorkspaceResolver,
) -> Result<std::path::PathBuf, EffectiveProjectWorkspaceError> {
    let Some(configured) = project.project_path.as_deref() else {
        return Err(EffectiveProjectWorkspaceError::Missing);
    };
    let configured = std::path::PathBuf::from(configured);
    if !configured.is_dir() {
        return Err(EffectiveProjectWorkspaceError::Unavailable(
            bamboo_config::paths::path_to_display_string(&configured),
        ));
    }
    let canonical = configured.canonicalize().map_err(|error| {
        workspace_diagnostics::record_current_error("canonical_project_path", &error);
        EffectiveProjectWorkspaceError::Unavailable(bamboo_config::paths::path_to_display_string(
            &configured,
        ))
    })?;
    let confined = workspace_resolver.preview_workspace_path(canonical.clone());
    let confined = confined.canonicalize().map_err(|error| {
        workspace_diagnostics::record_current_error("confine_project_path", &error);
        EffectiveProjectWorkspaceError::Unavailable(bamboo_config::paths::path_to_display_string(
            &configured,
        ))
    })?;
    if canonical != configured || confined != canonical {
        return Err(EffectiveProjectWorkspaceError::Unavailable(
            bamboo_config::paths::path_to_display_string(&configured),
        ));
    }
    Ok(canonical)
}

fn effective_project_workspace(
    session: &Session,
    project: &ProjectManifest,
    workspace_resolver: &bamboo_agent_core::workspace_state::WorkspaceResolver,
) -> Result<(std::path::PathBuf, WorkspaceSource), EffectiveProjectWorkspaceError> {
    let persisted_source = session
        .metadata
        .get(WORKSPACE_SOURCE_METADATA_KEY)
        .map(String::as_str);
    if persisted_source == Some(WorkspaceSource::ProjectDefault.as_str()) {
        return canonical_project_path(project, workspace_resolver)
            .map(|workspace| (workspace, WorkspaceSource::ProjectDefault));
    }
    if let Some(workspace) = session.workspace_path_meta() {
        let workspace = std::path::PathBuf::from(workspace);
        let workspace = bamboo_engine::project_context::resolve_existing_workspace_with_resolver(
            &workspace,
            workspace_resolver,
        )
        .map_err(|error| match error {
            bamboo_engine::project_context::ProjectContextError::WorkspaceInvalid {
                workspace,
                message,
            } => EffectiveProjectWorkspaceError::WorkspaceInvalid { workspace, message },
            error => EffectiveProjectWorkspaceError::WorkspaceInvalid {
                workspace: bamboo_config::paths::path_to_display_string(&workspace),
                message: error.to_string(),
            },
        })?;
        let source = match persisted_source {
            Some("explicit") => WorkspaceSource::Explicit,
            Some("session") => WorkspaceSource::Session,
            _ => WorkspaceSource::Session,
        };
        return Ok((workspace, source));
    }
    canonical_project_path(project, workspace_resolver)
        .map(|workspace| (workspace, WorkspaceSource::ProjectDefault))
}

fn project_workspace_error(
    project: &ProjectManifest,
    error: EffectiveProjectWorkspaceError,
) -> Value {
    match error {
        EffectiveProjectWorkspaceError::Missing => json!({
            "code": "project_path_missing",
            "message": "Assigned Project has no configured project_path",
            "project_id": project.id,
        }),
        EffectiveProjectWorkspaceError::Unavailable(project_path) => json!({
            "code": "project_path_unavailable",
            "message": "Assigned Project path is unavailable",
            "project_id": project.id,
            "project_path": project_path,
        }),
        EffectiveProjectWorkspaceError::WorkspaceInvalid { workspace, message } => json!({
            "code": "workspace_invalid",
            "message": message,
            "project_id": project.id,
            "workspace": workspace,
        }),
    }
}

/// Read-only observation of an existing execution owner's scope fence.
///
/// Callers hold the Session persistence lock. An unavailable owner must return
/// an error, never an unblocked observation. This port creates no admission.
pub trait WorkspaceScopeGuard: Send + Sync {
    fn scope_change_is_blocked(&self, session_id: &str) -> Result<bool, ToolError>;
}

/// Host-owned preparation of one ordinary Workspace transaction.
///
/// This is not a permission or an execution lease. Implementations must retain
/// and revalidate the registered execution owner, and must prevent a new Native
/// bind from racing a preparation which initially observed no execution.
#[async_trait]
pub trait WorkspaceHandoffHook: Send + Sync {
    /// Acquire the Source write boundary before the caller's Session lock.
    async fn prepare(
        &self,
        session_id: &str,
    ) -> Result<Box<dyn PreparedWorkspaceHandoff>, ToolError>;
}

/// One non-cloneable, in-process Host transaction. No ToolResult can create it.
#[async_trait]
pub trait PreparedWorkspaceHandoff: Send {
    /// Log correlation only; this value never authorizes a scope transition.
    fn set_diagnostic_id(&mut self, _diagnostic_id: &str) {}

    /// Validate the actual locked Session and candidate; observe the old Actor
    /// revision and revoke old Source access before a potentially uncertain save.
    async fn before_write(
        &mut self,
        before: &Session,
        candidate: &Session,
    ) -> Result<(), ToolError>;

    /// Verify the committed canonical revision and publish a fresh Source only
    /// after durable save, cache and directory publication have all completed.
    /// Dropping after an uncertain write must not restore the old Source.
    async fn committed(&mut self, session: &Session) -> Result<(), ToolError>;
}

pub struct ProjectWorkspaceTool {
    sessions: SessionRepository,
    projects: Arc<ProjectStore>,
    workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    scope_guard: Option<Arc<dyn WorkspaceScopeGuard>>,
    handoff_hook: Option<Arc<dyn WorkspaceHandoffHook>>,
}

impl ProjectWorkspaceTool {
    pub fn new(sessions: SessionRepository, projects: Arc<ProjectStore>) -> Self {
        Self::new_with_workspace_resolver(
            sessions,
            projects,
            bamboo_agent_core::workspace_state::WorkspaceResolver::from_process_globals(),
        )
    }

    pub fn new_with_workspace_resolver(
        sessions: SessionRepository,
        projects: Arc<ProjectStore>,
        workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    ) -> Self {
        Self {
            sessions,
            projects,
            workspace_resolver,
            scope_guard: None,
            handoff_hook: None,
        }
    }

    pub fn with_scope_guard(mut self, guard: Arc<dyn WorkspaceScopeGuard>) -> Self {
        self.scope_guard = Some(guard);
        self
    }

    pub fn with_handoff_hook(mut self, hook: Arc<dyn WorkspaceHandoffHook>) -> Self {
        self.handoff_hook = Some(hook);
        self
    }

    async fn session_project(
        &self,
        session_id: &str,
        diagnostic: Option<&WorkspaceDiagnostic>,
    ) -> Result<(Option<Session>, Option<ProjectManifest>), ToolError> {
        let Some(session) = self.sessions.try_load(session_id).await.map_err(|error| {
            if let Some(log) = diagnostic {
                log.failure(&error);
            }
            ToolError::Execution(format!("failed to load Workspace session: {error}"))
        })?
        else {
            return Ok((None, None));
        };
        let Some(raw_project_id) = session.project_id_meta() else {
            return Ok((Some(session), None));
        };
        let project_id = raw_project_id
            .trim()
            .parse::<ProjectId>()
            .map_err(|error| {
                ToolError::Execution(format!(
                    "session carries an invalid assigned Project identity: {error}"
                ))
            })?;
        let projects = self.projects.clone();
        match workspace_io::run(move || projects.get(&project_id)).await? {
            Ok(project) => Ok((Some(session), Some(project))),
            Err(error) => {
                if let Some(log) = diagnostic {
                    log.failure(&error);
                }
                Err(ToolError::Execution(format!(
                    "assigned Project is unavailable; Workspace change refused: {error}"
                )))
            }
        }
    }

    async fn workspace_owner(
        &self,
        workspace: &str,
        project: Option<&ProjectManifest>,
        diagnostic: Option<&WorkspaceDiagnostic>,
    ) -> Result<Option<ProjectManifest>, ToolError> {
        let project_id = project.map(|p| p.id.clone());
        let projects = self.projects.clone();
        let workspace = workspace.to_string();
        workspace_io::run(move || {
            projects.workspace_owner_for_project(&workspace, project_id.as_ref())
        })
        .await?
        .map_err(|error| {
            if let Some(log) = diagnostic {
                log.failure(&error);
            }
            project_tool_error(error)
        })
    }

    fn response(
        &self,
        session_id: Option<&str>,
        workspace: &Path,
        project: Option<&ProjectManifest>,
        binding_status: &str,
        workspace_source: &str,
        relocated_from: Option<&Path>,
    ) -> Value {
        json!({
            "session_id": session_id,
            "project_id": project.map(|value| value.id.to_string()),
            "project_name": project.map(|value| value.name.clone()),
            "project_path": project.and_then(|value| value.project_path.clone()),
            "project_home": project.map(|value| {
                bamboo_config::paths::path_to_display_string(
                    &self.projects.paths().project_home(&value.id)
                )
            }),
            "workspace": bamboo_config::paths::path_to_display_string(workspace),
            "workspace_source": workspace_source,
            "binding_status": binding_status,
            "relocated_from": relocated_from.map(
                bamboo_config::paths::path_to_display_string
            ),
        })
    }
}

#[async_trait]
impl Tool for ProjectWorkspaceTool {
    fn name(&self) -> &str {
        "Workspace"
    }

    fn description(&self) -> &str {
        "Get or set the mutable session workspace while preserving Project identity. Returns structured Project/binding diagnostics."
    }

    fn classify(&self, args: &Value) -> ToolClass {
        if args
            .get("path")
            .and_then(Value::as_str)
            .is_some_and(|path| !path.trim().is_empty())
        {
            ToolClass::MUTATING_SERIAL
        } else {
            ToolClass::READONLY_PARALLEL
        }
    }

    fn parameters_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Workspace directory to set. Omit to inspect."
                }
            },
            "additionalProperties": false
        })
    }

    async fn invoke(&self, args: Value, ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
        let mutating = args
            .get("path")
            .and_then(Value::as_str)
            .is_some_and(|path| !path.trim().is_empty());
        if !mutating {
            return self.invoke_inner(args, ctx, None).await;
        }
        let diagnostic = WorkspaceDiagnostic::new(&ctx);
        let span = diagnostic.span();
        async { diagnostic.finish(self.invoke_inner(args, ctx, Some(&diagnostic)).await) }
            .instrument(span)
            .await
    }
}

impl ProjectWorkspaceTool {
    async fn invoke_inner(
        &self,
        args: Value,
        ctx: ToolCtx,
        diagnostic: Option<&WorkspaceDiagnostic>,
    ) -> Result<ToolOutcome, ToolError> {
        if let Some(log) = diagnostic {
            log.stage("read_canonical_scope");
        }
        let session_id = ctx.session_id();
        let (session, mut project) = match session_id {
            Some(id) => self.session_project(id, diagnostic).await?,
            None => (None, None),
        };
        let requested = args
            .get("path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|path| !path.is_empty());

        let (workspace, relocated_from, binding_status, workspace_source) = if let Some(requested) =
            requested
        {
            let session_id = session_id.ok_or_else(|| {
                ToolError::Execution(
                    "Workspace(set) requires a session_id in tool context".to_string(),
                )
            })?;
            if let Some(log) = diagnostic {
                log.stage("probe_destination");
            }
            let requested = requested.to_string();
            let path_project = project.clone();
            let path_resolver = self.workspace_resolver.clone();
            let path_session_id = session_id.to_string();
            let checked = workspace_io::run(move || -> Result<_, ToolError> {
                let requested_path = Path::new(&requested);
                let requested_path = if requested_path.is_absolute() {
                    requested_path.to_path_buf()
                } else {
                    let preferred = match (session.as_ref(), path_project.as_ref()) {
                        (Some(session), Some(project)) => Some(
                            effective_project_workspace(session, project, &path_resolver)
                                .map_err(|error| {
                                    ToolError::Execution(
                                        project_workspace_error(project, error).to_string(),
                                    )
                                })?
                                .0,
                        ),
                        _ => session
                            .as_ref()
                            .and_then(Session::workspace_path_meta)
                            .map(std::path::PathBuf::from),
                    };
                    let base = if path_project.is_some() {
                        preferred.ok_or_else(|| {
                            ToolError::Execution(
                                "assigned Project has no configured project_path".to_string(),
                            )
                        })?
                    } else {
                        path_resolver
                            .resolve_session_workspace_candidate(&path_session_id, preferred)
                            .unwrap_or_else(|| {
                                std::env::current_dir()
                                    .unwrap_or_else(|_| std::path::PathBuf::from("."))
                            })
                    };
                    base.join(requested_path)
                };
                Ok(workspace_io::check_directory(requested_path))
            })
            .await??
            .map_err(|error| {
                if let Some(log) = diagnostic {
                    log.failure(&error);
                }
                ToolError::Execution(format!("failed to canonicalize workspace: {error}"))
            })?;
            let canonical = match checked {
                workspace_io::DirectoryCheck::Missing(path) => {
                    return Ok(completed(
                        false,
                        json!({
                            "code": "workspace_not_found",
                            "message": format!("Path does not exist: {}", path.display())
                        }),
                    ));
                }
                workspace_io::DirectoryCheck::NotDirectory(path) => {
                    return Ok(completed(
                        false,
                        json!({
                            "code": "workspace_not_directory",
                            "message": format!("Path is not a directory: {}", path.display())
                        }),
                    ));
                }
                workspace_io::DirectoryCheck::Resolved(path) => path,
            };
            // Resolve confinement before checking the authoritative global
            // registry. No session state changes until this check passes.
            let resolver = self.workspace_resolver.clone();
            let canonical_for_confinement = canonical.clone();
            let final_path = workspace_io::run(move || {
                resolver.preview_workspace_path(canonical_for_confinement)
            })
            .await?;
            let final_display = bamboo_config::paths::path_to_display_string(&final_path);
            let owner = self
                .workspace_owner(&final_display, project.as_ref(), diagnostic)
                .await?;
            let _binding_status = match owner {
                Some(owner) if project.as_ref().map(|value| &value.id) == Some(&owner.id) => {
                    "registered"
                }
                Some(owner) => {
                    return Ok(completed(
                        false,
                        json!({
                            "code": "project_workspace_conflict",
                            "message": "The confinement-resolved workspace is registered to another Project",
                            "workspace": final_display,
                            "owner_project_id": owner.id,
                            "session_project_id": project.as_ref().map(|value| value.id.to_string()),
                            "relocated_from": (final_path != canonical).then(|| {
                                bamboo_config::paths::path_to_display_string(&canonical)
                            }),
                        }),
                    ));
                }
                None => "unregistered",
            };
            // Re-load and validate the durable authority while holding the same
            // per-session lock used by chat and Project reassignment. A cached
            // snapshot must never overwrite a concurrent message append or
            // publish a workspace under a Project identity that has changed.
            // Native calls may acquire this Session lock while they hold a
            // Source read boundary. Never take the locks in the opposite order.
            if let Some(log) = diagnostic {
                log.stage("prepare_source");
            }
            let mut handoff = match &self.handoff_hook {
                Some(hook) => Some(hook.prepare(session_id).await?),
                None => None,
            };
            if let (Some(handoff), Some(log)) = (handoff.as_mut(), diagnostic) {
                handoff.set_diagnostic_id(log.id());
            }
            if let Some(log) = diagnostic {
                log.stage("lock_session");
            }
            let persistence_guard = self.sessions.persistence().acquire_lock(session_id).await;
            if let Some(guard) = &self.scope_guard {
                if guard.scope_change_is_blocked(session_id)? {
                    return Ok(completed(
                        false,
                        json!({
                            "code": "session_project_running_conflict",
                            "message": "A Workflow is admitting, running, or draining; Workspace change refused",
                        }),
                    ));
                }
            }
            let mut authoritative = self
                .sessions
                .storage()
                .load_session(session_id)
                .await
                .map_err(|error| {
                    if let Some(log) = diagnostic {
                        log.failure(&error);
                    }
                    ToolError::Execution(format!(
                        "failed to reload Workspace session authority: {error}"
                    ))
                })?
                .ok_or_else(|| ToolError::Execution("session was not found".to_string()))?;
            let authoritative_project =
                match ProjectContextResolver::session_project_identity(&authoritative) {
                    SessionProjectIdentity::Assigned(project_id) => {
                        let projects = self.projects.clone();
                        Some(
                            workspace_io::run(move || projects.get(&project_id))
                                .await?
                                .map_err(|error| {
                                    if let Some(log) = diagnostic {
                                        log.failure(&error);
                                    }
                                    project_tool_error(error)
                                })?,
                        )
                    }
                    SessionProjectIdentity::Unassigned => None,
                    SessionProjectIdentity::Invalid { raw, message } => {
                        return Err(ToolError::Execution(format!(
                        "session carries an invalid assigned Project identity '{raw}': {message}"
                    )));
                    }
                };
            let authoritative_owner = self
                .workspace_owner(&final_display, authoritative_project.as_ref(), diagnostic)
                .await?;
            let authoritative_binding_status = match authoritative_owner {
                Some(owner)
                    if authoritative_project.as_ref().map(|value| &value.id) == Some(&owner.id) =>
                {
                    "registered"
                }
                Some(owner) => {
                    return Ok(completed(
                        false,
                        json!({
                            "code": "project_workspace_conflict",
                            "message": "The confinement-resolved workspace is registered to another Project",
                            "workspace": final_display,
                            "owner_project_id": owner.id,
                            "session_project_id": authoritative_project
                                .as_ref()
                                .map(|value| value.id.to_string()),
                            "relocated_from": (final_path != canonical).then(|| {
                                bamboo_config::paths::path_to_display_string(&canonical)
                            }),
                        }),
                    ));
                }
                None => "unregistered",
            };
            let before = authoritative.clone();
            let scope_changed = authoritative.workspace_path_meta().as_deref()
                != Some(final_display.as_str())
                || authoritative
                    .metadata
                    .get(WORKSPACE_SOURCE_METADATA_KEY)
                    .map(String::as_str)
                    != Some(WorkspaceSource::Explicit.as_str());
            if scope_changed {
                authoritative.metadata_version = authoritative
                    .metadata_version
                    .checked_add(1)
                    .ok_or_else(|| {
                        ToolError::Execution("Session metadata revision cannot advance".to_string())
                    })?;
                authoritative.updated_at = chrono::Utc::now();
            }
            authoritative.set_workspace_path_meta(final_display);
            authoritative.metadata.insert(
                bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
                bamboo_engine::project_context::WorkspaceSource::Explicit
                    .as_str()
                    .to_string(),
            );
            if let Some(log) = diagnostic {
                log.scopes(&before, &authoritative);
                log.stage("validate_owner_and_revoke_old_source");
            }
            if let Some(handoff) = handoff.as_mut() {
                handoff.before_write(&before, &authoritative).await?;
            }
            if let Some(log) = diagnostic {
                log.stage("durable_save");
            }
            self.sessions
                .storage()
                .save_session(&authoritative)
                .await
                .map_err(|error| {
                    if let Some(log) = diagnostic {
                        log.failure(&error);
                    }
                    ToolError::Execution(format!(
                        "failed to persist validated workspace before publication: {error}"
                    ))
                })?;
            if let Some(log) = diagnostic {
                log.stage("publish_cache");
            }
            self.sessions.cache().insert(
                session_id.to_string(),
                Arc::new(bamboo_engine::SessionSnapshot::new(authoritative.clone())),
            );
            project = authoritative_project;
            if let Some(log) = diagnostic {
                log.stage("publish_workspace_directory");
            }
            let stored = self.workspace_resolver.publish_resolved_workspace(
                session_id,
                final_path.clone(),
                bamboo_engine::project_context::WorkspaceSource::Explicit.as_str(),
            );
            if let Some(log) = diagnostic {
                log.stage("publish_source");
            }
            if let Some(handoff) = handoff.as_mut() {
                handoff.committed(&authoritative).await?;
            }
            if let Some(log) = diagnostic {
                log.stage("committed");
            }
            // Publish under the same lock as the durable save. A later writer
            // or Workflow admission must not observe an older registry scope.
            drop(persistence_guard);
            let relocated = (stored != canonical).then_some(canonical);
            (
                stored,
                relocated,
                authoritative_binding_status,
                bamboo_engine::project_context::WorkspaceSource::Explicit.as_str(),
            )
        } else {
            let (workspace, workspace_source) = if let Some(project) = project.as_ref() {
                let Some(session) = session.as_ref() else {
                    return Err(ToolError::Execution(
                        "assigned Project has no session context".to_string(),
                    ));
                };
                match effective_project_workspace(session, project, &self.workspace_resolver) {
                    Ok((workspace, source)) => (workspace, source.as_str()),
                    Err(error) => {
                        return Ok(completed(false, project_workspace_error(project, error)));
                    }
                }
            } else {
                let preferred = session
                    .as_ref()
                    .and_then(Session::workspace_path_meta)
                    .map(std::path::PathBuf::from);
                (
                    session_id
                        .and_then(|session_id| {
                            self.workspace_resolver
                                .resolve_session_workspace_candidate(session_id, preferred)
                        })
                        .unwrap_or_else(|| {
                            std::env::current_dir()
                                .unwrap_or_else(|_| std::path::PathBuf::from("."))
                        }),
                    "session",
                )
            };
            let workspace_display = bamboo_config::paths::path_to_display_string(&workspace);
            let owner = self
                .projects
                .workspace_owner_for_project(&workspace_display, project.as_ref().map(|p| &p.id))
                .map_err(project_tool_error)?;
            let binding_status = match owner {
                Some(owner) if project.as_ref().map(|project| &project.id) == Some(&owner.id) => {
                    "registered"
                }
                Some(owner) => {
                    return Ok(completed(
                        false,
                        json!({
                            "code": "project_workspace_conflict",
                            "message": "The current workspace is registered to another Project",
                            "workspace": workspace_display,
                            "owner_project_id": owner.id,
                            "session_project_id": project.as_ref().map(|value| value.id.to_string()),
                        }),
                    ));
                }
                None => "unregistered",
            };
            (workspace, None, binding_status, workspace_source)
        };
        Ok(completed(
            true,
            self.response(
                session_id,
                &workspace,
                project.as_ref(),
                binding_status,
                workspace_source,
                relocated_from.as_deref(),
            ),
        ))
    }
}

pub struct ProjectTool {
    sessions: SessionRepository,
    projects: Arc<ProjectStore>,
    workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    account_sink: Option<Arc<bamboo_engine::events::AccountEventSink>>,
}

impl ProjectTool {
    pub fn new(sessions: SessionRepository, projects: Arc<ProjectStore>) -> Self {
        Self::new_with_workspace_resolver(
            sessions,
            projects,
            bamboo_agent_core::workspace_state::WorkspaceResolver::from_process_globals(),
        )
    }

    pub fn new_with_workspace_resolver(
        sessions: SessionRepository,
        projects: Arc<ProjectStore>,
        workspace_resolver: bamboo_agent_core::workspace_state::WorkspaceResolver,
    ) -> Self {
        Self {
            sessions,
            projects,
            workspace_resolver,
            account_sink: None,
        }
    }

    pub fn with_account_sink(
        mut self,
        account_sink: Arc<bamboo_engine::events::AccountEventSink>,
    ) -> Self {
        self.account_sink = Some(account_sink);
        self
    }

    async fn current_project(
        &self,
        ctx: &ToolCtx,
    ) -> Result<(String, Session, ProjectManifest), ToolError> {
        let session_id = ctx.session_id().ok_or_else(|| {
            ToolError::Execution("Project requires a session_id in tool context".to_string())
        })?;
        let session = self
            .sessions
            .try_load(session_id)
            .await
            .map_err(|error| ToolError::Execution(format!("failed to load session: {error}")))?
            .ok_or_else(|| ToolError::Execution("session was not found".to_string()))?;
        let project_id = match ProjectContextResolver::session_project_identity(&session) {
            SessionProjectIdentity::Assigned(project_id) => project_id,
            SessionProjectIdentity::Unassigned => {
                return Err(ToolError::Execution(
                    "session is not assigned to a Project".to_string(),
                ));
            }
            SessionProjectIdentity::Invalid { raw, message } => {
                return Err(ToolError::Execution(format!(
                    "session carries an invalid assigned Project identity '{raw}': {message}"
                )));
            }
        };
        let project = self.projects.get(&project_id).map_err(project_tool_error)?;
        Ok((session_id.to_string(), session, project))
    }
}

#[async_trait]
impl Tool for ProjectTool {
    fn name(&self) -> &str {
        "Project"
    }

    fn description(&self) -> &str {
        "Inspect the current Project and shared resources, or explicitly bind/unbind workspaces using Project revision CAS."
    }

    fn classify(&self, args: &Value) -> ToolClass {
        match args.get("action").and_then(Value::as_str) {
            Some("inspect" | "list_resources") => ToolClass::READONLY_PARALLEL,
            _ => ToolClass::MUTATING_SERIAL,
        }
    }

    fn parameters_schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["inspect", "list_resources", "bind_workspace", "unbind_workspace"]
                },
                "path": {"type": "string"},
                "label": {"type": "string"},
                "git_common_dir": {"type": "string"},
                "expected_revision": {"type": "integer", "minimum": 1}
            },
            "required": ["action"],
            "additionalProperties": false
        })
    }

    async fn invoke(&self, args: Value, ctx: ToolCtx) -> Result<ToolOutcome, ToolError> {
        let (session_id, session, project) = self.current_project(&ctx).await?;
        let action = args
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError::InvalidArguments("action is required".to_string()))?;
        match action {
            "inspect" => {
                let summary = self
                    .projects
                    .resource_summary(&project.id)
                    .map_err(project_tool_error)?;
                let resource_revision = summary.resource_revision;
                let (workspace, workspace_source) =
                    match effective_project_workspace(&session, &project, &self.workspace_resolver)
                    {
                        Ok((workspace, source)) => (Some(workspace), source.as_str()),
                        Err(error) => {
                            return Ok(completed(false, project_workspace_error(&project, error)));
                        }
                    };
                let (binding_status, owner_project_id) = match workspace.as_deref() {
                    Some(workspace) => {
                        let display = bamboo_config::paths::path_to_display_string(workspace);
                        match self
                            .projects
                            .workspace_owner_for_project(&display, Some(&project.id))
                            .map_err(project_tool_error)?
                        {
                            Some(owner) if owner.id == project.id => ("registered", Some(owner.id)),
                            Some(owner) => ("owned_by_other_project", Some(owner.id)),
                            None => ("unregistered", None),
                        }
                    }
                    None => ("unavailable", None),
                };
                let project = project.into_public_view();
                Ok(completed(
                    true,
                    json!({
                        "session_id": session_id,
                        "project": project,
                        "project_path": project.project_path,
                        "project_home": bamboo_config::paths::path_to_display_string(
                            &self.projects.paths().project_home(&project.id)
                        ),
                        "resource_summary": summary,
                        "resource_revision": resource_revision,
                        "workspace": workspace.as_deref().map(
                            bamboo_config::paths::path_to_display_string
                        ),
                        "workspace_source": workspace_source,
                        "binding_status": binding_status,
                        "workspace_owner_project_id": owner_project_id,
                    }),
                ))
            }
            "list_resources" => {
                let summary = self
                    .projects
                    .resource_summary(&project.id)
                    .map_err(project_tool_error)?;
                Ok(completed(
                    true,
                    json!({
                        "session_id": session_id,
                        "project_id": project.id,
                        "resources": summary,
                    }),
                ))
            }
            "bind_workspace" | "unbind_workspace" => {
                if project.status != ProjectStatus::Active {
                    return Ok(completed(
                        false,
                        json!({
                            "code": "project_archived",
                            "message": "Archived Projects cannot change workspace bindings"
                        }),
                    ));
                }
                let path = args
                    .get("path")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| ToolError::InvalidArguments("path is required".to_string()))?;
                let expected = args
                    .get("expected_revision")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| {
                        ToolError::InvalidArguments(
                            "expected_revision is required for binding mutations".to_string(),
                        )
                    })?;
                let updated = if action == "bind_workspace" {
                    self.projects.bind_workspace(
                        &project.id,
                        expected,
                        WorkspaceBinding {
                            path: path.to_string(),
                            label: args
                                .get("label")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                            git_common_dir: args
                                .get("git_common_dir")
                                .and_then(Value::as_str)
                                .map(ToString::to_string),
                        },
                    )
                } else {
                    self.projects.unbind_workspace(&project.id, expected, path)
                };
                match updated {
                    Ok(updated) => {
                        if let Some(sink) = self.account_sink.as_ref() {
                            sink.record(
                                None,
                                &bamboo_agent_core::AgentEvent::ProjectUpdated {
                                    project_id: updated.id.to_string(),
                                    revision: updated.revision,
                                },
                            );
                        }
                        Ok(completed(
                            true,
                            json!({
                                "session_id": session_id,
                                "project_id": updated.id,
                                "revision": updated.revision,
                                "workspace_bindings": updated.workspace_bindings,
                            }),
                        ))
                    }
                    Err(ProjectStoreError::Conflict { expected, actual }) => Ok(completed(
                        false,
                        json!({
                            "code": "project_revision_conflict",
                            "message": "Project revision precondition failed",
                            "expected_revision": expected,
                            "actual_revision": actual,
                        }),
                    )),
                    Err(ProjectStoreError::ProjectPathUnbindConflict {
                        project_id,
                        project_path,
                    }) => Ok(completed(
                        false,
                        json!({
                            "code": "project_path_unbind_conflict",
                            "message": "Select another Project path before unbinding the current primary folder",
                            "project_id": project_id,
                            "project_path": project_path,
                        }),
                    )),
                    Err(error) => Ok(completed(
                        false,
                        json!({
                            "code": "project_binding_failed",
                            "message": error.to_string(),
                        }),
                    )),
                }
            }
            _ => Err(ToolError::InvalidArguments(format!(
                "unsupported Project action: {action}"
            ))),
        }
    }
}

fn project_tool_error(error: ProjectStoreError) -> ToolError {
    ToolError::Execution(format!("Project registry operation failed: {error}"))
}

fn completed(success: bool, value: Value) -> ToolOutcome {
    ToolOutcome::Completed(ToolResult {
        success,
        result: value.to_string(),
        display_preference: Some("Default".to_string()),
        images: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::time::Duration;

    use bamboo_agent_core::storage::Storage;
    use bamboo_agent_core::tools::ToolExecutionContext;
    use bamboo_agent_core::Session;
    use bamboo_domain::{ProjectSidebar, ProjectSidebarSection, ProjectSidebarSectionBinding};
    use bamboo_storage::LockedSessionStore;
    use tokio::sync::RwLock;

    #[derive(Default)]
    struct TestStorage {
        sessions: RwLock<HashMap<String, Session>>,
    }

    #[async_trait]
    impl Storage for TestStorage {
        async fn save_session(&self, session: &Session) -> std::io::Result<()> {
            self.sessions
                .write()
                .await
                .insert(session.id.clone(), session.clone());
            Ok(())
        }

        async fn load_session(&self, session_id: &str) -> std::io::Result<Option<Session>> {
            Ok(self.sessions.read().await.get(session_id).cloned())
        }

        async fn delete_session(&self, session_id: &str) -> std::io::Result<bool> {
            Ok(self.sessions.write().await.remove(session_id).is_some())
        }
    }

    fn context(session_id: &str, tool: &str) -> ToolCtx {
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(session_id),
            root_session_id: None,
            tool_call_id: tool,
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
        .to_tool_ctx()
    }

    async fn repository(session: Session) -> SessionRepository {
        let storage = Arc::new(TestStorage::default());
        storage.save_session(&session).await.unwrap();
        let storage: Arc<dyn Storage> = storage;
        SessionRepository::new(
            bamboo_engine::SessionCache::default(),
            storage.clone(),
            Arc::new(LockedSessionStore::new(storage)),
        )
    }

    fn result(outcome: ToolOutcome) -> ToolResult {
        let ToolOutcome::Completed(result) = outcome else {
            panic!("expected completed tool result")
        };
        result
    }

    #[tokio::test]
    async fn workspace_reports_registered_project_and_preserves_identity() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        let nested_workspace = workspace.join("linked-worktree-subdir");
        std::fs::create_dir_all(&nested_workspace).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store
            .create_with_project_path("Zenith", None, workspace.to_string_lossy(), Vec::new())
            .unwrap();
        store
            .create_with_project_path("Other", None, workspace.to_string_lossy(), Vec::new())
            .unwrap();
        let mut session = Session::new("session-1", "model");
        session.set_project_id_meta(project.id.to_string());
        let tool = ProjectWorkspaceTool::new(repository(session).await, store.clone());

        let output = result(
            tool.invoke(
                json!({"path": nested_workspace}),
                context("session-1", "Workspace"),
            )
            .await
            .unwrap(),
        );
        assert!(output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["project_id"], project.id.to_string());
        assert_eq!(value["project_name"], "Zenith");
        assert_eq!(
            value["project_path"],
            workspace.canonicalize().unwrap().to_string_lossy().as_ref()
        );
        assert_eq!(value["workspace_source"], "explicit");
        assert_eq!(value["binding_status"], "registered");
        assert!(value["project_home"]
            .as_str()
            .is_some_and(|path| path.ends_with(project.id.as_str())));
        assert!(value.get("relocated_from").is_some());
    }

    #[tokio::test]
    async fn workspace_get_tracks_project_default_after_project_path_cas_update() {
        let dir = tempfile::tempdir().unwrap();
        let project_path = dir.path().join("project");
        let moved_project_path = dir.path().join("project-moved");
        std::fs::create_dir_all(&project_path).unwrap();
        std::fs::create_dir_all(&moved_project_path).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store
            .create_with_project_path(
                "Project default",
                None,
                project_path.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let mut session = Session::new("workspace-project-default", "model");
        session.set_project_id_meta(project.id.to_string());
        session.set_workspace_path_meta(bamboo_config::paths::path_to_display_string(
            &project_path.canonicalize().unwrap(),
        ));
        session.metadata.insert(
            WORKSPACE_SOURCE_METADATA_KEY.to_string(),
            WorkspaceSource::ProjectDefault.as_str().to_string(),
        );
        let sessions = repository(session).await;
        let updated = store
            .update_with_project_path(
                &project.id,
                project.revision,
                moved_project_path.to_string_lossy().as_ref(),
                |_| Ok(()),
            )
            .unwrap();
        let tool = ProjectWorkspaceTool::new(sessions, store);

        let output = result(
            tool.invoke(json!({}), context("workspace-project-default", "Workspace"))
                .await
                .unwrap(),
        );
        assert!(output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(
            value["workspace"],
            moved_project_path
                .canonicalize()
                .unwrap()
                .to_string_lossy()
                .as_ref()
        );
        assert_eq!(value["workspace_source"], "project_default");
        assert_eq!(value["binding_status"], "registered");
        assert_eq!(value["project_path"], value["workspace"]);
        assert_eq!(value["project_path"], updated.project_path.unwrap());
    }

    #[tokio::test]
    async fn workspace_get_preserves_legacy_persisted_workspace_after_project_path_cas_update() {
        let dir = tempfile::tempdir().unwrap();
        let project_path = dir.path().join("project");
        let moved_project_path = dir.path().join("project-moved");
        std::fs::create_dir_all(&project_path).unwrap();
        std::fs::create_dir_all(&moved_project_path).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store
            .create_with_project_path(
                "Legacy persisted workspace",
                None,
                project_path.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let persisted_workspace =
            bamboo_config::paths::path_to_display_string(&project_path.canonicalize().unwrap());
        let mut session = Session::new("workspace-legacy-persisted", "model");
        session.set_project_id_meta(project.id.to_string());
        session.set_workspace_path_meta(persisted_workspace.clone());
        let sessions = repository(session).await;
        store
            .update_with_project_path(
                &project.id,
                project.revision,
                moved_project_path.to_string_lossy().as_ref(),
                |_| Ok(()),
            )
            .unwrap();
        let tool = ProjectWorkspaceTool::new(sessions, store);

        let output = result(
            tool.invoke(
                json!({}),
                context("workspace-legacy-persisted", "Workspace"),
            )
            .await
            .unwrap(),
        );
        assert!(output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["workspace"], persisted_workspace);
        assert_eq!(value["workspace_source"], "session");
        assert_eq!(value["binding_status"], "unregistered");
        assert_ne!(value["project_path"], value["workspace"]);
    }

    #[tokio::test]
    async fn workspace_get_rejects_deleted_persisted_workspace_like_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let project_path = dir.path().join("project");
        let persisted_workspace = dir.path().join("persisted-workspace");
        std::fs::create_dir_all(&project_path).unwrap();
        std::fs::create_dir_all(&persisted_workspace).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store
            .create_with_project_path(
                "Deleted persisted workspace",
                None,
                project_path.to_string_lossy(),
                vec![WorkspaceBinding {
                    path: persisted_workspace.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let mut session = Session::new("workspace-deleted-persisted", "model");
        session.set_project_id_meta(project.id.to_string());
        let persisted_display = bamboo_config::paths::path_to_display_string(
            &persisted_workspace.canonicalize().unwrap(),
        );
        session.set_workspace_path_meta(persisted_display.clone());
        session.metadata.insert(
            WORKSPACE_SOURCE_METADATA_KEY.to_string(),
            WorkspaceSource::Session.as_str().to_string(),
        );
        std::fs::remove_dir(&persisted_workspace).unwrap();
        let tool = ProjectWorkspaceTool::new(repository(session).await, store);

        let output = result(
            tool.invoke(
                json!({}),
                context("workspace-deleted-persisted", "Workspace"),
            )
            .await
            .unwrap(),
        );
        assert!(!output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["code"], "workspace_invalid");
        assert_eq!(value["workspace"], persisted_display);
    }

    #[tokio::test]
    async fn workspace_get_applies_the_instance_scoped_confinement_policy() {
        let dir = tempfile::tempdir().unwrap();
        let project_data = dir.path().join("project-data");
        let project_path = dir.path().join("project");
        let root = dir.path().join("instance-root");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&project_path).unwrap();
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let store = Arc::new(ProjectStore::open(&project_data).unwrap());
        let project = store
            .create_with_project_path(
                "Confined persisted workspace",
                None,
                project_path.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let mut session = Session::new("workspace-get-confined", "model");
        session.set_project_id_meta(project.id.to_string());
        session.set_workspace_path_meta(bamboo_config::paths::path_to_display_string(
            &outside.canonicalize().unwrap(),
        ));
        session.metadata.insert(
            WORKSPACE_SOURCE_METADATA_KEY.to_string(),
            WorkspaceSource::Session.as_str().to_string(),
        );
        let resolver = bamboo_agent_core::workspace_state::WorkspaceResolver::new(|| None, {
            let root = root.clone();
            move || bamboo_agent_core::workspace_state::WorkspaceRootConfig {
                root: root.clone(),
                confine: true,
            }
        });
        let tool = ProjectWorkspaceTool::new_with_workspace_resolver(
            repository(session).await,
            store,
            resolver,
        );

        let output = result(
            tool.invoke(json!({}), context("workspace-get-confined", "Workspace"))
                .await
                .unwrap(),
        );
        assert!(output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        let workspace = std::path::PathBuf::from(value["workspace"].as_str().unwrap());
        assert!(workspace.starts_with(root.canonicalize().unwrap()));
        assert_eq!(value["workspace_source"], "session");
    }

    #[tokio::test]
    async fn workspace_set_uses_the_instance_scoped_confinement_policy() {
        let dir = tempfile::tempdir().unwrap();
        let project_data = dir.path().join("project-data");
        let root = dir.path().join("instance-root");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&project_data).unwrap();
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let store = Arc::new(ProjectStore::open(&project_data).unwrap());
        let session = Session::new("instance-confined-workspace", "model");
        let resolver = bamboo_agent_core::workspace_state::WorkspaceResolver::new(|| None, {
            let root = root.clone();
            move || bamboo_agent_core::workspace_state::WorkspaceRootConfig {
                root: root.clone(),
                confine: true,
            }
        });
        let tool = ProjectWorkspaceTool::new_with_workspace_resolver(
            repository(session).await,
            store,
            resolver,
        );

        let output = result(
            tool.invoke(
                json!({"path": outside}),
                context("instance-confined-workspace", "Workspace"),
            )
            .await
            .unwrap(),
        );
        assert!(output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        let workspace = std::path::PathBuf::from(value["workspace"].as_str().unwrap());
        assert!(workspace.starts_with(root.canonicalize().unwrap()));
        assert_eq!(
            value["relocated_from"],
            outside.canonicalize().unwrap().to_string_lossy().as_ref()
        );
        assert_eq!(value["workspace_source"], "explicit");
        assert!(workspace.is_dir());
    }

    #[tokio::test]
    async fn workspace_conflict_is_checked_before_session_state_changes() {
        let dir = tempfile::tempdir().unwrap();
        let old_workspace = dir.path().join("old");
        let owned_workspace = dir.path().join("owned");
        let owned_nested = owned_workspace.join("nested");
        std::fs::create_dir_all(&old_workspace).unwrap();
        std::fs::create_dir_all(&owned_nested).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let owner = store
            .create_with_bindings(
                "Owner",
                None,
                vec![WorkspaceBinding {
                    path: owned_workspace.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let session_project = store.create("Other", None).unwrap();
        let mut session = Session::new("session-conflict", "model");
        session.set_project_id_meta(session_project.id.to_string());
        session.set_workspace_path_meta(old_workspace.to_string_lossy().into_owned());
        session.add_message(bamboo_agent_core::Message::system(format!(
            "base\n\n{}\nProject ID: {}\n{}\n\n{}\nWorkspace path: {}\n{}",
            bamboo_engine::context::PROJECT_CONTEXT_START_MARKER,
            session_project.id,
            bamboo_engine::context::PROJECT_CONTEXT_END_MARKER,
            bamboo_engine::context::WORKSPACE_CONTEXT_START_MARKER,
            old_workspace.display(),
            bamboo_engine::context::WORKSPACE_CONTEXT_END_MARKER,
        )));
        let original_prompt = session.messages[0].content.clone();
        bamboo_agent_core::workspace_state::set_workspace(
            &session.id,
            old_workspace.canonicalize().unwrap(),
        );
        let repository = repository(session.clone()).await;
        let tool = ProjectWorkspaceTool::new(repository.clone(), store);

        let output = result(
            tool.invoke(
                json!({"path": owned_nested}),
                context(&session.id, "Workspace"),
            )
            .await
            .unwrap(),
        );
        assert!(!output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["code"], "project_workspace_conflict");
        assert_eq!(value["owner_project_id"], owner.id.to_string());
        assert_eq!(
            bamboo_agent_core::workspace_state::get_workspace(&session.id),
            Some(old_workspace.canonicalize().unwrap())
        );
        let persisted = repository
            .try_load(&session.id)
            .await
            .unwrap()
            .expect("persisted session");
        assert_eq!(
            persisted.workspace_path_meta(),
            session.workspace_path_meta(),
            "conflict must not update session metadata"
        );
        assert_eq!(
            persisted.messages[0].content, original_prompt,
            "conflict must not update Project or Workspace prompt blocks"
        );
    }

    #[tokio::test]
    async fn workspace_set_preserves_messages_appended_after_the_cached_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let mut session = Session::new("workspace-stale-message", "model");
        session.add_message(bamboo_agent_core::Message::user("cached message"));
        let repository = repository(session.clone()).await;
        let tool = ProjectWorkspaceTool::new(repository.clone(), store);

        let mut durable = repository
            .storage()
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        durable.add_message(bamboo_agent_core::Message::assistant(
            "concurrently appended durable message",
            None,
        ));
        repository.storage().save_session(&durable).await.unwrap();

        let output = result(
            tool.invoke(
                json!({"path": workspace}),
                context(&session.id, "Workspace"),
            )
            .await
            .unwrap(),
        );
        assert!(output.success);
        let persisted = repository
            .storage()
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.messages.len(), 2);
        assert_eq!(
            persisted.messages[1].content,
            "concurrently appended durable message"
        );
    }

    #[tokio::test]
    async fn workspace_set_rechecks_durable_project_after_a_stale_cache_hit() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("owned");
        std::fs::create_dir_all(&workspace).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let owner = store
            .create_with_bindings(
                "Original owner",
                None,
                vec![WorkspaceBinding {
                    path: workspace.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let reassigned = store.create("Reassigned", None).unwrap();
        let mut session = Session::new("workspace-stale-project", "model");
        session.set_project_id_meta(owner.id.to_string());
        let repository = repository(session.clone()).await;
        let tool = ProjectWorkspaceTool::new(repository.clone(), store);

        let mut durable = repository
            .storage()
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        durable.set_project_id_meta(reassigned.id.to_string());
        repository.storage().save_session(&durable).await.unwrap();

        let output = result(
            tool.invoke(
                json!({"path": workspace}),
                context(&session.id, "Workspace"),
            )
            .await
            .unwrap(),
        );
        assert!(!output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["code"], "project_workspace_conflict");
        assert_eq!(value["session_project_id"], reassigned.id.to_string());
        let persisted = repository
            .storage()
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(reassigned.id.as_str())
        );
        assert!(persisted.workspace_path_meta().is_none());
        assert!(bamboo_agent_core::workspace_state::peek_workspace(&session.id).is_none());
    }

    #[tokio::test]
    async fn workspace_get_conflict_does_not_publish_persisted_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let safe_workspace = dir.path().join("safe");
        let foreign_workspace = dir.path().join("foreign");
        std::fs::create_dir_all(&safe_workspace).unwrap();
        std::fs::create_dir_all(&foreign_workspace).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let owner = store
            .create_with_bindings(
                "Owner",
                None,
                vec![WorkspaceBinding {
                    path: foreign_workspace.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let assigned = store.create("Assigned", None).unwrap();
        let mut session = Session::new("workspace-get-conflict", "model");
        session.set_project_id_meta(assigned.id.to_string());
        session.set_workspace_path_meta(foreign_workspace.to_string_lossy().into_owned());
        bamboo_agent_core::workspace_state::set_workspace(
            &session.id,
            safe_workspace.canonicalize().unwrap(),
        );
        let tool = ProjectWorkspaceTool::new(repository(session.clone()).await, store);

        let output = result(
            tool.invoke(json!({}), context(&session.id, "Workspace"))
                .await
                .unwrap(),
        );
        assert!(!output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["code"], "project_workspace_conflict");
        assert_eq!(value["owner_project_id"], owner.id.to_string());
        assert_eq!(
            bamboo_agent_core::workspace_state::get_workspace(&session.id),
            Some(safe_workspace.canonicalize().unwrap()),
            "GET must not publish the rejected persisted/default candidate"
        );
    }

    #[tokio::test]
    async fn invalid_or_missing_assigned_project_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        let original = dir.path().join("original");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&original).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());

        for (session_id, project_id) in [
            ("invalid-project", "../unsafe"),
            ("missing-project", "project-does-not-exist"),
        ] {
            let mut session = Session::new(session_id, "model");
            session
                .metadata
                .insert("project_id".to_string(), project_id.to_string());
            bamboo_agent_core::workspace_state::set_workspace(
                &session.id,
                original.canonicalize().unwrap(),
            );
            let tool = ProjectWorkspaceTool::new(repository(session.clone()).await, store.clone());
            let error = tool
                .invoke(
                    json!({"path": workspace}),
                    context(&session.id, "Workspace"),
                )
                .await
                .expect_err("corrupt assigned identity must fail closed");
            assert!(matches!(error, ToolError::Execution(_)));
            assert_eq!(
                bamboo_agent_core::workspace_state::get_workspace(&session.id),
                Some(original.canonicalize().unwrap())
            );
        }
    }

    #[tokio::test]
    async fn project_tool_uses_normalized_three_state_project_identity() {
        let dir = tempfile::tempdir().unwrap();
        let project_path = dir.path().join("normalized");
        std::fs::create_dir_all(&project_path).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store
            .create_with_project_path(
                "Normalized",
                None,
                project_path.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();

        let mut assigned = Session::new("project-tool-trimmed", "model");
        assigned
            .metadata
            .insert("project_id".to_string(), format!("  {}  ", project.id));
        let tool = ProjectTool::new(repository(assigned).await, store.clone());
        let output = result(
            tool.invoke(
                json!({"action": "inspect"}),
                context("project-tool-trimmed", "Project"),
            )
            .await
            .expect("trimmed assigned Project id must resolve"),
        );
        assert!(output.success);
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["project"]["id"], project.id.to_string());
        assert_eq!(
            value["project_path"],
            project_path
                .canonicalize()
                .unwrap()
                .to_string_lossy()
                .as_ref()
        );
        assert_eq!(value["workspace_source"], "project_default");

        let mut invalid = Session::new("project-tool-invalid", "model");
        invalid
            .metadata
            .insert("project_id".to_string(), " ../unsafe ".to_string());
        let tool = ProjectTool::new(repository(invalid).await, store);
        let error = tool
            .invoke(
                json!({"action": "inspect"}),
                context("project-tool-invalid", "Project"),
            )
            .await
            .expect_err("invalid Project identity must fail closed");
        assert!(
            matches!(error, ToolError::Execution(ref message) if message.contains("invalid assigned Project identity"))
        );
    }

    #[tokio::test]
    async fn project_inspect_reports_redacted_resources_and_workspace_binding_contract() {
        const SECTION: &str = "section:2d567c47-a081-4a8d-9c9e-246bce470c9f";
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store
            .create_with_bindings(
                "Inspect Contract",
                None,
                vec![WorkspaceBinding {
                    path: workspace.to_string_lossy().into_owned(),
                    label: Some("primary".to_string()),
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let secret = "TOP-SECRET-PROJECT-TOKEN";
        std::fs::write(
            store.paths().settings_path(&project.id),
            format!(r#"{{"api_key":"{secret}"}}"#),
        )
        .unwrap();
        let mut session = Session::new("project-inspect-contract", "model");
        session.set_project_id_meta(project.id.to_string());
        session.set_workspace_path_meta(workspace.to_string_lossy().into_owned());
        let project = store
            .update(&project.id, project.revision, |manifest| {
                manifest.sidebar = Some(ProjectSidebar {
                    sections: vec![ProjectSidebarSection {
                        id: SECTION.into(),
                        name: "Inspect".into(),
                        description: None,
                    }],
                    session_sections: [(session.id.clone(), Some(SECTION.into()))].into(),
                    hidden_legacy: false,
                });
                manifest.sidebar_section_bindings.insert(
                    session.id.clone(),
                    ProjectSidebarSectionBinding {
                        section_id: SECTION.into(),
                        root_birth_token: session.root_mode_birth_token(),
                    },
                );
                Ok(())
            })
            .unwrap();
        let tool = ProjectTool::new(repository(session).await, store);

        let output = result(
            tool.invoke(
                json!({"action": "inspect"}),
                context("project-inspect-contract", "Project"),
            )
            .await
            .unwrap(),
        );
        assert!(output.success);
        assert!(!output.result.contains(secret));
        assert!(!output.result.contains("api_key"));
        let value: Value = serde_json::from_str(&output.result).unwrap();
        assert_eq!(value["project"]["id"], project.id.to_string());
        assert_eq!(
            value["project"]["sidebar"]["session_sections"]["project-inspect-contract"],
            SECTION
        );
        assert!(value["project"].get("sidebar_section_bindings").is_none());
        assert_eq!(value["resource_revision"], project.resource_revision);
        assert_eq!(
            value["resource_summary"]["resource_revision"],
            project.resource_revision
        );
        assert_eq!(value["binding_status"], "registered");
        assert_eq!(value["workspace_owner_project_id"], project.id.to_string());
        assert_eq!(
            value["workspace"],
            workspace.canonicalize().unwrap().to_string_lossy().as_ref()
        );
        assert!(value["resource_summary"]["resources"].is_array());
    }

    #[tokio::test]
    async fn project_binding_uses_cas_and_publishes_change_feed_event() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = dir.path().join("bind");
        std::fs::create_dir_all(&workspace).unwrap();
        let store = Arc::new(ProjectStore::open(dir.path()).unwrap());
        let project = store.create("Project", None).unwrap();
        let mut session = Session::new("session-project-tool", "model");
        session.set_project_id_meta(project.id.to_string());
        let sink = bamboo_engine::events::AccountEventSink::new(dir.path().join("events")).unwrap();
        let mut events = sink.subscribe();
        let tool =
            ProjectTool::new(repository(session).await, store.clone()).with_account_sink(sink);

        let stale = result(
            tool.invoke(
                json!({
                    "action": "bind_workspace",
                    "path": workspace,
                    "expected_revision": project.revision + 1
                }),
                context("session-project-tool", "Project"),
            )
            .await
            .unwrap(),
        );
        assert!(!stale.success);
        assert_eq!(
            serde_json::from_str::<Value>(&stale.result).unwrap()["code"],
            "project_revision_conflict"
        );

        let success = result(
            tool.invoke(
                json!({
                    "action": "bind_workspace",
                    "path": workspace,
                    "expected_revision": project.revision
                }),
                context("session-project-tool", "Project"),
            )
            .await
            .unwrap(),
        );
        assert!(success.success);
        let event = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            &event.event,
            bamboo_agent_core::AgentEvent::ProjectUpdated { project_id, .. }
                if project_id == project.id.as_str()
        ));
    }
}
