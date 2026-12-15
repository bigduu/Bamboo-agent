//! First-class Project registry HTTP API.
//!
//! Project manifests are authoritative, revisioned documents. Every mutation
//! uses optimistic CAS and emits a durable account change-feed event. Resource
//! responses are counts/revisions only and never include file contents,
//! environment values, headers, or credentials.

use crate::error::ResponseResult;

use std::collections::{BTreeMap, HashSet};
use std::io::{self, Write};
use std::path::Path;

use actix_web::{
    http::{header, StatusCode},
    web, HttpRequest, HttpResponse, HttpResponseBuilder, Result,
};
use bamboo_agent_core::AgentEvent;
use bamboo_domain::{
    LegacySessionProjectInput, ProjectId, ProjectManifest, ProjectSidebar, ProjectSidebarSection,
    ProjectSidebarSectionBinding, ProjectStatus, SessionKind, WorkspaceBinding,
};
use bamboo_projects::{
    canonicalize_workspace_path, plan_legacy_migration, resolve_git_common_dir, ProjectStoreError,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::app_state::AppState;

pub(crate) mod category_suggestion;

#[derive(Debug, Deserialize)]
pub struct CreateProjectRequest {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    /// Existing user source/work folder. New active Projects cannot be
    /// created without an authoritative default execution directory.
    pub project_path: String,
    #[serde(default)]
    pub workspace_bindings: Vec<WorkspaceBinding>,
}

/// Explicitly-present nullable string: absent leaves it unchanged, null clears it.
fn deserialize_nullable_string<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

fn deserialize_sidebar_snapshot<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<ProjectSidebarSnapshotRequest>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    ProjectSidebarSnapshotRequest::deserialize(deserializer).map(Some)
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ProjectSidebarSnapshotRequest {
    sections: Vec<ProjectSidebarSectionRequest>,
    session_sections: BTreeMap<String, Option<String>>,
    hidden_legacy: bool,
}

#[derive(Debug, Deserialize, Serialize)]
struct ProjectSidebarSectionRequest {
    id: String,
    name: String,
    #[serde(
        default,
        deserialize_with = "deserialize_nullable_string",
        skip_serializing_if = "Option::is_none"
    )]
    description: Option<Option<String>>,
}

impl ProjectSidebarSnapshotRequest {
    fn to_sidebar(&self, previous: Option<&ProjectSidebar>) -> ProjectSidebar {
        let sections = self
            .sections
            .iter()
            .map(|section| {
                // Older clients send complete snapshots without descriptions.
                let description = match &section.description {
                    Some(value) => value
                        .as_deref()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(str::to_owned),
                    None => previous
                        .and_then(|sidebar| {
                            sidebar.sections.iter().find(|old| old.id == section.id)
                        })
                        .and_then(|old| old.description.clone()),
                };
                ProjectSidebarSection {
                    id: section.id.clone(),
                    name: section.name.trim().to_string(),
                    description,
                }
            })
            .collect();
        ProjectSidebar {
            sections,
            session_sections: self.session_sections.clone(),
            hidden_legacy: self.hidden_legacy,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct PatchProjectRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_string")]
    pub description: Option<Option<String>>,
    /// Optional user-defined sidebar grouping. `null` removes the Project from
    /// its Section while an absent field leaves the current value unchanged.
    #[serde(default, deserialize_with = "deserialize_nullable_string")]
    pub section: Option<Option<String>>,
    /// Select a new authoritative Project folder using the same Project CAS
    /// revision as name/description updates.
    #[serde(default)]
    pub project_path: Option<String>,
    /// Default to a new Git worktree for user-started Project chats.
    #[serde(default)]
    pub new_chat_worktree: Option<bool>,
    /// Complete Project-owned sidebar snapshot. Explicit null is invalid;
    /// clearing the sidebar uses an empty snapshot, which remains durable.
    #[serde(default, deserialize_with = "deserialize_sidebar_snapshot")]
    pub sidebar: Option<ProjectSidebarSnapshotRequest>,
    /// One-time browser migration. It cannot overwrite an existing snapshot.
    #[serde(default, deserialize_with = "deserialize_sidebar_snapshot")]
    pub import_sidebar: Option<ProjectSidebarSnapshotRequest>,
}

// Bound incoming organization snapshots without imposing new read-time rules
// on already-persisted manifests or on the Project's total session history.
const MAX_SIDEBAR_SECTIONS: usize = 256;
const MAX_SIDEBAR_ASSIGNMENTS: usize = 10_000;
const MAX_SIDEBAR_JSON_BYTES: usize = 1024 * 1024;

struct SidebarByteBudget {
    remaining: usize,
}

impl Write for SidebarByteBudget {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("sidebar snapshot byte limit exceeded"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn sidebar_request_within_limits(sidebar: &ProjectSidebarSnapshotRequest) -> bool {
    if sidebar.sections.len() > MAX_SIDEBAR_SECTIONS
        || sidebar.session_sections.len() > MAX_SIDEBAR_ASSIGNMENTS
    {
        return false;
    }
    serde_json::to_writer(
        SidebarByteBudget {
            remaining: MAX_SIDEBAR_JSON_BYTES,
        },
        sidebar,
    )
    .is_ok()
}

fn clear_removed_sidebar_assignments(
    previous: Option<&ProjectSidebar>,
    assignments: &mut BTreeMap<String, Option<String>>,
    available: &HashSet<&str>,
) {
    for (id, target) in assignments {
        if target
            .as_deref()
            .is_some_and(|value| !available.contains(value))
            && previous.is_some_and(|old| old.session_sections.get(id) == Some(&*target))
        {
            *target = None;
        }
    }
}

fn apply_sidebar_snapshot(
    project: &mut ProjectManifest,
    requested: Option<ProjectSidebar>,
    importing: bool,
    valid_roots: &BTreeMap<String, Option<String>>,
) -> bamboo_projects::ProjectStoreResult<()> {
    if importing && project.sidebar.is_some() {
        return Err(ProjectStoreError::Validation(
            "Project sidebar has already been saved or imported".into(),
        ));
    }
    let previous = project.sidebar.as_ref();
    let replacing = requested.is_some();
    let Some(mut sidebar) = requested.or_else(|| previous.cloned()) else {
        return Ok(());
    };
    let mut available = sidebar
        .sections
        .iter()
        .map(|section| section.id.as_str())
        .collect::<HashSet<_>>();
    if project.section.is_some() && !sidebar.hidden_legacy {
        available.insert("legacy");
    }
    clear_removed_sidebar_assignments(previous, &mut sidebar.session_sections, &available);
    if importing {
        for target in sidebar.session_sections.values_mut() {
            if target
                .as_ref()
                .is_some_and(|target| !available.contains(target.as_str()))
            {
                *target = None;
            }
        }
        sidebar
            .session_sections
            .retain(|id, _| valid_roots.contains_key(id));
    } else if replacing {
        for (id, target) in &sidebar.session_sections {
            let old = previous.and_then(|previous| previous.session_sections.get(id));
            // Existing entries may outlive a deleted/reassigned root. Preserve
            // unchanged mappings and always permit an existing entry to clear.
            if old == Some(target) || (target.is_none() && old.is_some()) {
                continue;
            }
            if !valid_roots.contains_key(id) {
                return Err(ProjectStoreError::Validation(
                    "sidebar assignment requires an existing root session in this Project".into(),
                ));
            }
        }
    }
    bamboo_projects::validate_project_sidebar(&sidebar, project.section.as_deref())?;
    project.sidebar_section_bindings.retain(|id, binding| {
        sidebar.session_sections.get(id).and_then(Option::as_deref)
            == Some(binding.section_id.as_str())
    });
    for (id, birth_token) in valid_roots {
        let Some(root_birth_token) = birth_token else {
            continue;
        };
        if let Some(section_id) = sidebar
            .session_sections
            .get(id)
            .and_then(Option::as_ref)
            .filter(|section_id| section_id.as_str() != "legacy")
        {
            project.sidebar_section_bindings.insert(
                id.clone(),
                ProjectSidebarSectionBinding {
                    section_id: section_id.clone(),
                    root_birth_token: root_birth_token.clone(),
                },
            );
        }
    }
    project.sidebar = Some(sidebar);
    Ok(())
}

pub(crate) fn assign_managed_section(
    projects: &bamboo_projects::ProjectStore,
    project_id: &ProjectId,
    root: &bamboo_domain::Session,
    section_id: &str,
) -> Result<Option<u64>, ProjectStoreError> {
    if root.kind != SessionKind::Root
        || root.project_id_meta().as_deref() != Some(project_id.as_str())
    {
        return Err(ProjectStoreError::Validation(
            "Section requires a Root in this Project".into(),
        ));
    }
    let roots = BTreeMap::from([(root.id.clone(), Some(root.root_mode_birth_token()))]);
    let mut retried = false;
    loop {
        let project = projects.get(project_id)?;
        if project.status != ProjectStatus::Active {
            return Err(ProjectStoreError::Validation("Project is archived".into()));
        }
        let Some(mut sidebar) = project.sidebar else {
            return Err(ProjectStoreError::Validation(
                "Selected Project Section is unavailable".into(),
            ));
        };
        // Preserve a move already recorded by the user for this Session.
        if sidebar.session_sections.contains_key(&root.id) {
            return Ok(None);
        }
        if !sidebar
            .sections
            .iter()
            .any(|section| section.id == section_id)
        {
            return Err(ProjectStoreError::Validation(
                "Selected Project Section is unavailable".into(),
            ));
        }
        sidebar
            .session_sections
            .insert(root.id.clone(), Some(section_id.into()));
        match projects.update(project_id, project.revision, |manifest| {
            apply_sidebar_snapshot(manifest, Some(sidebar), false, &roots)
        }) {
            Ok(saved) => return Ok(Some(saved.revision)),
            Err(ProjectStoreError::Conflict { .. }) if !retried => retried = true,
            Err(error) => return Err(error),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WorkspaceMutationRequest {
    pub path: String,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub git_common_dir: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LegacyDryRunRequest {
    #[serde(default)]
    pub sessions: Vec<LegacySessionProjectInput>,
}

fn missing_legacy_evidence(input: &LegacySessionProjectInput) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if input.canonical_path.is_none() {
        fields.push("canonical_path");
    }
    if input.git_common_dir.is_none() {
        fields.push("git_common_dir");
    }
    fields
}

fn readable_canonical_workspace(workspace_path: &str) -> std::result::Result<String, String> {
    let canonical = canonicalize_workspace_path(Path::new(workspace_path))
        .map_err(|error| error.to_string())?;
    let metadata = std::fs::symlink_metadata(&canonical).map_err(|error| {
        format!(
            "canonical Workspace metadata is unavailable ({}): {error}",
            canonical
        )
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(format!(
            "canonical Workspace is not a plain directory ({canonical})"
        ));
    }
    let mut entries = std::fs::read_dir(&canonical).map_err(|error| {
        format!(
            "canonical Workspace is not readable ({}): {error}",
            canonical
        )
    })?;
    if let Some(entry) = entries.next() {
        entry.map_err(|error| {
            format!(
                "canonical Workspace is not readable ({}): {error}",
                canonical
            )
        })?;
    }
    Ok(canonical)
}

fn enrich_legacy_dry_run_sessions(
    inputs: &[LegacySessionProjectInput],
) -> (Vec<LegacySessionProjectInput>, Vec<String>) {
    let mut diagnostics = Vec::new();
    let sessions = inputs
        .iter()
        .cloned()
        .map(|mut input| {
            let missing = missing_legacy_evidence(&input);
            if missing.is_empty() {
                return input;
            }
            let Some(workspace_path) = input.workspace_path.as_deref() else {
                diagnostics.push(format!(
                    "session {} could not enrich {} because workspace_path is absent",
                    input.session_id,
                    missing.join(", ")
                ));
                return input;
            };
            let canonical_workspace = match readable_canonical_workspace(workspace_path) {
                Ok(canonical) => canonical,
                Err(error) => {
                    diagnostics.push(format!(
                        "session {} could not enrich {} from workspace_path: {error}",
                        input.session_id,
                        missing.join(", ")
                    ));
                    return input;
                }
            };

            if input.canonical_path.is_none() {
                input.canonical_path = Some(canonical_workspace.clone());
            }
            if input.git_common_dir.is_none() {
                match resolve_git_common_dir(Path::new(&canonical_workspace)) {
                    Ok(git_common_dir) => input.git_common_dir = git_common_dir,
                    Err(error) => diagnostics.push(format!(
                        "session {} could not enrich git_common_dir from workspace_path: {error}",
                        input.session_id
                    )),
                }
            }
            input
        })
        .collect();
    (sessions, diagnostics)
}

fn parse_if_match(req: &HttpRequest) -> ResponseResult<u64> {
    let Some(raw) = req.headers().get(actix_web::http::header::IF_MATCH) else {
        return Err(crate::error::json_error(
            StatusCode::PRECONDITION_REQUIRED,
            "If-Match with the current Project revision is required",
        )
        .into());
    };
    let value = raw
        .to_str()
        .ok()
        .map(str::trim)
        .and_then(|value| value.strip_prefix("W/").or(Some(value)))
        .map(|value| value.trim_matches('"'))
        .and_then(|value| value.parse::<u64>().ok());
    value.ok_or_else(|| {
        crate::error::json_error(
            StatusCode::BAD_REQUEST,
            "If-Match must be a Project revision integer or quoted ETag",
        )
        .into()
    })
}

fn parse_id(raw: &str) -> ResponseResult<ProjectId> {
    raw.parse::<ProjectId>()
        .map_err(|_| crate::error::json_error(StatusCode::BAD_REQUEST, "invalid Project id").into())
}

fn project_error(error: ProjectStoreError) -> HttpResponse {
    if let ProjectStoreError::NotArchived(project_id) = &error {
        return HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_not_archived",
                "message": "Project is not archived"
            },
            "project_id": project_id,
        }));
    }
    if let ProjectStoreError::ProjectPathUnbindConflict {
        project_id,
        project_path,
    } = &error
    {
        return HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_path_unbind_conflict",
                "message": "Select another Project path before unbinding the current primary folder"
            },
            "project_id": project_id,
            "project_path": project_path,
        }));
    }
    let (status, message) = match error {
        ProjectStoreError::AmbiguousWorkspace(error) => {
            return crate::project_context::workspace_ambiguity_response(error)
        }
        ProjectStoreError::NotFound(_) => (StatusCode::NOT_FOUND, error.to_string()),
        ProjectStoreError::Conflict { .. } => (StatusCode::PRECONDITION_FAILED, error.to_string()),
        ProjectStoreError::AlreadyExists(_)
        | ProjectStoreError::NotArchived(_)
        | ProjectStoreError::Validation(_)
        | ProjectStoreError::UnsupportedManifestSchema { .. }
        | ProjectStoreError::LegacyMigrationConflict { .. }
        | ProjectStoreError::InvalidPathComponent(_)
        | ProjectStoreError::ProjectPathUnbindConflict { .. } => {
            (StatusCode::CONFLICT, error.to_string())
        }
        ProjectStoreError::Io(ref cause) if cause.kind() == std::io::ErrorKind::WouldBlock => {
            return HttpResponse::ServiceUnavailable()
                .insert_header(("Retry-After", "1"))
                .json(serde_json::json!({"error": {
                    "type":"api_error", "code":"project_admission_busy",
                    "message":"The Project is finishing a Session operation. Retry shortly."
                }}));
        }
        ProjectStoreError::Io(_) | ProjectStoreError::Json(_) => {
            tracing::error!(%error, "Project registry operation failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Project registry operation failed".to_string(),
            )
        }
    };
    crate::error::json_error(status, message)
}

fn project_path_validation_error(
    error: crate::project_context::ProjectWorkspaceValidationError,
) -> HttpResponse {
    match error {
        crate::project_context::ProjectWorkspaceValidationError::Invalid {
            code,
            workspace,
            message,
        } => HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": code,
                "message": message
            },
            "project_path": workspace,
        })),
        crate::project_context::ProjectWorkspaceValidationError::Conflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_path_conflict",
                "message": "Project path belongs to another Project"
            },
            "project_path": workspace,
            "owner_project_id": owner_project_id,
            "project_id": session_project_id,
        })),
        crate::project_context::ProjectWorkspaceValidationError::Store(error) => {
            project_error(error)
        }
    }
}

fn with_etag(project: ProjectManifest, status: StatusCode) -> HttpResponse {
    HttpResponse::build(status)
        .insert_header((header::ETAG, format!("\"{}\"", project.revision)))
        .json(project.into_public_view())
}

fn project_read_response() -> HttpResponseBuilder {
    let mut response = HttpResponse::Ok();
    response
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .insert_header((header::VARY, "Origin, Cookie, Authorization"));
    response
}

#[derive(Serialize)]
struct ProjectReadView {
    #[serde(flatten)]
    project: ProjectManifest,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_manager_session_id: Option<uuid::Uuid>,
}

impl ProjectReadView {
    fn new(project: ProjectManifest, owner_read: bool) -> Self {
        Self {
            project_manager_session_id: project
                .project_manager
                .as_ref()
                .filter(|_| owner_read)
                .map(|manager| manager.session_id),
            project: project.into_public_view(),
        }
    }
}

#[derive(Serialize)]
struct ProjectListEntry {
    #[serde(flatten)]
    project: ProjectReadView,
    session_count: usize,
    last_activity_at: Option<DateTime<Utc>>,
}

pub async fn list_projects(
    state: web::Data<AppState>,
    request: HttpRequest,
) -> Result<HttpResponse> {
    let projects = match state.project_store.list() {
        Ok(projects) => projects,
        Err(error) => return Ok(project_error(error)),
    };
    let summaries = state
        .session_store
        .project_session_summaries(projects.iter().map(|project| &project.id))
        .await;
    let owner_read = super::tickets::user(&state, &request).await.is_ok();
    let projects: Vec<_> = projects
        .into_iter()
        .map(|project| {
            let summary = summaries
                .get(project.id.as_str())
                .copied()
                .unwrap_or_default();
            ProjectListEntry {
                project: ProjectReadView::new(project, owner_read),
                session_count: summary.session_count,
                last_activity_at: summary.last_activity_at,
            }
        })
        .collect();
    Ok(project_read_response().json(serde_json::json!({ "projects": projects })))
}

pub async fn create_project(
    state: web::Data<AppState>,
    request: web::Json<CreateProjectRequest>,
) -> Result<HttpResponse> {
    let project_path = match crate::project_context::validate_project_path_candidate_with_resolver(
        &state.project_store,
        None,
        &request.project_path,
        &state.workspace_resolver,
    ) {
        Ok(project_path) => bamboo_config::paths::path_to_display_string(&project_path),
        Err(error) => return Ok(project_path_validation_error(error)),
    };
    let mut bindings = request.workspace_bindings.clone();
    for binding in &mut bindings {
        binding.path = match crate::project_context::validate_project_path_candidate_with_resolver(
            &state.project_store,
            None,
            &binding.path,
            &state.workspace_resolver,
        ) {
            Ok(path) => bamboo_config::paths::path_to_display_string(&path),
            Err(error) => return Ok(project_path_validation_error(error)),
        };
    }
    let project = match state.project_store.create_with_project_path(
        request.name.clone(),
        request.description.clone(),
        project_path,
        bindings,
    ) {
        Ok(project) => project,
        Err(error) => return Ok(project_error(error)),
    };
    state.account_sink.record(
        None,
        &AgentEvent::ProjectCreated {
            project_id: project.id.to_string(),
            revision: project.revision,
        },
    );
    Ok(with_etag(project, StatusCode::CREATED))
}

pub async fn get_project(
    state: web::Data<AppState>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    match state.project_store.get(&id) {
        Ok(project) => {
            let owner_read = super::tickets::user(&state, &request).await.is_ok();
            Ok(project_read_response()
                .insert_header((header::ETAG, format!("\"{}\"", project.revision)))
                .json(ProjectReadView::new(project, owner_read)))
        }
        Err(error) => Ok(project_error(error)),
    }
}

pub async fn project_session_categories(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    if let Err(error) = state.project_store.get(&id) {
        return Ok(project_error(error));
    }

    #[derive(Serialize)]
    struct CategoryCount {
        name: String,
        session_count: usize,
    }
    let categories: Vec<_> = state
        .session_store
        .project_session_category_counts(&id)
        .await
        .into_iter()
        .map(|(name, session_count)| CategoryCount {
            name,
            session_count,
        })
        .collect();
    Ok(HttpResponse::Ok().json(serde_json::json!({ "categories": categories })))
}

pub async fn patch_project(
    state: web::Data<AppState>,
    path: web::Path<String>,
    http_request: HttpRequest,
    request: web::Json<PatchProjectRequest>,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    let expected = match parse_if_match(&http_request) {
        Ok(revision) => revision,
        Err(response) => return Ok(*response),
    };
    for sidebar in request
        .sidebar
        .as_ref()
        .into_iter()
        .chain(request.import_sidebar.as_ref())
    {
        if !sidebar_request_within_limits(sidebar) {
            return Ok(crate::error::json_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "Sidebar snapshots allow at most 256 sections, 10000 session mappings and 1 MiB of compact JSON",
            ));
        }
    }
    if request.sidebar.is_some() && request.import_sidebar.is_some() {
        return Ok(project_error(ProjectStoreError::Validation(
            "sidebar and import_sidebar are mutually exclusive".into(),
        )));
    }
    let requested_sidebar = request.sidebar.as_ref().or(request.import_sidebar.as_ref());
    let importing = request.import_sidebar.is_some();
    if requested_sidebar.is_some()
        && (request.name.is_some()
            || request.description.is_some()
            || request.section.is_some()
            || request.project_path.is_some()
            || request.new_chat_worktree.is_some())
    {
        return Ok(project_error(ProjectStoreError::Validation(
            "sidebar snapshots cannot be mixed with other Project metadata mutations".into(),
        )));
    }
    let mut valid_roots = BTreeMap::new();
    if let Some(sidebar) = requested_sidebar {
        let current = match state.project_store.get(&id) {
            Ok(current) => current,
            Err(error) => return Ok(project_error(error)),
        };
        if current.revision != expected {
            return Ok(project_error(ProjectStoreError::Conflict {
                expected,
                actual: current.revision,
            }));
        }
        if importing && current.sidebar.is_some() {
            return Ok(project_error(ProjectStoreError::Validation(
                "Project sidebar has already been saved or imported".into(),
            )));
        }
        for (session_id, target) in &sidebar.session_sections {
            if session_id.is_empty()
                || session_id.contains('/')
                || session_id.contains('\\')
                || session_id.contains("..")
                || session_id.chars().any(char::is_control)
            {
                return Ok(project_error(ProjectStoreError::Validation(
                    "invalid sidebar session id".into(),
                )));
            }
            let old = current
                .sidebar
                .as_ref()
                .and_then(|old| old.session_sections.get(session_id));
            if !importing && (old == Some(target) || (target.is_none() && old.is_some())) {
                continue;
            }
            // Read the durable control plane, never the paginated list or UI
            // cache. Normal reads use the lightweight sidecar; the storage
            // port retains its existing legacy main-history fallback.
            match state.storage.load_runtime_control_plane(session_id).await {
                Ok(Some(session))
                    if session.id == *session_id
                        && session.kind == SessionKind::Root
                        && session.parent_session_id.is_none()
                        && session.spawn_depth == 0
                        && (session.root_session_id.is_empty()
                            || session.root_session_id == session.id)
                        && session.project_id_meta().as_deref() == Some(id.as_str()) =>
                {
                    // Browser migration carries only IDs and may describe a
                    // previous Root. Only an explicit assignment binds a birth.
                    let birth_token = (!importing).then(|| session.root_mode_birth_token());
                    valid_roots.insert(session_id.clone(), birth_token);
                }
                Ok(_) => {}
                Err(error) => {
                    // An uncertain read must never turn a browser import into
                    // a durable empty snapshot and discard its only source.
                    return Ok(project_error(ProjectStoreError::Io(error)));
                }
            }
        }
    }
    let mutate = |project: &mut ProjectManifest| {
        if let Some(name) = request.name.as_ref() {
            project.name = name.clone();
        }
        if let Some(description) = request.description.as_ref() {
            project.description = description.clone();
        }
        if let Some(section) = request.section.as_ref() {
            project.section = section.as_ref().map(|value| value.trim().to_string());
        }
        if let Some(new_chat_worktree) = request.new_chat_worktree {
            project.new_chat_worktree = new_chat_worktree;
        }
        let sidebar = requested_sidebar.map(|request| request.to_sidebar(project.sidebar.as_ref()));
        apply_sidebar_snapshot(project, sidebar, importing, &valid_roots)?;
        Ok(())
    };
    let result = if let Some(project_path) = request.project_path.as_deref() {
        let project_path =
            match crate::project_context::validate_project_path_candidate_with_resolver(
                &state.project_store,
                Some(&id),
                project_path,
                &state.workspace_resolver,
            ) {
                Ok(project_path) => bamboo_config::paths::path_to_display_string(&project_path),
                Err(error) => return Ok(project_path_validation_error(error)),
            };
        state
            .project_store
            .update_with_project_path(&id, expected, &project_path, mutate)
    } else {
        state.project_store.update(&id, expected, mutate)
    };
    let project = match result {
        Ok(project) => project,
        Err(error) => return Ok(project_error(error)),
    };
    state.account_sink.record(
        None,
        &AgentEvent::ProjectUpdated {
            project_id: project.id.to_string(),
            revision: project.revision,
        },
    );
    Ok(with_etag(project, StatusCode::OK))
}

pub async fn bind_workspace(
    state: web::Data<AppState>,
    path: web::Path<String>,
    http_request: HttpRequest,
    request: web::Json<WorkspaceMutationRequest>,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    let expected = match parse_if_match(&http_request) {
        Ok(revision) => revision,
        Err(response) => return Ok(*response),
    };
    let workspace = match crate::project_context::validate_project_path_candidate_with_resolver(
        &state.project_store,
        Some(&id),
        &request.path,
        &state.workspace_resolver,
    ) {
        Ok(path) => bamboo_config::paths::path_to_display_string(&path),
        Err(error) => return Ok(project_path_validation_error(error)),
    };
    let project = match state.project_store.bind_workspace(
        &id,
        expected,
        WorkspaceBinding {
            path: workspace,
            label: request.label.clone(),
            git_common_dir: request.git_common_dir.clone(),
        },
    ) {
        Ok(project) => project,
        Err(error) => return Ok(project_error(error)),
    };
    state.account_sink.record(
        None,
        &AgentEvent::ProjectUpdated {
            project_id: project.id.to_string(),
            revision: project.revision,
        },
    );
    Ok(with_etag(project, StatusCode::OK))
}

pub async fn unbind_workspace(
    state: web::Data<AppState>,
    path: web::Path<String>,
    http_request: HttpRequest,
    request: web::Json<WorkspaceMutationRequest>,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    let expected = match parse_if_match(&http_request) {
        Ok(revision) => revision,
        Err(response) => return Ok(*response),
    };
    let project = match state
        .project_store
        .unbind_workspace(&id, expected, &request.path)
    {
        Ok(project) => project,
        Err(error) => return Ok(project_error(error)),
    };
    state.account_sink.record(
        None,
        &AgentEvent::ProjectUpdated {
            project_id: project.id.to_string(),
            revision: project.revision,
        },
    );
    Ok(with_etag(project, StatusCode::OK))
}

pub async fn project_resources(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    match state.project_store.resource_summary(&id) {
        Ok(summary) => Ok(HttpResponse::Ok().json(summary)),
        Err(error) => Ok(project_error(error)),
    }
}

pub async fn archive_project(
    state: web::Data<AppState>,
    path: web::Path<String>,
    http_request: HttpRequest,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    let expected = match parse_if_match(&http_request) {
        Ok(revision) => revision,
        Err(response) => return Ok(*response),
    };
    let project = match state.project_store.archive(&id, expected) {
        Ok(project) => project,
        Err(error) => return Ok(project_error(error)),
    };
    state.account_sink.record(
        None,
        &AgentEvent::ProjectArchived {
            project_id: project.id.to_string(),
            revision: project.revision,
        },
    );
    Ok(with_etag(project, StatusCode::OK))
}

pub async fn unarchive_project(
    state: web::Data<AppState>,
    path: web::Path<String>,
    http_request: HttpRequest,
) -> Result<HttpResponse> {
    let id = match parse_id(&path) {
        Ok(id) => id,
        Err(response) => return Ok(*response),
    };
    let expected = match parse_if_match(&http_request) {
        Ok(revision) => revision,
        Err(response) => return Ok(*response),
    };
    let project = match state.project_store.unarchive(&id, expected) {
        Ok(project) => project,
        Err(error) => return Ok(project_error(error)),
    };
    state.account_sink.record(
        None,
        &AgentEvent::ProjectUpdated {
            project_id: project.id.to_string(),
            revision: project.revision,
        },
    );
    Ok(with_etag(project, StatusCode::OK))
}

pub async fn legacy_dry_run(
    state: web::Data<AppState>,
    request: web::Json<LegacyDryRunRequest>,
) -> Result<HttpResponse> {
    let projects = match state.project_store.list() {
        Ok(projects) => projects,
        Err(error) => return Ok(project_error(error)),
    };
    let (sessions, diagnostics) = enrich_legacy_dry_run_sessions(&request.sessions);
    let mut report = plan_legacy_migration(&sessions, &projects);
    report.diagnostics.extend(diagnostics);
    Ok(HttpResponse::Ok().json(report))
}

pub fn is_active(project: &ProjectManifest) -> bool {
    project.status == ProjectStatus::Active
}

#[cfg(test)]
#[path = "projects/sidebar_tests.rs"]
mod sidebar_tests;

#[cfg(test)]
#[path = "projects/summary_tests.rs"]
mod summary_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::process::Command;

    use actix_web::{http::header, test, App};
    use bamboo_domain::{LegacyProjectDryRunReport, LegacyProjectMatchBasis};
    use serde_json::Value;

    async fn app_state() -> (tempfile::TempDir, web::Data<AppState>) {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path().to_path_buf())
            .await
            .expect("test AppState");
        (dir, web::Data::new(state))
    }

    fn run_git(cwd: &Path, args: &[&str]) {
        let output = Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_COMMON_DIR")
            .output()
            .expect("git must be installed for migration dry-run tests");
        assert!(
            output.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn initialize_git_repository(root: &Path) {
        std::fs::create_dir_all(root).unwrap();
        run_git(root, &["init", "-q"]);
        run_git(
            root,
            &["config", "user.email", "legacy-dry-run@example.test"],
        );
        run_git(root, &["config", "user.name", "Legacy Dry Run Test"]);
        run_git(root, &["config", "commit.gpgsign", "false"]);
        std::fs::write(root.join("README.md"), "legacy dry-run\n").unwrap();
        run_git(root, &["add", "README.md"]);
        run_git(root, &["commit", "-q", "-m", "initial"]);
    }

    macro_rules! project_app {
        ($state:expr) => {
            App::new()
                .app_data($state)
                .route("/projects", web::get().to(list_projects))
                .route("/projects", web::post().to(create_project))
                .route("/projects/{id}", web::get().to(get_project))
                .route("/projects/{id}", web::patch().to(patch_project))
                .route("/projects/{id}/workspaces", web::post().to(bind_workspace))
                .route(
                    "/projects/{id}/workspaces",
                    web::delete().to(unbind_workspace),
                )
                .route("/projects/{id}/resources", web::get().to(project_resources))
                .route("/projects/{id}/archive", web::post().to(archive_project))
                .route(
                    "/projects/{id}/unarchive",
                    web::post().to(unarchive_project),
                )
                .route(
                    "/projects/migrations/legacy/dry-run",
                    web::post().to(legacy_dry_run),
                )
        };
    }

    #[actix_web::test]
    async fn create_project_rejects_unavailable_path_without_registry_side_effects() {
        let (dir, state) = app_state().await;
        let app = test::init_service(project_app!(state.clone())).await;
        let missing = dir.path().join("missing-project");

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects")
                .set_json(serde_json::json!({
                    "name": "Must not persist",
                    "project_path": missing
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(
            body["error"]["code"], "project_path_unavailable",
            "unexpected response: {body}"
        );
        assert!(state.project_store.list().unwrap().is_empty());
    }

    #[actix_web::test]
    async fn shared_project_paths_accept_exact_roots_and_reject_nested_registration() {
        let (dir, state) = app_state().await;
        let app = test::init_service(project_app!(state.clone())).await;
        let root = dir.path().join("shared");
        let child = root.join("nested");
        std::fs::create_dir_all(&child).unwrap();
        for name in ["Alpha", "Beta"] {
            let response = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/projects")
                    .set_json(serde_json::json!({"name": name, "project_path": root}))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::CREATED);
        }
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects")
                .set_json(serde_json::json!({"name":"Nested","project_path":child}))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "project_path_conflict");
        assert!(body.get("candidate_project_ids").is_none());
        assert_eq!(state.project_store.list().unwrap().len(), 2);
    }

    #[actix_web::test]
    async fn project_routes_enforce_etag_cas_and_keep_identity_stable() {
        let (dir, state) = app_state().await;
        let mut feed = state.account_sink.subscribe();
        let app = test::init_service(project_app!(state.clone())).await;
        let project_path = dir.path().join("zenith");
        std::fs::create_dir_all(&project_path).unwrap();

        let create = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects")
                .set_json(serde_json::json!({
                    "name": "Zenith",
                    "description": "first",
                    "project_path": project_path
                }))
                .to_request(),
        )
        .await;
        assert_eq!(create.status(), StatusCode::CREATED);
        assert_eq!(create.headers().get(header::ETAG).unwrap(), "\"1\"");
        let created: ProjectManifest = test::read_body_json(create).await;
        assert!(!created.new_chat_worktree);
        assert_eq!(
            created.project_path.as_deref(),
            Some(
                project_path
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .as_ref()
            )
        );
        assert_eq!(
            created.project_path_status,
            bamboo_domain::ProjectPathStatus::Configured
        );
        let home = state.project_store.paths().project_home(&created.id);
        assert!(home.ends_with(created.id.as_str()));
        let event = tokio::time::timeout(std::time::Duration::from_secs(1), feed.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            &event.event,
            AgentEvent::ProjectCreated { project_id, .. } if project_id == created.id.as_str()
        ));

        let missing_precondition = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", created.id))
                .set_json(serde_json::json!({"name":"Renamed"}))
                .to_request(),
        )
        .await;
        assert_eq!(
            missing_precondition.status(),
            StatusCode::PRECONDITION_REQUIRED
        );

        let stale = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", created.id))
                .insert_header((header::IF_MATCH, "\"9\""))
                .set_json(serde_json::json!({"name":"Renamed"}))
                .to_request(),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);

        let patched = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", created.id))
                .insert_header((header::IF_MATCH, "\"1\""))
                .set_json(serde_json::json!({
                    "name": "Renamed",
                    "section": "Development",
                    "new_chat_worktree": true
                }))
                .to_request(),
        )
        .await;
        assert_eq!(patched.status(), StatusCode::OK);
        assert_eq!(patched.headers().get(header::ETAG).unwrap(), "\"2\"");
        let renamed: ProjectManifest = test::read_body_json(patched).await;
        assert_eq!(renamed.id, created.id);
        assert_eq!(renamed.name, "Renamed");
        assert_eq!(renamed.section.as_deref(), Some("Development"));
        assert!(renamed.new_chat_worktree);
        assert_eq!(state.project_store.paths().project_home(&renamed.id), home);
        let updated_event = tokio::time::timeout(std::time::Duration::from_secs(1), feed.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            &updated_event.event,
            AgentEvent::ProjectUpdated { project_id, .. } if project_id == renamed.id.as_str()
        ));

        let moved_project_path = dir.path().join("zenith-moved");
        std::fs::create_dir_all(&moved_project_path).unwrap();
        let moved = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", renamed.id))
                .insert_header((header::IF_MATCH, "\"2\""))
                .set_json(serde_json::json!({"project_path": moved_project_path}))
                .to_request(),
        )
        .await;
        assert_eq!(moved.status(), StatusCode::OK);
        assert_eq!(moved.headers().get(header::ETAG).unwrap(), "\"3\"");
        let moved: ProjectManifest = test::read_body_json(moved).await;
        assert_eq!(moved.id, created.id);
        assert!(moved.new_chat_worktree);
        assert_eq!(
            moved.project_path.as_deref(),
            Some(
                moved_project_path
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .as_ref()
            )
        );
        let path_updated_event =
            tokio::time::timeout(std::time::Duration::from_secs(1), feed.recv())
                .await
                .unwrap()
                .unwrap();
        assert!(matches!(
            &path_updated_event.event,
            AgentEvent::ProjectUpdated {
                project_id,
                revision: 3,
            } if project_id == renamed.id.as_str()
        ));

        let primary_unbind = test::call_service(
            &app,
            test::TestRequest::delete()
                .uri(&format!("/projects/{}/workspaces", renamed.id))
                .insert_header((header::IF_MATCH, "\"3\""))
                .set_json(serde_json::json!({"path": moved_project_path}))
                .to_request(),
        )
        .await;
        assert_eq!(primary_unbind.status(), StatusCode::CONFLICT);
        let primary_unbind: Value = test::read_body_json(primary_unbind).await;
        assert_eq!(
            primary_unbind["error"]["code"],
            "project_path_unbind_conflict"
        );
        assert_eq!(
            state.project_store.get(&renamed.id).unwrap().project_path,
            moved.project_path
        );

        let listed =
            test::call_service(&app, test::TestRequest::get().uri("/projects").to_request()).await;
        assert_eq!(listed.status(), StatusCode::OK);
        let listed: Value = test::read_body_json(listed).await;
        assert_eq!(listed["projects"][0]["id"], renamed.id.to_string());
        assert_eq!(listed["projects"][0]["project_path_status"], "configured");
        assert_eq!(listed["projects"][0]["section"], "Development");
        assert_eq!(listed["projects"][0]["new_chat_worktree"], true);

        // Resource API returns only counts/revisions; file contents and secret
        // values never cross the contract.
        let commands = home.join("commands");
        std::fs::create_dir_all(&commands).unwrap();
        std::fs::write(commands.join("private.md"), "TOP-SECRET-VALUE").unwrap();
        let resources = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/projects/{}/resources", renamed.id))
                .to_request(),
        )
        .await;
        assert_eq!(resources.status(), StatusCode::OK);
        let body = test::read_body(resources).await;
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(!body.contains("TOP-SECRET-VALUE"));
        assert!(body.contains("resource_revision"));

        let before_external_write = state.project_store.get(&renamed.id).unwrap().revision;
        std::fs::write(
            commands.join("independent.md"),
            "independent external change",
        )
        .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let current = state.project_store.get(&renamed.id).unwrap().revision;
            if current > before_external_write {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "an external resource write must advance revision"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        let archive_revision = state.project_store.get(&renamed.id).unwrap().revision;
        let archive = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/archive", renamed.id))
                .insert_header((header::IF_MATCH, format!("\"{archive_revision}\"")))
                .to_request(),
        )
        .await;
        assert_eq!(archive.status(), StatusCode::OK);
        let archived: ProjectManifest = test::read_body_json(archive).await;
        assert_eq!(archived.status, ProjectStatus::Archived);
        loop {
            let event = tokio::time::timeout(std::time::Duration::from_secs(1), feed.recv())
                .await
                .unwrap()
                .unwrap();
            if matches!(
                &event.event,
                AgentEvent::ProjectArchived { project_id, .. }
                    if project_id == archived.id.as_str()
            ) {
                break;
            }
        }

        let dry_run = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects/migrations/legacy/dry-run")
                .set_json(serde_json::json!({"sessions":[]}))
                .to_request(),
        )
        .await;
        assert_eq!(dry_run.status(), StatusCode::OK);
        drop(dir);
    }

    #[actix_web::test]
    async fn project_section_patch_is_nullable_trimmed_and_revisioned() {
        let (dir, state) = app_state().await;
        let project_path = dir.path().join("sectioned-project");
        std::fs::create_dir_all(&project_path).unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Sectioned",
                None,
                project_path.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let app = test::init_service(project_app!(state.clone())).await;

        let sectioned = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", project.id))
                .insert_header((header::IF_MATCH, "\"1\""))
                .set_json(serde_json::json!({"section": "  Development  "}))
                .to_request(),
        )
        .await;
        assert_eq!(sectioned.status(), StatusCode::OK);
        let sectioned: ProjectManifest = test::read_body_json(sectioned).await;
        assert_eq!(sectioned.section.as_deref(), Some("Development"));
        assert_eq!(sectioned.revision, 2);

        let renamed = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", project.id))
                .insert_header((header::IF_MATCH, "\"2\""))
                .set_json(serde_json::json!({"name": "Still sectioned"}))
                .to_request(),
        )
        .await;
        assert_eq!(renamed.status(), StatusCode::OK);
        let renamed: ProjectManifest = test::read_body_json(renamed).await;
        assert_eq!(renamed.section.as_deref(), Some("Development"));
        assert_eq!(renamed.revision, 3);

        let cleared = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", project.id))
                .insert_header((header::IF_MATCH, "\"3\""))
                .set_json(serde_json::json!({"section": null}))
                .to_request(),
        )
        .await;
        assert_eq!(cleared.status(), StatusCode::OK);
        let cleared: ProjectManifest = test::read_body_json(cleared).await;
        assert!(cleared.section.is_none());
        assert_eq!(cleared.revision, 4);

        let invalid = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/projects/{}", project.id))
                .insert_header((header::IF_MATCH, "\"4\""))
                .set_json(serde_json::json!({"section": "line\nbreak"}))
                .to_request(),
        )
        .await;
        assert_eq!(invalid.status(), StatusCode::CONFLICT);
        assert_eq!(state.project_store.get(&project.id).unwrap().revision, 4);
    }

    #[actix_web::test]
    async fn legacy_dry_run_enriches_exact_match_without_persisting() {
        let (dir, state) = app_state().await;
        let workspace = dir.path().join("exact-workspace");
        let alias_child = workspace.join("alias");
        std::fs::create_dir_all(&alias_child).unwrap();
        let project = state
            .project_store
            .create_with_project_path("Exact match", None, workspace.to_string_lossy(), Vec::new())
            .unwrap();
        let before = state.project_store.get(&project.id).unwrap();
        let manifest_path = state.project_store.paths().manifest_path(&project.id);
        let index_path = state.project_store.paths().index_path();
        let manifest_bytes = std::fs::read(&manifest_path).unwrap();
        let index_bytes = std::fs::read(&index_path).unwrap();
        let app = test::init_service(project_app!(state.clone())).await;

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects/migrations/legacy/dry-run")
                .set_json(serde_json::json!({
                    "sessions": [{
                        "session_id": "canonical-exact",
                        "workspace_path": alias_child.join("..")
                    }]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let report: LegacyProjectDryRunReport = test::read_body_json(response).await;
        assert_eq!(report.assignments.len(), 1);
        assert_eq!(report.assignments[0].session_id, "canonical-exact");
        assert_eq!(report.assignments[0].project_id, project.id);
        assert_eq!(
            report.assignments[0].basis,
            LegacyProjectMatchBasis::ExactCanonicalBinding
        );
        assert!(report.suggestions.is_empty());
        assert!(report.unassigned.is_empty());

        assert_eq!(state.project_store.get(&project.id).unwrap(), before);
        assert_eq!(std::fs::read(manifest_path).unwrap(), manifest_bytes);
        assert_eq!(std::fs::read(index_path).unwrap(), index_bytes);
    }

    #[actix_web::test]
    async fn legacy_dry_run_matches_linked_worktree_by_derived_git_common_dir() {
        let (dir, state) = app_state().await;
        let repository = dir.path().join("main-repository");
        let linked_worktree = dir.path().join("linked-worktree");
        initialize_git_repository(&repository);
        let linked_arg = linked_worktree.to_string_lossy().into_owned();
        run_git(
            &repository,
            &["worktree", "add", "-q", "-b", "linked-match", &linked_arg],
        );
        let project = state
            .project_store
            .create_with_project_path("Git match", None, repository.to_string_lossy(), Vec::new())
            .unwrap();
        let app = test::init_service(project_app!(state.clone())).await;

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects/migrations/legacy/dry-run")
                .set_json(serde_json::json!({
                    "sessions": [{
                        "session_id": "linked-session",
                        "workspace_path": linked_worktree
                    }]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let report: LegacyProjectDryRunReport = test::read_body_json(response).await;
        assert_eq!(report.assignments.len(), 1);
        assert_eq!(report.assignments[0].session_id, "linked-session");
        assert_eq!(report.assignments[0].project_id, project.id);
        assert_eq!(
            report.assignments[0].basis,
            LegacyProjectMatchBasis::GitCommonDir
        );
        assert!(report.suggestions.is_empty());
        assert!(report.unassigned.is_empty());
    }

    #[actix_web::test]
    async fn legacy_dry_run_groups_git_worktrees_by_derived_git_common_dir() {
        let (dir, state) = app_state().await;
        let repository = dir.path().join("group-repository");
        let linked_worktree = dir.path().join("group-worktree");
        initialize_git_repository(&repository);
        let linked_arg = linked_worktree.to_string_lossy().into_owned();
        run_git(
            &repository,
            &["worktree", "add", "-q", "-b", "linked-group", &linked_arg],
        );
        let app = test::init_service(project_app!(state)).await;

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects/migrations/legacy/dry-run")
                .set_json(serde_json::json!({
                    "sessions": [
                        {
                            "session_id": "main-session",
                            "workspace_path": repository
                        },
                        {
                            "session_id": "worktree-session",
                            "workspace_path": linked_worktree
                        }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let report: LegacyProjectDryRunReport = test::read_body_json(response).await;
        assert!(report.assignments.is_empty());
        assert_eq!(report.suggestions.len(), 1);
        assert_eq!(
            report.suggestions[0].basis,
            LegacyProjectMatchBasis::GitCommonDir
        );
        assert_eq!(
            report.suggestions[0]
                .session_ids
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
            ["main-session".to_string(), "worktree-session".to_string()]
                .into_iter()
                .collect()
        );
        assert!(report.unassigned.is_empty());
    }

    #[actix_web::test]
    async fn legacy_dry_run_keeps_all_explicit_evidence_authoritative() {
        let (dir, state) = app_state().await;
        let workspace = dir.path().join("explicit-workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let workspace = workspace.to_string_lossy().into_owned();
        let app = test::init_service(project_app!(state)).await;

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects/migrations/legacy/dry-run")
                .set_json(serde_json::json!({
                    "sessions": [
                        {
                            "session_id": "explicit-a",
                            "workspace_path": &workspace,
                            "canonical_path": "/caller/canonical-a",
                            "git_common_dir": "/caller/shared/.git"
                        },
                        {
                            "session_id": "explicit-b",
                            "workspace_path": &workspace,
                            "canonical_path": "/caller/canonical-b",
                            "git_common_dir": "/caller/shared/.git"
                        }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let report: LegacyProjectDryRunReport = test::read_body_json(response).await;
        assert!(report.assignments.is_empty());
        assert_eq!(report.suggestions.len(), 1);
        assert_eq!(
            report.suggestions[0].basis,
            LegacyProjectMatchBasis::GitCommonDir
        );
        assert!(report.unassigned.is_empty());
        assert!(report.diagnostics.is_empty());
    }

    #[actix_web::test]
    async fn legacy_dry_run_skips_missing_workspace_enrichment_with_diagnostics() {
        let (dir, state) = app_state().await;
        let missing = dir.path().join("missing-workspace");
        let inputs = vec![LegacySessionProjectInput {
            session_id: "missing-session".to_string(),
            workspace_path: Some(missing.to_string_lossy().into_owned()),
            canonical_path: None,
            git_common_dir: None,
        }];
        let (enriched, diagnostics) = enrich_legacy_dry_run_sessions(&inputs);
        assert!(enriched[0].canonical_path.is_none());
        assert!(enriched[0].git_common_dir.is_none());
        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.contains("missing-session")
                && diagnostic.contains("could not be canonicalized")
        }));
        let app = test::init_service(project_app!(state)).await;

        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/projects/migrations/legacy/dry-run")
                .set_json(serde_json::json!({
                    "sessions": [
                        {
                            "session_id": "missing-session",
                            "workspace_path": missing
                        },
                        {
                            "session_id": "absent-session"
                        }
                    ]
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let report: LegacyProjectDryRunReport = test::read_body_json(response).await;
        assert!(report.assignments.is_empty());
        assert!(report.suggestions.is_empty());
        assert_eq!(report.unassigned.len(), 2);
        assert!(report
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.contains("missing-session")));
        assert!(report
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.contains("absent-session")));
    }

    #[cfg(unix)]
    #[actix_web::test]
    async fn legacy_dry_run_skips_unreadable_workspace_enrichment() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let guarded = dir.path().join("guarded");
        let workspace = guarded.join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let original_permissions = std::fs::metadata(&guarded).unwrap().permissions();
        let mut blocked_permissions = original_permissions.clone();
        blocked_permissions.set_mode(0o000);
        std::fs::set_permissions(&guarded, blocked_permissions).unwrap();

        if std::fs::read_dir(&workspace).is_ok() {
            std::fs::set_permissions(&guarded, original_permissions).unwrap();
            return;
        }
        let inputs = vec![LegacySessionProjectInput {
            session_id: "unreadable-session".to_string(),
            workspace_path: Some(workspace.to_string_lossy().into_owned()),
            canonical_path: None,
            git_common_dir: None,
        }];
        let (enriched, diagnostics) = enrich_legacy_dry_run_sessions(&inputs);
        std::fs::set_permissions(&guarded, original_permissions).unwrap();

        assert!(enriched[0].canonical_path.is_none());
        assert!(enriched[0].git_common_dir.is_none());
        assert!(diagnostics.iter().any(|diagnostic| {
            diagnostic.contains("unreadable-session") && diagnostic.contains("could not enrich")
        }));
    }

    #[actix_web::test]
    async fn unarchive_route_is_cas_guarded_replayable_and_preserves_ownership() {
        let (dir, state) = app_state().await;
        let app = test::init_service(project_app!(state.clone())).await;
        let project_path = dir.path().join("zenith");
        let workspace_path = dir.path().join("worktree");
        std::fs::create_dir_all(&project_path).unwrap();
        std::fs::create_dir_all(&workspace_path).unwrap();

        let project = state
            .project_store
            .create_with_project_path(
                "Zenith",
                Some("Restore me".to_string()),
                project_path.to_string_lossy(),
                vec![WorkspaceBinding {
                    path: workspace_path.to_string_lossy().into_owned(),
                    label: Some("Issue worktree".to_string()),
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let archived = state
            .project_store
            .archive(&project.id, project.revision)
            .unwrap();

        let session_id = "project-unarchive-session";
        let mut session = bamboo_agent_core::Session::new(session_id, "test-model");
        session.set_project_id_meta(archived.id.to_string());
        session.set_workspace_path_meta(archived.workspace_bindings[0].path.clone());
        state.storage.save_session(&session).await.unwrap();

        let missing = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/unarchive", archived.id))
                .to_request(),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::PRECONDITION_REQUIRED);

        let stale = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/unarchive", archived.id))
                .insert_header((header::IF_MATCH, format!("\"{}\"", archived.revision + 1)))
                .to_request(),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            state.project_store.get(&archived.id).unwrap(),
            archived,
            "stale restore must not mutate the Project"
        );

        let journal_cursor = state.account_sink.latest_seq();
        let mut feed = state.account_sink.subscribe();
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/unarchive", archived.id))
                .insert_header((header::IF_MATCH, format!("\"{}\"", archived.revision)))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::ETAG).unwrap(),
            format!("\"{}\"", archived.revision + 1).as_str()
        );
        let restored: ProjectManifest = test::read_body_json(response).await;
        assert_eq!(restored.status, ProjectStatus::Active);
        assert_eq!(restored.revision, archived.revision + 1);
        assert_eq!(restored.id, archived.id);
        assert_eq!(restored.project_path, archived.project_path);
        assert_eq!(restored.project_path_status, archived.project_path_status);
        assert_eq!(restored.workspace_bindings, archived.workspace_bindings);
        assert_eq!(restored.resource_revision, archived.resource_revision);
        assert_eq!(restored.created_at, archived.created_at);

        let event = tokio::time::timeout(std::time::Duration::from_secs(1), feed.recv())
            .await
            .expect("ProjectUpdated delivery")
            .expect("account feed event");
        assert!(matches!(
            &event.event,
            AgentEvent::ProjectUpdated {
                project_id,
                revision,
            } if project_id == restored.id.as_str() && *revision == restored.revision
        ));
        let replay = bamboo_engine::events::journal::read_since(
            state.account_sink.events_dir(),
            journal_cursor,
        )
        .expect("journal replay");
        assert!(replay.iter().any(|change| matches!(
            &change.event,
            AgentEvent::ProjectUpdated {
                project_id,
                revision,
            } if project_id == restored.id.as_str() && *revision == restored.revision
        )));

        let persisted_session = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .expect("persisted session");
        assert_eq!(
            persisted_session.project_id_meta().as_deref(),
            Some(restored.id.as_str())
        );
        assert_eq!(
            persisted_session.workspace_path_meta(),
            Some(restored.workspace_bindings[0].path.clone())
        );

        let repeated = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/unarchive", restored.id))
                .insert_header((header::IF_MATCH, format!("\"{}\"", restored.revision)))
                .to_request(),
        )
        .await;
        assert_eq!(repeated.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(repeated).await;
        assert_eq!(body["error"]["code"], "project_not_archived");
        assert_eq!(body["project_id"], restored.id.to_string());
        assert_eq!(
            state.project_store.get(&restored.id).unwrap(),
            restored,
            "repeated restore must not create stale optimistic state"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), feed.recv())
                .await
                .is_err(),
            "rejected restore must not publish ProjectUpdated"
        );
    }

    #[actix_web::test]
    async fn workspace_binding_routes_are_cas_guarded_and_conflict_safe() {
        let (dir, state) = app_state().await;
        let app = test::init_service(project_app!(state.clone())).await;
        let workspace = dir.path().join("workspace");
        std::fs::create_dir_all(&workspace).unwrap();
        let first = state.project_store.create("First", None).unwrap();
        let second = state.project_store.create("Second", None).unwrap();

        let bind = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/workspaces", first.id))
                .insert_header((header::IF_MATCH, format!("\"{}\"", first.revision)))
                .set_json(serde_json::json!({"path": workspace}))
                .to_request(),
        )
        .await;
        assert_eq!(bind.status(), StatusCode::OK);
        let first_bound: ProjectManifest = test::read_body_json(bind).await;
        assert_eq!(first_bound.workspace_bindings.len(), 1);

        let shared = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/workspaces", second.id))
                .insert_header((header::IF_MATCH, format!("\"{}\"", second.revision)))
                .set_json(serde_json::json!({"path": workspace}))
                .to_request(),
        )
        .await;
        assert_eq!(shared.status(), StatusCode::OK);
        let second_bound: ProjectManifest = test::read_body_json(shared).await;
        assert_eq!(
            second_bound.workspace_bindings,
            first_bound.workspace_bindings
        );
        let duplicate = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!("/projects/{}/workspaces", second.id))
                .insert_header((header::IF_MATCH, format!("\"{}\"", second_bound.revision)))
                .set_json(serde_json::json!({"path": workspace}))
                .to_request(),
        )
        .await;
        assert_eq!(duplicate.status(), StatusCode::CONFLICT);

        let stale_unbind = test::call_service(
            &app,
            test::TestRequest::delete()
                .uri(&format!("/projects/{}/workspaces", first.id))
                .insert_header((header::IF_MATCH, "\"1\""))
                .set_json(serde_json::json!({"path": workspace}))
                .to_request(),
        )
        .await;
        assert_eq!(stale_unbind.status(), StatusCode::PRECONDITION_FAILED);

        let unbind = test::call_service(
            &app,
            test::TestRequest::delete()
                .uri(&format!("/projects/{}/workspaces", first.id))
                .insert_header((header::IF_MATCH, format!("\"{}\"", first_bound.revision)))
                .set_json(serde_json::json!({"path": workspace}))
                .to_request(),
        )
        .await;
        assert_eq!(unbind.status(), StatusCode::OK);
        assert_eq!(
            state
                .project_store
                .get(&second.id)
                .unwrap()
                .workspace_bindings,
            second_bound.workspace_bindings
        );
    }
}
