use actix_web::{web, HttpRequest, HttpResponse, Result};

use crate::app_state::ticket_application::project_manager::manager_matches;
use crate::app_state::AppState;
use bamboo_engine::model_config_helper::normalize_gold_config_json;
use bamboo_engine::session_app::metadata::{MetadataError, SessionMetadataService};
use bamboo_engine::session_app::provider_model::{
    derive_model_ref, persist_legacy_model_provider, persist_model_ref,
};

use super::super::super::types::SessionPatchBody;
use super::query::get_session;
use super::running::is_session_running;
use crate::permission_audit::record_bamboo_runtime_permission_transition_metadata;

#[cfg(test)]
mod category_tests;
#[cfg(test)]
mod peer_project_tests;

#[cfg(test)]
mod patch_test_hooks {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};

    use tokio::sync::Notify;

    pub(super) struct PermissionInterleaveHook {
        pub(super) reached: Notify,
        pub(super) resume: Notify,
    }

    fn hooks() -> &'static Mutex<HashMap<String, Arc<PermissionInterleaveHook>>> {
        static HOOKS: OnceLock<Mutex<HashMap<String, Arc<PermissionInterleaveHook>>>> =
            OnceLock::new();
        HOOKS.get_or_init(|| Mutex::new(HashMap::new()))
    }

    pub(super) fn install(session_id: &str) -> Arc<PermissionInterleaveHook> {
        let hook = Arc::new(PermissionInterleaveHook {
            reached: Notify::new(),
            resume: Notify::new(),
        });
        hooks()
            .lock()
            .expect("permission interleave hooks lock")
            .insert(session_id.to_string(), hook.clone());
        hook
    }

    pub(super) fn execution_profile_key(home: &std::path::Path, session_id: &str) -> String {
        format!("execution-profile:{}:{session_id}", home.display())
    }

    pub(super) async fn pause_after_authoritative_fields(session_id: &str) {
        let hook = hooks()
            .lock()
            .expect("permission interleave hooks lock")
            .remove(session_id);
        if let Some(hook) = hook {
            hook.reached.notify_one();
            hook.resume.notified().await;
        }
    }
}

/// Parse an `If-Match` header value into the expected `metadata_version`.
/// Accepts a bare integer or a (weak) quoted ETag: `7`, `"7"`, `W/"7"`.
fn parse_if_match(req: &HttpRequest) -> Option<u64> {
    let raw = req.headers().get(actix_web::http::header::IF_MATCH)?;
    let s = raw.to_str().ok()?.trim();
    let s = s.strip_prefix("W/").unwrap_or(s).trim();
    let s = s.trim_matches('"');
    s.parse::<u64>().ok()
}

/// 412 Precondition Failed, advertising the current version as the ETag so the
/// client can refetch, reapply its change, and retry.
fn precondition_failed(session_id: &str, current: u64) -> HttpResponse {
    HttpResponse::PreconditionFailed()
        .insert_header((actix_web::http::header::ETAG, format!("\"{current}\"")))
        .json(serde_json::json!({
            "error": crate::error::error_value(
                "Version conflict: the session was modified by another client"
            ),
            "session_id": session_id,
            "current_version": current,
        }))
}

fn metadata_revision_exhausted(session_id: &str) -> HttpResponse {
    HttpResponse::Conflict().json(serde_json::json!({
        "error": {
            "type": "api_error",
            "code": "session_metadata_revision_exhausted",
            "message": "Session metadata revision cannot advance"
        },
        "session_id": session_id,
    }))
}

enum ConfigPatchError {
    StaleVersion(u64),
    RevisionExhausted,
    InvalidModel(String),
    ActiveUltra,
    PermissionScopeChanged,
    PermissionAudit(bamboo_domain::PermissionAuditRevisionExhausted),
}

fn project_context_error_response(
    error: bamboo_engine::project_context::ProjectContextError,
) -> HttpResponse {
    use bamboo_engine::project_context::ProjectContextError;

    match error {
        ProjectContextError::WorkspaceConflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_workspace_conflict",
                "message": "Workspace belongs to another Project"
            },
            "workspace": workspace,
            "owner_project_id": owner_project_id,
            "session_project_id": session_project_id,
        })),
        ProjectContextError::AmbiguousWorkspace(error) => {
            crate::project_context::workspace_ambiguity_response(error)
        }
        ProjectContextError::UnassignedWorkspaceConflict {
            workspace,
            owner_project_id,
        } => HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_workspace_conflict",
                "message": "Workspace belongs to another Project"
            },
            "workspace": workspace,
            "owner_project_id": owner_project_id,
            "session_project_id": "unassigned",
        })),
        ProjectContextError::WorkspaceInvalid { workspace, message } => HttpResponse::BadRequest()
            .json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "workspace_invalid",
                    "message": message
                },
                "workspace": workspace,
            })),
        ProjectContextError::InvalidProjectIdentity { raw, message } => HttpResponse::BadRequest()
            .json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "invalid_project_identity",
                    "message": format!(
                        "Session carries an invalid Project identity '{raw}': {message}"
                    )
                }
            })),
        ProjectContextError::ProjectUnavailable { project_id } => {
            HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "project_unavailable",
                    "message": "Assigned Project is unavailable"
                },
                "project_id": project_id,
            }))
        }
        ProjectContextError::ProjectPathMissing { project_id } => {
            HttpResponse::Conflict().json(serde_json::json!({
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
        } => HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "project_path_unavailable",
                "message": message
            },
            "project_id": project_id,
            "project_path": project_path,
        })),
        error @ (ProjectContextError::Source(_) | ProjectContextError::IdentityMismatch { .. }) => {
            tracing::error!(%error, "failed to resolve Project context for reassignment");
            crate::error::json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to resolve Project context",
            )
        }
    }
}

/// `PATCH /api/v1/sessions/{session_id}`
///
/// Title and pinned are routed through [`SessionMetadataService`] so they go
/// through the canonical pipeline (load → re-check → bump version
/// → reserve account event → locked save → cache → replayable event). Non-metadata
/// fields (`model_ref`, `reasoning_effort`) use a locked config update. The
/// Supervisor applies these fields under its shared storage writer lock.
///
/// An optional `If-Match: "<metadata_version>"` header enforces optimistic
/// concurrency: the precondition is checked inside the per-session lock (so it
/// is race-free) and a mismatch returns `412`. The precondition is applied to
/// the first authoritative write in the patch (each write bumps the version).
/// Project reassignment and Workspace switching are deliberately performed
/// first as one atomic metadata transaction and require an explicit
/// precondition, so a mixed-field request cannot consume the caller's CAS
/// token on a lower-risk title/pin update.
pub async fn patch_session(
    state: web::Data<AppState>,
    path: web::Path<String>,
    http_req: HttpRequest,
    req: web::Json<SessionPatchBody>,
) -> Result<HttpResponse> {
    let session_id = path.into_inner();
    if state.local_chats.contains(&session_id).await {
        return Ok(crate::handlers::agent::local_chat::unsupported_mutation());
    }
    let req = match req.into_inner() {
        SessionPatchBody::Category(patch) => {
            return patch_category(state, session_id, &http_req, patch.category.as_deref()).await;
        }
        SessionPatchBody::General(req) if req.category.is_none() => req,
        SessionPatchBody::General(_) => {
            return Ok(crate::error::json_error_with_code(
                actix_web::http::StatusCode::BAD_REQUEST,
                "Send category as a string or null in its own PATCH request".into(),
                Some("invalid_session_category_patch"),
            ));
        }
    };
    if req.thinking_mode.is_some() {
        return Ok(HttpResponse::BadRequest().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "root_mode_operation_required",
                "message": "Change Root thinking_mode with a recoverable mode operation before chat",
            },
            "session_id": session_id,
        })));
    }
    if req.permission_mode.is_some() && req.bypass_permissions.is_some() {
        return Ok(HttpResponse::BadRequest().json(serde_json::json!({
            "error": crate::error::error_value(
                "permission_mode and bypass_permissions cannot be set together"
            ),
            "session_id": session_id,
        })));
    }
    let request_precondition = parse_if_match(&http_req);
    if req.permission_mode.is_some() && request_precondition.is_none() {
        return Ok(HttpResponse::build(
            actix_web::http::StatusCode::PRECONDITION_REQUIRED,
        )
        .json(serde_json::json!({
            "error": crate::error::error_value(
                "If-Match with the current session metadata_version is required for permission_mode changes"
            ),
            "session_id": session_id,
        })));
    }
    let requested_permission_mode = req.permission_mode.or_else(|| {
        req.bypass_permissions.map(|enabled| {
            if enabled {
                bamboo_domain::SessionPermissionMode::Bypass
            } else {
                bamboo_domain::SessionPermissionMode::Default
            }
        })
    });
    // The canonical Supervisor's mode also governs its future dispatches.
    if session_id == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
        && requested_permission_mode.is_some()
    {
        crate::handlers::agent::tickets::user(&state, &http_req)
            .await
            .map_err(|failure| crate::error::AppError::Forbidden(failure.to_string()))?;
    }
    // When present, carry the exact version produced by each preceding field
    // through the whole PATCH. Every authoritative step validates it under the
    // session lock and advances it only when that step actually changed data.
    let mut precondition = request_precondition;

    // Project reassignment and explicit Workspace switching are one
    // authoritative transaction. The entire validate -> mutate -> persist ->
    // cache/index/prompt/event sequence is serialized by the session lock, so
    // a combined request cannot persist either half before both validate.
    if req.project_id.is_some() || req.workspace_path.is_some() {
        let Some(expected_version) = precondition.take() else {
            return Ok(HttpResponse::build(
                actix_web::http::StatusCode::PRECONDITION_REQUIRED,
            )
            .json(serde_json::json!({
                "error": crate::error::error_value(
                    "If-Match with the current session metadata_version is required for Project or Workspace changes"
                ),
                "session_id": session_id,
            })));
        };
        let guard = state.persistence.acquire_lock(&session_id).await;
        if is_session_running(&state, &session_id).await
            || state.workflow_runs.scope_change_is_blocked(&session_id)
            || crate::handlers::agent::events::execute_startup_is_in_flight(
                state.as_ref(),
                &session_id,
            )
        {
            return Ok(HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "session_project_running_conflict",
                    "message": "A running or starting session cannot change Project or Workspace"
                },
                "session_id": session_id,
            })));
        }
        let Some(mut session) = state
            .persistence
            .storage()
            .load_session(&session_id)
            .await
            .map_err(|error| {
                crate::error::json_internal_server_error(format!(
                    "Failed to load session for Project/Workspace update: {error}"
                ))
            })?
        else {
            return Ok(HttpResponse::NotFound().json(serde_json::json!({
                "error": crate::error::error_value("Session not found"),
                "session_id": session_id,
            })));
        };

        if session.metadata_version != expected_version {
            return Ok(precondition_failed(&session_id, session.metadata_version));
        }

        let current_raw = session.project_id_meta();
        let current_project =
            match bamboo_engine::project_context::ProjectContextResolver::session_project_identity(
                &session,
            ) {
                bamboo_engine::project_context::SessionProjectIdentity::Assigned(project_id) => {
                    Some(project_id)
                }
                bamboo_engine::project_context::SessionProjectIdentity::Unassigned => None,
                bamboo_engine::project_context::SessionProjectIdentity::Invalid {
                    raw,
                    message,
                } if req.project_id.is_none() => {
                    let error =
                        bamboo_engine::project_context::ProjectContextError::InvalidProjectIdentity {
                        raw,
                        message,
                    };
                    return Ok(project_context_error_response(error));
                }
                // An explicit reassignment (including `null`) is the recovery path
                // for malformed legacy membership.
                bamboo_engine::project_context::SessionProjectIdentity::Invalid { .. } => None,
            };
        let target = match req.project_id.as_ref() {
            Some(Some(raw)) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Ok(crate::error::json_error(
                        actix_web::http::StatusCode::BAD_REQUEST,
                        "project_id must be a non-empty opaque Project id or null",
                    ));
                }
                let project_id = match trimmed.parse::<bamboo_domain::ProjectId>() {
                    Ok(project_id) => project_id,
                    Err(_) => {
                        return Ok(crate::error::json_error(
                            actix_web::http::StatusCode::BAD_REQUEST,
                            "invalid Project id",
                        ));
                    }
                };
                let project = match state.project_store.get(&project_id) {
                    Ok(project) => project,
                    Err(bamboo_projects::ProjectStoreError::NotFound(_)) => {
                        return Ok(crate::error::json_error(
                            actix_web::http::StatusCode::NOT_FOUND,
                            "target Project not found",
                        ));
                    }
                    Err(error) => {
                        return Err(crate::error::json_internal_server_error(format!(
                            "Failed to validate target Project: {error}"
                        )));
                    }
                };
                if project.status != bamboo_domain::ProjectStatus::Active {
                    return Ok(HttpResponse::Conflict().json(serde_json::json!({
                        "error": {
                            "type": "api_error",
                            "code": "project_archived",
                            "message": "Sessions can only be assigned to an active Project"
                        },
                        "project_id": project_id,
                    })));
                }
                Some(project_id)
            }
            Some(None) => None,
            None => current_project.clone(),
        };
        let membership_changed = match target.as_ref() {
            Some(target) => current_project.as_ref() != Some(target),
            None => current_raw.is_some(),
        };
        if let Some(current_project) = current_project.as_ref().filter(|_| membership_changed) {
            match state.project_store.get(current_project) {
                Ok(project) if manager_matches(&project, &session) => {
                    return Ok(HttpResponse::Conflict().json(serde_json::json!({
                        "error": {
                            "type": "api_error",
                            "code": "project_manager_membership_fixed",
                            "message": "A Project Manager must stay in its Project"
                        },
                        "session_id": session_id,
                        "project_id": current_project,
                    })));
                }
                Ok(_) | Err(bamboo_projects::ProjectStoreError::NotFound(_)) => {}
                Err(error) => {
                    return Err(crate::error::json_internal_server_error(format!(
                        "Failed to validate current Project: {error}"
                    )));
                }
            }
        }

        let current_workspace = session.workspace_path_meta();
        let current_workspace_source = session
            .metadata
            .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
            .cloned();
        let mut selected_project_default = false;
        let final_workspace = if let Some(requested_workspace) = req.workspace_path.as_deref() {
            match crate::project_context::validate_explicit_session_workspace_with_resolver(
                &state.project_store,
                target.as_ref(),
                requested_workspace,
                &state.workspace_resolver,
            ) {
                Ok(workspace) => Some(workspace),
                Err(error) => {
                    return Ok(crate::project_context::session_workspace_error_response(
                        error,
                    ));
                }
            }
        } else {
            let workspace_for_validation = (current_workspace_source.as_deref()
                != Some(bamboo_engine::project_context::WorkspaceSource::ProjectDefault.as_str()))
            .then_some(current_workspace.as_deref())
            .flatten();
            selected_project_default = target.is_some() && workspace_for_validation.is_none();
            match crate::project_context::validate_workspace_assignment_with_resolver(
                &state.project_store,
                target.as_ref(),
                workspace_for_validation,
                &state.workspace_resolver,
            ) {
                Ok(workspace) => workspace,
                Err(error) => {
                    return Ok(match error {
                        crate::project_context::ProjectWorkspaceValidationError::Invalid {
                            code,
                            workspace,
                            message,
                        } => {
                            let mut response = if code.starts_with("project_path_") {
                                HttpResponse::Conflict()
                            } else {
                                HttpResponse::BadRequest()
                            };
                            response.json(serde_json::json!({
                                "error": {
                                    "type": "api_error",
                                    "code": code,
                                    "message": message
                                },
                                "workspace": workspace,
                            }))
                        }
                        crate::project_context::ProjectWorkspaceValidationError::Conflict {
                            workspace,
                            owner_project_id,
                            session_project_id,
                        } => HttpResponse::Conflict().json(serde_json::json!({
                            "error": {
                                "type": "api_error",
                                "code": "project_workspace_conflict",
                                "message": "Workspace belongs to another Project"
                            },
                            "workspace": workspace,
                            "owner_project_id": owner_project_id,
                            "session_project_id": session_project_id,
                        })),
                        crate::project_context::ProjectWorkspaceValidationError::Store(
                            bamboo_projects::ProjectStoreError::AmbiguousWorkspace(error),
                        ) => crate::project_context::workspace_ambiguity_response(error),
                        crate::project_context::ProjectWorkspaceValidationError::Store(error) => {
                            return Err(crate::error::json_internal_server_error(format!(
                                "Failed to validate workspace Project ownership: {error}"
                            )));
                        }
                    });
                }
            }
        };
        let final_workspace_display = final_workspace
            .as_deref()
            .map(bamboo_config::paths::path_to_display_string);
        let workspace_changed = req.workspace_path.is_some()
            && (current_workspace.as_deref() != final_workspace_display.as_deref()
                || (target.is_some()
                    && current_workspace_source.as_deref()
                        != Some(
                            bamboo_engine::project_context::WorkspaceSource::Explicit.as_str(),
                        )));
        if membership_changed || workspace_changed {
            let Some(next_version) = session.metadata_version.checked_add(1) else {
                return Ok(metadata_revision_exhausted(&session_id));
            };
            match target.as_ref() {
                Some(project_id) if membership_changed => {
                    session.set_project_id_meta(project_id.to_string())
                }
                None if membership_changed => session.clear_project_id_meta(),
                _ => {}
            }
            if let Some(workspace) = final_workspace_display.as_deref() {
                session.set_workspace_path_meta(workspace);
                if req.workspace_path.is_some() {
                    session.metadata.insert(
                        bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
                        bamboo_engine::project_context::WorkspaceSource::Explicit
                            .as_str()
                            .to_string(),
                    );
                } else if target.is_some() && selected_project_default {
                    session.metadata.insert(
                        bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
                        bamboo_engine::project_context::WorkspaceSource::ProjectDefault
                            .as_str()
                            .to_string(),
                    );
                }
            }
            session.metadata_version = next_version;
            session.updated_at = chrono::Utc::now();
            let workflow_scope_changed = membership_changed
                || current_workspace.as_deref() != final_workspace_display.as_deref();
            if workflow_scope_changed {
                bamboo_engine::session_app::chat::clear_workflow_authority_for_resource_scope_change(
                    &mut session,
                );
            }

            // Resolve and replace the stable Project/Workspace markers through
            // the single engine resolver seam. Validation never mutates Project
            // workspace bindings.
            if let Err(error) = state
                .project_context_resolver
                .refresh_session_prompt_read_only(&mut session)
                .await
            {
                return Ok(project_context_error_response(error));
            }

            #[cfg(test)]
            patch_test_hooks::pause_after_authoritative_fields(&format!(
                "project-save:{session_id}"
            ))
            .await;

            let commit_state = state.clone();
            let commit_session_id = session_id.clone();
            session = match tokio::spawn(async move {
                // Once durable scope changes, caller cancellation must not leave
                // old pins, cache or public workspace state in the prior scope.
                let _guard = guard;
                commit_state
                    .persistence
                    .storage()
                    .save_session(&session)
                    .await?;
                #[cfg(test)]
                patch_test_hooks::pause_after_authoritative_fields(&format!(
                    "scope-saved:{commit_session_id}"
                ))
                .await;
                if workflow_scope_changed {
                    commit_state
                        .skill_manager
                        .store()
                        .release_activation_across_cached_scopes(&commit_session_id)
                        .await;
                }
                let workspace = match session.workspace_path_meta().map(std::path::PathBuf::from) {
                    Some(path) => Some(tokio::fs::canonicalize(&path).await.unwrap_or(path)),
                    None => None,
                };
                commit_state.sessions.insert(
                    commit_session_id.clone(),
                    std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session.clone())),
                );
                if let Some(workspace) = workspace {
                    commit_state.workspace_resolver.publish_resolved_workspace(
                        &commit_session_id,
                        workspace,
                        "session_metadata_patch",
                    );
                }
                commit_state.account_sink.record(
                    Some(&commit_session_id),
                    &bamboo_agent_core::AgentEvent::SessionProjectUpdated {
                        session_id: commit_session_id.clone(),
                        project_id: session.project_id_meta(),
                        workspace_path: session.workspace_path_meta(),
                        metadata_version: session.metadata_version,
                    },
                );
                Ok::<_, std::io::Error>(session)
            })
            .await
            {
                Ok(Ok(session)) => session,
                Ok(Err(error)) => {
                    if error
                        .get_ref()
                        .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>())
                    {
                        return Ok(HttpResponse::Conflict().json(serde_json::json!({
                        "error": {
                            "type": "api_error",
                            "code": "session_authority_conflict",
                            "message": "Session context changed; reload before updating Project or Workspace"
                        },
                        "session_id": session_id,
                    })));
                    }
                    return Err(crate::error::json_internal_server_error(format!(
                        "Failed to save Project/Workspace update: {error}"
                    )));
                }
                Err(error) => {
                    tracing::error!(%error, "Project/Workspace commit task failed");
                    return Err(crate::error::json_internal_server_error(
                        "Failed to commit Project/Workspace update",
                    ));
                }
            };
        }
        // Preserve a valid CAS token for any lower-risk fields included in the
        // same PATCH. A real metadata change bumped it; an idempotent request
        // leaves it unchanged.
        precondition = Some(session.metadata_version);
    }

    if let Some(title) = req.title.as_ref() {
        match SessionMetadataService::set_title(state.get_ref(), &session_id, title, precondition)
            .await
        {
            Ok(change) => {
                if change.is_some() {
                    precondition = precondition.map(|version| version.saturating_add(1));
                }
            }
            Err(MetadataError::NotFound(id)) => {
                return Ok(HttpResponse::NotFound().json(serde_json::json!({
                    "error": crate::error::error_value("Session not found"),
                    "session_id": id
                })));
            }
            Err(MetadataError::VersionConflict { current, .. }) => {
                return Ok(precondition_failed(&session_id, current));
            }
            Err(MetadataError::EventQueueUnavailable(error)) => {
                return Ok(crate::events::session_event_queue_unavailable(error));
            }
            Err(err) => {
                return Err(crate::error::json_internal_server_error(err.to_string()));
            }
        }
    }

    if let Some(pinned) = req.pinned {
        match SessionMetadataService::set_pinned(state.get_ref(), &session_id, pinned, precondition)
            .await
        {
            Ok(change) => {
                if change.is_some() {
                    precondition = precondition.map(|version| version.saturating_add(1));
                }
            }
            Err(MetadataError::NotFound(id)) => {
                return Ok(HttpResponse::NotFound().json(serde_json::json!({
                    "error": crate::error::error_value("Session not found"),
                    "session_id": id
                })));
            }
            Err(MetadataError::VersionConflict { current, .. }) => {
                return Ok(precondition_failed(&session_id, current));
            }
            Err(MetadataError::EventQueueUnavailable(error)) => {
                return Ok(crate::events::session_event_queue_unavailable(error));
            }
            Err(err) => {
                return Err(crate::error::json_internal_server_error(err.to_string()));
            }
        }
    }

    if req.gold_config.is_some() {
        let gold_config_json = match req
            .gold_config
            .as_ref()
            .map(normalize_gold_config_json)
            .transpose()
        {
            Ok(value) => value,
            Err(error) => {
                return Ok(HttpResponse::BadRequest().json(serde_json::json!({
                    "error": crate::error::error_value("Invalid gold_config"),
                    "message": error.to_string()
                })));
            }
        };
        match SessionMetadataService::set_gold_config_json(
            state.get_ref(),
            &session_id,
            gold_config_json,
            precondition,
        )
        .await
        {
            Ok(change) => {
                if change.is_some() {
                    precondition = precondition.map(|version| version.saturating_add(1));
                }
            }
            Err(MetadataError::NotFound(id)) => {
                return Ok(HttpResponse::NotFound().json(serde_json::json!({
                    "error": crate::error::error_value("Session not found"),
                    "session_id": id
                })));
            }
            Err(MetadataError::VersionConflict { current, .. }) => {
                return Ok(precondition_failed(&session_id, current));
            }
            Err(err) => {
                return Err(crate::error::json_internal_server_error(err.to_string()));
            }
        }
    }

    let touches_non_metadata = req.model_ref.is_some()
        || req.provider.is_some()
        || req.model.is_some()
        || req.reasoning_effort.is_some()
        || req.clear_reasoning_effort.unwrap_or(false)
        || requested_permission_mode.is_some();

    if touches_non_metadata {
        let request_model_ref = derive_model_ref(
            req.model_ref.as_ref(),
            req.provider.as_deref(),
            req.model.as_deref(),
        );

        // Every execution-profile/permission write honors an optional
        // `If-Match`. The expected revision is the exact value produced by any
        // preceding operations in this request, never a lock-free reload of
        // whatever a third party may have committed in the gap.
        #[cfg(test)]
        let earlier_authoritative_field = req.project_id.is_some()
            || req.workspace_path.is_some()
            || req.title.is_some()
            || req.pinned.is_some()
            || req.gold_config.is_some();
        let config_expected_version = precondition;

        #[cfg(test)]
        if req.permission_mode.is_some() && earlier_authoritative_field {
            patch_test_hooks::pause_after_authoritative_fields(&session_id).await;
        }

        // Serialize local commits and cache publication. Model edits also reload
        // under the physical writer lock to preserve concurrent runtime writes.
        let guard = state.persistence.acquire_lock(&session_id).await;
        let Some(mut session) = state
            .persistence
            .storage()
            .load_session(&session_id)
            .await
            .map_err(|error| {
                crate::error::json_internal_server_error(format!(
                    "Failed to load session for config update: {error}"
                ))
            })?
        else {
            return Ok(HttpResponse::NotFound().json(serde_json::json!({
                "error": crate::error::error_value("Session not found"),
                "session_id": session_id
            })));
        };
        #[cfg(test)]
        patch_test_hooks::pause_after_authoritative_fields(
            &patch_test_hooks::execution_profile_key(&state.app_data_dir, &session_id),
        )
        .await;
        let edits_model_profile = req.model.is_some()
            || req.model_ref.is_some()
            || req.provider.is_some()
            || req.reasoning_effort.is_some()
            || req.clear_reasoning_effort == Some(true);
        let active_profile = edits_model_profile && is_session_running(&state, &session_id).await;
        let active_model_config = if active_profile {
            if !bamboo_engine::session_app::provider_model::supports_live_model_selection(&session)
            {
                return Ok(HttpResponse::Conflict().json(serde_json::json!({
                    "error": crate::error::error_value("This running execution has a fixed model assignment"),
                    "session_id": session_id,
                })));
            }
            if req.model_ref.is_some() || req.model.is_some() || req.provider.is_some() {
                Some(state.config.read().await.clone())
            } else {
                None
            }
        } else {
            None
        };
        let supervisor = session.supervisor_incarnation_id().is_some();
        let edit = |session: &mut bamboo_domain::Session| {
            if let Some(expected) = config_expected_version {
                if session.metadata_version != expected {
                    return Err(ConfigPatchError::StaleVersion(session.metadata_version));
                }
            }
            if requested_permission_mode.is_some()
                && req
                    .expected_supervisor_dispatch_inheritance
                    .is_some_and(|expected| {
                        expected != session.supervisor_incarnation_id().is_some()
                    })
            {
                return Err(ConfigPatchError::PermissionScopeChanged);
            }

            if active_profile
                && session.root_orchestration_only_enabled()
                && (req.reasoning_effort.is_some() || req.clear_reasoning_effort == Some(true))
            {
                return Err(ConfigPatchError::ActiveUltra);
            }
            let prev_model = session.model.clone();
            let prev_model_ref = session.model_ref.clone();
            let prev_provider = session.provider_name();
            let prev_reasoning = session.reasoning_effort;

            if let Some(model_ref) = request_model_ref.as_ref() {
                persist_model_ref(session, model_ref);
            } else {
                persist_legacy_model_provider(
                    session,
                    req.model.as_deref(),
                    req.provider.as_deref(),
                );
            }
            if req.clear_reasoning_effort.unwrap_or(false) {
                session.reasoning_effort = None;
            } else if let Some(reasoning_effort) = req.reasoning_effort {
                session.reasoning_effort = Some(reasoning_effort);
            }

            // First-class per-session permission behavior. The typed mode and
            // legacy mirror are updated together so old clients remain
            // conservative without gaining a way to select Auto.
            let permission_transition = requested_permission_mode
                .and_then(|mode| {
                    let runtime = session
                        .agent_runtime_state
                        .get_or_insert_with(bamboo_domain::AgentRuntimeState::default);
                    let previous = runtime.effective_permission_mode();
                    runtime.set_permission_mode(mode);
                    (previous != mode).then_some((previous, mode))
                })
                .map(|(previous, effective)| {
                    (previous, effective, chrono::Utc::now().to_rfc3339())
                });
            if let Some((_, effective, transitioned_at)) = permission_transition.as_ref() {
                let audit = if let Some(config) = state.permission_checker.permission_config() {
                    record_bamboo_runtime_permission_transition_metadata(
                        session,
                        config.as_ref(),
                        transitioned_at,
                    )
                } else {
                    let resolution = bamboo_domain::resolve_permission_mode(
                        *effective,
                        bamboo_domain::PermissionMode::Default,
                    );
                    bamboo_domain::record_permission_audit(
                        &mut session.metadata,
                        &bamboo_domain::PermissionAuditSeed::bamboo_runtime(0, resolution),
                        Some(transitioned_at),
                    )
                    .map(|_| ())
                };
                audit.map_err(ConfigPatchError::PermissionAudit)?;
            }

            let model_changed = session.model != prev_model
                || session.model_ref != prev_model_ref
                || session.provider_name() != prev_provider;
            if model_changed {
                if let Some(live) = active_model_config.as_ref() {
                    let target = session.model_ref.clone().unwrap_or_else(|| {
                        bamboo_domain::ProviderModelRef::new(
                            session
                                .provider_name()
                                .unwrap_or_else(|| live.effective_default_provider().into()),
                            &session.model,
                        )
                    });
                    bamboo_engine::model_config_helper::try_resolve_primary_model(
                        live,
                        &state.provider_registry,
                        &target,
                    )
                    .map_err(|error| ConfigPatchError::InvalidModel(error.to_string()))?;
                }
                if session.model != prev_model || session.provider_name() != prev_provider {
                    session.clear_responses_continuation();
                }
            }
            let reasoning_changed = session.reasoning_effort != prev_reasoning;
            let config_changed =
                model_changed || reasoning_changed || permission_transition.is_some();
            if config_changed {
                session.metadata_version = match session.metadata_version.checked_add(1) {
                    Some(version) => version,
                    None if !supervisor && !model_changed && !reasoning_changed => u64::MAX,
                    None => return Err(ConfigPatchError::RevisionExhausted),
                };
            }
            if model_changed || reasoning_changed {
                session
                    .advance_model_selection_revision()
                    .ok_or(ConfigPatchError::RevisionExhausted)?;
            }
            session.updated_at = chrono::Utc::now();
            Ok((model_changed, reasoning_changed, permission_transition))
        };

        let outcome = if supervisor || edits_model_profile {
            match state
                .session_store
                .update_session_execution_profile(&session, edit)
                .await
            {
                Ok(result) => result.map(|(committed, changes)| {
                    session = committed;
                    changes
                }),
                Err(error)
                    if error.get_ref().is_some_and(|cause| {
                        cause.is::<bamboo_domain::SessionAuthorityConflict>()
                    }) =>
                {
                    return Ok(HttpResponse::Conflict().json(serde_json::json!({
                        "error": crate::error::error_value(error.to_string()),
                        "session_id": session_id,
                    })));
                }
                Err(error) => {
                    return Err(crate::error::json_internal_server_error(format!(
                        "Failed to save session: {error}"
                    )))
                }
            }
        } else {
            let result = edit(&mut session);
            if result.is_ok() {
                state
                    .persistence
                    .storage()
                    .save_session(&session)
                    .await
                    .map_err(|error| {
                        crate::error::json_internal_server_error(format!(
                            "Failed to save session: {error}"
                        ))
                    })?;
            }
            result
        };
        let (model_changed, reasoning_changed, permission_transition) = match outcome {
            Ok(changes) => changes,
            Err(ConfigPatchError::StaleVersion(current)) => {
                return Ok(precondition_failed(&session_id, current));
            }
            Err(ConfigPatchError::RevisionExhausted) => {
                return Ok(metadata_revision_exhausted(&session_id));
            }
            Err(ConfigPatchError::ActiveUltra) => {
                return Ok(HttpResponse::Conflict().json(serde_json::json!({
                    "error": crate::error::error_value("Ordinary reasoning effort is locked while Ultra is running"),
                    "session_id": session_id,
                })));
            }
            Err(ConfigPatchError::InvalidModel(detail)) => {
                return Ok(HttpResponse::BadRequest().json(serde_json::json!({
                    "error": crate::error::error_value(detail),
                    "session_id": session_id,
                })));
            }
            Err(ConfigPatchError::PermissionScopeChanged) => {
                return Ok(HttpResponse::PreconditionFailed().json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "session_permission_scope_changed",
                        "message": "Refresh the session permission scope before changing its mode",
                    },
                    "session_id": session_id,
                })));
            }
            Err(ConfigPatchError::PermissionAudit(error)) => {
                return Err(crate::error::json_internal_server_error(format!(
                    "Failed to record permission transition: {error}"
                )));
            }
        };
        state.sessions.insert(
            session_id.clone(),
            std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session.clone())),
        );
        drop(guard);

        // Only worth a line when something actually changed; a no-op config
        // patch (the common case for repeated/echoed UI writes) stays quiet.
        if model_changed || reasoning_changed {
            tracing::debug!(
                "[{}] patch_session config update saved under lock: messages preserved={}, model_changed={}, reasoning_changed={}",
                session_id,
                session.messages.len(),
                model_changed,
                reasoning_changed,
            );
        }
        if let Some((previous, effective, transitioned_at)) = permission_transition {
            tracing::info!(
                telemetry_event = "session.permission_mode.transition",
                session_id = %session_id,
                previous_mode = previous.as_str(),
                requested_mode = requested_permission_mode
                    .map(bamboo_domain::SessionPermissionMode::as_str)
                    .unwrap_or("unchanged"),
                effective_mode = effective.as_str(),
                transitioned_at = %transitioned_at,
                "session permission mode changed"
            );
        }
    }

    // Report the permission posture and its ETag from the same durable read.
    get_session(state, web::Path::from(session_id)).await
}

async fn patch_category(
    state: web::Data<AppState>,
    session_id: String,
    http_req: &HttpRequest,
    category: Option<&str>,
) -> Result<HttpResponse> {
    let Some(expected_version) = parse_if_match(http_req) else {
        return Ok(crate::error::json_error_with_code(
            actix_web::http::StatusCode::PRECONDITION_REQUIRED,
            "If-Match with the current session metadata_version is required for category changes"
                .into(),
            Some("session_category_precondition_required"),
        ));
    };

    match SessionMetadataService::set_category(
        state.get_ref(),
        &session_id,
        category,
        expected_version,
    )
    .await
    {
        Ok(_) => get_session(state, web::Path::from(session_id)).await,
        Err(MetadataError::VersionConflict { current, .. }) => {
            Ok(precondition_failed(&session_id, current))
        }
        Err(MetadataError::NotFound(_)) => Ok(HttpResponse::NotFound().json(serde_json::json!({
            "error": crate::error::error_value("Session not found"),
            "session_id": session_id
        }))),
        Err(MetadataError::InvalidCategory(error)) => Ok(crate::error::json_error_with_code(
            actix_web::http::StatusCode::BAD_REQUEST,
            error.to_string(),
            Some("invalid_session_category"),
        )),
        Err(MetadataError::CategoryRequiresRoot) => Ok(crate::error::json_error_with_code(
            actix_web::http::StatusCode::CONFLICT,
            MetadataError::CategoryRequiresRoot.to_string(),
            Some("session_category_requires_root"),
        )),
        Err(MetadataError::EventQueueUnavailable(error)) => {
            Ok(crate::events::session_event_queue_unavailable(error))
        }
        Err(error) => Err(crate::error::json_internal_server_error(error.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use actix_web::{http::header, http::StatusCode, test, web, App};
    use bamboo_domain::{
        Message, PendingQuestionSource, Session, Storage as _, DEFAULT_SUPERVISOR_SESSION_ID,
    };
    use bamboo_engine::runtime::execution::runner_state::{AgentRunner, AgentStatus};
    use serde_json::Value;
    use tempfile::tempdir;

    use crate::routes::configure_routes;
    use crate::AppState;

    async fn new_state() -> web::Data<AppState> {
        let temp_dir = tempdir().expect("tempdir").keep();
        bamboo_config::paths::init_bamboo_dir(temp_dir.clone());
        web::Data::new(AppState::new(temp_dir).await.expect("app state"))
    }

    macro_rules! create_session {
        ($app:expr) => {{
            let resp = test::call_service(
                &$app,
                test::TestRequest::post()
                    .uri("/api/v1/sessions")
                    .set_json(serde_json::json!({ "title": "Etag test" }))
                    .to_request(),
            )
            .await;
            let body: Value = test::read_body_json(resp).await;
            body["session"]["id"].as_str().unwrap().to_string()
        }};
    }

    fn display(path: &Path) -> String {
        bamboo_config::paths::path_to_display_string(
            &path.canonicalize().expect("canonical workspace"),
        )
    }

    fn binding(path: &Path) -> bamboo_domain::WorkspaceBinding {
        bamboo_domain::WorkspaceBinding {
            path: path.to_string_lossy().into_owned(),
            label: None,
            git_common_dir: None,
        }
    }

    #[actix_web::test]
    async fn title_patch_keeps_initialized_actor_snapshot_coherent() {
        use bamboo_domain::{ActorDirectoryEntry, ActorDirectoryPort, Session};

        let temp = tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let state = web::Data::new(AppState::new(home.clone()).await.unwrap());
        let root = Session::new("title-snapshot-root", "model");
        let child = Session::new_child_of("title-snapshot-child", &root, "model", "Child");
        state.session_store.save_session(&root).await.unwrap();
        state.session_store.save_session(&child).await.unwrap();
        let root_before = state.session_store.ensure_actor(&root.id).await.unwrap();
        let child_before = state.session_store.ensure_actor(&child.id).await.unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let snapshot_uri = format!("/api/v1/actors/{}/snapshot", root.id);
        let before = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&snapshot_uri)
                .peer_addr("127.0.0.1:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
                .to_request(),
        )
        .await;
        assert_eq!(before.status(), StatusCode::OK);

        let patch = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{}", root.id))
                .set_json(serde_json::json!({"title": "Renamed actor root"}))
                .to_request(),
        )
        .await;
        assert_eq!(patch.status(), StatusCode::OK);
        let canonical = state
            .session_store
            .load_session(&root.id)
            .await
            .unwrap()
            .unwrap();
        let read_row = |path| async move {
            serde_json::from_slice::<ActorDirectoryEntry>(&tokio::fs::read(path).await.unwrap())
                .unwrap()
        };
        let root_after =
            read_row(home.join("sessions/title-snapshot-root/actor-authority.json")).await;
        let child_after = read_row(home.join(
            "sessions/title-snapshot-root/children/title-snapshot-child/actor-authority.json",
        ))
        .await;
        eprintln!("title PATCH canonical metadata {} -> {}; Root observation {} -> {}; Child ancestor observation {} -> {}",
            root.metadata_version, canonical.metadata_version,
            root_before.actor.observed_metadata_version, root_after.actor.observed_metadata_version,
            child_before.actor.ancestor_observations[0].metadata_version,
            child_after.actor.ancestor_observations[0].metadata_version);
        let after = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&snapshot_uri)
                .peer_addr("127.0.0.1:1234".parse().unwrap())
                .insert_header((header::HOST, "localhost"))
                .to_request(),
        )
        .await;
        let status = after.status();
        let body: Value = test::read_body_json(after).await;
        assert_eq!(status, StatusCode::OK, "post-title snapshot: {body}");
        let root_node = body["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|node| node["actor_id"] == root.id)
            .unwrap();
        assert_eq!(root_node["title"], "Renamed actor root");
        assert_eq!(
            root_after.actor.observed_metadata_version,
            canonical.metadata_version
        );
        assert_eq!(
            child_after.actor.ancestor_observations[0].metadata_version,
            canonical.metadata_version
        );
    }

    #[actix_web::test]
    async fn title_manual_noop_rejects_stale_observations_for_direct_service_callers() {
        use bamboo_domain::{ActorDirectoryPort, Session};
        use bamboo_engine::session_app::metadata::SessionMetadataService;
        let temp = tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let state = web::Data::new(AppState::new(home.clone()).await.unwrap());
        let mut root = Session::new("title-noop-root", "model");
        root.title = "Original title".into();
        root.title_generated = true;
        state.session_store.save_session(&root).await.unwrap();
        state.session_store.ensure_actor(&root.id).await.unwrap();
        assert!(
            SessionMetadataService::set_title(state.get_ref(), &root.id, &root.title, None)
                .await
                .unwrap()
                .is_none()
        );
        let path = home.join("sessions/title-noop-root/actor-authority.json");
        let mut row: Value =
            serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
        row["actor"]["observed_metadata_version"] = 1.into();
        let bytes = serde_json::to_vec(&row).unwrap();
        tokio::fs::write(&path, &bytes).await.unwrap();
        assert!(
            SessionMetadataService::set_title(state.get_ref(), &root.id, &root.title, None)
                .await
                .is_err()
        );
        assert_eq!(tokio::fs::read(&path).await.unwrap(), bytes);
        assert_eq!(
            state
                .session_store
                .load_session(&root.id)
                .await
                .unwrap()
                .unwrap()
                .title,
            root.title
        );
    }

    #[actix_web::test]
    async fn title_manual_save_success_still_requires_current_observations() {
        use bamboo_domain::{ActorDirectoryPort, Session, Storage};
        use bamboo_engine::session_app::metadata::SessionMetadataService;
        use bamboo_storage::{LockedSessionStore, SessionStoreV2};
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };

        // A supported runtime write publishes the same requested title first,
        // reproducing a load→save collision with canonical title already newer
        // than its Actor observations. No fake row, new fault hook or repair.
        struct SameTitleFirst {
            inner: Arc<SessionStoreV2>,
            saved: Arc<AtomicBool>,
        }
        #[async_trait::async_trait]
        impl Storage for SameTitleFirst {
            async fn load_session(&self, id: &str) -> std::io::Result<Option<Session>> {
                self.inner.load_session(id).await
            }
            async fn save_session(&self, session: &Session) -> std::io::Result<()> {
                self.inner.save_runtime_state(session).await?;
                self.inner.save_session(session).await?;
                self.saved.store(true, Ordering::SeqCst);
                Ok(())
            }
            async fn delete_session(&self, id: &str) -> std::io::Result<bool> {
                self.inner.delete_session(id).await
            }
            async fn validate_title_observations(&self, session: &Session) -> std::io::Result<()> {
                self.inner.validate_title_observations(session).await
            }
        }
        let temp = tempdir().unwrap();
        let home = temp.path().canonicalize().unwrap();
        let mut state = AppState::new(home).await.unwrap();
        let mut root = Session::new("title-collision-root", "model");
        root.title = "Before collision".into();
        root.title_generated = true;
        state.session_store.save_session(&root).await.unwrap();
        state.session_store.ensure_actor(&root.id).await.unwrap();
        let saved = Arc::new(AtomicBool::new(false));
        state.persistence = Arc::new(LockedSessionStore::new(Arc::new(SameTitleFirst {
            inner: state.session_store.clone(),
            saved: saved.clone(),
        })));
        let result =
            SessionMetadataService::set_title(&state, &root.id, "Concurrent same title", None)
                .await;
        assert!(
            saved.load(Ordering::SeqCst),
            "must reach a successful full save"
        );
        assert!(
            result.is_err(),
            "successful save with stale rows must not report title success"
        );
        let committed = state
            .session_store
            .load_session(&root.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(committed.title, "Concurrent same title");
        assert!(state
            .session_store
            .validate_title_observations(&committed)
            .await
            .is_err());
    }

    #[actix_web::test]
    async fn ordinary_create_and_real_title_patch_cannot_forge_supervisor_identity() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let forged = serde_json::json!({"kind":"supervisor","incarnation_id":uuid::Uuid::new_v4()});
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/sessions")
                .set_json(serde_json::json!({"title":"Ordinary", "authority_identity":forged}))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CREATED);
        let body: Value = test::read_body_json(response).await;
        let id = body["session"]["id"].as_str().unwrap();
        let before = state.storage.load_session(id).await.unwrap().unwrap();
        assert!(before.authority_identity.is_ordinary());
        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, format!("\"{}\"", before.metadata_version)))
                .set_json(
                    serde_json::json!({"title":"Really patched", "authority_identity":forged}),
                )
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let persisted = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(persisted.title, "Really patched");
        assert!(persisted.metadata_version > before.metadata_version);
        assert!(persisted.authority_identity.is_ordinary());
    }

    #[actix_web::test]
    async fn permission_mode_auto_persists_and_is_indexed_distinctly() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);
        let initial_version = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session")
            .metadata_version;

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, format!("\"{initial_version}\"")))
                .set_json(serde_json::json!({"permission_mode": "auto"}))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let expected_etag = format!("\"{}\"", initial_version.saturating_add(1));
        assert_eq!(
            response
                .headers()
                .get(header::ETAG)
                .and_then(|value| value.to_str().ok()),
            Some(expected_etag.as_str())
        );
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["session"]["permission_mode"], "auto");
        assert_eq!(body["session"]["bypass_permissions"], true);

        let persisted = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session");
        assert_eq!(
            persisted.metadata.get("permission.requested_mode"),
            Some(&"auto".to_string())
        );
        assert_eq!(
            persisted.metadata.get("permission.effective_mode"),
            Some(&"auto".to_string())
        );
        assert!(persisted
            .metadata
            .get("permission.policy_revision")
            .is_some_and(|revision| revision.parse::<u64>().is_ok()));
        assert_eq!(
            persisted.metadata.get("permission.executor_mapping"),
            Some(&"bamboo_runtime:auto".to_string())
        );
        assert!(persisted
            .metadata
            .get("permission.transitioned_at")
            .is_some_and(|timestamp| chrono::DateTime::parse_from_rfc3339(timestamp).is_ok()));
        let runtime = persisted.agent_runtime_state.expect("runtime state");
        assert_eq!(
            runtime.effective_permission_mode(),
            bamboo_domain::SessionPermissionMode::Auto
        );
        let indexed = state
            .session_store
            .get_index_entry(&id)
            .await
            .expect("index entry");
        assert_eq!(
            indexed.permission_mode,
            bamboo_domain::SessionPermissionMode::Auto
        );
    }

    #[actix_web::test]
    async fn execution_profile_patch_is_atomic_versioned_and_rejects_stale_writes() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);
        let initial_version = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session")
            .metadata_version;
        let initial_etag = format!("\"{initial_version}\"");

        let updated = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, initial_etag.as_str()))
                .set_json(serde_json::json!({
                    "model": "shared",
                    "provider": "provider-b",
                    "reasoning_effort": "xhigh"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(updated.status(), StatusCode::OK);
        let updated_etag = format!("\"{}\"", initial_version.saturating_add(1));
        assert_eq!(
            updated
                .headers()
                .get(header::ETAG)
                .and_then(|value| value.to_str().ok()),
            Some(updated_etag.as_str())
        );
        let body: Value = test::read_body_json(updated).await;
        assert_eq!(body["session"]["model"], "shared");
        assert_eq!(body["session"]["model_ref"]["provider"], "provider-b");
        assert_eq!(body["session"]["reasoning_effort"], "xhigh");

        let stale = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, initial_etag.as_str()))
                .set_json(serde_json::json!({
                    "model": "other",
                    "provider": "provider-c",
                    "clear_reasoning_effort": true
                }))
                .to_request(),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            stale
                .headers()
                .get(header::ETAG)
                .and_then(|value| value.to_str().ok()),
            Some(updated_etag.as_str())
        );

        let persisted = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session");
        assert_eq!(persisted.metadata_version, initial_version + 1);
        assert_eq!(persisted.model, "shared");
        assert_eq!(
            persisted
                .model_ref
                .as_ref()
                .map(|model| model.provider.as_str()),
            Some("provider-b")
        );
        assert_eq!(
            persisted.reasoning_effort,
            Some(bamboo_domain::ReasoningEffort::Xhigh)
        );
    }

    async fn supervisor_profile_test_state(home: &Path) -> web::Data<AppState> {
        let state = web::Data::new(AppState::new(home.into()).await.unwrap());
        state
            .storage
            .get_or_create_default_supervisor("original-model")
            .await
            .unwrap();
        state
    }

    fn park_supervisor_permission(session: &mut Session) {
        session.add_message(Message::tool_result(
            "permission",
            serde_json::json!({
                "status": "awaiting_permission_approval",
                "permission_request": {"request_generation": "new-question"},
            })
            .to_string(),
        ));
        session.set_pending_question_with_source(
            "permission".into(),
            "Write".into(),
            "Allow the write?".into(),
            vec!["Approve".into(), "Deny".into()],
            false,
            PendingQuestionSource::PauseTool,
        );
    }

    #[actix_web::test]
    async fn supervisor_profile_patch_preserves_a_question_parked_by_another_store() {
        let home = tempdir().unwrap();
        let state = supervisor_profile_test_state(home.path()).await;
        let id = DEFAULT_SUPERVISOR_SESSION_ID;
        let other = bamboo_storage::SessionStoreV2::new(home.path().into())
            .await
            .unwrap();
        let mut parked = other.load_session(id).await.unwrap().unwrap();
        let initial_version = parked.metadata_version;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let hook_key = super::patch_test_hooks::execution_profile_key(&state.app_data_dir, id);
        let hook = super::patch_test_hooks::install(&hook_key);
        let request = test::TestRequest::patch()
            .uri(&format!("/api/v1/sessions/{id}"))
            .insert_header((header::IF_MATCH, format!("\"{initial_version}\"")))
            .set_json(serde_json::json!({
                "model_ref": {"provider": "example-provider", "model": "updated-model"},
                "reasoning_effort": "high",
            }))
            .to_request();
        let publish = async {
            hook.reached.notified().await;
            park_supervisor_permission(&mut parked);
            other.save_session(&parked).await.unwrap();
            hook.resume.notify_one();
        };
        let (response, ()) = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            tokio::join!(test::call_service(&app, request), publish)
        })
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let current = other.load_session(id).await.unwrap().unwrap();
        assert_eq!(
            current.pending_question, parked.pending_question,
            "the profile update erased the independently parked question"
        );
        assert_eq!(
            serde_json::to_value(&current.messages).unwrap(),
            serde_json::to_value(&parked.messages).unwrap()
        );
        assert_eq!(current.model, "updated-model");
        assert_eq!(current.provider_name().as_deref(), Some("example-provider"));
        assert_eq!(
            current.reasoning_effort,
            Some(bamboo_domain::ReasoningEffort::High)
        );
        assert_eq!(current.metadata_version, initial_version + 1);
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn supervisor_profile_patch_checks_cas_and_preserves_the_committed_permission_answer() {
        use bamboo_domain::{CONSUMED_RESPONSE_OCCURRENCES_KEY, ONCE_RESPONSE_HANDOFF_KEY};
        use bamboo_engine::session_app::respond::{
            acquire_pending_response_guard, submit_resumable_permission_response_checked_guarded,
        };
        use bamboo_engine::session_app::types::RespondInput;
        use bamboo_tools::permission::{
            PermissionDecision, PermissionDecisionKind, PermissionDecisionReceipt,
        };
        use std::sync::Arc;

        let home = tempdir().unwrap();
        let state = supervisor_profile_test_state(home.path()).await;
        let id = DEFAULT_SUPERVISOR_SESSION_ID;
        let other = Arc::new(
            bamboo_storage::SessionStoreV2::new(home.path().into())
                .await
                .unwrap(),
        );
        let repo = bamboo_engine::SessionRepository::new(
            Default::default(),
            other.clone(),
            Arc::new(bamboo_storage::LockedSessionStore::new(other.clone())),
        );
        let mut parked = other.load_session(id).await.unwrap().unwrap();
        park_supervisor_permission(&mut parked);
        other.save_session(&parked).await.unwrap();
        let initial_version = parked.metadata_version;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let profile_request = |version| {
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, format!("\"{version}\"")))
                .set_json(serde_json::json!({"reasoning_effort": "high"}))
                .to_request()
        };
        let receipt = PermissionDecisionReceipt {
            session_id: id.into(),
            decision: PermissionDecision {
                request_id: "permission".into(),
                request_generation: "new-question".into(),
                decision: PermissionDecisionKind::DenyOnce,
                matcher_id: None,
                expected_policy_revision: None,
                confirm_global: false,
            },
            decided_at: chrono::Utc::now(),
        };
        let hook_key = super::patch_test_hooks::execution_profile_key(&state.app_data_dir, id);
        let hook = super::patch_test_hooks::install(&hook_key);
        let publish = async {
            hook.reached.notified().await;
            parked.model = "concurrent-model".into();
            parked.set_provider_name("concurrent-provider");
            parked.metadata_version += 1;
            other.save_session(&parked).await.unwrap();
            let guard = acquire_pending_response_guard(id).await;
            let (answered, _, _, _) = submit_resumable_permission_response_checked_guarded(
                &repo,
                RespondInput {
                    session_id: id.into(),
                    user_response: "Deny".into(),
                    model: None,
                    model_ref: None,
                    provider: None,
                    reasoning_effort: None,
                },
                Some(receipt.decision.request_id.clone()),
                receipt.clone(),
                &guard,
            )
            .await
            .unwrap();
            hook.resume.notify_one();
            answered
        };
        let (response, answered) =
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                tokio::join!(
                    test::call_service(&app, profile_request(initial_version)),
                    publish
                )
            })
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            response
                .headers()
                .get(header::ETAG)
                .unwrap()
                .to_str()
                .unwrap(),
            format!("\"{}\"", answered.metadata_version)
        );
        assert_eq!(answered.metadata_version, initial_version + 1);
        let unchanged = other.load_session(id).await.unwrap().unwrap();
        assert_eq!(unchanged.reasoning_effort, answered.reasoning_effort);
        assert_eq!(unchanged.metadata_version, answered.metadata_version);
        let response = test::call_service(&app, profile_request(answered.metadata_version)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let current = other.load_session(id).await.unwrap().unwrap();
        assert_eq!(current.model, "concurrent-model");
        assert_eq!(
            current.provider_name().as_deref(),
            Some("concurrent-provider")
        );
        assert_eq!(
            current.reasoning_effort,
            Some(bamboo_domain::ReasoningEffort::High)
        );
        assert_eq!(current.metadata_version, answered.metadata_version + 1);
        assert!(current.pending_question.is_none());
        assert_eq!(
            serde_json::to_value(&current.messages).unwrap(),
            serde_json::to_value(&answered.messages).unwrap()
        );
        assert_eq!(
            current.messages.last().unwrap().metadata.as_ref().unwrap()
                ["permission_decision_receipt"],
            serde_json::to_value(receipt).unwrap()
        );
        for key in [
            CONSUMED_RESPONSE_OCCURRENCES_KEY,
            ONCE_RESPONSE_HANDOFF_KEY,
            "clarification_resume_pending",
        ] {
            assert_eq!(
                current.metadata.get(key).unwrap(),
                answered.metadata.get(key).unwrap(),
                "{key}"
            );
        }
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn typed_permission_mode_requires_cas_and_rejects_stale_reordering() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);
        let initial_version = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session")
            .metadata_version;
        let initial_etag = format!("\"{initial_version}\"");

        let missing = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .set_json(serde_json::json!({"permission_mode": "auto"}))
                .to_request(),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::PRECONDITION_REQUIRED);

        let first = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, initial_etag.as_str()))
                .set_json(serde_json::json!({"permission_mode": "auto"}))
                .to_request(),
        )
        .await;
        assert_eq!(first.status(), StatusCode::OK);

        // A delayed request prepared from the same original snapshot must not
        // overwrite the newer Auto choice merely because it arrived later.
        let stale = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, initial_etag.as_str()))
                .set_json(serde_json::json!({"permission_mode": "default"}))
                .to_request(),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
        let next_etag = format!("\"{}\"", initial_version.saturating_add(1));
        assert_eq!(
            stale
                .headers()
                .get(header::ETAG)
                .and_then(|value| value.to_str().ok()),
            Some(next_etag.as_str())
        );

        let persisted = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session");
        assert_eq!(
            persisted.metadata_version,
            initial_version.saturating_add(1)
        );
        assert_eq!(
            persisted
                .agent_runtime_state
                .as_ref()
                .map(bamboo_domain::AgentRuntimeState::effective_permission_mode),
            Some(bamboo_domain::SessionPermissionMode::Auto)
        );
    }

    #[actix_web::test]
    async fn mixed_field_patch_rejects_permission_write_that_loses_an_interleaving_cas() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);
        let initial_version = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session")
            .metadata_version;
        let hook = super::patch_test_hooks::install(&id);

        let mixed_request = test::TestRequest::patch()
            .uri(&format!("/api/v1/sessions/{id}"))
            .insert_header((header::IF_MATCH, format!("\"{initial_version}\"")))
            .set_json(serde_json::json!({
                "title": "mixed request title",
                "permission_mode": "auto"
            }))
            .to_request();
        let mixed = test::call_service(&app, mixed_request);
        let interleaving = async {
            hook.reached.notified().await;
            let response = test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{id}"))
                    .insert_header((
                        header::IF_MATCH,
                        format!("\"{}\"", initial_version.saturating_add(1)),
                    ))
                    .set_json(serde_json::json!({"permission_mode": "bypass"}))
                    .to_request(),
            )
            .await;
            hook.resume.notify_one();
            response
        };
        let (mixed_response, interleaving_response) = futures::join!(mixed, interleaving);

        assert_eq!(interleaving_response.status(), StatusCode::OK);
        assert_eq!(mixed_response.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            mixed_response
                .headers()
                .get(header::ETAG)
                .and_then(|value| value.to_str().ok()),
            Some(format!("\"{}\"", initial_version.saturating_add(2)).as_str())
        );

        let persisted = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session");
        assert_eq!(persisted.title, "mixed request title");
        assert_eq!(
            persisted.metadata_version,
            initial_version.saturating_add(2)
        );
        assert_eq!(
            persisted
                .agent_runtime_state
                .as_ref()
                .map(bamboo_domain::AgentRuntimeState::effective_permission_mode),
            Some(bamboo_domain::SessionPermissionMode::Bypass)
        );
        assert_eq!(
            persisted.metadata.get("permission.requested_mode"),
            Some(&"bypass".to_string())
        );
    }

    #[actix_web::test]
    async fn no_op_earlier_field_does_not_blindly_advance_permission_cas_token() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);
        let initial = state.storage.load_session(&id).await.unwrap().unwrap();
        let initial_version = initial.metadata_version;
        let initial_audit =
            bamboo_domain::PermissionAuditSnapshot::from_metadata(&initial.metadata);
        let hook = super::patch_test_hooks::install(&id);

        let no_op_then_auto = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, format!("\"{initial_version}\"")))
                .set_json(serde_json::json!({
                    "title": initial.title,
                    "permission_mode": "auto"
                }))
                .to_request(),
        );
        let interleaving = async {
            hook.reached.notified().await;
            let response = test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{id}"))
                    .insert_header((header::IF_MATCH, format!("\"{initial_version}\"")))
                    .set_json(serde_json::json!({"pinned": true}))
                    .to_request(),
            )
            .await;
            hook.resume.notify_one();
            response
        };
        let (stale_auto, third_party) = futures::join!(no_op_then_auto, interleaving);

        assert_eq!(third_party.status(), StatusCode::OK);
        assert_eq!(stale_auto.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            stale_auto.headers().get(header::ETAG).unwrap(),
            format!("\"{}\"", initial_version + 1).as_str()
        );
        let persisted = state.storage.load_session(&id).await.unwrap().unwrap();
        assert_eq!(persisted.metadata_version, initial_version + 1);
        assert!(persisted.pinned);
        assert_eq!(
            persisted
                .agent_runtime_state
                .as_ref()
                .map(bamboo_domain::AgentRuntimeState::effective_permission_mode)
                .unwrap_or_default(),
            bamboo_domain::SessionPermissionMode::Default
        );
        assert_eq!(
            bamboo_domain::PermissionAuditSnapshot::from_metadata(&persisted.metadata),
            initial_audit
        );
    }

    #[actix_web::test]
    async fn workspace_then_interleaving_write_makes_mixed_auto_patch_stale() {
        let state = new_state().await;
        let first = tempdir().expect("first workspace");
        let second = tempdir().expect("second workspace");
        let project = state
            .project_store
            .create_with_project_path(
                "Mixed CAS Project",
                None,
                first.path().to_string_lossy(),
                vec![binding(second.path())],
            )
            .expect("Project");
        let session_id = "workspace-mixed-permission-cas";
        seed_session(&state, session_id, Some(&project.id), Some(first.path())).await;
        let initial = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        let initial_audit =
            bamboo_domain::PermissionAuditSnapshot::from_metadata(&initial.metadata);
        let hook = super::patch_test_hooks::install(session_id);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let workspace_then_auto = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "workspace_path": second.path(),
                    "permission_mode": "auto"
                }))
                .to_request(),
        );
        let interleaving = async {
            hook.reached.notified().await;
            let response = test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{session_id}"))
                    .insert_header((header::IF_MATCH, "\"1\""))
                    .set_json(serde_json::json!({"pinned": true}))
                    .to_request(),
            )
            .await;
            hook.resume.notify_one();
            response
        };
        let (stale_auto, third_party) = futures::join!(workspace_then_auto, interleaving);

        assert_eq!(third_party.status(), StatusCode::OK);
        assert_eq!(stale_auto.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(stale_auto.headers().get(header::ETAG).unwrap(), "\"2\"");
        let persisted = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.metadata_version, 2);
        assert!(persisted.pinned);
        assert_eq!(
            persisted.workspace_path_meta().as_deref(),
            Some(display(second.path()).as_str())
        );
        assert_eq!(
            persisted
                .agent_runtime_state
                .as_ref()
                .map(bamboo_domain::AgentRuntimeState::effective_permission_mode)
                .unwrap_or_default(),
            bamboo_domain::SessionPermissionMode::Default
        );
        assert_eq!(
            bamboo_domain::PermissionAuditSnapshot::from_metadata(&persisted.metadata),
            initial_audit
        );
    }

    #[actix_web::test]
    async fn permission_patch_rejects_ambiguous_new_and_legacy_fields() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);
        let before = state
            .storage
            .load_session(&id)
            .await
            .expect("load initial session")
            .expect("initial session");

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .set_json(serde_json::json!({
                    "permission_mode": "auto",
                    "bypass_permissions": true
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let persisted = state
            .storage
            .load_session(&id)
            .await
            .expect("load")
            .expect("session");
        assert_eq!(persisted.metadata_version, before.metadata_version);
        assert_eq!(persisted.agent_runtime_state, before.agent_runtime_state);
    }

    async fn seed_session(
        state: &web::Data<AppState>,
        session_id: &str,
        project_id: Option<&bamboo_domain::ProjectId>,
        workspace: Option<&Path>,
    ) {
        let mut session = bamboo_agent_core::Session::new(session_id, "model");
        session.title = "Original title".to_string();
        if let Some(project_id) = project_id {
            session.set_project_id_meta(project_id.to_string());
        }
        if let Some(workspace) = workspace {
            session.set_workspace_path_meta(display(workspace));
            session.metadata.insert(
                bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
                bamboo_engine::project_context::WorkspaceSource::Explicit
                    .as_str()
                    .to_string(),
            );
        }
        state
            .storage
            .save_session(&session)
            .await
            .expect("seed session");
        state.sessions.insert(
            session_id.to_string(),
            std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session)),
        );
    }

    async fn seed_scope_workflow(
        state: &web::Data<AppState>,
        session_id: &str,
    ) -> std::sync::Arc<bamboo_skills::store::SkillStore> {
        let mut session = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        let workspace = session.workspace_path_meta().map(std::path::PathBuf::from);
        let project = state
            .project_context_resolver
            .resolve(&session, workspace.as_deref())
            .await
            .unwrap();
        let store = if let Some(project) = project {
            state
                .skill_manager
                .store_for_project_workspace(
                    &project.project.id,
                    &project.project.home,
                    project.workspace.as_deref(),
                )
                .await
                .unwrap()
        } else {
            state
                .skill_manager
                .store_for_workspace(workspace.as_deref())
                .await
                .unwrap()
        };
        store
            .pin_current_activation(session_id, &["review".into()], None)
            .await
            .unwrap();
        let snapshot = store.export_activation_snapshot(session_id).await.unwrap();
        let entry = &snapshot.skills["review"].catalog_entry;
        session.set_selected_skill_ids(vec!["review".into()]);
        if session.messages.is_empty() {
            session.add_message(bamboo_agent_core::Message::user("Keep the prior request"));
            session.add_message(bamboo_agent_core::Message::assistant(
                "Keep the prior result",
                None,
            ));
        }
        session.metadata.insert(
            bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY.into(),
            serde_json::to_string(&bamboo_skills::WorkflowSelection {
                id: entry.id.clone(),
                source: entry.source,
                revision: entry.revision,
                args: serde_json::json!({}),
            })
            .unwrap(),
        );
        let active: bamboo_skills::ActiveWorkflow = serde_json::from_value(serde_json::json!({
            "id": entry.id, "source": entry.source, "revision": entry.revision,
            "kind": "instruction", "args": {}, "invoked_by": "user",
            "activated_at": chrono::Utc::now(), "status": "active",
        }))
        .unwrap();
        session.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.into(),
            serde_json::to_string(&active).unwrap(),
        );
        session.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY.into(),
            serde_json::to_string(&bamboo_skills::DurableWorkflowActivation {
                active,
                snapshot: snapshot.clone(),
            })
            .unwrap(),
        );
        session.metadata.insert(
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY.into(),
            serde_json::to_string(&snapshot).unwrap(),
        );
        state.storage.save_session(&session).await.unwrap();
        state.sessions.insert(
            session_id.into(),
            std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session)),
        );
        store
    }

    fn assert_scope_workflow_retired(session: &bamboo_agent_core::Session) {
        for key in [
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY,
            bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY,
            bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY,
            bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY,
        ] {
            assert!(
                !session.metadata.contains_key(key),
                "old recovery key: {key}"
            );
        }
        assert_eq!(session.selected_skill_ids(), Some(vec!["review".into()]));
        let event: Value = serde_json::from_str(
            &session.metadata[bamboo_skills::WORKFLOW_ACTIVATION_EVENT_METADATA_KEY],
        )
        .unwrap();
        assert_eq!(event["reason"], "resource_scope_changed");
    }

    #[actix_web::test]
    async fn resource_scope_patch_retires_workflow_and_preserves_native_ceiling_after_restart() {
        for project_change in [true, false] {
            let state = new_state().await;
            let original_workspace = tempdir().unwrap();
            let target_workspace = tempdir().unwrap();
            let original = state
                .project_store
                .create_with_project_path(
                    "Original",
                    None,
                    original_workspace.path().to_string_lossy(),
                    if project_change {
                        Vec::new()
                    } else {
                        vec![binding(target_workspace.path())]
                    },
                )
                .unwrap();
            let target = if project_change {
                state
                    .project_store
                    .create_with_project_path(
                        "Target",
                        None,
                        target_workspace.path().to_string_lossy(),
                        Vec::new(),
                    )
                    .unwrap()
            } else {
                original.clone()
            };
            let id = if project_change {
                "scope-retire-project"
            } else {
                "scope-retire-workspace"
            };
            seed_session(
                &state,
                id,
                Some(&original.id),
                Some(original_workspace.path()),
            )
            .await;
            let old_store = seed_scope_workflow(&state, id).await;
            let before = state.storage.load_session(id).await.unwrap().unwrap();
            assert!(before
                .metadata
                .contains_key(bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY));
            assert!(!before.messages.is_empty());
            let app = test::init_service(
                App::new()
                    .app_data(state.clone())
                    .configure(configure_routes),
            )
            .await;
            let response = test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{id}"))
                    .insert_header((header::IF_MATCH, "\"0\""))
                    .set_json(if project_change {
                        serde_json::json!({
                            "project_id": target.id,
                            "workspace_path": target_workspace.path(),
                        })
                    } else {
                        serde_json::json!({"workspace_path": target_workspace.path()})
                    })
                    .to_request(),
            )
            .await;
            let status = response.status();
            let response_body: Value = test::read_body_json(response).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "PATCH error: {}",
                response_body["error"]
            );
            let session = state.storage.load_session(id).await.unwrap().unwrap();
            assert_scope_workflow_retired(&session);
            assert_eq!(
                session.project_id_meta().as_deref(),
                Some(target.id.as_str())
            );
            assert_eq!(
                session.workspace_path_meta(),
                Some(display(target_workspace.path()))
            );
            assert!(old_store.activation_descriptor(id).await.is_none());
            assert_eq!(
                serde_json::to_value(&session.messages).unwrap(),
                serde_json::to_value(&before.messages).unwrap()
            );
            let restarted = bamboo_storage::SessionStoreV2::new(state.app_data_dir.clone())
                .await
                .unwrap();
            let restored = restarted.load_session(id).await.unwrap().unwrap();
            assert_scope_workflow_retired(&restored);
            assert_eq!(
                serde_json::to_value(&restored.messages).unwrap(),
                serde_json::to_value(&before.messages).unwrap()
            );
        }
    }

    #[actix_web::test]
    async fn resource_scope_patch_noop_and_stale_version_preserve_workflow_authority() {
        let state = new_state().await;
        let workspace = tempdir().unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Current",
                None,
                workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let id = "scope-retire-noop";
        seed_session(&state, id, Some(&project.id), Some(workspace.path())).await;
        let old_store = seed_scope_workflow(&state, id).await;
        let before = state.storage.load_session(id).await.unwrap().unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        for (version, status) in [
            ("\"0\"", StatusCode::OK),
            ("\"99\"", StatusCode::PRECONDITION_FAILED),
        ] {
            let response = test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{id}"))
                    .insert_header((header::IF_MATCH, version))
                    .set_json(serde_json::json!({"project_id": project.id}))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), status);
            let after = state.storage.load_session(id).await.unwrap().unwrap();
            assert_eq!(after.metadata, before.metadata);
            assert_eq!(after.metadata_version, before.metadata_version);
            assert!(old_store.activation_descriptor(id).await.is_some());
        }
    }

    #[actix_web::test]
    async fn resource_scope_patch_same_directory_source_tag_keeps_existing_pin() {
        let state = new_state().await;
        let workspace = tempdir().unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Current",
                None,
                workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let id = "scope-retire-source-tag";
        let mut session = bamboo_agent_core::Session::new(id, "model");
        session.set_project_id_meta(project.id.to_string());
        session.set_workspace_path_meta(display(workspace.path()));
        session.metadata.insert(
            bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.into(),
            bamboo_engine::project_context::WorkspaceSource::ProjectDefault
                .as_str()
                .into(),
        );
        state.storage.save_session(&session).await.unwrap();
        let store = seed_scope_workflow(&state, id).await;
        let before = state.storage.load_session(id).await.unwrap().unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({"workspace_path": workspace.path()}))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let after = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(after.metadata_version, 1);
        assert_eq!(
            after.metadata[bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY],
            before.metadata[bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY]
        );
        assert_eq!(
            after.metadata[bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY],
            before.metadata[bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY]
        );
        assert!(store.activation_descriptor(id).await.is_some());
    }

    #[actix_web::test]
    async fn resource_scope_patch_cancellation_finishes_before_next_scope_activation() {
        let state = new_state().await;
        let original_workspace = tempdir().unwrap();
        let target_workspace = tempdir().unwrap();
        let original = state
            .project_store
            .create_with_project_path(
                "Original",
                None,
                original_workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let target = state
            .project_store
            .create_with_project_path(
                "Target",
                None,
                target_workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let id = "scope-retire-cancel";
        seed_session(
            &state,
            id,
            Some(&original.id),
            Some(original_workspace.path()),
        )
        .await;
        let old_store = seed_scope_workflow(&state, id).await;
        let workspace_before = bamboo_agent_core::workspace_state::peek_workspace(id);
        let mut feed = state.account_sink.subscribe();
        let hook = super::patch_test_hooks::install(&format!("scope-saved:{id}"));
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let target_id = target.id.clone();
        let target_path = display(target_workspace.path());
        let caller = actix_web::rt::spawn(async move {
            test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{id}"))
                    .insert_header((header::IF_MATCH, "\"0\""))
                    .set_json(serde_json::json!({
                        "project_id": target_id,
                        "workspace_path": target_path,
                    }))
                    .to_request(),
            )
            .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), hook.reached.notified())
            .await
            .unwrap();
        assert_scope_workflow_retired(&state.storage.load_session(id).await.unwrap().unwrap());
        assert!(old_store.activation_descriptor(id).await.is_some());
        assert_eq!(
            bamboo_agent_core::workspace_state::peek_workspace(id),
            workspace_before
        );
        assert!(feed.try_recv().is_err());
        // Poll the same owner used by chat/execute while the durable commit is
        // paused. Its later activation must wait for all old-scope cleanup.
        let mut next_owner = Box::pin(state.persistence.acquire_lock(id));
        assert!(
            std::future::poll_fn(|cx| {
                std::task::Poll::Ready(
                    std::future::Future::poll(next_owner.as_mut(), cx).is_pending(),
                )
            })
            .await,
            "the post-save commit must still own the session"
        );
        caller.abort();
        let _ = caller.await;
        hook.resume.notify_one();
        let guard = tokio::time::timeout(std::time::Duration::from_secs(5), next_owner)
            .await
            .expect("detached commit must release its owner");
        assert!(old_store.activation_descriptor(id).await.is_none());
        let cached = state.sessions.get(id).unwrap().read().clone();
        assert_scope_workflow_retired(&cached);
        assert_eq!(
            cached.project_id_meta().as_deref(),
            Some(target.id.as_str())
        );
        assert_eq!(
            cached.workspace_path_meta(),
            Some(display(target_workspace.path()))
        );
        let expected_workspace = std::fs::canonicalize(target_workspace.path()).unwrap();
        assert_eq!(
            bamboo_agent_core::workspace_state::peek_workspace(id).as_deref(),
            Some(expected_workspace.as_path())
        );
        let event = tokio::time::timeout(std::time::Duration::from_secs(1), feed.recv())
            .await
            .expect("detached commit must publish its account event")
            .unwrap();
        assert!(matches!(
            &event.event,
            bamboo_agent_core::AgentEvent::SessionProjectUpdated {
                session_id: event_session_id,
                project_id: Some(event_project_id),
                workspace_path: Some(event_workspace),
                metadata_version: 1,
            } if event_session_id == id
                && event_project_id == target.id.as_str()
                && event_workspace == &display(target_workspace.path())
        ));
        let new_store = seed_scope_workflow(&state, id).await;
        assert!(!std::sync::Arc::ptr_eq(&old_store, &new_store));
        drop(guard);
        tokio::task::yield_now().await;
        assert!(old_store.activation_descriptor(id).await.is_none());
        assert!(
            new_store.activation_descriptor(id).await.is_some(),
            "the completed old-scope commit must not retire the next activation"
        );
    }

    #[actix_web::test]
    async fn root_context_fence_project_patch_rejects_final_store_race_without_publication() {
        let state = new_state().await;
        let workspace = tempdir().unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Requested Project",
                None,
                workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let winner_project = state
            .project_store
            .create("Competing Project", None)
            .unwrap();
        let id = "http-root-context-race";
        seed_session(&state, id, None, None).await;
        let workflow_store = seed_scope_workflow(&state, id).await;
        let cached_before = state.sessions.get(id).unwrap().value().clone();
        let workspace_before = bamboo_agent_core::workspace_state::peek_workspace(id);
        let second = bamboo_storage::SessionStoreV2::new(state.app_data_dir.clone())
            .await
            .unwrap();
        let mut winner = second.load_session(id).await.unwrap().unwrap();
        winner.set_project_id_meta(winner_project.id.to_string());
        winner.metadata_version += 1;
        let path = state
            .app_data_dir
            .join("sessions")
            .join(id)
            .join("session.json");
        let history_before = std::fs::read(&path).unwrap();
        let mut feed = state.account_sink.subscribe();
        let hook = super::patch_test_hooks::install(&format!("project-save:{id}"));
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let patch = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({"project_id":project.id, "title":"Must not publish"}))
                .to_request(),
        );
        let compete = async {
            tokio::time::timeout(std::time::Duration::from_secs(5), hook.reached.notified())
                .await
                .unwrap();
            second.save_runtime_state(&winner).await.unwrap();
            hook.resume.notify_one();
        };
        let (response, ()) = tokio::join!(patch, compete);
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "session_authority_conflict");
        assert!(std::sync::Arc::ptr_eq(
            &cached_before,
            state.sessions.get(id).unwrap().value()
        ));
        assert_eq!(
            bamboo_agent_core::workspace_state::peek_workspace(id),
            workspace_before
        );
        assert_eq!(std::fs::read(path).unwrap(), history_before);
        let persisted = second.load_root_authority(id).await.unwrap().unwrap();
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(winner_project.id.as_str())
        );
        assert_eq!(persisted.metadata_version, 1);
        assert_eq!(persisted.title, "Original title");
        assert!(
            workflow_store.activation_descriptor(id).await.is_some(),
            "a rejected scope save must preserve the existing pin"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), feed.recv())
                .await
                .is_err(),
            "rejected Project/Title mutation must not publish an account event"
        );
    }

    #[actix_web::test]
    async fn root_context_fence_project_and_workspace_patch_overflow_preserves_state() {
        let state = new_state().await;
        let project_path = tempdir().unwrap();
        let project = state
            .project_store
            .create_with_project_path(
                "Overflow Project",
                None,
                project_path.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let workspace = tempdir().unwrap();
        let id = "http-root-context-overflow";
        let mut session = bamboo_agent_core::Session::new(id, "model");
        session.metadata_version = u64::MAX;
        state.storage.save_session(&session).await.unwrap();
        let cached = std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session.clone()));
        state.sessions.insert(id.to_string(), cached.clone());
        let before = serde_json::to_vec(&session).unwrap();
        let mut feed = state.account_sink.subscribe();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        for request in [
            serde_json::json!({"project_id":project.id}),
            serde_json::json!({"workspace_path":workspace.path().to_string_lossy()}),
        ] {
            let response = test::call_service(
                &app,
                test::TestRequest::patch()
                    .uri(&format!("/api/v1/sessions/{id}"))
                    .insert_header((header::IF_MATCH, format!("\"{}\"", u64::MAX)))
                    .set_json(request)
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body: Value = test::read_body_json(response).await;
            assert_eq!(body["error"]["code"], "session_metadata_revision_exhausted");
            let persisted = state.storage.load_session(id).await.unwrap().unwrap();
            assert_eq!(
                serde_json::to_value(&persisted).unwrap(),
                serde_json::from_slice::<Value>(&before).unwrap()
            );
            assert!(std::sync::Arc::ptr_eq(
                &cached,
                state.sessions.get(id).unwrap().value()
            ));
        }
        assert!(bamboo_agent_core::workspace_state::peek_workspace(id).is_none());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), feed.recv())
                .await
                .is_err()
        );
    }

    #[actix_web::test]
    async fn patch_with_matching_if_match_succeeds_and_bumps_etag() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);

        // GET exposes the current ETag ("0").
        let get = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{id}"))
                .to_request(),
        )
        .await;
        let etag = get
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_eq!(etag, "\"0\"");

        // PATCH with If-Match: "0" succeeds and returns the bumped ETag.
        let patch = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, etag))
                .set_json(serde_json::json!({ "title": "Renamed" }))
                .to_request(),
        )
        .await;
        assert_eq!(patch.status(), StatusCode::OK);
        assert_eq!(
            patch.headers().get(header::ETAG).unwrap().to_str().unwrap(),
            "\"1\""
        );
    }

    #[actix_web::test]
    async fn patch_with_stale_if_match_returns_412() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);

        // Advance the version once (no precondition).
        let first = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .set_json(serde_json::json!({ "pinned": true }))
                .to_request(),
        )
        .await;
        assert_eq!(first.status(), StatusCode::OK);

        // A stale If-Match ("0") must now be rejected with 412 + current ETag.
        let stale = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "title": "Should Fail" }))
                .to_request(),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            stale.headers().get(header::ETAG).unwrap().to_str().unwrap(),
            "\"1\""
        );
        let body: Value = test::read_body_json(stale).await;
        assert_eq!(body["current_version"], 1);
    }

    #[actix_web::test]
    async fn explicit_null_clears_malformed_legacy_project_membership() {
        let state = new_state().await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let id = create_session!(app);

        let mut session = state
            .storage
            .load_session(&id)
            .await
            .expect("load session")
            .expect("session exists");
        session.set_project_id_meta("../malformed");
        session.metadata_version = session.metadata_version.checked_add(1).unwrap();
        let malformed_version = session.metadata_version;
        state
            .storage
            .save_session(&session)
            .await
            .expect("persist malformed legacy Project id");

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, format!("\"{malformed_version}\"")))
                .set_json(serde_json::json!({ "project_id": null }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);

        let reloaded = state
            .storage
            .load_session(&id)
            .await
            .expect("reload session")
            .expect("session exists");
        assert!(
            reloaded.project_id_meta().is_none(),
            "explicit null must clear even a malformed legacy value"
        );
        assert_eq!(reloaded.metadata_version, malformed_version + 1);
    }

    #[actix_web::test]
    async fn project_reassignment_rejects_cross_project_workspace_without_persistence() {
        let state = new_state().await;
        let workspace = tempdir().expect("workspace");
        let owner = state
            .project_store
            .create_with_bindings(
                "Workspace Owner",
                None,
                vec![bamboo_domain::WorkspaceBinding {
                    path: workspace.path().to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .expect("workspace owner");
        let target = state
            .project_store
            .create("Target Project", None)
            .expect("target Project");
        let mut session = bamboo_agent_core::Session::new("project-reassign-conflict", "model");
        session.title = "Original title".to_string();
        session.set_project_id_meta(owner.id.to_string());
        session.set_workspace_path_meta(workspace.path().to_string_lossy().into_owned());
        session.messages.push(bamboo_agent_core::Message::system(
            "ORIGINAL PROJECT PROMPT",
        ));
        let original_version = session.metadata_version;
        let original_prompt = session.messages[0].content.clone();
        let original_workspace = session.workspace_path_meta();
        state
            .storage
            .save_session(&session)
            .await
            .expect("persist session");
        state.sessions.insert(
            session.id.clone(),
            std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session)),
        );
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri("/api/v1/sessions/project-reassign-conflict")
                .insert_header((header::IF_MATCH, format!("\"{original_version}\"")))
                .set_json(serde_json::json!({
                    "project_id": target.id,
                    "title": "Must not persist"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "project_workspace_conflict");
        assert_eq!(body["owner_project_id"], owner.id.to_string());

        let reloaded = state
            .storage
            .load_session("project-reassign-conflict")
            .await
            .expect("reload")
            .expect("session exists");
        assert_eq!(
            reloaded.project_id_meta().as_deref(),
            Some(owner.id.as_str())
        );
        assert_eq!(reloaded.metadata_version, original_version);
        assert_eq!(reloaded.title, "Original title");
        assert_eq!(reloaded.workspace_path_meta(), original_workspace);
        assert_eq!(reloaded.messages[0].content, original_prompt);
    }

    #[actix_web::test]
    async fn project_reassignment_uses_target_path_but_unassignment_still_checks_global_default() {
        let state = new_state().await;
        let workspace = tempdir().expect("default workspace");
        let target_path = tempdir().expect("target Project path");
        let owner = state
            .project_store
            .create_with_bindings(
                "Default Owner",
                None,
                vec![bamboo_domain::WorkspaceBinding {
                    path: workspace.path().to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .expect("owner Project");
        let target = state
            .project_store
            .create_with_project_path(
                "Other Project",
                None,
                target_path.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("target Project");
        state.config.write().await.default_work_area = Some(bamboo_config::DefaultWorkAreaConfig {
            path: Some(workspace.path().to_string_lossy().into_owned()),
        });

        let unassigned =
            bamboo_agent_core::Session::new("project-reassign-default-assigned", "model");
        state.storage.save_session(&unassigned).await.unwrap();
        let mut assigned =
            bamboo_agent_core::Session::new("project-reassign-default-unassigned", "model");
        assigned.set_project_id_meta(owner.id.to_string());
        state.storage.save_session(&assigned).await.unwrap();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{}", unassigned.id))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({"project_id": target.id}))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let persisted = state
            .storage
            .load_session(&unassigned.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(target.id.as_str())
        );
        assert_eq!(
            persisted.workspace_path_meta().as_deref(),
            target.project_path.as_deref()
        );
        assert_eq!(
            persisted
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str),
            Some("project_default")
        );

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{}", assigned.id))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({"project_id": null}))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "project_workspace_conflict");
        assert_eq!(body["owner_project_id"], owner.id.as_str());
        let persisted = state
            .storage
            .load_session(&assigned.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(owner.id.as_str())
        );
        assert_eq!(persisted.metadata_version, 0);
        assert!(persisted.workspace_path_meta().is_none());
    }

    #[actix_web::test]
    async fn project_unassignment_rejects_cross_project_runtime_workspace_without_persistence() {
        let state = new_state().await;
        let workspace = tempdir().expect("runtime workspace");
        let owner = state
            .project_store
            .create_with_bindings(
                "Runtime Workspace Owner",
                None,
                vec![bamboo_domain::WorkspaceBinding {
                    path: workspace.path().to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .expect("workspace owner");
        let mut session =
            bamboo_agent_core::Session::new("project-reassign-runtime-workspace", "model");
        session.title = "Original title".to_string();
        session.set_project_id_meta(owner.id.to_string());
        state
            .storage
            .save_session(&session)
            .await
            .expect("persist session without workspace metadata");
        let published = bamboo_agent_core::workspace_state::publish_resolved_workspace(
            &session.id,
            workspace.path().to_path_buf(),
        );
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri("/api/v1/sessions/project-reassign-runtime-workspace")
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "project_id": null,
                    "title": "Must not persist"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "project_workspace_conflict");
        assert_eq!(body["owner_project_id"], owner.id.as_str());

        let persisted = state
            .storage
            .load_session("project-reassign-runtime-workspace")
            .await
            .expect("load session")
            .expect("session exists");
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(owner.id.as_str())
        );
        assert_eq!(persisted.metadata_version, 0);
        assert_eq!(persisted.title, "Original title");
        assert!(persisted.workspace_path_meta().is_none());
        assert_eq!(
            bamboo_agent_core::workspace_state::peek_workspace(
                "project-reassign-runtime-workspace"
            )
            .as_deref(),
            Some(published.as_path())
        );
    }

    #[actix_web::test]
    async fn successful_project_reassignment_publishes_replayable_event_and_survives_rebuild() {
        let state = new_state().await;
        let project = state
            .project_store
            .create("Assigned Project", None)
            .expect("Project");
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let session_id = create_session!(app);
        let mut feed = state.account_sink.subscribe();

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "project_id": project.id }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);

        let persisted = state
            .storage
            .load_session(&session_id)
            .await
            .expect("load")
            .expect("session exists");
        let indexed = state
            .session_store
            .get_index_entry(&session_id)
            .await
            .expect("index entry");
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(project.id.as_str())
        );
        assert_eq!(indexed.project_id.as_deref(), Some(project.id.as_str()));

        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let event = feed.recv().await.expect("Project event");
                if matches!(
                    &event.event,
                    bamboo_agent_core::AgentEvent::SessionProjectUpdated {
                        session_id: event_session_id,
                        project_id: Some(event_project_id),
                        metadata_version,
                        ..
                    } if event_session_id == session_id.as_str()
                        && event_project_id == project.id.as_str()
                        && *metadata_version == persisted.metadata_version
                ) {
                    break;
                }
            }
        })
        .await
        .expect("Project event timeout");

        state
            .session_store
            .edit_session_index_for_test(&session_id, |row| {
                assert!(row.take().is_some());
            })
            .await
            .expect("remove the derived index row");
        let rebuilt = bamboo_storage::SessionStoreV2::new(state.app_data_dir.clone())
            .await
            .expect("open session store");
        rebuilt
            .rebuild_index_from_disk()
            .await
            .expect("rebuild session list");
        let rebuilt_entry = rebuilt
            .get_index_entry(&session_id)
            .await
            .expect("rebuilt entry");
        assert_eq!(
            rebuilt_entry.project_id.as_deref(),
            Some(project.id.as_str())
        );
    }

    #[actix_web::test]
    async fn project_reassignment_rejects_execute_startup_before_runner_reservation() {
        let state = new_state().await;
        let original = state
            .project_store
            .create("Original Project", None)
            .expect("original Project");
        let target = state
            .project_store
            .create("Target Project", None)
            .expect("target Project");
        let mut session = bamboo_agent_core::Session::new("project-reassign-starting", "model");
        session.set_project_id_meta(original.id.to_string());
        state
            .storage
            .save_session(&session)
            .await
            .expect("persist session");

        // Reproduce the precise execute startup window deterministically:
        // Chat execution acquires the persistence lock, registers startup ownership,
        // then releases the lock before the runner reservation appears.
        let persistence_guard = state.persistence.acquire_lock(&session.id).await;
        let startup_guard =
            crate::handlers::agent::events::begin_execute_startup(state.as_ref(), &session.id);
        drop(persistence_guard);

        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri("/api/v1/sessions/project-reassign-starting")
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "project_id": target.id }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "session_project_running_conflict");

        let persisted = state
            .storage
            .load_session("project-reassign-starting")
            .await
            .expect("load")
            .expect("session");
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(original.id.as_str())
        );
        assert_eq!(persisted.metadata_version, 0);
        drop(startup_guard);
    }

    #[actix_web::test]
    async fn workspace_patch_persists_assigned_bound_switch_across_get_list_restart_and_event() {
        let state = new_state().await;
        let first = tempdir().expect("first workspace");
        let second = tempdir().expect("second workspace");
        let project = state
            .project_store
            .create_with_project_path(
                "Multi-workspace Project",
                None,
                first.path().to_string_lossy(),
                vec![binding(second.path())],
            )
            .expect("Project");
        let session_id = "workspace-patch-assigned";
        seed_session(&state, session_id, Some(&project.id), Some(first.path())).await;
        let mut feed = state.account_sink.subscribe();
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "workspace_path": second.path()
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get(header::ETAG).unwrap(), "\"1\"");
        let response_body: Value = test::read_body_json(response).await;
        let expected_workspace = display(second.path());
        assert_eq!(response_body["session"]["project_id"], project.id.as_str());
        assert_eq!(
            response_body["session"]["workspace_path"],
            expected_workspace.as_str()
        );

        let persisted = state
            .storage
            .load_session(session_id)
            .await
            .expect("load")
            .expect("session");
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(project.id.as_str()),
            "ordinary Workspace switching must not change Project membership"
        );
        assert_eq!(
            persisted.workspace_path_meta().as_deref(),
            Some(expected_workspace.as_str())
        );
        assert_eq!(persisted.metadata_version, 1);
        assert_eq!(
            persisted
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str),
            Some("explicit")
        );

        let index_entry = state
            .session_store
            .get_index_entry(session_id)
            .await
            .expect("index entry");
        assert_eq!(
            index_entry.workspace_path.as_deref(),
            Some(expected_workspace.as_str())
        );
        assert_eq!(index_entry.project_id.as_deref(), Some(project.id.as_str()));

        let get = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .to_request(),
        )
        .await;
        let get_body: Value = test::read_body_json(get).await;
        assert_eq!(
            get_body["session"]["workspace_path"],
            expected_workspace.as_str()
        );
        assert_eq!(get_body["session"]["project_id"], project.id.as_str());

        let list = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions")
                .to_request(),
        )
        .await;
        let list_body: Value = test::read_body_json(list).await;
        let listed = list_body["sessions"]
            .as_array()
            .expect("sessions")
            .iter()
            .find(|entry| entry["id"] == session_id)
            .expect("listed session");
        assert_eq!(listed["workspace_path"], expected_workspace.as_str());
        assert_eq!(listed["project_id"], project.id.as_str());

        let event = tokio::time::timeout(std::time::Duration::from_secs(1), feed.recv())
            .await
            .expect("workspace event timeout")
            .expect("workspace event");
        assert!(matches!(
            &event.event,
            bamboo_agent_core::AgentEvent::SessionProjectUpdated {
                session_id: event_session_id,
                project_id: Some(event_project_id),
                workspace_path: Some(event_workspace),
                metadata_version: 1,
            } if event_session_id == session_id
                && event_project_id == project.id.as_str()
                && event_workspace == &expected_workspace
        ));

        let restarted = bamboo_storage::SessionStoreV2::new(state.app_data_dir.clone())
            .await
            .expect("restart session store");
        let restarted_session = restarted
            .load_session(session_id)
            .await
            .expect("restart load")
            .expect("restart session");
        assert_eq!(
            restarted_session.workspace_path_meta().as_deref(),
            Some(expected_workspace.as_str())
        );
        assert_eq!(
            restarted
                .get_index_entry(session_id)
                .await
                .expect("restart index")
                .workspace_path
                .as_deref(),
            Some(expected_workspace.as_str())
        );
    }

    #[actix_web::test]
    async fn workspace_patch_allows_unassigned_unbound_path_without_assigning_project() {
        let state = new_state().await;
        let first = tempdir().expect("first workspace");
        let second = tempdir().expect("second workspace");
        let session_id = "workspace-patch-unassigned";
        seed_session(&state, session_id, None, Some(first.path())).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "workspace_path": second.path() }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = test::read_body_json(response).await;
        assert!(body["session"]["project_id"].is_null());
        assert_eq!(body["session"]["workspace_path"], display(second.path()));

        let persisted = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        assert!(persisted.project_id_meta().is_none());
        assert_eq!(
            persisted.workspace_path_meta().as_deref(),
            Some(display(second.path()).as_str())
        );
        assert_eq!(persisted.metadata_version, 1);
    }

    #[actix_web::test]
    async fn workspace_patch_rejects_cross_project_path_without_partial_update() {
        let state = new_state().await;
        let own_workspace = tempdir().expect("own workspace");
        let foreign_workspace = tempdir().expect("foreign workspace");
        let own = state
            .project_store
            .create_with_project_path(
                "Own Project",
                None,
                own_workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("own Project");
        let foreign = state
            .project_store
            .create_with_project_path(
                "Foreign Project",
                None,
                foreign_workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("foreign Project");
        let session_id = "workspace-patch-foreign";
        seed_session(
            &state,
            session_id,
            Some(&own.id),
            Some(own_workspace.path()),
        )
        .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "workspace_path": foreign_workspace.path(),
                    "title": "Must not persist"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], "project_workspace_conflict");
        assert_eq!(body["owner_project_id"], foreign.id.as_str());
        assert_eq!(body["session_project_id"], own.id.as_str());

        let persisted = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            Some(own.id.as_str())
        );
        assert_eq!(
            persisted.workspace_path_meta().as_deref(),
            Some(display(own_workspace.path()).as_str())
        );
        assert_eq!(persisted.title, "Original title");
        assert_eq!(persisted.metadata_version, 0);
    }

    #[actix_web::test]
    async fn workspace_patch_rejects_archived_running_invalid_and_unbound_targets() {
        // Archived Project.
        let archived_state = new_state().await;
        let archived_workspace = tempdir().expect("archived workspace");
        let archived_switch = tempdir().expect("archived switch");
        let archived = archived_state
            .project_store
            .create_with_project_path(
                "Archived Project",
                None,
                archived_workspace.path().to_string_lossy(),
                vec![binding(archived_switch.path())],
            )
            .expect("archived Project");
        archived_state
            .project_store
            .archive(&archived.id, archived.revision)
            .expect("archive Project");
        seed_session(
            &archived_state,
            "workspace-patch-archived",
            Some(&archived.id),
            Some(archived_workspace.path()),
        )
        .await;
        let archived_app = test::init_service(
            App::new()
                .app_data(archived_state.clone())
                .configure(configure_routes),
        )
        .await;
        let archived_response = test::call_service(
            &archived_app,
            test::TestRequest::patch()
                .uri("/api/v1/sessions/workspace-patch-archived")
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "workspace_path": archived_switch.path()
                }))
                .to_request(),
        )
        .await;
        assert_eq!(archived_response.status(), StatusCode::CONFLICT);
        let archived_body: Value = test::read_body_json(archived_response).await;
        assert_eq!(archived_body["error"]["code"], "project_archived");

        // Running session.
        let running_state = new_state().await;
        let running_workspace = tempdir().expect("running workspace");
        let running_switch = tempdir().expect("running switch");
        let running_project = running_state
            .project_store
            .create_with_project_path(
                "Running Project",
                None,
                running_workspace.path().to_string_lossy(),
                vec![binding(running_switch.path())],
            )
            .expect("running Project");
        let running_id = "workspace-patch-running";
        seed_session(
            &running_state,
            running_id,
            Some(&running_project.id),
            Some(running_workspace.path()),
        )
        .await;
        let mut runner = AgentRunner::new();
        runner.status = AgentStatus::Running;
        running_state
            .agent_runners
            .write()
            .await
            .insert(running_id.to_string(), runner);
        let running_app = test::init_service(
            App::new()
                .app_data(running_state.clone())
                .configure(configure_routes),
        )
        .await;
        let running_response = test::call_service(
            &running_app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{running_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "workspace_path": running_switch.path() }))
                .to_request(),
        )
        .await;
        assert_eq!(running_response.status(), StatusCode::CONFLICT);
        let running_body: Value = test::read_body_json(running_response).await;
        assert_eq!(
            running_body["error"]["code"],
            "session_project_running_conflict"
        );

        // Invalid and unbound paths.
        let validation_state = new_state().await;
        let bound_workspace = tempdir().expect("bound workspace");
        let unbound_workspace = tempdir().expect("unbound workspace");
        let validation_project = validation_state
            .project_store
            .create_with_project_path(
                "Validation Project",
                None,
                bound_workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("validation Project");
        let validation_id = "workspace-patch-validation";
        seed_session(
            &validation_state,
            validation_id,
            Some(&validation_project.id),
            Some(bound_workspace.path()),
        )
        .await;
        let validation_app = test::init_service(
            App::new()
                .app_data(validation_state.clone())
                .configure(configure_routes),
        )
        .await;
        let missing = bound_workspace.path().join("missing");
        let invalid_response = test::call_service(
            &validation_app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{validation_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "workspace_path": missing }))
                .to_request(),
        )
        .await;
        assert_eq!(invalid_response.status(), StatusCode::BAD_REQUEST);
        let invalid_body: Value = test::read_body_json(invalid_response).await;
        assert_eq!(invalid_body["error"]["code"], "workspace_invalid");

        let unbound_response = test::call_service(
            &validation_app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{validation_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "workspace_path": unbound_workspace.path()
                }))
                .to_request(),
        )
        .await;
        assert_eq!(unbound_response.status(), StatusCode::CONFLICT);
        let unbound_body: Value = test::read_body_json(unbound_response).await;
        assert_eq!(unbound_body["error"]["code"], "project_workspace_unbound");
        assert_eq!(
            unbound_body["session_project_id"],
            validation_project.id.as_str()
        );

        for (state, session_id, expected_workspace) in [
            (
                &archived_state,
                "workspace-patch-archived",
                archived_workspace.path(),
            ),
            (&running_state, running_id, running_workspace.path()),
            (&validation_state, validation_id, bound_workspace.path()),
        ] {
            let persisted = state
                .storage
                .load_session(session_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                persisted.workspace_path_meta().as_deref(),
                Some(display(expected_workspace).as_str())
            );
            assert_eq!(persisted.metadata_version, 0);
        }
    }

    #[actix_web::test]
    async fn combined_project_workspace_patch_validates_atomically_against_target_project() {
        let state = new_state().await;
        let original_workspace = tempdir().expect("original workspace");
        let target_workspace = tempdir().expect("target workspace");
        let unbound_workspace = tempdir().expect("unbound workspace");
        let original = state
            .project_store
            .create_with_project_path(
                "Original Project",
                None,
                original_workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("original Project");
        let target = state
            .project_store
            .create_with_project_path(
                "Target Project",
                None,
                target_workspace.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("target Project");
        let session_id = "workspace-patch-combined";
        seed_session(
            &state,
            session_id,
            Some(&original.id),
            Some(original_workspace.path()),
        )
        .await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let rejected = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "project_id": target.id,
                    "workspace_path": unbound_workspace.path(),
                    "title": "Must not persist"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(rejected.status(), StatusCode::CONFLICT);
        let rejected_body: Value = test::read_body_json(rejected).await;
        assert_eq!(rejected_body["error"]["code"], "project_workspace_unbound");
        assert_eq!(
            rejected_body["session_project_id"],
            target.id.as_str(),
            "combined validation must use the target Project"
        );
        let unchanged = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            unchanged.project_id_meta().as_deref(),
            Some(original.id.as_str())
        );
        assert_eq!(
            unchanged.workspace_path_meta().as_deref(),
            Some(display(original_workspace.path()).as_str())
        );
        assert_eq!(unchanged.title, "Original title");
        assert_eq!(unchanged.metadata_version, 0);

        let accepted = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({
                    "project_id": target.id,
                    "workspace_path": target_workspace.path()
                }))
                .to_request(),
        )
        .await;
        assert_eq!(accepted.status(), StatusCode::OK);
        let changed = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            changed.project_id_meta().as_deref(),
            Some(target.id.as_str())
        );
        assert_eq!(
            changed.workspace_path_meta().as_deref(),
            Some(display(target_workspace.path()).as_str())
        );
        assert_eq!(changed.metadata_version, 1);
    }

    #[actix_web::test]
    async fn workspace_patch_requires_if_match_and_rejects_stale_version() {
        let state = new_state().await;
        let first = tempdir().expect("first workspace");
        let second = tempdir().expect("second workspace");
        let project = state
            .project_store
            .create_with_project_path(
                "CAS Project",
                None,
                first.path().to_string_lossy(),
                vec![binding(second.path())],
            )
            .expect("Project");
        let session_id = "workspace-patch-cas";
        seed_session(&state, session_id, Some(&project.id), Some(first.path())).await;
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let missing = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .set_json(serde_json::json!({ "workspace_path": second.path() }))
                .to_request(),
        )
        .await;
        assert_eq!(
            missing.status(),
            actix_web::http::StatusCode::PRECONDITION_REQUIRED
        );
        assert_eq!(
            state
                .storage
                .load_session(session_id)
                .await
                .unwrap()
                .unwrap()
                .workspace_path_meta()
                .as_deref(),
            Some(display(first.path()).as_str())
        );

        let accepted = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "workspace_path": second.path() }))
                .to_request(),
        )
        .await;
        assert_eq!(accepted.status(), StatusCode::OK);

        let stale = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{session_id}"))
                .insert_header((header::IF_MATCH, "\"0\""))
                .set_json(serde_json::json!({ "workspace_path": first.path() }))
                .to_request(),
        )
        .await;
        assert_eq!(stale.status(), StatusCode::PRECONDITION_FAILED);
        assert_eq!(stale.headers().get(header::ETAG).unwrap(), "\"1\"");
        let stale_body: Value = test::read_body_json(stale).await;
        assert_eq!(stale_body["current_version"], 1);
        let persisted = state
            .storage
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            persisted.workspace_path_meta().as_deref(),
            Some(display(second.path()).as_str())
        );
        assert_eq!(persisted.metadata_version, 1);
    }
}
