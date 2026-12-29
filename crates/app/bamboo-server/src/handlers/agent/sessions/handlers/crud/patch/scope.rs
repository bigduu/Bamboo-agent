#[cfg(test)]
use super::patch_test_hooks;
use super::{
    is_session_running, load_for_patch, metadata_revision_exhausted, precondition_failed,
    session_not_found, AppState, PatchSessionRequest,
};
use crate::app_state::ticket_application::project_manager::manager_matches;
use actix_web::{web, HttpResponse, Result};
use bamboo_engine::project_context::{
    ProjectContextError, ProjectContextResolver, SessionProjectIdentity, WorkspaceSource,
    WORKSPACE_SOURCE_METADATA_KEY,
};

fn project_context_error_response(error: ProjectContextError) -> HttpResponse {
    crate::project_context::render_project_context_error(error, |error| {
        tracing::error!(%error, "failed to resolve Project context for reassignment");
    })
}

// Reject with the original HTTP response, or continue with the revision
// from the joint Project/Workspace commit. The caller still owns later fields.
pub(super) async fn apply(
    state: &web::Data<AppState>,
    session_id: &str,
    req: &PatchSessionRequest,
    expected_version: &mut u64,
) -> Result<Option<HttpResponse>> {
    let guard = state.persistence.acquire_lock(session_id).await;
    if is_session_running(state, session_id).await
        || state.workflow_runs.scope_change_is_blocked(session_id)
        || crate::handlers::agent::events::execute_startup_is_in_flight(state.as_ref(), session_id)
    {
        return Ok(Some(HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "session_project_running_conflict",
                "message": "A running or starting session cannot change Project or Workspace"
            },
            "session_id": session_id,
        }))));
    }
    let Some(mut session) = load_for_patch(state, session_id, "Project/Workspace").await? else {
        return Ok(Some(session_not_found(session_id)));
    };

    if session.metadata_version != *expected_version {
        return Ok(Some(precondition_failed(
            session_id,
            session.metadata_version,
        )));
    }

    let current_project = match ProjectContextResolver::session_project_identity(&session) {
        SessionProjectIdentity::Assigned(project_id) => Some(project_id),
        SessionProjectIdentity::Unassigned => None,
        SessionProjectIdentity::Invalid { raw, message } if req.project_id.is_none() => {
            let error = ProjectContextError::InvalidProjectIdentity { raw, message };
            return Ok(Some(project_context_error_response(error)));
        }
        // An explicit reassignment (including `null`) is the recovery path
        // for malformed legacy membership.
        SessionProjectIdentity::Invalid { .. } => None,
    };
    let target = match req.project_id.as_ref() {
        Some(Some(raw)) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Ok(Some(crate::error::json_error(
                    actix_web::http::StatusCode::BAD_REQUEST,
                    "project_id must be a non-empty opaque Project id or null",
                )));
            }
            let project_id = match trimmed.parse::<bamboo_domain::ProjectId>() {
                Ok(project_id) => project_id,
                Err(_) => {
                    return Ok(Some(crate::error::json_error(
                        actix_web::http::StatusCode::BAD_REQUEST,
                        "invalid Project id",
                    )));
                }
            };
            let project = match state.project_store.get(&project_id) {
                Ok(project) => project,
                Err(bamboo_projects::ProjectStoreError::NotFound(_)) => {
                    return Ok(Some(crate::error::json_error(
                        actix_web::http::StatusCode::NOT_FOUND,
                        "target Project not found",
                    )));
                }
                Err(error) => {
                    return Err(crate::error::json_internal_server_error(format!(
                        "Failed to validate target Project: {error}"
                    )));
                }
            };
            if project.status != bamboo_domain::ProjectStatus::Active {
                return Ok(Some(HttpResponse::Conflict().json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "project_archived",
                        "message": "Sessions can only be assigned to an active Project"
                    },
                    "project_id": project_id,
                }))));
            }
            Some(project_id)
        }
        Some(None) => None,
        None => current_project.clone(),
    };
    let membership_changed = match target.as_ref() {
        Some(target) => current_project.as_ref() != Some(target),
        None => session.project_id_meta().is_some(),
    };
    if let Some(current_project) = current_project.as_ref().filter(|_| membership_changed) {
        match state.project_store.get(current_project) {
            Ok(project) if manager_matches(&project, &session) => {
                return Ok(Some(HttpResponse::Conflict().json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "project_manager_membership_fixed",
                        "message": "A Project Manager must stay in its Project"
                    },
                    "session_id": session_id,
                    "project_id": current_project,
                }))));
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
    let current_source = WorkspaceSource::from_metadata(
        session
            .metadata
            .get(WORKSPACE_SOURCE_METADATA_KEY)
            .map(String::as_str),
    );
    let (final_workspace, source) = if let Some(requested_workspace) = req.workspace_path.as_deref()
    {
        match crate::project_context::validate_explicit_session_workspace_with_resolver(
            &state.project_store,
            target.as_ref(),
            requested_workspace,
            &state.workspace_resolver,
        ) {
            Ok(workspace) => (Some(workspace), Some(WorkspaceSource::Explicit)),
            Err(error) => {
                return Ok(Some(
                    crate::project_context::session_workspace_error_response(error),
                ));
            }
        }
    } else {
        // An inherited path belongs to the previous Project. Only a
        // session path can be validated as an override on the new one.
        let override_path = current_workspace
            .as_deref()
            .filter(|_| current_source != WorkspaceSource::ProjectDefault);
        match crate::project_context::validate_workspace_assignment_with_resolver(
            &state.project_store,
            target.as_ref(),
            override_path,
            &state.workspace_resolver,
        ) {
            Ok(workspace) => (
                workspace,
                (target.is_some() && override_path.is_none())
                    .then_some(WorkspaceSource::ProjectDefault),
            ),
            Err(error) => {
                return crate::project_context::project_workspace_error_response(error)
                    .map(Some)
                    .map_err(|error| {
                        crate::error::json_internal_server_error(format!(
                            "Failed to validate workspace Project ownership: {error}"
                        ))
                    })
            }
        }
    };
    let final_workspace_display = final_workspace
        .as_deref()
        .map(bamboo_config::paths::path_to_display_string);
    let path_changed = current_workspace.as_deref() != final_workspace_display.as_deref();
    let workspace_changed = req.workspace_path.is_some()
        && (path_changed || (target.is_some() && current_source != WorkspaceSource::Explicit));
    if !membership_changed && !workspace_changed {
        return Ok(None);
    }
    let Some(next_version) = session.metadata_version.checked_add(1) else {
        return Ok(Some(metadata_revision_exhausted(session_id)));
    };
    if membership_changed {
        match target {
            Some(project_id) => session.set_project_id_meta(project_id.to_string()),
            None => session.clear_project_id_meta(),
        }
    }
    if let Some(workspace) = final_workspace_display {
        session.set_workspace_path_meta(workspace);
        if let Some(source) = source {
            session
                .metadata
                .insert(WORKSPACE_SOURCE_METADATA_KEY.into(), source.as_str().into());
        }
    }
    session.metadata_version = next_version;
    session.updated_at = chrono::Utc::now();
    // A new source tag on the same path is a metadata edit only.
    let workflow_scope_changed = membership_changed || path_changed;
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
        return Ok(Some(project_context_error_response(error)));
    }

    #[cfg(test)]
    patch_test_hooks::pause_after_authoritative_fields(&format!("project-save:{session_id}")).await;

    let commit = tokio::spawn(publish_session_scope(
        state.clone(),
        session_id.to_owned(),
        session,
        workflow_scope_changed,
        guard,
    ));
    // The next field must use the version that was just saved.
    *expected_version = match commit.await {
        Ok(Ok(version)) => version,
        Ok(Err(error))
            if error
                .get_ref()
                .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()) =>
        {
            return Ok(Some(HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "session_authority_conflict",
                    "message": "Session context changed; reload before updating Project or Workspace"
                },
                "session_id": session_id,
            }))));
        }
        Ok(Err(error)) => {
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
    Ok(None)
}

// The detached save keeps the session lock until pins, cache, workspace and
// event describe the durable scope. The caller only needs the next revision.
async fn publish_session_scope(
    state: web::Data<AppState>,
    session_id: String,
    session: bamboo_domain::Session,
    workflow_scope_changed: bool,
    _guard: bamboo_storage::session_merge::SessionLockGuard,
) -> std::io::Result<u64> {
    state.persistence.storage().save_session(&session).await?;
    #[cfg(test)]
    patch_test_hooks::pause_after_authoritative_fields(&format!("scope-saved:{session_id}")).await;
    if workflow_scope_changed {
        state
            .skill_manager
            .store()
            .release_activation_across_cached_scopes(&session_id)
            .await;
    }
    let metadata_version = session.metadata_version;
    let project_id = session.project_id_meta();
    let workspace_path = session.workspace_path_meta();
    let workspace = match workspace_path.as_deref().map(std::path::PathBuf::from) {
        Some(path) => Some(tokio::fs::canonicalize(&path).await.unwrap_or(path)),
        None => None,
    };
    state.sessions.insert(
        session_id.clone(),
        std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session)),
    );
    if let Some(workspace) = workspace {
        state.workspace_resolver.publish_resolved_workspace(
            &session_id,
            workspace,
            "session_metadata_patch",
        );
    }
    state.account_sink.record(
        Some(&session_id),
        &bamboo_agent_core::AgentEvent::SessionProjectUpdated {
            session_id: session_id.clone(),
            project_id,
            workspace_path,
            metadata_version,
        },
    );
    Ok(metadata_version)
}
