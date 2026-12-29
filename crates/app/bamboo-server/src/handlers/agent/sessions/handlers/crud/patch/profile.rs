#[cfg(test)]
use super::patch_test_hooks;
use super::{
    is_session_running, load_for_patch, metadata_revision_exhausted, precondition_failed,
    session_not_found, AppState, PatchSessionRequest,
};
use crate::permission_audit::record_bamboo_runtime_permission_transition_metadata;
use actix_web::{web, HttpResponse, Result};
use bamboo_engine::session_app::provider_model::{
    derive_model_ref, persist_legacy_model_provider, persist_model_ref,
};

enum ConfigPatchError {
    StaleVersion(u64),
    RevisionExhausted,
    InvalidModel(String),
    ActiveUltra,
    PermissionScopeChanged,
    PermissionAudit(bamboo_domain::PermissionAuditRevisionExhausted),
}

pub(super) async fn apply(
    state: &web::Data<AppState>,
    session_id: &str,
    req: &PatchSessionRequest,
    precondition: Option<u64>,
    requested_permission_mode: Option<bamboo_domain::SessionPermissionMode>,
) -> Result<Option<HttpResponse>> {
    let selects_model = req.model_ref.is_some() || req.provider.is_some() || req.model.is_some();
    let edits_reasoning =
        req.reasoning_effort.is_some() || req.clear_reasoning_effort == Some(true);
    let edits_model_profile = selects_model || edits_reasoning;
    if !edits_model_profile && requested_permission_mode.is_none() {
        return Ok(None);
    }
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

    #[cfg(test)]
    if req.permission_mode.is_some() && earlier_authoritative_field {
        patch_test_hooks::pause_after_authoritative_fields(session_id).await;
    }

    // Serialize local commits and cache publication. Model edits also reload
    // under the physical writer lock to preserve concurrent runtime writes.
    let guard = state.persistence.acquire_lock(session_id).await;
    let Some(mut session) = load_for_patch(state, session_id, "config").await? else {
        return Ok(Some(session_not_found(session_id)));
    };
    #[cfg(test)]
    patch_test_hooks::pause_after_authoritative_fields(&patch_test_hooks::execution_profile_key(
        &state.app_data_dir,
        session_id,
    ))
    .await;
    let active_profile = edits_model_profile && is_session_running(state, session_id).await;
    let active_model_config = if active_profile {
        if !bamboo_engine::session_app::provider_model::supports_live_model_selection(&session) {
            return Ok(Some(HttpResponse::Conflict().json(serde_json::json!({
                "error": crate::error::error_value("This running execution has a fixed model assignment"),
                "session_id": session_id,
            }))));
        }
        if selects_model {
            Some(state.config.read().await.clone())
        } else {
            None
        }
    } else {
        None
    };
    let supervisor = session.supervisor_incarnation_id().is_some();
    let edit = |session: &mut bamboo_domain::Session| {
        if let Some(expected) = precondition {
            if session.metadata_version != expected {
                return Err(ConfigPatchError::StaleVersion(session.metadata_version));
            }
        }
        if requested_permission_mode.is_some()
            && req
                .expected_supervisor_dispatch_inheritance
                .is_some_and(|expected| expected != session.supervisor_incarnation_id().is_some())
        {
            return Err(ConfigPatchError::PermissionScopeChanged);
        }

        if active_profile && session.root_orchestration_only_enabled() && edits_reasoning {
            return Err(ConfigPatchError::ActiveUltra);
        }
        let prev_model = session.model.clone();
        let prev_model_ref = session.model_ref.clone();
        let prev_provider = session.provider_name();
        let prev_reasoning = session.reasoning_effort;

        if let Some(model_ref) = request_model_ref.as_ref() {
            persist_model_ref(session, model_ref);
        } else {
            persist_legacy_model_provider(session, req.model.as_deref(), req.provider.as_deref());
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
            .map(|(previous, effective)| (previous, effective, chrono::Utc::now().to_rfc3339()));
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
        let config_changed = model_changed || reasoning_changed || permission_transition.is_some();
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
                if error
                    .get_ref()
                    .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>()) =>
            {
                return Ok(Some(HttpResponse::Conflict().json(serde_json::json!({
                    "error": crate::error::error_value(error.to_string()),
                    "session_id": session_id,
                }))));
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
            return Ok(Some(precondition_failed(session_id, current)));
        }
        Err(ConfigPatchError::RevisionExhausted) => {
            return Ok(Some(metadata_revision_exhausted(session_id)));
        }
        Err(ConfigPatchError::ActiveUltra) => {
            return Ok(Some(HttpResponse::Conflict().json(serde_json::json!({
                "error": crate::error::error_value("Ordinary reasoning effort is locked while Ultra is running"),
                "session_id": session_id,
            }))));
        }
        Err(ConfigPatchError::InvalidModel(detail)) => {
            return Ok(Some(HttpResponse::BadRequest().json(serde_json::json!({
                "error": crate::error::error_value(detail),
                "session_id": session_id,
            }))));
        }
        Err(ConfigPatchError::PermissionScopeChanged) => {
            return Ok(Some(HttpResponse::PreconditionFailed().json(
                serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "session_permission_scope_changed",
                        "message": "Refresh the session permission scope before changing its mode",
                    },
                    "session_id": session_id,
                }),
            )));
        }
        Err(ConfigPatchError::PermissionAudit(error)) => {
            return Err(crate::error::json_internal_server_error(format!(
                "Failed to record permission transition: {error}"
            )));
        }
    };
    let messages_preserved = session.messages.len();
    state.sessions.insert(
        session_id.to_owned(),
        std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session)),
    );
    drop(guard);

    // Only worth a line when something actually changed; a no-op config
    // patch (the common case for repeated/echoed UI writes) stays quiet.
    if model_changed || reasoning_changed {
        tracing::debug!(
            "[{}] patch_session config update saved under lock: messages preserved={}, model_changed={}, reasoning_changed={}",
            session_id,
            messages_preserved,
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
    Ok(None)
}
