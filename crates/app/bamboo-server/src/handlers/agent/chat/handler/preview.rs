//! Read-only chat checks. A successful preview is a set of defaults and
//! request fields. No session snapshot escapes to the locked write path.
use super::*;
use crate::handlers::agent::paced_loop::{self, LoopChatInput};
use bamboo_domain::{ProjectId, Session};
use bamboo_engine::project_context::{
    ProjectContextResolver, SessionProjectIdentity, WorkspaceSource,
};
use bamboo_engine::session_app::types::ChatTurnInput;

pub(super) struct Preview {
    pub(super) input: ChatTurnInput,
    pub(super) config: bamboo_config::Config,
    pub(super) defaults: Option<bamboo_engine::ModelRoster>,
    pub(super) global_default_prompt: String,
    pub(super) session_fallback_path: Option<String>,
    pub(super) goal_command: Option<GoalCommand>,
    pub(super) loop_prompt: bool,
}

pub(super) fn invalid_identity(session_id: &str, raw: &str, message: &str) -> HttpResponse {
    HttpResponse::BadRequest().json(serde_json::json!({
        "error": {
            "type": "api_error",
            "code": "invalid_project_identity",
            "message": format!(
                "Session carries an invalid Project identity '{raw}': {message}"
            )
        },
        "session_id": session_id,
    }))
}

// A Project default is re-resolved against current Project configuration.
// Only a genuine session choice can win over it on a future request.
pub(super) fn session_workspace(session: &Session) -> Option<String> {
    use bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY;
    session.workspace_path_meta().filter(|_| {
        session
            .metadata
            .get(WORKSPACE_SOURCE_METADATA_KEY)
            .map(String::as_str)
            != Some(WorkspaceSource::ProjectDefault.as_str())
    })
}

struct Membership {
    project: Option<ProjectId>,
    workspace: Option<String>,
}

fn workspace_error(error: crate::project_context::ProjectWorkspaceValidationError) -> HttpResponse {
    use crate::project_context::{
        ProjectWorkspaceValidationError as Error, SessionWorkspaceValidationError,
    };
    match error {
        Error::Invalid {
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

        Error::Conflict {
            workspace,
            owner_project_id,
            session_project_id,
        } => crate::project_context::session_workspace_error_response(
            SessionWorkspaceValidationError::Conflict {
                workspace,
                owner_project_id,
                session_project_id,
            },
        ),
        Error::Store(bamboo_projects::ProjectStoreError::AmbiguousWorkspace(error)) => {
            crate::project_context::workspace_ambiguity_response(error)
        }
        Error::Store(error) => {
            tracing::error!(%error, "failed to validate workspace Project ownership");
            crate::error::json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to validate workspace Project ownership",
            )
        }
    }
}

impl Chat<'_> {
    async fn commands(&self) -> ResponseResult<(bool, Option<GoalCommand>)> {
        let Chat { state, req, .. } = *self;
        let loop_command = paced_loop::parse_chat_command(&req.message);
        let goal_command = parse_goal_command(&req.message);
        if req.expected_root_mode.is_some()
            && (matches!(loop_command, Some(LoopChatInput::Control(_))) || goal_command.is_some())
        {
            return Err(Box::new(crate::error::json_error(
                actix_web::http::StatusCode::BAD_REQUEST,
                "Expected Root mode requires a chat message",
            )));
        }
        let loop_prompt = match loop_command {
            Some(LoopChatInput::Control(command)) => {
                // Controls have no queued User turn to carry a change. Keep
                // explicit repeats of the current value compatible.
                if let (Ok(id), Some(requested)) = (
                    paced_loop::validate_chat_request(req),
                    req.root_orchestration_prompt,
                ) {
                    match state.storage.load_session(id).await {
                        Ok(Some(current))
                            if current.accepts_queued_root_delegation()
                                && current.root_orchestration_prompt_enabled() != requested =>
                        {
                            return Err(Box::new(delegation_control_conflict()));
                        }
                        Err(error) => {
                            return Err(Box::new(crate::error::json_error(
                                actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
                                format!("Cannot verify Root delegation guidance: {error}"),
                            )))
                        }
                        _ => {}
                    }
                }
                return Err(Box::new(
                    paced_loop::handle_chat_command(state, req, command).await,
                ));
            }
            Some(LoopChatInput::Natural) => {
                if let Err(message) = paced_loop::validate_chat_request(req) {
                    return Err(Box::new(HttpResponse::BadRequest().json(
                        serde_json::json!({"error": crate::error::error_value(message)}),
                    )));
                }
                true
            }
            None => false,
        };

        Ok((loop_prompt, goal_command))
    }

    async fn membership(&self) -> ResponseResult<Option<Membership>> {
        let Chat {
            state, session_id, ..
        } = *self;
        let existing = match state.storage.load_session(session_id).await {
            Ok(Some(session)) => session,
            Ok(None) => return Ok(None),
            Err(error) => {
                tracing::error!(%error, "failed to load chat session for Project validation");
                return Err(Box::new(crate::error::json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "Failed to validate session Project membership",
                )));
            }
        };
        if let Some(response) =
            crate::handlers::agent::sessions::SessionSummary::execution_conflict(&existing)
        {
            return Err(Box::new(response));
        }

        let project = match ProjectContextResolver::session_project_identity(&existing) {
            SessionProjectIdentity::Assigned(id) => Some(id),
            SessionProjectIdentity::Unassigned => None,
            SessionProjectIdentity::Invalid { raw, message } => {
                return Err(invalid_identity(session_id, &raw, &message).into())
            }
        };
        Ok(Some(Membership {
            project,
            workspace: session_workspace(&existing),
        }))
    }

    fn project(&self, current: Option<&Membership>) -> ResponseResult<Option<ProjectId>> {
        let Chat {
            state,
            req,
            session_id,
            ..
        } = *self;
        let existing_project_id = current.and_then(|value| value.project.as_ref());
        if let Some(project_id) = req.project_id.as_ref() {
            match state.project_store.get(project_id) {
                Ok(project) if project.status == bamboo_domain::ProjectStatus::Active => {}
                Ok(_) => {
                    return Err(Box::new(HttpResponse::Conflict().json(serde_json::json!({
                        "error": {
                            "type": "api_error",
                            "code": "project_archived",
                            "message": "Sessions can only be created in an active Project"
                        },
                        "project_id": project_id,
                    }))));
                }
                Err(bamboo_projects::ProjectStoreError::NotFound(_)) => {
                    return Err(Box::new(crate::error::json_error(
                        actix_web::http::StatusCode::NOT_FOUND,
                        "target Project not found",
                    )));
                }
                Err(error) => {
                    tracing::error!(%error, "failed to validate chat Project");
                    return Err(Box::new(crate::error::json_error(
                        actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                        "Failed to validate target Project",
                    )));
                }
            }
            if current.is_some() && existing_project_id != Some(project_id) {
                return Err(Box::new(HttpResponse::Conflict().json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "session_project_reassignment_required",
                        "message": "Chat cannot change Project membership; use PATCH /sessions/{id}"
                    },
                    "session_id": session_id,
                    "current_project_id": existing_project_id,
                    "requested_project_id": project_id,
                }))));
            }
        }

        Ok(req
            .project_id
            .clone()
            .or_else(|| existing_project_id.cloned()))
    }

    // Resolve explicit input in both phases, using the identity available to
    // the caller at that phase. A concurrent PATCH may have changed it.
    pub(super) fn explicit_workspace(
        &self,
        project: Option<&ProjectId>,
        requested: &str,
    ) -> ResponseResult<String> {
        let state = self.state;
        let path = crate::project_context::validate_explicit_session_workspace_with_resolver(
            &state.project_store,
            project,
            requested,
            &state.workspace_resolver,
        )
        .map_err(crate::project_context::session_workspace_error_response)?;
        Ok(bamboo_config::paths::path_to_display_string(&path))
    }

    fn workspace(
        &self,
        project: Option<&ProjectId>,
        current: Option<&str>,
    ) -> ResponseResult<Option<String>> {
        if let Some(requested) = self.req.workspace_path.as_deref() {
            return self.explicit_workspace(project, requested).map(Some);
        }
        let path = crate::project_context::validate_workspace_assignment_with_resolver(
            &self.state.project_store,
            project,
            current,
            &self.state.workspace_resolver,
        )
        .map_err(workspace_error)?;
        Ok(path
            .as_deref()
            .map(bamboo_config::paths::path_to_display_string))
    }

    pub(super) async fn preview(&self) -> ResponseResult<Preview> {
        let Chat {
            state,
            req,
            session_id,
            ..
        } = *self;
        #[cfg(test)]
        let barrier = self.barrier;
        let (loop_prompt, goal_command) = self.commands().await?;
        let root_mode_selection = match bamboo_domain::RootThinkingMode::resolve_selection(
            req.thinking_mode,
            req.root_orchestration_only,
        ) {
            Ok(selection) => selection,
            Err(error) => {
                return Err(Box::new(HttpResponse::BadRequest().json(
                    serde_json::json!({
                        "error": {
                            "type": "api_error",
                            "code": "root_thinking_mode_conflict",
                            "message": error.to_string(),
                        }
                    }),
                )));
            }
        };
        #[cfg(test)]
        let finish_load = begin(barrier, Phase::InitialLoad);

        let existing = self.membership().await?;
        #[cfg(test)]
        finish_load();
        let effective_project_id = self.project(existing.as_ref())?;
        let existing_workspace = existing.as_ref().and_then(|m| m.workspace.as_deref());
        let final_workspace_display =
            self.workspace(effective_project_id.as_ref(), existing_workspace)?;
        tracing::debug!(
            "[{}] Chat requested: message_len={}, is_goal_command={}, image_count={}",
            session_id,
            req.message.len(),
            goal_command.is_some(),
            req.images.as_ref().map(|i| i.len()).unwrap_or(0),
        );
        let config_snapshot = state.config.read().await.clone();
        // Resolve the fallback outside the persistence lock. Only the authoritative
        // reload below can tell us whether this turn needs it.
        let requested_model = request::optional_non_empty(req.model.as_deref()).or_else(|| {
            req.model_ref
                .as_ref()
                .and_then(|target| request::optional_non_empty(Some(&target.model)))
        });
        let defaults = requested_model.is_none().then(|| {
            bamboo_engine::resolved_defaults::resolve_default_run_config(
                &config_snapshot,
                &state.provider_registry,
            )
            .model_roster
        });

        let global_default_prompt =
            bamboo_engine::prompt_defaults::read_global_default_system_prompt_template();
        let configured_default_workspace = config_snapshot
            .get_default_work_area_path()
            .as_deref()
            .map(bamboo_config::paths::path_to_display_string);
        let session_fallback_path = state
            .workspace_resolver
            .preview_session_fallback(session_id)
            .as_deref()
            .map(bamboo_config::paths::path_to_display_string);

        let data_dir = Some(state.app_data_dir.clone());
        let mut project_preflight =
            bamboo_agent_core::Session::new(session_id, requested_model.unwrap_or_default());
        if let Some(project_id) = effective_project_id.as_ref() {
            project_preflight.set_project_id_meta(project_id.to_string());
        }
        if let Some(workspace) = final_workspace_display.as_deref() {
            project_preflight.set_workspace_path_meta(workspace);

            let source = if req.workspace_path.is_some() {
                WorkspaceSource::Explicit
            } else if existing_workspace.is_none() && effective_project_id.is_some() {
                WorkspaceSource::ProjectDefault
            } else {
                WorkspaceSource::Session
            };
            project_preflight.metadata.insert(
                bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.to_string(),
                source.as_str().to_string(),
            );
        } else if let Some(workspace) = configured_default_workspace.as_deref() {
            project_preflight.set_workspace_path_meta(workspace);
        } else if let Some(workspace) = session_fallback_path.as_deref() {
            // This owning-state fallback is explicit so Project preflight cannot
            // observe a same-id runtime entry published by another AppState.
            project_preflight.set_workspace_path_meta(workspace);
        }
        #[cfg(test)]
        let finish_preflight = begin(barrier, Phase::ProjectPreflight);
        if let Err(error) = state
            .project_context_resolver
            .refresh_session_prompt_read_only(&mut project_preflight)
            .await
        {
            return Err(Box::new(project_context_error_response(error)));
        }
        #[cfg(test)]
        finish_preflight();
        let workspace_was_explicit = req.workspace_path.is_some();

        ingress::validate_skill_request(req)?;
        // An explicit request value wins; otherwise stamp the durable
        // permission-policy seed for a NEW session. The engine applies this only
        // on the startup branch, so existing sessions stay authoritative.
        let chat_permission_mode = Some(req.permission_mode.unwrap_or_else(|| {
            state
                .permission_checker
                .permission_config()
                .map(|config| config.default_session_permission_mode())
                .unwrap_or_default()
        }));
        let input = ChatTurnInput {
            session_id: session_id.to_owned(),
            project_id: effective_project_id,
            model: requested_model.unwrap_or_default().to_owned(),
            model_ref: req.model_ref.clone(),
            provider: req.provider.clone(),
            reasoning_effort: req.reasoning_effort,
            permission_mode: chat_permission_mode,
            message: req.message.clone(),
            system_prompt: request::optional_non_empty(req.system_prompt.as_deref())
                .map(String::from),
            enhance_prompt: request::optional_non_empty(req.enhance_prompt.as_deref())
                .map(String::from),
            root_orchestration_prompt: req.root_orchestration_prompt,
            root_orchestration_only: root_mode_selection,
            // Preserve field presence. An omitted workspace must be resolved from
            // the fresh durable session after acquiring the lock, not from this
            // lock-free preflight snapshot.
            workspace_path: workspace_was_explicit
                .then(|| project_preflight.workspace_path_meta())
                .flatten(),
            default_workspace_path: configured_default_workspace,
            selected_skill_ids: if req.workflow_selection.is_some() {
                None
            } else {
                req.selected_skill_ids.clone()
            },
            // A typed selection is resolved into a separate candidate below. The
            // authoritative session must retain its current activation until every
            // fallible hook, attachment and message write in this request succeeds.
            workflow_selection: None,
            orchestration_opt_in: req.orchestration_opt_in,
            data_dir,
        };

        Ok(Preview {
            input,
            config: config_snapshot,
            defaults,
            global_default_prompt,
            session_fallback_path,
            goal_command,
            loop_prompt,
        })
    }
}
