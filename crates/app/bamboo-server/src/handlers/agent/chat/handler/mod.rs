use crate::error::ResponseResult;
use actix_web::{web, HttpRequest, HttpResponse, ResponseError};
use bamboo_domain::future::boxed_for_debug;

use super::{ChatRequest, ChatResponse};
use crate::app_state::mutation_idempotency::{PreparedMutationIdempotency, IDEMPOTENCY_KEY_HEADER};
use crate::app_state::session_create_operations::SessionCreateOperationRecord;
use crate::app_state::AppState;
use bamboo_engine::config::GoldConfig;
use bamboo_engine::model_config_helper::{
    parse_session_gold_config, resolve_gold_config, GOLD_CONFIG_METADATA_KEY,
};
use bamboo_engine::session_app::chat::{parse_goal_command, GoalCommand};
use bamboo_engine::session_app::metadata::SessionMetadataService;

mod first_admission;
pub(crate) use first_admission::recover_first_chat;
mod goal_kickoff;
mod goal_resume;
pub(crate) use goal_resume::resume_goal;
mod images;
mod legacy_selection;
#[cfg(test)]
use legacy_selection::{
    install_workflow_commit_test_barrier,
    observation::{begin, Phase},
    pin_explicit_workflow_candidate, take_workflow_commit_test_barrier,
    wait_at_workflow_commit_test_barrier,
};
use legacy_selection::{
    workflow_activation_running_conflict_response, workflow_runner_is_active,
    WorkflowMetadataCheckpoint,
};
mod ingress;
#[cfg(test)]
pub(crate) use ingress::admit_for_execute;
pub(crate) use ingress::HttpExecuteAdmission;
mod request;

/// Publish the validated workspace after its session checkpoint is durable.
///
/// Project-context preview is AppState-scoped, so publication must use the
/// same provider pair rather than a sibling state's process-global first-wins
/// root. `workspace_source` is a non-secret diagnostic label.
fn sync_runtime_workspace(
    state: &AppState,
    session_id: &str,
    workspace_path: Option<&str>,
    workspace_source: &str,
) {
    if let Some(workspace) = workspace_path
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(std::path::PathBuf::from)
        .and_then(|path| std::fs::canonicalize(&path).ok().or(Some(path)))
    {
        state.workspace_resolver.publish_resolved_workspace(
            session_id,
            workspace,
            workspace_source,
        );
    }
}

/// Persist and refresh the cache while the caller holds the session's
/// `LockedSessionStore` guard.
///
/// Calling `save_and_cache_session` here would try to acquire the same
/// non-reentrant lock again. A plain storage save is safe because the chat
/// transaction owns the lock from its authoritative reload through its final
/// message checkpoint.
async fn persist_and_cache_session_locked(
    state: &AppState,
    session: &bamboo_agent_core::Session,
) -> std::io::Result<()> {
    state.persistence.storage().save_session(session).await?;
    state.sessions.insert(
        session.id.clone(),
        std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(session.clone())),
    );
    Ok(())
}

async fn save_and_cache_session_locked(
    state: &AppState,
    session: &bamboo_agent_core::Session,
) -> ResponseResult<()> {
    persist_and_cache_session_locked(state, session)
        .await
        .map_err(|error| {
            HttpResponse::InternalServerError()
                .json(serde_json::json!({
                    "error": crate::error::error_value(format!(
                        "Failed to persist chat session: {error}"
                    ))
                }))
                .into()
        })
}

/// The owned consumer replaces all System messages with one leading prompt.
/// Compare the composed result, including any Project refresh, on both paths.
fn changed_root_chat_prompt<'a>(
    session: &'a bamboo_domain::Session,
    original: &[bamboo_domain::Message],
) -> Option<&'a str> {
    use bamboo_domain::Role;
    let desired = session.messages.iter().find(|m| m.role == Role::System)?;
    let unchanged = original.split_first().is_some_and(|(first, rest)| {
        first.role == Role::System
            && first.content == desired.content
            && !rest.iter().any(|m| m.role == Role::System)
    });
    (!unchanged).then_some(desired.content.as_str())
}

fn publish_committed_chat(state: &web::Data<AppState>, session: &bamboo_agent_core::Session) {
    if let Some(message) = session.messages.last() {
        state.account_sink.record(
            Some(&session.id),
            &bamboo_agent_core::AgentEvent::message_appended(&session.id, message),
        );
    }

    tracing::debug!(
        "[{}] Chat turn persisted: messages={}, last_role={:?}",
        session.id,
        session.messages.len(),
        session
            .messages
            .last()
            .map(|message| format!("{:?}", message.role)),
    );
    if !session.title_generated {
        crate::title_gen::spawn_title_generation(state.clone().into_inner(), session.id.clone());
    }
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
            tracing::error!(%error, "failed to resolve Project context");
            crate::error::json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to resolve Project context",
            )
        }
    }
}

/// A requested Root tool policy is part of the user turn, not the early
/// session checkpoint. Preserve its previous durable value until the message
/// and any attachments pass validation and the final turn is saved.
struct RootToolAuthorityCheckpoint {
    orchestration_only: bool,
    revision: u64,
    model_context_state: Option<bamboo_domain::ModelContextState>,
}

impl RootToolAuthorityCheckpoint {
    fn capture(session: Option<&bamboo_agent_core::Session>) -> Self {
        Self {
            orchestration_only: session.is_some_and(|session| session.root_orchestration_only),
            revision: session.map_or(0, |session| session.root_tool_authority_revision),
            model_context_state: session.and_then(|session| session.model_context_state.clone()),
        }
    }

    fn restore(&self, session: &mut bamboo_agent_core::Session) {
        if session.root_orchestration_only != self.orchestration_only
            || session.root_tool_authority_revision != self.revision
        {
            session.root_orchestration_only = self.orchestration_only;
            session.root_tool_authority_revision = self.revision;
            session
                .model_context_state
                .clone_from(&self.model_context_state);
        }
    }
}

#[cfg(test)]
mod root_mode_precondition_tests;
#[cfg(test)]
mod tests;

// Admission-only harnesses exercise persistence independently of worker startup.
#[cfg(test)]
pub async fn handler(
    state: web::Data<AppState>,
    http_request: HttpRequest,
    req: web::Json<ChatRequest>,
) -> HttpResponse {
    submit_message(
        state,
        http_request,
        req,
        super::turn::Delivery::AdmissionOnly,
    )
    .await
}

pub(super) async fn submit_message(
    state: web::Data<AppState>,
    http_request: HttpRequest,
    req: web::Json<ChatRequest>,
    delivery: super::turn::Delivery,
) -> HttpResponse {
    let local_options = delivery.task_retry().is_none()
        && !http_request.headers().contains_key("Bamboo-Output-Scope")
        && delivery
            .options()
            .is_none_or(|options| options.allows_local_chat(&req));
    if local_options {
        if let Some(response) =
            crate::handlers::agent::local_chat::try_send(&state, &http_request, &req).await
        {
            return response;
        }
    } else if let Some(id) = req.session_id.as_deref() {
        if state.local_chats.contains(id).await {
            return crate::error::json_error(
                actix_web::http::StatusCode::BAD_REQUEST,
                "These execution options require an Actor session",
            );
        }
    }
    // Keep admission and its activation together if the client disconnects
    // between the durable commit and the in-process launch.
    let owner = actix_web::rt::spawn(submit_actor(state, http_request, req, delivery));
    owner.await.unwrap_or_else(|error| {
        tracing::error!(%error, "chat submission task ended before its receipt");
        crate::error::json_error(
            actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
            "The chat outcome is unconfirmed",
        )
    })
}

async fn submit_actor(
    state: web::Data<AppState>,
    http_request: HttpRequest,
    req: web::Json<ChatRequest>,
    delivery: super::turn::Delivery,
) -> HttpResponse {
    if req.expected_root_mode.as_ref().is_some_and(|mode| {
        !mode.is_valid()
            || req
                .session_id
                .as_deref()
                .is_none_or(|id| id.trim().is_empty())
    }) {
        return crate::error::json_error(
            actix_web::http::StatusCode::BAD_REQUEST,
            "Expected Root mode requires an existing session ID and Root birth token",
        );
    }
    if let Some(session_id) = req.session_id.as_deref() {
        if let Err(error) = crate::handlers::agent::tickets::require_supervisor_owner(
            &state,
            &http_request,
            session_id,
        )
        .await
        {
            return crate::handlers::agent::tickets::TicketHttpError::from(error).error_response();
        }
    }
    if let super::turn::Delivery::Start {
        birth: Some(birth), ..
    } = &delivery
    {
        // Reject a stale or nonexistent target before any session initialization.
        // handle_chat checks again under the same lock as input publication.
        let id = req
            .session_id
            .as_deref()
            .expect("validated selected session");
        match state.storage.load_session(id).await {
            Ok(Some(session)) if session.created_at == *birth => {}
            Ok(_) => {
                return crate::error::json_error(
                    actix_web::http::StatusCode::CONFLICT,
                    "The selected session lifetime changed",
                )
            }
            Err(error) => {
                return crate::error::json_error(
                    actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
                    error.to_string(),
                )
            }
        }
    }
    let prepared = match super::turn::fingerprint(&http_request, &req, delivery.options()) {
        Ok(Some(prepared)) if first_admission::is_first_chat(&req) => {
            return first_admission::execute(
                state,
                req,
                http_request,
                prepared,
                first_admission::Action::Admit,
                delivery,
            )
            .await;
        }
        Ok(prepared) => prepared,
        Err(response) => return *response,
    };
    let session_id = request::resolve_session_id(req.session_id.as_deref());
    let activate_via_coordinator = matches!(delivery, super::turn::Delivery::AdmissionOnly);
    // Two simultaneous sends to the same Actor must not publish both inputs
    // before either caller obtains a runner and applies its turn options.
    let _submission = if !activate_via_coordinator && req.session_id.is_some() {
        Some(
            state
                .mutation_idempotency
                .lock_chat_submission(&session_id)
                .await,
        )
    } else {
        None
    };
    let Some(prepared) = prepared else {
        let response = boxed_for_debug(|| {
            handle_chat(
                state.clone(),
                req,
                &http_request,
                session_id,
                None,
                &delivery,
                None,
            )
        })
        .await;
        return delivery.finish(state, response).await;
    };
    let store = state.mutation_idempotency.clone();
    let key_digest = prepared.key_digest.clone();
    let explicit_key = http_request.headers().contains_key(IDEMPOTENCY_KEY_HEADER);
    let goal_start = matches!(
        parse_goal_command(&req.message),
        Some(GoalCommand::SetPrompt(_))
    );
    let kickoff_key = goal_start.then(|| prepared.clone());
    let operation = || async {
        if let Err(response) = first_admission::check_key(&state, &key_digest).await {
            return *response;
        }
        let response = boxed_for_debug(|| {
            handle_chat(
                state.clone(),
                req,
                &http_request,
                session_id,
                None,
                &delivery,
                kickoff_key.as_ref(),
            )
        })
        .await;
        delivery.finish(state, response).await
    };
    if explicit_key && !goal_start {
        store.execute(prepared, operation).await
    } else {
        // A message rejected before admission can be retried after the refusal clears.
        store.execute_successful(prepared, operation).await
    }
}

fn delegation_control_conflict() -> HttpResponse {
    crate::error::json_error(
        actix_web::http::StatusCode::CONFLICT,
        "Change Root delegation guidance in an ordinary chat message before using a control command",
    )
}

async fn handle_chat(
    state: web::Data<AppState>,
    req: web::Json<ChatRequest>,
    http_request: &HttpRequest,
    session_id: String,
    mut first_chat: Option<&mut SessionCreateOperationRecord>,
    delivery: &super::turn::Delivery,
    kickoff_key: Option<&PreparedMutationIdempotency>,
) -> HttpResponse {
    use crate::handlers::agent::paced_loop::{self, LoopChatInput};
    let activate_via_coordinator = matches!(delivery, super::turn::Delivery::AdmissionOnly);

    #[cfg(test)]
    let pre_commit = take_workflow_commit_test_barrier(&session_id);
    // A post-save observer shares the preparation history, never the
    // pre-commit semaphore. Only its detached writer may signal it.
    #[cfg(test)]
    let observer = pre_commit
        .clone()
        .or_else(|| ingress::native_post_save_observer(&session_id));
    #[cfg(test)]
    let barrier = observer.as_deref();
    #[cfg(test)]
    let finish_preparation = begin(barrier, Phase::Preparation);
    let loop_command = paced_loop::parse_chat_command(&req.message);
    let goal_command = parse_goal_command(&req.message);
    if req.expected_root_mode.is_some()
        && (matches!(loop_command, Some(LoopChatInput::Control(_))) || goal_command.is_some())
    {
        return crate::error::json_error(
            actix_web::http::StatusCode::BAD_REQUEST,
            "Expected Root mode requires a chat message",
        );
    }
    let loop_prompt = match loop_command {
        Some(LoopChatInput::Control(command)) => {
            // Controls have no queued User turn to carry a change. Keep
            // explicit repeats of the current value compatible.
            if let (Ok(id), Some(requested)) = (
                paced_loop::validate_chat_request(&req),
                req.root_orchestration_prompt,
            ) {
                match state.storage.load_session(id).await {
                    Ok(Some(current))
                        if current.accepts_queued_root_delegation()
                            && current.root_orchestration_prompt_enabled() != requested =>
                    {
                        return delegation_control_conflict();
                    }
                    Err(error) => {
                        return crate::error::json_error(
                            actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
                            format!("Cannot verify Root delegation guidance: {error}"),
                        )
                    }
                    _ => {}
                }
            }
            return paced_loop::handle_chat_command(&state, &req, command).await;
        }
        Some(LoopChatInput::Natural) => {
            if let Err(message) = paced_loop::validate_chat_request(&req) {
                return HttpResponse::BadRequest()
                    .json(serde_json::json!({"error": crate::error::error_value(message)}));
            }
            true
        }
        None => false,
    };

    let root_mode_selection = match bamboo_domain::RootThinkingMode::resolve_selection(
        req.thinking_mode,
        req.root_orchestration_only,
    ) {
        Ok(selection) => selection,
        Err(error) => {
            return HttpResponse::BadRequest().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "root_thinking_mode_conflict",
                    "message": error.to_string(),
                }
            }));
        }
    };
    #[cfg(test)]
    let finish_load = begin(barrier, Phase::InitialLoad);
    let (
        existing_session_found,
        existing_project_id,
        existing_workspace,
        existing_workspace_source,
    ) = match state.storage.load_session(&session_id).await {
        Ok(Some(existing)) => {
            if let Some(response) =
                crate::handlers::agent::sessions::SessionSummary::execution_conflict(&existing)
            {
                return response;
            }
            let project_id = match bamboo_engine::project_context::ProjectContextResolver::session_project_identity(&existing) {
                    bamboo_engine::project_context::SessionProjectIdentity::Assigned(project_id) => Some(project_id),
                    bamboo_engine::project_context::SessionProjectIdentity::Unassigned => None,
                    bamboo_engine::project_context::SessionProjectIdentity::Invalid { raw, message } => {
                        return HttpResponse::BadRequest().json(serde_json::json!({
                            "error": {
                                "type": "api_error",
                                "code": "invalid_project_identity",
                                "message": format!(
                                    "Session carries an invalid Project identity '{raw}': {message}"
                                )
                            },
                            "session_id": session_id,
                        }));
                    }
                };
            (
                true,
                project_id,
                existing.workspace_path_meta(),
                existing
                    .metadata
                    .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                    .cloned(),
            )
        }
        Ok(None) => (false, None, None, None),
        Err(error) => {
            tracing::error!(%error, "failed to load chat session for Project validation");
            return crate::error::json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to validate session Project membership",
            );
        }
    };
    #[cfg(test)]
    finish_load();
    if let Some(project_id) = req.project_id.as_ref() {
        match state.project_store.get(project_id) {
            Ok(project) if project.status == bamboo_domain::ProjectStatus::Active => {}
            Ok(_) => {
                return HttpResponse::Conflict().json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "project_archived",
                        "message": "Sessions can only be created in an active Project"
                    },
                    "project_id": project_id,
                }));
            }
            Err(bamboo_projects::ProjectStoreError::NotFound(_)) => {
                return crate::error::json_error(
                    actix_web::http::StatusCode::NOT_FOUND,
                    "target Project not found",
                );
            }
            Err(error) => {
                tracing::error!(%error, "failed to validate chat Project");
                return crate::error::json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "Failed to validate target Project",
                );
            }
        }
        if existing_session_found && existing_project_id.as_ref() != Some(project_id) {
            return HttpResponse::Conflict().json(serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "session_project_reassignment_required",
                    "message": "Chat cannot change Project membership; use PATCH /sessions/{id}"
                },
                "session_id": session_id,
                "current_project_id": existing_project_id,
                "requested_project_id": project_id,
            }));
        }
    }
    let effective_project_id = req.project_id.clone().or(existing_project_id);
    let requested_workspace = req.workspace_path.as_deref();
    let fallback_workspace = || {
        request::optional_non_empty(req.workspace_path.as_deref()).or_else(|| {
            (existing_workspace_source.as_deref()
                != Some(bamboo_engine::project_context::WorkspaceSource::ProjectDefault.as_str()))
            .then_some(existing_workspace.as_deref())
            .flatten()
        })
    };
    let workspace_validation: ResponseResult<_> =
        if let Some(requested_workspace) = requested_workspace {
            crate::project_context::validate_explicit_session_workspace_with_resolver(
                &state.project_store,
                effective_project_id.as_ref(),
                requested_workspace,
                &state.workspace_resolver,
            )
            .map(Some)
            .map_err(|error| crate::project_context::session_workspace_error_response(error).into())
        } else {
            crate::project_context::validate_workspace_assignment_with_resolver(
                &state.project_store,
                effective_project_id.as_ref(),
                fallback_workspace(),
                &state.workspace_resolver,
            )
            .map_err(|error| {
                Box::new(match error {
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
                        tracing::error!(%error, "failed to validate workspace Project ownership");
                        crate::error::json_error(
                            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                            "Failed to validate workspace Project ownership",
                        )
                    }
                })
            })
        };
    let final_workspace = match workspace_validation {
        Ok(workspace) => workspace,
        Err(response) => return *response,
    };
    let final_workspace_display = final_workspace
        .as_deref()
        .map(bamboo_config::paths::path_to_display_string);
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
    let builtin_fallback_prompt = crate::app_state::DEFAULT_BASE_PROMPT;
    let configured_default_workspace = config_snapshot
        .get_default_work_area_path()
        .as_deref()
        .map(bamboo_config::paths::path_to_display_string);
    let session_fallback_path = state
        .workspace_resolver
        .preview_session_fallback(&session_id)
        .as_deref()
        .map(bamboo_config::paths::path_to_display_string);

    let data_dir = Some(state.app_data_dir.clone());
    let mut project_preflight =
        bamboo_agent_core::Session::new(&session_id, requested_model.unwrap_or_default());
    if let Some(project_id) = effective_project_id.as_ref() {
        project_preflight.set_project_id_meta(project_id.to_string());
    }
    if let Some(workspace) = final_workspace_display.as_deref() {
        project_preflight.set_workspace_path_meta(workspace);
        let source = if req.workspace_path.is_some() {
            bamboo_engine::project_context::WorkspaceSource::Explicit
        } else if existing_workspace.is_some()
            && existing_workspace_source.as_deref()
                != Some(bamboo_engine::project_context::WorkspaceSource::ProjectDefault.as_str())
        {
            bamboo_engine::project_context::WorkspaceSource::Session
        } else if effective_project_id.is_some() {
            bamboo_engine::project_context::WorkspaceSource::ProjectDefault
        } else {
            bamboo_engine::project_context::WorkspaceSource::Session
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
        return project_context_error_response(error);
    }
    #[cfg(test)]
    finish_preflight();
    let workspace_was_explicit = req.workspace_path.is_some();
    if let Err(response) = ingress::validate_skill_request(&req) {
        return *response;
    }
    let requested_workflow_selection = req.workflow_selection.clone();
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
    let mut input = bamboo_engine::session_app::types::ChatTurnInput {
        session_id: session_id.clone(),
        project_id: effective_project_id,
        model: requested_model.unwrap_or_default().to_owned(),
        model_ref: req.model_ref.clone(),
        provider: req.provider.clone(),
        reasoning_effort: req.reasoning_effort,
        permission_mode: chat_permission_mode,
        message: req.message.clone(),
        system_prompt: request::optional_non_empty(req.system_prompt.as_deref()).map(String::from),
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
        selected_skill_ids: if requested_workflow_selection.is_some() {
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

    // Serialize the authoritative reload, Project/workspace resolution and all
    // writes for this turn. In particular, Project reassignment PATCH uses the
    // same lock and therefore cannot slip between the second load and a stale
    // chat snapshot save.
    #[cfg(test)]
    let finish_lock = begin(barrier, Phase::PersistenceLock);
    let persistence_guard = state.persistence.acquire_lock(&session_id).await;
    #[cfg(test)]
    finish_lock();
    // Reject an already-running session before doing catalog or hook work. A
    // second check immediately before publication below closes the race with a
    // reservation that appears while this request is being prepared.
    if requested_workflow_selection.is_some() || loop_prompt {
        let runners = state.agent_runners.read().await;
        let runner_is_active = workflow_runner_is_active(runners.get(&session_id));
        let startup_is_active = crate::handlers::agent::events::execute_startup_is_in_flight(
            state.as_ref(),
            &session_id,
        );
        if runner_is_active || startup_is_active {
            return if loop_prompt {
                paced_loop::busy_chat_response()
            } else {
                workflow_activation_running_conflict_response(&session_id)
            };
        }
    }
    #[cfg(test)]
    let finish_reload = begin(barrier, Phase::Reload);
    let authoritative_session = match state.persistence.storage().load_session(&session_id).await {
        Ok(session) => session,
        Err(error) => {
            tracing::error!(%error, "failed to load authoritative chat session");
            return crate::error::json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load authoritative chat session",
            );
        }
    };
    #[cfg(test)]
    finish_reload();
    if let Some(birth) = http_request.headers().get("Bamboo-Session-Created-At") {
        let birth = birth
            .to_str()
            .ok()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok());
        if !authoritative_session
            .as_ref()
            .is_some_and(|session| birth.is_some_and(|v| session.created_at == v))
        {
            return crate::error::json_error(
                actix_web::http::StatusCode::CONFLICT,
                "The selected session lifetime changed before input admission",
            );
        }
    }
    if let Some(mode) = req.expected_root_mode.as_ref() {
        if authoritative_session
            .as_ref()
            .is_none_or(|session| !mode.matches_session(session))
        {
            return ingress::root_chat_mode_conflict(&session_id);
        }
    }
    if delivery.task_retry().is_some_and(|retry| {
        authoritative_session
            .as_ref()
            .is_none_or(|session| !retry.matches(session))
    }) {
        return ingress::task_retry_conflict();
    }
    if loop_prompt {
        let Some(existing) = authoritative_session.as_ref() else {
            return HttpResponse::NotFound().json(serde_json::json!({
                "error": crate::error::error_value("Session not found"),
            }));
        };
        if let Err(response) = paced_loop::validate_natural_session(existing) {
            return *response;
        }
    }
    // An existing Root changes tool authority through the recoverable
    // mode-only operation. Keeping an unfenced inline path would allow a late
    // chat POST to undo a recovery result after the client has read detail.
    if let Some(response) = authoritative_session
        .as_ref()
        .and_then(crate::handlers::agent::sessions::SessionSummary::execution_conflict)
    {
        return response;
    }
    let existing_root = authoritative_session.as_ref().is_some_and(|session| {
        session.kind == bamboo_domain::SessionKind::Root && session.parent_session_id.is_none()
    });
    let existing_ordinary_root = existing_root
        && authoritative_session
            .as_ref()
            .is_some_and(|session| !session.model_orchestration_only_enabled());
    let existing_workflow_authority = authoritative_session.as_ref().is_some_and(|session| {
        let metadata = &session.metadata;
        metadata.contains_key(bamboo_skills::WORKFLOW_SELECTION_METADATA_KEY)
            || metadata
                .get(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
                .is_some_and(|raw| {
                    serde_json::from_str::<bamboo_skills::ActiveWorkflow>(raw)
                        .map(|workflow| {
                            workflow.status != bamboo_skills::WorkflowActivationStatus::Deactivated
                        })
                        .unwrap_or(true)
                })
            || metadata.contains_key(bamboo_skills::ACTIVE_WORKFLOW_SNAPSHOT_METADATA_KEY)
            || metadata
                .contains_key(bamboo_skills::runtime_metadata::SKILL_RUNTIME_PINNED_SNAPSHOT_KEY)
    });
    if root_mode_selection.is_some() && existing_root {
        return HttpResponse::build(actix_web::http::StatusCode::PRECONDITION_REQUIRED).json(
            serde_json::json!({
                "error": {
                    "type": "api_error",
                    "code": "root_mode_operation_required",
                    "message": "Change an existing Root mode with a recoverable mode operation before chat",
                },
                "session_id": session_id,
            }),
        );
    }
    if let Err(response) = request::bind_turn_model(
        &mut input,
        authoritative_session.as_ref(),
        delivery.options(),
        defaults.as_ref(),
        &config_snapshot,
    ) {
        return *response;
    }
    if authoritative_session.is_none() && config_snapshot.features.chat_ultra_by_default {
        // Explicit first-turn choices take precedence over the saved default.
        input.root_orchestration_only.get_or_insert(true);
    }
    let root_input_messages = if let Some(session) = authoritative_session.as_ref() {
        match state.session_store.root_actor_input_required(session).await {
            Ok(true) => Some(session.messages.clone()),
            Ok(false) => None,
            Err(error) => {
                return crate::error::json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to classify Root input: {error}"),
                )
            }
        }
    } else {
        None
    };
    // Once an Actor owns the context, only its exact human input checkpoint
    // can rotate both lanes. A stable ID already selects the Inbox before
    // first activation: bind its choice there from the first delivery, even
    // for the current value. Retrying across activation must keep one digest.
    let ordinary = authoritative_session.as_ref().map_or_else(
        || {
            session_id != bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID
                && !input.root_orchestration_only.unwrap_or(false)
        },
        |session| session.accepts_queued_root_delegation(),
    );
    if ordinary
        && root_input_messages.is_some()
        && goal_command.is_some()
        && input.root_orchestration_prompt.is_some_and(|choice| {
            authoritative_session
                .as_ref()
                .is_some_and(|session| session.root_orchestration_prompt_enabled() != choice)
        })
    {
        return delegation_control_conflict();
    }
    let queued_delegation = if ordinary
        && (root_input_messages.is_some() || req.message_id.is_some())
        && goal_command.is_none()
        && delivery.task_retry().is_none()
    {
        input.root_orchestration_prompt.take()
    } else {
        None
    };
    let workflow_metadata_checkpoint =
        WorkflowMetadataCheckpoint::capture(authoritative_session.as_ref());
    let root_tool_authority_checkpoint =
        RootToolAuthorityCheckpoint::capture(authoritative_session.as_ref());
    // Only this fresh chat can use the failure seen under the persistence
    // lock. Delivery to an already-running session may hand off much later.
    let failed_turn = if matches!(
        delivery,
        super::turn::Delivery::Start {
            task_retry: None,
            ..
        }
    ) && root_input_messages.is_some()
        && req.message_id.is_none()
        && !loop_prompt
    {
        authoritative_session
            .as_ref()
            .and_then(bamboo_engine::config::FailedTurn::capture)
    } else {
        None
    };
    let authoritative_workspace_present = authoritative_session.as_ref().is_some_and(|session| {
        session.workspace_path_meta().is_some()
            && session
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str)
                != Some(bamboo_engine::project_context::WorkspaceSource::ProjectDefault.as_str())
    });
    let source_scope_checkpoint = authoritative_session
        .as_ref()
        .map(|session| (session.workspace_path_meta(), session.project_id_meta()));
    if req.project_id.is_none() {
        input.project_id = authoritative_session.as_ref().and_then(|session| {
            match bamboo_engine::project_context::ProjectContextResolver::session_project_identity(
                session,
            ) {
                bamboo_engine::project_context::SessionProjectIdentity::Assigned(project_id) => {
                    Some(project_id)
                }
                bamboo_engine::project_context::SessionProjectIdentity::Unassigned
                | bamboo_engine::project_context::SessionProjectIdentity::Invalid { .. } => None,
            }
        });
    }
    if let Some(requested_workspace) = req.workspace_path.as_deref() {
        input.workspace_path =
            match crate::project_context::validate_explicit_session_workspace_with_resolver(
                &state.project_store,
                input.project_id.as_ref(),
                requested_workspace,
                &state.workspace_resolver,
            ) {
                Ok(workspace) => Some(bamboo_config::paths::path_to_display_string(&workspace)),
                Err(error) => {
                    return crate::project_context::session_workspace_error_response(error)
                }
            };
    } else {
        input.workspace_path = None;
    }
    let workspace_source = if workspace_was_explicit {
        "request"
    } else if authoritative_workspace_present {
        "session"
    } else if input.project_id.is_some() {
        "project_default"
    } else if input.default_workspace_path.is_some() {
        "configured_default"
    } else {
        "session_fallback"
    };
    let workspace_fallback_policy =
        bamboo_engine::session_app::types::ChatWorkspaceFallbackPolicy::Authoritative {
            session_fallback_path,
        };

    let mut session = match bamboo_engine::session_app::chat::prepare_chat_turn_from_authoritative_session_with_workspace_policy(
        authoritative_session,
        input,
        global_default_prompt.as_str(),
        builtin_fallback_prompt,
        workspace_fallback_policy,
    ) {
            Ok(session) => session,
            Err(bamboo_engine::session_app::errors::ChatError::InvalidWorkflowSelection(error)) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": crate::error::error_value(error)
                }));
            }
            Err(bamboo_engine::session_app::errors::ChatError::RootToolAuthority(error)) => {
                let (status, code) = match error {
                    bamboo_domain::RootToolAuthorityError::NotRoot => (
                        actix_web::http::StatusCode::BAD_REQUEST,
                        "root_orchestration_requires_root",
                    ),
                    bamboo_domain::RootToolAuthorityError::LegacyPlanActive
                    | bamboo_domain::RootToolAuthorityError::WorkflowSelected => (
                        actix_web::http::StatusCode::CONFLICT,
                        "root_orchestration_incompatible_mode",
                    ),
                    bamboo_domain::RootToolAuthorityError::RevisionOverflow
                    | bamboo_domain::RootToolAuthorityError::StaleSnapshot => (
                        actix_web::http::StatusCode::CONFLICT,
                        "root_orchestration_authority_conflict",
                    ),
                };
                return HttpResponse::build(status).json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": code,
                        "message": error.to_string(),
                    },
                    "session_id": session_id,
                }));
            }
            Err(bamboo_engine::session_app::errors::ChatError::InvalidProjectIdentity {
                raw,
                message,
            }) => {
                return HttpResponse::BadRequest().json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "invalid_project_identity",
                        "message": format!(
                            "Session carries an invalid Project identity '{raw}': {message}"
                        )
                    },
                    "session_id": session_id,
                }));
            }
            Err(bamboo_engine::session_app::errors::ChatError::ProjectIdentityConflict {
                expected,
                actual,
            }) => {
                return HttpResponse::Conflict().json(serde_json::json!({
                    "error": {
                        "type": "api_error",
                        "code": "session_project_changed",
                        "message": "Session Project membership changed while preparing chat"
                    },
                    "session_id": session_id,
                    "expected_project_id": expected,
                    "actual_project_id": actual,
                }));
            }
            Err(error) => {
                tracing::error!("Chat turn preparation failed: {error}");
                return HttpResponse::InternalServerError().json(serde_json::json!({
                    "error": crate::error::error_value(format!("Failed to prepare chat: {error}"))
                }));
            }
        };
    let session_was_created = session
        .metadata
        .get(bamboo_engine::session_app::chat::SESSION_START_SOURCE_METADATA_KEY)
        .is_some_and(|source| source == "startup");
    // Explicit Workflow removal retires the snapshot and live pin with
    // admission of the user turn in either ordinary Root thinking mode.
    let retire_workflow = existing_ordinary_root
        && existing_workflow_authority
        && req.workflow_selection.is_none()
        && req
            .selected_skill_ids
            .as_ref()
            .is_some_and(|ids| ids.iter().all(|id| id.trim().is_empty()));
    if requested_workflow_selection.is_some() && session.model_orchestration_only_enabled() {
        return HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "root_orchestration_incompatible_mode",
                "message": "Delegate Workflow execution to an authorized Session",
            },
            "session_id": session_id,
        }));
    }
    #[cfg(test)]
    let finish_refresh = begin(barrier, Phase::ProjectRefresh);
    if let Err(error) = state
        .project_context_resolver
        .refresh_session_prompt_read_only(&mut session)
        .await
    {
        return project_context_error_response(error);
    }
    #[cfg(test)]
    finish_refresh();
    // Referenced User inputs enter the Inbox before the final save. They
    // cannot switch to the RuntimeInstruction wrapper without changing their
    // receipt identity. Reject before even the base prompt metadata is saved.
    if req.expected_root_mode.is_none()
        && delivery.task_retry().is_none()
        && ingress::has_input_references(&req)
        && root_input_messages
            .as_ref()
            .is_some_and(|original| changed_root_chat_prompt(&session, original).is_some())
        && parse_goal_command(&req.message).is_none()
    {
        return HttpResponse::Conflict().json(serde_json::json!({
            "error": {
                "type": "api_error",
                "code": "root_chat_prompt_conflict",
                "message": "This Root cannot change its system prompt in a referenced turn. Keep the current prompt or send the change separately without message_id, thread_id, in_reply_to or correlation_id.",
            },
            "session_id": session_id,
        }));
    }
    // A plain follow-up must not revoke a live Native Source before its input
    // is admitted. Compare after Project-default resolution, before the first
    // save or hook. Idle legacy paths may still be repaired without resolving
    // the unavailable old directory.
    let source_scope_guard = if let Some((workspace, project)) = source_scope_checkpoint {
        if workspace != session.workspace_path_meta() || project != session.project_id_meta() {
            let runners = state.agent_runners.clone().read_owned().await;
            let active = workflow_runner_is_active(runners.get(&session_id))
                || state.workflow_runs.scope_change_is_blocked(&session_id)
                || crate::handlers::agent::events::execute_startup_is_in_flight(
                    state.as_ref(),
                    &session_id,
                );
            if active {
                let same_workspace = workspace
                    .as_deref()
                    .map(std::fs::canonicalize)
                    .transpose()
                    .ok()
                    .zip(crate::skill_runtime::workspace_identity(&session).ok())
                    .is_some_and(|(before, after)| before == after);
                if project != session.project_id_meta() || !same_workspace {
                    return HttpResponse::Conflict().json(serde_json::json!({
                        "error": {
                            "type": "api_error",
                            "code": "session_project_running_conflict",
                            "message": "A running or starting session cannot change Project or Workspace"
                        },
                        "session_id": session_id,
                    }));
                }
            }
            // The session lock excludes HTTP startup. Retain the runners read
            // guard through the owned commit to exclude other reservations
            // between this check and publication, including caller disconnect.
            Some(runners)
        } else {
            None
        }
    } else {
        None
    };
    #[cfg(test)]
    finish_preparation();
    #[cfg(test)]
    let finish_selection = begin(barrier, Phase::Selection);
    let mut staged_workflow_activation = match legacy_selection::stage_selection(
        state.as_ref(),
        &session,
        requested_workflow_selection.as_ref(),
        req.selected_skill_ids.as_deref(),
        &req.message,
        &config_snapshot,
        #[cfg(test)]
        barrier,
    )
    .await
    {
        Ok(staging) => staging,
        Err(response) => return *response,
    };
    #[cfg(test)]
    finish_selection();
    // Publish the prepared checkpoint without any speculative Workflow
    // normalization. The in-memory turn keeps those changes for a successful
    // final commit, while every rejected/failing path continues to expose the
    // exact pre-request Workflow authority.
    let mut durable_base = session.clone();
    workflow_metadata_checkpoint.restore(&mut durable_base);
    root_tool_authority_checkpoint.restore(&mut durable_base);
    if let Some(messages) = &root_input_messages {
        durable_base.messages = messages.clone();
    }
    #[cfg(test)]
    let finish_checkpoint = begin(barrier, Phase::Checkpoint);
    if let Err(response) = save_and_cache_session_locked(state.as_ref(), &durable_base).await {
        if let Some(staging) = staged_workflow_activation.as_mut() {
            staging.release().await;
        }
        if ingress::root_chat_mode_changed(&state, &session_id, req.expected_root_mode.as_ref())
            .await
        {
            return ingress::root_chat_mode_conflict(&session_id);
        }
        return *response;
    }
    #[cfg(test)]
    finish_checkpoint();
    sync_runtime_workspace(
        state.as_ref(),
        &session_id,
        session.workspace_path_meta().as_deref(),
        workspace_source,
    );
    if session_was_created {
        state.account_sink.record(
            Some(&session_id),
            &bamboo_agent_core::AgentEvent::SessionCreated {
                session_id: session_id.clone(),
                project_id: session.project_id_meta(),
                category: durable_base.category().map(str::to_owned),
                title: session.title.clone(),
                kind: session.kind,
                created_at: session.created_at,
            },
        );
    }

    #[cfg(test)]
    let finish_hooks = begin(barrier, Phase::Hooks);
    let effective_message = match crate::lifecycle_hooks::apply_user_prompt_submit_hooks(
        &config_snapshot.lifecycle_hooks,
        Some(state.app_data_dir.clone()),
        &mut session,
        &req.message,
        state.managed_lifecycle_hook_admission(),
    )
    .await
    {
        Ok(message) => message,
        Err(reason) => {
            if let Some(staging) = staged_workflow_activation.as_mut() {
                staging.release().await;
            }
            // Persist the hook checkpoint but never the rejected user message.
            workflow_metadata_checkpoint.restore(&mut session);
            root_tool_authority_checkpoint.restore(&mut session);
            if let Some(messages) = &root_input_messages {
                session.messages = messages.clone();
            }
            if let Err(response) = save_and_cache_session_locked(state.as_ref(), &session).await {
                return *response;
            }
            return HttpResponse::BadRequest().json(serde_json::json!({
                "error": crate::error::error_value(reason),
                "hook_event": "UserPromptSubmit"
            }));
        }
    };

    #[cfg(test)]
    finish_hooks();
    // ---- Goal command interception ----
    if let Some(goal_cmd) = goal_command {
        tracing::debug!(
            "[{}] Chat intercepted as /goal command: {:?}",
            session_id,
            goal_cmd
        );
        // Goal metadata writers acquire the same per-session lock and load the
        // latest durable session themselves. The prepared checkpoint is
        // already durable, so hand ownership over before invoking them.
        if let Some(staging) = staged_workflow_activation.as_mut() {
            staging.release().await;
        }
        drop(source_scope_guard);
        drop(persistence_guard);
        if let GoalCommand::SetPrompt(objective) = &goal_cmd {
            // A cold Root can still accept ordinary input without a writer.
            // Goal startup needs the same owned checkpoint on its first run
            // as it does after an earlier activation.
            if crate::skill_runtime::registered_main(&session)
                && !session
                    .metadata
                    .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
            {
                return Box::pin(goal_kickoff::admit(
                    &state,
                    &session,
                    objective,
                    kickoff_key,
                ))
                .await;
            }
        }
        return handle_goal_command(state.as_ref(), &session_id, &goal_cmd).await;
    }

    #[cfg(test)]
    {
        let finish_barrier = begin(barrier, Phase::PreCommit);
        wait_at_workflow_commit_test_barrier(pre_commit.as_deref()).await;
        finish_barrier();
    }

    // Workflow activation or retirement changes both durable Workflow metadata
    // and the session-id keyed immutable skill pin. Re-check after all fallible
    // hook work, then retain the runners read guard through attachment
    // persistence, the final session save and pin handoff. The persistence lock
    // linearizes HTTP execute startup; the runners guard closes reservation
    // races from resume, schedule and connect entry points.
    let workflow_commit_guard = if staged_workflow_activation.is_some()
        || retire_workflow
        || loop_prompt
        || delivery.task_retry().is_some()
    {
        #[cfg(test)]
        let finish_runner_read = begin(barrier, Phase::RunnerRead);
        let runners = match source_scope_guard {
            Some(runners) => runners,
            None => state.agent_runners.clone().read_owned().await,
        };
        #[cfg(test)]
        finish_runner_read();
        let runner_is_active = workflow_runner_is_active(runners.get(&session_id));
        let startup_is_active = crate::handlers::agent::events::execute_startup_is_in_flight(
            state.as_ref(),
            &session_id,
        );
        if runner_is_active
            || startup_is_active
            || (delivery.task_retry().is_some()
                && runners
                    .get(&session_id)
                    .is_some_and(|runner| runner.root_reset_admission_reserved()))
        {
            if let Some(staging) = staged_workflow_activation.as_mut() {
                #[cfg(test)]
                let finish_release = begin(barrier, Phase::ConflictRelease);
                staging.release().await;
                #[cfg(test)]
                finish_release();
            }
            return if delivery.task_retry().is_some() {
                ingress::task_retry_conflict()
            } else if loop_prompt {
                paced_loop::busy_chat_response()
            } else {
                workflow_activation_running_conflict_response(&session_id)
            };
        }
        Some(runners)
    } else {
        source_scope_guard
    };

    let native_skills =
        crate::skill_runtime::registered_main(&session) && !ingress::has_input_references(&req);
    let queue_root_input = root_input_messages.is_some();
    let metadata_before_input = session.metadata.clone();
    let runtime_metadata_before_input = session.runtime_metadata.clone();
    // Image handling stays in the handler layer (depends on AppState attachment reader).
    let mut native_input = None;
    let admission = if let Some(retry) = delivery.task_retry() {
        ingress::queue_task_retry(
            &state,
            &session,
            &req,
            &effective_message,
            http_request,
            retry,
        )
        .await
    } else {
        ingress::queue(
            &state,
            &session,
            &req,
            &effective_message,
            http_request,
            first_chat.as_deref_mut(),
            queued_delegation,
        )
        .await
    };
    let mut ingress_receipt = match admission {
        Ok(receipt) => receipt,
        Err(response) => {
            if let Some(staging) = staged_workflow_activation.as_mut() {
                staging.release().await;
            }
            return *response;
        }
    };
    let queued = ingress_receipt.is_some();
    let mut replay = false;
    if queued {
        if req.expected_root_mode.is_none() {
            let receipt = ingress_receipt.as_ref().expect("queued receipt");
            match state
                .session_inbox
                .was_admitted(&session.id, &receipt.id)
                .await
            {
                Ok(false) => {
                    session
                        .metadata
                        .insert("chat.queued_ingress.v1".into(), receipt.id.to_string());
                    crate::handlers::agent::events::mark_pending_turn(&mut session);
                }
                Ok(true) => replay = true,
                Err(error) => {
                    return crate::error::json_error(
                        actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
                        error.to_string(),
                    )
                }
            }
        }
    } else if !queue_root_input {
        match images::construct_native_envelope(&state, &session, &req, &effective_message).await {
            Ok(mut envelope) => {
                if let Some(admission) = first_chat.as_ref().and_then(|op| op.first_chat.as_ref()) {
                    envelope.id = admission.input_id.clone();
                }
                native_input = Some(envelope);
            }
            Err(response) => {
                if let Some(staging) = staged_workflow_activation.as_mut() {
                    staging.release().await;
                }
                return *response;
            }
        }
    } else if let Err(response) = images::append_user_message(
        &state,
        &mut session,
        &effective_message,
        req.images.as_deref(),
    )
    .await
    {
        if let Some(staging) = staged_workflow_activation.as_mut() {
            staging.release().await;
        }
        return *response;
    }

    let mut queued_input = if queue_root_input && !queued {
        let skill_request = match ingress::skill_request(&req) {
            Ok(data) => data,
            Err(response) => return *response,
        };
        let message = session
            .messages
            .pop()
            .expect("append_user_message produced a User turn");
        // A queued turn has not replaced the previous execution's handoff yet.
        // Restore the entire metadata checkpoint, including startup/error keys.
        session.metadata = metadata_before_input;
        session.runtime_metadata = runtime_metadata_before_input;
        let mut envelope =
            bamboo_domain::SessionMessageEnvelope::user_input(session.id.clone(), message.content);
        envelope.id = match bamboo_domain::SessionMessageId::parse(&message.id) {
            Ok(id) => id,
            Err(error) => {
                if let Some(staging) = staged_workflow_activation.as_mut() {
                    staging.release().await;
                }
                return crate::error::json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Invalid Root input identity: {error}"),
                );
            }
        };
        envelope.created_at = message.created_at;
        envelope.body =
            bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent {
                text: match &envelope.body {
                    bamboo_domain::SessionMessageBody::Content(content) => content.text.clone(),
                    _ => unreachable!(),
                },
                parts: message.content_parts.unwrap_or_default(),
                skill_request,
                root_orchestration_prompt: queued_delegation,
            });
        Some(envelope)
    } else {
        None
    };

    if native_skills && (!queued || req.expected_root_mode.is_none()) {
        // Keep the real durable checkpoint and only the permitted post-hook
        // observations in F; staged Workflow authority is committed afterwards.
        let checkpoint = match state.persistence.storage().load_session(&session_id).await {
            Ok(Some(checkpoint)) => checkpoint,
            Ok(None) => {
                return crate::error::json_error(
                    actix_web::http::StatusCode::CONFLICT,
                    "Native Skill checkpoint is missing",
                )
            }
            Err(error) => {
                return crate::error::json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    error.to_string(),
                )
            }
        };
        let mut candidate = checkpoint.clone();
        if let Some(observed) = session.agent_runtime_state.as_ref() {
            let runtime = candidate
                .agent_runtime_state
                .get_or_insert_with(|| bamboo_domain::AgentRuntimeState::new(&checkpoint.id));
            runtime.checkpoints = observed.checkpoints.clone();
            runtime.hook_contexts = observed.hook_contexts.clone();
            runtime.stop_hook_forced_continuations = observed.stop_hook_forced_continuations;
        }
        const PRECHECK: &str = "runtime.plugin_prompt_prechecked";
        match session.metadata.get(PRECHECK) {
            Some(value) => {
                candidate.metadata.insert(PRECHECK.into(), value.clone());
            }
            None => {
                candidate.metadata.remove(PRECHECK);
            }
        }
        let envelope = native_input.as_mut().or(queued_input.as_mut());
        if let Some(envelope) = envelope {
            if let Err(error) = crate::skill_runtime::prepare_envelope(
                state.clone(),
                &candidate,
                &checkpoint,
                &persistence_guard,
                envelope,
                requested_workflow_selection.as_ref(),
            )
            .await
            {
                if let Some(staging) = staged_workflow_activation.as_mut() {
                    staging.release().await;
                }
                return crate::error::json_error(
                    actix_web::http::StatusCode::BAD_REQUEST,
                    error.to_string(),
                );
            }
        }
    }

    if retire_workflow {
        // The old candidate can otherwise be restored on the next execute,
        // even after the visible Workflow selection was removed. Preserve the
        // deactivation event and run history while retiring executable state.
        session.metadata.retain(|key, _| {
            !key.starts_with("skill_runtime_")
                && !matches!(
                    key.as_str(),
                    "skill.context"
                        | "workflow.context_cache.v1"
                        | "workflow.dynamic_context.last.v1"
                        | "workflow.catalog_diagnostic.v1"
                )
        });
        bamboo_engine::runner::refresh_prompt_snapshot(&mut session);
    }

    let admitted_birth = session.created_at;
    let commit = if let Some(envelope) = native_input {
        if let Err(response) = first_admission::bind_input(&state, first_chat, &envelope).await {
            if let Some(staging) = staged_workflow_activation.as_mut() {
                staging.release().await;
            }
            return *response;
        }
        let workflow_changed = staged_workflow_activation.is_some() || retire_workflow;
        ingress::commit_native_input(
            state.clone(),
            session,
            staged_workflow_activation,
            workflow_changed,
            envelope,
            req.expected_root_mode.clone(),
            persistence_guard,
            workflow_commit_guard,
        )
        .await
        .map(|receipt| ingress_receipt = Some(receipt))
    } else if staged_workflow_activation.is_some() || retire_workflow || queued_input.is_some() {
        let workflow_changed = staged_workflow_activation.is_some() || retire_workflow;
        let mut staging = staged_workflow_activation;
        if let Some(staging) = staging.as_ref() {
            staging.apply(&mut session.metadata);
        }
        if let (Some(envelope), Some(original)) =
            (queued_input.take(), root_input_messages.as_ref())
        {
            queued_input = Some(
                if let Some(prompt) = changed_root_chat_prompt(&session, original) {
                    match envelope.with_root_chat_prompt(prompt.to_owned()) {
                        Ok(envelope) => envelope,
                        Err(error) => {
                            if let Some(staging) = staging.as_mut() {
                                staging.release().await;
                            }
                            return crate::error::json_error(
                                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                                format!("Invalid Root chat prompt: {error}"),
                            );
                        }
                    }
                } else {
                    envelope
                },
            );
            // All default ingress saves retain canonical Main. The owned
            // consumer publishes prompt + typed turn + cursor together.
            session.messages = original.clone();
        }
        legacy_selection::commit_selected_input(
            state.clone(),
            session,
            session_id.clone(),
            staging,
            workflow_changed,
            queued_input,
            queued,
            activate_via_coordinator,
            req.expected_root_mode.clone(),
            persistence_guard,
            workflow_commit_guard,
        )
        .await
        .map(|receipt| {
            // Referenced ingress may already own its receipt; metadata-only
            // commits must preserve it rather than fabricate or erase one.
            if let Some(receipt) = receipt {
                ingress_receipt = Some(receipt);
            }
        })
    } else {
        // Re-save to persist image attachments (if any).
        let saved = save_and_cache_session_locked(state.as_ref(), &session).await;
        drop(workflow_commit_guard);
        if saved.is_ok() && !queued {
            publish_committed_chat(&state, &session);
        }
        drop(persistence_guard);
        saved
    };
    if let Err(response) = commit {
        if req.expected_root_mode.is_none() || ingress_receipt.is_none() {
            return *response;
        }
        // Referenced input has already crossed the Inbox admission boundary.
        // A later metadata save cannot invalidate the durable receipt.
        tracing::warn!(%session_id, status = %response.status(), "queued chat was accepted but its session metadata was not refreshed");
    }

    created_chat_response(
        session_id,
        ingress_receipt.as_ref(),
        replay,
        Some(admitted_birth),
        failed_turn,
    )
}

fn created_chat_response(
    session_id: String,
    receipt: Option<&bamboo_domain::SessionInboxReceipt>,
    replay: bool,
    admitted_birth: Option<chrono::DateTime<chrono::Utc>>,
    failed_turn: Option<bamboo_engine::config::FailedTurn>,
) -> HttpResponse {
    super::turn::Admission::ready(
        ChatResponse {
            message_id: receipt.map(|r| r.id.to_string()),
            ingress_seq: receipt.map(|r| r.generation),
            stream_url: format!("/api/v1/events/{}", session_id),
            session_id,
            status: "streaming".to_string(),
            goal_command: None,
        },
        replay,
        admitted_birth,
        failed_turn,
    )
}

/// Additional response payload for `/goal` control commands.
#[derive(Debug, serde::Serialize)]
pub struct GoalCommandResponse {
    /// The action taken: "status", "off", "clear", "on", "set_prompt", "on_no_prompt", "resume".
    pub action: String,
    /// Whether the frontend should proceed with execute after this response.
    pub should_execute: bool,
    /// The updated (or current) gold config for this session.
    pub gold_config: Option<GoldConfig>,
}

/// Handle a parsed `/goal` command by updating session metadata and optionally
/// injecting a hidden resume message to trigger the Gold mini-loop.
async fn handle_goal_command(
    state: &AppState,
    session_id: &str,
    cmd: &GoalCommand,
) -> HttpResponse {
    if matches!(cmd, GoalCommand::Resume) {
        return goal_resume::handle(state, session_id, None).await;
    }
    let config_snapshot = state.config.read().await.clone();

    // Load current session to read the existing gold_config override.
    let session = match state.load_session_merged(session_id).await {
        Some(s) => s,
        None => {
            return HttpResponse::NotFound().json(serde_json::json!({
                "error": crate::error::error_value("Session not found"),
                "session_id": session_id
            }));
        }
    };

    // Resolve the current effective gold config (session override → global default).
    let current_json = session.metadata.get(GOLD_CONFIG_METADATA_KEY).cloned();
    let current_effective = resolve_gold_config(&config_snapshot, current_json.as_deref());

    let (new_config, should_resume) = match cmd {
        GoalCommand::Resume => unreachable!(),
        GoalCommand::Status => {
            let response_config = current_effective.clone();
            return HttpResponse::Ok().json(ChatResponse {
                message_id: None,
                ingress_seq: None,
                session_id: session_id.to_string(),
                stream_url: format!("/api/v1/events/{}", session_id),
                status: "accepted".to_string(),
                goal_command: Some(GoalCommandResponse {
                    action: "status".to_string(),
                    should_execute: false,
                    gold_config: response_config,
                }),
            });
        }
        GoalCommand::Off => {
            let mut cfg = current_effective.unwrap_or_default();
            cfg.enabled = false;
            cfg.auto_answer_enabled = false;
            cfg.auto_continue_enabled = false;
            (cfg, false)
        }
        GoalCommand::Clear => {
            let mut cfg = current_effective.unwrap_or_default();
            cfg.enabled = false;
            cfg.auto_answer_enabled = false;
            cfg.auto_continue_enabled = false;
            cfg.goal = None;
            cfg.evaluation_prompt = None;
            (cfg, false)
        }
        GoalCommand::On => {
            let mut cfg = current_effective.unwrap_or_default();
            let has_prompt = cfg.effective_goal().is_some();
            if !has_prompt {
                return HttpResponse::Ok().json(ChatResponse {
                    message_id: None,
                    ingress_seq: None,
                    session_id: session_id.to_string(),
                    stream_url: format!("/api/v1/events/{}", session_id),
                    status: "accepted".to_string(),
                    goal_command: Some(GoalCommandResponse {
                        action: "on_no_prompt".to_string(),
                        should_execute: false,
                        gold_config: Some(cfg),
                    }),
                });
            }
            cfg.enabled = true;
            cfg.auto_answer_enabled = true;
            cfg.auto_continue_enabled = true;
            (cfg, false)
        }
        GoalCommand::SetPrompt(prompt) => (goal_kickoff::config(current_effective, prompt), true),
    };

    // Serialize the new config and persist via authoritative metadata writer.
    let new_json = serde_json::to_string(&new_config).ok();
    match SessionMetadataService::set_gold_config_json(state, session_id, new_json.clone(), None)
        .await
    {
        Ok(_) => {}
        Err(e) => {
            tracing::error!(session_id = %session_id, "Failed to persist gold_config: {e}");
            return HttpResponse::InternalServerError().json(serde_json::json!({
                "error": crate::error::error_value(format!("Failed to update goal config: {e}"))
            }));
        }
    }

    // Reset stale goal runtime state on ANY goal-config change — off / clear / on
    // / set-prompt — not just set-prompt. Otherwise a finished goal's status and
    // its double-check eval history linger in `goal.state` and keep being
    // surfaced to the frontend (and over the history API) after the goal is
    // turned off or cleared. The suspension reset and kickoff turn below are
    // specific to `/goal <prompt>` and stay gated on `should_resume`.
    if let Some(mut session) = state.load_session_merged(session_id).await {
        // Drop ALL `gold.*` runtime snapshot keys by prefix — last_evaluation /
        // last_decision / last_confidence / last_reasoning / last_checkpoint /
        // last_iteration / evaluation_count (written by
        // `apply_gold_evaluation_result`) plus the legacy auto_continue_count — so
        // this list can't drift out of sync with what the evaluator writes. The
        // config lives under `gold_config` (no dot), so it is left untouched.
        goal_kickoff::clear_runtime_state(&mut session);

        if should_resume {
            // Reset runtime suspension so execute can proceed.
            if let Some(runtime_state) = session.agent_runtime_state.as_mut() {
                runtime_state.status = bamboo_domain::AgentStatusState::Idle;
                runtime_state.suspension = None;
                runtime_state.waiting_for_children = None;
            }
            session.metadata.remove("runtime.suspend_reason");

            // Read the goal text back for the kickoff turn.
            let goal_text = parse_session_gold_config(new_json.as_deref())
                .as_ref()
                .and_then(|cfg| cfg.effective_goal().map(str::to_string))
                .unwrap_or_default();

            // Kick off work without turning an ordinary ambiguity into a stop.
            session.add_message(goal_kickoff::message(&goal_text));
            crate::handlers::agent::events::mark_pending_turn(&mut session);
        }

        state.save_and_cache_session(&mut session).await;
    }

    // Parse back the persisted config for the response.
    let response_config = parse_session_gold_config(new_json.as_deref());

    let chat = ChatResponse {
        message_id: None,
        ingress_seq: None,
        session_id: session_id.to_string(),
        stream_url: format!("/api/v1/events/{}", session_id),
        status: "accepted".to_string(),
        goal_command: Some(GoalCommandResponse {
            action: match cmd {
                GoalCommand::Off => "off".to_string(),
                GoalCommand::Clear => "clear".to_string(),
                GoalCommand::On => "on".to_string(),
                GoalCommand::SetPrompt(_) => "set_prompt".to_string(),
                GoalCommand::Status | GoalCommand::Resume => unreachable!(),
            },
            should_execute: should_resume,
            gold_config: response_config,
        }),
    };
    if should_resume {
        super::turn::Admission::ready(chat, false, None, None)
    } else {
        HttpResponse::Ok().json(chat)
    }
}

// Note: image attachments are stored on disk in SessionStoreV2, and message parts
// use `bamboo-attachment://<session_id>/<attachment_id>` references.
