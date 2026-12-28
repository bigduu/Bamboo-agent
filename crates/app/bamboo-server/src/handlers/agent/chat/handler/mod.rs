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

use super::turn::Delivery;
use input::Write;
use locked::Prepared;
mod input;
mod locked;
mod preview;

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
    crate::project_context::project_context_error_with_log(error, |error| {
        tracing::error!(%error, "failed to resolve Project context");
    })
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

type Staging = Option<legacy_selection::StagedWorkflowActivation>;

async fn release(staging: &mut Staging) {
    if let Some(staging) = staging {
        staging.release().await;
    }
}

#[derive(Clone, Copy)]
struct Chat<'a> {
    state: &'a web::Data<AppState>,
    req: &'a ChatRequest,
    http_request: &'a HttpRequest,
    session_id: &'a str,
    delivery: &'a Delivery,
    #[cfg(test)]
    barrier: Option<&'a legacy_selection::WorkflowCommitTestBarrier>,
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

    let chat = Chat {
        state: &state,
        req: &req,
        http_request,
        session_id: &session_id,
        delivery,
        #[cfg(test)]
        barrier,
    };
    let preview = match boxed_for_debug(|| chat.preview()).await {
        Ok(preview) => preview,
        Err(response) => return *response,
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

    let Prepared {
        mut session,
        checkpoint,
        config: config_snapshot,
        workspace_source,
        retire_workflow,
        source_scope_guard,
        session_was_created,
        goal_command,
        loop_prompt,
        queued_delegation,
        failed_turn,
    } = match boxed_for_debug(|| chat.prepare(preview, &persistence_guard)).await {
        Ok(ready) => ready,
        Err(response) => return *response,
    };
    #[cfg(test)]
    finish_preparation();
    #[cfg(test)]
    let finish_selection = begin(barrier, Phase::Selection);
    let mut staged_workflow_activation = match legacy_selection::stage_selection(
        state.as_ref(),
        &session,
        req.workflow_selection.as_ref(),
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

    checkpoint.restore(&mut durable_base);
    #[cfg(test)]
    let finish_checkpoint = begin(barrier, Phase::Checkpoint);
    if let Err(response) = save_and_cache_session_locked(state.as_ref(), &durable_base).await {
        release(&mut staged_workflow_activation).await;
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
            release(&mut staged_workflow_activation).await;
            // Persist the hook checkpoint but never the rejected user message.

            checkpoint.restore(&mut session);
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
        release(&mut staged_workflow_activation).await;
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

        if chat.busy(&runners)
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
            } else {
                chat.conflict(loop_prompt)
            };
        }
        Some(runners)
    } else {
        source_scope_guard
    };

    let native_skills =
        crate::skill_runtime::registered_main(&session) && !ingress::has_input_references(&req);
    let mut input = match chat
        .receive(
            &mut session,
            &effective_message,
            first_chat.as_deref_mut(),
            checkpoint.root_input_messages.is_some(),
            queued_delegation,
            &mut staged_workflow_activation,
        )
        .await
    {
        Ok(input) => input,
        Err(response) => return *response,
    };
    if native_skills {
        if let Err(response) = chat
            .prepare_skills(
                &session,
                &mut input,
                &persistence_guard,
                &mut staged_workflow_activation,
            )
            .await
        {
            return *response;
        }
    }
    if retire_workflow {
        input::retire(&mut session);
    }

    let admitted_birth = session.created_at;
    let workflow_changed = staged_workflow_activation.is_some() || retire_workflow;
    let (write, mut ingress_receipt, replay) = input.into_write(workflow_changed);
    let commit = match write {
        Write::Native(envelope) => {
            if let Err(response) = first_admission::bind_input(&state, first_chat, &envelope).await
            {
                release(&mut staged_workflow_activation).await;
                return *response;
            }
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
        }
        Write::Selected(mut queued_input) => {
            let mut staging = staged_workflow_activation;
            if let Some(staging) = staging.as_ref() {
                staging.apply(&mut session.metadata);
            }
            if let (Some(envelope), Some(original)) =
                (queued_input.take(), checkpoint.root_input_messages)
            {
                queued_input = Some(
                    if let Some(prompt) = changed_root_chat_prompt(&session, &original) {
                        match envelope.with_root_chat_prompt(prompt.to_owned()) {
                            Ok(envelope) => envelope,
                            Err(error) => {
                                release(&mut staging).await;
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
                // The owned consumer publishes prompt, typed turn and cursor together.
                session.messages = original;
            }
            legacy_selection::commit_selected_input(
                state.clone(),
                session,
                session_id.clone(),
                staging,
                workflow_changed,
                queued_input,
                ingress_receipt.is_some(),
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
        }
        Write::Metadata => {
            // Only an already queued turn without a workflow change gets
            // here. The Inbox owns publication and its receipt is durable.
            let saved = save_and_cache_session_locked(state.as_ref(), &session).await;
            drop(workflow_commit_guard);
            drop(persistence_guard);
            saved
        }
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
