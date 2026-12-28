//! Prepare one occurrence. A continuing conversation reserves its writer before
//! touching the transcript. A new one publishes its identity before activation.
use super::*;
use crate::permission_audit::record_bamboo_runtime_permission_metadata;
use crate::schedule_app::{session_factory, store::ChatTarget};
use bamboo_engine::execution::{
    get_or_create_event_sender, reserve_session_execution, SessionExecutionReservation,
    SessionExecutionReserveOutcome,
};
use bamboo_engine::session_app::execution_prep::ResolvedExecutionWorkspace;
use bamboo_engine::session_cache::SessionRead;

#[path = "chat_launch.rs"]
mod chat;

struct Turn {
    resolved: ResolvedRunConfig,
    session: Session,
    shared: bool,
    continuation: Option<(Session, SessionExecutionReservation)>,
}

/// A published occurrence has already established exactly one of these
/// startup conditions. Neither permits fetching a newer profile from cache.
enum Publication {
    Fresh(SessionRead),
    Continued(SessionExecutionReservation),
}

impl Publication {
    async fn abandon(self) {
        if let Self::Continued(reservation) = self {
            reservation.abandon().await;
        }
    }
}

pub(super) struct Launch<'a> {
    pub(super) session_id: String,
    session: Session,
    resolved: ResolvedRunConfig,
    publication: Publication,
    session_bound: bool,
    native_execution: Option<&'a Arc<NativeScheduleExecution>>,
}

fn primary_model(resolved: &ResolvedRunConfig) -> &str {
    resolved.model_roster.model.as_deref().unwrap_or_default()
}

fn requires_binding(resolved: &ResolvedRunConfig) -> bool {
    resolved.model_provider.is_some() && !resolved.model_is_injected
}

fn executable(job: &ScheduleRunJob, session: &Session) -> bool {
    job.run_config.auto_execute
        && session
            .messages
            .last()
            .is_some_and(|m| m.role == Role::User)
}

pub(super) async fn prepare<'a>(
    ctx: &ScheduleContext,
    job: &ScheduleRunJob,
    native_execution: Option<&'a Arc<NativeScheduleExecution>>,
    #[cfg(test)] progress: &Option<Arc<ScheduleGuardProgress>>,
) -> Result<Option<Launch<'a>>, String> {
    let Some(Turn {
        resolved,
        mut session,
        shared,
        continuation,
    }) = resolve_turn(ctx, job).await?
    else {
        return Ok(None);
    };
    let session_id = session.id.clone();
    if let Some(config) = ctx.permission_config.as_ref() {
        config.set_session_workspace(session_id.clone(), session.workspace.clone());
        record_bamboo_runtime_permission_metadata(&mut session, config.as_ref())
            .map_err(|error| error.to_string())?;
    }

    // A rejected prompt still needs a correlated, visible failed session.
    let prompt = submit_prompt(ctx, &resolved, &mut session).await;
    let (task_message_id, blocked) = match prompt {
        Ok(id) => (id, None),
        Err(reason) => (None, Some(reason)),
    };
    let native_execution = native_execution.filter(|_| {
        job.run_config.workflow_target.is_none()
            && ctx
                .agent
                .persistence()
                .root_actor_execution_required(&session)
            && resolved.model_provider.is_some()
            && executable(job, &session)
    });
    if let Some(native) = native_execution {
        native
            .capture_policy(&mut session, &job.schedule_name, &resolved)
            .map_err(|error| error.to_string())?;
    }

    #[cfg(test)]
    progress.at("session_save_pending");
    let (session, reserved) = save_turn(ctx, session, continuation).await?;
    #[cfg(test)]
    progress.at("session_bind_pending");
    let native = native_execution.is_some();
    let session_bound = match bind_occurrence(
        ctx,
        job,
        &session_id,
        &session,
        native,
        shared,
        task_message_id,
    )
    .await
    {
        Ok(bound) => bound,
        Err(error) => {
            if let Some(reservation) = reserved {
                reservation.abandon().await;
            }
            return Err(error);
        }
    };
    // A continued turn published under the storage lock. Pin a fresh
    // comparison point before a concurrent PATCH can replace the cache entry.
    let publication = match reserved {
        Some(reservation) => Publication::Continued(reservation),
        None => {
            let snapshot = Arc::new(bamboo_engine::SessionSnapshot::new(session.clone()));
            let initial = snapshot.read();
            ctx.sessions_cache.insert(session_id.clone(), snapshot);
            Publication::Fresh(initial)
        }
    };
    #[cfg(test)]
    progress.at("session_bound");
    #[cfg(test)]
    startup_test_hooks::pause(&job.run_id, &session_id).await;
    if let Some(reason) = blocked {
        publication.abandon().await;
        return Err(format!(
            "UserPromptSubmit hook blocked scheduled run: {reason}"
        ));
    }
    Ok(Some(Launch {
        session_id,
        session,
        resolved,
        publication,
        session_bound,
        native_execution,
    }))
}

async fn resolve_turn(ctx: &ScheduleContext, job: &ScheduleRunJob) -> Result<Option<Turn>, String> {
    validate_schedule_project_at_fire(&ctx.project_store, &job.run_config)?;
    if job.run_config.workflow_target.is_some() {
        let schedule = ctx
            .schedule_store
            .get_schedule(&job.schedule_id)
            .await
            .ok_or_else(|| "Workflow schedule is unavailable at execution time".to_string())?;
        validate_workflow_schedule_target(&schedule.trigger, &job.run_config)?;
    }
    let mut resolved = (ctx.resolve_run_config)(job);
    if let Some(error) = resolved.model_error.as_ref() {
        return Err(format!("Configured schedule model is unavailable: {error}"));
    }
    let final_workspace = resolve_workspace(ctx, &job.run_config, &resolved)?;
    resolved.workspace_path = final_workspace
        .as_deref()
        .map(bamboo_config::paths::path_to_display_string);
    let workspace = crate::project_context::execution_workspace(
        &ctx.project_store,
        job.run_config.project_id.as_ref(),
        final_workspace.as_deref(),
        schedule_workspace_source(&job.run_config),
    )
    .map_err(|error| format!("resolve schedule workspace owner: {error}"))?;
    // Validate the primary once. Keep its exact spelling for identity and routing.
    let resolved_model = primary_model(&resolved);
    if resolved_model.trim().is_empty() {
        if job.run_config.workflow_target.is_some() {
            return Err("scheduled Workflow session model is unavailable".to_string());
        }
        tracing::warn!(
            "[schedule:{}] skipping run: resolved model is empty",
            job.schedule_id
        );
        return Ok(None);
    }

    let model_ref = if requires_binding(&resolved) {
        let provider = resolved
            .model_roster
            .provider_name
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| "Configured schedule provider is unavailable".to_string())?;
        Some(bamboo_domain::ProviderModelRef::new(
            provider,
            resolved_model,
        ))
    } else {
        None
    };

    select_turn(ctx, job, resolved, workspace, model_ref.as_ref()).await
}

fn resolve_workspace(
    ctx: &ScheduleContext,
    config: &ScheduleRunConfig,
    resolved: &ResolvedRunConfig,
) -> Result<Option<std::path::PathBuf>, String> {
    let requested_workspace = match (
        schedule_override(config.workspace_path.as_deref()),
        &config.project_id,
    ) {
        (None, None) => resolved.workspace_path.as_deref(),
        (explicit, _) => explicit,
    };
    crate::project_context::validate_workspace_assignment_with_resolver(
        &ctx.project_store,
        config.project_id.as_ref(),
        requested_workspace,
        &ctx.workspace_resolver,
    )
    .map_err(|error| format!("validate schedule workspace at execution time: {error}"))
}

async fn select_turn(
    ctx: &ScheduleContext,
    job: &ScheduleRunJob,
    resolved: ResolvedRunConfig,
    workspace: Option<ResolvedExecutionWorkspace<'_>>,
    model_ref: Option<&bamboo_domain::ProviderModelRef>,
) -> Result<Option<Turn>, String> {
    let resolved_model = primary_model(&resolved);
    let target = ctx
        .schedule_store
        .chat_target(&job.schedule_id, &job.run_config)
        .await;
    let shared = matches!(target, ChatTarget::Shared(_));
    let previous = match target {
        ChatTarget::Busy => return Ok(None),
        ChatTarget::Shared(Some(binding)) => ctx
            .persistence
            .inspect_runtime_session_for_response(&binding.session_id, || None)
            .await
            .map_err(|error| format!("load scheduled conversation: {error}"))?
            .filter(|prior| {
                let fallback = resolved
                    .workspace_path
                    .is_none()
                    .then(|| verified_chat_fallback(ctx, prior))
                    .flatten();
                session_factory::can_continue(
                    &binding,
                    prior,
                    job,
                    resolved.workspace_path.as_deref().or(fallback.as_deref()),
                    resolved_model,
                    model_ref,
                    resolved.reasoning_effort,
                )
            }),
        _ => None,
    };
    // On continuation, reserve before appending anything. A UI execution,
    // pending approval or suspended background command owns its own turn.
    let (session, continuation) = if let Some(prior) = previous {
        if prior.has_runtime_wait() || prior.last_run_status().as_deref() == Some("running") {
            return Ok(None);
        }
        let Some(reservation) = reserve_chat_execution(ctx, &prior.id).await else {
            return Ok(None);
        };
        let session = session_factory::prepare_schedule_turn(
            prior.clone(),
            job,
            &resolved.system_prompt,
            &resolved.base_system_prompt,
            workspace,
            resolved.reasoning_effort,
            &ctx.workspace_resolver,
        );
        (session, Some((prior, reservation)))
    } else {
        let mut session = session_factory::create_schedule_session(
            job,
            resolved_model,
            &resolved.system_prompt,
            &resolved.base_system_prompt,
            workspace,
            resolved.reasoning_effort,
            &ctx.workspace_resolver,
        );
        if shared {
            session.title.clone_from(&job.schedule_name);
        }
        if let Some(target) = model_ref {
            bamboo_engine::session_app::provider_model::persist_model_ref(&mut session, target);
        }
        (session, None)
    };

    Ok(Some(Turn {
        resolved,
        session,
        shared,
        continuation,
    }))
}

/// An unassigned chat without an explicit or configured default Workspace
/// acquires its own fallback only when the runner enters the first turn.
/// Re-derive it from the exact bound id and check current Project ownership.
/// Never adopt an arbitrary Workspace from the prior transcript.
fn verified_chat_fallback(ctx: &ScheduleContext, prior: &Session) -> Option<String> {
    let saved = prior.workspace_path_meta()?;
    let fallback = ctx.workspace_resolver.preview_session_fallback(&prior.id)?;
    let expected = fallback.canonicalize().ok()?;
    // The first prompt may record the preview before its directory exists
    // (e.g. /var on macOS). Later prompts record its canonical display path.
    if bamboo_config::paths::path_to_display_string(&fallback) != saved
        && bamboo_config::paths::path_to_display_string(&expected) != saved
    {
        return None;
    }
    let validated = crate::project_context::validate_workspace_assignment_with_resolver(
        &ctx.project_store,
        None,
        Some(&saved),
        &ctx.workspace_resolver,
    )
    .ok()??;
    (validated == expected).then_some(saved)
}

async fn reserve_chat_execution(
    ctx: &ScheduleContext,
    session_id: &str,
) -> Option<SessionExecutionReservation> {
    let sender = get_or_create_event_sender(&ctx.session_event_senders, session_id).await;
    match reserve_session_execution(
        &ctx.agent,
        &ctx.agent_runners,
        &ctx.session_event_senders,
        session_id,
        &sender,
    )
    .await
    {
        SessionExecutionReserveOutcome::Reserved(reservation) => Some(reservation),
        SessionExecutionReserveOutcome::AlreadyRunning { .. } => None,
    }
}

async fn bind_chat_root(
    ctx: &ScheduleContext,
    session: &Session,
    mut reservation: SessionExecutionReservation,
) -> Result<SessionExecutionReservation, String> {
    if let Err(error) = reservation.bind_root_actor(&ctx.agent, session).await {
        reservation.abandon().await;
        return Err(format!("Root schedule execution binding failed: {error}"));
    }
    Ok(reservation)
}

/// Return the ID of the accepted task or the deferred rejection reason.
async fn submit_prompt(
    ctx: &ScheduleContext,
    resolved: &ResolvedRunConfig,
    session: &mut Session,
) -> Result<Option<String>, String> {
    let Some(user_index) = session
        .messages
        .iter()
        .rposition(|message| matches!(message.role, Role::User))
    else {
        return Ok(None);
    };
    let raw_prompt = session.messages[user_index].content.clone();
    match crate::lifecycle_hooks::apply_user_prompt_submit_hooks(
        &resolved.lifecycle_hooks,
        ctx.app_data_dir.clone(),
        session,
        &raw_prompt,
        None,
    )
    .await
    {
        Ok(prompt) => {
            session.messages[user_index].content = prompt;
            Ok(Some(session.messages[user_index].id.clone()))
        }
        Err(reason) => {
            session.messages.remove(user_index);
            session.set_last_run_status("error");
            session.set_last_run_error(reason.clone());
            Err(reason)
        }
    }
}

async fn save_turn(
    ctx: &ScheduleContext,
    mut session: Session,
    continuation: Option<(Session, SessionExecutionReservation)>,
) -> Result<(Session, Option<SessionExecutionReservation>), String> {
    let Some((expected, reservation)) = continuation else {
        ctx.persistence
            .save_runtime_authoritative_flags(&mut session)
            .await
            .map_err(|e| format!("failed to save scheduled session: {e}"))?;
        return Ok((session, None));
    };
    // A previously active Root must have its next writer before append.
    let reservation = bind_chat_root(ctx, &expected, reservation).await?;
    match save_continued_chat(ctx, reservation.root_actor_writer(), &expected, session).await {
        Ok(saved) => Ok((saved, Some(reservation))),
        Err(error) => {
            reservation.abandon().await;
            Err(error)
        }
    }
}

/// Hooks run outside the storage lock. Commit their staged turn only if the
/// exact durable snapshot is still current, publishing under the same lock.
async fn save_continued_chat(
    ctx: &ScheduleContext,
    owner: Option<bamboo_domain::RootActorRuntimeWrite>,
    expected: &Session,
    candidate: Session,
) -> Result<Session, String> {
    let cache = ctx.sessions_cache.clone();
    let publish: bamboo_domain::RootActorRuntimePublisher = Arc::new(move |saved| {
        cache.insert(
            saved.id.clone(),
            Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
        );
    });
    let bound = owner
        .map(|owner| {
            ctx.persistence
                .bind_root_actor_writer(owner, publish.clone())
        })
        .transpose()
        .map_err(|error| format!("bind scheduled conversation writer: {error}"))?;
    // The standard Host uses the bound startup CAS. Embeddings without a
    // Root actor retain the same serialized snapshot check and publication.
    bound
        .as_ref()
        .unwrap_or(&ctx.persistence)
        .mutate_runtime_session_and_publish(
            &expected.id,
            || None,
            |current| {
                if serde_json::to_value(&*current).map_err(|e| e.to_string())?
                    != serde_json::to_value(expected).map_err(|e| e.to_string())?
                {
                    return Err("scheduled conversation changed during preparation".to_string());
                }
                *current = candidate;
                Ok(())
            },
            |saved| {
                if bound.is_none() {
                    publish(saved);
                }
            },
        )
        .await
        .map_err(|e| format!("failed to append schedule turn: {e}"))??
        .ok_or_else(|| "scheduled conversation deleted during preparation".to_string())
}

/// Native and shared runs must have an exact durable occurrence. A legacy
/// isolated run still allows best-effort correlation.
async fn bind_occurrence(
    ctx: &ScheduleContext,
    job: &ScheduleRunJob,
    session_id: &str,
    session: &Session,
    native: bool,
    shared: bool,
    task_message_id: Option<String>,
) -> Result<bool, String> {
    if job.run_config.workflow_target.is_some() {
        ctx.schedule_store
            .bind_workflow_occurrence_session(&job.schedule_id, &job.run_id, session_id)
            .await
            .map_err(|_| {
                "scheduled Workflow session correlation could not be persisted".to_string()
            })?;
        return Ok(true);
    }
    let binding = ctx
        .schedule_store
        .bind_chat_run_session(job, session, native, shared, task_message_id)
        .await;
    match binding {
        Ok(()) => Ok(true),
        Err(error) if native || shared => {
            Err(format!("Schedule Session correlation failed: {error}"))
        }
        Err(error) => {
            tracing::warn!(
                "failed to bind session {} to schedule run {} / {}: {}",
                session_id,
                job.schedule_id,
                job.run_id,
                error
            );
            Ok(false)
        }
    }
}
