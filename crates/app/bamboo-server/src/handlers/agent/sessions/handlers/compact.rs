use actix_web::{http::StatusCode, web, HttpResponse, Result};
use bamboo_agent_core::{AgentError, AgentEvent};
use bamboo_domain::{ActorActivationFinish, SessionKind};
use bamboo_engine::events::RootActorEventPublication;
use bamboo_engine::execution::{
    reserve_session_preparation, AgentStatus, SessionPreparationReservation,
};
use bamboo_engine::session_app::{
    errors::RespondError, execute::has_pending_user_message, repository::SessionAccess,
};
use serde_json::json;
use std::time::Duration;

use crate::app_state::AppState;
use crate::error::{error_value, json_error_with_code, json_internal_server_error};
use crate::handlers::agent::events;
use crate::tools::ToolSurface;

mod history;
pub(crate) use history::Reviews;
pub use history::{
    cancel_summary_review, get_compaction_history, start_summary_review, summary_review_status,
    update_compaction_history,
};

const COMPACTION_DEADLINE: Duration = Duration::from_secs(300);

fn conflict(detail: impl Into<String>) -> HttpResponse {
    HttpResponse::Conflict().json(json!({ "error": error_value(detail) }))
}

fn not_found() -> HttpResponse {
    HttpResponse::NotFound().json(json!({ "error": error_value("Session not found") }))
}

/// Observe the active attempt and last durably applied compression for a Session.
pub async fn get_session_compaction(
    state: web::Data<AppState>,
    request: actix_web::HttpRequest,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let id = path.into_inner();
    // Take the live observation first. Reading disk second also covers a commit
    // completed between the two reads.
    let mut active = state.agent.context_compaction_progress(&id);
    if let Some(attempt) = active.as_mut() {
        if (attempt.can_watch_recovery || attempt.recovery.is_some())
            && crate::handlers::agent::tickets::user(&state, &request)
                .await
                .is_err()
        {
            attempt.can_watch_recovery = false;
            attempt.recovery = None;
        }
    }
    let Some(session) = state
        .storage
        .load_session_status(&id)
        .await
        .map_err(|error| {
            json_internal_server_error(format!("Could not load the Session: {error}"))
        })?
    else {
        return Ok(not_found());
    };
    let configured_strategy = state.config.read().await.context_management.strategy;
    let applied = session.compression_events.last().map(|event| {
        json!({
            "id": event.id,
            "strategy": event.kind,
            "compressed_less": event.compressed_less,
        })
    });
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(json!({
            "session_id": id,
            "configured_strategy": configured_strategy,
            "last_attempt": state.agent.last_compaction_outcome(&session),
            "active": active.filter(|attempt| attempt.is_active_for(&session)),
            "applied": applied,
        })))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRequest {
    action: bamboo_engine::runtime::context_compaction::recovery::RecoveryAction,
}

/// A single decision for a live preparation. The writer still owns all
/// request validation, cancellation and checkpoint work.
pub async fn respond_to_compaction(
    state: web::Data<AppState>,
    request: actix_web::HttpRequest,
    path: web::Path<(String, String)>,
    body: web::Json<RecoveryRequest>,
) -> Result<HttpResponse> {
    use crate::handlers::agent::tickets::{user, TicketHttpError};
    use actix_web::ResponseError;
    let (session, id) = path.into_inner();
    if let Err(error) = user(&state, &request).await {
        return Ok(TicketHttpError::from(error).error_response());
    }
    let Some(snapshot) = state
        .storage
        .load_root_authority(&session)
        .await
        .map_err(|_| {
            json_internal_server_error("Could not verify the current session".to_string())
        })?
    else {
        return Ok(not_found());
    };
    if state
        .agent
        .respond_to_compaction(&snapshot, &id, body.action)
    {
        Ok(HttpResponse::Accepted().json(json!({"status":"accepted","scope":"this_turn"})))
    } else {
        Ok(conflict("Compaction is no longer awaiting this decision"))
    }
}

/// Only the matching manual preparation may be cancelled. Once saving starts
/// the caller must wait for its receipt and cannot interrupt the writer.
pub async fn cancel_session_compaction(
    state: web::Data<AppState>,
    path: web::Path<(String, String)>,
) -> Result<HttpResponse> {
    let (session, attempt) = path.into_inner();
    if state.agent.cancel_context_compaction(&session, &attempt) {
        Ok(HttpResponse::Accepted().json(json!({"status":"cancelling"})))
    } else {
        Ok(conflict("The compaction is no longer cancellable"))
    }
}

fn cancelled() -> HttpResponse {
    json_error_with_code(
        StatusCode::CONFLICT,
        "Compaction was cancelled".into(),
        Some("context_compaction_cancelled"),
    )
}

/// Compress an idle ordinary chat through the Session's fenced history writer.
pub async fn compact_session(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    run_owned(state, path.into_inner(), None).await
}

async fn run_owned(
    state: web::Data<AppState>,
    id: String,
    action: Option<history::Change>,
) -> Result<HttpResponse> {
    let _startup = {
        let _lock = state.persistence.acquire_lock(&id).await;
        if events::execute_startup_is_in_flight(&state, &id) {
            return Ok(conflict(
                "Wait for the current Session operation before compressing",
            ));
        }
        events::begin_execute_startup(&state, &id)
    };
    let mut owner = match reserve_session_preparation(&state.agent, &state.agent_runners, &id).await
    {
        Ok(owner) => owner,
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            return Ok(conflict(
                "Wait for the current Session operation before compressing",
            ));
        }
        Err(error) => return Err(json_internal_server_error(error.to_string())),
    };
    let response = compact_owned_session(&state, &id, &mut owner, action).await;
    if response
        .as_ref()
        .is_ok_and(|response| response.status().is_success())
    {
        owner.finish(ActorActivationFinish::Succeeded).await;
    } else {
        owner.abandon().await;
    }
    response
}

async fn compact_owned_session(
    state: &AppState,
    id: &str,
    owner: &mut SessionPreparationReservation,
    action: Option<history::Change>,
) -> Result<HttpResponse> {
    let Some(observed) = state.storage.load_session(id).await.map_err(|error| {
        json_internal_server_error(format!("Could not load the Session: {error}"))
    })?
    else {
        return Ok(not_found());
    };
    if let Some(response) = super::super::types::SessionSummary::execution_conflict(&observed) {
        return Ok(response);
    }
    if observed.kind != SessionKind::Root || !observed.authority_identity.is_ordinary() {
        return Ok(conflict(
            "Direct compression requires an ordinary chat Session",
        ));
    }
    if let Err(error) = owner
        .bind_root_actor_compaction(&state.agent, &observed)
        .await
    {
        return Ok(conflict(format!("Session ownership changed: {error}")));
    }
    let writer = owner.root_actor_writer();
    let Some(access) = state
        .bind_response_writer(writer.clone())
        .map_err(|error| {
            json_internal_server_error(format!("Could not bind the Session writer: {error}"))
        })?
    else {
        return Ok(HttpResponse::ServiceUnavailable().json(json!({
            "error": error_value("Direct compression requires the Session's Root writer"),
        })));
    };
    let Some(mut staged) = access.inspect_for_response(id).await.map_err(|error| {
        json_internal_server_error(format!("Could not inspect the Session: {error}"))
    })?
    else {
        return Ok(not_found());
    };
    if staged.created_at != observed.created_at
        || staged.authority_identity != observed.authority_identity
        || staged.kind != observed.kind
        || staged.check_conversation_generation(&observed).is_err()
    {
        return Ok(conflict("The Session changed before compression"));
    }
    if matches!(
        staged.last_run_status().as_deref(),
        Some("pending" | "running" | "suspended")
    ) || has_pending_user_message(&staged)
        || bamboo_domain::conversation_compaction_pending_rejection(&staged).is_some()
    {
        return Ok(conflict(
            "Wait for pending Session work or responses before compressing",
        ));
    }
    let inbox = state.session_inbox.inspect(id).await.map_err(|error| {
        json_internal_server_error(format!("Could not inspect pending Session input: {error}"))
    })?;
    if inbox.pending > 0 || inbox.claimed > 0 {
        return Ok(conflict("Wait for queued Session input before compressing"));
    }
    let snapshot = serde_json::to_value(&staged)
        .map_err(|error| json_internal_server_error(error.to_string()))?;
    let rebuild = if let Some(change) = action {
        if !history::valid(&staged, &change) {
            return Ok(conflict("The archive changed or cannot be verified"));
        }
        if let history::Action::Rebuild { key } = change.action {
            let strategy = state.config.read().await.context_management.strategy;
            if !history::can_rebuild(&staged, strategy, &key) {
                return Ok(conflict("The strategy or selected segment changed"));
            }
            Some(key)
        } else {
            if let Err(detail) = history::apply(&mut staged, change.action) {
                return Ok(
                    HttpResponse::UnprocessableEntity().json(json!({"error": error_value(detail)}))
                );
            }
            let expected = history::revision(&staged)?;
            let activity = state.agent.begin_context_compaction(&observed);
            if !activity.begin_manual_save() {
                return Ok(cancelled());
            }
            let saved = access
                .mutate_for_response(
                    id,
                    Box::new(move |current| {
                        if serde_json::to_value(&*current).ok().as_ref() != Some(&snapshot) {
                            return Err(RespondError::InvalidResponse(
                                "The Session changed during the update".into(),
                            ));
                        }
                        *current = staged;
                        Ok(())
                    }),
                )
                .await;
            return match saved {
                Ok(Some(saved)) if history::revision(&saved)? == expected => {
                    if let Some(runner) = state.agent_runners.write().await.get_mut(id) {
                        runner.last_budget_event = None;
                    }
                    Ok(HttpResponse::Ok()
                        .insert_header(("Cache-Control", "no-store"))
                        .json(json!({"session_id":id,"status":"updated"})))
                }
                Ok(None) => Ok(not_found()),
                Err(RespondError::InvalidResponse(reason)) => Ok(conflict(reason)),
                _ => Err(json_internal_server_error(
                    "Could not verify the saved archive update",
                )),
            };
        }
    } else {
        None
    };
    let activity = state.agent.begin_context_compaction(&staged);
    let tools = state.tools_for(ToolSurface::Root);
    let result = tokio::select! {
        biased;
        _ = activity.cancelled() => {
            activity.record_outcome("cancelled");
            return Ok(cancelled());
        },
        result = tokio::time::timeout(
        COMPACTION_DEADLINE,
        state.agent.stage_context_rebuild(
            &mut staged,
            &state.provider_registry,
            tools.as_ref(),
            &state.app_data_dir,
            rebuild.clone(),
        ),
    ) => result,
    };
    let Ok(result) = result else {
        activity.record_outcome("timed_out");
        return Ok(HttpResponse::GatewayTimeout().json(json!({
            "error": error_value("Context compression timed out before saving"),
        })));
    };
    if result.is_err() {
        activity.record_outcome("failed");
    }
    match result {
        Ok(true) => {}
        Ok(false) if rebuild.is_some() => {
            return Ok(conflict("The selected segment is no longer available"))
        }
        Ok(false) => {
            return Ok(HttpResponse::Ok().json(json!({
                "session_id": id, "status": "unchanged",
            })))
        }
        Err(error @ AgentError::ContextSummaryReasoningUnsupported) => {
            activity.record_outcome("reasoning_unsupported");
            return Ok(json_error_with_code(
                StatusCode::UNPROCESSABLE_ENTITY,
                error.to_string(),
                Some("context_summary_reasoning_unsupported"),
            ));
        }
        Err(error @ AgentError::ContextSummaryTarget { .. }) => {
            return Ok(json_error_with_code(
                StatusCode::UNPROCESSABLE_ENTITY,
                error.to_string(),
                Some("context_summary_target"),
            ));
        }
        Err(error @ AgentError::EmptyContextSummary) => {
            return Ok(json_error_with_code(
                StatusCode::UNPROCESSABLE_ENTITY,
                error.to_string(),
                Some("context_summary_empty"),
            ));
        }
        Err(error) => {
            return Ok(HttpResponse::UnprocessableEntity().json(json!({
                "error": error_value(format!("Could not compress the Session: {error}")),
            })))
        }
    }

    if let Some(key) = rebuild {
        if !history::rebuilt(&observed, &staged, &key) {
            return Ok(conflict(
                "The selected segment or strategy changed during rebuilding",
            ));
        }
        history::remember(&observed, &mut staged);
    }
    let event_id = staged
        .compression_events
        .last()
        .expect("compaction event")
        .id
        .clone();
    staged.updated_at = chrono::Utc::now();
    if !activity.begin_manual_save() {
        activity.record_outcome("cancelled");
        return Ok(cancelled());
    }
    // A confirmed receipt supersedes this diagnostic at the read boundary.
    activity.record_outcome("failed_checkpoint");
    let saved = access
        .mutate_for_response(
            id,
            Box::new(move |current| {
                if serde_json::to_value(&*current).ok().as_ref() != Some(&snapshot) {
                    return Err(RespondError::InvalidResponse(
                        "The Session changed during compression".into(),
                    ));
                }
                *current = staged;
                Ok(())
            }),
        )
        .await;
    match saved {
        Ok(Some(saved)) => {
            let receipt = saved
                .compression_events
                .last()
                .zip(saved.token_usage.as_ref())
                .filter(|(event, usage)| event.id == event_id && usage.max_context_tokens > 0);
            let Some((event, usage)) = receipt else {
                return Err(json_internal_server_error(
                    "Could not confirm the compression checkpoint",
                ));
            };
            let budget_event = AgentEvent::TokenBudgetUpdated {
                usage: usage.clone(),
            };
            let live_event = budget_event.clone();
            let sender = state.get_session_event_sender(id).await;
            let mut runners = state.agent_runners.clone().write_owned().await;
            let session_id = id.to_owned();
            // Update replay and broadcast at the same boundary a subscriber
            // uses to capture its receiver and retained runner.
            let publication = RootActorEventPublication::new(
                state.storage.clone(),
                state.account_sink.clone(),
                writer.expect("bound Root writer"),
            );
            if let Err(error) = publication
                .publish(
                    id,
                    &budget_event,
                    Box::new(move || {
                        if let Some(runner) = runners.get_mut(&session_id) {
                            if matches!(runner.status, AgentStatus::Pending | AgentStatus::Running)
                            {
                                return false;
                            }
                            runner.last_budget_event = Some(live_event.clone());
                        }
                        let _ = sender.send(live_event);
                        true
                    }),
                )
                .await
            {
                tracing::debug!(session_id = id, %error, "Compaction was committed but token event publication was unavailable");
            }
            Ok(HttpResponse::Ok().json(json!({
                "session_id": id,
                "status": "compacted",
                "compaction_id": event.id,
                "strategy": event.kind,
                "usage_before_percent": event.usage_before_percent,
                "usage_after_percent": f64::from(usage.total_tokens) * 100.0
                    / f64::from(usage.max_context_tokens),
                "token_usage": usage,
            })))
        }
        Ok(None) => Ok(not_found()),
        Err(RespondError::InvalidResponse(reason)) => Ok(conflict(reason)),
        Err(error) => Err(json_internal_server_error(format!(
            "Could not confirm the compression checkpoint: {error}"
        ))),
    }
}
