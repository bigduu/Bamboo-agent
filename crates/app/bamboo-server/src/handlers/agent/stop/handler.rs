use actix_web::{web, HttpRequest, HttpResponse, Responder, ResponseError};

use super::{types::StopResponse, BackgroundCommandStopRequest};
use crate::app_state::{AgentStatus, AppState};

/// Stop a running agent execution.
///
/// `POST /api/v1/stop/{session_id}`
pub async fn handler(state: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let session_id = path.into_inner();
    tracing::info!("[{}] Stop request received", session_id);

    match cancel_session_with_outcome(&state, &session_id).await {
        SessionCancelOutcome::Active => HttpResponse::Ok().json(StopResponse {
            success: true,
            message: "Agent execution stopped".to_string(),
        }),
        SessionCancelOutcome::BackgroundMcpRequested => {
            HttpResponse::Accepted().json(StopResponse {
                success: true,
                message: "Background MCP task cancellation requested".to_string(),
            })
        }
        SessionCancelOutcome::NoOwner => {
            tracing::warn!("[{}] No active runner or cancel token found", session_id);
            HttpResponse::NotFound().json(StopResponse {
                success: false,
                message: "No active agent execution found".to_string(),
            })
        }
    }
}

/// Additive HTTP wrapper: a delayed selected-execution cancel must not look
/// up a newer owner or fall through to the legacy token table.
pub async fn handler_with_run(
    state: web::Data<AppState>,
    http: HttpRequest,
    path: web::Path<String>,
) -> HttpResponse {
    stop_http(state, http, path, false).await
}

/// Clients can dispatch Stop without negotiating header support first.
/// Even if a proxy strips the header, this route can never stop a successor.
pub async fn stop_run(
    state: web::Data<AppState>,
    http: HttpRequest,
    path: web::Path<String>,
) -> HttpResponse {
    stop_http(state, http, path, true).await
}

async fn stop_http(
    state: web::Data<AppState>,
    http: HttpRequest,
    path: web::Path<String>,
    require_run_id: bool,
) -> HttpResponse {
    // Canonical Supervisor identity is bound to this reserved ID. Gate its
    // cancellation before selecting either request form.
    let owner_check = if path.as_str() == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID {
        crate::handlers::agent::tickets::user(&state, &http)
            .await
            .map(|_| ())
    } else {
        Ok(())
    };
    if let Err(error) = owner_check {
        return crate::handlers::agent::tickets::TicketHttpError::from(error).error_response();
    }
    let Some(header) = http.headers().get("Bamboo-Run-Id") else {
        if require_run_id {
            return crate::error::json_error(
                actix_web::http::StatusCode::BAD_REQUEST,
                "Missing Bamboo-Run-Id",
            );
        }
        return handler(state, path)
            .await
            .respond_to(&http)
            .map_into_boxed_body();
    };
    let run_id = match header
        .to_str()
        .ok()
        .filter(|s| !s.is_empty() && s.len() <= 128 && s.bytes().all(|b| b.is_ascii_graphic()))
    {
        Some(value) if http.headers().get_all("Bamboo-Run-Id").count() == 1 => value,
        _ => {
            return crate::error::json_error(
                actix_web::http::StatusCode::BAD_REQUEST,
                "Invalid Bamboo-Run-Id",
            )
        }
    };
    let id = path.into_inner();
    if state.local_chats.cancel(&id, Some(run_id)) || cancel_exact_run(&state, &id, run_id).await {
        HttpResponse::Ok().json(serde_json::json!({"success":true,"session_id":id,"run_id":run_id}))
    } else if state
        .session_messenger
        .request_mcp_task_cancellation(&id, Some(run_id))
        .await
    {
        HttpResponse::Accepted().json(serde_json::json!({
            "success":true,"session_id":id,"run_id":run_id,"status":"cancellation_requested"
        }))
    } else {
        crate::error::json_error(
            actix_web::http::StatusCode::CONFLICT,
            "Requested run is not the current cancellable owner",
        )
    }
}

/// Cancel the exact yielded shell command selected by the Host owner.
pub async fn cancel_background_command_wait(
    state: web::Data<AppState>,
    request: HttpRequest,
    path: web::Path<String>,
    body: web::Json<BackgroundCommandStopRequest>,
) -> HttpResponse {
    use actix_web::http::StatusCode;
    use bamboo_engine::session_app::child_completion_coordinator::BackgroundExecStopOutcome;

    if let Err(error) = crate::handlers::agent::tickets::user(&state, &request).await {
        return crate::handlers::agent::tickets::TicketHttpError::from(error).error_response();
    }
    let session_id = path.into_inner();
    let exec_session_id = body.into_inner().exec_session_id;
    if !uuid::Uuid::parse_str(&exec_session_id).is_ok_and(|id| id.to_string() == exec_session_id) {
        return crate::error::json_error(StatusCode::BAD_REQUEST, "Invalid command handle");
    }
    match state
        .child_completion_coordinator
        .stop_background_exec(&session_id, &exec_session_id)
        .await
    {
        Ok(BackgroundExecStopOutcome::Stopped) => HttpResponse::Ok().json(serde_json::json!({
            "status": "cancelled", "exec_session_id": exec_session_id
        })),
        Ok(BackgroundExecStopOutcome::NotCurrent) => crate::error::json_error(
            StatusCode::CONFLICT,
            "Requested command is not the current cancellable wait",
        ),
        result => {
            if let Err(error) = result {
                tracing::warn!(%session_id, %exec_session_id, %error, "Background command stop failed");
            }
            crate::error::json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Background command stop could not be confirmed",
            )
        }
    }
}

pub(crate) async fn cancel_exact_run(state: &web::Data<AppState>, id: &str, run_id: &str) -> bool {
    let runners = state.agent_runners.read().await;
    let Some(runner) = runners.get(id).filter(|r| r.run_id == run_id) else {
        return false;
    };
    match runner.status {
        AgentStatus::Pending | AgentStatus::Running => {
            state
                .live_retry
                .cancel_and_token(id, run_id, &runner.cancel_token)
        }
        AgentStatus::Cancelled => return true,
        _ => return false,
    }
    drop(runners);
    mark_runner_cancelled(state, id, Some(run_id)).await;
    true
}

/// Cancel current Session work through the shared HTTP and WebSocket path.
pub(crate) async fn cancel_session(state: &web::Data<AppState>, session_id: &str) -> bool {
    !matches!(
        cancel_session_with_outcome(state, session_id).await,
        SessionCancelOutcome::NoOwner
    )
}

enum SessionCancelOutcome {
    Active,
    BackgroundMcpRequested,
    NoOwner,
}

async fn cancel_session_with_outcome(
    state: &web::Data<AppState>,
    session_id: &str,
) -> SessionCancelOutcome {
    if state.local_chats.cancel(session_id, None) {
        return SessionCancelOutcome::Active;
    }
    match cancel_running_runner(state, session_id).await {
        RunnerCancelOutcome::Triggered { run_id } => {
            // The authoritative token has already fired. Do not queue this
            // modern stop behind the unrelated legacy token registry.
            mark_runner_cancelled(state, session_id, Some(&run_id)).await;
            SessionCancelOutcome::Active
        }
        // Retried control frames must acknowledge the same exact stop without
        // falling through to unrelated legacy bookkeeping.
        RunnerCancelOutcome::AlreadyCancelled => SessionCancelOutcome::Active,
        RunnerCancelOutcome::NotActive => {
            if cancel_legacy_token(state, session_id).await {
                mark_runner_cancelled(state, session_id, None).await;
                SessionCancelOutcome::Active
            } else if state
                .session_messenger
                .request_mcp_task_cancellation(session_id, None)
                .await
            {
                SessionCancelOutcome::BackgroundMcpRequested
            } else {
                SessionCancelOutcome::NoOwner
            }
        }
    }
}

enum RunnerCancelOutcome {
    Triggered { run_id: String },
    AlreadyCancelled,
    NotActive,
}

async fn cancel_running_runner(
    state: &web::Data<AppState>,
    session_id: &str,
) -> RunnerCancelOutcome {
    let runners = state.agent_runners.read().await;
    let Some(runner) = runners.get(session_id) else {
        return RunnerCancelOutcome::NotActive;
    };

    // Pending remains non-cancellable for the legacy unqualified Stop path,
    // except for the retained, exact owner of a fresh-input sync handoff.
    // The registry includes the interval while that owner is being taken.
    if matches!(runner.status, AgentStatus::Pending)
        && !state
            .fresh_sync
            .is_current_owner(session_id, &runner.run_id)
    {
        return RunnerCancelOutcome::NotActive;
    }

    match runner.status {
        AgentStatus::Pending | AgentStatus::Running => {
            state
                .live_retry
                .cancel_and_token(session_id, &runner.run_id, &runner.cancel_token);
            tracing::info!("[{}] Runner cancellation triggered", session_id);
            RunnerCancelOutcome::Triggered {
                run_id: runner.run_id.clone(),
            }
        }
        AgentStatus::Cancelled => RunnerCancelOutcome::AlreadyCancelled,
        _ => {
            tracing::warn!(
                "[{}] Runner not in Running status: {:?}",
                session_id,
                runner.status
            );
            RunnerCancelOutcome::NotActive
        }
    }
}

async fn cancel_legacy_token(state: &web::Data<AppState>, session_id: &str) -> bool {
    let mut tokens = state.cancel_tokens.write().await;
    let Some(token) = tokens.get(session_id) else {
        return false;
    };
    token.cancel();
    tokens.remove(session_id);
    tracing::info!("[{}] Legacy cancellation triggered", session_id);
    true
}

pub(super) async fn mark_runner_cancelled(
    state: &web::Data<AppState>,
    session_id: &str,
    expected_run_id: Option<&str>,
) {
    let mut runners = state.agent_runners.write().await;
    if let Some(runner) = runners.get_mut(session_id) {
        if expected_run_id.is_some_and(|run_id| runner.run_id != run_id) {
            return;
        }
        runner.status = AgentStatus::Cancelled;
        runner.completed_at = Some(chrono::Utc::now());
    }
}
