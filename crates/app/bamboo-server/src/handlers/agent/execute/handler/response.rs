use super::ExecuteOrigin;
use actix_web::{http::StatusCode, HttpResponse};

use super::super::{ExecuteResponse, ExecuteSyncInfo};

pub(super) struct QueuedChatHandoff;

pub(super) fn bad_request_error_response(message: impl Into<String>) -> HttpResponse {
    HttpResponse::BadRequest().json(serde_json::json!({
        "error": crate::error::error_value(message.into())
    }))
}

pub(super) fn internal_server_error_response(message: impl Into<String>) -> HttpResponse {
    HttpResponse::InternalServerError().json(serde_json::json!({
        "error": crate::error::error_value(message.into())
    }))
}

pub(super) fn completed_response(
    origin: ExecuteOrigin<'_>,
    session_id: &str,
    sync: ExecuteSyncInfo,
) -> HttpResponse {
    chat_completion_response(origin, session_id, sync, true)
}

pub(super) fn yielded_response(
    origin: ExecuteOrigin<'_>,
    session_id: &str,
    sync: ExecuteSyncInfo,
) -> HttpResponse {
    chat_completion_response(origin, session_id, sync, false)
}

fn chat_completion_response(
    origin: ExecuteOrigin<'_>,
    session_id: &str,
    sync: ExecuteSyncInfo,
    handoff: bool,
) -> HttpResponse {
    // Another owner may have taken the new input before our startup decision.
    // A no-work decision here proves neither completion nor output for that input.
    let status = match origin {
        ExecuteOrigin::Chat { input, .. } if input.message_id.is_some() && !sync.need_sync => {
            "queued"
        }
        _ => "completed",
    };
    reply(
        origin,
        StatusCode::OK,
        execute_response_payload(session_id, status, Some(sync), None),
        handoff,
    )
}

pub(super) fn already_running_response(
    origin: ExecuteOrigin<'_>,
    session_id: &str,
    sync: ExecuteSyncInfo,
    run_id: Option<String>,
) -> HttpResponse {
    reply(
        origin,
        StatusCode::OK,
        execute_response_payload(session_id, "already_running", Some(sync), run_id),
        true,
    )
}

pub(super) fn started_response(
    origin: ExecuteOrigin<'_>,
    session_id: &str,
    sync: ExecuteSyncInfo,
    run_id: String,
) -> HttpResponse {
    reply(
        origin,
        StatusCode::ACCEPTED,
        execute_response_payload(session_id, "started", Some(sync), Some(run_id)),
        false,
    )
}

fn reply(
    origin: ExecuteOrigin<'_>,
    status: StatusCode,
    run: ExecuteResponse,
    handoff: bool,
) -> HttpResponse {
    #[derive(serde::Serialize)]
    struct Submitted<'a> {
        #[serde(flatten)]
        run: &'a ExecuteResponse,
        stream_url: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        message_id: Option<&'a str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ingress_seq: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        goal_command: Option<&'a crate::handlers::agent::chat::GoalCommandResponse>,
    }
    match origin {
        ExecuteOrigin::Chat { input: chat, .. } => {
            let mut response = HttpResponse::build(status).json(Submitted {
                run: &run,
                stream_url: &chat.stream_url,
                message_id: chat.message_id.as_deref(),
                ingress_seq: chat.ingress_seq,
                goal_command: chat.goal_command.as_ref(),
            });
            if handoff && matches!(run.status.as_str(), "queued" | "already_running") {
                response.extensions_mut().insert(QueuedChatHandoff);
            }
            response
        }
        _ => HttpResponse::build(status).json(run),
    }
}

pub(super) fn execute_response_payload(
    session_id: &str,
    status: &str,
    sync: Option<ExecuteSyncInfo>,
    run_id: Option<String>,
) -> ExecuteResponse {
    ExecuteResponse {
        session_id: session_id.to_string(),
        status: status.to_string(),
        events_url: format!("/api/v1/events/{}", session_id),
        sync,
        run_id,
    }
}
