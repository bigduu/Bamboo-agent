//! Read the captured output for one committed command handoff.
use actix_web::{http::header, http::StatusCode, web, HttpRequest, HttpResponse, ResponseError};
use bamboo_domain::{
    is_matching_session_message, BackgroundExecOutputPreview, BackgroundExecStopReceipt, Session,
    SessionMessageBody, SessionMessageEnvelope, BACKGROUND_EXEC_STOP_RECEIPT_PREFIX,
};
use bamboo_tools::tools::exec_command::{
    observe_background_exec, BackgroundCommandInvocation, BackgroundExecObservation,
    BACKGROUND_COMMAND_INVOCATION_KEY,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::app_state::AppState;

#[derive(Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CommandStatus {
    Running,
    Finishing,
    Completed,
    Failed,
    Stopped,
    Unconfirmed,
}

impl CommandStatus {
    fn from_capture(status: &str, exit_code: Option<i32>) -> Self {
        match (status, exit_code) {
            ("running", _) => Self::Running,
            ("finishing", _) => Self::Finishing,
            ("completed", Some(0)) => Self::Completed,
            ("completed", Some(_)) | ("error", _) => Self::Failed,
            ("killed", _) => Self::Stopped,
            _ => Self::Unconfirmed,
        }
    }
}

#[derive(Serialize)]
struct Observation {
    status: CommandStatus,
    exit_code: Option<i32>,
    #[serde(flatten)]
    preview: BackgroundExecOutputPreview,
    error: Option<String>,
    finished_at: Option<DateTime<Utc>>,
}

impl From<BackgroundExecObservation> for Observation {
    fn from(value: BackgroundExecObservation) -> Self {
        Self {
            status: CommandStatus::from_capture(value.status, value.exit_code),
            exit_code: value.exit_code,
            preview: value.preview,
            error: value.error,
            finished_at: None,
        }
    }
}

impl Observation {
    fn unconfirmed() -> Self {
        Self {
            status: CommandStatus::Unconfirmed,
            exit_code: None,
            preview: BackgroundExecOutputPreview {
                output: String::new(),
                output_truncated: false,
                last_output_at: None,
            },
            error: None,
            finished_at: None,
        }
    }
}

#[derive(Deserialize)]
struct TerminalCapture {
    status: String,
    exit_code: Option<i32>,
    output: String,
    #[serde(default)]
    output_omitted_bytes: usize,
    error: Option<String>,
}

fn retained_completion(
    session: &Session,
    handle: &str,
    handed_off_at: DateTime<Utc>,
) -> Option<Observation> {
    session.messages.iter().rev().find_map(|message| {
        let marker = message.metadata.as_ref()?.get("session_message")?;
        if marker["correlation_id"].as_str() != Some(handle) {
            return None;
        }
        let envelope: SessionMessageEnvelope = serde_json::from_value(marker.clone()).ok()?;
        if envelope.target_session_id != session.id
            || envelope.created_at < handed_off_at
            || envelope.background_exec_completion_handle() != Some(handle)
            || !envelope
                .background_exec_wait_owner()
                .ok()
                .flatten()?
                .matches_conversation(session)
            || !is_matching_session_message(message, &envelope)
        {
            return None;
        }
        let SessionMessageBody::RuntimeInstruction(instruction) = &envelope.body else {
            return None;
        };
        let data = instruction.data.as_ref()?;
        let result: TerminalCapture = serde_json::from_str(data["result"].as_str()?).ok()?;
        let status = CommandStatus::from_capture(&result.status, result.exit_code);
        if data["status"].as_str() != Some(result.status.as_str())
            || data["exit_code"].as_i64() != result.exit_code.map(i64::from)
            || !matches!(
                status,
                CommandStatus::Completed | CommandStatus::Failed | CommandStatus::Stopped
            )
        {
            return None;
        }
        Some(Observation {
            status,
            exit_code: result.exit_code,
            preview: data
                .get("output_preview")
                .and_then(|preview| BackgroundExecOutputPreview::deserialize(preview).ok())
                .unwrap_or(BackgroundExecOutputPreview {
                    output: result.output,
                    output_truncated: result.output_omitted_bytes > 0,
                    last_output_at: None,
                }),
            error: result.error,
            finished_at: Some(envelope.created_at),
        })
    })
}

fn confirmed_stop(
    session: &Session,
    run_id: &str,
    handle: &str,
) -> Option<BackgroundExecStopReceipt> {
    session
        .metadata
        .get(&format!("{BACKGROUND_EXEC_STOP_RECEIPT_PREFIX}{handle}"))
        .and_then(|raw| serde_json::from_str::<BackgroundExecStopReceipt>(raw).ok())
        .filter(|receipt| {
            receipt.confirmed
                && receipt.conversation.matches(session)
                && receipt
                    .native_run_id
                    .as_deref()
                    .or_else(|| session.background_exec_wait_run_id(handle))
                    .or(receipt.run_id.as_deref())
                    == Some(run_id)
        })
}

fn error(status: StatusCode, message: &str) -> HttpResponse {
    let mut response = crate::error::json_error(status, message);
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

pub(crate) async fn handler(
    state: web::Data<AppState>,
    request: HttpRequest,
    path: web::Path<(String, String, String)>,
) -> HttpResponse {
    if let Err(reason) = super::tickets::user(&state, &request).await {
        return super::tickets::TicketHttpError::from(reason).error_response();
    }
    let (id, run_id, command_id) = path.into_inner();
    let birth = request
        .headers()
        .get("Bamboo-Session-Created-At")
        .filter(|_| {
            request
                .headers()
                .get_all("Bamboo-Session-Created-At")
                .count()
                == 1
        })
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<DateTime<Utc>>().ok());
    let Some(birth) = birth else {
        return error(
            StatusCode::BAD_REQUEST,
            "An exact Session creation time is required",
        );
    };
    if run_id.is_empty()
        || run_id.len() > 128
        || !run_id.bytes().all(|b| b.is_ascii_graphic())
        || !uuid::Uuid::parse_str(&command_id).is_ok_and(|value| value.to_string() == command_id)
    {
        return error(StatusCode::BAD_REQUEST, "Invalid run or command identity");
    }

    // Keep the notice, completion and live owner scoped to one Session lifetime.
    let _guard = state.persistence.acquire_lock(&id).await;
    let session = match state.storage.load_session(&id).await {
        Ok(Some(session))
            if session.created_at == birth && crate::skill_runtime::registered_main(&session) =>
        {
            session
        }
        Ok(_) => return error(StatusCode::GONE, "The selected Session is unavailable"),
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Session could not be verified",
            )
        }
    };
    let Some(notice) = session
        .background_exec_wait_notice(&command_id)
        .filter(|notice| {
            notice
                .metadata
                .as_ref()
                .and_then(|meta| meta["run_id"].as_str())
                == Some(run_id.as_str())
        })
    else {
        return error(
            StatusCode::GONE,
            "The selected command handoff is unavailable",
        );
    };

    let invocation = notice
        .metadata
        .as_ref()
        .and_then(|meta| meta.get(BACKGROUND_COMMAND_INVOCATION_KEY))
        .and_then(|value| {
            serde_json::from_value::<BackgroundCommandInvocation>(value.clone()).ok()
        });
    let live = observe_background_exec(&id, birth, &run_id, &command_id)
        .await
        .map(Observation::from);
    let terminal = retained_completion(&session, &command_id, notice.created_at);
    let mut observation = match (live, terminal) {
        (Some(mut live), Some(terminal)) if live.status == terminal.status => {
            live.finished_at = terminal.finished_at;
            live
        }
        (_, Some(terminal)) => terminal,
        (Some(live), None) => live,
        (None, None) => Observation::unconfirmed(),
    };
    if let Some(receipt) = confirmed_stop(&session, &run_id, &command_id) {
        observation.status = CommandStatus::Stopped;
        if let Some(output) = receipt.terminal_output {
            observation.exit_code = output.exit_code;
            observation.preview = output.preview;
            observation.error = output.error;
            observation.finished_at = Some(output.confirmed_at);
        }
    }
    HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(serde_json::json!({
            "schema_version": 1,
            "session_id": id,
            "session_created_at": birth,
            "run_id": run_id,
            "command_id": command_id,
            "observed_at": Utc::now(),
            "invocation": invocation,
            "observation": observation
        }))
}
