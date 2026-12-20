use super::{handler, turn::Delivery, ChatRequest};
use crate::{app_state::AppState, error::json_error};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_domain::{Session, SessionMessageId, TaskRequestGuard};

/// Called only after the owner consumed a one-shot decision. No request
/// headers, Markdown or task descriptions can select execution options.
pub(crate) async fn start_task_retry(
    state: web::Data<AppState>,
    http: HttpRequest,
    session: &Session,
    task_id: &str,
    request_id: &str,
) -> HttpResponse {
    if [
        "Bamboo-Chat-Mode",
        "Bamboo-Chat-Message-Id",
        "Bamboo-Output-Scope",
        "Bamboo-Session-Created-At",
        "Bamboo-Run-Id",
        "Bamboo-Input-Id",
        "Bamboo-Ingress-Seq",
    ]
    .iter()
    .any(|h| http.headers().contains_key(*h))
        || SessionMessageId::parse(request_id).is_err()
        || task_id.is_empty()
        || task_id.len() > 64
        || !task_id
            .chars()
            .all(|c| c.is_alphanumeric() || "_.:-".contains(c))
    {
        return json_error(StatusCode::BAD_REQUEST, "Invalid Task retry input");
    }
    let Some(expected) = TaskRequestGuard::capture(session) else {
        return json_error(
            StatusCode::CONFLICT,
            "Task or session is no longer available",
        );
    };
    let Some(version) = session
        .task_list_version_meta()
        .and_then(|v| v.parse::<u64>().ok())
    else {
        return json_error(StatusCode::CONFLICT, "Task plan revision unavailable");
    };
    let request = ChatRequest {
        session_id: Some(session.id.clone()),
        message_id: Some(request_id.to_owned()),
        model: Some(session.model.clone()),
        model_ref: session.model_ref.clone(),
        message: format!(
            "Retry only the blocked Task step with ID \"{task_id}\" in plan version {version}. This retry was approved for this exact revision, including its current approach, priority and phase. Compare against this revision when checking for changes. Verify the prerequisites and earlier effects before acting. Stop if the step has changed since approval or it is unsafe. This approval grants no tool permissions. If denied, keep it blocked. Use Task updates by ID, preserve other steps, and verify evidence before marking complete."
        ),
        expected_root_mode: Some(expected.mode.clone()),
        ..Default::default()
    };
    handler::submit_message(
        state,
        http,
        web::Json(request),
        Delivery::Start {
            execution: None,
            birth: Some(session.created_at),
            task_retry: Some(Box::new(expected)),
        },
    )
    .await
}
