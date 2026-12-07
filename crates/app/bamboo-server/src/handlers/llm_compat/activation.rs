//! Protocol-neutral receipt activation glue over the existing Native HTTP port.
//! No vendor transcript, independent claim, cache or lifecycle controller.
use std::sync::{Arc, OnceLock};

use crate::{
    app_state::AppState,
    handlers::agent::{execute, run_output::SELECTED_OUTPUT_ON_ADMISSION, tickets},
};
use actix_web::{
    body::{to_bytes, EitherBody, MessageBody},
    dev::{ServiceRequest, ServiceResponse},
    http::{header, header::HeaderMap, StatusCode},
    middleware::Next,
    web, Error, HttpRequest, HttpResponse, HttpResponseBuilder, ResponseError,
};
use bamboo_engine::runtime::execution::visible_messages::VisibleMessageStream;
use serde_json::Value;

pub(crate) const MODE: &str = "Bamboo-Activation";
pub(crate) const SESSION: &str = "Bamboo-Session-Id";
const SELECTORS: [&str; 4] = [
    "Bamboo-Input-Id",
    "Bamboo-Ingress-Seq",
    "Bamboo-Session-Created-At",
    "Idempotency-Key",
];

#[derive(Clone, Copy)]
enum ActivationMode {
    Receipt,
    Completion,
}

impl ActivationMode {
    fn header_value(self) -> &'static str {
        match self {
            Self::Receipt => "receipt",
            Self::Completion => "completion",
        }
    }
}

/// The read identity returned by the verified Native admission.
pub(crate) struct ActivatedRun {
    pub(crate) session_id: String,
    pub(crate) run_id: String,
    pub(crate) birth: String,
    pub(crate) input_id: String,
    pub(crate) ingress_seq: u64,
    pub(crate) live_output: Option<Arc<VisibleMessageStream>>,
    headers: HeaderMap,
}

impl ActivatedRun {
    pub(crate) fn response(&self, status: StatusCode) -> HttpResponseBuilder {
        let mut response = HttpResponse::build(status);
        for (name, value) in &self.headers {
            if name != header::CONTENT_LENGTH
                && name != header::CONTENT_TYPE
                && name != header::TRANSFER_ENCODING
            {
                response.insert_header((name.clone(), value.clone()));
            }
        }
        response.insert_header((header::CACHE_CONTROL, "no-store"));
        response
    }
}

type VendorErrorBody = fn(StatusCode, Option<&str>, &str) -> Value;

pub(crate) async fn format_admission_error(
    native: HttpResponse,
    render: VendorErrorBody,
) -> HttpResponse {
    let (mut head, body) = native.into_parts();
    let status = match head.status() {
        status if status.is_client_error() || status.is_server_error() => status,
        _ => StatusCode::BAD_GATEWAY,
    };
    let details = to_bytes(body)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or_default();
    let error = &details["error"];
    let message = if status.is_client_error() {
        error["message"]
            .as_str()
            .or_else(|| error.as_str())
            .unwrap_or("The selected run was not admitted")
    } else {
        "The selected run could not be admitted"
    };
    let body = render(status, error["code"].as_str(), message);
    *head.status_mut() = status;
    let headers = head.headers_mut();
    headers.remove(header::CONTENT_LENGTH);
    headers.remove(header::TRANSFER_ENCODING);
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    head.set_body(body.to_string()).map_into_boxed_body()
}

/// Project access errors that arrive before a selected vendor handler.
pub(crate) async fn format_selected_access_errors<B: MessageBody + 'static>(
    request: ServiceRequest,
    next: Next<B>,
    selected: bool,
    render: VendorErrorBody,
) -> Result<ServiceResponse<EitherBody<B>>, Error> {
    let response = next.call(request).await?;
    if !selected
        || !matches!(
            response.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        )
    {
        return Ok(response.map_into_left_body());
    }
    let (request, response) = response.into_parts();
    let response = format_admission_error(response.map_into_boxed_body(), render).await;
    Ok(ServiceResponse::new(request, response).map_into_right_body())
}

pub(crate) fn requested(http: &HttpRequest) -> bool {
    [MODE, SESSION, SELECTORS[0], SELECTORS[1], SELECTORS[2]]
        .iter()
        .any(|name| http.headers().contains_key(*name))
}

pub(crate) fn completion_requested(http: &HttpRequest) -> bool {
    http.headers()
        .get(MODE)
        .and_then(|value| value.to_str().ok())
        == Some(ActivationMode::Completion.header_value())
}

pub(crate) fn error(status: StatusCode, code: &str, message: &str) -> HttpResponse {
    HttpResponse::build(status).insert_header((header::CACHE_CONTROL,"no-store"))
        .json(serde_json::json!({"error":{"type":"bamboo_activation_error","code":code,"message":message}}))
}
pub(crate) fn unsupported() -> HttpResponse {
    error(
        StatusCode::NOT_IMPLEMENTED,
        "bamboo_activation_not_supported",
        "Receipt activation is not supported by this endpoint",
    )
}
fn no_store(mut response: HttpResponse) -> HttpResponse {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}
fn session_id(http: &HttpRequest, mode: ActivationMode) -> Option<String> {
    if http.headers().get_all(MODE).count() != 1
        || http.headers().get(MODE)?.to_str().ok()? != mode.header_value()
        || http.headers().get_all(SESSION).count() != 1
        || SELECTORS
            .iter()
            .any(|name| http.headers().get_all(*name).count() != 1)
    {
        return None;
    }
    let id = http.headers().get(SESSION)?.to_str().ok()?;
    // A deliberately bounded URL-safe subset of existing session identities.
    (!id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'))
    .then(|| id.to_owned())
}

pub(crate) async fn activate(state: web::Data<AppState>, http: HttpRequest) -> HttpResponse {
    let run = match activate_exact(state, http, ActivationMode::Receipt).await {
        Ok(run) => run,
        Err(response) => return *response,
    };
    let id = &run.session_id;
    let run_id = &run.run_id;
    run.response(StatusCode::ACCEPTED).json(serde_json::json!({
        "object": "bamboo.activation", "status": "started", "session_id": id, "run_id": run_id,
        "session_created_at": run.birth, "input": {"message_id": run.input_id, "ingress_seq": run.ingress_seq},
        "output_scope": "visible_messages", "output_url": format!("/api/v1/sessions/{id}/runs/{run_id}/output"),
        "cancel_url": format!("/api/v1/sessions/{id}/stop"), "cancel_header": {"Bamboo-Run-Id": run_id}
    }))
}

pub(crate) async fn activate_completion(
    state: web::Data<AppState>,
    http: HttpRequest,
) -> Result<ActivatedRun, Box<HttpResponse>> {
    activate_exact(state, http, ActivationMode::Completion).await
}

async fn activate_exact(
    state: web::Data<AppState>,
    http: HttpRequest,
    mode: ActivationMode,
) -> Result<ActivatedRun, Box<HttpResponse>> {
    let Some(id) = session_id(&http, mode) else {
        let message = match mode {
            ActivationMode::Receipt => "Receipt activation requires single mode=receipt, URL-safe session id, input id, positive ingress seq, expected Root birth and idempotency key headers",
            ActivationMode::Completion => "Completion activation requires single mode=completion, URL-safe session id, input id, positive ingress seq, expected Root birth and idempotency key headers",
        };
        return Err(Box::new(error(
            StatusCode::BAD_REQUEST,
            "invalid_bamboo_activation",
            message,
        )));
    };
    // A provider/Worker-scoped credential must never become a User execution
    // capability merely by reaching its allowed model-proxy endpoint.
    if let Err(reason) = tickets::user(&state, &http).await {
        return Err(Box::new(no_store(
            tickets::TicketHttpError::from(reason).error_response(),
        )));
    }
    let request = execute::ExecuteRequest {
        model: None,
        provider: None,
        model_ref: None,
        skill_mode: None,
        reasoning_effort: None,
        client_sync: None,
        no_human_approver: false,
        run_budget: None,
        upstream_retry: None,
        live_bootstrap_resume: false,
        resume_interrupted: false,
    };
    // Keep Native validation, the single execute idempotency namespace and
    // actual selected Root reservation/claim/Ready/spawn exactly authoritative.
    let activation = Box::pin(execute::handler(
        state,
        http,
        web::Path::from(id.clone()),
        web::Json(request),
    ));
    let (response, live_output) = match mode {
        ActivationMode::Receipt => (activation.await, None),
        ActivationMode::Completion => {
            let capture = Arc::new(OnceLock::new());
            let response = SELECTED_OUTPUT_ON_ADMISSION
                .scope(Arc::clone(&capture), activation)
                .await;
            (response, capture.get().cloned())
        }
    };
    if response.status() != StatusCode::ACCEPTED {
        return Err(Box::new(no_store(response)));
    }
    let (head, body) = response.into_parts();
    let Ok(bytes) = to_bytes(body).await else {
        return Err(Box::new(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_native_activation_response",
            "Native activation response could not be read",
        )));
    };
    let Ok(native) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Err(Box::new(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_native_activation_response",
            "Native activation response could not be decoded",
        )));
    };
    let Some(run) = native["run_id"].as_str().filter(|run| {
        !run.is_empty()
            && run.len() <= 128
            && run
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    }) else {
        return Err(Box::new(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_native_activation_response",
            "Native activation response has no exact run identity",
        )));
    };
    let input = head
        .headers()
        .get(SELECTORS[0])
        .and_then(|v| v.to_str().ok());
    let generation = head
        .headers()
        .get(SELECTORS[1])
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0);
    let birth = head
        .headers()
        .get(SELECTORS[2])
        .and_then(|v| v.to_str().ok());
    let (Some(input), Some(generation), Some(birth)) = (input, generation, birth) else {
        return Err(Box::new(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_native_activation_response",
            "Native activation response has no bound input receipt",
        )));
    };
    if native["session_id"] != id || native["status"] != "started" {
        return Err(Box::new(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_native_activation_response",
            "Native activation response target or disposition differs",
        )));
    }
    Ok(ActivatedRun {
        session_id: id,
        run_id: run.to_owned(),
        birth: birth.to_owned(),
        input_id: input.to_owned(),
        ingress_seq: generation,
        live_output,
        headers: head.headers().clone(),
    })
}
