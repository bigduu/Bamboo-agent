//! The public chat mutation. Sending a message owns both input admission and
//! starting its turn. A resume operates on work already in the session.
use super::{handler, ChatRequest, ChatResponse};
use crate::app_state::{mutation_idempotency, AppState};
use crate::error::{json_error, ResponseResult};
use crate::handlers::agent::execute::{self, ExecuteRequest};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum ChatSubmission {
    Resume(Box<Resume>),
    Send(Box<Send>),
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ResumeAction {
    Resume,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Resume {
    #[serde(rename = "action")]
    _action: ResumeAction,
    session_id: String,
    #[serde(default)]
    execution: ExecuteRequest,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum SendAction {
    Send,
}

#[derive(Deserialize)]
pub(crate) struct Send {
    #[serde(default, rename = "action")]
    _action: Option<SendAction>,
    #[serde(flatten)]
    pub(super) input: ChatRequest,
    pub(super) execution: Option<Box<ExecuteRequest>>,
}

pub(crate) async fn submit(
    state: web::Data<AppState>,
    http: HttpRequest,
    submission: web::Json<ChatSubmission>,
) -> HttpResponse {
    match submission.into_inner() {
        ChatSubmission::Resume(resume) => {
            let Resume {
                session_id,
                execution,
                ..
            } = *resume;
            if session_id.trim().is_empty() {
                return json_error(StatusCode::BAD_REQUEST, "A resume requires a session ID");
            }
            // A continuation already selects a live run. A plain resume can
            // otherwise claim an input while its Chat caller is acquiring it.
            let _submission = if !http.headers().contains_key("Bamboo-Run-Id") {
                Some(
                    state
                        .mutation_idempotency
                        .lock_chat_submission(&session_id)
                        .await,
                )
            } else {
                None
            };
            execute::handler(
                state,
                http,
                web::Path::from(session_id),
                web::Json(execution),
            )
            .await
        }
        ChatSubmission::Send(send) => {
            let Send {
                input, execution, ..
            } = *send;
            if ["Bamboo-Run-Id", "Bamboo-Input-Id", "Bamboo-Ingress-Seq"]
                .iter()
                .any(|header| http.headers().contains_key(*header))
                || execution.as_ref().is_some_and(|o| o.resume_interrupted)
            {
                return json_error(StatusCode::BAD_REQUEST, "A continuation or receipt selects existing work and cannot accompany a new message");
            }
            let birth = match exact_birth(&http) {
                Ok(value) => value,
                Err(error) => return *error,
            };
            if birth.is_some()
                && (input.session_id.is_none() || input.message.trim_start().starts_with('/'))
            {
                return json_error(
                    StatusCode::BAD_REQUEST,
                    "Exact output requires a message in an existing session",
                );
            }
            handler::submit_message(
                state,
                http,
                web::Json(input),
                Delivery::Start {
                    execution,
                    birth,
                    task_retry: None,
                },
            )
            .await
        }
    }
}

pub(super) enum Delivery {
    Start {
        execution: Option<Box<ExecuteRequest>>,
        birth: Option<chrono::DateTime<chrono::Utc>>,
        task_retry: Option<Box<bamboo_domain::TaskRequestGuard>>,
    },
    AdmissionOnly,
}

/// Kept typed between admission and activation, including durable first-chat
/// reconciliation. The external response is serialized after the run decision.
pub(crate) struct Admission {
    pub(crate) chat: ChatResponse,
    pub(crate) replay: bool,
    pub(crate) admitted_birth: Option<DateTime<Utc>>,
    pub(crate) failed_turn: Option<bamboo_engine::config::FailedTurn>,
    pub(crate) owner: Option<bamboo_engine::execution::SessionExecutionReservation>,
}

impl Admission {
    pub(super) fn ready(
        chat: ChatResponse,
        replay: bool,
        admitted_birth: Option<DateTime<Utc>>,
        failed_turn: Option<bamboo_engine::config::FailedTurn>,
    ) -> HttpResponse {
        Self {
            chat,
            replay,
            admitted_birth,
            failed_turn: failed_turn.filter(|_| !replay),
            owner: None,
        }
        .into_response()
    }

    pub(super) fn ready_owned(
        chat: ChatResponse,
        owner: bamboo_engine::execution::SessionExecutionReservation,
    ) -> HttpResponse {
        Self {
            chat,
            replay: false,
            admitted_birth: None,
            failed_turn: None,
            owner: Some(owner),
        }
        .into_response()
    }

    fn into_response(self) -> HttpResponse {
        let mut response = HttpResponse::Created().finish();
        response.extensions_mut().insert(self);
        response
    }
}

impl Delivery {
    pub(super) fn task_retry(&self) -> Option<&bamboo_domain::TaskRequestGuard> {
        match self {
            Self::Start { task_retry, .. } => task_retry.as_deref(),
            Self::AdmissionOnly => None,
        }
    }

    pub(super) fn options(&self) -> Option<&ExecuteRequest> {
        match self {
            Self::Start { execution, .. } => execution.as_deref(),
            Self::AdmissionOnly => None,
        }
    }

    pub(super) async fn finish(
        self,
        state: web::Data<AppState>,
        mut response: HttpResponse,
    ) -> HttpResponse {
        let admission = response.extensions_mut().remove::<Admission>();
        let Some(mut admission) = admission else {
            return response;
        };
        let Self::Start {
            execution, birth, ..
        } = self
        else {
            if let Some(owner) = admission.owner {
                owner.abandon().await;
            }
            return HttpResponse::build(response.status()).json(admission.chat);
        };
        if let Some(goal) = admission.chat.goal_command.as_mut() {
            goal.should_execute = false;
        }
        let execution = execution.map(|options| *options).unwrap_or_default();
        let result = execute::start_chat_turn(state, &mut admission, execution, birth).await;
        let mut chat = admission.chat;
        if result.status().is_success() {
            return result;
        }
        // Input has already been accepted. Preserve its identity on an
        // activation error so an explicit resume never appends it a second time.
        let status = result.status();
        let body = actix_web::body::to_bytes(result.into_body())
            .await
            .unwrap_or_default();
        let problem = serde_json::from_slice::<serde_json::Value>(&body).ok();
        let problem = problem.as_ref().and_then(|body| body.get("error"));
        let message = problem
            .and_then(|p| p.get("message"))
            .and_then(|v| v.as_str())
            .unwrap_or("The input was accepted but the turn could not start");
        let code = problem.and_then(|p| p.get("code")).and_then(|v| v.as_str());
        chat.status = "start_failed".into();
        #[derive(Serialize)]
        struct FailedStart<'a> {
            #[serde(flatten)]
            chat: &'a ChatResponse,
            start_error: StartError<'a>,
        }
        #[derive(Serialize)]
        struct StartError<'a> {
            message: &'a str,
            http_status: u16,
            #[serde(skip_serializing_if = "Option::is_none")]
            code: Option<&'a str>,
        }
        HttpResponse::Accepted().json(FailedStart {
            chat: &chat,
            start_error: StartError {
                message,
                http_status: status.as_u16(),
                code,
            },
        })
    }
}

pub(super) fn exact_birth(
    http: &HttpRequest,
) -> ResponseResult<Option<chrono::DateTime<chrono::Utc>>> {
    let headers = http.headers();
    if !headers.contains_key("Bamboo-Output-Scope")
        && !headers.contains_key("Bamboo-Session-Created-At")
    {
        return Ok(None);
    }
    let invalid = || {
        Box::new(json_error(StatusCode::BAD_REQUEST, "Exact output requires activation-receipt, an Idempotency-Key, and one session birth timestamp"))
    };
    if headers.get_all("Bamboo-Output-Scope").count() != 1
        || !headers
            .get("Bamboo-Output-Scope")
            .is_some_and(|h| h == "activation-receipt")
        || headers.get_all("Bamboo-Session-Created-At").count() != 1
        || headers.get_all("Idempotency-Key").count() != 1
    {
        return Err(invalid());
    }
    headers
        .get("Bamboo-Session-Created-At")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
        .map(|v| Some(v.with_timezone(&chrono::Utc)))
        .ok_or_else(invalid)
}

pub(super) fn fingerprint(
    http: &HttpRequest,
    input: &ChatRequest,
    options: Option<&ExecuteRequest>,
) -> ResponseResult<Option<mutation_idempotency::PreparedMutationIdempotency>> {
    // A negotiated local candidate can fall back to the Actor (e.g. on a
    // remote connection). Its existing message UUID still identifies a retry.
    let candidate = if http
        .headers()
        .get("Bamboo-Chat-Mode")
        .is_some_and(|h| h == "local-jsonl")
    {
        http.headers()
            .get("Bamboo-Chat-Message-Id")
            .and_then(|h| h.to_str().ok())
            .filter(|id| uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == *id))
    } else {
        None
    };
    let target = "POST /api/v1/chat";
    if let Some(birth) = exact_birth(http)? {
        return mutation_idempotency::prepare(
            http,
            "chat",
            target,
            &(input, options, birth, "activation-receipt"),
        );
    }
    // Body-level message IDs can contain Unicode. Derive a bounded transport
    // key without narrowing the domain's input-ID alphabet or sharing keys
    // across sessions. Explicit HTTP keys keep their existing namespace.
    let message_key = if !http.headers().contains_key("Idempotency-Key") && candidate.is_none() {
        input.message_id.as_ref().map(|id| {
            let session = input.session_id.as_deref().unwrap_or("");
            crate::app_state::session_create_operations::key_digest(&format!(
                "{}:{session}{id}",
                session.len()
            ))
        })
    } else {
        None
    };
    let scope = if message_key.is_some() {
        "chat-input"
    } else {
        "chat"
    };
    let candidate = candidate.or(message_key.as_deref());
    match options {
        Some(execution) => mutation_idempotency::prepare_with_fallback(
            http,
            scope,
            target,
            &(input, execution),
            candidate,
        ),
        None => mutation_idempotency::prepare_with_fallback(http, scope, target, input, candidate),
    }
}
