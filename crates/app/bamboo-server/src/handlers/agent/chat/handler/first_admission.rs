use actix_web::{
    http::{header, StatusCode},
    web, HttpRequest, HttpResponse, ResponseError,
};
use bamboo_domain::{SessionInboxReceipt, SessionMessageEnvelope, SessionMessageId};
use bamboo_storage::FileSessionInbox;
use uuid::Uuid;

use crate::app_state::mutation_idempotency::{
    self, conflict_response, PreparedMutationIdempotency,
};
use crate::app_state::session_create_operations::{
    FirstChatAdmission, SessionCreateOperationRecord, StoredOperationError, StoredOperationStatus,
};
use crate::app_state::AppState;
use crate::error::{json_error_with_code, ResponseResult};
use crate::handlers::agent::paced_loop;

use super::{created_chat_response, handle_chat, parse_goal_command, ChatRequest};

const NOT_ADMITTED: &str = "first_chat_not_admitted";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Action {
    Admit,
    Recover,
}

pub(super) fn is_first_chat(request: &ChatRequest) -> bool {
    request.session_id.is_none()
        && parse_goal_command(&request.message).is_none()
        && paced_loop::parse_chat_command(&request.message).is_none()
}

#[cfg(test)]
pub(super) fn prepare(
    http: &HttpRequest,
    request: &ChatRequest,
) -> ResponseResult<Option<PreparedMutationIdempotency>> {
    mutation_idempotency::prepare(http, "chat", "POST /api/v1/chat", request)
}

pub(crate) async fn recover_first_chat(
    state: web::Data<AppState>,
    http: HttpRequest,
    request: web::Json<super::super::turn::Send>,
) -> HttpResponse {
    let request = request.into_inner();
    let options = request.execution;
    let request = web::Json(request.input);
    let mut response = if is_first_chat(&request) {
        match super::super::turn::fingerprint(&http, &request, options.as_ref()) {
            Ok(Some(prepared)) => {
                execute(
                    state,
                    request,
                    http,
                    prepared,
                    Action::Recover,
                    super::super::turn::Delivery::AdmissionOnly,
                )
                .await
            }
            Ok(None) => typed_error(
                StatusCode::BAD_REQUEST,
                "first_chat_key_required",
                "First chat recovery requires the original Idempotency-Key.",
            ),
            Err(response) => *response,
        }
    } else {
        typed_error(
            StatusCode::BAD_REQUEST,
            "invalid_first_chat_recovery",
            "Use the body of the original first chat request.",
        )
    };
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

pub(super) async fn check_key(state: &AppState, key_digest: &str) -> ResponseResult<()> {
    match state.session_create_operations.load(key_digest).await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(conflict_response().into()),
        Err(error) => Err(unconfirmed(error).into()),
    }
}

pub(super) async fn execute(
    state: web::Data<AppState>,
    request: web::Json<ChatRequest>,
    http: HttpRequest,
    prepared: PreparedMutationIdempotency,
    action: Action,
    delivery: super::super::turn::Delivery,
) -> HttpResponse {
    // The worker-local task owns the request and the durable claim even when
    // the caller drops its response future.
    let owned = actix_web::rt::spawn(async move {
        let cache = state.mutation_idempotency.clone();
        let key = prepared.clone();
        let remember_run = action == Action::Admit
            && matches!(delivery, super::super::turn::Delivery::Start { .. });
        let operation = || async {
            let activate_via_coordinator =
                matches!(delivery, super::super::turn::Delivery::AdmissionOnly);
            let response = execute_owned(
                state.clone(),
                request,
                http,
                &prepared,
                action,
                activate_via_coordinator,
            )
            .await;
            delivery.finish(state, response).await
        };
        if remember_run {
            cache.execute_successful(key, operation).await
        } else {
            cache.execute_durable(&key, operation).await
        }
    });
    match owned.await {
        Ok(response) => response,
        Err(error) => unconfirmed(error),
    }
}

async fn execute_owned(
    state: web::Data<AppState>,
    request: web::Json<ChatRequest>,
    http: HttpRequest,
    prepared: &PreparedMutationIdempotency,
    action: Action,
    activate_via_coordinator: bool,
) -> HttpResponse {
    let store = &state.session_create_operations;
    let key = &prepared.key_digest;
    let _claim = match store.lock(key).await {
        Ok(claim) => claim,
        Err(error) => return unconfirmed(error),
    };
    let (mut operation, is_new) = match store.load_claimed(key).await {
        Ok(Some(operation)) => {
            if operation.payload_fingerprint != prepared.payload_fingerprint {
                return conflict_response();
            }
            (operation, false)
        }
        Ok(None) => {
            let mut operation = SessionCreateOperationRecord::pending(
                key.clone(),
                prepared.payload_fingerprint.clone(),
                Uuid::new_v4().to_string(),
            );
            let supplied_id = request
                .message_id
                .as_deref()
                .map(SessionMessageId::parse)
                .transpose();
            let (input_id, invalid_id) = match supplied_id {
                Ok(id) => (id.unwrap_or_else(SessionMessageId::new), None),
                Err(error) => (SessionMessageId::new(), Some(error)),
            };
            operation.first_chat = Some(FirstChatAdmission {
                input_id,
                input_digest: None,
                generation: None,
            });
            if let Some(error) = invalid_id {
                operation.mark_failed(StoredOperationError {
                    http_status: StatusCode::BAD_REQUEST.as_u16(),
                    code: "first_chat_invalid_input_id".into(),
                    message: error.to_string(),
                });
            }
            (operation, true)
        }
        Err(error) => return unconfirmed(error),
    };

    if let Err(error) = crate::handlers::agent::tickets::require_supervisor_owner(
        &state,
        &http,
        &operation.session_id,
    )
    .await
    {
        return crate::handlers::agent::tickets::TicketHttpError::from(error).error_response();
    }
    if is_new && (action == Action::Admit || operation.status == StoredOperationStatus::Failed) {
        if let Err(error) = store.save(&operation).await {
            return unconfirmed(error);
        }
    }
    let Some(admission) = operation.first_chat.as_ref() else {
        return unconfirmed("the stored operation has no first-chat identity");
    };
    match operation.status {
        StoredOperationStatus::Succeeded => {
            let Some(generation) = admission
                .generation
                .filter(|&value| value > 0 && admission.input_digest.is_some())
            else {
                return unconfirmed("the completed operation has no Inbox generation");
            };
            return committed_response(
                action,
                &operation.session_id,
                &SessionInboxReceipt {
                    id: admission.input_id.clone(),
                    generation,
                },
                true,
            );
        }
        StoredOperationStatus::Failed => {
            let Some(error) = operation.error.as_ref() else {
                return unconfirmed("the rejected operation has no recorded error");
            };
            return failed_response(action, error);
        }
        StoredOperationStatus::Pending => {}
    }

    if action == Action::Recover && admission.input_digest.is_none() {
        // The same claim excludes the original request. Every admission path
        // persists the prepared digest before publishing a User input.
        let absence = StoredOperationError {
            http_status: StatusCode::CONFLICT.as_u16(),
            code: NOT_ADMITTED.into(),
            message: "First chat recovery confirmed that no input was admitted.".into(),
        };
        operation.mark_failed(absence.clone());
        return match store.save(&operation).await {
            Ok(()) => failed_response(action, &absence),
            Err(error) => unconfirmed(error),
        };
    }

    match state
        .session_store
        .probe_root_session_from_disk(&operation.session_id)
        .await
    {
        Ok(Some(_)) => return reconcile_committed(&state, &mut operation, action, true).await,
        Ok(None) if admission.input_digest.is_some() => {
            return unconfirmed("the Session disappeared after its input was prepared");
        }
        Ok(None) => {}
        Err(error) => return unconfirmed(error),
    }

    let response = handle_chat(
        state.clone(),
        request,
        &http,
        operation.session_id.clone(),
        Some(&mut operation),
        activate_via_coordinator,
    )
    .await;
    let status = response.status();
    if status == StatusCode::CREATED
        || (status.is_server_error()
            && operation
                .first_chat
                .as_ref()
                .is_some_and(|chat| chat.input_digest.is_some()))
    {
        return reconcile_committed(&state, &mut operation, action, false).await;
    }
    if status.is_client_error() {
        operation.mark_failed(StoredOperationError {
            http_status: status.as_u16(),
            code: "first_chat_rejected".into(),
            message: "The first chat request was rejected".into(),
        });
        if let Err(error) = store.save(&operation).await {
            return unconfirmed(error);
        }
    }
    response
}

/// Bind the actual post-hook envelope before transport can publish it.
pub(super) async fn bind_input(
    state: &AppState,
    operation: Option<&mut SessionCreateOperationRecord>,
    envelope: &SessionMessageEnvelope,
) -> ResponseResult<()> {
    let Some(operation) = operation else {
        return Ok(());
    };
    let admission = operation
        .first_chat
        .as_mut()
        .filter(|admission| admission.input_id == envelope.id)
        .filter(|_| operation.session_id == envelope.target_session_id)
        .ok_or_else(|| unconfirmed("the prepared input differs from the reservation"))?;
    admission.input_digest =
        Some(FileSessionInbox::user_input_digest(envelope).map_err(unconfirmed)?);
    state
        .session_create_operations
        .save(operation)
        .await
        .map_err(|error| unconfirmed(error).into())
}

async fn reconcile_committed(
    state: &AppState,
    operation: &mut SessionCreateOperationRecord,
    action: Action,
    replay: bool,
) -> HttpResponse {
    match complete(state, operation).await {
        Ok(receipt) => committed_response(action, &operation.session_id, &receipt, replay),
        Err(response) => *response,
    }
}

async fn complete(
    state: &AppState,
    operation: &mut SessionCreateOperationRecord,
) -> ResponseResult<SessionInboxReceipt> {
    let admission = operation
        .first_chat
        .as_mut()
        .ok_or_else(|| unconfirmed("the stored operation has no first-chat identity"))?;
    let digest = admission
        .input_digest
        .as_deref()
        .ok_or_else(|| unconfirmed("the Session exists without a prepared first input"))?;
    let inbox = state
        .session_inbox
        .as_any()
        .and_then(|inbox| inbox.downcast_ref::<FileSessionInbox>())
        .ok_or_else(|| unconfirmed("the Host Inbox cannot observe a durable receipt"))?;
    let receipt = inbox
        .observe_user_input_receipt(&operation.session_id, &admission.input_id, digest)
        .await
        .map_err(unconfirmed)?
        .ok_or_else(|| unconfirmed("the Session exists without its first input receipt"))?;
    admission.generation = Some(receipt.generation);
    operation.mark_succeeded();
    state
        .session_create_operations
        .save(operation)
        .await
        .map_err(unconfirmed)?;
    Ok(receipt)
}

fn committed_response(
    action: Action,
    session_id: &str,
    receipt: &SessionInboxReceipt,
    replay: bool,
) -> HttpResponse {
    match action {
        Action::Admit => {
            let mut response = created_chat_response(session_id.into(), Some(receipt));
            if let Some(admission) = response
                .extensions_mut()
                .get_mut::<super::super::turn::Admission>()
            {
                admission.replay = replay;
            }
            response
        }
        Action::Recover => HttpResponse::Ok().json(serde_json::json!({
            "status": "committed",
            "session_id": session_id,
            "message_id": receipt.id,
            "ingress_seq": receipt.generation,
            "stream_url": format!("/api/v1/events/{session_id}"),
        })),
    }
}

fn failed_response(action: Action, error: &StoredOperationError) -> HttpResponse {
    match action {
        Action::Admit => typed_error(
            StatusCode::from_u16(error.http_status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            &error.code,
            &error.message,
        ),
        Action::Recover if error.code == NOT_ADMITTED => {
            HttpResponse::Ok().json(serde_json::json!({"status": "not_admitted"}))
        }
        Action::Recover => HttpResponse::Ok().json(serde_json::json!({
            "status": "rejected",
            "error": {
                "type": "api_error",
                "code": error.code,
                "message": error.message,
                "http_status": error.http_status,
            },
        })),
    }
}

fn typed_error(status: StatusCode, code: &str, message: &str) -> HttpResponse {
    json_error_with_code(status, message.into(), Some(code))
}

fn unconfirmed(error: impl std::fmt::Display) -> HttpResponse {
    tracing::warn!(%error, "first chat operation is indeterminate");
    typed_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "first_chat_indeterminate",
        "The first chat result is unconfirmed. Retry with the same Idempotency-Key.",
    )
}
