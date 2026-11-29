//! Read the retained disposition of one managed permission occurrence.

use std::io;

use actix_web::{http::header, web, HttpRequest, HttpResponse};
use bamboo_domain::{
    permission_request_generation, validate_supervisor_target_id, ActorDirectoryError,
    ResponseOccurrence, Role, Session,
};
use bamboo_engine::session_app::approval_replay::read_reparked_permission_decision;
use bamboo_orchestration::managed_session::approval::resolved_approval_continuation;
use bamboo_tools::permission::{PermissionDecisionKind, PermissionDecisionReceipt};
use serde::{Deserialize, Serialize};

use super::project_scope::canonical_reference;
use crate::{app_state::AppState, error::AppError, handlers::agent::tickets};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovalReceiptQuery {
    session_id: String,
    request_id: String,
    request_generation: String,
}

#[derive(Serialize)]
struct ApprovalReceiptView {
    session_id: String,
    request_id: String,
    request_generation: String,
    decision: PermissionDecisionKind,
    decided_at: Option<chrono::DateTime<chrono::Utc>>,
    continuation_confirmed: bool,
}

fn saved_decision(
    session: &Session,
    query: &ApprovalReceiptQuery,
) -> Option<(ResponseOccurrence, ApprovalReceiptView)> {
    let results = session.messages.iter().rev().filter(|message| {
        message.role == Role::Tool
            && message.tool_call_id.as_deref() == Some(query.request_id.as_str())
    });
    for message in results {
        let (decision, decided_at, continuation_confirmed) =
            if permission_request_generation(message).as_deref()
                == Some(query.request_generation.as_str())
            {
                let receipt = PermissionDecisionReceipt::deserialize(
                    message
                        .metadata
                        .as_ref()?
                        .get("permission_decision_receipt")?,
                )
                .ok()?;
                if receipt.session_id != session.id
                    || receipt.decision.request_id != query.request_id
                    || receipt.decision.request_generation != query.request_generation
                {
                    return None;
                }
                (receipt.decision.decision, Some(receipt.decided_at), false)
            } else if let Some((decision, decided_at)) = read_reparked_permission_decision(
                session,
                message,
                &query.request_id,
                &query.request_generation,
            ) {
                (decision, decided_at, true)
            } else {
                continue;
            };

        let occurrence = ResponseOccurrence {
            tool_call_id: query.request_id.clone(),
            tool_result_message_id: message.id.clone(),
            permission_generation: Some(query.request_generation.clone()),
        };
        return Some((
            occurrence,
            ApprovalReceiptView {
                session_id: session.id.clone(),
                request_id: query.request_id.clone(),
                request_generation: query.request_generation.clone(),
                decision,
                decided_at,
                continuation_confirmed,
            },
        ));
    }
    None
}

fn receipt_not_found() -> HttpResponse {
    HttpResponse::NotFound()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(serde_json::json!({
            "code": "approval_receipt_not_found",
            "error": crate::error::error_value("Approval receipt not found")
        }))
}

/// Read one immutable authorized Session snapshot and project its saved receipt.
pub async fn read_approval_receipt(
    state: web::Data<AppState>,
    request: HttpRequest,
    query: web::Query<ApprovalReceiptQuery>,
) -> actix_web::Result<HttpResponse> {
    tickets::user(&state, &request)
        .await
        .map_err(tickets::TicketHttpError::from)?;
    validate_supervisor_target_id(&query.session_id)
        .map_err(|error| AppError::BadRequest(error.into()))?;
    if query.request_id.trim().is_empty() || query.request_generation.trim().is_empty() {
        return Err(AppError::BadRequest(
            "An exact approval request ID and generation are required".into(),
        )
        .into());
    }

    let supervisor = match canonical_reference(&state).await {
        Ok(reference) => reference,
        Err(response) => return Ok(*response),
    };
    let (session, observed) = match state
        .storage
        .load_supervisor_current_user_observed_session(&supervisor, &query.session_id)
        .await
    {
        Ok(snapshot) => snapshot,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            ) || matches!(
                error
                    .get_ref()
                    .and_then(|inner| inner.downcast_ref::<ActorDirectoryError>()),
                Some(ActorDirectoryError::NotFound(_))
            ) =>
        {
            return Ok(receipt_not_found());
        }
        Err(error) => return Err(AppError::from(error).into()),
    };
    if observed.session_id != query.session_id || !observed.matches(&session) {
        return Ok(receipt_not_found());
    }
    let Some((occurrence, mut receipt)) = saved_decision(&session, &query) else {
        return Ok(receipt_not_found());
    };
    let Some(continuation_confirmed) =
        resolved_approval_continuation(&supervisor, &session, &occurrence)
    else {
        return Ok(receipt_not_found());
    };
    receipt.continuation_confirmed |= continuation_confirmed;

    Ok(HttpResponse::Ok()
        .insert_header((header::CACHE_CONTROL, "no-store"))
        .json(receipt))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::Message;
    use serde_json::json;

    #[test]
    fn retained_requests_are_selected_by_concrete_generation() {
        let mut session = Session::new("recorded-session", "fixture-model");
        for (generation, receipt_generation, decision) in [
            ("first", "first", PermissionDecisionKind::DenyOnce),
            ("second", "second", PermissionDecisionKind::AllowOnce),
            ("reparked", "stale", PermissionDecisionKind::AllowOnce),
        ] {
            let mut result = Message::tool_result("reused-call", "recorded response");
            result.id = format!("result-{generation}");
            result.metadata = Some(json!({
                "permission_request": {"request_generation": generation},
                "permission_decision_receipt": {
                    "session_id": session.id,
                    "decided_at": chrono::Utc::now(),
                    "decision": {
                        "request_id": "reused-call",
                        "request_generation": receipt_generation,
                        "decision": decision,
                    }
                }
            }));
            session.add_message(result);
        }

        let mut query = ApprovalReceiptQuery {
            session_id: session.id.clone(),
            request_id: "reused-call".into(),
            request_generation: String::new(),
        };
        for (generation, decision) in [
            ("first", PermissionDecisionKind::DenyOnce),
            ("second", PermissionDecisionKind::AllowOnce),
        ] {
            query.request_generation = generation.into();
            let (occurrence, receipt) = saved_decision(&session, &query).unwrap();
            assert_eq!(
                occurrence.tool_result_message_id,
                format!("result-{generation}")
            );
            assert_eq!(receipt.decision, decision);
        }
        for generation in ["reparked", "stale", "absent"] {
            query.request_generation = generation.into();
            assert!(saved_decision(&session, &query).is_none());
        }
    }
}
