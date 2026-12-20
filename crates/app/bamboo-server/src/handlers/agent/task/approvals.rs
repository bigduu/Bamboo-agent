//! Task cards originate before a model turn. A normal tool response would
//! resume an existing run even on denial. Share the native response guard,
//! policy CAS and receipt ledger, but never mint a reusable tool grant.
use super::intent::{Checked, Intent};
use crate::{
    app_state::AppState,
    error::json_error,
    handlers::agent::{
        chat,
        sessions::{owner_authorized, process_busy},
    },
};
use actix_web::{body::to_bytes, http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_domain::{RuntimeSessionPersistence, Session, SessionCallerReference};
use bamboo_engine::session_app::respond::acquire_pending_response_guard;
use bamboo_tools::permission::{
    PermissionDecision, PermissionDecisionKind as Kind, PermissionDecisionReceipt,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use tokio::sync::Mutex;
use uuid::Uuid;

const ONCE: [Kind; 2] = [Kind::AllowOnce, Kind::DenyOnce];

struct Pending {
    request_id: String,
    generation: String,
    revision: u64,
    expires: DateTime<Utc>,
    snapshot: bamboo_domain::TaskRequestGuard,
    intent: Intent,
}

/// Keep only the newest preview per session. Loss of this process revokes
/// outstanding previews. No approval secret is placed in model context.
#[derive(Default)]
pub(crate) struct Approvals(Mutex<HashMap<String, Pending>>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decision {
    request_id: String,
    request_generation: String,
    expected_policy_revision: u64,
    decision: Kind,
}

fn stale() -> HttpResponse {
    json_error(
        StatusCode::CONFLICT,
        "Task approval expired or session changed. Review the current plan again.",
    )
}

fn ok(value: Value) -> HttpResponse {
    HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(value)
}

async fn inspect(state: &AppState, id: &str, intent: &Intent) -> Option<(Session, Checked)> {
    let session = state.storage.load_session(id).await.ok()??;
    if session.id != id
        || !SessionCallerReference::from(&session).is_ordinary_root()
        || session.root_session_id != id
        || process_busy(state, id).await
        || !state
            .session_messenger
            .activation()
            .is_idle_for_followup(id)
            .await
    {
        return None;
    }
    let checked = intent.check(&session)?;
    Some((session, checked))
}

pub(crate) async fn preview(
    state: web::Data<AppState>,
    id: web::Path<String>,
    http: HttpRequest,
    body: web::Json<Intent>,
) -> HttpResponse {
    if !owner_authorized(&state, &http).await {
        return json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    let id = id.into_inner();
    let _guard = acquire_pending_response_guard(&id).await;
    let intent = body.into_inner();
    let Some((session, checked)) = inspect(&state, &id, &intent).await else {
        return stale();
    };
    let mut pending = state.task_approvals.0.lock().await;
    let now = Utc::now();
    pending.retain(|_, p| p.expires > now);
    if pending.len() >= 256 && !pending.contains_key(&id) {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "Too many pending task approvals",
        );
    }
    let request = Pending {
        request_id: Uuid::new_v4().to_string(),
        generation: Uuid::new_v4().to_string(),
        revision: state.permission_section.snapshot().revision,
        expires: now + chrono::Duration::minutes(5),
        snapshot: checked.snapshot,
        intent,
    };
    let response = ok(json!({
        "session_id":id, "session_birth":session.created_at, "request_id":request.request_id,
        "request_generation":request.generation, "policy_revision":request.revision,
        "operation":checked.operation, "expected_version":checked.version,
        "task_id":checked.task_id, "operation_summary":checked.summary,
        "expires_at":request.expires, "allowed_decisions":ONCE,
    }));
    pending.insert(id, request);
    response
}

impl Approvals {
    async fn take(&self, id: &str, decision: &Decision) -> Option<Pending> {
        let mut pending = self.0.lock().await;
        let request = pending.get(id)?;
        if request.request_id != decision.request_id
            || request.generation != decision.request_generation
            || request.revision != decision.expected_policy_revision
            || !ONCE.contains(&decision.decision)
        {
            return None;
        }
        pending.remove(id).filter(|p| p.expires > Utc::now())
    }
}

pub(crate) async fn decide(
    state: web::Data<AppState>,
    id: web::Path<String>,
    http: HttpRequest,
    body: web::Json<Decision>,
) -> HttpResponse {
    if !owner_authorized(&state, &http).await {
        return json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    let id = id.into_inner();
    let guard = acquire_pending_response_guard(&id).await;
    let decision = body.into_inner();
    let Some(request) = state.task_approvals.take(&id, &decision).await else {
        return stale();
    };
    let Some((session, checked)) = inspect(&state, &id, &request.intent).await else {
        return stale();
    };
    let receipt = PermissionDecisionReceipt {
        session_id: id.clone(),
        decision: PermissionDecision {
            request_id: decision.request_id.clone(),
            request_generation: decision.request_generation,
            decision: decision.decision,
            expected_policy_revision: Some(request.revision),
            matcher_id: None,
            confirm_global: false,
        },
        decided_at: Utc::now(),
    };
    {
        let _policy = state.permission_io_lock.lock().await;
        let Some(config) = state.permission_checker.permission_config() else {
            return stale();
        };
        if request.snapshot != checked.snapshot
            || request.expires <= Utc::now()
            || request.revision != state.permission_section.snapshot().revision
            || config.record_decision_receipt(receipt.clone()) != Ok(false)
        {
            return stale();
        }
    }
    drop(guard);
    let status = if decision.decision == Kind::DenyOnce {
        "denied"
    } else if let Some(plan) = checked.edit {
        let _submission = state.mutation_idempotency.lock_chat_submission(&id).await;
        if process_busy(&state, &id).await {
            return stale();
        }
        let Ok(Some(version)) = bamboo_storage::v2::with_task_edit_guard(
            checked.snapshot,
            state
                .session_repo
                .commit_task_status_updates(&session, &plan, checked.version + 1),
        )
        .await
        else {
            return stale();
        };
        let _ = state.get_session_event_sender(&id).await.send(
            bamboo_agent_core::AgentEvent::TaskListUpdated {
                task_list: plan,
                version: Some(version),
            },
        );
        "applied"
    } else {
        let response = chat::start_task_retry(
            state,
            http,
            &session,
            &checked.task_id,
            &decision.request_id,
        )
        .await;
        if !response.status().is_success() {
            return response;
        }
        let data = to_bytes(response.into_body()).await.unwrap_or_default();
        let chat: Value = serde_json::from_slice(&data).unwrap_or_default();
        if chat["session_id"] != id
            || chat["message_id"] != decision.request_id
            || !matches!(
                chat["status"].as_str(),
                Some("started" | "accepted" | "queued" | "already_running" | "completed")
            )
        {
            return json_error(
                StatusCode::BAD_GATEWAY,
                "Task retry activation unconfirmed. Reload the session before retrying.",
            );
        }
        "started"
    };
    ok(
        json!({"request_id":decision.request_id, "session_id":id, "operation":checked.operation,
        "decision":decision.decision, "status":status, "receipt":receipt}),
    )
}

#[cfg(test)]
mod tests;
