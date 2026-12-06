//! Start a Goal under the same Root writer that commits its hidden prompt.

use actix_web::HttpResponse;
use bamboo_domain::{Message, Session, SessionMessageId};
use bamboo_engine::config::GoldConfig;
use bamboo_engine::execution::{
    reserve_session_execution, SessionExecutionReservation, SessionExecutionReserveOutcome,
};
use bamboo_engine::model_config_helper::{
    parse_session_gold_config, resolve_gold_config, GOLD_CONFIG_METADATA_KEY,
};
use serde_json::json;

use super::{ChatResponse, GoalCommandResponse};
use crate::app_state::mutation_idempotency::{conflict_response, PreparedMutationIdempotency};
use crate::app_state::AppState;
use crate::error::ResponseResult;

const KIND: &str = "gold_goal_resume";
const FINGERPRINT: &str = "goal_command_fingerprint";

pub(super) fn config(current: Option<GoldConfig>, objective: &str) -> GoldConfig {
    let mut config = current.unwrap_or_default();
    config.enabled = true;
    config.auto_answer_enabled = true;
    config.auto_continue_enabled = true;
    config.goal = Some(objective.to_owned());
    config
}

pub(super) fn clear_runtime_state(session: &mut Session) {
    session.metadata.retain(|key, _| !key.starts_with("gold."));
    session
        .metadata
        .remove(bamboo_engine::runtime::goal_state::GOAL_STATE_METADATA_KEY);
}

pub(super) fn message(objective: &str) -> Message {
    let mut message = Message::user(format!(
        "The user has set a session goal. Begin working toward it now.\n\n<objective>\n{objective}\n</objective>\n\nResolve uncertainty by checking the available context and using reasonable, reversible assumptions. Make progress on any independent steps first. Ask a focused question only when a specific answer from the user is essential to further safe progress. Follow required approval and permission steps."
    ));
    message.metadata = Some(json!({"hidden_from_ui": true, "runtime_kind": KIND}));
    message
}

pub(super) async fn admit(
    state: &AppState,
    observed: &Session,
    objective: &str,
    key: Option<&PreparedMutationIdempotency>,
) -> HttpResponse {
    let id = &observed.id;
    if let Some(response) = replay(observed, key) {
        return response;
    }
    if crate::handlers::agent::events::execute_startup_is_in_flight(state, id) {
        return busy(id);
    }
    let sender = state.get_session_event_sender(id).await;
    let SessionExecutionReserveOutcome::Reserved(mut owner) = reserve_session_execution(
        &state.agent,
        &state.agent_runners,
        &state.session_event_senders,
        id,
        &sender,
    )
    .await
    else {
        return busy(id);
    };

    match checkpoint(state, observed, objective, key, &mut owner).await {
        Ok(chat) => super::super::turn::Admission::ready_owned(chat, owner),
        Err(response) => {
            owner.abandon().await;
            *response
        }
    }
}

async fn checkpoint(
    state: &AppState,
    observed: &Session,
    objective: &str,
    key: Option<&PreparedMutationIdempotency>,
    owner: &mut SessionExecutionReservation,
) -> ResponseResult<ChatResponse> {
    let id = &observed.id;
    owner
        .bind_root_actor(&state.agent, observed)
        .await
        .map_err(|error| failed(id, error))?;
    let persistence = owner
        .execution_persistence()
        .filter(|writer| writer.supports_bound_startup_session())
        .ok_or_else(|| failed(id, "missing bound Root writer"))?;
    let current = persistence
        .load_runtime_session(id)
        .await
        .map_err(|error| failed(id, error))?
        .ok_or_else(|| failed(id, "missing Root Session"))?;
    if let Some(response) = replay(&current, key) {
        return Err(response.into());
    }
    if let Some(response) =
        crate::handlers::agent::sessions::SessionSummary::execution_conflict(&current)
    {
        return Err(response.into());
    }
    if current.has_runtime_wait()
        || current.pending_injected_messages().is_some()
        || current.last_run_status().as_deref() == Some("pending")
        || state
            .session_inbox
            .inspect(id)
            .await
            .map_err(|error| failed(id, error))?
            .oldest_generation
            .is_some()
    {
        return Err(busy(id).into());
    }

    let goal = {
        let settings = state.config.read().await;
        config(
            resolve_gold_config(&settings, goal_json(&current)),
            objective,
        )
    };
    let mut candidate = current.clone();
    candidate.metadata.insert(
        GOLD_CONFIG_METADATA_KEY.into(),
        serde_json::to_string(&goal).map_err(|error| failed(id, error))?,
    );
    candidate.metadata_version = candidate.metadata_version.saturating_add(1);
    clear_runtime_state(&mut candidate);
    let mut kickoff = message(objective);
    if let Some(key) = key {
        kickoff.id = kickoff_id(&current, key).to_string();
        kickoff.metadata.as_mut().expect("Goal message metadata")[FINGERPRINT] =
            json!(key.payload_fingerprint);
    }
    candidate.add_message(kickoff);
    crate::handlers::agent::events::mark_pending_turn(&mut candidate);
    persistence
        .save_bound_startup_session(&mut candidate, &current)
        .await
        .map_err(|error| failed(id, error))?;
    Ok(response(id, Some(goal), true))
}

fn kickoff_id(session: &Session, key: &PreparedMutationIdempotency) -> SessionMessageId {
    SessionMessageId::stable(
        "goal-kickoff",
        &json!([session.id, session.created_at, key.key_digest]),
    )
}

fn replay(session: &Session, key: Option<&PreparedMutationIdempotency>) -> Option<HttpResponse> {
    let key = key?;
    let id = kickoff_id(session, key);
    let kickoff = session
        .messages
        .iter()
        .find(|message| message.id == id.as_str())?;
    let fingerprint = kickoff
        .metadata
        .as_ref()
        .filter(|metadata| metadata["runtime_kind"] == KIND)
        .and_then(|metadata| metadata[FINGERPRINT].as_str());
    Some(if fingerprint == Some(key.payload_fingerprint.as_str()) {
        HttpResponse::Ok().json(response(
            &session.id,
            parse_session_gold_config(goal_json(session)),
            false,
        ))
    } else {
        conflict_response()
    })
}

fn goal_json(session: &Session) -> Option<&str> {
    session
        .metadata
        .get(GOLD_CONFIG_METADATA_KEY)
        .map(String::as_str)
}

fn response(id: &str, goal: Option<GoldConfig>, should_execute: bool) -> ChatResponse {
    ChatResponse {
        message_id: None,
        ingress_seq: None,
        session_id: id.to_owned(),
        stream_url: format!("/api/v1/events/{id}"),
        status: "accepted".into(),
        goal_command: Some(GoalCommandResponse {
            action: "set_prompt".into(),
            should_execute,
            gold_config: goal,
        }),
    }
}

fn busy(id: &str) -> HttpResponse {
    HttpResponse::Conflict().json(json!({
        "session_id": id,
        "error": {
            "type": "api_error",
            "code": "goal_start_busy",
            "message": "Finish the current run or resolve its pending input before setting a new Goal."
        }
    }))
}

fn failed(id: &str, error: impl std::fmt::Display) -> Box<HttpResponse> {
    tracing::warn!(session_id = id, %error, "Goal kickoff checkpoint unconfirmed");
    crate::error::json_error(
        actix_web::http::StatusCode::SERVICE_UNAVAILABLE,
        "The Goal kickoff could not be confirmed. Retry the same request.",
    )
    .into()
}
