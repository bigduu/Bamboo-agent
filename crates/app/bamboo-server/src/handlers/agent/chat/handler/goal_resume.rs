use actix_web::{
    http::{header, StatusCode},
    web, HttpRequest, HttpResponse, ResponseError,
};
use bamboo_domain::{ActorDirectoryPort, Message, Role, Session};
use bamboo_engine::config::GoldConfig;
use bamboo_engine::model_config_helper::{resolve_gold_config, GOLD_CONFIG_METADATA_KEY};
use bamboo_engine::runtime::goal_state::{read_goal_state, GoalRuntimeStatus};

use super::{workflow_runner_is_active, ChatResponse, GoalCommandResponse};
use crate::app_state::AppState;
use serde_json::json;

pub(crate) async fn resume_goal(
    state: web::Data<AppState>,
    request: HttpRequest,
    path: web::Path<String>,
) -> HttpResponse {
    use crate::handlers::agent::tickets::{require_supervisor_owner, TicketHttpError};

    let session_id = path.into_inner();
    if let Err(error) = require_supervisor_owner(&state, &request, &session_id).await {
        return TicketHttpError::from(error).error_response();
    }
    let expected = match confirmed_revision(&request) {
        Ok(revision) => revision,
        Err(message) => return crate::error::json_error(StatusCode::BAD_REQUEST, message),
    };
    handle(&state, &session_id, expected).await
}

// A confirmation refers to exactly one strong tag emitted by session detail.
// Reject malformed headers explicitly so they cannot become unconditional.
fn confirmed_revision(request: &HttpRequest) -> Result<Option<u64>, &'static str> {
    const INVALID: &str = "If-Match must contain one strong session ETag from GET.";
    let mut tags = request.headers().get_all(header::IF_MATCH);
    let Some(tag) = tags.next() else {
        return Ok(None);
    };
    let tag = tag.to_str().map_err(|_| INVALID)?;
    let revision = tag
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or(INVALID)?;
    if tags.next().is_some() || tag != format!("\"{revision}\"") {
        return Err(INVALID);
    }
    Ok(Some(revision))
}

pub(super) async fn handle(
    state: &AppState,
    session_id: &str,
    expected_revision: Option<u64>,
) -> HttpResponse {
    let guard = state.persistence.acquire_lock(session_id).await;
    let session = match state.storage.load_session(session_id).await {
        Ok(Some(session)) => session,
        Ok(None) => {
            return HttpResponse::NotFound().json(
                serde_json::json!({"error": crate::error::error_value("Session not found")}),
            );
        }
        Err(error) => {
            tracing::warn!(%session_id, %error, "failed to load saved Goal");
            return unavailable();
        }
    };
    // Check the same locked snapshot the coordinator will revalidate after
    // its delivery probe. A stale confirmation cannot apply to another Goal.
    if expected_revision.is_some_and(|revision| revision != session.metadata_version) {
        return HttpResponse::PreconditionFailed()
            .insert_header((header::ETAG, format!("\"{}\"", session.metadata_version)))
            .json(json!({
                "error": crate::error::error_value("The session changed. Review the saved Goal before resuming."),
                "session_id": session_id,
                "current_version": session.metadata_version,
            }));
    }
    let config = {
        let current = state.config.read().await;
        resolve_gold_config(
            &current,
            session
                .metadata
                .get(GOLD_CONFIG_METADATA_KEY)
                .map(String::as_str),
        )
    };
    let Some(config) = config.filter(|config| config.enabled && config.auto_continue_enabled)
    else {
        return conflict("Enable the existing Goal before resuming.");
    };
    let Some(goal) = read_goal_state(&session)
        .filter(|goal| config.effective_goal() == Some(goal.objective.as_str()))
    else {
        return conflict("No matching Goal checkpoint is available.");
    };
    // Probing a checkout or Ticket can take time. The coordinator reloads
    // under reservation and checks the exact checkpoint before admitting it.
    drop(guard);
    if goal.status == GoalRuntimeStatus::Complete
        && !bamboo_engine::session_app::delivery::delivery_open(
            &session,
            Some(state.tickets.as_ref()),
        )
        .await
    {
        return response(session_id, config, "status");
    }
    if !crate::skill_runtime::registered_main(&session)
        || session
            .metadata
            .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
    {
        return conflict("This Goal must be resumed by its execution owner.");
    }
    if session.has_runtime_wait() || goal.status == GoalRuntimeStatus::NeedInput {
        return conflict("Resolve the pending input or wait before resuming the Goal.");
    }

    let runners = state.agent_runners.read().await;
    if workflow_runner_is_active(runners.get(session_id))
        || crate::handlers::agent::events::execute_startup_is_in_flight(state, session_id)
    {
        return conflict("An execution is already active in this session.");
    }
    let actor = match state.session_store.inspect_actor(session_id).await {
        Ok(actor) if actor.actor.matches_session(&session) => actor,
        _ => return unavailable(),
    };
    if actor.activation.as_ref().is_some_and(|activation| {
        activation.status.is_live() && activation.lease_expires_at > chrono::Utc::now()
    }) {
        return conflict(
            "The previous execution still owns this session. Try again when its lease expires.",
        );
    }
    if session.last_run_status().as_deref() == Some("pending") {
        return conflict("An input is already pending in this session.");
    }
    if has_unresolved_tool_call(&session) {
        return conflict("The previous tool call has no confirmed result. Check its outcome before resuming the Goal.");
    }

    let mut instruction = Message::user(
        "The user asked to resume the saved Goal. Continue from the committed conversation. Verify the current state of prior outputs and side effects before taking action. Keep the same objective and existing permissions.",
    );
    instruction.metadata = Some(json!({
        "hidden_from_ui": true,
        "runtime_kind": "goal_recovery_resume",
    }));
    drop(runners);
    match state
        .child_completion_coordinator
        .resume_requested_goal(&session, instruction)
        .await
    {
        Ok(()) => response(session_id, config, "resume"),
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
            conflict(&error.to_string())
        }
        Err(error) => {
            tracing::warn!(%session_id, %error, "failed to admit requested Goal continuation");
            unavailable()
        }
    }
}

fn has_unresolved_tool_call(session: &Session) -> bool {
    use std::collections::HashSet;

    let mut open = HashSet::new();
    for message in &session.messages {
        if message.role == Role::Assistant {
            if let Some(calls) = &message.tool_calls {
                open.extend(calls.iter().map(|call| call.id.as_str()));
            }
        } else if message.role == Role::Tool {
            if let Some(call_id) = &message.tool_call_id {
                open.remove(call_id.as_str());
            }
        }
    }
    !open.is_empty()
}

fn response(session_id: &str, config: GoldConfig, action: &str) -> HttpResponse {
    HttpResponse::Ok().json(ChatResponse {
        message_id: None,
        ingress_seq: None,
        session_id: session_id.to_owned(),
        stream_url: format!("/api/v1/events/{session_id}"),
        status: "accepted".to_owned(),
        goal_command: Some(GoalCommandResponse {
            action: action.to_owned(),
            should_execute: false,
            gold_config: Some(config),
        }),
    })
}

fn conflict(message: &str) -> HttpResponse {
    HttpResponse::Conflict().json(serde_json::json!({"error": crate::error::error_value(message)}))
}

fn unavailable() -> HttpResponse {
    HttpResponse::ServiceUnavailable().json(serde_json::json!({
        "error": crate::error::error_value("The saved Goal could not be verified."),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::{
        AgentError, FunctionCall, StreamTimeoutError, StreamTimeoutPhase, ToolCall,
    };
    use bamboo_domain::ActorActivationClaim;
    use bamboo_engine::runtime::goal_recovery::{pending_delay, reserve_retry, GoalRecoveryPolicy};
    use bamboo_engine::runtime::goal_state::{write_goal_state, GoalStopReason};
    use bamboo_llm::{Config, LLMError, LLMProvider, LLMStream, ProviderRegistry};
    use std::{collections::HashMap, sync::Arc, time::Duration};

    struct LocalProvider;

    #[async_trait::async_trait]
    impl LLMProvider for LocalProvider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            Err(LLMError::Auth("The fixture stops after startup".into()))
        }
    }

    const PROVIDER: &str = "manual-goal-test";

    async fn local_state(home: std::path::PathBuf) -> web::Data<AppState> {
        let provider: Arc<dyn LLMProvider> = Arc::new(LocalProvider);
        let provider_name = PROVIDER;
        let mut host_config = Config::from_data_dir(Some(home.clone()));
        host_config.provider = provider_name.into();
        let state = web::Data::new(
            AppState::new_with_provider_for_legacy_ingress_test(
                home,
                host_config,
                provider.clone(),
            )
            .await
            .unwrap(),
        );
        state.provider_registry.replace_with(ProviderRegistry::new(
            HashMap::from([(provider_name.into(), provider)]),
            provider_name.into(),
        ));
        state
    }

    #[actix_web::test]
    async fn requested_resume_reactivates_a_stopped_goal_and_retains_its_budget() {
        let directory = tempfile::tempdir().unwrap();
        let state = local_state(directory.path().to_path_buf()).await;
        let provider_name = PROVIDER;
        let mut session = Session::new("interrupted-goal", "model");
        session
            .metadata
            .insert("provider".into(), provider_name.into());
        let recovery = GoalRecoveryPolicy {
            max_attempts: 2,
            max_elapsed_seconds: 120,
        };
        let config = json!({"enabled": true, "auto_continue_enabled": true, "goal": "Ship the verified result", "max_auto_continuations": 3, "recovery": recovery});
        let goal = json!({
            "objective": "Ship the verified result",
            "status": "active",
            "continuation_count": 3,
            "eval_history": [{
                "checkpoint": "terminal",
                "iteration": 3,
                "decision": "continue",
                "confidence": "high",
                "reasoning": "The result still needs verification",
                "recorded_at": "2026-11-22T00:05:00Z",
            }],
            "created_at": "2026-11-22T00:00:00Z",
            "updated_at": "2026-11-22T00:05:00Z",
        });
        session
            .metadata
            .insert(GOLD_CONFIG_METADATA_KEY.into(), config.to_string());
        session
            .metadata
            .insert("goal.state".into(), goal.to_string());
        let timeout = AgentError::StreamTimeout(StreamTimeoutError::new(
            StreamTimeoutPhase::FirstSemantic,
            Duration::from_secs(30),
            None,
            None,
            Duration::ZERO,
            None,
            true,
        ));
        assert_eq!(
            reserve_retry(&mut session, &recovery, &timeout, 0),
            Some(5_000)
        );
        let mut stopped = read_goal_state(&session).unwrap();
        stopped.status = GoalRuntimeStatus::BudgetLimited;
        stopped.stop_reason = Some(GoalStopReason::ContinuationBudget);
        write_goal_state(&mut session, stopped);
        assert_eq!(pending_delay(&session, 1_000), None);
        session.set_last_run_status("running");
        session.add_message(Message::user("Ship the verified result"));
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "confirm-artifact".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Read".into(),
                    arguments: "{}".into(),
                },
            }]),
        ));
        state.storage.save_session(&session).await.unwrap();
        let rejected = handle(&state, &session.id, None).await;
        assert_eq!(rejected.status(), actix_web::http::StatusCode::CONFLICT);
        let outcome = actix_web::body::to_bytes(rejected.into_body())
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&outcome).contains("no confirmed result"));

        session.add_message(Message::tool_result(
            "confirm-artifact",
            "Existing artifact evidence",
        ));
        state.storage.save_session(&session).await.unwrap();
        let now = chrono::Utc::now() - chrono::Duration::seconds(5);
        let owner = state
            .session_store
            .claim_activation(&ActorActivationClaim {
                actor_id: session.id.clone(),
                run_id: "interrupted-owner".into(),
                lease_owner: "previous-host".into(),
                lease_expires_at: now + chrono::Duration::seconds(1),
                inbox_generation: 0,
                placement_ref: None,
                now,
            })
            .await
            .unwrap();
        state
            .session_store
            .start_activation(&owner.fence(), now)
            .await
            .unwrap();

        let app = actix_web::test::init_service(
            actix_web::App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let uri = format!("/api/v1/sessions/{}/goal/resume", session.id);
        let request = actix_web::test::TestRequest::post().uri(&uri).to_request();
        let response = actix_web::test::call_service(&app, request).await;
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body: serde_json::Value = actix_web::test::read_body_json(response).await;
        assert_eq!(body["goal_command"]["action"], "resume");
        assert_eq!(body["goal_command"]["should_execute"], false);
        let mut saved = state
            .storage
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        let resumed = read_goal_state(&saved).unwrap();
        assert_eq!(resumed.status, GoalRuntimeStatus::Active);
        assert_eq!(resumed.stop_reason, None);
        let resumed = serde_json::to_value(resumed).unwrap();
        for key in [
            "objective",
            "created_at",
            "continuation_count",
            "eval_history",
        ] {
            assert_eq!(resumed[key], goal[key], "resume preserves {key}");
        }
        assert_eq!(pending_delay(&saved, 1_000), Some(4_000));
        assert_eq!(
            reserve_retry(&mut saved, &recovery, &timeout, 5_000),
            Some(10_000)
        );
        assert_eq!(reserve_retry(&mut saved, &recovery, &timeout, 15_000), None);
        assert_eq!(saved.metadata[GOLD_CONFIG_METADATA_KEY], config.to_string());
        assert!(saved.messages.iter().any(|message| {
            message
                .metadata
                .as_ref()
                .and_then(|value| value["runtime_kind"].as_str())
                == Some("goal_recovery_resume")
        }));
        assert!(saved
            .messages
            .iter()
            .any(|message| { message.content == "Existing artifact evidence" }));
        let inbox = state.session_inbox.inspect(&session.id).await.unwrap();
        assert!(inbox.oldest_generation.is_none());
    }

    #[actix_web::test]
    async fn stale_delivery_needs_an_explicit_goal_resume_and_respects_a_chat_withdrawal() {
        use actix_web::test::{call_service, init_service, read_body_json, TestRequest};
        use bamboo_engine::runtime::goal_state::ensure_goal_state;

        let directory = tempfile::tempdir().unwrap();
        let state = local_state(directory.path().join("host")).await;
        let app = init_service(
            actix_web::App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .env_remove("GIT_DIR")
                .env_remove("GIT_WORK_TREE")
                .env_remove("GIT_COMMON_DIR")
                .env_remove("GIT_INDEX_FILE")
                .current_dir(directory.path())
                .args([
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.test",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8(out.stdout).unwrap().trim().to_owned()
        };
        git(&["init", "-q"]);
        git(&[
            "remote",
            "add",
            "origin",
            "https://github.com/example/app.git",
        ]);
        git(&["commit", "-q", "--allow-empty", "-m", "reviewed"]);
        let head = git(&["rev-parse", "HEAD"]);
        let objective = "Require checks and review before merging";
        for id in ["withdrawn-goal", "recheck-goal"] {
            let mut session = Session::new(id, "model");
            session.set_workspace_path_meta(directory.path().to_string_lossy().into_owned());
            session.set_last_run_status("completed");
            session.metadata.insert("provider".into(), PROVIDER.into());
            session.metadata.insert(
                GOLD_CONFIG_METADATA_KEY.into(),
                json!({"enabled":true,"auto_continue_enabled":true,"goal":objective}).to_string(),
            );
            let mut goal = ensure_goal_state(&session, objective);
            goal.status = GoalRuntimeStatus::Complete;
            goal.continuation_count = 2;
            write_goal_state(&mut session, goal);
            session.metadata.insert(
                bamboo_orchestration::conditions::DELIVERY.into(),
                json!({"request":{"delivery":true,"base":"dev","repository":"example/app",
                    "head":head,"deadline_ms":5000,"conditions":[
                        {"kind":"ci_passed","target":"42"},{"kind":"review_passed","target":"42"},
                        {"kind":"pr_merged","target":"42"}]},
                    "observations":["satisfied","satisfied","satisfied"],
                    "observed_at":chrono::Utc::now(),"satisfied":true,"timed_out":false})
                .to_string(),
            );
            state.storage.save_session(&session).await.unwrap();
        }
        let resume = || {
            TestRequest::post()
                .uri("/api/v1/sessions/recheck-goal/goal/resume")
                .to_request()
        };
        let status = || {
            TestRequest::get()
                .uri("/api/v1/sessions/recheck-goal/orchestration")
                .to_request()
        };
        let first: serde_json::Value = read_body_json(call_service(&app, resume()).await).await;
        assert_eq!(first["goal_command"]["action"], "status");
        let before: serde_json::Value = read_body_json(call_service(&app, status()).await).await;
        assert_eq!(before["delivery_status"], "verified");
        git(&["commit", "-q", "--allow-empty", "-m", "later work"]);
        let after: serde_json::Value = read_body_json(call_service(&app, status()).await).await;
        assert_eq!(after["delivery_status"], "completed_with_open_loops");
        let saved = state
            .storage
            .load_session("recheck-goal")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            read_goal_state(&saved).unwrap().status,
            GoalRuntimeStatus::Complete
        );
        assert!(saved.messages.is_empty());

        let old = state
            .storage
            .load_session("withdrawn-goal")
            .await
            .unwrap()
            .unwrap();
        let clear = TestRequest::post()
            .uri("/api/v1/chat")
            .set_json(json!({
                "session_id":old.id, "message":"/goal clear","model":"model","provider":PROVIDER
            }))
            .to_request();
        let cleared: serde_json::Value = read_body_json(call_service(&app, clear).await).await;
        assert_eq!(cleared["goal_command"]["action"], "clear", "{cleared}");
        let rejected = state
            .child_completion_coordinator
            .resume_requested_goal(&old, Message::user("stale resume"))
            .await
            .unwrap_err();
        assert_eq!(rejected.kind(), std::io::ErrorKind::WouldBlock);
        let withdrawn = state.storage.load_session(&old.id).await.unwrap().unwrap();
        assert!(read_goal_state(&withdrawn).is_none());
        assert!(withdrawn
            .messages
            .iter()
            .all(|m| m.content != "stale resume"));

        let accepted: serde_json::Value = read_body_json(call_service(&app, resume()).await).await;
        assert_eq!(accepted["goal_command"]["action"], "resume", "{accepted}");
        let resumed = state
            .storage
            .load_session("recheck-goal")
            .await
            .unwrap()
            .unwrap();
        let goal = read_goal_state(&resumed).unwrap();
        assert_eq!(goal.status, GoalRuntimeStatus::Active);
        assert_eq!(goal.continuation_count, 2);
        assert_eq!(
            resumed
                .messages
                .iter()
                .filter(|m| m
                    .metadata
                    .as_ref()
                    .is_some_and(|v| v["runtime_kind"] == "goal_recovery_resume"))
                .count(),
            1
        );
        assert_eq!(before["goal_delivery_v1"]["needs_reverification"], false);
        assert_eq!(after["goal_delivery_v1"]["needs_reverification"], true);
        assert_eq!(after["goal_delivery_v1"]["checkpoint_status"], "complete");
    }

    #[actix_web::test]
    async fn requested_goal_resume_rejects_a_goal_paused_after_validation() {
        let directory = tempfile::tempdir().unwrap();
        let state = AppState::new(directory.path().to_path_buf()).await.unwrap();
        let mut session = Session::new("goal-paused-before-resume", "model");
        session.metadata.insert(
            GOLD_CONFIG_METADATA_KEY.into(),
            json!({"enabled":true,"auto_continue_enabled":true,"goal":"Verify the build"})
                .to_string(),
        );
        let goal =
            bamboo_engine::runtime::goal_state::ensure_goal_state(&session, "Verify the build");
        bamboo_engine::runtime::goal_state::write_goal_state(&mut session, goal);
        state.storage.save_session(&session).await.unwrap();
        let source = state
            .storage
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        let mut paused = source.clone();
        paused.metadata.insert(
            GOLD_CONFIG_METADATA_KEY.into(),
            json!({"enabled":false,"auto_continue_enabled":false,"goal":"Verify the build"})
                .to_string(),
        );
        state.storage.save_session(&paused).await.unwrap();

        let result = state
            .child_completion_coordinator
            .resume_requested_goal(&source, Message::user("obsolete resume"))
            .await;
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        let saved = state
            .storage
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert!(saved.messages.is_empty());
        assert_eq!(
            saved.metadata[GOLD_CONFIG_METADATA_KEY],
            paused.metadata[GOLD_CONFIG_METADATA_KEY]
        );
        assert!(state
            .session_inbox
            .inspect(&session.id)
            .await
            .unwrap()
            .oldest_generation
            .is_none());
    }
}
