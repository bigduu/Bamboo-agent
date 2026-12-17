//! Workspace restore is a separate, owner-only two-step protocol. Sending
//! confirmation to an older Host must never invoke its one-step restore.
use super::workspace::{Plan, Result};
use crate::{
    app_state::AppState,
    handlers::agent::sessions::{owner_authorized, process_busy},
};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_agent_core::{agent::Role, Session};
use bamboo_storage::v2::{RestorePublication, SessionStoreV2};
use bamboo_tools::tools::file_change::receipt::digest;
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

const BUSY: &str = "Wait for the current run or pending permission decision to finish.";
const CHANGED: &str = "The conversation or workspace has changed. Preview this checkpoint again.";
const UNKNOWN: &str = "Restore could not be verified. Reload the conversation and inspect the workspace before retrying.";
static RESTORING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreviewRequest {
    target_message_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfirmRequest {
    target_message_id: String,
    preview_token: String,
}

fn error(status: StatusCode, message: &str) -> HttpResponse {
    HttpResponse::build(status).insert_header(("Cache-Control","no-store"))
        .json(json!({"error":{"type":"api_error","code":"checkpoint_restore_blocked","message":message}}))
}

pub async fn preview_checkpoint(
    state: web::Data<AppState>,
    id: web::Path<String>,
    request: HttpRequest,
    body: web::Json<PreviewRequest>,
) -> HttpResponse {
    process(
        state,
        id.into_inner(),
        request,
        body.into_inner().target_message_id,
        None,
    )
    .await
}

pub async fn confirm_checkpoint(
    state: web::Data<AppState>,
    id: web::Path<String>,
    request: HttpRequest,
    body: web::Json<ConfirmRequest>,
) -> HttpResponse {
    let body = body.into_inner();
    process(
        state,
        id.into_inner(),
        request,
        body.target_message_id,
        Some(body.preview_token),
    )
    .await
}

async fn process(
    state: web::Data<AppState>,
    id: String,
    request: HttpRequest,
    target: String,
    token: Option<String>,
) -> HttpResponse {
    if !owner_authorized(&state, &request).await {
        return error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication is required.",
        );
    }
    // Keep the lock and compensation logic alive if the HTTP client disconnects.
    match tokio::spawn(async move { run(state, id, target, token).await }).await {
        Ok(Ok(data)) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(data),
        Ok(Err(message)) => error(StatusCode::CONFLICT, message),
        Err(_) => error(StatusCode::INTERNAL_SERVER_ERROR, UNKNOWN),
    }
}

fn boundary(session: &Session, target: &str) -> Result<usize> {
    if bamboo_domain::conversation_compaction_pending_rejection(session).is_some()
        || matches!(
            session.last_run_status().as_deref(),
            Some("running" | "pending" | "suspended")
        )
        || session
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)
    {
        return Err(BUSY);
    }
    let mut matches = session
        .messages
        .iter()
        .enumerate()
        .filter(|(_, m)| m.id == target);
    let Some((index, message)) = matches.next() else {
        return Err("The selected message has no stored checkpoint.");
    };
    if target.trim().is_empty()
        || matches.next().is_some()
        || !matches!(message.role, Role::User | Role::Assistant)
        || message
            .tool_calls
            .as_ref()
            .is_some_and(|calls| !calls.is_empty())
    {
        return Err("Select a saved user message or a completed assistant reply.");
    }
    let keep = index + 1;
    if keep == session.messages.len() {
        return Err("There are no later messages to restore.");
    }
    Ok(keep)
}

fn token_for(session: &Session, keep: usize, plan: &Plan) -> Result<String> {
    let snapshot = serde_json::to_vec(&(
        "workspace-restore-v1",
        &session.id,
        session.created_at,
        session.updated_at,
        session.workspace_path_meta(),
        keep,
        &session.messages,
        plan.file_state()?,
    ))
    .map_err(|_| CHANGED)?;
    Ok(digest(&snapshot))
}

async fn run(
    state: web::Data<AppState>,
    id: String,
    target: String,
    token: Option<String>,
) -> Result<Value> {
    let initial_lock = state.persistence.acquire_lock(&id).await;
    if process_busy(&state, &id).await {
        return Err(BUSY);
    }
    let session = state
        .storage
        .load_session(&id)
        .await
        .map_err(|_| CHANGED)?
        .ok_or("Session not found.")?;
    if !bamboo_domain::SessionCallerReference::from(&session).is_ordinary_root() {
        return Err("Workspace restore requires an ordinary Root conversation.");
    }
    let keep = boundary(&session, &target)?;
    SessionStoreV2::check_message_prefix(&session, keep)
        .map_err(|_| "This restore would discard a protected session input.")?;
    let workspace = session
        .workspace_path_meta()
        .ok_or("The session has no recorded workspace.")?;
    let requested = std::path::PathBuf::from(workspace);
    if !requested.is_absolute()
        || state
            .workspace_resolver
            .preview_workspace_path(requested.clone())
            .canonicalize()
            .map_err(|_| CHANGED)?
            != requested.canonicalize().map_err(|_| CHANGED)?
    {
        return Err(CHANGED);
    }
    let _workspace = if token.is_some() {
        Some(RESTORING.lock().await)
    } else {
        None
    };
    let (session, plan, snapshot) =
        tokio::task::spawn_blocking(move || -> Result<(Session, Plan, String)> {
            let plan = Plan::prepare(&session, keep)?;
            let snapshot = token_for(&session, keep, &plan)?;
            Ok((session, plan, snapshot))
        })
        .await
        .map_err(|_| CHANGED)??;
    if token.as_ref().is_some_and(|t| *t != snapshot) {
        return Err(CHANGED);
    }
    let removed = session.messages.len() - keep;
    if token.is_none() {
        let later: Vec<_> = session.messages[keep..]
            .iter()
            .filter(|m| matches!(m.role, Role::User | Role::Assistant))
            .map(|m| {
                json!({
                    "message_id": m.id, "role": m.role,
                    "excerpt": m.content.chars().take(120).collect::<String>()
                })
            })
            .collect();
        return Ok(
            json!({"session_id":id,"target_message_id":target,"preview_token":snapshot,
            "messages_removed":removed,"later_messages":later,"files":plan.preview()}),
        );
    }
    if process_busy(&state, &id).await {
        return Err(BUSY);
    }
    let _startup = crate::handlers::agent::events::begin_execute_startup(&state, &id);
    drop(initial_lock);
    let mut reservation = bamboo_engine::execution::reserve_session_preparation(
        &state.agent,
        &state.agent_runners,
        &id,
    )
    .await
    .map_err(|_| BUSY)?;
    // Like direct compaction, restore edits idle history. Its fenced writer
    // must not publish a chat outcome on success or on dropped preparation.
    reservation
        .bind_root_actor_compaction(&state.agent, &session)
        .await
        .map_err(|_| BUSY)?;
    let owner = reservation.root_actor_writer().ok_or(BUSY)?;
    let commit_lock = state.persistence.acquire_lock(&id).await;
    let prepared = state
        .session_store
        .prepare_message_restore(&owner, &session, keep)
        .await
        .map_err(|_| CHANGED)?;
    let plan = tokio::task::spawn_blocking(move || plan.apply().map(|()| plan))
        .await
        .map_err(|_| UNKNOWN)??;
    let cache = state.sessions.clone();
    let publish = Arc::new(move |saved: &Session| {
        cache.insert(
            saved.id.clone(),
            Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
        );
    });
    match prepared.commit(publish).await {
        Ok(RestorePublication::Committed) => {}
        Ok(RestorePublication::Uncommitted { runtime_restored }) => {
            state.sessions.remove(&id);
            tokio::task::spawn_blocking(move || plan.compensate())
                .await
                .map_err(|_| UNKNOWN)??;
            if !runtime_restored {
                return Err(UNKNOWN);
            }
            return Err("The conversation could not be saved. Workspace changes were rolled back.");
        }
        Err(cause) => {
            tracing::warn!(%cause,"Checkpoint conversation publication was not confirmed");
            state.sessions.remove(&id);
            return Err(UNKNOWN);
        }
    }
    drop(commit_lock);
    reservation
        .finish(bamboo_domain::ActorActivationFinish::Succeeded)
        .await;
    Ok(
        json!({"success":true,"restore_files":true,"preview_token":snapshot,"session_id":id,"target_message_id":target,"messages_removed":removed,"message_count":keep}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::{FunctionCall, ToolCall};
    use bamboo_agent_core::Message;
    use bamboo_tools::tools::file_change::receipt::Receipt;

    #[actix_web::test]
    async fn failed_conversation_commit_undoes_workspace_restore() {
        if !crate::skill_runtime::tests::checkpoint_tests::in_checkpoint_process(
            "handlers::agent::messages::restore::checkpoint::tests::failed_conversation_commit_undoes_workspace_restore",
        )
        .await
        {
            return;
        }
        let home = tempfile::tempdir().unwrap();
        let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
        let id = "workspace-checkpoint-failure";
        let mut session = Session::new(id, "model");
        let user = Message::user("selected");
        let target = user.id.clone();
        let root = home.path().canonicalize().unwrap();
        let file = root.join("created");
        std::fs::write(&file, b"after").unwrap();
        session.set_workspace_path_meta(root.to_str().unwrap());
        session.add_message(user);
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "w".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "Write".into(),
                    arguments: json!({"file_path":file}).to_string(),
                },
            }]),
        ));
        let receipt = Receipt {
            caller: bamboo_domain::SessionCallerReference::from(&session),
            operation: "Write".into(),
            call: "w".into(),
            workspace: root,
            file: file.clone(),
            backup: None,
            before: None,
            after: Some(digest(b"after")),
        };
        let key = receipt.store().await.unwrap();
        session.add_message(Message::tool_result_with_status(
            "w",
            json!({"checkpoint":{"receipt_v1":key}}).to_string(),
            true,
        ));
        // A valid receipt cannot be reused in a different lifetime or
        // detached from the ordered, successful call and its operation.
        assert!(Plan::prepare(&session, 1).is_ok());
        let mut pending = session.clone();
        pending.metadata.insert(
            "permission.replay_save_recovery_required".into(),
            "true".into(),
        );
        assert_eq!(boundary(&pending, &target), Err(BUSY));
        let mut wrong = session.clone();
        wrong.created_at += chrono::Duration::seconds(1);
        assert!(Plan::prepare(&wrong, 1).is_err());
        let mut wrong = session.clone();
        wrong.messages[2].tool_success = None;
        assert!(Plan::prepare(&wrong, 1).is_err());
        let mut wrong = session.clone();
        wrong.messages.swap(1, 2);
        assert!(Plan::prepare(&wrong, 1).is_err());
        let mut wrong = session.clone();
        wrong.messages[1].tool_calls.as_mut().unwrap()[0]
            .function
            .name = "Edit".into();
        assert!(Plan::prepare(&wrong, 1).is_err());
        let mut wrong = session.clone();
        wrong.messages.extend(session.messages[1..].iter().cloned());
        assert!(Plan::prepare(&wrong, 3).is_err());
        assert!(Plan::prepare(&session, 2).is_err());
        session.messages[0].compressed = true;
        session.conversation_summary = Some(bamboo_agent_core::ConversationSummary::new(
            "summary", 1, 10,
        ));
        state.storage.save_session(&session).await.unwrap();
        let before = state.storage.load_session(id).await.unwrap().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let mut runner = crate::app_state::AgentRunner::new();
        runner.status = crate::app_state::AgentStatus::Running;
        state.agent_runners.write().await.insert(id.into(), runner);
        assert_eq!(
            run(state.clone(), id.into(), target.clone(), None).await,
            Err(BUSY)
        );
        state.agent_runners.write().await.remove(id);
        let preview = run(state.clone(), id.into(), target.clone(), None)
            .await
            .unwrap();
        let token = preview["preview_token"].as_str().unwrap().to_owned();
        state
            .session_store
            .interrupt_full_save_at_main_for_test(id, false);
        let error = run(
            state.clone(),
            id.into(),
            target.clone(),
            Some(token.clone()),
        )
        .await
        .unwrap_err();
        assert!(error.contains("rolled back"), "{error}");
        assert_eq!(std::fs::read(&file).unwrap(), b"after");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
                0o755
            );
        }
        // On failure the preparation is dropped. Wait for its exact Root
        // writer to finish before checking the durable rollback.
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            while state
                .session_activation_router
                .has_activation_owner_or_reservation(id)
                .await
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("checkpoint preparation must release its Root writer");
        let after = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(
            serde_json::to_value(&after).unwrap(),
            serde_json::to_value(&before).unwrap()
        );
        assert_eq!(
            state
                .storage
                .load_session(id)
                .await
                .unwrap()
                .unwrap()
                .messages
                .len(),
            3
        );

        // A real metadata writer can commit after rollback. A retry with
        // the stale preview must leave its full session intact.
        bamboo_engine::session_app::metadata::SessionMetadataService::set_title(
            state.get_ref(),
            id,
            "Renamed after preview",
            Some(after.metadata_version),
        )
        .await
        .unwrap()
        .expect("title change applied");
        let current = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(current.title, "Renamed after preview");
        assert_eq!(
            run(state.clone(), id.into(), target, Some(token)).await,
            Err(CHANGED)
        );
        let retained = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(
            serde_json::to_value(retained).unwrap(),
            serde_json::to_value(current).unwrap()
        );
        assert_eq!(std::fs::read(&file).unwrap(), b"after");
    }
}
