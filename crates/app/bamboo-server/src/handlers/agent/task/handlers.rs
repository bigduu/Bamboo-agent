use crate::error::{json_error, json_internal_server_error};
use actix_web::{http::StatusCode, web, HttpResponse, Result};

use super::types::to_task_list_response;
use crate::app_state::AppState;

#[derive(serde::Deserialize)]
pub struct ProcessQuery {
    #[serde(default)]
    review_outline: bool,
}

/// Selected session only. Use the same runtime projection as the wait watchdog.
pub async fn orchestration(
    query: web::Query<ProcessQuery>,
    state: web::Data<AppState>,
    session_id: web::Path<String>,
) -> Result<HttpResponse> {
    use bamboo_domain::Storage;
    let id = session_id.into_inner();
    let Some(session) = state
        .session_store
        .load_runtime_control_plane(&id)
        .await
        .map_err(|_| json_internal_server_error("Could not read the Session"))?
        .filter(|s| s.id == id)
    else {
        return Ok(json_error(StatusCode::NOT_FOUND, "Session not found"));
    };
    let mut view = bamboo_engine::session_app::delivery::snapshot_with_host(
        &session,
        Some(state.tickets.as_ref()),
    )
    .await;
    if query.review_outline {
        if let Some(outline) = bamboo_orchestration::process::review_outline(&session) {
            view["review_outline"] = outline;
        }
    }
    state.tickets.scoped_progress(&session, &mut view).await;
    let slots = bamboo_orchestration::delivery_targets::refreshable(&session, chrono::Utc::now());
    if !slots.is_empty() {
        view["delivery_refresh_v3"]=serde_json::json!(slots.into_iter().map(|(reference,w)|serde_json::json!({
            "reference":reference,"delivery_task":w.delivery_task,"id":w.delivery_v3.as_ref().map(|s|&s.id)
        })).collect::<Vec<_>>());
    }
    Ok(crate::handlers::no_store_json(view))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refresh {
    reference: String,
}

/// Only re-observe an existing authorized target. A refresh cannot supply a
/// new repository, relax a requirement, wake a Session or accept a Ticket.
pub async fn refresh_delivery(
    state: web::Data<AppState>,
    session_id: web::Path<String>,
    request: web::Json<Refresh>,
) -> Result<HttpResponse> {
    use bamboo_domain::{Observation, Storage, WaitReceipt};
    use bamboo_engine::session_app::child_completion_coordinator::HostConditions;
    use bamboo_orchestration::delivery_targets::{record, refreshable};
    let id = session_id.into_inner();
    let conflict = || json_error(StatusCode::CONFLICT, "Delivery target changed or is busy");
    let select = |s: &bamboo_domain::Session| {
        refreshable(s, chrono::Utc::now())
            .into_iter()
            .find(|(key, _)| key == &request.reference)
            .map(|(_, w)| w)
    };
    let Some(session) = state
        .session_store
        .load_runtime_control_plane(&id)
        .await
        .map_err(|_| json_internal_server_error("Could not read the Session"))?
        .filter(|s| s.id == id)
    else {
        return Ok(conflict());
    };
    let Some(plan) = select(&session) else {
        return Ok(conflict());
    };
    let mut observations = vec![Observation::Unavailable; plan.conditions.len()];
    let mut evidence = Default::default();
    if tokio::time::timeout(std::time::Duration::from_secs(32), async {
        if matches!(plan.source(), Some(bamboo_domain::DeliverySource::Host {})) {
            observations[0] = bamboo_engine::session_app::delivery::process_observation(
                &session.id,
                &plan.conditions[0].target,
                true,
            )
            .await;
        } else {
            state
                .tickets
                .observe(&session, &plan, &mut observations, &mut evidence)
                .await;
        }
    })
    .await
    .is_err()
    {
        return Ok(json_error(
            StatusCode::GATEWAY_TIMEOUT,
            "Delivery observation timed out",
        ));
    }
    let observed_at = chrono::Utc::now();
    let satisfied = observations.iter().all(|o| *o == Observation::Satisfied);
    let receipt = WaitReceipt {
        observed_at,
        request: plan,
        observations,
        evidence,
        timed_out: false,
        satisfied,
    };
    let repo = &state.session_repo;
    let mut runner_guard = None;
    let saved = repo
        .persistence()
        .mutate_runtime_session_and_publish(
            &id,
            || None,
            |current| {
                use crate::app_state::AgentStatus;
                let runners = state.agent_runners.try_read().map_err(|_| ())?;
                if select(current).as_ref() != Some(&receipt.request)
                    || runners.get(&id).is_some_and(|r| {
                        r.root_reset_admission_reserved()
                            || matches!(r.status, AgentStatus::Pending | AgentStatus::Running)
                    })
                {
                    return Err(());
                }
                runner_guard = Some(runners);
                record(current, receipt).ok_or(())
            },
            |saved| {
                repo.cache().publish(saved.clone());
            },
        )
        .await
        .map_err(|_| json_internal_server_error("Could not save the delivery observation"))?;
    if !matches!(saved, Ok(Some(_))) {
        return Ok(conflict());
    }
    Ok(HttpResponse::Ok().json(serde_json::json!({"observed_at":observed_at})))
}

/// Get task list for a session.
pub async fn get_task_list(
    state: web::Data<AppState>,
    session_id: web::Path<String>,
) -> Result<HttpResponse> {
    let session_id = session_id.into_inner();
    // Only the Supervisor needs its own dispatch receipts. Other Sessions
    // retain the scoped Task read without loading history or directory locks.
    if session_id == bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID {
        use bamboo_orchestration::managed_session::board::task_progress::TaskProgress;
        let cached = state.sessions.get(&session_id).map(|entry| entry.read());
        let cold;
        let session = if let Some(snapshot) = cached.as_deref() {
            snapshot
        } else {
            cold = state.session_repo.load(&session_id).await;
            let Some(snapshot) = cold.as_ref() else {
                return Ok(json_error(StatusCode::NOT_FOUND, "Session not found"));
            };
            snapshot
        };
        let version = session
            .task_list_version_meta()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let progress = TaskProgress::read(session, Some(state.session_store.as_ref())).await;
        let mut list = session.own_task_list().cloned();
        let mut unavailable = Vec::new();
        if let Some(progress) = progress {
            list = list.map(|list| progress.display(list));
            unavailable = progress
                .unavailable()
                .into_iter()
                .map(str::to_owned)
                .collect();
        }
        let mut response = to_task_list_response(session_id, list, version);
        response.unavailable_task_ids = unavailable;
        return Ok(crate::handlers::no_store_json(response));
    }
    let Some((task_list, version)) = state.session_repo.load_task_list(&session_id).await else {
        return Ok(json_error(StatusCode::NOT_FOUND, "Session not found"));
    };

    Ok(HttpResponse::Ok().json(to_task_list_response(session_id, task_list, version)))
}

/// Check if a session has a task list.
pub async fn has_task_list(
    state: web::Data<AppState>,
    session_id: web::Path<String>,
) -> Result<HttpResponse> {
    let session_id = session_id.into_inner();
    let Some((task_list, _)) = state.session_repo.load_task_list(&session_id).await else {
        return Ok(json_error(StatusCode::NOT_FOUND, "Session not found"));
    };

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "has_task_list": task_list.is_some(),
        "session_id": session_id
    })))
}

#[cfg(test)]
mod http_tests {
    use crate::test_http::TestApp as _;
    use actix_web::{http::StatusCode, test};
    use serde_json::Value;
    use tempfile::tempdir;

    use crate::routes::configure_routes;
    use crate::AppState;

    #[actix_web::test]
    async fn supervisor_task_route_rereads_execution_even_when_edit_version_is_unchanged() {
        use bamboo_domain::{
            host_root_first_input_identity, host_session_create_identity, FunctionCall, Message,
            Session, SessionCallerReference, SupervisorCurrentUserTarget, TaskItem, TaskItemStatus,
            TaskList, ToolCall, DEFAULT_SUPERVISOR_SESSION_ID,
        };
        use bamboo_engine::session_app::supervisor::SupervisorSessionService;
        use serde_json::json;
        let home = tempdir().unwrap();
        bamboo_config::paths::init_bamboo_dir(home.path().to_path_buf());
        let state = AppState::test_data(home.path()).await;
        SupervisorSessionService::new(state.storage.clone())
            .get_or_create_default("model")
            .await
            .unwrap();
        let id = DEFAULT_SUPERVISOR_SESSION_ID;
        let mut s = state.storage.load_session(id).await.unwrap().unwrap();
        let caller = SessionCallerReference::from(&s);
        let op = uuid::Uuid::new_v4();
        let (_, root_id) = host_session_create_identity(&caller, op).unwrap();
        let mut root = Session::new(&root_id, "model");
        let (receipt, _) = host_root_first_input_identity(&caller, op, &root).unwrap();
        let target = SupervisorCurrentUserTarget::capture(&root).unwrap();
        let item = TaskItem::new("A".into(), "Investigate".into(), TaskItemStatus::Pending);
        s.set_task_list(TaskList::at(
            id.into(),
            "Local".into(),
            vec![item.clone()],
            s.created_at,
        ));
        s.set_task_list_version_meta("5");
        s.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "request".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "session_control".into(),
                    arguments:
                        json!({"action":"create","request":{"operation_id":op,"message":"Review"},
                    "goal":{"scope":"standalone","ready_from":{"task_version":5,"targets":["A"]}}})
                        .to_string(),
                },
            }]),
        ));
        s.add_message(Message::tool_result("request",json!({
            "action":"create","operation_id":op,"target_session_id":root_id,"current_user_target":target,
            "code":"admitted","created_durable":true,"replayed":false,"notify_on_material_event":true,
            "receipt_id":receipt,"generation":1,"admitted":true,"activation":"activation_reserved"
        }).to_string()));
        state.sessions.publish(s);
        let app = crate::test_http::app(state.clone(), configure_routes).await;
        let uri = format!("/api/v1/sessions/{id}/task");
        let missing: Value = test::read_body_json(app.get(&uri).await).await;
        assert_eq!(missing["unavailable_task_ids"], json!(["A"]));
        let mut done = item;
        done.status = TaskItemStatus::Completed;
        root.set_task_list(TaskList::at(
            root.id.clone(),
            "Independent".into(),
            vec![done],
            root.created_at,
        ));
        root.set_task_list_version_meta("17");
        state.storage.save_session(&root).await.unwrap();
        let response = app.get(&uri).await;
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        let current: Value = test::read_body_json(response).await;
        assert_eq!(current["items"][0]["status"], "completed");
        assert_eq!(current["progress"]["completed"], 1);
        assert_eq!(current["version"], 5);
        assert!(current.get("unavailable_task_ids").is_none());
        assert_eq!(
            state
                .sessions
                .get(id)
                .unwrap()
                .read()
                .own_task_list()
                .unwrap()
                .items[0]
                .status,
            TaskItemStatus::Pending
        );
    }

    #[actix_web::test]
    async fn cold_task_route_reads_while_directory_guards_are_held() {
        use bamboo_domain::{Session, Storage, TaskList};
        use fs2::FileExt;
        use std::{fs::OpenOptions, time::Duration};

        let home = tempdir().unwrap();
        bamboo_config::paths::init_bamboo_dir(home.path().to_path_buf());
        let state = AppState::test_data(home.path()).await;
        let mut session = Session::new("cold-task", "model");
        let now = chrono::Utc::now();
        session.set_task_list(TaskList::at(
            session.id.clone(),
            "Local plan".into(),
            Vec::new(),
            now,
        ));
        session.set_task_list_version_meta("2");
        state.session_store.save_session(&session).await.unwrap();
        assert!(!state.sessions.contains_key(&session.id));
        let app = crate::test_http::app(state, configure_routes).await;
        let path = home.path().to_path_buf();
        let _guards = tokio::task::spawn_blocking(move || {
            [".session-lifecycle.lock", ".runtime-task-transactions.lock"].map(|name| {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(path.join(name))
                    .unwrap();
                FileExt::lock_exclusive(&file).unwrap();
                file
            })
        })
        .await
        .unwrap();

        let response = actix_web::rt::time::timeout(
            Duration::from_secs(3),
            app.get("/api/v1/sessions/cold-task/task"),
        )
        .await
        .expect("cold Task endpoint must bypass both directory guards");
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = test::read_body_json(response).await;
        assert_eq!(body["title"], "Local plan");
        assert_eq!(body["version"], 2);
    }

    /// `GET /api/v1/sessions/{id}/task` for an unknown session must use the
    /// canonical nested error envelope (`{"error": {"message", "type"}}`),
    /// not the old flat `{"error": "<string>"}` shape. #251/#507.
    #[actix_web::test]
    async fn get_task_list_not_found_uses_canonical_error_envelope() {
        let temp_dir = tempdir().expect("tempdir");
        bamboo_config::paths::init_bamboo_dir(temp_dir.path().to_path_buf());
        let state = AppState::test_data(temp_dir.path()).await;
        let app = crate::test_http::app(state.clone(), configure_routes).await;

        let resp = app.get("/api/v1/sessions/does-not-exist/task").await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body["error"]["type"], "api_error");
        assert_eq!(body["error"]["message"], "Session not found");
    }
}
