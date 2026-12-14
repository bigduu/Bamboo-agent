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
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(view))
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
                repo.cache().insert(
                    saved.id.clone(),
                    std::sync::Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
                );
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
    let Some((task_list, version)) = state.session_repo.load_task_list(&session_id).await else {
        return Ok(HttpResponse::NotFound().json(serde_json::json!({
            "error": crate::error::error_value("Session not found")
        })));
    };

    let Some(task_list) = task_list.as_ref() else {
        return Ok(HttpResponse::Ok().json(super::types::TaskListResponse {
            session_id,
            title: None,
            items: Vec::new(),
            progress: super::types::TaskProgress {
                completed: 0,
                total: 0,
                percentage: 0,
            },
            version,
            created_at: None,
            updated_at: None,
        }));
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
        return Ok(HttpResponse::NotFound().json(serde_json::json!({
            "error": crate::error::error_value("Session not found")
        })));
    };

    Ok(HttpResponse::Ok().json(serde_json::json!({
        "has_task_list": task_list.is_some(),
        "session_id": session_id
    })))
}

#[cfg(test)]
mod http_tests {
    use actix_web::{http::StatusCode, test, web, App};
    use serde_json::Value;
    use tempfile::tempdir;

    use crate::routes::configure_routes;
    use crate::AppState;

    #[actix_web::test]
    async fn cold_task_route_reads_while_directory_guards_are_held() {
        use bamboo_domain::{Session, Storage, TaskList};
        use fs2::FileExt;
        use std::{fs::OpenOptions, time::Duration};

        let home = tempdir().unwrap();
        bamboo_config::paths::init_bamboo_dir(home.path().to_path_buf());
        let state = web::Data::new(AppState::new(home.path().to_path_buf()).await.unwrap());
        let mut session = Session::new("cold-task", "model");
        let now = chrono::Utc::now();
        session.set_task_list(TaskList {
            session_id: session.id.clone(),
            title: "Local plan".into(),
            items: Vec::new(),
            created_at: now,
            updated_at: now,
        });
        session.set_task_list_version_meta("2");
        state.session_store.save_session(&session).await.unwrap();
        assert!(!state.sessions.contains_key(&session.id));
        let app = test::init_service(App::new().app_data(state).configure(configure_routes)).await;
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
            test::call_service(
                &app,
                test::TestRequest::get()
                    .uri("/api/v1/sessions/cold-task/task")
                    .to_request(),
            ),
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
        let state = web::Data::new(
            AppState::new(temp_dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(configure_routes),
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/api/v1/sessions/does-not-exist/task")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let body: Value = test::read_body_json(resp).await;
        assert_eq!(body["error"]["type"], "api_error");
        assert_eq!(body["error"]["message"], "Session not found");
    }
}
