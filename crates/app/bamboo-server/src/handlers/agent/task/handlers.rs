use actix_web::{web, HttpResponse, Result};

use super::types::to_task_list_response;
use crate::app_state::AppState;

/// Selected session only. Use the same runtime projection as the wait watchdog.
pub async fn orchestration(
    state: web::Data<AppState>,
    session_id: web::Path<String>,
) -> Result<HttpResponse> {
    use bamboo_domain::Storage;
    let id = session_id.into_inner();
    let Some(session) = state
        .session_store
        .load_runtime_control_plane(&id)
        .await
        .map_err(actix_web::error::ErrorInternalServerError)?
        .filter(|s| s.id == id)
    else {
        return Ok(HttpResponse::NotFound().finish());
    };
    let mut view = bamboo_engine::session_app::delivery::snapshot(&session).await;
    if let Some(routes) = state.tickets.wait_routes(&session, &view).await {
        view["wait_routes"] = routes;
    }
    if let Some(actions) = state.tickets.scoped_progress(&session, &view).await {
        view["scoped_actions_v2"] = actions;
    }
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(view))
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
