use std::collections::HashMap;

use actix_web::{web, HttpResponse, Result};

use crate::app_state::{AgentStatus, AppState};
use crate::handlers::agent::sessions::types::{RunningSessionEntry, RunningSessionsResponse};

/// `GET /api/v1/runs/active`
///
/// Returns a snapshot of all currently-running sessions so the frontend
/// can replay their state on boot or after a transport reconnect.
pub async fn running_sessions_snapshot(state: web::Data<AppState>) -> Result<HttpResponse> {
    let mut sessions: Vec<_> = {
        let runners = state.agent_runners.read().await;
        runners
            .iter()
            .filter(|(_, runner)| matches!(runner.status, AgentStatus::Running))
            .map(|(session_id, runner)| RunningSessionEntry {
                session_id: session_id.clone(),
                run_id: runner.run_id.clone(),
                started_at: runner.started_at.to_rfc3339(),
                round_count: runner.round_count,
                last_tool_name: runner.last_tool_name.clone(),
                last_tool_phase: runner.last_tool_phase.clone(),
                last_event_at: runner.last_activity_at().map(|t| t.to_rfc3339()),
                last_critical_events: runner.last_critical_events.clone(),
                running_child_session_ids: Vec::new(),
            })
            .collect()
    };

    let links = state
        .session_store
        .session_parent_links(sessions.iter().map(|session| session.session_id.as_str()))
        .await;
    let mut children_by_parent: HashMap<String, Vec<String>> = HashMap::new();
    for (child, parent) in links {
        children_by_parent.entry(parent).or_default().push(child);
    }
    for session in &mut sessions {
        if let Some(children) = children_by_parent.remove(&session.session_id) {
            session.running_child_session_ids = children;
        }
    }

    Ok(HttpResponse::Ok().json(RunningSessionsResponse { sessions }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{test, App};
    use bamboo_domain::{Session, Storage};
    use serde_json::{json, Value};
    use std::time::Duration;

    #[actix_web::test]
    async fn session_http_snapshots_publish_local_runs_and_refresh_another_stores_sessions() {
        let home = tempfile::tempdir().unwrap();
        let state = web::Data::new(
            Box::pin(AppState::new(home.path().to_owned()))
                .await
                .unwrap(),
        );
        let root = Session::new("read-snapshot-root", "model");
        state.session_store.save_session(&root).await.unwrap();
        let child = Session::new_child_of("read-snapshot-child", &root, "model", "fixture");
        state.session_store.save_session(&child).await.unwrap();
        {
            let mut runners = state.agent_runners.write().await;
            for session in [&root, &child] {
                let mut runner = crate::app_state::AgentRunner::new();
                runner.status = AgentStatus::Running;
                runners.insert(session.id.clone(), runner);
            }
        }
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .route("/runs/active", web::get().to(running_sessions_snapshot))
                .route(
                    "/sessions",
                    web::get().to(super::super::query::list_sessions),
                ),
        )
        .await;

        let active: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get().uri("/runs/active").to_request(),
        )
        .await;
        let rows = active["sessions"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        let parent = rows
            .iter()
            .find(|row| row["session_id"] == root.id)
            .unwrap();
        assert_eq!(parent["running_child_session_ids"], json!([child.id]));

        let peer = bamboo_storage::SessionStoreV2::new(home.path().to_owned())
            .await
            .unwrap();
        let third = Session::new("peer-snapshot-root", "model");
        peer.save_session(&third).await.unwrap();
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let list: Value = test::call_and_read_body_json(
                    &app,
                    test::TestRequest::get().uri("/sessions").to_request(),
                )
                .await;
                let entries = list["sessions"].as_array().unwrap();
                assert!(entries.iter().any(|row| row["id"] == root.id));
                if entries.iter().any(|row| row["id"] == third.id) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the Host's background refresh publishes the peer's committed session");
        state.shutdown().await;
    }
}
