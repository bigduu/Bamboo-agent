use actix_web::{web, HttpResponse, Result};
use chrono::Utc;
use std::collections::HashSet;

use crate::app_state::{AgentStatus, AppState};
use crate::schedule_app::{store::resolve_initial_schedule_timing, ScheduleWindow};

use super::super::types::{
    ListScheduleRunsResponse, ListScheduleSessionsResponse, ListSchedulesResponse,
    PreviewScheduleRequest, SchedulePreviewView, ScheduleRunRecordView, ScheduleView,
};
use super::super::validation::validate_trigger_api_fields;
use super::response::internal_server_error;

/// `GET /api/v1/schedules`
pub async fn list_schedules(state: web::Data<AppState>) -> Result<HttpResponse> {
    let items = state
        .schedule_store
        .list_schedules()
        .await
        .into_iter()
        .map(ScheduleView::from)
        .collect();
    Ok(HttpResponse::Ok().json(ListSchedulesResponse { schedules: items }))
}

/// `POST /api/v1/schedules/preview`
pub async fn preview_schedule(req: web::Json<PreviewScheduleRequest>) -> Result<HttpResponse> {
    let req = req.into_inner();
    if let Err(response) = validate_trigger_api_fields(
        Some(&req.trigger),
        req.timezone.as_deref(),
        req.start_at,
        req.end_at,
        None,
        None,
    ) {
        return Ok(*response);
    }
    let timing = resolve_initial_schedule_timing(
        req.trigger,
        req.timezone,
        &ScheduleWindow {
            start_at: req.start_at,
            end_at: req.end_at,
        },
        Utc::now(),
    )
    .map_err(|error| internal_server_error("preview schedule", error))?;

    Ok(HttpResponse::Ok().json(SchedulePreviewView {
        next_fire_at: timing.next_fire_at,
        timezone: timing.effective_timezone().to_owned(),
    }))
}

/// `GET /api/v1/schedules/{schedule_id}/sessions`
pub async fn list_sessions_for_schedule(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let schedule_id = path.into_inner();
    let running = running_session_ids(&state).await;

    let sessions = state
        .session_store
        .list_index_entries()
        .await
        .into_iter()
        .filter(|entry| entry.created_by_schedule_id.as_deref() == Some(schedule_id.as_str()))
        .map(|entry| {
            let is_running = running.contains(&entry.id);
            crate::handlers::agent::sessions::SessionSummary::from_entry(entry, is_running)
        })
        .collect();

    Ok(HttpResponse::Ok().json(ListScheduleSessionsResponse {
        schedule_id,
        sessions,
    }))
}

/// `GET /api/v1/schedules/{schedule_id}/runs`
pub async fn list_runs_for_schedule(
    state: web::Data<AppState>,
    path: web::Path<String>,
) -> Result<HttpResponse> {
    let schedule_id = path.into_inner();
    let runs = state
        .schedule_store
        .list_run_records_for_schedule(&schedule_id)
        .await
        .into_iter()
        .map(ScheduleRunRecordView::from)
        .collect();

    Ok(HttpResponse::Ok().json(ListScheduleRunsResponse { schedule_id, runs }))
}

async fn running_session_ids(state: &web::Data<AppState>) -> HashSet<String> {
    let runners = state.agent_runners.read().await;
    runners
        .iter()
        .filter_map(|(session_id, runner)| {
            if matches!(runner.status, AgentStatus::Running) {
                Some(session_id.clone())
            } else {
                None
            }
        })
        .collect()
}
