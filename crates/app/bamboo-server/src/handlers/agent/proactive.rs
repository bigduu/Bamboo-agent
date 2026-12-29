//! Owner-only controls. A run credential must never authorize a model call.
use crate::{
    app_state::{
        personal_followups::{Edit, Error},
        ticket_application::project_goals::{Edit as GoalEdit, ReportEdit},
        AppState,
    },
    handlers::settings::{bootstrap_access_snapshot, BootstrapRequestState},
};
use actix_web::{http::StatusCode, web, HttpMessage, HttpRequest, HttpResponse};
use bamboo_domain::ProjectId;
use serde_json::{json, Value};

async fn owner(state: &AppState, req: &HttpRequest) -> bool {
    let config = state.config.read().await;
    req.extensions()
        .get::<crate::codex_run_tokens::CodexRunAuthContext>()
        .is_none()
        && matches!(
            bootstrap_access_snapshot(&config, req).request_state,
            BootstrapRequestState::LocalBypass | BootstrapRequestState::Authenticated
        )
}

fn response(result: Result<Value, Error>) -> HttpResponse {
    let (status, body) = match result {
        Ok(value) => (StatusCode::OK, value),
        Err(error) => {
            let status = match error {
                Error::Forbidden => StatusCode::FORBIDDEN,
                Error::Conflict => StatusCode::CONFLICT,
                Error::Invalid => StatusCode::BAD_REQUEST,
                Error::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            };
            (
                status,
                json!({"error":crate::error::error_value(error.to_string())}),
            )
        }
    };
    HttpResponse::build(status)
        .insert_header(("Cache-Control", "private, no-store"))
        .json(body)
}

pub(crate) async fn snapshot(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(state.personal_followups.read(false).await)
}

pub(crate) async fn status(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(state.personal_followups.read(true).await)
}

pub(crate) async fn edit(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<Edit>,
) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(state.personal_followups.edit(body.into_inner()).await)
}

pub(crate) async fn goal(
    state: web::Data<AppState>,
    req: HttpRequest,
    project: web::Path<ProjectId>,
) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(state.tickets.project_goal(&project).await)
}

pub(crate) async fn edit_goal(
    state: web::Data<AppState>,
    req: HttpRequest,
    project: web::Path<ProjectId>,
    body: web::Json<GoalEdit>,
) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(
        state
            .tickets
            .edit_project_goal(&project, body.into_inner())
            .await,
    )
}

pub(crate) async fn reports(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(state.tickets.project_reports(false, None).await)
}

pub(crate) async fn reports_status(state: web::Data<AppState>, req: HttpRequest) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(state.tickets.project_reports(true, None).await)
}

pub(crate) async fn edit_reports(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<ReportEdit>,
) -> HttpResponse {
    if !owner(&state, &req).await {
        return response(Err(Error::Forbidden));
    }
    response(
        state
            .tickets
            .project_reports(false, Some(body.into_inner()))
            .await,
    )
}
