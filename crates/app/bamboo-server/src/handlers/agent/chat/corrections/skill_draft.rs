//! Transient owner review only. Render inert fields without creating an
//! installable bundle, invoking tools or recording evidence.
use super::{owner_authorized, resolve, AppState, CorrectionError};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::ErrorKind;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Selection {
    revision: String,
}

pub(crate) async fn list(
    state: web::Data<AppState>,
    request: HttpRequest,
    id: web::Path<String>,
) -> HttpResponse {
    review(state, request, id.into_inner(), None).await
}

pub(crate) async fn generate(
    state: web::Data<AppState>,
    request: HttpRequest,
    id: web::Path<String>,
    body: web::Json<Selection>,
) -> HttpResponse {
    review(state, request, id.into_inner(), Some(body.into_inner())).await
}

async fn review(
    state: web::Data<AppState>,
    request: HttpRequest,
    id: String,
    selection: Option<Selection>,
) -> HttpResponse {
    if !owner_authorized(&state, &request).await {
        return crate::error::json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    let _guard = state.persistence.acquire_lock(&id).await;
    match render(&state, &id, selection).await {
        Ok(body) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(body),
        Err(error) => error.response(),
    }
}

async fn render(
    state: &AppState,
    id: &str,
    selection: Option<Selection>,
) -> Result<Value, CorrectionError> {
    let view = resolve(state, id).await?;
    let workspace = view
        .workspace
        .as_deref()
        .filter(|_| view.registered)
        .and_then(|path| path.to_str())
        .ok_or(CorrectionError::Stale)?;
    let previews = view
        .store
        .owner_skill_previews(
            &view.session,
            workspace,
            selection.as_ref().map(|s| s.revision.as_str()),
        )
        .await
        .map_err(|e| match e.kind() {
            ErrorKind::NotFound | ErrorKind::Unsupported | ErrorKind::PermissionDenied => {
                CorrectionError::Stale
            }
            _ => CorrectionError::Unavailable,
        })?;
    if selection.is_none() {
        let items: Vec<_> = previews
            .into_iter()
            .map(
                |(revision, preview)| json!({"revision":revision, "title":preview.procedure.title}),
            )
            .collect();
        return Ok(json!({"items":items}));
    }
    let [(_, preview)] = previews.as_slice() else {
        return Err(CorrectionError::Stale);
    };
    let procedure = &preview.procedure;
    let counts = &preview.validation;
    Ok(json!({
        "draft": {
            "project":preview.project, "section":preview.section, "title":procedure.title,
            "instruction":procedure.content, "triggers":procedure.triggers,
        },
        "readiness": {
            "positive":counts.positive, "negative":counts.negative, "regression":counts.regression,
        }
    }))
}

#[cfg(test)]
mod tests;
