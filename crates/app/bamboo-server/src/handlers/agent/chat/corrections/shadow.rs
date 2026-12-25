//! The owner reviews an ephemeral replay. Only a fixed procedure can cross
//! the Jiandu boundary, never a conversation, shadow score or validation vote.
use super::{owner_authorized, resolve, AppState, CorrectionError, Resolved};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_memory::{
    memory_store::{shadow::analyze, MemoryScope},
    response_format::{candidate, replay},
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::io::ErrorKind;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Proposal {
    revision: String,
}

pub(crate) async fn preview(
    state: web::Data<AppState>,
    request: HttpRequest,
    id: web::Path<String>,
) -> HttpResponse {
    review(state, request, id.into_inner(), None).await
}

pub(crate) async fn propose(
    state: web::Data<AppState>,
    request: HttpRequest,
    id: web::Path<String>,
    body: web::Json<Proposal>,
) -> HttpResponse {
    review(state, request, id.into_inner(), Some(body.into_inner())).await
}

async fn review(
    state: web::Data<AppState>,
    request: HttpRequest,
    id: String,
    proposal: Option<Proposal>,
) -> HttpResponse {
    if !owner_authorized(&state, &request).await {
        return crate::error::json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    let _guard = match proposal {
        Some(_) => Some(state.persistence.acquire_lock(&id).await),
        None => None,
    };
    let view = match resolve(&state, &id).await {
        Ok(view) if view.registered => view,
        Ok(_) => return CorrectionError::Stale.response(),
        Err(error) => return error.response(),
    };
    let mut response = HttpResponse::Ok();
    response.insert_header(("Cache-Control", "no-store"));
    let Some(saved) = saved_preview(&view) else {
        return if proposal.is_some() {
            CorrectionError::Stale.response()
        } else {
            response.json(json!({"candidate":null}))
        };
    };
    let Some(proposal) = proposal else {
        return response.json(json!({"revision":saved.revision, "candidate":saved.preview}));
    };
    if proposal.revision != saved.revision {
        return CorrectionError::Stale.response();
    }
    match view
        .store
        .propose_saved_format_correction(&view.session, saved.scope, &saved.snapshot)
        .await
    {
        Ok(pending) => response.json(json!({"status":"pending", "id":pending.reflection.id})),
        Err(e) => match e.kind() {
            ErrorKind::Unsupported
            | ErrorKind::InvalidInput
            | ErrorKind::AlreadyExists
            | ErrorKind::PermissionDenied
            | ErrorKind::NotFound => CorrectionError::Stale.response(),
            _ => CorrectionError::Unavailable.response(),
        },
    }
}

pub(crate) mod recurrence;

struct SavedPreview {
    scope: MemoryScope,
    snapshot: String,
    revision: String,
    preview: serde_json::Value,
    correction_start: usize,
}

fn saved_preview(view: &Resolved) -> Option<SavedPreview> {
    let Resolved {
        session, section, ..
    } = view;
    let report = analyze(session, candidate, replay)?;
    let scope = if section.is_some() {
        MemoryScope::Section
    } else {
        MemoryScope::Project
    };
    let rule = report.candidate;
    let preview = json!({
        "project":session.project_id_meta(),
        "section":section,
        "scope":scope.as_str(),
        "title":rule.title,
        "instruction":rule.instruction,
        "triggers":rule.triggers,
        "before":report.before,
        "after":report.after,
    });
    // Invalidate a prior preview on transcript, destination or rule changes.
    let revision = hex::encode(Sha256::digest(
        json!([
            "correction-shadow-v2",
            report.revision,
            view.workspace.as_deref()?.to_str()?,
            preview
        ])
        .to_string(),
    ));
    Some(SavedPreview {
        scope,
        snapshot: report.revision,
        revision,
        preview,
        correction_start: report.correction_start,
    })
}

#[cfg(test)]
pub(super) mod tests;
