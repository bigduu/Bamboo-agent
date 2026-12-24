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
    let Resolved {
        session,
        store,
        section,
        registered,
    } = match resolve(&state, &id).await {
        Ok(view) => view,
        Err(error) => return error.response(),
    };
    if !registered {
        return CorrectionError::Stale.response();
    }
    let mut response = HttpResponse::Ok();
    response.insert_header(("Cache-Control", "no-store"));
    let Some(report) = analyze(&session, candidate, replay) else {
        return if proposal.is_some() {
            CorrectionError::Stale.response()
        } else {
            response.json(json!({"candidate":null}))
        };
    };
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
        json!(["correction-shadow-v1", report.revision, preview]).to_string(),
    ));
    let Some(proposal) = proposal else {
        return response.json(json!({"revision":revision, "candidate":preview}));
    };
    if proposal.revision != revision {
        return CorrectionError::Stale.response();
    }
    match store
        .propose_saved_format_correction(&session, scope, &report.revision)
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

#[cfg(test)]
pub(super) mod tests;
