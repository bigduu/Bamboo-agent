//! Human decisions only. This surface accepts neither a scope nor an ID
//! supplied by a tool. Resolve both from a live, persisted Root on every use.
use crate::{app_state::AppState, error::json_error, handlers::agent::sessions::owner_authorized};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_domain::{Session, SessionCallerReference};
use bamboo_engine::project_context::{
    ProjectContextResolver, SessionProjectIdentity, WorkspaceBindingStatus,
};
use bamboo_memory::memory_store::{CorrectionAction, MemoryStore, SectionId};
use serde::Deserialize;
use serde_json::json;
use std::io;

pub(crate) mod evidence;
pub(crate) mod shadow;
pub(crate) mod skill_draft;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Decision {
    target: String,
    action: CorrectionAction,
}

#[derive(Debug)]
enum CorrectionError {
    NotFound,
    Stale,
    Unavailable,
}

impl CorrectionError {
    fn response(self) -> HttpResponse {
        match self {
            Self::NotFound => json_error(StatusCode::NOT_FOUND, "Session not found"),
            Self::Stale => json_error(
                StatusCode::CONFLICT,
                "Correction unavailable or out of date",
            ),
            Self::Unavailable => json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Correction storage unavailable",
            ),
        }
    }
}

struct Resolved {
    session: Session,
    store: MemoryStore,
    section: Option<SectionId>,
    registered: bool,
    workspace: Option<std::path::PathBuf>,
}

async fn resolve(state: &AppState, session_id: &str) -> Result<Resolved, CorrectionError> {
    let session = state
        .storage
        .load_session(session_id)
        .await
        .map_err(|_| CorrectionError::Unavailable)?
        .filter(|s| s.id == session_id)
        .ok_or(CorrectionError::NotFound)?;
    let caller = SessionCallerReference::from(&session);
    if session.root_session_id != session_id
        || !caller.is_ordinary_root()
        || !caller.matches_session(&session)
        || !session.allows_model_tool_execution("memory")
        || state
            .config
            .read()
            .await
            .memory()
            .as_ref()
            .is_some_and(|m| !m.project_dream_on_start)
    {
        return Err(CorrectionError::Stale);
    }
    let store = &state.memory_store;
    let (store, section, registered, workspace) =
        match ProjectContextResolver::session_project_identity(&session) {
            SessionProjectIdentity::Unassigned => (store.clone(), None, false, None),
            SessionProjectIdentity::Invalid { .. } => return Err(CorrectionError::Stale),
            SessionProjectIdentity::Assigned(project) => {
                let context = state
                    .project_context_resolver
                    .resolve(&session, None)
                    .await
                    .map_err(|_| CorrectionError::Stale)?
                    .filter(|ctx| ctx.project.id == project)
                    .ok_or(CorrectionError::Stale)?;
                let section = context
                    .descriptions
                    .section
                    .map(|s| SectionId::parse(s.id))
                    .transpose()
                    .map_err(|_| CorrectionError::Stale)?;
                let view = match &section {
                    Some(id) => store.for_section(&project, id),
                    None => store.for_project(&project),
                };
                (
                    view,
                    section,
                    context.binding_status == WorkspaceBindingStatus::Registered,
                    context.workspace,
                )
            }
        };
    Ok(Resolved {
        session,
        store,
        section,
        registered,
        workspace,
    })
}

pub(crate) async fn list(
    state: web::Data<AppState>,
    http: HttpRequest,
    path: web::Path<(String, String)>,
) -> HttpResponse {
    if !owner_authorized(&state, &http).await {
        return json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    let (id, reply) = path.into_inner();
    let Resolved { session, store, .. } = match resolve(&state, &id).await {
        Ok(context) => context,
        Err(error) => return error.response(),
    };
    match store.corrections_for_reply(&session, &reply).await {
        Ok(items) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(json!({"items":items})),
        Err(_) => CorrectionError::Unavailable.response(),
    }
}

pub(crate) async fn apply(
    state: web::Data<AppState>,
    path: web::Path<(String, String)>,
    http: HttpRequest,
    body: web::Json<Decision>,
) -> HttpResponse {
    if !owner_authorized(&state, &http).await {
        return json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    let (id, reply) = path.into_inner();
    let _guard = state.persistence.acquire_lock(&id).await;
    let Resolved { session, store, .. } = match resolve(&state, &id).await {
        Ok(context) => context,
        Err(error) => return error.response(),
    };
    let Decision { target, action } = body.into_inner();
    match store
        .apply_correction(&session, &reply, &target, action)
        .await
    {
        Ok(status) => HttpResponse::Ok().json(json!({"status":status})),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::Unsupported | io::ErrorKind::InvalidInput | io::ErrorKind::NotFound
            ) =>
        {
            CorrectionError::Stale.response()
        }
        Err(_) => CorrectionError::Unavailable.response(),
    }
}

#[cfg(test)]
mod tests;
