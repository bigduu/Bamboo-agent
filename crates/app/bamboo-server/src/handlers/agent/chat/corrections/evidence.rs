//! Owner review of local evidence. Only an explicit classification request
//! may send the two indexed human messages to the configured fast provider.
use super::{owner_authorized, resolve, AppState, CorrectionError, Resolved};
use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use bamboo_domain::storage::{DerivedSessionScope, RepairCase};
use bamboo_engine::session_app::correction_intent::{classify, Intent};
use bamboo_memory::memory_store::{EvidenceKind, EvidenceReview};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::ErrorKind;

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Classify {
        revision: String,
        send_user_text: bool,
    },
    Propose {
        revision: String,
        confirm: EvidenceKind,
    },
}

pub(crate) async fn preview(
    state: web::Data<AppState>,
    http: HttpRequest,
    id: web::Path<String>,
) -> HttpResponse {
    review(state, http, id.into_inner(), None).await
}

pub(crate) async fn apply(
    state: web::Data<AppState>,
    http: HttpRequest,
    id: web::Path<String>,
    action: web::Json<Action>,
) -> HttpResponse {
    review(state, http, id.into_inner(), Some(action.into_inner())).await
}

async fn review(
    state: web::Data<AppState>,
    http: HttpRequest,
    id: String,
    action: Option<Action>,
) -> HttpResponse {
    if !owner_authorized(&state, &http).await {
        return crate::error::json_error(
            StatusCode::UNAUTHORIZED,
            "Host owner authentication required",
        );
    }
    match decide(&state, &id, action).await {
        Ok(body) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(body),
        Err(error) => error.response(),
    }
}

struct Snapshot {
    view: Resolved,
    cases: Vec<RepairCase>,
}

impl Snapshot {
    async fn load(state: &AppState, id: &str) -> Result<Self, CorrectionError> {
        let view = resolve(state, id).await?;
        if !view.registered {
            return Err(CorrectionError::Stale);
        }
        let scope =
            DerivedSessionScope::for_session(&view.session).ok_or(CorrectionError::Stale)?;
        let project = view
            .session
            .project_id_meta()
            .ok_or(CorrectionError::Stale)?;
        let cases = state
            .storage
            .load_repair_cases(&scope, &project)
            .await
            .map_err(|_| CorrectionError::Unavailable)?;
        Ok(Self { view, cases })
    }

    fn evidence(&self) -> Option<EvidenceReview<'_>> {
        self.view
            .store
            .review_evidence(&self.view.session, &self.cases)
    }
}

async fn decide(
    state: &AppState,
    id: &str,
    action: Option<Action>,
) -> Result<Value, CorrectionError> {
    let guard = state.persistence.acquire_lock(id).await;
    let snapshot = Snapshot::load(state, id).await?;
    let Some(action) = action else {
        return Ok(snapshot
            .evidence()
            .map_or_else(|| json!({"candidate":null}), |e| e.preview()));
    };
    let evidence = snapshot.evidence().ok_or(CorrectionError::Stale)?;
    match action {
        Action::Classify {
            revision,
            send_user_text,
        } => {
            if !send_user_text
                || !evidence.matches(&revision)
                || !matches!(
                    evidence.kind(),
                    EvidenceKind::RawJson | EvidenceKind::GoRepair
                )
            {
                return Err(CorrectionError::Stale);
            }
            drop(guard);
            let (request, correction) = evidence.inputs();
            let intent =
                classify(&state.config, &state.provider_registry, request, correction).await;
            // Never hold the persistence lock during inference. Discard stale
            // results even if the provider returned a valid label.
            let _guard = state.persistence.acquire_lock(id).await;
            let current = Snapshot::load(state, id).await?;
            if !current.evidence().is_some_and(|e| e.matches(&revision)) {
                return Err(CorrectionError::Stale);
            }
            let kind = evidence.kind();
            let status = match (intent, kind) {
                (Intent::RawJson, EvidenceKind::RawJson)
                | (Intent::GoRepair, EvidenceKind::GoRepair) => "nominated",
                (Intent::Unavailable, _) => "unavailable",
                _ => "abstained",
            };
            Ok(
                json!({"revision":revision,"status":status,"nomination":(status=="nominated").then_some(kind)}),
            )
        }
        Action::Propose { revision, confirm } => {
            let pending =
                evidence
                    .propose(&revision, confirm)
                    .await
                    .map_err(|e| match e.kind() {
                        ErrorKind::Unsupported
                        | ErrorKind::InvalidInput
                        | ErrorKind::AlreadyExists
                        | ErrorKind::PermissionDenied
                        | ErrorKind::NotFound => CorrectionError::Stale,
                        _ => CorrectionError::Unavailable,
                    })?;
            Ok(json!({"status":"pending","id":pending.reflection.id}))
        }
    }
}

#[cfg(test)]
mod tests;
