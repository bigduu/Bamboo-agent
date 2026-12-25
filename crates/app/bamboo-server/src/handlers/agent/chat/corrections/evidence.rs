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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    offset: Option<usize>,
    limit: Option<usize>,
}

impl Page {
    fn render(&self, snapshot: &Snapshot) -> Value {
        let reviews = snapshot
            .view
            .store
            .review_evidence_history(&snapshot.view.session, &snapshot.cases);
        let start = self.offset.unwrap_or(0).min(reviews.len());
        let end = (start + self.limit.unwrap_or(10)).min(reviews.len());
        let items: Vec<_> = reviews[start..end]
            .iter()
            .map(EvidenceReview::preview)
            .collect();
        json!({"items":items,"next_offset":(end < reviews.len()).then_some(end)})
    }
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
    let page = if action.is_none() && !http.query_string().is_empty() {
        match web::Query::<Page>::from_query(http.query_string()) {
            Ok(page) if matches!(page.limit, None | Some(1..=20)) => Some(page.into_inner()),
            _ => return crate::error::json_error(StatusCode::BAD_REQUEST, "Invalid evidence page"),
        }
    } else {
        None
    };
    match decide(&state, &id, action, page).await {
        Ok(body) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(body),
        Err(error) => error.response(),
    }
}

pub(super) struct Snapshot {
    pub(super) view: Resolved,
    pub(super) cases: Vec<RepairCase>,
}

impl Snapshot {
    pub(super) async fn load(state: &AppState, id: &str) -> Result<Self, CorrectionError> {
        let mut view = resolve(state, id).await?;
        if !view.registered {
            return Err(CorrectionError::Stale);
        }
        // Bind the resolver's actual workspace (including project defaults)
        // to the revision. Only this in-memory review copy is updated.
        let workspace = view
            .workspace
            .as_deref()
            .and_then(|path| path.to_str())
            .ok_or(CorrectionError::Stale)?;
        view.session.set_workspace_path_meta(workspace);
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

    fn select(&self, revision: &str) -> Option<EvidenceReview<'_>> {
        self.view
            .store
            .review_evidence_by_revision(&self.view.session, &self.cases, revision)
    }
}

async fn decide(
    state: &AppState,
    id: &str,
    action: Option<Action>,
    page: Option<Page>,
) -> Result<Value, CorrectionError> {
    let guard = state.persistence.acquire_lock(id).await;
    let snapshot = Snapshot::load(state, id).await?;
    let Some(action) = action else {
        if let Some(page) = page {
            return Ok(page.render(&snapshot));
        }
        return Ok(snapshot
            .view
            .store
            .review_evidence(&snapshot.view.session, &snapshot.cases)
            .map_or_else(|| json!({"candidate":null}), |e| e.preview()));
    };
    let (Action::Classify { revision, .. } | Action::Propose { revision, .. }) = &action;
    let evidence = snapshot.select(revision).ok_or(CorrectionError::Stale)?;
    match action {
        Action::Classify {
            revision,
            send_user_text,
        } => {
            if !send_user_text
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
            if current.select(&revision).is_none() {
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
