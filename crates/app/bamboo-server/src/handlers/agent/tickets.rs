//! Authenticated single-owner HTTP projections over the same Ticket service.
pub mod codex_handoff;
pub mod patrol;
pub mod ready_policy;
pub mod sprints;
pub mod token_budget;
use actix_web::{http::StatusCode, web, HttpMessage, HttpRequest, HttpResponse, ResponseError};
use bamboo_engine::ticket_worker_plan::tickets::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    app_state::{ticket_application::TicketApplication, AppState},
    handlers::settings::{bootstrap_access_snapshot, BootstrapRequestState},
};

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct TicketHttpError(#[from] Error);

impl ResponseError for TicketHttpError {
    fn status_code(&self) -> StatusCode {
        StatusCode::from_u16(self.0.status_code()).unwrap_or(StatusCode::SERVICE_UNAVAILABLE)
    }
    fn error_response(&self) -> HttpResponse {
        crate::error::json_error(self.status_code(), self.0.to_string())
    }
}

pub(crate) async fn user(state: &AppState, req: &HttpRequest) -> Result<Principal> {
    let config = state.config.read().await;
    // A run-scoped Worker credential cannot be promoted to a User by reaching
    // this endpoint. Remote open-instance traffic also needs verified access.
    if req
        .extensions()
        .get::<crate::codex_run_tokens::CodexRunAuthContext>()
        .is_some()
        || bootstrap_access_snapshot(&config, req).request_state
            == BootstrapRequestState::Unauthenticated
    {
        return Err(Error::ScopeDenied("verified owner access required".into()));
    }
    Ok(Principal::User {
        user_id: "host-owner".into(),
    })
}

/// Existing canonical Supervisor read access stays owner-only after mutation rollback.
pub(crate) async fn require_supervisor_owner(
    state: &AppState,
    req: &HttpRequest,
    session_id: &str,
) -> Result<()> {
    let authority = state
        .storage
        .load_root_authority(session_id)
        .await
        .map_err(|e| Error::AuthorityUnavailable(e.to_string()))?;
    if authority.is_some_and(|session| {
        matches!(
            session.authority_identity,
            bamboo_domain::SessionAuthorityIdentity::Supervisor { .. }
        )
    }) {
        user(state, req).await?;
    }
    Ok(())
}

pub async fn scope(
    state: web::Data<AppState>,
    req: HttpRequest,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    user(&state, &req).await?;
    Ok(HttpResponse::Ok().json(state.tickets.status().await))
}

pub async fn initialize(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<crate::app_state::ticket_application::ScopeInitialization>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let principal = user(&state, &req).await?;
    match state.tickets.initialize_scope(principal, body.into_inner()).await {
        Ok(created) => Ok(HttpResponse::Ok().json(serde_json::json!({"created":created,"scope":state.tickets.status().await}))),
        Err(error) => Ok(HttpResponse::build(StatusCode::from_u16(error.status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE))
            .json(serde_json::json!({"error":crate::error::error_value(error.error),"code":error.code,"scope":state.tickets.status().await}))),
    }
}

pub async fn overview(
    state: web::Data<AppState>,
    req: HttpRequest,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    Ok(HttpResponse::Ok().json(service.work_overview(&authority)?))
}

pub async fn world(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<bamboo_orchestration::world::WorldRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    Ok(HttpResponse::Ok().json(bamboo_orchestration::world::read(
        &service, &authority, &body,
    )?))
}

pub async fn inspect_ingress(
    state: web::Data<AppState>,
    req: HttpRequest,
    message_id: web::Path<String>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    let resolution = service.message_resolution(&authority, &message_id)?;
    let ingress = resolution
        .ingress
        .ok_or_else(|| Error::ScopeDenied("canonical Host Human ingress missing".into()))?;
    Ok(HttpResponse::Ok().json(serde_json::json!({
        "message_id": resolution.message_id,
        "text": ingress.text,
        "proposal_saved": resolution.proposal.is_some(),
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DismissIngressRequest {
    binding: ScopeBinding,
}

pub async fn dismiss_ingress(
    state: web::Data<AppState>,
    req: HttpRequest,
    message_id: web::Path<String>,
    body: web::Json<DismissIngressRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    state
        .tickets
        .dismiss_ingress(user(&state, &req).await?, &body.binding, &message_id)
        .await?;
    Ok(HttpResponse::Ok().json(serde_json::json!({"message_id":message_id.into_inner()})))
}

pub async fn project_board(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<ProjectBoardRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    state
        .project_store
        .get(&body.project_id)
        .map_err(|e| Error::InvalidTransition(e.to_string()))?;
    #[derive(Serialize)]
    struct BoardResponse {
        #[serde(flatten)]
        page: ReadEnvelope<ProjectBoard>,
        project_board_planning_v1: bool,
        scoped_actions_v2: std::collections::BTreeMap<
            String,
            Vec<bamboo_orchestration::scoped_actions::ScopedAction>,
        >,
        ticket_owner_actions_v1: bool,
        owner_actions:
            std::collections::BTreeMap<String, Vec<bamboo_orchestration::ticket_actions::Action>>,
        project_run_v1: bool,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        codex_handoff_available: bool,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        bind_execution_session_available: bool,
    }
    let features = state.config.read().await.features.clone();
    let (page, snapshot) = service.project_board_snapshot(&authority, &body)?;
    let mut scoped_actions_v2 = std::collections::BTreeMap::new();
    let owner_actions = page
        .data
        .rows
        .iter()
        .map(|row| {
            let policy = bamboo_orchestration::ticket_actions::Context {
                board: &snapshot,
                ticket: &row.ticket,
                manager: false,
                mutation: features.ticket_mutation,
                dispatch: features.ticket_dispatch,
            };
            scoped_actions_v2.insert(row.ticket.id.clone(), policy.scoped_actions(true, false));
            (row.ticket.id.clone(), policy.owner_actions())
        })
        .collect();
    Ok(HttpResponse::Ok().json(BoardResponse {
        page,
        owner_actions,
        scoped_actions_v2,
        project_board_planning_v1: true,
        ticket_owner_actions_v1: features.ticket_mutation,
        project_run_v1: features.ticket_mutation && features.ticket_dispatch,
        codex_handoff_available: codex_handoff::require_local(&req).is_ok(),
        bind_execution_session_available: features.ticket_mutation && features.ticket_dispatch,
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchRequest {
    #[serde(default)]
    pub filter: SearchFilter,
    pub limit: usize,
    pub cursor: Option<ReadCursor>,
    pub fixed_commit: Option<String>,
}

pub async fn search(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<SearchRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    Ok(HttpResponse::Ok().json(service.work_search(
        &authority,
        &body.filter,
        body.limit,
        body.cursor.as_ref(),
        body.fixed_commit.as_deref(),
    )?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectRequest {
    pub ids: Vec<String>,
    pub depth: usize,
    pub budget_bytes: usize,
    pub fixed_commit: Option<String>,
    #[serde(default)]
    pub sections: Option<std::collections::BTreeSet<InspectSection>>,
    pub submission_id: Option<String>,
    pub source_path: Option<String>,
}
impl InspectRequest {
    fn options(&self) -> InspectOptions {
        InspectOptions {
            sections: self.sections.clone().unwrap_or_else(all_inspect_sections),
            depth: self.depth,
            budget_bytes: self.budget_bytes,
            fixed_commit: self.fixed_commit.clone(),
        }
    }

    pub(crate) async fn read(
        &self,
        app: &TicketApplication,
        service: &TicketService,
        authority: &Authority,
    ) -> Result<Value> {
        if let Some(submission_id) = &self.submission_id {
            let [work_id] = self.ids.as_slice() else {
                return Err(Error::InvalidTransition(
                    "handoff requires one Work ID".into(),
                ));
            };
            if self.depth != 0 || self.sections.as_ref().is_some_and(|s| !s.is_empty()) {
                return Err(Error::InvalidTransition(
                    "handoff requires depth 0 and no history sections".into(),
                ));
            }
            return app
                .inspect_handoff(
                    service,
                    authority,
                    bamboo_orchestration::handoff::Request {
                        work_id,
                        submission_id,
                        fixed_commit: self.fixed_commit.as_deref(),
                        source_path: self.source_path.as_deref(),
                        budget_bytes: self.budget_bytes,
                    },
                )
                .await;
        }
        if self.source_path.is_some() {
            return Err(Error::InvalidTransition(
                "source_path requires submission_id".into(),
            ));
        }
        Ok(serde_json::to_value(service.work_inspect_sections(
            authority,
            &self.ids,
            &self.options(),
        )?)?)
    }
}

pub async fn inspect(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<InspectRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    // Explicit owner control reads only. The model shares InspectRequest::read,
    // but must never receive the authenticated owner's decision surface.
    if body.submission_id.is_none()
        && body.source_path.is_none()
        && body.sections.as_ref().is_some_and(|sections| {
            sections.contains(&InspectSection::Controls)
                && sections.contains(&InspectSection::Submissions)
        })
    {
        let (page, snapshot) =
            service.owner_inspect_snapshot(&authority, &body.ids, &body.options())?;
        let mutation = state.config.read().await.features.ticket_mutation;
        let actions: std::collections::BTreeMap<_, _> = page
            .data
            .iter()
            .filter_map(|view| {
                let controls = view.controls.as_ref()?;
                let policy = bamboo_orchestration::ticket_actions::Context {
                    board: &snapshot,
                    ticket: &view.ticket,
                    manager: false,
                    mutation,
                    dispatch: false,
                };
                Some((&view.ticket.id, policy.owner_submission_actions(controls)))
            })
            .collect();
        // Preserve the original section budget for clients that already use
        // these sections. Never truncate either the proof or an action set.
        let mut response = serde_json::to_value(&page).map_err(Error::Json)?;
        if !actions.is_empty()
            && canonical_bytes(&(&page.data, &actions))?.len() <= body.budget_bytes
        {
            response["scoped_actions_v2"] = serde_json::to_value(actions).map_err(Error::Json)?;
        }
        return Ok(HttpResponse::Ok().json(response));
    }
    Ok(HttpResponse::Ok().json(body.read(&state.tickets, &service, &authority).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangesRequest {
    pub since_seq: u64,
    pub limit: usize,
    pub cursor: Option<ReadCursor>,
}

pub async fn changes(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<ChangesRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    Ok(HttpResponse::Ok().json(service.work_changes(
        &authority,
        body.since_seq,
        body.limit,
        body.cursor.as_ref(),
    )?))
}

/// Deliberately excludes Host-only adapter source and Authority fields.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateRequest {
    pub operation_id: String,
    pub binding: ScopeBinding,
    pub expected_seq: u64,
    pub expected_epoch: u64,
    pub operations: Vec<Operation>,
}

impl UpdateRequest {
    pub fn command(self) -> Command {
        Command {
            operation_id: self.operation_id,
            binding: self.binding,
            expected_seq: self.expected_seq,
            expected_epoch: self.expected_epoch,
            operations: self.operations,
            source: None,
        }
    }
}

/// Observe a lost owner response using the same input as update. Do not call
/// TicketApplication::update, which also registers runtime cancellations.
pub async fn control_receipt(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<UpdateRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(service.owner_control_receipt(&authority, &body.into_inner().command())?))
}

pub async fn update(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<UpdateRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    Ok(HttpResponse::Ok().json(
        state
            .tickets
            .update(user(&state, &req).await?, &body.into_inner().command())
            .await?,
    ))
}

pub async fn dispatch(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<UpdateRequest>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    Ok(HttpResponse::Ok().json(
        state
            .tickets
            .dispatch(user(&state, &req).await?, &body.into_inner().command())
            .await?,
    ))
}

pub async fn bind_work_session(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<crate::app_state::ticket_application::BindWorkSession>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let owner = user(&state, &req).await?;
    Ok(HttpResponse::Ok().json(
        state
            .tickets
            .bind_work_session(owner, body.into_inner())
            .await?,
    ))
}

pub async fn dispatch_query(
    state: web::Data<AppState>,
    req: HttpRequest,
    key: web::Path<String>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    user(&state, &req).await?;
    Ok(HttpResponse::Ok().json(state.tickets.query_dispatch(&key).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestResponse {
    pub operation_id: String,
    pub binding: ScopeBinding,
    pub expected_seq: u64,
    pub expected_epoch: u64,
    pub target: RequestReference,
    pub decision: RequestDecision,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RequestDecision {
    Question { answer: String },
    Approval { fingerprint: String, approve: bool },
}

/// Negotiated buttons carry the entire immutable request binding. The same
/// User service checks current Work versions, status and fingerprint under
/// CAS; exact successful retries retain their original receipt.
pub async fn respond(
    state: web::Data<AppState>,
    req: HttpRequest,
    body: web::Json<RequestResponse>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let principal = user(&state, &req).await?;
    let (service, _) = state.tickets.authority(principal.clone()).await?;
    let snapshot = service.published()?.1;
    let q = snapshot
        .requests
        .get(&body.target.request_id)
        .ok_or_else(|| Error::ScopeDenied("request not in this scope".into()))?;
    let t = &body.target;
    if q.work_id != t.work_id
        || q.assignment_id != t.assignment_id
        || q.generation != t.generation
        || q.contract_revision != t.contract_revision
        || q.prompt_revision != t.prompt_revision
    {
        return Err(Error::RevisionConflict.into());
    }
    let operation = match (&body.decision, &q.kind) {
        (RequestDecision::Question { answer }, RequestKind::Question) => Operation::Answer {
            request_id: q.id.clone(),
            prompt_revision: t.prompt_revision,
            answer: answer.clone(),
        },
        (
            RequestDecision::Approval {
                fingerprint,
                approve,
            },
            RequestKind::Approval {
                fingerprint: expected,
                ..
            },
        ) if fingerprint == expected => Operation::DecideApproval {
            request_id: q.id.clone(),
            prompt_revision: t.prompt_revision,
            fingerprint: fingerprint.clone(),
            approve: *approve,
        },
        _ => {
            return Err(Error::ScopeDenied(
                "decision kind or exact action fingerprint changed".into(),
            )
            .into())
        }
    };
    let command = Command {
        operation_id: body.operation_id.clone(),
        binding: body.binding.clone(),
        expected_seq: body.expected_seq,
        expected_epoch: body.expected_epoch,
        operations: vec![operation],
        source: None,
    };
    Ok(HttpResponse::Ok().json(state.tickets.update(principal, &command).await?))
}

pub async fn artifact(
    state: web::Data<AppState>,
    req: HttpRequest,
    hash: web::Path<String>,
) -> std::result::Result<HttpResponse, TicketHttpError> {
    let (service, authority) = state.tickets.authority(user(&state, &req).await?).await?;
    let artifact = Artifact {
        uri: format!("{}{}", store::MANAGED_ARTIFACT_PREFIX, hash),
        sha256: hash.into_inner(),
    };
    Ok(HttpResponse::Ok()
        .content_type("application/octet-stream")
        .body(service.read_artifact(&authority, &artifact, store::MAX_ARTIFACT_BYTES)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[actix_web::test]
    async fn rollback_keeps_supervisor_chat_and_execute_owner_only() {
        use actix_web::{test, App};
        use std::sync::Arc;
        let root = tempfile::tempdir().unwrap();
        let mut state = AppState::new(root.path().to_path_buf()).await.unwrap();
        *state.config.write().await = serde_json::from_value(serde_json::json!({
            "provider":"openai", "features":{"ticket_mutation":true},
            "providers":{"openai":{"api_key":"fixture","model":"fixture-model"}}
        }))
        .unwrap();
        state.tickets = Arc::new(
            crate::app_state::ticket_application::TicketApplication::open(
                root.path(),
                state.storage.clone(),
                state.config.clone(),
            )
            .await,
        );
        let supervisor = bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID;
        let service = state.tickets.service().unwrap();
        let before = serde_json::to_value(service.published().unwrap()).unwrap();
        let session_before =
            serde_json::to_value(state.storage.load_session(supervisor).await.unwrap()).unwrap();
        state.config.write().await.features.ticket_mutation = false;
        let state = web::Data::new(state);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .route(
                    "/__test/chat/admit",
                    web::post().to(crate::handlers::agent::chat::handler),
                )
                .configure(crate::routes::configure_routes),
        )
        .await;
        for execute in [false, true] {
            let body = if execute {
                serde_json::json!({"action":"resume","session_id":supervisor})
            } else {
                serde_json::json!({
                    "session_id":supervisor, "message":"read private Ticket evidence", "model":"fixture-model"
                })
            };
            let response = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/api/v1/chat")
                    .peer_addr("203.0.113.17:5700".parse().unwrap())
                    .insert_header(("Idempotency-Key", "rollback-unauthenticated"))
                    .set_json(body)
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            let body: serde_json::Value = test::read_body_json(response).await;
            assert!(body["error"].is_object(), "{body}");
        }
        assert_eq!(
            serde_json::to_value(service.published().unwrap()).unwrap(),
            before
        );
        assert_eq!(
            serde_json::to_value(state.storage.load_session(supervisor).await.unwrap()).unwrap(),
            session_before
        );
        assert!(state
            .session_inbox
            .claim(supervisor, 10)
            .await
            .unwrap()
            .is_empty());
        // Rollback does not disable owner access or change ordinary open-instance chat.
        for (session_id, peer) in [
            (supervisor, "127.0.0.1:5700"),
            ("ordinary-rollback", "203.0.113.17:5700"),
        ] {
            let response = test::call_service(&app, test::TestRequest::post().uri("/__test/chat/admit")
                .peer_addr(peer.parse().unwrap()).insert_header(("Idempotency-Key", format!("owner-{session_id}"))).set_json(serde_json::json!({
                    "session_id":session_id, "message":"ordinary owner input", "model":"fixture-model"
                })).to_request()).await;
            assert_eq!(response.status(), StatusCode::CREATED);
        }
        let owner_session =
            serde_json::to_value(state.storage.load_session(supervisor).await.unwrap()).unwrap();
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/__test/chat/admit")
                .peer_addr("203.0.113.17:5700".parse().unwrap())
                .insert_header(("Idempotency-Key", format!("owner-{supervisor}")))
                .set_json(serde_json::json!({"session_id":supervisor,
                "message":"ordinary owner input", "model":"fixture-model"}))
                .to_request(),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "cached owner response cannot bypass auth"
        );
        assert_eq!(
            serde_json::to_value(state.storage.load_session(supervisor).await.unwrap()).unwrap(),
            owner_session
        );
        assert_eq!(
            serde_json::to_value(service.published().unwrap()).unwrap(),
            before
        );
    }

    const BINARY: &[u8] = b"%PDF-1.7\n\0\xff\x80binary output";

    async fn submitted_work(root: &tempfile::TempDir) -> (AppState, Artifact, String) {
        use std::{collections::BTreeSet, sync::Arc};

        let mut state = AppState::new(root.path().to_path_buf()).await.unwrap();
        {
            let mut config = state.config.write().await;
            *config = serde_json::from_value(serde_json::json!({
                "provider": "openai", "features": {"ticket_mutation": true},
                "providers": {"openai": {"api_key": "fixture", "model": "fixture-model"}}
            }))
            .unwrap();
        }
        state.tickets = Arc::new(
            crate::app_state::ticket_application::TicketApplication::open(
                root.path(),
                state.storage.clone(),
                state.config.clone(),
            )
            .await,
        );
        assert!(!state.config.read().await.features.ticket_dispatch);
        let (service, runtime) = state.tickets.authority(Principal::Runtime).await.unwrap();
        let user = Authority::from_verified_host(
            service.published().unwrap().1.binding,
            Principal::User {
                user_id: "host-owner".into(),
            },
        );
        let create = service
            .prepare_command(
                &user,
                "binary-create",
                vec![
                    Operation::Create {
                        temp_id: "work".into(),
                        kind: TicketKind::Work,
                        parent: None,
                        contract: Contract {
                            title: "binary result".into(),
                            objective: "preserve bytes".into(),
                            constraints: vec![],
                            acceptance: vec!["exact bytes".into()],
                            user_acceptance_required: true,
                            allowed_tools: BTreeSet::from(["Task".into()]),
                        },
                        depends_on: BTreeSet::new(),
                    },
                    Operation::Ready {
                        work_id: "work".into(),
                    },
                    Operation::Start {
                        work_id: "work".into(),
                        temp_id: "assignment".into(),
                        workspace: None,
                    },
                ],
            )
            .unwrap();
        let ids = service.execute(&user, &create).unwrap().ids;
        let snapshot = service.published().unwrap().1;
        let assignment = &snapshot.assignments[&ids["assignment"]];
        let receipt = RuntimeReceipt {
            dispatch_key: assignment.dispatch_key.clone(),
            spec_hash: snapshot.intents[&assignment.dispatch_key].spec_hash.clone(),
            run_id: "fixture-run".into(),
            session_id: "fixture-child".into(),
        };
        let admit = service
            .prepare_command(
                &runtime,
                "binary-admit",
                vec![
                    Operation::Admitted {
                        assignment_id: assignment.id.clone(),
                        receipt: receipt.clone(),
                    },
                    Operation::Running {
                        assignment_id: assignment.id.clone(),
                    },
                ],
            )
            .unwrap();
        service.execute(&runtime, &admit).unwrap();
        let artifact = service.store_artifact(&runtime, BINARY).unwrap();
        let worker = Authority::from_verified_host(
            snapshot.binding,
            Principal::Worker {
                assignment_id: assignment.id.clone(),
                generation: assignment.generation,
                run_id: receipt.run_id,
                session_id: receipt.session_id,
            },
        );
        let submit = service
            .prepare_command(
                &worker,
                "binary-submit",
                vec![Operation::Submit {
                    assignment_id: assignment.id.clone(),
                    temp_id: "submission".into(),
                    artifacts: vec![artifact.clone()],
                    evidence: vec!["verified output".into()],
                }],
            )
            .unwrap();
        service.execute(&worker, &submit).unwrap();
        (state, artifact, ids["work"].clone())
    }

    #[actix_web::test]
    async fn objective_world_http_checks_owner_and_returns_only_current_summary() {
        use actix_web::{test, App};
        use serde_json::json;
        let root = tempfile::tempdir().unwrap();
        let (state, artifact, id) = submitted_work(&root).await;
        let service = state.tickets.service().unwrap();
        let before = service.published().unwrap().0;
        assert_eq!(
            state.tickets.status().await["capabilities"]["objective_world_v1"],
            true
        );
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(state))
                .configure(crate::routes::configure_routes),
        )
        .await;
        let request = |commit: &str| {
            test::TestRequest::post()
                .uri("/api/v1/tickets/world")
                .peer_addr("127.0.0.1:12345".parse().unwrap())
                .insert_header(("Host", "localhost"))
                .set_json(json!({"view":"focus","id":id,"fixed_commit":commit}))
                .to_request()
        };
        let worker = request(&before);
        worker
            .extensions_mut()
            .insert(crate::codex_run_tokens::CodexRunAuthContext {
                session_id: "fixture-child".into(),
            });
        assert_eq!(
            test::call_service(&app, worker).await.status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            test::call_service(&app, request("expired")).await.status(),
            StatusCode::GONE
        );
        let world: Value = test::call_and_read_body_json(&app, request(&before)).await;
        assert_eq!(world["snapshot"]["commit"], before);
        let row = &world["data"]["rows"][0];
        assert_eq!(row["id"], id);
        assert_eq!(row["attempt"]["session_id"], "fixture-child");
        assert_eq!(row["attempt"]["run_id"], "fixture-run");
        assert_eq!(row["attempt"]["process_stopped"], false);
        assert_eq!(row["evidence"]["artifacts"], 1);
        assert_eq!(row["evidence"]["checks"], 1);
        assert_eq!(row["complete"], false);
        assert!(!world.to_string().contains(&artifact.sha256));
        assert!(!world.to_string().contains("verified output"));
        assert_eq!(service.published().unwrap().0, before);
    }

    #[actix_web::test]
    async fn managed_binary_artifact_http_preserves_bytes_without_guessing_media_type() {
        use actix_web::{test, App};
        let root = tempfile::tempdir().unwrap();
        let (state, artifact, _) = submitted_work(&root).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(state))
                .route("/artifact/{hash}", web::get().to(super::artifact)),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/artifact/{}", artifact.sha256))
                .peer_addr("127.0.0.1:12345".parse().unwrap())
                .insert_header(("Host", "localhost"))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("Content-Type").unwrap(),
            "application/octet-stream"
        );
        assert_eq!(test::read_body(response).await.as_ref(), BINARY);
    }

    #[actix_web::test]
    async fn supervisor_inspect_projects_exact_owner_decisions_for_standalone_submissions() {
        use actix_web::{test, App};
        use serde_json::json;

        for action in ["accept", "reject"] {
            let root = tempfile::tempdir().unwrap();
            let (state, _, id) = submitted_work(&root).await;
            let state = web::Data::new(state);
            let app = test::init_service(
                App::new()
                    .app_data(state.clone())
                    .route("/tickets/inspect", web::post().to(super::inspect))
                    .route("/tickets/update", web::post().to(super::update)),
            )
            .await;
            let (service, runtime) = state.tickets.authority(Principal::Runtime).await.unwrap();
            let (before, snapshot) = service.published().unwrap();
            assert!(snapshot.project.links.is_empty());
            let ticket = &snapshot.tickets[&id];
            let submission_id = ticket.current_submission.as_ref().unwrap();
            let submission = &snapshot.submissions[submission_id];
            let owner = |uri: &str, body: &Value| {
                test::TestRequest::post()
                    .uri(uri)
                    .peer_addr("127.0.0.1:12345".parse().unwrap())
                    .insert_header(("Host", "localhost"))
                    .set_json(body)
                    .to_request()
            };
            let inspect = |commit: &str| {
                json!({
                    "ids":[id],"depth":0,"budget_bytes":65536,"fixed_commit":commit,
                    "sections":["submissions","controls"]
                })
            };
            let remote = test::TestRequest::post()
                .uri("/tickets/inspect")
                .peer_addr("203.0.113.17:5700".parse().unwrap())
                .set_json(inspect(&before))
                .to_request();
            assert_eq!(
                test::call_service(&app, remote).await.status(),
                StatusCode::FORBIDDEN
            );
            let stop = service
                .prepare_command(
                    &runtime,
                    "stop",
                    vec![Operation::RuntimeStopped {
                        assignment_id: submission.assignment_id.clone(),
                        receipt: submission.runtime.clone(),
                        completed: true,
                    }],
                )
                .unwrap();
            service.execute(&runtime, &stop).unwrap();
            let (current, stopped) = service.published().unwrap();
            let old: Value =
                test::call_and_read_body_json(&app, owner("/tickets/inspect", &inspect(&before)))
                    .await;
            let decisions = &old["scoped_actions_v2"][&id];
            assert_eq!(decisions[0]["reason"], "await_stop");
            assert_eq!(decisions[0]["allowed"], false);
            assert_eq!(old["data"][0]["controls"]["process_stopped"], false);
            let mut legacy = inspect(&current);
            legacy["sections"] = json!(["submissions"]);
            let plain: Value =
                test::call_and_read_body_json(&app, owner("/tickets/inspect", &legacy)).await;
            assert!(plain.get("scoped_actions_v2").is_none());

            state.config.write().await.features.ticket_mutation = false;
            let blocked: Value =
                test::call_and_read_body_json(&app, owner("/tickets/inspect", &inspect(&current)))
                    .await;
            for index in [0, 1] {
                assert_eq!(
                    blocked["scoped_actions_v2"][&id][index]["reason"],
                    "mutation_disabled"
                );
            }
            state.config.write().await.features.ticket_mutation = true;
            let page: Value =
                test::call_and_read_body_json(&app, owner("/tickets/inspect", &inspect(&current)))
                    .await;
            assert_eq!(page["snapshot"]["commit"], current);
            assert_eq!(page["coverage"], "authoritative_scope");
            let view = &page["data"][0];
            assert_eq!(view["ticket"], json!(stopped.tickets[&id]));
            assert_eq!(view["ticket"]["scope_id"], stopped.binding.scope_id);
            assert_eq!(view["ticket"]["current_submission"], *submission_id);
            assert_eq!(
                view["submissions"][0],
                json!(stopped.submissions[submission_id])
            );
            assert_eq!(
                view["controls"],
                json!({
                    "accept_requires_stopped_assignment":true, "process_stopped":true,
                    "assignment_id":submission.assignment_id, "submission_id":submission_id
                })
            );
            let decisions = page["scoped_actions_v2"][&id].as_array().unwrap();
            assert_eq!(decisions.len(), 2);
            assert_eq!(decisions[0]["action"], "accept");
            assert_eq!(decisions[1]["action"], "reject");
            for item in decisions {
                assert_eq!(item["target_kind"], "ticket");
                assert!(item["reason"].is_null());
                assert_eq!(item["responsible"], "user");
                assert_eq!(item["allowed"], true);
                assert_eq!(item["target_id"], id);
                assert_eq!(
                    item["revision"],
                    page["data"][0]["ticket"]["record_revision"]
                );
            }
            let mut small = inspect(&current);
            small["budget_bytes"] = json!(canonical_bytes(&page["data"]).unwrap().len());
            let reduced: Value =
                test::call_and_read_body_json(&app, owner("/tickets/inspect", &small)).await;
            assert!(reduced.get("scoped_actions_v2").is_none());
            assert_eq!(reduced["data"], page["data"]);
            let mut operation = json!({"op": action, "work_id":id, "submission_id":submission_id});
            if action == "accept" {
                operation["evidence"] = json!(["Reviewed the submitted file"]);
            } else {
                operation["reason"] = json!("Include the missing appendix");
            }
            let command = |page: &Value| {
                json!({"operation_id":action,"binding":snapshot.binding,
                "expected_seq":page["snapshot"]["seq"],"expected_epoch":page["snapshot"]["authority_epoch"],
                "operations":[operation]})
            };
            let stale = test::call_service(&app, owner("/tickets/update", &command(&old))).await;
            assert_eq!(stale.status(), StatusCode::CONFLICT);
            let decision: Value =
                test::call_and_read_body_json(&app, owner("/tickets/update", &command(&page)))
                    .await;
            assert_eq!(decision["principal"], "user:host-owner");
            assert_eq!(decision["operation_id"], action);
            let result = service.published().unwrap().1;
            assert_eq!(decision["committed_seq"], result.seq);
            assert!(result.seq > stopped.seq);
            assert_eq!(
                result.tickets[&id].state,
                if action == "accept" {
                    WorkState::Accepted
                } else {
                    WorkState::Ready
                }
            );
        }
    }

    #[actix_web::test]
    async fn ticket_error_envelope_preserves_exact_conflict_and_authority_semantics() {
        let cases = [
            (
                Error::RevisionConflict,
                StatusCode::CONFLICT,
                "revision_conflict",
            ),
            (
                Error::IdempotencyConflict,
                StatusCode::CONFLICT,
                "idempotency_conflict",
            ),
            (
                Error::ScopeDenied("owner required".into()),
                StatusCode::FORBIDDEN,
                "scope_denied: owner required",
            ),
            (
                Error::InvalidTransition("stale request".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_transition: stale request",
            ),
            (
                Error::ResourceBlocked("live run".into()),
                StatusCode::LOCKED,
                "resource_blocked: live run",
            ),
            (
                Error::AuthorityUnavailable("verify HEAD".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                "authority_unavailable: verify HEAD",
            ),
            (Error::ResyncRequired, StatusCode::GONE, "resync_required"),
        ];
        for (error, status, message) in cases {
            let response = TicketHttpError(error).error_response();
            assert_eq!(response.status(), status);
            let bytes = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(body["error"]["type"], "api_error");
            assert_eq!(body["error"]["message"], message);
        }
    }

    #[test]
    fn ticket_http_cannot_select_authority_or_private_worker_adapter_source() {
        let mut request = serde_json::json!({"operation_id":"op","binding":{"scope_id":"scope","supervisor_session_id":"supervisor","binding_revision":1},"expected_seq":1,"expected_epoch":1,"operations":[]});
        assert!(serde_json::from_value::<UpdateRequest>(request.clone()).is_ok());
        for field in ["authority", "principal", "approved", "source"] {
            request[field] = serde_json::json!(true);
            assert!(serde_json::from_value::<UpdateRequest>(request.clone()).is_err());
            request.as_object_mut().unwrap().remove(field);
        }
    }
    #[actix_web::test]
    async fn scope_initialize_http_requires_owner_and_returns_fresh_scope_on_conflict() {
        use actix_web::{test, App};
        use std::sync::Arc;
        let root = tempfile::tempdir().unwrap();
        let mut state = AppState::new(root.path().to_path_buf()).await.unwrap();
        *state.config.write().await = serde_json::from_value(serde_json::json!({
            "provider":"openai","features":{"ticket_mutation":true},
            "providers":{"openai":{"api_key":"fixture","model":"fixture-model"}}
        }))
        .unwrap();
        state
            .config
            .write()
            .await
            .memory_mut()
            .get_or_insert_with(Default::default)
            .auto_dream_enabled = false;
        state
            .storage
            .get_or_create_default_supervisor("model")
            .await
            .unwrap();
        let mut supervisor = state
            .storage
            .load_session(bamboo_domain::DEFAULT_SUPERVISOR_SESSION_ID)
            .await
            .unwrap()
            .unwrap();
        supervisor.set_root_orchestration_only(true).unwrap();
        state.storage.save_session(&supervisor).await.unwrap();
        state.tickets = Arc::new(
            crate::app_state::ticket_application::TicketApplication::open(
                root.path(),
                state.storage.clone(),
                state.config.clone(),
            )
            .await,
        );
        let scope_root = root
            .path()
            .join("tickets")
            .join(supervisor.supervisor_incarnation_id().unwrap().to_string());
        let before =
            serde_json::to_value(state.storage.load_session(&supervisor.id).await.unwrap())
                .unwrap();
        let mut body = serde_json::json!({"supervisor_session_id":supervisor.id,"incarnation_id":supervisor.supervisor_incarnation_id().unwrap(),"binding_revision":supervisor.root_tool_authority_revision});
        let state = web::Data::new(state);
        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tickets/initialize")
                .peer_addr("203.0.113.17:5700".parse().unwrap())
                .set_json(&body)
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let denied: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(denied["error"]["type"], "api_error");
        assert!(denied["error"]["message"]
            .as_str()
            .unwrap()
            .contains("verified owner"));
        assert!(denied.get("scope").is_none());
        let request = test::TestRequest::post()
            .uri("/api/v1/tickets/initialize")
            .peer_addr("127.0.0.1:5700".parse().unwrap())
            .set_json(&body)
            .to_request();
        request
            .extensions_mut()
            .insert(crate::codex_run_tokens::CodexRunAuthContext {
                session_id: "worker".into(),
            });
        let response = test::call_service(&app, request).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let denied: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(denied["error"]["type"], "api_error");
        assert!(denied["error"]["message"]
            .as_str()
            .unwrap()
            .contains("verified owner"));
        assert!(denied.get("scope").is_none());
        let mut unknown = body.clone();
        unknown["enable_feature"] = serde_json::json!(true);
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tickets/initialize")
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .set_json(unknown)
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!scope_root.exists());
        assert_eq!(
            serde_json::to_value(state.storage.load_session(&supervisor.id).await.unwrap())
                .unwrap(),
            before
        );
        // All known failures must share the native HTTP envelope while
        // keeping the top-level refusal code and freshly read owner scope.
        state.config.write().await.features.ticket_mutation = false;
        let mut standard = supervisor.clone();
        standard.set_root_orchestration_only(false).unwrap();
        for (expected_status, code, message) in [
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "ticket_mutation_disabled",
                "Ticket mutation feature is disabled",
            ),
            (
                StatusCode::FORBIDDEN,
                "supervisor_mode_required",
                "Supervisor orchestration authority required",
            ),
            (
                StatusCode::CONFLICT,
                "scope_binding_mismatch",
                "Supervisor scope binding changed",
            ),
            (StatusCode::CONFLICT, "scope_requires_recovery", ""),
        ] {
            let mut request_body = body.clone();
            if code == "supervisor_mode_required" {
                state.config.write().await.features.ticket_mutation = true;
                state.storage.save_session(&standard).await.unwrap();
                // Standard remains eligible. Reject an absent business binding,
                // not the Supervisor's chosen thinking mode.
                request_body["binding_revision"] = serde_json::json!(0);
            } else if code == "scope_binding_mismatch" {
                request_body["incarnation_id"] = serde_json::json!(uuid::Uuid::new_v4());
            } else if code == "scope_requires_recovery" {
                supervisor = state
                    .storage
                    .load_session(&supervisor.id)
                    .await
                    .unwrap()
                    .unwrap();
                supervisor.set_root_orchestration_only(true).unwrap();
                state.storage.save_session(&supervisor).await.unwrap();
                body["binding_revision"] =
                    serde_json::json!(supervisor.supervisor_orchestration_revision().unwrap());
                request_body = body.clone();
                std::fs::create_dir_all(&scope_root).unwrap();
                std::fs::write(scope_root.join("foreign"), b"must not be adopted").unwrap();
            }
            let session_before =
                serde_json::to_value(state.storage.load_session(&supervisor.id).await.unwrap())
                    .unwrap();
            let config_before = serde_json::to_value(&*state.config.read().await).unwrap();
            let response = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/api/v1/tickets/initialize")
                    .peer_addr("127.0.0.1:5700".parse().unwrap())
                    .set_json(request_body)
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), expected_status, "{code}");
            let result: serde_json::Value = test::read_body_json(response).await;
            assert_eq!(result["error"]["type"], "api_error", "{result}");
            let actual_message = result["error"]["message"].as_str().unwrap();
            assert!(!actual_message.is_empty());
            if !message.is_empty() {
                assert_eq!(actual_message, message);
            }
            assert_eq!(result["code"], code);
            assert_eq!(result["scope"], state.tickets.status().await);
            assert_eq!(result["scope"]["readable"], false);
            assert!(!scope_root.join("HEAD").exists());
            assert!(state.tickets.service().is_err());
            assert_eq!(
                serde_json::to_value(state.storage.load_session(&supervisor.id).await.unwrap())
                    .unwrap(),
                session_before,
            );
            assert_eq!(
                serde_json::to_value(&*state.config.read().await).unwrap(),
                config_before
            );
        }
        assert_eq!(
            std::fs::read(scope_root.join("foreign")).unwrap(),
            b"must not be adopted"
        );
        std::fs::remove_file(scope_root.join("foreign")).unwrap();
        for created in [true, false] {
            let response = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/api/v1/tickets/initialize")
                    .peer_addr("127.0.0.1:5700".parse().unwrap())
                    .set_json(&body)
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let result: serde_json::Value = test::read_body_json(response).await;
            assert_eq!(result["created"], created);
            assert_eq!(result["scope"]["availability"]["kind"], "ready");
            assert_eq!(result["scope"]["readable"], true);
        }
        let mut stale = body;
        stale["binding_revision"] =
            serde_json::json!(supervisor.supervisor_orchestration_revision().unwrap() + 1);
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/tickets/initialize")
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .set_json(stale)
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let result: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(result["error"]["message"], "Existing scope binding differs");
        assert_eq!(result["error"]["type"], "api_error");
        assert_eq!(result["code"], "scope_binding_mismatch");
        assert_eq!(result["scope"], state.tickets.status().await);
        assert_eq!(result["scope"]["readable"], true);
        assert_eq!(result["scope"]["availability"]["kind"], "ready");
    }
}
