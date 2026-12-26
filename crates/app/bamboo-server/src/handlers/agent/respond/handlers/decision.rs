//! Typed permission-decision endpoint.

use std::sync::Arc;

use actix_web::{body::MessageBody, web, HttpResponse};
use bamboo_config::ConfigStoreError;
use bamboo_domain::storage::SupervisorApprovalCommit;
use bamboo_domain::{SupervisorApprovalResponseOrigin, SUPERVISOR_APPROVAL_RESPONSE_KEY};
use bamboo_orchestration::managed_session::approval_handoff::{is_once, ApprovalHandoff};
use bamboo_tools::permission::{
    DurablePermissionRule, PermissionDecision, PermissionDecisionKind, PermissionDecisionReceipt,
    PermissionMatcher, PermissionRuleEffect, PermissionRuleScope, PermissionRuleSource,
};

use crate::{app_state::AppState, error::AppError};

use super::super::types::RespondRequest;

#[derive(Debug, serde::Serialize)]
struct PermissionDecisionResponse {
    success: bool,
    replayed: bool,
    receipt: PermissionDecisionReceipt,
    #[serde(skip_serializing_if = "Option::is_none")]
    resume: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auto_resume_status: Option<String>,
}

fn selected_matcher(
    request: &bamboo_tools::permission::PermissionRequest,
    decision: &PermissionDecision,
) -> Result<PermissionMatcher, AppError> {
    match decision.matcher_id.as_deref() {
        Some(id) => request
            .suggested_matchers
            .iter()
            .find(|matcher| matcher.id == id)
            .cloned()
            .ok_or_else(|| AppError::BadRequest(format!("unknown matcher id '{id}'"))),
        None => request
            .suggested_matchers
            .iter()
            .find(|matcher| matcher.id == "exact_resource")
            .cloned()
            .ok_or_else(|| AppError::BadRequest("request has no exact matcher".to_string())),
    }
}

fn map_store_error(error: ConfigStoreError) -> AppError {
    match error {
        ConfigStoreError::Conflict { expected, actual } => {
            AppError::ConfigConflict { expected, actual }
        }
        other => AppError::InternalError(anyhow::anyhow!(
            "failed to persist permission decision: {other}"
        )),
    }
}

fn durable_rule_for_decision(
    request: &bamboo_tools::permission::PermissionRequest,
    decision: &PermissionDecision,
) -> Result<Option<DurablePermissionRule>, AppError> {
    let scope = match decision.decision {
        PermissionDecisionKind::AllowWorkspace => PermissionRuleScope::Workspace,
        PermissionDecisionKind::AllowGlobal => PermissionRuleScope::Global,
        _ => return Ok(None),
    };
    if scope == PermissionRuleScope::Global && !decision.confirm_global {
        return Err(AppError::BadRequest(
            "global allow requires explicit second confirmation".to_string(),
        ));
    }
    let matcher = selected_matcher(request, decision)?;
    matcher
        .validate(request.permission_type)
        .map_err(AppError::BadRequest)?;
    let workspace_path = if scope == PermissionRuleScope::Workspace {
        Some(request.workspace_path.clone().ok_or_else(|| {
            AppError::BadRequest(
                "workspace decision requires a stable workspace identity".to_string(),
            )
        })?)
    } else {
        None
    };
    let rule = DurablePermissionRule {
        id: format!(
            "remembered:{}:{}:{}:{}",
            match scope {
                PermissionRuleScope::Workspace => "workspace",
                PermissionRuleScope::Global => "global",
            },
            request.session_id,
            request.request_id,
            request.request_generation
        ),
        permission_type: request.permission_type,
        effect: PermissionRuleEffect::Allow,
        scope,
        workspace_path,
        matcher,
        source: PermissionRuleSource::User,
        expires_at: None,
    };
    rule.validate().map_err(AppError::BadRequest)?;
    Ok(Some(rule))
}

/// Recover the semantic receipt encoded by a deterministic remembered rule.
/// This closes the crash boundary where the policy commit reached disk but the
/// process-local receipt did not. A mismatching reserved rule fails closed.
fn recovered_durable_decision(
    request: &bamboo_tools::permission::PermissionRequest,
    rules: &[DurablePermissionRule],
) -> Result<Option<PermissionDecision>, AppError> {
    let workspace_id = format!(
        "remembered:workspace:{}:{}:{}",
        request.session_id, request.request_id, request.request_generation
    );
    let global_id = format!(
        "remembered:global:{}:{}:{}",
        request.session_id, request.request_id, request.request_generation
    );
    let mut matching = rules
        .iter()
        .filter(|rule| rule.id == workspace_id || rule.id == global_id);
    let Some(rule) = matching.next() else {
        return Ok(None);
    };
    if matching.next().is_some() {
        return Err(AppError::BadRequest(
            "permission request has conflicting durable receipt rules".to_string(),
        ));
    }
    let decision_kind = match rule.scope {
        PermissionRuleScope::Workspace if rule.id == workspace_id => {
            PermissionDecisionKind::AllowWorkspace
        }
        PermissionRuleScope::Global if rule.id == global_id => PermissionDecisionKind::AllowGlobal,
        _ => {
            return Err(AppError::BadRequest(
                "permission request has a malformed durable receipt rule".to_string(),
            ));
        }
    };
    let recovered = PermissionDecision {
        request_id: request.request_id.clone(),
        request_generation: request.request_generation.clone(),
        decision: decision_kind,
        matcher_id: Some(rule.matcher.id.clone()),
        expected_policy_revision: Some(request.policy_revision),
        confirm_global: decision_kind == PermissionDecisionKind::AllowGlobal,
    };
    let expected_rule =
        durable_rule_for_decision(request, &recovered)?.expect("recovered decision is durable");
    if expected_rule != *rule {
        return Err(AppError::BadRequest(
            "permission request has a conflicting durable receipt rule".to_string(),
        ));
    }
    Ok(Some(recovered))
}

fn same_durable_decision_semantics(
    recovered: &PermissionDecision,
    submitted: &PermissionDecision,
) -> bool {
    recovered.request_id == submitted.request_id
        && recovered.request_generation == submitted.request_generation
        && recovered.decision == submitted.decision
        && canonical_matcher_identity(recovered) == canonical_matcher_identity(submitted)
        && recovered.confirm_global == submitted.confirm_global
    // `expected_policy_revision` is the pre-commit CAS token. It is not part
    // of the durable effect and cannot always be reconstructed after a stale
    // contract was safely re-evaluated before the original commit.
}

fn canonical_matcher_identity(decision: &PermissionDecision) -> Option<&str> {
    decision.matcher_id.as_deref().or_else(|| {
        matches!(
            decision.decision,
            PermissionDecisionKind::AllowSession
                | PermissionDecisionKind::DenySession
                | PermissionDecisionKind::AllowWorkspace
                | PermissionDecisionKind::AllowGlobal
        )
        .then_some("exact_resource")
    })
}

fn canonicalize_remembered_matcher(
    request: &bamboo_tools::permission::PermissionRequest,
    decision: &mut PermissionDecision,
) -> Result<(), AppError> {
    if decision.matcher_id.is_none()
        && matches!(
            decision.decision,
            PermissionDecisionKind::AllowSession
                | PermissionDecisionKind::DenySession
                | PermissionDecisionKind::AllowWorkspace
                | PermissionDecisionKind::AllowGlobal
        )
    {
        decision.matcher_id = Some(selected_matcher(request, decision)?.id);
    }
    Ok(())
}

fn reject_remembered_focused_browser_decision(
    session: &bamboo_agent_core::Session,
    request: &bamboo_tools::permission::PermissionRequest,
    decision: &PermissionDecision,
) -> Result<(), AppError> {
    if matches!(
        decision.decision,
        PermissionDecisionKind::AllowOnce | PermissionDecisionKind::DenyOnce
    ) {
        return Ok(());
    }
    let focused_from_original_args =
        super::pending::pending_tool_arguments_exact(session, &request.request_id).is_some_and(
            |args| bamboo_tools::permission::is_focused_browser_input(&request.tool_name, &args),
        );
    if request.is_focused_browser_input() || focused_from_original_args {
        return Err(AppError::Forbidden(
            "focused browser input permits only one-shot decisions".to_string(),
        ));
    }
    Ok(())
}

fn resolved_decision_conflict(
    current: &PermissionDecision,
    submitted: &PermissionDecision,
) -> HttpResponse {
    HttpResponse::Conflict().json(serde_json::json!({
        "error": crate::error::error_value(
            "Permission request was already resolved with a different decision"
        ),
        "conflict": "permission_decision_already_resolved",
        "request_id": submitted.request_id,
        "request_generation": submitted.request_generation,
        "current_decision": current,
        "submitted_decision": submitted,
    }))
}

async fn replay_committed_decision(
    state: &web::Data<AppState>,
    session: &bamboo_domain::Session,
    receipt: PermissionDecisionReceipt,
    approval: Option<Arc<SupervisorApprovalCommit>>,
) -> Result<HttpResponse, AppError> {
    let outcome = if is_once(receipt.decision.decision) {
        super::submit::recover_committed_once_response(state, session, &receipt, approval).await?
    } else {
        None
    };
    let auto_resume_status = outcome.as_ref().map(|outcome| outcome.status_str().into());
    let resume = outcome.map(|outcome| {
        serde_json::json!({
            "success": true,
            "auto_resume_status": outcome.status_str(),
            "run_id": outcome.run_id(),
        })
    });
    Ok(HttpResponse::Ok().json(PermissionDecisionResponse {
        success: true,
        replayed: true,
        receipt,
        resume,
        auto_resume_status,
    }))
}

pub async fn submit_permission_decision(
    state: web::Data<AppState>,
    session_id: web::Path<String>,
    payload: web::Json<PermissionDecision>,
) -> Result<HttpResponse, AppError> {
    let session_id = session_id.into_inner();
    let decision = payload.into_inner();
    if is_once(decision.decision) {
        // Once submitted, the same transaction owns the checkpoint, receipt
        // publication and resume handoff even if the HTTP client disconnects.
        let (status, body) = tokio::spawn(async move {
            let guard =
                bamboo_engine::session_app::respond::acquire_pending_response_guard(&session_id)
                    .await;
            let response = apply_permission_decision(
                state,
                session_id,
                decision,
                None,
                DecisionSource::Owner,
                guard,
            )
            .await?;
            let status = response.status();
            let body = response.into_body().try_into_bytes().map_err(|_| {
                AppError::InternalError(anyhow::anyhow!("Expected a JSON decision response"))
            })?;
            Ok::<_, AppError>((status, body))
        })
        .await
        .map_err(|error| AppError::InternalError(error.into()))??;
        return Ok(HttpResponse::build(status)
            .content_type("application/json")
            .body(body));
    }
    let guard =
        bamboo_engine::session_app::respond::acquire_pending_response_guard(&session_id).await;
    apply_permission_decision(
        state,
        session_id,
        decision,
        None,
        DecisionSource::Owner,
        guard,
    )
    .await
}

/// Apply a single overdue decision after proving the Supervisor's delivered handoff.
pub(crate) async fn decide_delegated_approval(
    state: web::Data<AppState>,
    inbox: &Arc<bamboo_storage::FileSessionInbox>,
    caller: &bamboo_domain::SessionCallerReference,
    target: String,
    reference: &str,
    decision: PermissionDecisionKind,
) -> Result<serde_json::Value, AppError> {
    if !is_once(decision) {
        return Err(AppError::Forbidden("Approval requires the owner".into()));
    }
    let caller = caller.clone();
    let inbox = Arc::clone(inbox);
    let reference = reference.to_owned();
    // Keep the admitted response transaction alive across caller cancellation.
    tokio::spawn(async move {
        let response =
            decide_delegated_approval_inner(state, &inbox, &caller, target, &reference, decision)
                .await?;
        let status = response.status();
        let bytes = response.into_body().try_into_bytes().map_err(|_| {
            AppError::InternalError(anyhow::anyhow!("Expected a JSON decision response"))
        })?;
        let body: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|error| AppError::InternalError(error.into()))?;
        if !status.is_success() {
            return Err(AppError::BadRequest(format!(
                "Approval was not applied: {body}"
            )));
        }
        Ok(body)
    })
    .await
    .map_err(|error| AppError::InternalError(error.into()))?
}

async fn decide_delegated_approval_inner(
    state: web::Data<AppState>,
    inbox: &bamboo_storage::FileSessionInbox,
    caller: &bamboo_domain::SessionCallerReference,
    target: String,
    reference: &str,
    decision: PermissionDecisionKind,
) -> Result<HttpResponse, AppError> {
    let supervisor = supervisor_reference(caller)?;
    let guard = bamboo_engine::session_app::respond::acquire_pending_response_guard(&target).await;
    let session = state
        .storage
        .load_execution_admission_snapshot(&target)
        .await?
        .ok_or_else(|| AppError::NotFound("Execution session".into()))?;
    if session.pending_question.is_none() {
        let origin = delegated_origin(&session)
            .filter(|origin| origin.caller == *caller && origin.reference == reference)
            .ok_or_else(|| AppError::Forbidden("Approval occurrence changed".into()))?;
        return retry_delegated_approval(&state, inbox, &supervisor, &session, origin, decision)
            .await;
    }
    let (handoff, _) = super::pending::capture_approval_handoff(&state, &supervisor, &session)
        .filter(|(handoff, _)| handoff.reference == reference)
        .ok_or_else(|| AppError::Forbidden("Approval occurrence changed".into()))?;
    let pending = handoff.pending;
    let expected_target = bamboo_domain::SessionCallerReference::from(&session);
    let permission = PermissionDecision {
        request_id: pending.occurrence.tool_call_id.clone(),
        request_generation: pending
            .occurrence
            .permission_generation
            .clone()
            .expect("typed permission occurrence"),
        decision,
        matcher_id: None,
        expected_policy_revision: None,
        confirm_global: false,
    };
    apply_permission_decision(
        state,
        target,
        permission,
        Some((&expected_target, &pending.occurrence)),
        DecisionSource::Supervisor(caller, inbox),
        guard,
    )
    .await
}

fn supervisor_reference(
    caller: &bamboo_domain::SessionCallerReference,
) -> Result<bamboo_domain::SupervisorReference, AppError> {
    use bamboo_domain::{SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID};

    if let SessionAuthorityIdentity::Supervisor { incarnation_id } = &caller.authority_identity {
        if caller.session_id == DEFAULT_SUPERVISOR_SESSION_ID {
            return Ok(bamboo_domain::SupervisorReference {
                session_id: caller.session_id.clone(),
                incarnation_id: *incarnation_id,
            });
        }
    }
    Err(AppError::Forbidden(
        "Canonical Supervisor session required".into(),
    ))
}

fn delegated_origin(session: &bamboo_domain::Session) -> Option<SupervisorApprovalResponseOrigin> {
    let occurrence: bamboo_domain::ResponseOccurrence = serde_json::from_str(
        session
            .metadata
            .get(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY)?,
    )
    .ok()?;
    let result = session
        .messages
        .iter()
        .rev()
        .find(|message| message.id == occurrence.tool_result_message_id)?;
    let origin: SupervisorApprovalResponseOrigin = serde_json::from_value(
        result
            .metadata
            .as_ref()?
            .get(SUPERVISOR_APPROVAL_RESPONSE_KEY)?
            .clone(),
    )
    .ok()?;
    if origin.occurrence != occurrence
        || !origin.target.matches(session)
        || bamboo_domain::latest_response_occurrence(session, &origin.occurrence.tool_call_id)
            .as_ref()
            != Some(&origin.occurrence)
    {
        return None;
    }
    Some(origin)
}

fn allows_committed_delegation(
    state: &AppState,
    supervisor: &bamboo_domain::SupervisorReference,
    origin: &SupervisorApprovalResponseOrigin,
    decision: PermissionDecisionKind,
) -> bool {
    state
        .permission_section
        .snapshot()
        .data
        .supervisor_approval_handoff_since
        .is_some()
        && state
            .permission_checker
            .permission_config()
            .is_some_and(|config| {
                ApprovalHandoff::allows_control_reference(
                    &config,
                    supervisor,
                    &origin.target.session_id,
                    &origin.reference,
                    decision,
                )
            })
}

async fn retry_delegated_approval(
    state: &web::Data<AppState>,
    inbox: &bamboo_storage::FileSessionInbox,
    supervisor: &bamboo_domain::SupervisorReference,
    session: &bamboo_domain::Session,
    origin: SupervisorApprovalResponseOrigin,
    decision: PermissionDecisionKind,
) -> Result<HttpResponse, AppError> {
    let permission = state.permission_io_lock.lock().await;
    let denied = || AppError::Forbidden("Approval occurrence or authority changed".into());
    let receipt = super::pending::persisted_permission_decision_receipt(
        session,
        &origin.occurrence.tool_call_id,
    )
    .filter(|receipt| {
        receipt.decision.decision == decision
            && origin.occurrence.permission_generation.as_deref()
                == Some(receipt.decision.request_generation.as_str())
    })
    .ok_or_else(denied)?;
    if !allows_committed_delegation(state, supervisor, &origin, decision)
        || !inbox
            .verify_admitted_runtime_instruction(&origin.notice)
            .await
            .map_err(|error| AppError::InternalError(error.into()))?
    {
        return Err(denied());
    }
    drop(permission);
    let approval = committed_delegation(state, supervisor.clone(), origin, receipt.clone());
    replay_committed_decision(state, session, receipt, Some(approval)).await
}

pub(super) fn committed_delegation_after_submit(
    state: &web::Data<AppState>,
    session: &bamboo_domain::Session,
    expected: &SupervisorApprovalCommit,
    receipt: PermissionDecisionReceipt,
) -> std::io::Result<Arc<SupervisorApprovalCommit>> {
    let origin = delegated_origin(session)
        .filter(|origin| {
            origin.caller == expected.caller
                && origin.target == expected.target
                && origin.reference == expected.reference
                && origin.notice == expected.notice
                && origin.occurrence.tool_call_id == receipt.decision.request_id
                && origin.occurrence.permission_generation.as_deref()
                    == Some(receipt.decision.request_generation.as_str())
        })
        .ok_or_else(|| std::io::Error::other("Committed delegation does not match its approval"))?;
    Ok(committed_delegation(
        state,
        expected.supervisor.clone(),
        origin,
        receipt,
    ))
}

fn committed_delegation(
    state: &web::Data<AppState>,
    supervisor: bamboo_domain::SupervisorReference,
    origin: SupervisorApprovalResponseOrigin,
    receipt: PermissionDecisionReceipt,
) -> Arc<SupervisorApprovalCommit> {
    let approval_state = state.clone();
    let approval_supervisor = supervisor.clone();
    Arc::new(SupervisorApprovalCommit {
        caller: origin.caller.clone(),
        supervisor,
        target: origin.target.clone(),
        reference: origin.reference.clone(),
        notice: origin.notice.clone(),
        validate: Box::new(move |source, current| {
            let received =
                source.messages.iter().rev().any(|message| {
                    bamboo_domain::is_matching_session_message(message, &origin.notice)
                });
            if !received
                || !allows_committed_delegation(
                    &approval_state,
                    &approval_supervisor,
                    &origin,
                    receipt.decision.decision,
                )
                || delegated_origin(current).as_ref() != Some(&origin)
                || super::pending::persisted_permission_decision_receipt(
                    current,
                    &receipt.decision.request_id,
                )
                .as_ref()
                    != Some(&receipt)
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "Delegated approval target or delivery changed",
                ));
            }
            Ok(())
        }),
    })
}

pub(super) enum DecisionSource<'a> {
    Owner,
    Supervisor(
        &'a bamboo_domain::SessionCallerReference,
        &'a bamboo_storage::FileSessionInbox,
    ),
    Deadline(chrono::DateTime<chrono::Utc>),
}

pub(super) async fn apply_permission_decision(
    state: web::Data<AppState>,
    session_id: String,
    mut decision: PermissionDecision,
    expected_approval: Option<(
        &bamboo_domain::SessionCallerReference,
        &bamboo_domain::ResponseOccurrence,
    )>,
    source: DecisionSource<'_>,
    response_guard: bamboo_engine::session_app::respond::PendingResponseGuard,
) -> Result<HttpResponse, AppError> {
    if decision.request_generation.trim().is_empty() {
        return Err(AppError::BadRequest(
            "permission decision generation must not be blank".to_string(),
        ));
    }
    let expected_tool_call_id = decision.request_id.clone();
    let Some(config) = state.permission_checker.permission_config() else {
        return Err(AppError::InternalError(anyhow::anyhow!(
            "permission checker does not expose typed decisions"
        )));
    };

    // Hold the same per-session response transaction guard used by every
    // response source across policy mutation and pending-question consume.
    // This prevents a remembered rule from being committed for a question
    // that another responder replaced between preflight and the final CAS.
    let mut permission_guard = Some(Arc::clone(&state.permission_io_lock).lock_owned().await);
    // The cache may predate another producer's behavior contract. Inspect
    // canonical storage under the existing response/permission guards before
    // installing any Once, Session or durable rule, or recording a receipt.
    let session = if is_once(decision.decision) {
        state
            .storage
            .load_execution_admission_snapshot(&session_id)
            .await
    } else {
        state.storage.load_session(&session_id).await
    }
    .map_err(|error| {
        AppError::InternalError(anyhow::anyhow!(
            "Failed to inspect Session compatibility: {error}"
        ))
    })?
    .ok_or_else(|| AppError::NotFound("session".to_string()))?;
    if expected_approval.is_some_and(|(target, occurrence)| {
        !target.matches_session(&session)
            || bamboo_domain::pending_permission_occurrence(&session).as_ref() != Some(occurrence)
    }) {
        return Ok(HttpResponse::Conflict().json(serde_json::json!({
            "error": crate::error::error_value("The approval request has already been handled or changed. Refresh its reference.")
        })));
    }
    if let Some(response) =
        crate::handlers::agent::sessions::SessionSummary::execution_conflict(&session)
    {
        return Ok(response);
    }
    // Only the internal deadline worker can submit an automatic DenyOnce.
    // Check time under both guards, before granting or remembering anything.
    let timeout = match source {
        DecisionSource::Deadline(now) => {
            if expected_approval.is_none()
                || decision.decision != PermissionDecisionKind::DenyOnce
                || !bamboo_orchestration::managed_session::approval_handoff::expired(&session, now)
            {
                return Err(AppError::Forbidden("Approval is not due".into()));
            }
            true
        }
        _ => false,
    };
    let overdue = !timeout
        && bamboo_orchestration::managed_session::approval_handoff::expired(
            &session,
            chrono::Utc::now(),
        );
    let approval = if let DecisionSource::Supervisor(caller, inbox) = source {
        let supervisor = supervisor_reference(caller)?;
        let (handoff, request) =
            super::pending::capture_approval_handoff(&state, &supervisor, &session)
                .ok_or_else(|| AppError::Forbidden("Approval requires the owner".into()))?;
        if !handoff.allows_supervisor_control(&config, &supervisor, &session_id, decision.decision)
        {
            return Err(AppError::Forbidden("Approval requires the owner".into()));
        }
        if state
            .session_activation_router
            .current_run_id(&session_id)
            .await
            .is_some()
        {
            return Err(AppError::Forbidden(
                "Execution session is still parking".into(),
            ));
        }
        let envelope = handoff
            .notice(&supervisor, &request, chrono::Utc::now())
            .ok_or_else(|| AppError::Forbidden("Approval handoff is not due".into()))?;
        if !inbox
            .verify_admitted_runtime_instruction(&envelope)
            .await
            .map_err(|error| AppError::InternalError(error.into()))?
        {
            return Err(AppError::Forbidden(
                "Approval handoff has not been delivered".into(),
            ));
        }
        let target = bamboo_domain::SupervisorCurrentUserTarget::capture(&session)
            .map_err(|_| AppError::Forbidden("Managed approval target changed".into()))?;
        decision.expected_policy_revision = Some(request.policy_revision);
        config.register_pending_request(request.clone());
        let approval_state = state.clone();
        let approval_config = Arc::clone(&config);
        let original_supervisor = supervisor.clone();
        let commit_notice = envelope.clone();
        let occurrence = handoff.pending.occurrence;
        let decision_kind = decision.decision;
        Some(SupervisorApprovalCommit {
            caller: caller.clone(),
            supervisor,
            target,
            reference: handoff.reference,
            notice: commit_notice,
            validate: Box::new(move |source, current| {
                let received = source
                    .messages
                    .iter()
                    .rev()
                    .find(|message| message.id == envelope.id.as_str())
                    .is_some_and(|message| {
                        bamboo_domain::is_matching_session_message(message, &envelope)
                    });
                if !received {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "Supervisor handoff receipt no longer matches Main",
                    ));
                }
                let eligible = super::pending::capture_approval_handoff(
                    &approval_state,
                    &original_supervisor,
                    current,
                )
                .is_some_and(|(handoff, current_request)| {
                    handoff.pending.occurrence == occurrence
                        && current_request == request
                        && handoff.allows_supervisor_control(
                            &approval_config,
                            &original_supervisor,
                            &current.id,
                            decision_kind,
                        )
                });
                if !eligible {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "Parked approval changed",
                    ));
                }
                Ok(())
            }),
        })
    } else {
        None
    };
    let mut prepared_once = None;
    let existing = config.decision_receipt(
        &session_id,
        &decision.request_id,
        &decision.request_generation,
    );
    let replayed = if let Some(receipt) = existing.as_ref() {
        if !same_durable_decision_semantics(&receipt.decision, &decision) {
            return Ok(resolved_decision_conflict(&receipt.decision, &decision));
        }
        // A provider may legally reuse a tool-call id in a later round. Even
        // an exact replay receipt for the old generation must not consume that
        // newer parked operation.
        if let Some(request) =
            super::pending::persisted_permission_request(&session, &decision.request_id)
        {
            reject_remembered_focused_browser_decision(&session, &request, &decision)?;
        }
        if let Some(pending) = session.pending_question.as_ref() {
            if pending.tool_call_id != decision.request_id {
                return Ok(HttpResponse::Conflict().json(serde_json::json!({
                    "error": crate::error::error_value("Pending question changed"),
                    "expected_tool_call_id": decision.request_id,
                    "actual_tool_call_id": pending.tool_call_id,
                })));
            }
            let in_memory = config.pending_request(&session_id, &decision.request_id);
            let interaction =
                super::pending::resolve_pending_interaction(&session, pending, in_memory);
            let current_generation = interaction
                .permission_request
                .as_ref()
                .map(|request| request.request_generation.as_str());
            if current_generation != Some(decision.request_generation.as_str()) {
                return Ok(HttpResponse::Conflict().json(serde_json::json!({
                    "error": crate::error::error_value("Pending permission generation changed"),
                    "expected_request_generation": decision.request_generation,
                    "actual_request_generation": current_generation,
                })));
            }
        }
        true
    } else {
        // Validate the durable pending identity before any grant or policy
        // mutation. The later response CAS repeats this check, closing normal
        // races without ever trusting display text.
        let Some(pending) = session.pending_question.as_ref() else {
            if let Some(receipt) = super::pending::persisted_permission_decision_receipt(
                &session,
                &decision.request_id,
            ) {
                if let Some(request) =
                    super::pending::persisted_permission_request(&session, &decision.request_id)
                {
                    reject_remembered_focused_browser_decision(&session, &request, &decision)?;
                }
                if !same_durable_decision_semantics(&receipt.decision, &decision) {
                    return Ok(resolved_decision_conflict(&receipt.decision, &decision));
                }
                config
                    .record_decision_receipt(receipt.clone())
                    .map_err(AppError::BadRequest)?;
                drop(permission_guard.take());
                return replay_committed_decision(&state, &session, receipt, None).await;
            }
            // After a successful durable decision, a daemon restart loses the
            // process-local receipt. A crash before the response CAS also
            // lacks the atomic transcript receipt, so recover only from the
            // exact session-qualified deterministic remembered rule.
            let request =
                super::pending::persisted_permission_request(&session, &decision.request_id)
                    .ok_or_else(|| AppError::NotFound("pending permission request".to_string()))?;
            reject_remembered_focused_browser_decision(&session, &request, &decision)?;
            canonicalize_remembered_matcher(&request, &mut decision)?;
            let snapshot = state.permission_section.snapshot();
            let recovered = recovered_durable_decision(&request, &snapshot.data.durable_rules)?
                .ok_or_else(|| AppError::NotFound("permission decision receipt".to_string()))?;
            if !same_durable_decision_semantics(&recovered, &decision) {
                return Ok(resolved_decision_conflict(&recovered, &decision));
            }
            config.publish_persistent_policy(snapshot.revision, snapshot.data.as_ref());
            config
                .record_decision(&session_id, decision.clone())
                .map_err(AppError::BadRequest)?;
            let receipt = config
                .decision_receipt(
                    &session_id,
                    &decision.request_id,
                    &decision.request_generation,
                )
                .expect("recovered durable receipt was recorded");
            return Ok(HttpResponse::Ok().json(PermissionDecisionResponse {
                success: true,
                replayed: true,
                receipt,
                resume: None,
                auto_resume_status: None,
            }));
        };
        if pending.tool_call_id != decision.request_id {
            return Ok(HttpResponse::Conflict().json(serde_json::json!({
                "error": crate::error::error_value("Pending question changed"),
                "expected_tool_call_id": decision.request_id,
                "actual_tool_call_id": pending.tool_call_id,
            })));
        }
        let in_memory = if timeout {
            None
        } else {
            config.pending_request(&session_id, &decision.request_id)
        };
        let interaction = super::pending::resolve_pending_interaction(&session, pending, in_memory);
        let request = interaction
            .permission_request
            .filter(|request| request.request_id == decision.request_id)
            .ok_or_else(|| AppError::NotFound("pending permission request".to_string()))?;
        if request.request_generation != decision.request_generation {
            return Ok(HttpResponse::Conflict().json(serde_json::json!({
                "error": crate::error::error_value("Pending permission generation changed"),
                "expected_request_generation": decision.request_generation,
                "actual_request_generation": request.request_generation,
            })));
        }
        reject_remembered_focused_browser_decision(&session, &request, &decision)?;
        canonicalize_remembered_matcher(&request, &mut decision)?;
        let policy_snapshot = state.permission_section.snapshot();
        let recovered = recovered_durable_decision(&request, &policy_snapshot.data.durable_rules)?;
        // A committed choice remains replayable after a crash. A new late
        // choice cannot change any permission scope.
        if overdue && recovered.is_none() {
            return Ok(HttpResponse::Conflict().json(serde_json::json!({
                "error": crate::error::error_value("Tool approval expired")
            })));
        }
        if !timeout {
            config.register_pending_request(request.clone());
        }
        if let Some(recovered) = recovered {
            if !request.allowed_decisions.contains(&recovered.decision) {
                return Err(AppError::BadRequest(
                    "durable receipt records a decision that was not allowed".to_string(),
                ));
            }
            if !same_durable_decision_semantics(&recovered, &decision) {
                return Ok(resolved_decision_conflict(&recovered, &decision));
            }
            config
                .publish_persistent_policy(policy_snapshot.revision, policy_snapshot.data.as_ref());
            config
                .record_decision(&session_id, decision.clone())
                .map_err(AppError::BadRequest)?;
            true
        } else {
            let actual_revision = policy_snapshot.revision;
            // A one-shot timeout grants nothing and cannot write a rule.
            // It must still finish when the owner edited policy while waiting.
            if !timeout && request.policy_revision != actual_revision {
                if let Some(refreshed) = super::pending::refresh_request_for_current_policy(
                    &config, &session, pending, &request,
                ) {
                    config.register_pending_request(refreshed);
                }
                return Err(AppError::ConfigConflict {
                    expected: request.policy_revision,
                    actual: actual_revision,
                });
            }
            if !request.allowed_decisions.contains(&decision.decision) {
                return Err(AppError::Forbidden(format!(
                    "decision {:?} is not allowed for this request",
                    decision.decision
                )));
            }
            if let Some(expected) = decision.expected_policy_revision {
                if expected != actual_revision {
                    return Err(AppError::ConfigConflict {
                        expected,
                        actual: actual_revision,
                    });
                }
            }

            match decision.decision {
                PermissionDecisionKind::AllowOnce | PermissionDecisionKind::DenyOnce => {
                    // The response checkpoint commits the receipt and answer.
                    // Approved replay restores the exact grant from that receipt.
                    prepared_once = Some(PermissionDecisionReceipt {
                        session_id: session_id.clone(),
                        decision: decision.clone(),
                        decided_at: match source {
                            DecisionSource::Deadline(now) => now,
                            _ => chrono::Utc::now(),
                        },
                    });
                }
                PermissionDecisionKind::AllowSession => {
                    let matcher = selected_matcher(&request, &decision)?;
                    config
                        .grant_typed_scoped_session_permission(
                            &session_id,
                            request.permission_type,
                            matcher,
                        )
                        .map_err(AppError::BadRequest)?;
                }
                PermissionDecisionKind::DenySession => {
                    let matcher = selected_matcher(&request, &decision)?;
                    config
                        .deny_typed_scoped_session_permission(
                            &session_id,
                            request.permission_type,
                            matcher,
                        )
                        .map_err(AppError::BadRequest)?;
                }
                PermissionDecisionKind::AllowWorkspace | PermissionDecisionKind::AllowGlobal => {
                    let expected_revision = decision.expected_policy_revision.ok_or_else(|| {
                        AppError::BadRequest(
                            "durable decision requires expected_policy_revision".to_string(),
                        )
                    })?;
                    let durable_rule = durable_rule_for_decision(&request, &decision)?
                        .expect("workspace/global decision builds a durable rule");
                    let mut candidate = policy_snapshot.data.as_ref().clone();
                    candidate
                        .durable_rules
                        .retain(|rule| rule.id != durable_rule.id);
                    candidate.durable_rules.push(durable_rule);
                    let section = Arc::clone(&state.permission_section);
                    let live_config = Arc::clone(&config);
                    let mutation_guard = permission_guard
                        .take()
                        .expect("permission mutation lock is held");
                    // Once the durable mutation starts, a disconnected client
                    // cannot cancel between commit and live publication. The
                    // spawned task owns the serialization guard through both
                    // steps and hands it back only after the live snapshot is
                    // current.
                    let mutation = tokio::spawn(async move {
                        let writer = Arc::clone(&section);
                        tokio::task::spawn_blocking(move || {
                            writer.commit(expected_revision, candidate)
                        })
                        .await
                        .map_err(|error| {
                            AppError::InternalError(anyhow::anyhow!(
                                "permission commit task failed: {error}"
                            ))
                        })?
                        .map_err(map_store_error)?;
                        let snapshot = section.snapshot();
                        live_config
                            .publish_persistent_policy(snapshot.revision, snapshot.data.as_ref());
                        Ok::<_, AppError>((snapshot, mutation_guard))
                    });
                    let (_snapshot, returned_guard) = mutation.await.map_err(|error| {
                        AppError::InternalError(anyhow::anyhow!(
                            "permission mutation task failed: {error}"
                        ))
                    })??;
                    permission_guard = Some(returned_guard);
                }
            }
            if !is_once(decision.decision) {
                config
                    .record_decision(&session_id, decision.clone())
                    .map_err(AppError::BadRequest)?;
            }
            false
        }
    };
    let receipt = prepared_once.unwrap_or_else(|| {
        config
            .decision_receipt(
                &session_id,
                &decision.request_id,
                &decision.request_generation,
            )
            .expect("decision receipt was recorded or observed")
    });
    // Keep the policy revision stable through the Once checkpoint. Remembered
    // decisions have already finished their own policy mutation.
    if !is_once(decision.decision) {
        drop(permission_guard.take());
    }

    // A replay after the original response completed is a successful no-op. If
    // the first attempt committed policy but failed before saving the pending
    // answer, retry the ordinary response path to finish resume safely.
    if replayed && session.pending_question.is_none() {
        drop(permission_guard.take());
        return replay_committed_decision(&state, &session, receipt, None).await;
    }

    let legacy_response = match decision.decision {
        PermissionDecisionKind::AllowOnce
        | PermissionDecisionKind::AllowSession
        | PermissionDecisionKind::AllowWorkspace
        | PermissionDecisionKind::AllowGlobal => "Approve",
        PermissionDecisionKind::DenyOnce if timeout => "Deny (approval timed out after 30 minutes)",
        PermissionDecisionKind::DenyOnce | PermissionDecisionKind::DenySession => "Deny",
    };
    let (status, response_body) = {
        let response = super::submit::submit_typed_permission_response(
            state.clone(),
            web::Path::from(session_id),
            web::Json(RespondRequest {
                response: legacy_response.to_string(),
                // The tool call and receipt generation bind the response CAS.
                expected_tool_call_id: Some(expected_tool_call_id),
                model: None,
                provider: None,
                model_ref: None,
                reasoning_effort: None,
            }),
            (
                receipt.clone(),
                if timeout {
                    bamboo_engine::session_app::respond::ResponseSource::ApprovalTimeout
                } else {
                    bamboo_engine::session_app::respond::ResponseSource::Human
                },
            ),
            &response_guard,
            approval,
            permission_guard.take(),
        )
        .await
        .map_err(|error| AppError::InternalError(anyhow::anyhow!(error.to_string())))?;
        let status = response.status();
        let body = response.into_body().try_into_bytes().map_err(|_| {
            AppError::InternalError(anyhow::anyhow!("Expected a JSON response submission body"))
        })?;
        (status, body)
    };

    if !status.is_success() {
        if is_once(decision.decision)
            && status == actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
        {
            // Canonical readback can identify a winning choice even when this
            // writer could not confirm or publish the checkpoint.
            let current = state
                .storage
                .load_execution_admission_snapshot(&session.id)
                .await?
                .filter(|current| {
                    current.created_at == session.created_at
                        && session.check_conversation_generation(current).is_ok()
                        && bamboo_domain::consumed_pending_permission(&session, current).is_some()
                });
            let saved = current.as_ref().and_then(|current| {
                super::pending::persisted_permission_decision_receipt(
                    current,
                    &receipt.decision.request_id,
                )
                .filter(|saved| {
                    saved.decision.request_generation == receipt.decision.request_generation
                })
            });
            if let Some(saved) = saved {
                if !same_durable_decision_semantics(&saved.decision, &decision) {
                    return Ok(resolved_decision_conflict(&saved.decision, &decision));
                }
                return Ok(HttpResponse::InternalServerError().json(serde_json::json!({
                    "error": crate::error::error_value(
                        "Permission response was saved but execution could not be confirmed. Retry the same decision."
                    ),
                })));
            }
        }
        return Ok(HttpResponse::build(status)
            .content_type("application/json")
            .body(response_body));
    }
    if is_once(decision.decision) {
        config
            .record_decision_receipt(receipt.clone())
            .map_err(|error| AppError::InternalError(anyhow::anyhow!(error)))?;
    }
    drop(permission_guard.take());
    let resume: serde_json::Value = serde_json::from_slice(&response_body).map_err(|error| {
        AppError::InternalError(anyhow::anyhow!(
            "successful response submission returned invalid JSON: {error}"
        ))
    })?;
    let auto_resume_status = resume
        .get("auto_resume_status")
        .and_then(serde_json::Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| {
            AppError::InternalError(anyhow::anyhow!(
                "successful response submission omitted auto_resume_status"
            ))
        })?;
    Ok(HttpResponse::Ok().json(PermissionDecisionResponse {
        success: true,
        replayed,
        receipt,
        resume: Some(resume),
        auto_resume_status: Some(auto_resume_status),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::{FunctionCall, Message, PendingQuestionSource, Session, ToolCall};
    use bamboo_engine::execution::{AgentRunner, AgentStatus};
    use bamboo_engine::session_app::respond::{
        PERMISSION_REEXECUTE_GENERATION_METADATA_KEY, PERMISSION_REEXECUTE_METADATA_KEY,
    };
    use bamboo_tools::permission::{
        PermissionMatcherKind, PermissionMode, PermissionReasonCode, PermissionRequest,
        PermissionType, RiskLevel,
    };

    fn test_permission_request(
        session_id: &str,
        request_id: &str,
        policy_revision: u64,
        allowed_decisions: Vec<PermissionDecisionKind>,
    ) -> PermissionRequest {
        PermissionRequest {
            request_id: request_id.to_string(),
            request_generation: format!("generation-{request_id}"),
            session_id: session_id.to_string(),
            workspace_path: Some("/workspace".to_string()),
            tool_name: "Bash".to_string(),
            permission_type: PermissionType::ExecuteCommand,
            resource: "cargo test".to_string(),
            operation_summary: "Run cargo test".to_string(),
            risk_level: RiskLevel::High,
            reason_code: PermissionReasonCode::RiskThreshold,
            effective_mode: PermissionMode::Default,
            bypass_requested: false,
            auto_approve_requested: false,
            policy_revision,
            matched_rule: None,
            allowed_decisions,
            suggested_matchers: vec![PermissionMatcher {
                id: "exact_resource".to_string(),
                kind: PermissionMatcherKind::ExactResource,
                value: "cargo test".to_string(),
            }],
        }
    }

    fn parked_permission_session(request: &PermissionRequest) -> Session {
        let mut session = Session::new(&request.session_id, "test-model");
        session.messages.push(Message::tool_result(
            &request.request_id,
            serde_json::json!({
                "status": "awaiting_permission_approval",
                "permission_type": "execute_command",
                "resource": request.resource,
                "permission_request": request,
            })
            .to_string(),
        ));
        session.set_pending_question_with_source(
            request.request_id.clone(),
            request.tool_name.clone(),
            "Allow cargo test?".to_string(),
            vec!["Approve".to_string(), "Deny".to_string()],
            false,
            PendingQuestionSource::PauseTool,
        );
        session
    }

    #[derive(Default)]
    struct CompatibilityPermissionProbe(std::sync::atomic::AtomicUsize);

    #[async_trait::async_trait]
    impl bamboo_llm::LLMProvider for CompatibilityPermissionProbe {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max: Option<u32>,
            _model: &str,
        ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Box::pin(futures::stream::iter([Ok(
                bamboo_llm::LLMChunk::Done,
            )])))
        }
    }

    async fn decision_test_host(path: &std::path::Path) -> web::Data<AppState> {
        let mut config = bamboo_llm::Config::from_data_dir(Some(path.into()));
        config.provider = "openai".into();
        config
            .memory_mut()
            .get_or_insert_with(Default::default)
            .auto_dream_enabled = false;
        let provider = Arc::new(CompatibilityPermissionProbe::default());
        let state = AppState::new_with_provider(path.into(), config, provider.clone())
            .await
            .unwrap();
        state.provider_registry.insert("openai".into(), provider);
        web::Data::new(state)
    }

    use super::super::ApprovalDeadlines;
    use chrono::{Duration, Utc};

    fn timed_session(request: &PermissionRequest, age: Duration) -> Session {
        let mut session = parked_permission_session(request);
        session.messages.insert(
            0,
            Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: request.request_id.clone(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: request.tool_name.clone(),
                        arguments: r#"{"command":"cargo test"}"#.into(),
                    },
                }]),
            ),
        );
        let result = session.messages.last_mut().unwrap();
        result.created_at -= age;
        let mut payload: serde_json::Value = serde_json::from_str(&result.content).unwrap();
        payload["approval_started_at"] = serde_json::json!(result.created_at);
        result.content = payload.to_string();
        session
    }

    fn owner_choice(
        request: &PermissionRequest,
        decision: PermissionDecisionKind,
    ) -> web::Json<PermissionDecision> {
        web::Json(PermissionDecision {
            request_id: request.request_id.clone(),
            request_generation: request.request_generation.clone(),
            decision,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        })
    }

    fn notices(
        rx: &mut tokio::sync::broadcast::Receiver<bamboo_agent_core::AgentEvent>,
    ) -> Vec<String> {
        let mut titles = Vec::new();
        while let Ok(event) = rx.try_recv() {
            if let bamboo_agent_core::AgentEvent::Notification { title, body, .. } = event {
                assert!(!body.contains("cargo test"));
                titles.push(title);
            }
        }
        titles
    }

    #[actix_web::test]
    async fn approval_deadline_reminds_once_across_restart_then_denies_only_this_invocation() {
        let dir = tempfile::tempdir().unwrap();
        let state = decision_test_host(dir.path()).await;
        let id = "approval-clock";
        let request =
            test_permission_request(id, "no-answer", 0, PermissionRequest::forced_decisions());
        let mut session = timed_session(&request, Duration::zero());
        let start = bamboo_domain::pending_permission_since(&session).unwrap();
        let mut rx = state.get_session_event_sender(id).await.subscribe();
        state.save_and_cache_session(&mut session).await;
        let mut clock = ApprovalDeadlines::default();
        let host = state.into_inner();
        clock.sweep(&host, start + Duration::seconds(899)).await;
        assert!(notices(&mut rx).is_empty());
        clock.sweep(&host, start + Duration::minutes(15)).await;
        assert_eq!(notices(&mut rx), ["Tool approval pending"]);
        host.shutdown().await;
        drop(host);
        let host = decision_test_host(dir.path()).await.into_inner();
        let mut rx = host.get_session_event_sender(id).await.subscribe();
        let mut clock = ApprovalDeadlines::default();
        host.session_store
            .refresh_session_list_snapshot()
            .await
            .unwrap();
        clock.sweep(&host, start + Duration::seconds(1799)).await;
        assert!(notices(&mut rx).is_empty());
        let saved = host.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(bamboo_domain::pending_permission_since(&saved), Some(start));
        let snapshot = host.permission_section.snapshot();
        let mut candidate = snapshot.data.as_ref().clone();
        candidate.durable_rules.push(unrelated_rule());
        host.permission_section
            .commit(snapshot.revision, candidate)
            .unwrap();
        let revision = host.permission_section.snapshot().revision;
        clock.sweep(&host, start + Duration::minutes(30)).await;
        assert_eq!(notices(&mut rx), ["Tool approval expired"]);
        let saved = host.storage.load_session(id).await.unwrap().unwrap();
        assert!(saved.pending_question.is_none());
        let receipt = super::super::pending::persisted_permission_decision_receipt(
            &saved,
            &request.request_id,
        )
        .unwrap();
        assert_eq!(receipt.decision.decision, PermissionDecisionKind::DenyOnce);
        assert_eq!(
            receipt.decision.request_generation,
            request.request_generation
        );
        assert!(!saved
            .metadata
            .contains_key(PERMISSION_REEXECUTE_METADATA_KEY));
        assert!(saved
            .messages
            .iter()
            .any(|m| m.content.contains("approval timed out")));
        assert_eq!(host.permission_section.snapshot().revision, revision);
        assert!(host
            .permission_checker
            .permission_config()
            .unwrap()
            .temporary_grants()
            .is_empty());
        clock.sweep(&host, start + Duration::minutes(60)).await;
        assert!(notices(&mut rx).is_empty());
        host.shutdown().await;
    }

    #[actix_web::test]
    async fn approval_deadline_blocks_late_owner_before_first_sweep() {
        let dir = tempfile::tempdir().unwrap();
        let state = decision_test_host(dir.path()).await;
        let id = "late-owner";
        let request =
            test_permission_request(id, "late", 0, PermissionRequest::ordinary_decisions(true));
        let mut session = timed_session(&request, Duration::minutes(31));
        state.save_and_cache_session(&mut session).await;
        let config = state.permission_checker.permission_config().unwrap();
        let revision = state.permission_section.snapshot().revision;
        let allow = || {
            submit_permission_decision(
                state.clone(),
                web::Path::from(id.to_string()),
                owner_choice(&request, PermissionDecisionKind::AllowOnce),
            )
        };
        let response = allow().await.unwrap();
        assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
        let host = state.clone().into_inner();
        let mut clock = ApprovalDeadlines::default();
        let mut rx = host.get_session_event_sender(id).await.subscribe();
        let (late, ()) = tokio::join!(allow(), clock.sweep(&host, Utc::now()));
        assert_eq!(
            late.unwrap().status(),
            actix_web::http::StatusCode::CONFLICT
        );
        assert_eq!(notices(&mut rx), ["Tool approval expired"]);
        let saved = state.storage.load_session(id).await.unwrap().unwrap();
        assert!(saved.pending_question.is_none());
        assert_eq!(
            config
                .decision_receipt(id, "late", &request.request_generation)
                .unwrap()
                .decision
                .decision,
            PermissionDecisionKind::DenyOnce
        );
        assert!(config.temporary_grants().is_empty());
        assert_eq!(state.permission_section.snapshot().revision, revision);
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn approval_deadline_leaves_legacy_and_answered_requests_alone() {
        let dir = tempfile::tempdir().unwrap();
        let state = decision_test_host(dir.path()).await;
        let legacy = test_permission_request(
            "legacy",
            "original",
            0,
            PermissionRequest::forced_decisions(),
        );
        let mut old = parked_permission_session(&legacy);
        old.messages[0].created_at -= Duration::days(10);
        state.save_and_cache_session(&mut old).await;
        let host = state.clone().into_inner();
        let mut clock = ApprovalDeadlines::default();
        for (id, age) in [("before-reminder", 5), ("after-reminder", 20)] {
            let request =
                test_permission_request(id, "answered", 0, PermissionRequest::forced_decisions());
            let mut session = timed_session(&request, Duration::minutes(age));
            state.save_and_cache_session(&mut session).await;
            let mut rx = host.get_session_event_sender(id).await.subscribe();
            clock.sweep(&host, Utc::now()).await;
            assert_eq!(notices(&mut rx).len(), usize::from(age >= 15));
            let response = submit_permission_decision(
                state.clone(),
                web::Path::from(id.to_string()),
                owner_choice(&request, PermissionDecisionKind::DenyOnce),
            )
            .await
            .unwrap();
            assert!(response.status().is_success());
            clock.sweep(&host, Utc::now() + Duration::hours(2)).await;
            assert!(notices(&mut rx).is_empty());
        }
        let current = host.storage.load_session("legacy").await.unwrap().unwrap();
        assert_eq!(current.pending_question, old.pending_question);
        assert!(bamboo_domain::pending_permission_since(&current).is_none());
        host.shutdown().await;
    }

    #[actix_web::test]
    async fn approval_deadline_recovers_only_its_own_denial_after_restart() {
        let home = tempfile::tempdir().unwrap();
        let host = decision_test_host(home.path()).await.into_inner();
        host.provider_registry.remove("openai").unwrap();
        let id = "resume-timeout";
        let request =
            test_permission_request(id, "unanswered", 0, PermissionRequest::forced_decisions());
        let mut session = timed_session(&request, Duration::minutes(31));
        host.save_and_cache_session(&mut session).await;
        let mut rx = host.get_session_event_sender(id).await.subscribe();
        ApprovalDeadlines::default().sweep(&host, Utc::now()).await;
        let saved = host.storage.load_session(id).await.unwrap().unwrap();
        assert!(saved.pending_question.is_none());
        let occurrence = bamboo_domain::pending_timeout_handoff(&saved).unwrap();
        assert_eq!(notices(&mut rx), ["Tool approval expired"]);
        host.shutdown().await;
        drop(host);

        // A damaged notification record cannot veto a committed handoff.
        let record = home
            .path()
            .join("sessions")
            .join(id)
            .join("permission-reminder");
        assert!(record.is_file());
        std::fs::write(record, [0u8; 129]).unwrap();
        let host = decision_test_host(home.path()).await.into_inner();
        host.session_store
            .refresh_session_list_snapshot()
            .await
            .unwrap();
        let mut rx = host.get_session_event_sender(id).await.subscribe();
        let mut clock = ApprovalDeadlines::default();
        clock.sweep(&host, Utc::now()).await;
        let saved = host.storage.load_session(id).await.unwrap().unwrap();
        assert!(!saved
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY));
        assert!(occurrence.has_continuation_claim(&saved));
        clock.sweep(&host, Utc::now()).await;
        assert!(notices(&mut rx).is_empty());
        host.shutdown().await;
    }

    async fn assert_future_cached_response(decision_kind: Option<PermissionDecisionKind>) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = bamboo_llm::Config::from_data_dir(Some(dir.path().into()));
        config.provider = "openai".into();
        config.providers_mut().openai = Some(bamboo_config::OpenAIConfig {
            model: Some("test-model".into()),
            ..Default::default()
        });
        // Keep the permission-admission probe independent of the default-on
        // first Dream tick over the fixture's newly persisted conversation.
        config
            .memory_mut()
            .get_or_insert_with(Default::default)
            .auto_dream_enabled = false;
        let probe = Arc::new(CompatibilityPermissionProbe::default());
        let state = web::Data::new(
            AppState::new_with_provider(dir.path().into(), config, probe.clone())
                .await
                .unwrap(),
        );
        let policy_before = state.permission_section.snapshot();
        let request = test_permission_request(
            "future-cached-decision",
            "permission-contract",
            policy_before.revision,
            PermissionRequest::ordinary_decisions(true),
        );
        let mut session = if decision_kind.is_some() {
            parked_permission_session(&request)
        } else {
            let mut session = Session::new(&request.session_id, "test-model");
            session.add_message(Message::user("Existing question history"));
            session.set_pending_question_with_source(
                request.request_id.clone(),
                "ask_user".into(),
                "Continue?".into(),
                vec!["yes".into(), "no".into()],
                false,
                PendingQuestionSource::PauseTool,
            );
            session
        };
        state.save_and_cache_session(&mut session).await;
        let cached_before =
            serde_json::to_value(state.load_session(&session.id).await.unwrap()).unwrap();
        let directory = dir.path().join("sessions").join(&session.id);
        for name in ["session.json", "runtime.json"] {
            let path = directory.join(name);
            let mut raw: serde_json::Value =
                serde_json::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
            if name == "session.json" {
                // Keep this future producer fixture valid as flat legacy Main.
                raw.as_object_mut()
                    .unwrap()
                    .remove("_bamboo_main_authority");
            }
            raw["session_version"] = serde_json::json!(99);
            tokio::fs::write(path, serde_json::to_vec_pretty(&raw).unwrap())
                .await
                .unwrap();
        }
        assert!(state
            .storage
            .load_execution_admission_snapshot(&session.id)
            .await
            .expect("future fixture retains valid canonical storage framing")
            .is_some());
        let before_disk = [
            tokio::fs::read(directory.join("session.json"))
                .await
                .unwrap(),
            tokio::fs::read(directory.join("runtime.json"))
                .await
                .unwrap(),
        ];
        let permissions = state.permission_checker.permission_config().unwrap();
        assert!(permissions.temporary_grants().is_empty());
        let response = if let Some(kind) = decision_kind {
            match submit_permission_decision(
                state.clone(),
                web::Path::from(session.id.clone()),
                web::Json(PermissionDecision {
                    request_id: request.request_id.clone(),
                    request_generation: request.request_generation.clone(),
                    decision: kind,
                    matcher_id: (kind != PermissionDecisionKind::AllowOnce)
                        .then(|| "exact_resource".into()),
                    expected_policy_revision: Some(policy_before.revision),
                    confirm_global: kind == PermissionDecisionKind::AllowGlobal,
                }),
            )
            .await
            {
                Ok(response) => response,
                Err(error) => actix_web::ResponseError::error_response(&error),
            }
        } else {
            match super::super::submit::submit_response(
                state.clone(),
                web::Path::from(session.id.clone()),
                web::Json(RespondRequest {
                    response: "yes".into(),
                    expected_tool_call_id: Some(request.request_id.clone()),
                    model: None,
                    provider: None,
                    model_ref: None,
                    reasoning_effort: None,
                }),
            )
            .await
            {
                Ok(response) => response,
                Err(error) => error.error_response(),
            }
        };
        assert!(
            permissions.temporary_grants().is_empty(),
            "a rejected response must not install temporary grants"
        );
        let policy_after = state.permission_section.snapshot();
        assert_eq!(policy_after.revision, policy_before.revision);
        assert_eq!(
            serde_json::to_value(policy_after.data.as_ref()).unwrap(),
            serde_json::to_value(policy_before.data.as_ref()).unwrap()
        );
        assert!(permissions
            .decision_receipt(
                &session.id,
                &request.request_id,
                &request.request_generation
            )
            .is_none());
        assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], "session_execution_incompatible");
        assert_eq!(body["compatibility"]["execution_allowed"], false);
        assert_eq!(
            serde_json::to_value(state.load_session(&session.id).await.unwrap()).unwrap(),
            cached_before
        );
        assert_eq!(
            [
                tokio::fs::read(directory.join("session.json"))
                    .await
                    .unwrap(),
                tokio::fs::read(directory.join("runtime.json"))
                    .await
                    .unwrap()
            ],
            before_disk
        );
        assert!(state.agent_runners.read().await.is_empty());
        assert!(state.session_event_senders.read().await.is_empty());
        assert_eq!(probe.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[actix_web::test]
    async fn session_version_typed_decision_checks_durable_contract_before_any_grant() {
        for kind in [
            PermissionDecisionKind::AllowOnce,
            PermissionDecisionKind::AllowSession,
            PermissionDecisionKind::AllowGlobal,
        ] {
            assert_future_cached_response(Some(kind)).await;
        }
    }

    #[actix_web::test]
    async fn session_version_ordinary_response_checks_durable_contract_before_consumption_or_reservation(
    ) {
        assert_future_cached_response(None).await;
    }

    #[actix_web::test]
    async fn focused_browser_pending_request_rejects_forged_remembered_decisions() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = web::Data::new(
            AppState::new(dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        for (index, args) in [
            serde_json::json!({"action":"type","text":"private text","expected_epoch":17}),
            serde_json::json!({"action":"key","key":"Tab","expected_epoch":17}),
            serde_json::json!({"action":"press","key":"Enter","expected_epoch":17}),
        ]
        .into_iter()
        .enumerate()
        {
            let session_id = format!("focused-browser-approval-{index}");
            let request_id = format!("focused-browser-call-{index}");
            let context = bamboo_tools::permission::check_permissions("browser", &args)
                .expect("valid browser permission")
                .expect("browser interaction requires permission")
                .remove(0);
            let mut request = test_permission_request(
                &session_id,
                &request_id,
                0,
                PermissionRequest::ordinary_decisions(true),
            );
            request.tool_name = "browser".to_string();
            request.permission_type = PermissionType::BrowserInteraction;
            request.resource = context.resource;
            request.operation_summary = context.operation_description;
            request.suggested_matchers = bamboo_tools::permission::conservative_matchers(
                PermissionType::BrowserInteraction,
                &request.resource,
            );
            assert!(request.is_focused_browser_input());

            let mut session = parked_permission_session(&request);
            session.messages.insert(
                0,
                Message::assistant(
                    "",
                    Some(vec![ToolCall {
                        id: request_id.clone(),
                        tool_type: "function".to_string(),
                        function: FunctionCall {
                            name: "browser".to_string(),
                            arguments: args.to_string(),
                        },
                    }]),
                ),
            );
            state.save_and_cache_session(&mut session).await;

            for decision_kind in [
                PermissionDecisionKind::AllowSession,
                PermissionDecisionKind::AllowWorkspace,
                PermissionDecisionKind::AllowGlobal,
                PermissionDecisionKind::DenySession,
            ] {
                let error = submit_permission_decision(
                    state.clone(),
                    web::Path::from(session_id.clone()),
                    web::Json(PermissionDecision {
                        request_id: request_id.clone(),
                        request_generation: request.request_generation.clone(),
                        decision: decision_kind,
                        matcher_id: Some("exact_resource".to_string()),
                        expected_policy_revision: Some(0),
                        confirm_global: decision_kind == PermissionDecisionKind::AllowGlobal,
                    }),
                )
                .await
                .expect_err("focused input rejects remembered decisions even in a stale contract");
                assert!(matches!(error, AppError::Forbidden(_)));
            }
            assert!(state
                .load_session(&session_id)
                .await
                .expect("session remains parked")
                .pending_question
                .is_some());
        }
    }

    #[actix_web::test]
    async fn restarted_focused_browser_approval_uses_original_resource_after_redacted_preview() {
        let dir = tempfile::tempdir().expect("temp dir");
        let session_id = "focused-browser-redacted-restart";
        let request_id = "focused-browser-redacted-call";
        let original_resource = "browser:17:type:focused:private-fingerprint";
        let mut request = test_permission_request(
            session_id,
            request_id,
            0,
            PermissionRequest::forced_decisions(),
        );
        request.tool_name = "browser".to_string();
        request.permission_type = PermissionType::BrowserInteraction;
        request.resource = original_resource.to_string();
        request.operation_summary = "Type into focused browser element".to_string();
        request.suggested_matchers[0].value = original_resource.to_string();
        let mut session = parked_permission_session(&request);
        session.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::default());
        session.messages.insert(
            0,
            Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: request_id.to_string(),
                    tool_type: "function".to_string(),
                    function: FunctionCall {
                        name: "browser".to_string(),
                        arguments: serde_json::json!({
                            "action":"type",
                            "text":"private input",
                            "expected_epoch":17,
                        })
                        .to_string(),
                    },
                }]),
            ),
        );
        let initial = decision_test_host(dir.path()).await;
        initial.save_and_cache_session(&mut session).await;
        initial.shutdown().await;
        drop(initial);

        let restarted = decision_test_host(dir.path()).await;
        let preview = super::super::pending::get_pending_question(
            restarted.clone(),
            web::Path::from(session_id.to_string()),
        )
        .await
        .expect("pending preview after restart");
        assert_eq!(preview.status(), actix_web::http::StatusCode::OK);
        let body = actix_web::body::to_bytes(preview.into_body())
            .await
            .expect("preview body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("preview JSON");
        assert_eq!(body["permission_request"]["resource"], "[redacted]");
        assert_eq!(body["tool_arguments"]["text"], "[redacted]");
        assert!(!body.to_string().contains("private-fingerprint"));
        assert_eq!(
            restarted
                .permission_checker
                .permission_config()
                .expect("permission config")
                .pending_request(session_id, request_id)
                .expect("original request remains registered")
                .resource,
            original_resource
        );

        let response = submit_permission_decision(
            restarted.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(PermissionDecision {
                request_id: body["permission_request"]["request_id"]
                    .as_str()
                    .unwrap()
                    .to_string(),
                request_generation: body["permission_request"]["request_generation"]
                    .as_str()
                    .unwrap()
                    .to_string(),
                decision: PermissionDecisionKind::AllowOnce,
                matcher_id: None,
                expected_policy_revision: Some(0),
                confirm_global: false,
            }),
        )
        .await
        .expect("redacted preview still permits the exact parked approval");
        let status = response.status();
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("approval body");
        assert_eq!(
            status,
            actix_web::http::StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&body)
        );
        let body: serde_json::Value = serde_json::from_slice(&body).expect("approval JSON");
        assert_eq!(body["success"], true);
        assert_eq!(body["replayed"], false);
        assert_eq!(body["receipt"]["decision"]["decision"], "allow_once");
        restarted.shutdown().await;
    }

    fn unrelated_rule() -> DurablePermissionRule {
        DurablePermissionRule {
            id: "unrelated-rule".to_string(),
            permission_type: PermissionType::ExecuteCommand,
            effect: PermissionRuleEffect::Allow,
            scope: PermissionRuleScope::Global,
            workspace_path: None,
            matcher: PermissionMatcher {
                id: "unrelated-exact".to_string(),
                kind: PermissionMatcherKind::ExactResource,
                value: "npm test".to_string(),
            },
            source: PermissionRuleSource::User,
            expires_at: None,
        }
    }

    fn matching_deny_rule() -> DurablePermissionRule {
        DurablePermissionRule {
            id: "deny-cargo-test".to_string(),
            permission_type: PermissionType::ExecuteCommand,
            effect: PermissionRuleEffect::Deny,
            scope: PermissionRuleScope::Global,
            workspace_path: None,
            matcher: PermissionMatcher {
                id: "deny-cargo-test-exact".to_string(),
                kind: PermissionMatcherKind::ExactResource,
                value: "cargo test".to_string(),
            },
            source: PermissionRuleSource::User,
            expires_at: None,
        }
    }

    #[actix_web::test]
    async fn replayed_decision_returns_immediately_while_successor_is_running() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = web::Data::new(
            AppState::new(dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let session_id = "permission-replay-running-successor";
        state
            .storage
            .save_session(&Session::new(session_id, "test-model"))
            .await
            .expect("save completed session");

        let decision = PermissionDecision {
            request_id: "request-1".to_string(),
            request_generation: "generation-request-1".to_string(),
            decision: PermissionDecisionKind::AllowOnce,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        };
        state
            .permission_checker
            .permission_config()
            .expect("typed permission config")
            .record_decision(session_id, decision.clone())
            .expect("record original decision");

        let mut successor = AgentRunner::new();
        successor.status = AgentStatus::Running;
        state
            .agent_runners
            .write()
            .await
            .insert(session_id.to_string(), successor);

        let response = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            submit_permission_decision(
                state.clone(),
                web::Path::from(session_id.to_string()),
                web::Json(decision.clone()),
            ),
        )
        .await
        .expect("idempotent replay must not wait for the running successor")
        .expect("response");

        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("response JSON");
        assert_eq!(body["success"], true);
        assert_eq!(body["replayed"], true);
        assert!(body.get("resume").is_none());
        assert!(body.get("auto_resume_status").is_none());

        let baseline_runners = state.agent_runners.read().await.len();
        let baseline_senders = state.session_event_senders.read().await.len();
        let mut opposite = decision;
        opposite.decision = PermissionDecisionKind::DenyOnce;
        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(opposite),
        )
        .await
        .expect("conflicting duplicate is a typed conflict response");
        assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
        assert_eq!(state.agent_runners.read().await.len(), baseline_runners);
        assert_eq!(
            state.session_event_senders.read().await.len(),
            baseline_senders
        );
    }

    #[actix_web::test]
    async fn replayed_old_decision_cannot_consume_a_newer_permission_question() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = web::Data::new(
            AppState::new(dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let session_id = "permission-replay-newer-question";
        let old_decision = PermissionDecision {
            request_id: "request-a".to_string(),
            request_generation: "generation-request-a".to_string(),
            decision: PermissionDecisionKind::AllowOnce,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        };
        state
            .permission_checker
            .permission_config()
            .expect("typed permission config")
            .record_decision(session_id, old_decision.clone())
            .expect("record old receipt");

        let mut session = Session::new(session_id, "test-model");
        session.set_pending_question_with_source(
            "request-b".to_string(),
            "Bash".to_string(),
            "Allow the newer command?".to_string(),
            vec!["Approve".to_string(), "Deny".to_string()],
            false,
            PendingQuestionSource::PauseTool,
        );
        state.save_and_cache_session(&mut session).await;
        let baseline_runners = state.agent_runners.read().await.len();
        let baseline_senders = state.session_event_senders.read().await.len();

        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(old_decision),
        )
        .await
        .expect("replay response");
        assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("conflict body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("conflict JSON");
        assert_eq!(body["error"]["message"], "Pending question changed");
        assert_eq!(body["expected_tool_call_id"], "request-a");
        assert_eq!(body["actual_tool_call_id"], "request-b");

        let durable = state
            .storage
            .load_session(session_id)
            .await
            .expect("durable load")
            .expect("durable session");
        let pending = durable.pending_question.expect("newer question remains");
        assert_eq!(pending.tool_call_id, "request-b");
        assert_eq!(pending.question, "Allow the newer command?");
        assert_eq!(state.agent_runners.read().await.len(), baseline_runners);
        assert_eq!(
            state.session_event_senders.read().await.len(),
            baseline_senders
        );
    }

    #[actix_web::test]
    async fn replayed_old_generation_cannot_consume_reused_request_id() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = web::Data::new(
            AppState::new(dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let session_id = "permission-reused-request-id";
        let request_id = "reused-request";
        let old_decision = PermissionDecision {
            request_id: request_id.to_string(),
            request_generation: "generation-old".to_string(),
            decision: PermissionDecisionKind::AllowOnce,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        };
        let config = state
            .permission_checker
            .permission_config()
            .expect("typed permission config");
        config
            .record_decision(session_id, old_decision.clone())
            .expect("record old receipt");

        let mut current_request = test_permission_request(
            session_id,
            request_id,
            0,
            PermissionRequest::forced_decisions(),
        );
        current_request.request_generation = "generation-new".to_string();
        current_request.resource = "cargo test --workspace".to_string();
        current_request.operation_summary = "Run the current workspace tests".to_string();
        let mut session = parked_permission_session(&current_request);
        state.save_and_cache_session(&mut session).await;
        config.register_pending_request(current_request.clone());

        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(old_decision),
        )
        .await
        .expect("stale replay response");
        assert_eq!(response.status(), actix_web::http::StatusCode::CONFLICT);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("conflict body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("conflict JSON");
        assert_eq!(
            body["error"]["message"],
            "Pending permission generation changed"
        );
        assert_eq!(body["expected_request_generation"], "generation-old");
        assert_eq!(body["actual_request_generation"], "generation-new");

        let durable = state
            .storage
            .load_session(session_id)
            .await
            .expect("durable load")
            .expect("durable session");
        assert_eq!(
            durable
                .pending_question
                .expect("current question remains")
                .tool_call_id,
            request_id
        );
        assert_eq!(
            config
                .pending_request(session_id, request_id)
                .map(|request| request.request_generation),
            Some("generation-new".to_string())
        );
        assert!(config
            .decision_receipt(session_id, request_id, "generation-new")
            .is_none());
        assert!(config.temporary_grants().is_empty());
    }

    #[actix_web::test]
    async fn first_decision_returns_submit_response_auto_resume_status() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = decision_test_host(dir.path()).await;
        let session_id = "permission-decision-resume-status";
        let request_id = "permission-request-1";
        let request = test_permission_request(
            session_id,
            request_id,
            0,
            PermissionRequest::forced_decisions(),
        );
        let mut session = parked_permission_session(&request);
        state.save_and_cache_session(&mut session).await;

        state
            .permission_checker
            .permission_config()
            .expect("typed permission config")
            .register_pending_request(request);

        let response = submit_permission_decision(
            state,
            web::Path::from(session_id.to_string()),
            web::Json(PermissionDecision {
                request_id: request_id.to_string(),
                request_generation: format!("generation-{request_id}"),
                decision: PermissionDecisionKind::DenyOnce,
                matcher_id: None,
                expected_policy_revision: None,
                confirm_global: false,
            }),
        )
        .await
        .expect("typed decision response");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("response JSON");

        assert_eq!(body["success"], true);
        assert_eq!(body["replayed"], false);
        assert_eq!(body["auto_resume_status"], "started");
        assert_eq!(body["resume"]["auto_resume_status"], "started");
        assert!(body["resume"].get("accepted").is_none());
    }

    #[actix_web::test]
    async fn remembered_owner_continuation_is_readable_after_host_restart() {
        use actix_web::{http::StatusCode, test, App};
        use bamboo_engine::session_app::supervisor::SupervisorSessionService;
        use std::time::Duration;

        let home = tempfile::tempdir().unwrap();
        let state = decision_test_host(home.path()).await;
        SupervisorSessionService::new(state.storage.clone())
            .get_or_create_default("test-model")
            .await
            .unwrap();
        let session_id = "remembered-approval-history";
        let request_id = "remembered-request";
        let request = test_permission_request(
            session_id,
            request_id,
            0,
            PermissionRequest::ordinary_decisions(true),
        );
        let generation = request.request_generation.clone();
        let mut session = parked_permission_session(&request);
        session
            .metadata
            .insert("session.origin.v1".into(), "supervisor_created".into());
        state.save_and_cache_session(&mut session).await;
        state
            .permission_checker
            .permission_config()
            .unwrap()
            .register_pending_request(request);

        let app = test::init_service(
            App::new()
                .app_data(state.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let response = test::call_service(
            &app,
            test::TestRequest::post()
                .uri(&format!(
                    "/api/v1/sessions/{session_id}/permission-decisions"
                ))
                .peer_addr("127.0.0.1:8000".parse().unwrap())
                .set_json(PermissionDecision {
                    request_id: request_id.into(),
                    request_generation: generation.clone(),
                    decision: PermissionDecisionKind::DenySession,
                    matcher_id: Some("exact_resource".into()),
                    expected_policy_revision: Some(0),
                    confirm_global: false,
                })
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let response: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(response["auto_resume_status"], "started");
        drop(app);

        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let durable = state
                    .storage
                    .load_session(session_id)
                    .await
                    .unwrap()
                    .unwrap();
                let occurrence =
                    bamboo_domain::latest_response_occurrence(&durable, request_id).unwrap();
                if occurrence.has_continuation_claim(&durable) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the remembered decision's actual owned continuation must checkpoint");
        state.shutdown().await;

        let restarted = decision_test_host(home.path()).await;
        let app = test::init_service(
            App::new()
                .app_data(restarted.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let reply = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!(
                    "/api/v1/supervisor/default/approvals/receipt?session_id={session_id}&request_id={request_id}&request_generation={generation}"
                ))
                .peer_addr("127.0.0.1:8000".parse().unwrap())
                .to_request(),
        )
        .await;
        assert_eq!(reply.status(), StatusCode::OK);
        let reply: serde_json::Value = test::read_body_json(reply).await;
        assert_eq!(reply["decision"], "deny_session");
        assert_eq!(reply["request_generation"], generation);
        assert_eq!(reply["continuation_confirmed"], true);
        drop(app);
        restarted.shutdown().await;
    }

    #[actix_web::test]
    async fn missing_resume_provider_leaves_committed_decision_available_for_retry() {
        let home = tempfile::tempdir().unwrap();
        let state = decision_test_host(home.path()).await;
        let provider = state.provider_registry.remove("openai").unwrap();
        let request = test_permission_request(
            "once-retry-missing-provider",
            "parked-call",
            0,
            PermissionRequest::forced_decisions(),
        );
        let mut session = parked_permission_session(&request);
        state.save_and_cache_session(&mut session).await;
        let decision = PermissionDecision {
            request_id: request.request_id,
            request_generation: request.request_generation,
            decision: PermissionDecisionKind::DenyOnce,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        };
        let failed = submit_permission_decision(
            state.clone(),
            web::Path::from(session.id.clone()),
            web::Json(decision.clone()),
        )
        .await
        .unwrap();
        assert_eq!(
            failed.status(),
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
        );
        let saved = state
            .storage
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert!(saved.pending_question.is_none());
        assert!(saved
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY));
        state.provider_registry.insert("openai".into(), provider);
        let host = state.clone().into_inner();
        ApprovalDeadlines::default().sweep(&host, Utc::now()).await;
        assert!(host
            .storage
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap()
            .metadata
            .contains_key(bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY));
        let retry = submit_permission_decision(
            state.clone(),
            web::Path::from(session.id.clone()),
            web::Json(decision),
        )
        .await
        .unwrap();
        assert_eq!(retry.status(), actix_web::http::StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&actix_web::body::to_bytes(retry.into_body()).await.unwrap())
                .unwrap();
        assert_eq!(body["replayed"], true);
        assert_eq!(body["auto_resume_status"], "started");
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn failed_once_response_commit_preserves_the_exact_pending_decision() {
        let dir = tempfile::tempdir().unwrap();
        let state = decision_test_host(dir.path()).await;
        let request = test_permission_request(
            "permission-commit-failure",
            "permission-request",
            0,
            PermissionRequest::forced_decisions(),
        );
        let mut session = parked_permission_session(&request);
        state.save_and_cache_session(&mut session).await;
        let occurrence = bamboo_domain::pending_permission_occurrence(&session).unwrap();
        let config = state.permission_checker.permission_config().unwrap();
        let decision = PermissionDecision {
            request_id: request.request_id.clone(),
            request_generation: request.request_generation.clone(),
            decision: PermissionDecisionKind::AllowOnce,
            matcher_id: None,
            expected_policy_revision: Some(request.policy_revision),
            confirm_global: false,
        };

        state
            .session_store
            .interrupt_full_save_at_main_for_test(&session.id, false);
        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session.id.clone()),
            web::Json(decision.clone()),
        )
        .await
        .unwrap();
        assert_eq!(
            response.status(),
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR
        );
        let pending = state
            .storage
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            bamboo_domain::pending_permission_occurrence(&pending),
            Some(occurrence)
        );
        let control = state
            .storage
            .load_runtime_control_plane(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(control.pending_question, pending.pending_question);
        assert!(control.messages.is_empty());
        let question = super::super::pending::get_pending_question(
            state.clone(),
            web::Path::from(session.id.clone()),
        )
        .await
        .unwrap();
        let question = actix_web::body::to_bytes(question.into_body())
            .await
            .unwrap();
        let question: serde_json::Value = serde_json::from_slice(&question).unwrap();
        assert_eq!(
            question["permission_request"]["request_generation"],
            request.request_generation
        );
        assert_eq!(question["has_pending_question"], true);
        assert!(
            super::super::pending::persisted_permission_decision_receipt(
                &pending,
                &request.request_id
            )
            .is_none()
        );
        for key in [
            PERMISSION_REEXECUTE_METADATA_KEY,
            PERMISSION_REEXECUTE_GENERATION_METADATA_KEY,
            bamboo_domain::CONSUMED_RESPONSE_OCCURRENCES_KEY,
            bamboo_domain::ONCE_RESPONSE_HANDOFF_KEY,
        ] {
            assert!(!pending.metadata.contains_key(key), "{key}");
            assert!(!control.metadata.contains_key(key), "{key}");
        }
        assert!(
            config
                .decision_receipt(
                    &session.id,
                    &request.request_id,
                    &request.request_generation
                )
                .is_none(),
            "a failed response must leave the decision available"
        );
        assert!(config.temporary_grants().is_empty());
        drop(config);
        state.shutdown().await;
        drop(state);

        let reopened = decision_test_host(dir.path()).await;
        let mut deny = decision.clone();
        deny.decision = PermissionDecisionKind::DenyOnce;
        reopened
            .session_store
            .interrupt_full_save_at_main_for_test(&session.id, true);
        let response = submit_permission_decision(
            reopened.clone(),
            web::Path::from(session.id.clone()),
            web::Json(deny.clone()),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let answered = reopened
            .storage
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert!(answered.pending_question.is_none());
        let receipt = super::super::pending::persisted_permission_decision_receipt(
            &answered,
            &request.request_id,
        )
        .unwrap();
        assert_eq!(receipt.decision, deny);
        assert!(answered.messages.last().unwrap().content.contains("Deny"));
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["receipt"], serde_json::to_value(&receipt).unwrap());
        assert_eq!(body["auto_resume_status"], "started");
        let question = super::super::pending::get_pending_question(
            reopened.clone(),
            web::Path::from(session.id.clone()),
        )
        .await
        .unwrap();
        let question = actix_web::body::to_bytes(question.into_body())
            .await
            .unwrap();
        let question: serde_json::Value = serde_json::from_slice(&question).unwrap();
        assert_eq!(question["has_pending_question"], false);
        let response = submit_permission_decision(
            reopened.clone(),
            web::Path::from(session.id.clone()),
            web::Json(deny.clone()),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["replayed"], true);
        assert_eq!(body["receipt"], serde_json::to_value(&receipt).unwrap());
        reopened.shutdown().await;
        drop(reopened);

        let reopened = decision_test_host(dir.path()).await;
        let response = submit_permission_decision(
            reopened.clone(),
            web::Path::from(session.id.clone()),
            web::Json(deny),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["replayed"], true);
        assert_eq!(body["receipt"], serde_json::to_value(receipt).unwrap());
        let conflicting = submit_permission_decision(
            reopened.clone(),
            web::Path::from(session.id),
            web::Json(decision),
        )
        .await
        .unwrap();
        assert_eq!(conflicting.status(), actix_web::http::StatusCode::CONFLICT);
        reopened.shutdown().await;
    }

    #[actix_web::test]
    async fn direct_typed_decision_recovers_durable_request_after_map_loss() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = decision_test_host(dir.path()).await;
        let session_id = "permission-direct-after-map-loss";
        let request_id = "permission-request-durable";
        let request = PermissionRequest {
            request_id: request_id.to_string(),
            request_generation: format!("generation-{request_id}"),
            session_id: session_id.to_string(),
            workspace_path: Some("/workspace".to_string()),
            tool_name: "Bash".to_string(),
            permission_type: PermissionType::ExecuteCommand,
            resource: "cargo test".to_string(),
            operation_summary: "Run cargo test".to_string(),
            risk_level: RiskLevel::High,
            reason_code: PermissionReasonCode::RiskThreshold,
            effective_mode: PermissionMode::Default,
            bypass_requested: false,
            auto_approve_requested: false,
            policy_revision: 0,
            matched_rule: None,
            allowed_decisions: vec![
                PermissionDecisionKind::AllowOnce,
                PermissionDecisionKind::DenyOnce,
            ],
            suggested_matchers: vec![PermissionMatcher {
                id: "exact_resource".to_string(),
                kind: PermissionMatcherKind::ExactResource,
                value: "cargo test".to_string(),
            }],
        };
        let mut session = Session::new(session_id, "test-model");
        session.messages.push(Message::tool_result(
            request_id,
            serde_json::json!({
                "status": "awaiting_permission_approval",
                "permission_request": request,
            })
            .to_string(),
        ));
        session.set_pending_question_with_source(
            request_id.to_string(),
            "Bash".to_string(),
            "Allow cargo test?".to_string(),
            vec!["Approve".to_string(), "Deny".to_string()],
            false,
            PendingQuestionSource::PauseTool,
        );
        state.save_and_cache_session(&mut session).await;
        let config = state
            .permission_checker
            .permission_config()
            .expect("typed permission config");
        assert!(config.pending_request(session_id, request_id).is_none());

        let decision = PermissionDecision {
            request_id: request_id.to_string(),
            request_generation: format!("generation-{request_id}"),
            decision: PermissionDecisionKind::DenyOnce,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        };
        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(decision.clone()),
        )
        .await
        .expect("typed decision response");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        assert!(config
            .decision_receipt(session_id, request_id, &format!("generation-{request_id}"))
            .is_some());
        drop(config);
        drop(state);

        let restarted = decision_test_host(dir.path()).await;
        let response = submit_permission_decision(
            restarted,
            web::Path::from(session_id.to_string()),
            web::Json(decision),
        )
        .await
        .expect("non-durable decision receipt survives restart");
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("response JSON");
        assert_eq!(body["replayed"], true);
        assert!(body.get("resume").is_none_or(|resume| {
            matches!(
                resume["auto_resume_status"].as_str(),
                Some("started" | "already_running")
            )
        }));
    }

    #[actix_web::test]
    async fn stale_policy_contract_refreshes_then_retry_uses_current_revision() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = web::Data::new(
            AppState::new(dir.path().to_path_buf())
                .await
                .expect("app state"),
        );
        let session_id = "permission-stale-policy-refresh";
        let request_id = "permission-stale-request";
        let request = test_permission_request(
            session_id,
            request_id,
            0,
            PermissionRequest::ordinary_decisions(true),
        );
        let mut session = parked_permission_session(&request);
        state.save_and_cache_session(&mut session).await;
        let config = state
            .permission_checker
            .permission_config()
            .expect("typed permission config");
        config.register_pending_request(request);

        let mut candidate = state.permission_section.snapshot().data.as_ref().clone();
        candidate.durable_rules.push(unrelated_rule());
        state
            .permission_section
            .commit(0, candidate)
            .expect("advance policy revision");
        let current = state.permission_section.snapshot();
        config.publish_persistent_policy(current.revision, current.data.as_ref());
        assert_eq!(current.revision, 1);

        let stale_decision = PermissionDecision {
            request_id: request_id.to_string(),
            request_generation: format!("generation-{request_id}"),
            decision: PermissionDecisionKind::AllowWorkspace,
            // Omitting the matcher is a valid request for the conservative
            // exact_resource default; persistence canonicalizes it before the
            // receipt is written.
            matcher_id: None,
            expected_policy_revision: Some(0),
            confirm_global: false,
        };
        let error = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(stale_decision.clone()),
        )
        .await
        .expect_err("stale contract must conflict");
        assert!(matches!(
            error,
            AppError::ConfigConflict {
                expected: 0,
                actual: 1
            }
        ));
        let refreshed = config
            .pending_request(session_id, request_id)
            .expect("pending request was safely re-evaluated");
        assert_eq!(refreshed.policy_revision, 1);
        assert!(refreshed
            .allowed_decisions
            .contains(&PermissionDecisionKind::AllowWorkspace));

        let mut retry = stale_decision;
        retry.expected_policy_revision = Some(1);
        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(retry),
        )
        .await
        .expect("retry at refreshed revision");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        assert_eq!(state.permission_section.snapshot().revision, 2);
        let durable = state
            .storage
            .load_session(session_id)
            .await
            .expect("durable load")
            .expect("durable session");
        assert!(durable.pending_question.is_none());
    }

    #[actix_web::test]
    async fn stale_contract_narrows_to_explicit_deny_choices_when_policy_now_denies() {
        let dir = tempfile::tempdir().expect("temp dir");
        let state = decision_test_host(dir.path()).await;
        let session_id = "permission-stale-deny";
        let request_id = "permission-stale-deny-request";
        let request = test_permission_request(
            session_id,
            request_id,
            0,
            PermissionRequest::ordinary_decisions(true),
        );
        let mut session = parked_permission_session(&request);
        state.save_and_cache_session(&mut session).await;

        let mut candidate = state.permission_section.snapshot().data.as_ref().clone();
        candidate.durable_rules.push(matching_deny_rule());
        state
            .permission_section
            .commit(0, candidate)
            .expect("commit newer deny policy");
        let snapshot = state.permission_section.snapshot();
        state
            .permission_checker
            .permission_config()
            .expect("permission config")
            .publish_persistent_policy(snapshot.revision, snapshot.data.as_ref());

        let response = super::super::pending::get_pending_question(
            state.clone(),
            web::Path::from(session_id.to_string()),
        )
        .await
        .expect("refresh pending question");
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("response JSON");
        assert_eq!(body["permission_request"]["policy_revision"], 1);
        assert_eq!(
            body["permission_request"]["allowed_decisions"],
            serde_json::json!(["deny_once", "deny_session"])
        );
        assert!(state
            .load_session(session_id)
            .await
            .expect("session remains parked")
            .pending_question
            .is_some());

        let error = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(PermissionDecision {
                request_id: request_id.to_string(),
                request_generation: format!("generation-{request_id}"),
                decision: PermissionDecisionKind::AllowOnce,
                matcher_id: None,
                expected_policy_revision: Some(1),
                confirm_global: false,
            }),
        )
        .await
        .expect_err("new deny policy cannot be overridden by the stale prompt");
        assert!(matches!(error, AppError::Forbidden(_)));

        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(PermissionDecision {
                request_id: request_id.to_string(),
                request_generation: format!("generation-{request_id}"),
                decision: PermissionDecisionKind::DenyOnce,
                matcher_id: None,
                expected_policy_revision: Some(1),
                confirm_global: false,
            }),
        )
        .await
        .expect("explicit denial resolves the parked request");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        assert!(state
            .load_session(session_id)
            .await
            .expect("session remains")
            .pending_question
            .is_none());
    }

    #[actix_web::test]
    async fn durable_rule_recovers_crash_boundaries_and_rejects_changed_decision() {
        let dir = tempfile::tempdir().expect("temp dir");
        let session_id = "permission-durable-crash-recovery";
        let request_id = "permission-durable-crash-request";
        let request = test_permission_request(
            session_id,
            request_id,
            0,
            PermissionRequest::ordinary_decisions(true),
        );
        let decision = PermissionDecision {
            request_id: request_id.to_string(),
            request_generation: format!("generation-{request_id}"),
            decision: PermissionDecisionKind::AllowWorkspace,
            // A legal omitted matcher must canonicalize to exact_resource
            // before the durable receipt is reconstructed after restart.
            matcher_id: None,
            // The request was issued at revision 0, then safely refreshed at
            // revision 1 before this durable decision committed.
            expected_policy_revision: Some(1),
            confirm_global: false,
        };

        // Simulate a crash after the durable rule commit but before the
        // process-local receipt or pending response was recorded.
        {
            let state = web::Data::new(
                AppState::new(dir.path().to_path_buf())
                    .await
                    .expect("initial app state"),
            );
            let mut session = parked_permission_session(&request);
            state.save_and_cache_session(&mut session).await;
            let mut candidate = state.permission_section.snapshot().data.as_ref().clone();
            candidate.durable_rules.push(unrelated_rule());
            state
                .permission_section
                .commit(0, candidate)
                .expect("advance policy before remembered decision");
            let mut candidate = state.permission_section.snapshot().data.as_ref().clone();
            candidate.durable_rules.push(
                durable_rule_for_decision(&request, &decision)
                    .expect("valid remembered rule")
                    .expect("durable decision"),
            );
            state
                .permission_section
                .commit(1, candidate)
                .expect("commit remembered rule");
        }

        let state = web::Data::new(
            AppState::new(dir.path().to_path_buf())
                .await
                .expect("restarted app state"),
        );
        assert!(state
            .permission_checker
            .permission_config()
            .expect("permission config")
            .decision_receipt(session_id, request_id, &format!("generation-{request_id}"),)
            .is_none());

        let conflict = PermissionDecision {
            request_id: request_id.to_string(),
            request_generation: format!("generation-{request_id}"),
            decision: PermissionDecisionKind::DenyOnce,
            matcher_id: None,
            expected_policy_revision: None,
            confirm_global: false,
        };
        let conflict_response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(conflict),
        )
        .await
        .expect("committed durable decision conflict is recoverable");
        assert_eq!(
            conflict_response.status(),
            actix_web::http::StatusCode::CONFLICT
        );
        let conflict_body = actix_web::body::to_bytes(conflict_response.into_body())
            .await
            .expect("conflict body");
        let conflict_body: serde_json::Value =
            serde_json::from_slice(&conflict_body).expect("conflict JSON");
        assert_eq!(
            conflict_body["conflict"],
            "permission_decision_already_resolved"
        );
        assert!(state
            .load_session(session_id)
            .await
            .expect("session remains")
            .pending_question
            .is_some());

        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(decision.clone()),
        )
        .await
        .expect("exact durable replay resumes pending request");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("response JSON");
        assert_eq!(body["replayed"], true);
        assert_eq!(state.permission_section.snapshot().revision, 2);

        let mut semantic_replay = decision.clone();
        semantic_replay.expected_policy_revision = Some(999);
        let response = submit_permission_decision(
            state.clone(),
            web::Path::from(session_id.to_string()),
            web::Json(semantic_replay),
        )
        .await
        .expect("post-commit CAS token is not part of receipt semantics");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);

        // The completed response now owns an immutable session-qualified
        // receipt. Removing the user-managed remembered rule must not erase
        // replay idempotency after another restart.
        let mut candidate = state.permission_section.snapshot().data.as_ref().clone();
        candidate
            .durable_rules
            .retain(|rule| !rule.id.starts_with("remembered:workspace:"));
        state
            .permission_section
            .commit(2, candidate)
            .expect("remove remembered user rule after completion");
        drop(state);

        // The consumed tool result retains the typed request and exact receipt
        // in non-visible metadata, so a second restart can acknowledge replay
        // without the editable rule or another successor.
        let restarted = web::Data::new(
            AppState::new(dir.path().to_path_buf())
                .await
                .expect("second restarted app state"),
        );
        let mut persisted_semantic_replay = decision;
        persisted_semantic_replay.expected_policy_revision = Some(1_000);
        let response = submit_permission_decision(
            restarted,
            web::Path::from(session_id.to_string()),
            web::Json(persisted_semantic_replay),
        )
        .await
        .expect("completed durable replay is recoverable");
        assert_eq!(response.status(), actix_web::http::StatusCode::OK);
        let body = actix_web::body::to_bytes(response.into_body())
            .await
            .expect("response body");
        let body: serde_json::Value = serde_json::from_slice(&body).expect("response JSON");
        assert_eq!(body["replayed"], true);
        assert!(body.get("resume").is_none());
    }
}
