//! Authenticated transport admission; client references never select a role.
use crate::error::ResponseResult;
use bamboo_domain::JsonFields;

use super::{ChatRequest, SessionCreateOperationRecord};
use crate::{app_state::AppState, handlers::agent::tickets, handlers::owner_access::require_owner};
use actix_web::{http::StatusCode, HttpRequest, HttpResponse, ResponseError};
use bamboo_domain::{
    RootChatModePrecondition, Session, SessionActivationPolicy, SessionInboxError,
    SessionInboxReceipt, SessionMessageEnvelope, SessionMessageId,
};
use bamboo_engine::execution::{
    reserve_session_execution, SessionExecutionReservation, SessionExecutionReserveOutcome,
};
use bamboo_engine::ticket_worker_plan::tickets::{
    HumanIngressRecord, Principal, VerifiedUserIngress,
};
use bamboo_engine::{SessionMessengerAdmission, SessionMessengerError};
use chrono::{DateTime, Utc};

fn error(status: StatusCode, reason: impl ToString) -> HttpResponse {
    crate::error::json_error(status, reason.to_string())
}

pub(super) fn has_input_references(request: &ChatRequest) -> bool {
    request.message_id.is_some()
        || request.thread_id.is_some()
        || request.in_reply_to.is_some()
        || request.correlation_id.is_some()
}

pub(super) fn root_chat_mode_conflict(session_id: &str) -> HttpResponse {
    HttpResponse::Conflict().json(crate::error::api_error_body!(
        "root_chat_mode_conflict",
        "The Root mode or lifetime changed before chat admission",
        "session_id": session_id,
    ))
}

pub(super) enum ChatInputCommitError {
    RootChatModeConflict,
    Other(String),
}

impl ChatInputCommitError {
    pub(super) fn response(self, id: &str, default_status: StatusCode) -> HttpResponse {
        match self {
            Self::RootChatModeConflict => root_chat_mode_conflict(id),
            Self::Other(reason) => error(default_status, reason),
        }
    }
}

pub(super) async fn admit_chat_input(
    state: &AppState,
    envelope: SessionMessageEnvelope,
    policy: SessionActivationPolicy,
    mode: Option<&RootChatModePrecondition>,
) -> Result<SessionMessengerAdmission, ChatInputCommitError> {
    let result = match mode {
        Some(mode) => {
            state
                .session_messenger
                .admit_with_root_chat_mode(envelope, policy, mode)
                .await
        }
        None => {
            state
                .session_messenger
                .admit_with_activation_intent(envelope, policy, None)
                .await
        }
    };
    result.map_err(|error| match error {
        SessionMessengerError::Inbox(SessionInboxError::RootChatModeConflict) => {
            ChatInputCommitError::RootChatModeConflict
        }
        other => ChatInputCommitError::Other(other.to_string()),
    })
}

pub(super) async fn root_chat_mode_changed(
    state: &AppState,
    id: &str,
    expected: Option<&RootChatModePrecondition>,
) -> bool {
    let Some(expected) = expected else {
        return false;
    };
    state
        .storage
        .load_root_authority(id)
        .await
        .is_ok_and(|current| {
            current
                .as_ref()
                .is_none_or(|session| !expected.matches_publication(session))
        })
}

pub(super) async fn persist_before_chat_input(
    state: &AppState,
    session: &Session,
    mode: Option<&RootChatModePrecondition>,
) -> Result<(), ChatInputCommitError> {
    if let Err(error) = super::persist_and_cache_session_locked(state, session).await {
        if root_chat_mode_changed(state, &session.id, mode).await {
            return Err(ChatInputCommitError::RootChatModeConflict);
        }
        return Err(ChatInputCommitError::Other(error.to_string()));
    }
    Ok(())
}

pub(super) fn validate_skill_request(request: &ChatRequest) -> ResponseResult<()> {
    if let Some(selection) = &request.workflow_selection {
        bamboo_domain::SessionSkillSelection::validate_borrowed(
            &selection.id, selection.source.as_str(), selection.revision, &selection.args,
        ).map_err(|_| error(StatusCode::BAD_REQUEST,
            "Invalid Skill request: canonical id (1..256 bytes), known source, nonzero revision; args limit 64 container levels, 8192 nodes and 8192 JSON bytes"))?;
    }
    Ok(())
}

pub(super) fn skill_request(
    request: &ChatRequest,
) -> ResponseResult<Option<bamboo_domain::SessionSkillRequest>> {
    validate_skill_request(request)?;
    let Some(selection) = &request.workflow_selection else {
        return Ok(None);
    };
    let data = bamboo_domain::SessionSkillRequest {
        selections: vec![bamboo_domain::SessionSkillSelection {
            id: selection.id.clone(),
            source: selection.source.as_str().to_owned(),
            revision: selection.revision,
            args: selection.args.clone(),
        }],
        mode: None,
    };
    data.validate().map_err(|_| {
        error(
            StatusCode::BAD_REQUEST,
            "Invalid bounded Skill request data",
        )
    })?;
    Ok(Some(data))
}

#[derive(Clone, Copy)]
enum Attachments {
    Persist,
    ReferenceOnly,
}

async fn construct_user_envelope(
    state: &AppState,
    session: &Session,
    request: &ChatRequest,
    effective_message: &str,
    queued_delegation: Option<bool>,
    attachments: Attachments,
) -> ResponseResult<SessionMessageEnvelope> {
    let skill_request = skill_request(request)?;
    let mut envelope = SessionMessageEnvelope::user_input(&session.id, effective_message);
    if let Some(id) = &request.message_id {
        envelope.id =
            SessionMessageId::parse(id.clone()).map_err(|e| error(StatusCode::BAD_REQUEST, e))?;
    }
    envelope.thread_id = request.thread_id.clone();
    envelope.in_reply_to = request
        .in_reply_to
        .as_ref()
        .map(|id| SessionMessageId::parse(id.clone()))
        .transpose()
        .map_err(|e| error(StatusCode::BAD_REQUEST, e))?;
    envelope.correlation_id = request.correlation_id.clone();
    if let Some(images) = request.images.as_ref().filter(|v| !v.is_empty()) {
        if images.len() > 16 {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "A message supports up to 16 images",
            )
            .into());
        }
        let mut parts = vec![bamboo_domain::MessagePart::Text {
            text: effective_message.into(),
        }];
        for image in images {
            let store = &state.session_store;
            let mime = image.mime_type.as_deref();
            let url = match attachments {
                Attachments::Persist => store
                    .write_image_attachment_deduplicated(session, &image.base64, mime)
                    .await
                    .map(|(_, url)| url),
                Attachments::ReferenceOnly => {
                    store.deduplicated_image_url(session, &image.base64, mime)
                }
            }
            .map_err(|e| error(StatusCode::BAD_REQUEST, e))?;
            parts.push(bamboo_domain::MessagePart::ImageUrl {
                image_url: bamboo_domain::ImageUrlRef { url, detail: None },
            });
        }
        envelope.body =
            bamboo_domain::SessionMessageBody::Content(bamboo_domain::SessionMessageContent {
                text: effective_message.into(),
                parts,
                skill_request: None,
                root_orchestration_prompt: None,
                goal_tasks: None,
            });
    }
    if let bamboo_domain::SessionMessageBody::Content(content) = &mut envelope.body {
        content.skill_request = skill_request;
        content.root_orchestration_prompt = queued_delegation;
    }
    envelope
        .validate()
        .map_err(|e| error(StatusCode::BAD_REQUEST, e))?;
    Ok(envelope)
}

pub(super) fn task_retry_conflict() -> HttpResponse {
    error(
        StatusCode::CONFLICT,
        "Task or session changed before retry admission",
    )
}

/// Keep the user prompt hooks, normal chat receipt and exact activation
/// selection. An approved retry may never fall back to unguarded chat.
pub(super) async fn queue_task_retry(
    state: &AppState,
    session: &Session,
    request: &ChatRequest,
    effective_message: &str,
    http: &HttpRequest,
    retry: &bamboo_domain::TaskRequestGuard,
) -> ResponseResult<Option<SessionInboxReceipt>> {
    require_owner(state, http)
        .await
        .map_err(|e| e.error_response())?;
    let envelope = construct_user_envelope(
        state,
        session,
        request,
        effective_message,
        None,
        Attachments::Persist,
    )
    .await?;
    match state
        .session_messenger
        .admit_task_retry(envelope, retry)
        .await
    {
        Ok(receipt) => Ok(Some(receipt.delivery)),
        Err(SessionMessengerError::Inbox(SessionInboxError::RootChatModeConflict)) => {
            Err(task_retry_conflict().into())
        }
        Err(_) => Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Task retry admission unavailable",
        )
        .into()),
    }
}

pub(super) async fn replay_team_input(
    state: &AppState,
    session: &Session,
    request: &ChatRequest,
    http: &HttpRequest,
) -> ResponseResult<Option<SessionInboxReceipt>> {
    let Some(id) = &request.message_id else {
        return Ok(None);
    };
    let id = SessionMessageId::parse(id.clone()).map_err(|e| error(StatusCode::BAD_REQUEST, e))?;
    if !state
        .session_inbox
        .was_admitted(&session.id, &id)
        .await
        .map_err(|e| error(StatusCode::SERVICE_UNAVAILABLE, e))?
    {
        return Ok(None);
    }
    // A retry can only prove an existing receipt. Never dispatch submit
    // hooks or write attachments again. If hooks transformed the original
    // prompt, the raw input cannot prove that receipt and must fail closed.
    require_owner(state, http)
        .await
        .map_err(|e| e.error_response())?;
    let envelope = construct_user_envelope(
        state,
        session,
        request,
        &request.message,
        request.root_orchestration_prompt,
        Attachments::ReferenceOnly,
    )
    .await?;
    let admission = admit_chat_input(
        state,
        envelope,
        SessionActivationPolicy::InterruptSpecificWait,
        request.expected_root_mode.as_ref(),
    )
    .await
    .map_err(|e| e.response(&session.id, StatusCode::SERVICE_UNAVAILABLE))?;
    Ok(Some(admission.delivery))
}

pub(super) async fn queue(
    state: &AppState,
    session: &Session,
    request: &ChatRequest,
    effective_message: &str,
    http: &HttpRequest,
    first_chat: Option<&mut SessionCreateOperationRecord>,
    queued_delegation: Option<bool>,
) -> ResponseResult<Option<SessionInboxReceipt>> {
    let bound_work_scope = state.tickets.is_chat_ingress_target(&session.id).await;
    // Work authority is narrower than the Supervisor's Session-management
    // role. An opened Work store must not make a plain Standard turn require
    // Ultra. Stable message_id is delivery identity, not a Work reference.
    let plain_standard = if bound_work_scope
        && [
            &request.thread_id,
            &request.in_reply_to,
            &request.correlation_id,
        ]
        .into_iter()
        .all(Option::is_none)
    {
        let current = state
            .storage
            .load_root_authority(&session.id)
            .await
            .map_err(|_| {
                error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Canonical Supervisor authority unavailable",
                )
            })?;
        if request.expected_root_mode.as_ref().is_some_and(|mode| {
            current
                .as_ref()
                .is_none_or(|root| !mode.matches_session(root))
        }) {
            return Err(root_chat_mode_conflict(&session.id).into());
        }
        let current = current.ok_or_else(|| {
            error(
                StatusCode::CONFLICT,
                "Supervisor disappeared before chat admission",
            )
        })?;
        if let Some(response) =
            crate::handlers::agent::sessions::SessionSummary::execution_conflict(&current)
        {
            return Err(response.into());
        }
        if current.created_at != session.created_at
            || current.authority_identity != session.authority_identity
            || current.root_tool_authority_revision != session.root_tool_authority_revision
            || current.root_mode_transition_epoch != session.root_mode_transition_epoch
            || current.root_orchestration_only_enabled()
                != session.root_orchestration_only_enabled()
        {
            return Err(error(
                StatusCode::CONFLICT,
                "Supervisor control state changed before chat admission",
            )
            .into());
        }
        current.supervisor_incarnation_id().is_some() && !current.root_orchestration_only_enabled()
    } else {
        false
    };
    let ticket = bound_work_scope && !plain_standard;
    if ticket && request.expected_root_mode.is_some() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Expected Root mode is supported for ordinary chat input",
        )
        .into());
    }
    if !ticket && !plain_standard && !has_input_references(request) {
        return Ok(None);
    }
    let owner = require_owner(state, http)
        .await
        .map_err(|e| e.error_response())?;
    if [
        &request.thread_id,
        &request.in_reply_to,
        &request.correlation_id,
    ]
    .into_iter()
    .flatten()
    .any(|s| s.is_empty() || s.len() > 128)
        || request
            .correlation_id
            .as_deref()
            .is_some_and(|s| s.starts_with("session-guidance") || s.starts_with("child_completion"))
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Invalid message references; tracing cannot select Runtime activation policy",
        )
        .into());
    }
    if ticket && (request.message.is_empty() || request.message.len() > 32768) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Ticket Human input requires 1..32768 UTF-8 bytes",
        )
        .into());
    }
    if queued_delegation.is_some()
        && (bound_work_scope || !session.accepts_queued_root_delegation())
    {
        return Err(root_chat_mode_conflict(&session.id).into());
    }
    let mut envelope = construct_user_envelope(
        state,
        session,
        request,
        effective_message,
        queued_delegation,
        Attachments::Persist,
    )
    .await?;
    if let Some(admission) = first_chat.as_ref().and_then(|op| op.first_chat.as_ref()) {
        envelope.id = admission.input_id.clone();
    }
    super::first_admission::bind_input(state, first_chat, &envelope).await?;
    // A new ordinary session needs a canonical address before delivery. This
    // contains no User turn or live workflow pin; the final chat checkpoint
    // remains responsible for those. A failed delivery can retry the same ID.
    if request.expected_root_mode.is_none()
        && state
            .persistence
            .storage()
            .load_session(&session.id)
            .await
            .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?
            .is_none()
    {
        state
            .persistence
            .storage()
            .save_session(session)
            .await
            .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    }
    if ticket {
        let principal = tickets::owner_principal(owner);
        let Principal::User { user_id } = &principal else {
            unreachable!("verified owner")
        };
        let (service, authority) = state
            .tickets
            .authority(principal.clone())
            .await
            .map_err(|e| tickets::TicketHttpError::from(e).error_response())?;
        let snapshot = service
            .published()
            .map_err(|e| tickets::TicketHttpError::from(e).error_response())?
            .1;
        // The session persistence guard serializes authenticated HTTP ingress.
        // Ticket ingress order and Inbox delivery generation are independent
        // axes. Persist the Human intent first, so an Inbox/Host crash cannot
        // discard its source or let a later message overtake an unrecorded one.
        let source_ingress_seq = snapshot
            .resolutions
            .get(envelope.id.as_str())
            .and_then(|r| r.ingress.as_ref())
            .map(|r| r.source_ingress_seq)
            .unwrap_or_else(|| {
                snapshot
                    .resolutions
                    .values()
                    .filter_map(|r| r.ingress.as_ref())
                    .map(|r| r.source_ingress_seq)
                    .max()
                    .unwrap_or(0)
                    + 1
            });
        let ingress = VerifiedUserIngress::from_verified_host(
            envelope.id.to_string(),
            HumanIngressRecord {
                user_id: user_id.clone(),
                source_ingress_seq,
                text: request.message.clone(),
                thread_id: envelope.thread_id.clone(),
                in_reply_to: envelope.in_reply_to.as_ref().map(ToString::to_string),
                correlation_id: envelope.correlation_id.clone(),
            },
        )
        .map_err(|e| tickets::TicketHttpError::from(e).error_response())?;
        service
            .register_user_ingress(&authority, &ingress)
            .map_err(|e| tickets::TicketHttpError::from(e).error_response())?;
    }
    let policy = if plain_standard {
        SessionActivationPolicy::RespectSpecificWait
    } else {
        SessionActivationPolicy::InterruptSpecificWait
    };
    let receipt = admit_chat_input(state, envelope, policy, request.expected_root_mode.as_ref())
        .await
        .map_err(|e| e.response(&session.id, StatusCode::SERVICE_UNAVAILABLE))?
        .delivery;
    #[cfg(test)]
    if request.expected_root_mode.is_some() {
        wait_native_post_save(&session.id).await;
    }
    // The existing SDK admits this exact durable envelope at its safe boundary
    // and emits MessageAppended. Do not append a second HTTP-owned User turn.
    Ok(Some(receipt))
}

/// Only this invocation's checked admission supplies input data and title work.
#[derive(Default)]
pub(crate) struct ExecuteAdmission {
    pub inputs: Option<bamboo_engine::config::UntrustedExecutionInputs>,
    pub generate_title: bool,
    /// Native route data only; the genuine reservation supplies run authority.
    pub native_main: bool,
    /// Opt-in retry has no authoritative new input or scoped continuation.
    pub retry_unprepared: bool,
    /// Proven only by this call's fresh owned Inbox checkpoint and ACK.
    pub fresh_sync: Option<crate::app_state::fresh_sync::FreshSyncWitness>,
}

pub(crate) enum HttpExecuteAdmission {
    Checked(Box<ExecuteAdmission>),
    RootReservationChanged { session_created_at: DateTime<Utc> },
}

// Selection is not admission: only the HTTP owner can retain a newly acquired
// reservation through Ready or awaited non-spawn cleanup.
enum ExecuteAdmissionCheck {
    Checked(Box<ExecuteAdmission>),
    NeedsRootReservation {
        session_created_at: DateTime<Utc>,
    },
    RootChatModeConflict {
        session_id: String,
        receipt: SessionInboxReceipt,
    },
}

impl ExecuteAdmissionCheck {
    fn into_admission(self) -> ResponseResult<Box<ExecuteAdmission>> {
        match self {
            Self::Checked(admission) => Ok(admission),
            Self::NeedsRootReservation { .. } => Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Root admission requires an execution reservation; retry execute",
            )
            .into()),
            Self::RootChatModeConflict {
                session_id,
                receipt,
            } => Err(HttpResponse::Conflict()
                .json(crate::error::api_error_body!(
                    "root_chat_mode_conflict",
                    "The Root mode changed before the queued chat entered execution",
                    "session_id": session_id,
                    "message_id": receipt.id,
                    "ingress_seq": receipt.generation,
                ))
                .into()),
        }
    }
}

#[cfg(test)]
pub(crate) async fn admit_for_execute(
    state: &AppState,
    id: &str,
) -> ResponseResult<Option<bamboo_engine::config::UntrustedExecutionInputs>> {
    state
        .admit_chat_for_execute(id)
        .await
        .map(|admission| admission.inputs)
}

#[cfg(test)]
impl AppState {
    /// Keep the existing runner/startup owner and SDK checkpoint/ACK boundary.
    pub(crate) async fn admit_chat_for_execute(
        &self,
        id: &str,
    ) -> ResponseResult<ExecuteAdmission> {
        self.admit_chat_for_execute_with_reservation(id, None).await
    }

    pub(crate) async fn admit_chat_for_execute_with_reservation(
        &self,
        id: &str,
        reservation: Option<&SessionExecutionReservation>,
    ) -> ResponseResult<ExecuteAdmission> {
        self.check_chat_for_execute(id, reservation, false, false)
            .await?
            .into_admission()
            .map(|admission| *admission)
    }
}

impl AppState {
    /// Ordinary Roots must own their exact Actor writer before Inbox
    /// admission. Inspection only selects an attempt; the existing reservation
    /// protocol remains authoritative if another execution wins the race.
    pub(crate) async fn reserve_root_chat_for_execute(
        &self,
        id: &str,
    ) -> ResponseResult<Option<SessionExecutionReservation>> {
        if self
            .agent_runners
            .read()
            .await
            .get(id)
            .is_some_and(|runner| {
                matches!(
                    runner.status,
                    crate::app_state::AgentStatus::Pending | crate::app_state::AgentStatus::Running
                )
            })
        {
            return Ok(None);
        }
        let Some(session) = self
            .storage
            .load_session(id)
            .await
            .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Ok(None);
        };
        if !crate::skill_runtime::registered_main(&session)
            || !self
                .session_inbox
                .inspect(id)
                .await
                .map_err(|e| error(StatusCode::SERVICE_UNAVAILABLE, e))?
                .activation_pending()
        {
            return Ok(None);
        }
        let sender = self.get_session_event_sender(id).await;
        let mut reservation = match reserve_session_execution(
            &self.agent,
            &self.agent_runners,
            &self.session_event_senders,
            id,
            &sender,
        )
        .await
        {
            SessionExecutionReserveOutcome::Reserved(reservation) => reservation,
            SessionExecutionReserveOutcome::AlreadyRunning { .. } => return Ok(None),
        };
        if let Err(e) = reservation.bind_root_actor(&self.agent, &session).await {
            reservation.abandon().await;
            return Err(error(StatusCode::CONFLICT, e).into());
        }
        Ok(Some(reservation))
    }

    pub(crate) async fn admit_chat_for_execute_with_http_reservation(
        &self,
        id: &str,
        reservation: &mut Option<SessionExecutionReservation>,
        protect_failed_user: bool,
    ) -> ResponseResult<HttpExecuteAdmission> {
        // The admission snapshot and its storage futures are large on the
        // HTTP worker's bounded stack.
        let check = async |owner: Option<&SessionExecutionReservation>| {
            Box::pin(self.check_chat_for_execute(id, owner, true, protect_failed_user)).await
        };
        let mut checked = check(reservation.as_ref()).await?;
        if let ExecuteAdmissionCheck::NeedsRootReservation { session_created_at } = checked {
            #[cfg(test)]
            self.before_http_root_reservation_retry_for_test(id).await;
            *reservation = self.reserve_root_chat_for_execute(id).await?;
            if reservation.is_none() {
                return Ok(HttpExecuteAdmission::RootReservationChanged { session_created_at });
            }
            checked = check(reservation.as_ref()).await?;
        }
        if matches!(checked, ExecuteAdmissionCheck::RootChatModeConflict { .. }) {
            if let Some(owner) = reservation.as_mut() {
                owner.finish_mode_rejected_root_admission().await;
            }
        }
        checked.into_admission().map(HttpExecuteAdmission::Checked)
    }

    async fn check_chat_for_execute(
        &self,
        id: &str,
        reservation: Option<&SessionExecutionReservation>,
        require_root_owner: bool,
        protect_failed_user: bool,
    ) -> ResponseResult<ExecuteAdmissionCheck> {
        if require_root_owner && reservation.is_none() {
            // This observation only decides whether to acquire a Root owner.
            // The bound attempt reads and checks the durable input again.
            if !runner_allows_chat_admission(&*self.agent_runners.read().await, id, None)? {
                return Ok(ExecuteAdmissionCheck::Checked(Box::default()));
            }
            let Some(session) = self
                .storage
                .load_session(id)
                .await
                .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?
            else {
                return Ok(ExecuteAdmissionCheck::Checked(Box::default()));
            };
            if crate::skill_runtime::registered_main(&session)
                && chat_input_pending(
                    self,
                    id,
                    session.metadata.contains_key("chat.queued_ingress.v1"),
                )
                .await?
            {
                return Ok(ExecuteAdmissionCheck::NeedsRootReservation {
                    session_created_at: session.created_at,
                });
            }
        }
        let runners = self.agent_runners.read().await;
        if !runner_allows_chat_admission(&runners, id, reservation)? {
            return Ok(ExecuteAdmissionCheck::Checked(Box::default()));
        }
        // A bound admission already holds the exact Root writer and Inbox
        // receipt. Legacy admission still pins its idle runner observation,
        // including when it reads the inputs it might mutate.
        let _legacy_guard = if reservation.is_none() {
            Some(runners)
        } else {
            drop(runners);
            None
        };
        let selected = reservation
            .and_then(|r| r.execution_persistence())
            .and_then(|p| p.root_inbox_receipt().cloned());
        let Some(mut session) = self
            .storage
            .load_session(id)
            .await
            .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?
        else {
            return Ok(ExecuteAdmissionCheck::Checked(Box::default()));
        };
        // A User at the history tail alone does not prove that this request
        // owns new work: the previous run may have already consumed it, or its
        // old status may be absent. Only a newly checkpointed inbox input can
        // authorize this opt-in execution until a fenced handoff exists.
        let unproven_user_tail = protect_failed_user
            && session
                .messages
                .last()
                .is_some_and(|message| message.role == bamboo_agent_core::Role::User);
        let queued_id = session.metadata.get("chat.queued_ingress.v1").cloned();
        if selected.is_some()
            && (queued_id.is_some()
                || !crate::skill_runtime::registered_main(&session)
                || session.pending_injected_messages().is_some()
                || session
                    .agent_runtime_state
                    .as_ref()
                    .is_some_and(|s| s.waiting_for_children.is_some() || s.has_background_wait()))
        {
            return Err(error(
                StatusCode::CONFLICT,
                "Selected Root input context changed before admission",
            )
            .into());
        }
        let pending = chat_input_pending(self, id, queued_id.is_some()).await?;
        if pending
            && require_root_owner
            && reservation.is_none()
            && crate::skill_runtime::registered_main(&session)
        {
            return Ok(ExecuteAdmissionCheck::NeedsRootReservation {
                session_created_at: session.created_at,
            });
        }

        if reservation.is_some() {
            runner_allows_chat_admission(&*self.agent_runners.read().await, id, reservation)?;
        }
        if !pending {
            if selected.is_some() {
                return Err(error(
                    StatusCode::CONFLICT,
                    "Selected input is not currently claimable",
                )
                .into());
            }
            if unproven_user_tail {
                return Ok(ExecuteAdmissionCheck::Checked(Box::new(ExecuteAdmission {
                    retry_unprepared: true,
                    ..Default::default()
                })));
            }
            recover_user_handoff(self, &session, None).await?;
            if reservation.is_some() {
                runner_allows_chat_admission(&*self.agent_runners.read().await, id, reservation)?;
            }
            return Ok(ExecuteAdmissionCheck::Checked(Box::default()));
        }
        let persistence: std::sync::Arc<dyn bamboo_domain::RuntimeSessionPersistence> =
            match reservation {
                Some(reservation) => reservation.execution_persistence().ok_or_else(|| {
                    error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "Root admission writer is unavailable",
                    )
                })?,
                None => self.persistence.clone(),
            };
        let (refreshed, inputs) =
            bamboo_engine::config::UntrustedExecutionInputs::admit_with_startup_observation(
                &mut session,
                Some(&self.storage),
                Some(&persistence),
                Some(&self.session_inbox),
            )
            .await;
        // Preserve committed prefix events even when a later ACK/tail rejects startup.
        for message in refreshed
            .committed_messages
            .iter()
            .filter(|message| !bamboo_orchestration::managed_session::is_internal_handoff(message))
        {
            self.account_sink.record(
                Some(id),
                &bamboo_agent_core::AgentEvent::message_appended(id, message),
            );
        }
        if let Some(rejected) = refreshed.rejected_root_chat_input {
            return Ok(ExecuteAdmissionCheck::RootChatModeConflict {
                session_id: id.to_owned(),
                receipt: rejected,
            });
        }
        if let Some(reason) = refreshed.admission_error {
            return Err(error(StatusCode::SERVICE_UNAVAILABLE, reason).into());
        }
        if let Some(selected) = selected.as_ref() {
            if refreshed.committed_messages.len() != 1
                || !refreshed
                    .committed_messages
                    .iter()
                    .all(|message| message.id == selected.id.as_str() && checked_user(id, message))
                || !inputs.as_ref().is_some_and(|inputs| {
                    inputs.observations().len() == 1
                        && inputs.observations()[0].input_id() == selected.id.as_str()
                })
            {
                return Err(error(
                    StatusCode::CONFLICT,
                    "Selected input was not newly checkpointed and acknowledged by this run",
                )
                .into());
            }
        }
        // Never reject after acknowledging newly checkpointed work merely
        // because it is not a plain User envelope: Root chat instructions and
        // ChildOutcome are legitimate new inputs too. Keep them on the existing
        // owned admission path. An empty refresh is not evidence of new work.
        if unproven_user_tail && refreshed.committed_messages.is_empty() {
            return Ok(ExecuteAdmissionCheck::Checked(Box::new(ExecuteAdmission {
                retry_unprepared: true,
                ..Default::default()
            })));
        }
        let queued_id =
            queued_id.filter(|id| session.metadata.get("chat.queued_ingress.v1") == Some(id));
        let generate_title = queued_id.is_none()
            && refreshed
                .committed_messages
                .iter()
                .any(|message| checked_user(&session.id, message));
        let native_main = queued_id.is_none() && inputs.is_some();
        if let Some(queued_id) = queued_id {
            if !session.messages.iter().any(|m| m.id == queued_id) {
                return Err(error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Queued User admission is still pending; retry execute",
                )
                .into());
            }
            let _guard = self.persistence.acquire_lock(id).await;
            let mut latest = self
                .persistence
                .storage()
                .load_session(id)
                .await
                .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?
                .ok_or_else(|| error(StatusCode::NOT_FOUND, "Session missing"))?;
            if latest.metadata.get("chat.queued_ingress.v1") == Some(&queued_id) {
                latest.metadata.remove("chat.queued_ingress.v1");
                crate::handlers::agent::events::mark_pending_turn(&mut latest);
                super::persist_and_cache_session_locked(self, &latest)
                    .await
                    .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
            }
        } else {
            let owner = reservation
                .filter(|_| {
                    session.messages.last().is_some_and(|tail| {
                        refreshed.committed_messages.iter().any(|m| m.id == tail.id)
                    })
                })
                .and_then(SessionExecutionReservation::root_actor_writer);
            if !recover_user_handoff(self, &session, owner.as_ref()).await? {
                return Err(error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "User handoff changed during admission; retry execute",
                )
                .into());
            }
        }
        if reservation.is_some() {
            // A stop or replacement can run during the durable checkpoint.
            // Preserve its committed messages, but do not start a stale run.
            runner_allows_chat_admission(&*self.agent_runners.read().await, id, reservation)?;
        }
        // The witness is derived solely from messages this admission actually
        // checkpointed and acknowledged under the current Root owner. It is
        // never reconstructed from durable history or a client-supplied ID.
        let fresh_sync = if selected.is_none() {
            crate::app_state::fresh_sync::FreshSyncWitness::from_newly_admitted(
                id,
                &refreshed.committed_messages,
                inputs.as_ref(),
                reservation,
            )
        } else {
            None
        };
        Ok(ExecuteAdmissionCheck::Checked(Box::new(ExecuteAdmission {
            inputs,
            generate_title,
            native_main,
            retry_unprepared: false,
            fresh_sync,
        })))
    }
}

async fn chat_input_pending(state: &AppState, id: &str, queued_user: bool) -> ResponseResult<bool> {
    Ok(queued_user
        || state
            .session_inbox
            .inspect(id)
            .await
            .map_err(|e| error(StatusCode::SERVICE_UNAVAILABLE, e))?
            .activation_pending())
}

fn runner_allows_chat_admission(
    runners: &std::collections::HashMap<String, crate::app_state::AgentRunner>,
    id: &str,
    reservation: Option<&SessionExecutionReservation>,
) -> ResponseResult<bool> {
    use crate::app_state::AgentStatus;
    if let Some(reservation) = reservation {
        if reservation.session_id() != id
            || reservation.cancel_token().is_cancelled()
            || !runners.get(id).is_some_and(|runner| {
                runner.run_id == reservation.run_id()
                    && matches!(runner.status, AgentStatus::Running)
            })
        {
            return Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Root admission reservation is no longer current",
            )
            .into());
        }
        Ok(true)
    } else {
        Ok(!runners.get(id).is_some_and(|runner| {
            matches!(runner.status, AgentStatus::Pending | AgentStatus::Running)
        }))
    }
}

// Typed identity is used for scheduling effects only. History never creates IE/Q.
fn checked_user(id: &str, message: &bamboo_agent_core::Message) -> bool {
    checked_user_envelope(id, message).is_some()
}

fn checked_user_envelope(
    id: &str,
    message: &bamboo_agent_core::Message,
) -> Option<SessionMessageEnvelope> {
    let proof = message.metadata_value("session_message")?;
    if proof
        .get("source")
        .and_then(|s| s.get("type"))
        .and_then(|s| s.as_str())
        != Some("user")
        || proof.str_field("kind") != Some("user_input")
        || proof.str_field("target_session_id") != Some(id)
    {
        return None;
    }
    let envelope = <SessionMessageEnvelope as serde::Deserialize>::deserialize(proof).ok()?;
    bamboo_domain::is_matching_session_message(message, &envelope).then_some(envelope)
}

fn needs_user_handoff(session: &Session) -> bool {
    crate::handlers::agent::events::startup_work_id(session).is_none()
        && bamboo_engine::session_app::execute::has_pending_user_message(session)
        && session.last_run_status().as_deref() != Some("running")
}

async fn recover_user_handoff(
    state: &AppState,
    observed: &Session,
    owner: Option<&bamboo_domain::RootActorRuntimeWrite>,
) -> ResponseResult<bool> {
    let Some(user) = observed
        .messages
        .last()
        .and_then(|message| checked_user_envelope(&observed.id, message))
    else {
        return Ok(true);
    };
    let _guard = state.persistence.acquire_lock(&observed.id).await;
    let v2: std::sync::Arc<dyn bamboo_domain::Storage> = state.session_store.clone();
    if let Some(owner) = owner.filter(|_| {
        observed.host_run_id().is_none() && std::sync::Arc::ptr_eq(state.persistence.storage(), &v2)
    }) {
        return Box::pin(state.session_store.checkpoint_root_user_handoff(
            owner,
            &user,
            needs_user_handoff,
            |saved| {
                state.sessions.publish(saved.clone());
            },
        ))
        .await
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e).into());
    }
    let mut latest = state
        .persistence
        .storage()
        .load_session(&observed.id)
        .await
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "Session missing"))?;
    if !latest
        .messages
        .last()
        .is_some_and(|m| m.id == user.id.as_str() && checked_user(&latest.id, m))
    {
        return Ok(false);
    }
    if needs_user_handoff(&latest) {
        // Preserve a running turn while repairing an ACKed handoff token.
        // Repair only its old scheduling token; no New seal, data or title is minted.
        crate::handlers::agent::events::mark_pending_turn(&mut latest);
        super::persist_and_cache_session_locked(state, &latest)
            .await
            .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?;
    }
    Ok(true)
}

pub(super) async fn commit_native_input(
    state: actix_web::web::Data<AppState>,
    mut session: Session,
    mut staging: Option<super::legacy_selection::StagedWorkflowActivation>,
    workflow_changed: bool,
    envelope: SessionMessageEnvelope,
    mode: Option<RootChatModePrecondition>,
    persistence_guard: bamboo_storage::session_merge::SessionLockGuard,
    workflow_guard: Option<
        tokio::sync::OwnedRwLockReadGuard<
            std::collections::HashMap<String, crate::app_state::AgentRunner>,
        >,
    >,
) -> ResponseResult<SessionInboxReceipt> {
    #[cfg(test)]
    use super::legacy_selection::observation::{begin, Phase};
    let id = session.id.clone();
    #[cfg(test)]
    let observer = native_post_save_observer(&id);
    #[cfg(test)]
    begin(observer.as_deref(), Phase::NativeSpawn)();
    let commit = tokio::spawn(async move {
        #[cfg(test)]
        let barrier = observer.as_deref();
        #[cfg(test)]
        begin(barrier, Phase::NativeStart)();
        let host_guard = persistence_guard;
        if let Some(staging) = staging.as_ref() {
            staging.apply(&mut session.metadata);
        }
        let result = async {
            #[cfg(test)]
            let persisted = begin(barrier, Phase::NativePersist);
            persist_before_chat_input(&state, &session, mode.as_ref()).await?;
            #[cfg(test)]
            persisted();
            #[cfg(test)]
            let admitted = begin(barrier, Phase::NativeAdmit);
            let admission = admit_chat_input(
                &state,
                envelope,
                SessionActivationPolicy::RespectSpecificWait,
                mode.as_ref(),
            );
            #[cfg(test)]
            let admission = futures::FutureExt::inspect(admission, |_| admitted());
            admission.await
        }
        .await;
        if result.is_ok() {
            #[cfg(test)]
            wait_native_post_save(&session.id).await;
            if workflow_changed {
                if let Err(error) = state
                    .skill_manager
                    .release_activation_for_workspace(&session.id, None)
                    .await
                {
                    tracing::error!(session_id = %session.id, %error, "failed to release prior Workflow activation after Native commit");
                }
            }
        }
        if let Some(staging) = staging.as_mut() {
            staging.release().await;
        }
        drop(workflow_guard);
        drop(host_guard);
        result.map(|admission| admission.delivery)
    });
    commit
        .await
        .map_err(|e| error(StatusCode::INTERNAL_SERVER_ERROR, e))?
        .map_err(|e| e.response(&id, StatusCode::INTERNAL_SERVER_ERROR).into())
}

#[cfg(test)]
static NATIVE_POST_SAVE: std::sync::LazyLock<
    std::sync::Mutex<
        std::collections::HashMap<
            String,
            std::sync::Arc<super::legacy_selection::WorkflowCommitTestBarrier>,
        >,
    >,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
#[cfg(test)]
pub(super) fn install_native_post_save(
    id: &str,
) -> std::sync::Arc<super::legacy_selection::WorkflowCommitTestBarrier> {
    let barrier =
        std::sync::Arc::new(super::legacy_selection::WorkflowCommitTestBarrier::default());
    NATIVE_POST_SAVE
        .lock()
        .unwrap()
        .insert(id.into(), barrier.clone());
    barrier
}
#[cfg(test)]
pub(super) fn native_post_save_observer(
    id: &str,
) -> Option<std::sync::Arc<super::legacy_selection::WorkflowCommitTestBarrier>> {
    NATIVE_POST_SAVE.lock().unwrap().get(id).cloned()
}

#[cfg(test)]
async fn wait_native_post_save(id: &str) {
    use super::legacy_selection::observation::{begin, Phase};
    let barrier = NATIVE_POST_SAVE.lock().unwrap().remove(id);
    if let Some(barrier) = barrier {
        let resumed = begin(Some(&barrier), Phase::PostSave);
        barrier.reached.add_permits(1);
        barrier.resume.acquire().await.unwrap().forget();
        resumed();
    }
}

#[cfg(test)]
mod skill_request_tests {
    use super::*;

    #[test]
    fn skill_request_maps_each_source_and_preserves_original_scalar_args() {
        for source in ["builtin", "project", "workspace", "user", "plugin"] {
            for args in [
                serde_json::Value::Null,
                serde_json::json!([1, "原样"]),
                serde_json::json!({"key":"value"}),
            ] {
                let request: ChatRequest = serde_json::from_value(serde_json::json!({
                    "message":"ordinary", "workflow_selection":{"id":"exact Case", "source":source, "revision":7, "args":args}
                })).unwrap();
                let data = skill_request(&request).unwrap().unwrap();
                assert_eq!(data.mode, None);
                assert_eq!(data.selections.len(), 1);
                assert_eq!(data.selections[0].id, "exact Case");
                assert_eq!(data.selections[0].source, source);
                assert_eq!(data.selections[0].revision, 7);
                assert_eq!(data.selections[0].args, args);
                data.validate().unwrap();
                assert_eq!(request.workflow_selection.as_ref().unwrap().args, args);
            }
        }
        let request: ChatRequest = serde_json::from_value(serde_json::json!({
            "message":"ordinary", "selected_skill_ids":["historical"], "selected_skill_mode":"plan"
        }))
        .unwrap();
        assert!(
            skill_request(&request).unwrap().is_none(),
            "no historical/config/selected-ID producer"
        );
    }

    #[actix_web::test]
    async fn skill_request_programmatic_depth_rejects_before_attachment_or_session_writes() {
        let root = tempfile::tempdir().unwrap();
        let state = AppState::for_test(root.path()).await;
        let session = Session::new("preclone-deep-skill", "test-model");
        let mut request: ChatRequest = serde_json::from_value(serde_json::json!({
            "message":"ordinary", "message_id":"preclone-id", "workflow_selection":{"id":"review", "source":"builtin", "revision":1},
            "images":[{"base64":"invalid%%%","type":"image/png"}]
        })).unwrap();
        for depth in [65, 180] {
            let args = (0..depth).fold(serde_json::Value::Null, |value, _| {
                serde_json::Value::Array(vec![value])
            });
            assert!(serde_json::to_vec(&args).unwrap().len() < 8192);
            request.workflow_selection.as_mut().unwrap().args = args;
            let response = construct_user_envelope(
                &state,
                &session,
                &request,
                "ordinary",
                None,
                Attachments::Persist,
            )
            .await
            .unwrap_err();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            assert!(
                body.contains("64 container levels"),
                "shape failed before invalid image: {body}"
            );
            assert!(body.len() < 512, "bounded reason does not echo args");
            assert!(state
                .storage
                .load_session(&session.id)
                .await
                .unwrap()
                .is_none());
            assert!(!root
                .path()
                .join("sessions")
                .join(&session.id)
                .join("attachments")
                .exists());
        }
    }
}
