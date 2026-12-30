//! Host-installed complete-send capability over the canonical Session Inbox.
//!
//! A caller observation identifies one original execution; it grants nothing.
//! A Host's cross-Root adapter must retain its explicit scope and both Session
//! lifetimes through durable admission. A boolean preflight is insufficient.

use std::sync::Arc;

use async_trait::async_trait;
use bamboo_agent_core::tools::ToolCtx;
use bamboo_domain::{
    SessionCallerReference, SessionMessageDeliveryIntent, SessionMessageId, SessionPeerPage,
    Storage, SupervisorReference,
};
use bamboo_engine::session_messaging::CurrentUserPeer;
use bamboo_engine::{SessionMessenger, SessionMessengerError, SessionPeerDeliveryReceipt};

#[derive(Debug, Clone)]
pub struct ScopedSessionSendRequest {
    pub target_session_id: String,
    pub operation_id: String,
    pub message: String,
    /// None retains legacy intent only on the supported same-tree route.
    pub delivery_intent: Option<SessionMessageDeliveryIntent>,
    pub target_ref: Option<bamboo_domain::SupervisorCurrentUserTarget>,
}

impl ScopedSessionSendRequest {
    pub fn validate(&self) -> Result<(), ScopedSessionSendError> {
        if bamboo_domain::validate_supervisor_target_id(&self.target_session_id).is_err()
            || SessionMessageId::parse(&self.operation_id).is_err()
            || self.message.trim().is_empty()
            || self.message.len() > bamboo_engine::session_messaging::MAX_PEER_MESSAGE_BYTES
            || self.message.contains('\0')
        {
            return Err(ScopedSessionSendError::InvalidRequest);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum ScopedSessionSendError {
    InvalidRequest,
    AuthorityUnavailable,
    OriginalCallerChanged,
    PlanReadOnly,
    UnsupportedDeliveryIntent,
    TargetReferenceRequired,
    /// No receipt is available to attest whether publication happened. This
    /// is neither admitted=false nor permission to choose a new operation ID.
    OutcomeUncertain,
    /// Activation/eligibility errors retain the canonical durable receipt.
    Delivery(SessionMessengerError),
}

impl From<SessionMessengerError> for ScopedSessionSendError {
    fn from(error: SessionMessengerError) -> Self {
        Self::Delivery(error)
    }
}

/// Implementations perform the complete operation, using the original caller
/// from ToolCtx and a trusted Host grant checked at the final Inbox boundary.
/// Model-supplied Project IDs, discovery observations, being managed by a
/// Supervisor and knowledge of its ID never grant cross-Root sending rights.
/// Unsupported/denied adapters must not fall back to another sender identity.
#[async_trait]
pub trait ScopedSessionSendPort: Send + Sync {
    /// Other Hosts keep their existing finite namespace. Installing a custom
    /// sender never implicitly installs the application's local directory.
    fn current_user_messaging(&self) -> Option<&CanonicalSessionSendAdapter> {
        None
    }

    async fn send(
        &self,
        original_ctx: &ToolCtx,
        request: ScopedSessionSendRequest,
    ) -> Result<SessionPeerDeliveryReceipt, ScopedSessionSendError>;
}

/// Prefer an explicitly installed Host scope for every caller role. Only a
/// never-installed namespace uses the existing same-tree or original Supervisor
/// followup writer. This composition never issues or widens a Host grant.
pub struct CanonicalSessionSendAdapter {
    storage: Arc<dyn Storage>,
    messenger: Arc<SessionMessenger>,
}

enum PeerRoute {
    Legacy,
    CurrentUser,
}

impl CanonicalSessionSendAdapter {
    pub fn new(storage: Arc<dyn Storage>, messenger: Arc<SessionMessenger>) -> Self {
        Self { storage, messenger }
    }

    async fn original_caller<'a>(
        &self,
        ctx: &'a ToolCtx,
        route: PeerRoute,
    ) -> Result<(&'a SessionCallerReference, Option<SupervisorReference>), ScopedSessionSendError>
    {
        let id = ctx
            .session_id()
            .ok_or(ScopedSessionSendError::AuthorityUnavailable)?;
        let original = ctx
            .executing_caller_for(id)
            .ok_or(ScopedSessionSendError::AuthorityUnavailable)?;
        let canonical = self
            .storage
            .load_execution_admission_snapshot(id)
            .await
            .map_err(|_| ScopedSessionSendError::AuthorityUnavailable)?
            .ok_or(ScopedSessionSendError::AuthorityUnavailable)?;
        canonical
            .check_execution_compatibility()
            .map_err(|_| ScopedSessionSendError::AuthorityUnavailable)?;
        if !original.matches_session(&canonical) {
            return Err(ScopedSessionSendError::OriginalCallerChanged);
        }
        if matches!(route, PeerRoute::Legacy)
            && bamboo_engine::session_app::peer_messages_only(&canonical)
        {
            return Err(ScopedSessionSendError::AuthorityUnavailable);
        }
        if let Some(incarnation) = canonical.supervisor_incarnation_id() {
            let supervisor = ctx
                .executing_supervisor_for(id)
                .ok_or(ScopedSessionSendError::AuthorityUnavailable)?
                .supervisor_reference();
            if supervisor.incarnation_id != incarnation {
                return Err(ScopedSessionSendError::OriginalCallerChanged);
            }
            return Ok((original, Some(supervisor)));
        }
        if ctx.executing_supervisor.is_some() {
            return Err(ScopedSessionSendError::AuthorityUnavailable);
        }
        Ok((original, None))
    }

    async fn local_caller<'a>(
        &self,
        ctx: &'a ToolCtx,
    ) -> Result<&'a SessionCallerReference, ScopedSessionSendError> {
        let (original, _) = self.original_caller(ctx, PeerRoute::CurrentUser).await?;
        if self
            .storage
            .find_host_session_scope(original)
            .await
            .map_err(|_| ScopedSessionSendError::AuthorityUnavailable)?
            .is_some()
        {
            return Err(ScopedSessionSendError::AuthorityUnavailable);
        }
        Ok(original)
    }

    pub(crate) async fn list_current_user_peers(
        &self,
        ctx: &ToolCtx,
        query: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<SessionPeerPage, ScopedSessionSendError> {
        let caller = self.local_caller(ctx).await?;
        self.storage
            .list_current_user_peers(caller, query, cursor, limit)
            .await
            .map_err(|_| ScopedSessionSendError::AuthorityUnavailable)
    }

    pub(crate) async fn send_current_user_peer(
        &self,
        ctx: &ToolCtx,
        recipient: CurrentUserPeer<'_>,
        operation_id: &str,
        message: &str,
        intent: SessionMessageDeliveryIntent,
    ) -> Result<SessionPeerDeliveryReceipt, ScopedSessionSendError> {
        if ctx.plan_read_only {
            return Err(ScopedSessionSendError::PlanReadOnly);
        }
        let caller = self.local_caller(ctx).await?;
        self.messenger
            .send_current_user_peer(caller, recipient, operation_id, message, intent)
            .await
            .map_err(Into::into)
    }
}

#[async_trait]
impl ScopedSessionSendPort for CanonicalSessionSendAdapter {
    fn current_user_messaging(&self) -> Option<&CanonicalSessionSendAdapter> {
        Some(self)
    }

    async fn send(
        &self,
        ctx: &ToolCtx,
        request: ScopedSessionSendRequest,
    ) -> Result<SessionPeerDeliveryReceipt, ScopedSessionSendError> {
        request.validate()?;
        if ctx.plan_read_only {
            return Err(ScopedSessionSendError::PlanReadOnly);
        }
        let (original, supervisor) = self.original_caller(ctx, PeerRoute::Legacy).await?;
        let is_supervisor = supervisor.is_some();
        if let Some(supervisor) = supervisor {
            if let Some(target) = request.target_ref.as_ref() {
                if request.delivery_intent != Some(SessionMessageDeliveryIntent::TriggerTurn) {
                    return Err(ScopedSessionSendError::UnsupportedDeliveryIntent);
                }
                if target.session_id != request.target_session_id {
                    return Err(ScopedSessionSendError::TargetReferenceRequired);
                }
                // The final current-user Inbox writer also retains/checks any
                // installed Host send scope. A selector cannot escape it.
                return self
                    .messenger
                    .supervisor_current_user_followup(
                        original,
                        &supervisor,
                        target,
                        &request.operation_id,
                        &request.message,
                    )
                    .await
                    .map(Into::into)
                    .map_err(Into::into);
            }
        } else if request.target_ref.is_some() {
            return Err(ScopedSessionSendError::InvalidRequest);
        }
        // An explicit Host request retains its finite namespace for every
        // role, including QueueOnly. It cannot borrow default management rights.
        // Revocation/stale/unsupported lookup is terminal, never a fallback.
        let token = self
            .storage
            .find_host_session_scope(original)
            .await
            .map_err(|_| ScopedSessionSendError::AuthorityUnavailable)?;
        if let Some(token) = token {
            let intent = request
                .delivery_intent
                .ok_or(ScopedSessionSendError::UnsupportedDeliveryIntent)?;
            return self
                .messenger
                .send_host_scoped_peer(
                    &token,
                    original,
                    &request.target_session_id,
                    &request.operation_id,
                    &request.message,
                    intent,
                )
                .await
                .map_err(Into::into);
        }
        if is_supervisor {
            return Err(ScopedSessionSendError::TargetReferenceRequired);
        }
        self.messenger
            .send_peer_observed(
                original,
                &request.target_session_id,
                &request.operation_id,
                &request.message,
                request.delivery_intent,
            )
            .await
            .map_err(Into::into)
    }
}
