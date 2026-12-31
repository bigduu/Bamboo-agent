//! HTTP owner checks shared by Session handlers and optional host services.
use actix_web::{http::StatusCode, HttpMessage, HttpRequest, HttpResponse, ResponseError};
use bamboo_domain::SessionAuthorityIdentity;

use super::settings::{bootstrap_access_snapshot, BootstrapRequestState};
use crate::{app_state::AppState, codex_run_tokens::CodexRunAuthContext};

/// Proof for adapters that need to bind a verified request to a local principal.
#[derive(Debug)]
pub(crate) struct VerifiedOwner(());

#[derive(Debug, thiserror::Error)]
pub(crate) enum OwnerAccessError {
    #[error("scope_denied: {0}")]
    Denied(&'static str),
    #[error("authority_unavailable: {0}")]
    Unavailable(#[from] std::io::Error),
}

impl ResponseError for OwnerAccessError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::Denied(_) => StatusCode::FORBIDDEN,
            Self::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn error_response(&self) -> HttpResponse {
        crate::error::json_error(self.status_code(), self.to_string())
    }
}

pub(crate) async fn require_owner(
    state: &AppState,
    request: &HttpRequest,
) -> Result<VerifiedOwner, OwnerAccessError> {
    let config = state.config.read().await;
    // Run credentials stay scoped to their worker even on loopback. Remote
    // callers need a verified credential even when the instance is open.
    if request.extensions().get::<CodexRunAuthContext>().is_some()
        || !matches!(
            bootstrap_access_snapshot(&config, request).request_state,
            BootstrapRequestState::LocalBypass | BootstrapRequestState::Authenticated
        )
    {
        return Err(OwnerAccessError::Denied("verified owner access required"));
    }
    Ok(VerifiedOwner(()))
}

/// Only an existing canonical Supervisor requires owner access on shared
/// Session routes. Ordinary and missing sessions keep their normal admission.
pub(crate) async fn require_supervisor_owner(
    state: &AppState,
    request: &HttpRequest,
    session_id: &str,
) -> Result<(), OwnerAccessError> {
    let authority = state.storage.load_root_authority(session_id).await?;
    if authority.is_some_and(|session| {
        matches!(
            session.authority_identity,
            SessionAuthorityIdentity::Supervisor { .. }
        )
    }) {
        require_owner(state, request).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
