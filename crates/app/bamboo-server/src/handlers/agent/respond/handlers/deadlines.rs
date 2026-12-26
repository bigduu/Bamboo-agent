//! The index schedules checks. Only canonical Session state can cause a
//! reminder or a one-shot denial, under the same guard as an owner answer.

use std::{collections::HashMap, sync::Arc};

use actix_web::web;
use bamboo_domain::{
    pending_permission_occurrence, pending_permission_since, SessionCallerReference,
};
use bamboo_engine::session_app::respond::acquire_pending_response_guard;
use bamboo_orchestration::managed_session::approval_handoff::{
    select_candidates, EXPIRY, REMINDER,
};
use bamboo_tools::permission::{PermissionDecision, PermissionDecisionKind};
use chrono::{DateTime, Utc};

use super::decision::{apply_permission_decision, DecisionSource};
use crate::app_state::AppState;

#[derive(Default)]
pub(crate) struct ApprovalDeadlines {
    after: Option<String>,
    // Skip repeated Main reads between reminder and expiration. Only the
    // on-disk receipt determines whether a reminder can actually be sent.
    reminded: HashMap<String, DateTime<Utc>>,
}

impl ApprovalDeadlines {
    pub(crate) async fn sweep(&mut self, state: &Arc<AppState>, now: DateTime<Utc>) {
        self.reminded.retain(|_, since| now - *since < EXPIRY);
        let candidates = state
            .session_store
            .with_published_session_entries(|entries| {
                select_candidates(
                    entries.filter_map(|entry| {
                        if entry.pending_timeout_handoff {
                            return Some(entry.id.clone());
                        }
                        let since = entry.pending_permission_since?;
                        (now - since >= REMINDER && self.reminded.get(&entry.id) != Some(&since))
                            .then(|| entry.id.clone())
                    }),
                    &mut self.after,
                )
            })
            .await;
        for id in candidates {
            if let Err(error) = self.check(state, &id, now).await {
                tracing::warn!(session_id = %id, %error, "Approval deadline check will retry");
            }
        }
    }

    async fn check(
        &mut self,
        state: &Arc<AppState>,
        id: &str,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let guard = acquire_pending_response_guard(id).await;
        let Some(session) = state
            .session_store
            .try_load_material_notification_source(id)
            .await?
        else {
            return Ok(());
        };
        if let Some(occurrence) = bamboo_domain::pending_timeout_handoff(&session) {
            let Some(receipt) = super::pending::persisted_permission_decision_receipt(
                &session,
                &occurrence.tool_call_id,
            )
            .filter(|r| {
                r.session_id == id
                    && r.decision.decision == PermissionDecisionKind::DenyOnce
                    && Some(&r.decision.request_generation)
                        == occurrence.permission_generation.as_ref()
            }) else {
                return Ok(());
            };
            notify_committed_timeout(state, id, &occurrence).await;
            super::submit::recover_committed_once_response(
                &web::Data::from(Arc::clone(state)),
                &session,
                &receipt,
                None,
            )
            .await?;
            return Ok(());
        }
        let now = now.max(Utc::now());
        let Some(since) = pending_permission_since(&session) else {
            return Ok(());
        };
        let Some(occurrence) = pending_permission_occurrence(&session) else {
            return Ok(());
        };
        let Some(request) =
            super::pending::persisted_permission_request(&session, &occurrence.tool_call_id)
        else {
            return Ok(());
        };
        if Some(&request.request_generation) != occurrence.permission_generation.as_ref()
            || !request
                .allowed_decisions
                .contains(&PermissionDecisionKind::DenyOnce)
        {
            return Ok(());
        }
        let expired = now - since >= EXPIRY;
        if expired {
            let target = SessionCallerReference::from(&session);
            let decision = PermissionDecision {
                request_id: request.request_id,
                request_generation: request.request_generation,
                decision: PermissionDecisionKind::DenyOnce,
                matcher_id: None,
                expected_policy_revision: None,
                confirm_global: false,
            };
            drop(session);
            let status = apply_permission_decision(
                web::Data::from(Arc::clone(state)),
                id.to_owned(),
                decision,
                Some((&target, &occurrence)),
                DecisionSource::Deadline(now),
                guard,
            )
            .await
            .map_err(|_| anyhow::anyhow!("Unable to confirm one-shot denial"))?
            .status();
            if !status.is_success() {
                // The denial may have committed before resume failed. The next
                // tick can retry its exact handoff without another decision.
                notify_committed_timeout(state, id, &occurrence).await;
                anyhow::bail!("Unconfirmed timeout response ({status})");
            }
        } else {
            if now - since < REMINDER {
                return Ok(());
            }
            let first = state
                .session_store
                .claim_permission_notice(id, &occurrence, Some(since))
                .await?;
            self.reminded.insert(id.to_owned(), since);
            if !first {
                return Ok(());
            }
        }
        publish(state, id, &occurrence, expired).await;
        Ok(())
    }
}

// A failed reminder record can suppress a duplicate notification, but it
// must never prevent the independently fenced response handoff.
async fn notify_committed_timeout(
    state: &AppState,
    id: &str,
    occurrence: &bamboo_domain::ResponseOccurrence,
) {
    match state
        .session_store
        .claim_permission_notice(id, occurrence, None)
        .await
    {
        Ok(true) => publish(state, id, occurrence, true).await,
        Ok(false) => {}
        Err(error) => {
            tracing::warn!(session_id = %id, %error, "Could not confirm approval notification")
        }
    }
}

async fn publish(
    state: &AppState,
    id: &str,
    occurrence: &bamboo_domain::ResponseOccurrence,
    expired: bool,
) {
    if let Some(event) = state
        .notification_service
        .approval_notice(id, occurrence, expired)
    {
        state
            .notification_relay_deps()
            .publish_notification(event)
            .await;
    }
    tracing::info!(session_id = %id, expired, "Processed tool approval deadline");
}
