//! Background observations share the condition port, but never take the
//! suspension slot. Only the owning runtime commits results through its Inbox.
use super::*;
use bamboo_domain::{
    ConditionSuspension, SessionMessageBody, SessionMessageContent, SessionMessageEnvelope,
    SessionMessageKind, SessionMessageSource, SessionRuntimeInstruction,
};
use bamboo_orchestration::{
    conditions::decision,
    delivery_targets::{self as targets, NOTICE},
    managed_session::project_worker::progress,
};

impl ChildCompletionCoordinator {
    pub(super) fn start_delivery_watch(&self, session: &Session, wait: ConditionSuspension) {
        if wait.deadline() <= Utc::now() {
            return;
        }
        let message = targets::notice_id(session, &wait);
        let key = message.to_string();
        if !self.delivery_watches.lock().insert(key.clone()) {
            return;
        }
        let (this, id, birth) = (self.clone(), session.id.clone(), session.created_at);
        tokio::spawn(async move {
            this.observe_delivery(&id, birth, &wait).await;
            this.delivery_watches.lock().remove(&key);
        });
    }

    async fn observe_delivery(&self, id: &str, birth: DateTime<Utc>, wait: &ConditionSuspension) {
        let Some(messenger) = self.agent.session_messenger() else {
            return;
        };
        let deadline = wait.deadline();
        let mut delay = Duration::from_secs(2);
        let mut result = None;
        loop {
            let remaining = (deadline - Utc::now()).to_std().unwrap_or_default();
            if remaining.is_zero() {
                return;
            }
            let Some(session) = self.load_control_plane(id).await else {
                return;
            };
            if session.created_at != birth
                || !targets::pending(&session).contains(wait)
                || matches!(
                    session.last_run_status().as_deref(),
                    Some("cancelled" | "error" | "failed" | "timeout")
                )
            {
                return;
            }
            if session.has_runtime_wait()
                || progress::pending_input(&session).is_some()
                || session.is_parked_for_planned_update()
                || session
                    .agent_runtime_state
                    .as_ref()
                    .is_some_and(|r| r.plan_mode.is_some())
            {
                tokio::time::sleep(Duration::from_secs(5).min(remaining)).await;
                continue;
            }
            let key = targets::notice_id(&session, wait);
            if let Some(receipt) = result.as_ref() {
                // Re-read the binding above after I/O. A stale result is never
                // applied at admission, even if the task changed in this gap.
                let envelope = notice(id, key, birth, receipt);
                if let Ok(row) = messenger
                    .inbox()
                    .trigger_runtime_for_target(&envelope, birth)
                    .await
                {
                    let _ = messenger
                        .activation()
                        .request_activation(id, row.generation)
                        .await;
                    return;
                }
            } else {
                let probe = async {
                    let _slot = self.delivery_slots.acquire().await.ok()?;
                    Some(self.observe_conditions(&session, &wait.request).await)
                };
                if let Ok(Some((values, evidence, _))) =
                    tokio::time::timeout(remaining.min(Duration::from_secs(32)), probe).await
                {
                    if let Some(mut receipt) = decision(&wait.request, values, Utc::now(), false) {
                        receipt.evidence = evidence;
                        result = Some(receipt);
                        continue;
                    }
                }
            }
            tokio::time::sleep(delay.min(remaining)).await;
            delay = (delay * 2).min(Duration::from_secs(60));
        }
    }
}

fn notice(
    id: &str,
    key: bamboo_domain::SessionMessageId,
    birth: DateTime<Utc>,
    receipt: &bamboo_domain::WaitReceipt,
) -> SessionMessageEnvelope {
    let result = if receipt.satisfied {
        "satisfied"
    } else {
        "needs attention"
    };
    let slot = receipt
        .request
        .delivery_v3
        .as_ref()
        .map(|s| s.id.as_str())
        .unwrap_or_default();
    SessionMessageEnvelope{
        id:key,source:SessionMessageSource::Runtime{subsystem:NOTICE.into()},
        target_session_id:id.into(),kind:SessionMessageKind::RuntimeInstruction,
        body:SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction{
            instruction:NOTICE.into(),content:Some(SessionMessageContent::text(format!(
                "Delivery requirement {slot} {result}. Inspect current evidence and continue independent work."))),
            data:Some(serde_json::json!(receipt)),provider_message:None,
        }),
        created_at:receipt.observed_at.max(birth),thread_id:None,in_reply_to:None,attempt:None,correlation_id:None,
    }
}
