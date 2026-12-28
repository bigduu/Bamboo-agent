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
use bamboo_tools::tools::exec_command::{observe_process, ProcessObservation};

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
        // Bind synchronously. The owner can collect output immediately after
        // registration, even before this watch obtains its first sample slot.
        let process = match (wait.request.source(), wait.request.conditions.as_slice()) {
            (Some(bamboo_domain::DeliverySource::Host {}), [condition])
                if condition.kind == bamboo_domain::ConditionKind::ProcessSucceeded =>
            {
                observe_process(&id, &condition.target)
            }
            _ => None,
        };
        tokio::spawn(async move {
            this.observe_delivery(&id, birth, &wait, process.as_deref())
                .await;
            this.delivery_watches.lock().remove(&key);
        });
    }

    async fn publish_delivery_progress(
        &self,
        observed: &Session,
        lease: &ConditionSuspension,
        sample: &bamboo_domain::WaitReceipt,
    ) {
        let mut runner_guard = None;
        let _ = self
            .persistence
            .mutate_runtime_session_and_publish(
                &observed.id,
                || None,
                |latest| {
                    // An active runner owns its checkpoint. Defer progress until the
                    // next sample instead of overwriting a newer in-memory state.
                    let runners = self.agent_runners.try_read().map_err(|_| ())?;
                    if latest.created_at != observed.created_at
                        || latest.last_run_status().as_deref() != Some("completed")
                        || latest.has_runtime_wait()
                        || progress::pending_input(latest).is_some()
                        || latest.is_parked_for_planned_update()
                        || runners.get(&latest.id).is_some_and(|r| {
                            r.root_reset_admission_reserved()
                                || matches!(r.status, AgentStatus::Pending | AgentStatus::Running)
                        })
                    {
                        return Err(());
                    }
                    runner_guard = Some(runners);
                    targets::progress(latest, lease, sample).ok_or(())
                },
                |saved| {
                    self.sessions.insert(
                        saved.id.clone(),
                        Arc::new(crate::SessionSnapshot::new(saved.clone())),
                    );
                },
            )
            .await;
    }

    async fn observe_delivery(
        &self,
        id: &str,
        birth: DateTime<Utc>,
        wait: &ConditionSuspension,
        process: Option<&ProcessObservation>,
    ) {
        let Some(messenger) = self.agent.session_messenger() else {
            return;
        };
        let deadline = wait.deadline();
        let mut delay = Duration::from_secs(2);
        // Subscribe before the first sample, including on restart. Hints
        // trigger a bounded recheck, never an activation by themselves.
        let mut tickets = self
            .conditions
            .as_ref()
            .and_then(Weak::upgrade)
            .filter(|_| {
                matches!(
                    wait.request.source(),
                    Some(bamboo_domain::DeliverySource::Ticket { .. })
                )
            })
            .and_then(|host| host.subscribe_tickets());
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
            // Foreground waits own resumption, but must not prevent an
            // independent observer from sampling a short-lived result.
            if let Some(mut hold) = self.project_activity_hold(&session) {
                if !matches!(
                    tokio::time::timeout(remaining, hold.changed()).await,
                    Ok(Ok(()))
                ) {
                    return;
                }
                continue;
            }
            if (result.is_some() && session.has_runtime_wait())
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
                    if let Some(process) = process {
                        let value = crate::session_app::delivery::process_result(
                            Some(process.status()),
                            true,
                        );
                        return Some((vec![value], Default::default(), Default::default()));
                    }
                    Some(self.observe_conditions(&session, &wait.request).await)
                };
                if let Ok(Some((values, evidence, _))) =
                    tokio::time::timeout(remaining.min(Duration::from_secs(32)), probe).await
                {
                    let observed_at = Utc::now();
                    if observed_at >= deadline {
                        return;
                    }
                    if let Some(mut receipt) =
                        decision(&wait.request, values.clone(), observed_at, false)
                    {
                        receipt.evidence = evidence;
                        result = Some(receipt);
                        continue;
                    }
                    let sample = bamboo_domain::WaitReceipt {
                        request: wait.request.clone(),
                        observations: values,
                        observed_at,
                        evidence,
                        satisfied: false,
                        timed_out: false,
                    };
                    // Avoid taking the write lock for the same pending result.
                    let mut candidate = session;
                    if targets::progress(&mut candidate, wait, &sample).is_some() {
                        self.publish_delivery_progress(&candidate, wait, &sample)
                            .await;
                    }
                }
            }
            let remaining = (deadline - Utc::now()).to_std().unwrap_or_default();
            let pause = super::conditions::recheck_after(delay, remaining);
            let hinted = tokio::select! {
                _=tokio::time::sleep(pause)=>false,
                _=super::conditions::ticket_hint(&mut tickets),if result.is_none()=>true,
                _=async { if let Some(process) = process { process.wait().await } },
                    if result.is_none() && process.is_some()=>true,
            };
            if hinted {
                tokio::time::sleep(Duration::from_millis(100).min(remaining / 2)).await;
            }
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
