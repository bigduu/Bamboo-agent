//! Initial claims require a transcript checkpoint and durable receipts before
//! execution. Mid-run claims are checkpointed at the next engine safe point.
use super::*;
use bamboo_domain::SessionActivationPolicy;
use bamboo_subagent::proto::{InitialInputReleaseRequest, SessionMessageDelivery};

fn addressed_to(delivery: &SessionMessageDelivery, session_id: &str, run_id: Option<&str>) -> bool {
    delivery.target_session_id == session_id
        && delivery.envelope.target_session_id == session_id
        && run_id == Some(delivery.activation_run_id.as_str())
}

fn confirmation(delivery: &SessionMessageDelivery) -> SessionMessageAdmissionConfirmation {
    SessionMessageAdmissionConfirmation {
        target_session_id: delivery.target_session_id.clone(),
        envelope_id: delivery.envelope.id.as_str().to_string(),
        canonical_claim_generation: delivery.canonical_claim_generation,
        activation_run_id: delivery.activation_run_id.clone(),
    }
}

impl BambooRuntimeExecutor {
    pub(super) fn validate_initial_messages(
        &self,
        run: &RunSpec,
        logical_session_id: &str,
    ) -> Result<(), String> {
        let expected_activation_run_id = &run.activation_run_id;
        let initial_deliveries = run.initial_session_messages.as_slice();
        if self.initial_input_release_required
            && initial_deliveries.len()
                > bamboo_domain::SessionInboxLimits::default().max_claim_batch
        {
            return Err("initial release exceeds the existing Inbox claim batch bound".into());
        }
        if !initial_deliveries.is_empty()
            && expected_activation_run_id
                .as_deref()
                .is_none_or(|run_id| run_id.trim().is_empty())
        {
            return Err("initial SessionInbox deliveries require an authoritative RunSpec activation_run_id".into());
        }
        let mut prior_generation = 0;
        for delivery in initial_deliveries {
            if !addressed_to(
                delivery,
                logical_session_id,
                expected_activation_run_id.as_deref(),
            ) || delivery.canonical_claim_generation <= prior_generation
            {
                return Err(format!(
            "invalid initial SessionInbox delivery for logical session {logical_session_id}"
        ));
            }
            if let Err(error) = delivery.envelope.validate() {
                return Err(format!(
                    "invalid initial SessionInbox envelope {}: {error}",
                    delivery.envelope.id
                ));
            }
            prior_generation = delivery.canonical_claim_generation;
        }

        Ok(())
    }

    pub(super) async fn admit_initial_messages(
        &self,
        session: &mut Session,
        initial_deliveries: &[SessionMessageDelivery],
        events: &EventSink,
    ) -> Result<(), String> {
        if initial_deliveries.is_empty() {
            return Ok(());
        }
        // Authorize the full ordered prefix before crossing the safe boundary.
        for delivery in initial_deliveries {
            let receipt = self
                .session_inbox
                .deliver(&delivery.envelope)
                .await
                .map_err(|error| {
                    format!(
                        "enqueue initial worker SessionInbox message {}: {error}",
                        delivery.envelope.id
                    )
                })?;
            self.session_inbox
                .mark_activation_eligible(
                    &session.id,
                    receipt.generation,
                    delivery.activation_policy,
                )
                .await
                .map_err(|error| {
                    format!(
                        "authorize initial worker SessionInbox message {}: {error}",
                        delivery.envelope.id
                    )
                })?;
        }
        self.agent
            .admit_session_inbox_at_safe_boundary_checked(session)
            .await
            .map_err(|error| format!("initial worker SessionInbox admission failed: {error}"))?;
        for delivery in initial_deliveries {
            let transcript_proof = session.messages.iter().any(|message| {
                bamboo_domain::is_matching_session_message(message, &delivery.envelope)
            });
            let permanent_receipt = self
                .session_inbox
                .was_admitted(&session.id, &delivery.envelope.id)
                .await
                .unwrap_or(false);
            if !transcript_proof || !permanent_receipt {
                return Err(format!(
                    "initial worker SessionInbox boundary did not durably admit {}",
                    delivery.envelope.id
                ));
            }
            if !self.initial_input_release_required {
                events.confirm_session_message(confirmation(delivery)).await;
            }
        }
        Ok(())
    }
}

// No SDK entry until every Host ACK is released. Later replies cannot
// extend the earliest physical lease deadline.
pub(super) async fn wait_for_releases(
    run: &RunSpec,
    events: &EventSink,
    steer: &mut SteerInbox,
    cancel: &CancellationToken,
) -> Result<Option<chrono::DateTime<Utc>>, String> {
    let mut earliest: Option<chrono::DateTime<Utc>> = None;
    for delivery in &run.initial_session_messages {
        let request =
            InitialInputReleaseRequest::from_run(run, delivery, uuid::Uuid::new_v4().to_string())?;
        events.request_initial_release(request.clone()).await?;
        let deadline = steer.wait_initial_release(&request, cancel, events).await?;
        earliest = Some(earliest.map_or(deadline, |old| old.min(deadline)));
    }
    Ok(earliest)
}

fn legacy_instruction(
    session_id: &str,
    text: String,
    broker_id: Option<String>,
) -> SessionMessageEnvelope {
    let (id, subsystem) = match &broker_id {
        None => (SessionMessageId::new(), "legacy_actor_steer"),
        Some(message_id) => (
            SessionMessageId::stable(
                "legacy_broker_steer",
                &serde_json::json!({"message_id":message_id}),
            ),
            "legacy_broker_steer",
        ),
    };
    SessionMessageEnvelope {
        id,
        source: SessionMessageSource::Runtime {
            subsystem: subsystem.into(),
        },
        target_session_id: session_id.into(),
        kind: SessionMessageKind::RuntimeInstruction,
        body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
            instruction: "legacy_actor_steer".into(),
            content: Some(SessionMessageContent::text(text)),
            data: broker_id
                .as_ref()
                .map(|id| serde_json::json!({"broker_message_id":id})),
            provider_message: None,
        }),
        created_at: Utc::now(),
        thread_id: None,
        in_reply_to: None,
        attempt: None,
        correlation_id: broker_id,
    }
}

pub(super) async fn steer_messages(
    mut steer: SteerInbox,
    steer_inbox: Arc<dyn SessionInboxPort>,
    steer_session_id: String,
    steer_activation_run_id: Option<String>,
    steer_events: EventSink,
    done: CancellationToken,
) {
    loop {
        let message = tokio::select! {
            _ = done.cancelled() => break,
            message = steer.recv_message() => message,
        };
        let Some(message) = message else {
            break;
        };
        let (envelope, confirmation, activation_policy) = match message {
            SteerMessage::InitialInputRelease(_) => break, // Late authority is never user text.
            SteerMessage::Text(text) => {
                let envelope = legacy_instruction(&steer_session_id, text, None);
                tracing::info!(
                    telemetry_event =
                        "session_inbox.legacy_actor_text_ingress",
                    session_id = %steer_session_id,
                    message_id = %envelope.id,
                    "observed legacy actor text ingress"
                );
                (
                    envelope,
                    None,
                    SessionActivationPolicy::InterruptSpecificWait,
                )
            }
            SteerMessage::DurableText { message_id, text } => {
                let envelope = legacy_instruction(&steer_session_id, text, Some(message_id));
                tracing::info!(
                    telemetry_event = "session_inbox.legacy_broker_steer_ingress",
                    session_id = %steer_session_id,
                    message_id = %envelope.id,
                    "admitting durable legacy broker steer ingress"
                );
                (
                    envelope,
                    None,
                    SessionActivationPolicy::InterruptSpecificWait,
                )
            }
            SteerMessage::SessionMessage(delivery) => {
                if !addressed_to(
                    &delivery,
                    &steer_session_id,
                    steer_activation_run_id.as_deref(),
                ) {
                    tracing::warn!(
                        expected_target = %steer_session_id,
                        delivery_target = %delivery.target_session_id,
                        envelope_target = %delivery.envelope.target_session_id,
                        "rejecting actor SessionInbox delivery for the wrong logical target"
                    );
                    continue;
                }

                let confirmation = confirmation(&delivery);
                (
                    delivery.envelope,
                    Some(confirmation),
                    delivery.activation_policy,
                )
            }
        };

        let receipt = match steer_inbox.deliver(&envelope).await {
            Ok(receipt) => receipt,
            Err(error) => {
                tracing::warn!(
                    session_id = %steer_session_id,
                    message_id = %envelope.id,
                    %error,
                    "actor SessionInbox delivery could not be admitted locally"
                );
                continue;
            }
        };
        if let Err(error) = steer_inbox
            .mark_activation_eligible(&steer_session_id, receipt.generation, activation_policy)
            .await
        {
            tracing::warn!(
                session_id = %steer_session_id,
                message_id = %envelope.id,
                %error,
                "actor SessionInbox delivery could not authorize its local safe boundary"
            );
            continue;
        }
        let Some(confirmation) = confirmation else {
            continue;
        };
        loop {
            match steer_inbox
                .was_admitted(&steer_session_id, &envelope.id)
                .await
            {
                Ok(true) => {
                    steer_events.confirm_session_message(confirmation).await;
                    break;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(
                        session_id = %steer_session_id,
                        message_id = %envelope.id,
                        %error,
                        "actor could not inspect local SessionInbox admission receipt"
                    );
                    break;
                }
            }
            tokio::select! {
                _ = done.cancelled() => break,
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_broker_text_replays_by_ingress_id_while_actor_text_stays_best_effort() {
        let received = || legacy_instruction("child", "continue".into(), Some("mail-42".into()));
        let durable = received();
        durable.validate().unwrap();
        assert_eq!(durable.id, received().id);
        assert_eq!(durable.correlation_id.as_deref(), Some("mail-42"));
        assert_eq!(
            durable.id,
            SessionMessageId::stable(
                "legacy_broker_steer",
                &serde_json::json!({"message_id":"mail-42"})
            )
        );
        let SessionMessageBody::RuntimeInstruction(instruction) = durable.body else {
            panic!("wrong message kind")
        };
        assert_eq!(instruction.instruction, "legacy_actor_steer");
        assert_eq!(
            instruction.data,
            Some(serde_json::json!({"broker_message_id":"mail-42"}))
        );
        let direct = || legacy_instruction("child", "continue".into(), None);
        direct().validate().unwrap();
        assert_ne!(direct().id, direct().id);
        assert!(direct().correlation_id.is_none());
    }

    #[test]
    fn claim_target_and_activation_must_agree_before_confirmation() {
        let mut delivery = SessionMessageDelivery {
            target_session_id: "child".into(),
            envelope: SessionMessageEnvelope::user_input("child", "next"),
            canonical_claim_generation: 9,
            activation_run_id: "active".into(),
            activation_policy: SessionActivationPolicy::InterruptSpecificWait,
        };
        let matches = |value: &SessionMessageDelivery| addressed_to(value, "child", Some("active"));
        assert!(matches(&delivery));
        assert!(!addressed_to(&delivery, "child", None));
        assert!(!addressed_to(&delivery, "child", Some("previous")));
        let receipt = confirmation(&delivery);
        assert_eq!(receipt.canonical_claim_generation, 9);
        assert_eq!(receipt.envelope_id, delivery.envelope.id.as_str());
        delivery.target_session_id = "other".into();
        assert!(!matches(&delivery));
        delivery.target_session_id = "child".into();
        delivery.envelope.target_session_id = "other".into();
        assert!(!matches(&delivery));
    }
}
