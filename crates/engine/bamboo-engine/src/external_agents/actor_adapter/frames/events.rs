//! Private transcript fragments advance sequence numbers without becoming
//! public events. Even suppressed entries pass through the canonical router.
use super::*;

impl ActorDriveContext<'_> {
    pub(super) async fn event(
        &mut self,
        events: &mut Events,
        inputs: &mut Inputs,
        event: serde_json::Value,
    ) -> Result<(), AgentError> {
        if self.canonical_activation.is_some() {
            return Err(AgentError::LLM("remote_actor_event_batch_required".into()));
        }
        if events.local_history.is_some() {
            return Err(local_tool_history_unsupported());
        }
        if event.get("initial_input_control").is_some() {
            let bamboo_subagent::proto::InitialInputControl::Request { request } =
                bamboo_subagent::proto::InitialInputControl::decode(event)
                    .map_err(|_| plain_actor_unsupported())?
            else {
                return Err(plain_actor_unsupported());
            };
            if !events.handshake.posture_was_confirmed() || self.cancel_token.is_cancelled() {
                return Err(plain_actor_unsupported());
            }
            let activation = self.plain_input.ok_or_else(|| plain_actor_unsupported())?;
            let binding = self
                .session_inbox_runtime
                .ok_or_else(|| plain_actor_unsupported())?;
            let (run, _) = self.plain_run.ok_or_else(|| plain_actor_unsupported())?;
            // Exact retransmission may refer to an earlier
            // release while the next input is still waiting.
            // Every new request must match the ordered front.
            let previous = inputs
                .released
                .iter()
                .find(|(_, release)| release.request == request);
            let (claim, previous) = match previous {
                Some((claim, release)) => (claim.clone(), Some(release.clone())),
                None => (
                    inputs
                        .pending
                        .front()
                        .cloned()
                        .ok_or_else(|| plain_actor_unsupported())?,
                    None,
                ),
            };
            let release = activation
                .release_initial_input(
                    binding,
                    self.logical_session,
                    run,
                    self.execution_epoch,
                    &claim,
                    &request,
                    &mut self.expected_permission_posture,
                    previous.as_ref(),
                )
                .await?;
            if self.cancel_token.is_cancelled() {
                return Err(AgentError::Cancelled);
            }
            self.client
                .send(ParentFrame::InitialInputRelease {
                    release: release.clone(),
                })
                .await
                .map_err(|_| {
                    AgentError::LLM(
                        "Actor initial release unconfirmed; durable input is preserved".into(),
                    )
                })?;
            if previous.is_none() {
                let _ = inputs.pending.pop_front();
                inputs.released.push((claim, release));
            }
            return Ok(());
        }
        if self.expected_creation.is_some() {
            return Err(AgentError::LLM(
                "worker omitted required Child creation event identity".into(),
            ));
        }
        if event["type"] == bamboo_subagent::proto::LocalToolMessages::TYPE {
            return Ok(());
        }
        if event["type"] == "owned_readonly_transcript" {
            if self.plain_actor {
                return Err(plain_actor_unsupported());
            }
            return Ok(());
        }
        if self.plain_actor && !plain_actor_event(&event)? {
            return Ok(());
        }
        if let Some(activation) = self.plain_input {
            validate_directory_actor_event(
                activation.store.as_ref(),
                &activation.fence,
                self.logical_session,
                None,
            )
            .await?;
        }
        // Rolling-upgrade compatibility: old actors have no
        // route/sequence metadata, but retain the same typed
        // permission handshake and event validation.
        process_actor_event(
            event,
            events.strict,
            &mut events.handshake,
            self.expected_permission_posture.as_ref(),
            self.session_inbox_runtime,
            self.logical_session,
            self.event_tx,
            &mut events.display,
        )
        .await?;

        Ok(())
    }

    fn publishable(
        &mut self,
        events: &mut Events,
        committed_plan_calls: &HashMap<String, serde_json::Value>,
        event: &serde_json::Value,
    ) -> Result<bool, AgentError> {
        if event["type"] == bamboo_subagent::proto::WorkflowAgentUsage::TYPE {
            if events.observe_usage {
                if events.handshake.is_awaiting() {
                    return Err(plain_actor_unsupported());
                }
                let usage: bamboo_subagent::proto::WorkflowAgentUsage =
                    serde_json::from_value(event.clone()).map_err(|_| plain_actor_unsupported())?;
                let activation = self.activation_run_id.ok_or_else(plain_actor_unsupported)?;
                if !usage.matches(self.logical_session, activation) {
                    return Err(plain_actor_unsupported());
                }
                if self
                    .logical_session
                    .metadata
                    .contains_key(bamboo_subagent::proto::WORKFLOW_USAGE_OBSERVATION_KEY)
                {
                    return Err(plain_actor_unsupported());
                }
                self.logical_session.metadata.insert(
                    bamboo_subagent::proto::WORKFLOW_USAGE_OBSERVATION_KEY.into(),
                    serde_json::to_string(&usage).map_err(|_| plain_actor_unsupported())?,
                );
            }

            return Ok(false);
        }
        if let Some(collector) = events.local_history.as_mut() {
            if events.handshake.is_awaiting() && event["type"] != "permission_posture_activated" {
                return Err(local_tool_history_unsupported());
            }

            let mut publish = true;
            if self
                .logical_session
                .metadata
                .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            {
                publish = collector.ticket_event(event, committed_plan_calls)?;
            }

            // Always feed the local collector, even when the ticket projection was private.
            let collected = collector.event(event)?;
            if !publish || !collected {
                return Ok(false);
            }
        } else if event["type"] == bamboo_subagent::proto::LocalToolMessages::TYPE {
            return Ok(false);
        }
        if let Some(collector) = events.readonly.as_mut() {
            if events.handshake.is_awaiting() && event["type"] != "permission_posture_activated" {
                return Err(plain_actor_unsupported());
            }

            return collector.event(event);
        }
        if event["type"] == "owned_readonly_transcript" {
            if self.plain_actor {
                return Err(plain_actor_unsupported());
            }
            return Ok(false);
        }
        if self.plain_actor {
            return plain_actor_event(event);
        }
        Ok(true)
    }

    pub(super) async fn batch(
        &mut self,
        events: &mut Events,
        committed_plan_calls: &HashMap<String, serde_json::Value>,
        batch: ActorEventBatch,
    ) -> Result<(), AgentError> {
        let child_session_id = self.child_session_id;
        validate_actor_event_batch(
            &batch,
            self.logical_session,
            self.parent_session_id,
            self.activation_run_id,
            self.execution_epoch,
            self.expected_source_actor_id,
            self.expected_creation,
        )?;
        let canonical_fence = self
            .plain_input
            .map(|activation| &activation.fence)
            .or(self.canonical_activation);
        let canonical_store = self
            .plain_input
            .map(|activation| activation.store.as_ref())
            .or(self.actor_directory_store);
        let directory_entry = if let (Some(store), Some(fence)) = (canonical_store, canonical_fence)
        {
            let entry = validate_directory_actor_event(
                store,
                fence,
                self.logical_session,
                batch.activation_id.as_deref(),
            )
            .await?;
            if self.canonical_placement_ref.is_some_and(|expected| {
                entry
                    .activation
                    .as_ref()
                    .and_then(|activation| activation.placement_ref.as_ref())
                    != Some(expected)
            }) {
                return Err(AgentError::LLM("remote_actor_placement_ref_changed".into()));
            }
            Some(entry)
        } else {
            None
        };
        if let (Some(entry), Some(fence)) = (&directory_entry, canonical_fence) {
            if events.router.is_none() {
                events.router = Some(
                    ActorEventRouter::new(
                        entry,
                        fence,
                        self.execution_epoch,
                        events.strict && events.handshake.is_awaiting(),
                    )
                    .map_err(actor_event_route_error)?,
                );
            }
        }
        if self.local_history_tools.is_some()
            && (batch.first_seq != events.next_sequence
                || batch.qos != bamboo_subagent::ActorEventQos::Durable
                || batch.last_seq == u64::MAX)
        {
            return Err(local_tool_history_unsupported());
        }
        if batch.last_seq < events.next_sequence {
            return Ok(());
        }
        if batch.first_seq > events.next_sequence {
            if self.plain_actor {
                return Err(AgentError::LLM(
                    "actor event sequence gap; authoritative session snapshot is required".into(),
                ));
            }
            tracing::warn!(
                child_session_id,
                expected_seq = events.next_sequence,
                received_seq = batch.first_seq,
                "actor event sequence gap; authoritative session snapshot is required"
            );
            // A missing ToolStart may have reused an earlier
            // call ID for a private browser download. No prior
            // identity remains safe for display after a gap.
            events.display.fail_closed();
        }
        let skip = events
            .next_sequence
            .saturating_sub(batch.first_seq)
            .min(batch.events.len() as u64) as usize;
        for (offset, event) in batch.events.into_iter().enumerate().skip(skip) {
            let seq = batch.first_seq + offset as u64;

            let publish = self.publishable(events, committed_plan_calls, &event)?;
            if let (Some(router), Some(entry), Some(fence)) = (
                events.router.as_mut(),
                directory_entry.as_ref(),
                canonical_fence,
            ) {
                let typed = if publish {
                    Some(
                        serde_json::from_value::<AgentEvent>(event.clone())
                            .map_err(|_| plain_actor_unsupported())?,
                    )
                } else {
                    None
                };
                match router
                    .route(entry, fence, self.execution_epoch, seq, typed)
                    .map_err(actor_event_route_error)?
                {
                    ActorEventRoute::Publish(envelope) => {
                        let tool = self
                            .actor_event_observer
                            .and_then(|_| ChildToolObservation::project(&envelope.payload));
                        let public_event = self
                            .actor_event_observer
                            .filter(|_| {
                                tool.is_some() || envelope.class != ActorEventClass::Ephemeral
                            })
                            .map(|_| PublicActorEvent::from(envelope.as_ref()));
                        tracing::trace!(
                            actor_id = %envelope.actor_id,
                            event_id = %envelope.event_id,
                            class = ?envelope.class,
                            "publishing canonical Actor event"
                        );
                        process_typed_actor_event(
                            envelope.payload,
                            &mut events.handshake,
                            self.expected_permission_posture.as_ref(),
                            self.session_inbox_runtime,
                            self.logical_session,
                            self.event_tx,
                            &mut events.display,
                        )
                        .await?;
                        if let (Some(observer), Some(public_event)) =
                            (self.actor_event_observer, public_event)
                        {
                            if let Some(tool) = tool {
                                observer.observe_tool(public_event.clone(), tool);
                            }
                            if public_event.class != PublicActorEventClass::Ephemeral {
                                observer.publish(public_event);
                            }
                        }
                    }
                    ActorEventRoute::Duplicate | ActorEventRoute::Suppressed => {}
                }
            } else if publish {
                process_actor_event(
                    event,
                    events.strict,
                    &mut events.handshake,
                    self.expected_permission_posture.as_ref(),
                    self.session_inbox_runtime,
                    self.logical_session,
                    self.event_tx,
                    &mut events.display,
                )
                .await?;
            }
            events.next_sequence = seq.saturating_add(1);
        }
        Ok(())
    }

    pub(super) async fn admitted(
        &mut self,
        inputs: &mut Inputs,
        confirmation: bamboo_subagent::proto::SessionMessageAdmissionConfirmation,
    ) -> Result<(), AgentError> {
        let child_session_id = self.child_session_id;
        let remote_claim_fence = self.actor_directory_store.zip(self.canonical_activation);
        if let Some(activation) = self.plain_input {
            if activation.initial_release_required {
                return Err(plain_actor_unsupported());
            }
            let binding = self
                .session_inbox_runtime
                .ok_or_else(|| plain_actor_unsupported())?;
            let run_id = self
                .activation_run_id
                .ok_or_else(|| plain_actor_unsupported())?;
            let claim = inputs
                .pending
                .front()
                .ok_or_else(|| plain_actor_unsupported())?;
            activation
                .confirm_input(binding, self.logical_session, run_id, claim, &confirmation)
                .await?;
            let _ = inputs.pending.pop_front();
            return Ok(());
        }
        let Some(binding) = self.session_inbox_runtime else {
            tracing::warn!(
                child_session_id,
                "ignoring SessionInbox confirmation without a runtime binding"
            );
            return Ok(());
        };
        let Some(bound_run_id) = self.activation_run_id else {
            tracing::warn!(
                child_session_id,
                "ignoring SessionInbox confirmation without an activation owner"
            );
            return Ok(());
        };
        let Some(claim) = inputs.inflight.front() else {
            tracing::warn!(
                child_session_id,
                envelope_id = %confirmation.envelope_id,
                "rejecting stale SessionInbox confirmation with no in-flight canonical claim"
            );
            return Ok(());
        };
        let exact = confirmation.target_session_id == self.logical_session.id
            && confirmation.envelope_id == claim.envelope.id.as_str()
            && confirmation.canonical_claim_generation == claim.generation
            && confirmation.activation_run_id == bound_run_id;
        if !exact
            || !binding
                .router
                .owns_run(&self.logical_session.id, bound_run_id)
                .await
        {
            tracing::warn!(
                child_session_id,
                expected_target = %self.logical_session.id,
                received_target = %confirmation.target_session_id,
                expected_envelope_id = %claim.envelope.id,
                received_envelope_id = %confirmation.envelope_id,
                expected_generation = claim.generation,
                received_generation = confirmation.canonical_claim_generation,
                expected_run_id = bound_run_id,
                received_run_id = %confirmation.activation_run_id,
                "rejecting stale or mismatched SessionInbox admission confirmation"
            );
            return Ok(());
        }
        let claim = inputs
            .inflight
            .pop_front()
            .expect("validated in-flight canonical claim");
        // On failure the durable canonical cur file remains
        // recoverable for the next owner.
        checkpoint_and_ack_canonical_claim(
            binding,
            self.logical_session,
            &claim,
            remote_claim_fence,
        )
        .await?;
        // Ordered single-consumer: only after the exact prior
        // claim is checkpointed+acked may the driver claim and
        // forward the next envelope.
        if inputs.inflight.is_empty() {
            forward_next_canonical_claim(
                self.client,
                binding,
                self.logical_session,
                bound_run_id,
                &mut inputs.inflight,
                remote_claim_fence,
            )
            .await?;
        }

        Ok(())
    }
}
