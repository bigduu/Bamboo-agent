//! Streaming, retention of interrupted text, releasing buffered tool
//! responses and binding lesson receipts have deliberately different gates.
use super::*;

#[derive(Debug, Clone, Copy)]
pub(super) struct Replies {
    pub(super) visible: bool,
    pub(super) preserve_partial: bool,
    buffered_tools: bool,
    private_plan: bool,
    private_delivery: bool,
}

impl Replies {
    pub(super) fn new(
        policy: RoundRecoveryPolicy<'_>,
        activation_pending: bool,
        final_evidence: bool,
    ) -> Self {
        let buffered = policy.acceptance.buffers_reply();
        let private_plan = policy.task_split.is_some_and(|split| split.private_plan);
        let private_delivery = policy.private_delivery_reply;
        let ordinary = !policy.tools_disabled() && !private_delivery;
        let preserve_partial = ordinary && !private_plan && !buffered;
        Self {
            visible: preserve_partial && !activation_pending && !final_evidence,
            preserve_partial,
            buffered_tools: ordinary && !activation_pending && (final_evidence || buffered),
            private_plan,
            private_delivery,
        }
    }

    async fn release(
        &self,
        event_tx: &mpsc::Sender<AgentEvent>,
        stream_output: &mut StreamHandlingOutput,
        rejected: bool,
    ) {
        if self.buffered_tools && !rejected && !stream_output.tool_calls.is_empty() {
            if !stream_output.reasoning_content.is_empty() {
                ensure_identity(stream_output);
            }
            if let Some(identity) = stream_output.visible_message.as_ref() {
                crate::runtime::stream::handler::publish_buffered_response(
                    event_tx,
                    identity,
                    &stream_output.content,
                    Some(&stream_output.reasoning_content),
                )
                .await;
            }
        }
    }
}

fn ensure_identity(stream_output: &mut StreamHandlingOutput) {
    if stream_output.visible_message.is_none() {
        let message = Message::assistant(String::new(), None);
        stream_output.visible_message =
            Some(crate::runtime::stream::handler::VisibleMessageIdentity {
                message_id: message.id,
                created_at: message.created_at,
            });
    }
}

impl<'a> Call<'a> {
    fn remember_response(&self, session: &mut Session, stream_output: &StreamHandlingOutput) {
        let acceptance = self.policy.acceptance;
        let continuation_enabled = self.continuation_enabled;
        let response_id = stream_output.response_id.as_deref().map(str::trim);
        // A discarded draft must not become the next provider request's prefix.
        let provisional =
            acceptance == AcceptanceStage::Buffer && stream_output.tool_calls.is_empty();
        match response_id.filter(|id| !provisional && continuation_enabled && !id.is_empty()) {
            Some(id) => {
                session.metadata.insert(
                    SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY.to_string(),
                    id.to_string(),
                );
            }
            None => {
                session
                    .metadata
                    .remove(SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
            }
        }
    }

    pub(super) async fn accepted(
        &self,
        session: &mut Session,
        mut request: Fitted<'a>,
        accepted: Accepted<'a>,
    ) -> Outcome {
        let frame = self.frame;
        let config = self.config;
        let session_id = self.frame.session_id;
        let provider_name = self.frame.provider_name;
        let provider_type = self.frame.provider_type;
        let model = self.frame.model;
        let event_tx = self.frame.event_tx;

        let replies = accepted.replies;
        let prepared_envelope = &request.prepared_envelope;
        let completion = &accepted.completion;
        // A successful stream bootstrap is the first point at which the final
        // provider-visible PromptIR is known to have been accepted. Capture the
        // typed fresh-selection snapshot once here; retries with the same round id
        // are harmless because SQLite atomically preserves the first snapshot.
        // Historical compact text already present in the append-only context ledger
        // is intentionally not reparsed or backfilled into this round's observation.
        if let (Some(collector), Some(exposure)) = (
            config.metrics_collector.as_ref(),
            frame.prompt_memory_exposure,
        ) {
            collector.prompt_memory_exposure(exposure.provenance.observation(
                exposure.round_id,
                session_id,
                chrono::Utc::now(),
            ));
        }

        let accepted_lessons = frame.prompt_memory_exposure.and_then(|exposure| {
            let lessons = exposure.provenance.accepted_lessons(
                prepared_envelope.lessons_sha256,
                &completion.visible_prompt_lines(),
            )?;
            if let Some(collector) = &config.metrics_collector {
                collector.record_prompt_lessons(lessons.counts());
            }
            Some((exposure.round_id, lessons))
        });

        self.initial_usage(session, &request);
        let Decoded {
            output: mut stream_output,
            reads,
            completion,
            retry_log,
            accounting,
        } = self.consume(session, &mut request, accepted).await?;
        let Accounting {
            observation,
            guard: mut usage_guard,
            journal,
            ..
        } = accounting;
        let frame_snapshot = &journal.frame_snapshot;
        let Fitted {
            prepared_envelope,
            prepared_context,
            final_usage,
            mut tool_dispatch,
            ..
        } = request;
        let RoundRecoveryPolicy {
            task_split,
            standalone_discovery,
            retry: recovery,
            ..
        } = self.policy;
        let tools_disabled = self.policy.tools_disabled();
        let finish_reason = completion.finish_reason();
        let incomplete_recovery = recovery.is_some() && !completion.has_recovery_completion();
        let (status, outcome) =
            if finish_reason == REASONING_REPETITION_FINISH_REASON || incomplete_recovery {
                (
                    bamboo_domain::ModelCallStatus::Error,
                    bamboo_infrastructure::telemetry::Outcome::ProviderError,
                )
            } else {
                (
                    bamboo_domain::ModelCallStatus::Success,
                    bamboo_infrastructure::telemetry::Outcome::Success,
                )
            };
        let response_rejected = tool_dispatch.desktop_error.is_some()
            || finish_reason == REASONING_REPETITION_FINISH_REASON
            || lifecycle::rejected_output_limit(
                &stream_output,
                finish_reason,
                task_split.is_some() || tools_disabled,
            );
        // Receipt classification conveys no dispatch permission. The policy
        // pipeline rechecks the actual calls after any response transformations.
        let read_usage = frame
            .output_limit_recovery
            .and_then(|policy| policy.observation_tools)
            .filter(|_| {
                matches!(status, bamboo_domain::ModelCallStatus::Success)
                    && !response_rejected
                    && !config
                        .hook_runner
                        .has_hooks_for(bamboo_domain::AgentHookPoint::AfterModelCallUsage)
            })
            .filter(|plan| {
                runner::observation::Observation::eligible(
                    config,
                    plan.tools,
                    session,
                    &stream_output,
                )
            })
            .map(|plan| plan.receipt);
        if !response_rejected && matches!(status, bamboo_domain::ModelCallStatus::Success) {
            if let Some(reads) = reads {
                tool_dispatch.reads = reads.completed;
            }
        }
        // Only hook-free native observations can publish in-memory counters
        // independently of the receipt. Keep the exact provider evidence.
        let pending = read_usage.and_then(|receipt| {
            usage_guard
                .provider_call(&status, stream_output.provider_usage, &completion)
                .map(|(_, call)| (receipt, call))
        });
        let model_call = if pending.is_some() {
            usage_guard.publish(status, stream_output.provider_usage)
        } else {
            usage_guard
                .finish(status, stream_output.provider_usage, &completion)
                .await?
        };
        if let Some(usage) = reported_token_usage(stream_output.provider_usage) {
            observation.model_usage(&usage);
        }
        if let Some(frame) = frame_snapshot
            .as_ref()
            .filter(|_| observation.is_recording())
        {
            observation.finish_with_frame(
                outcome,
                Arc::clone(frame),
                prepared_envelope.prefix_epoch,
                prepared_envelope.prefix_reset_reason,
                (provider_name, provider_type, model),
            );
        } else {
            observation.finish(outcome);
        }

        replies
            .release(event_tx, &mut stream_output, response_rejected)
            .await;
        self.write_usage(
            session,
            &stream_output,
            &usage_guard,
            journal,
            model_call,
            pending,
        )
        .await?;
        let accepted_reply = !response_rejected && !incomplete_recovery && !replies.private_plan;
        if accepted_reply && (!standalone_discovery || !stream_output.tool_calls.is_empty()) {
            self.remember_response(session, &stream_output);
        }
        // Bind only this successful attempt. Failed/replaced drafts without a
        // matching committed assistant message remain unreadable to the Host.
        if let (Some((round_id, lessons)), Some(store)) =
            (accepted_lessons, &config.project_dream_store)
        {
            if accepted_reply && !replies.private_delivery {
                // Tool-only turns have no streamed text but do commit an assistant.

                if !stream_output.tool_calls.is_empty() {
                    ensure_identity(&mut stream_output);
                }
                if let Some(reply) = &stream_output.visible_message {
                    store.record_lesson_exposure(lessons.for_reply(
                        session,
                        round_id,
                        &reply.message_id,
                        &stream_output.content,
                    ));
                }
            }
        }

        let llm_duration = self.started.elapsed().as_millis();
        let prompt_tokens = if response_rejected || recovery.is_some() {
            u64::from(final_usage.input_tokens)
        } else {
            estimate_prompt_tokens(&prepared_context.messages)
        };

        Ok((
            (
                stream_output,
                llm_duration,
                prompt_tokens,
                completion,
                tool_dispatch,
            ),
            retry_log,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visibility_retention_and_buffered_tools_follow_separate_rules() {
        for acceptance in [
            AcceptanceStage::Off,
            AcceptanceStage::Guide,
            AcceptanceStage::SharedPremise,
            AcceptanceStage::Buffer,
            AcceptanceStage::Review,
        ] {
            for flags in 0u8..32 {
                let activation = flags & 1 != 0;
                let evidence = flags & 2 != 0;
                let private_plan = flags & 4 != 0;
                let cap = flags & 8 != 0;
                let delivery = flags & 16 != 0;
                let policy = RoundRecoveryPolicy {
                    acceptance,
                    round_cap_summary: cap,
                    task_split: private_plan.then_some(lifecycle::TaskSplitPrompt {
                        advisory: "",
                        private_plan,
                    }),
                    private_delivery_reply: delivery,
                    ..Default::default()
                };
                let replies = Replies::new(policy, activation, evidence);
                let tools_disabled = cap || acceptance == AcceptanceStage::Review;
                let buffer = matches!(
                    acceptance,
                    AcceptanceStage::Buffer | AcceptanceStage::Review
                );
                assert_eq!(
                    replies.visible,
                    !activation
                        && !buffer
                        && !evidence
                        && !private_plan
                        && !tools_disabled
                        && !delivery
                );
                assert_eq!(
                    replies.preserve_partial,
                    !private_plan && !buffer && !tools_disabled && !delivery
                );
                assert_eq!(
                    replies.buffered_tools,
                    (evidence || buffer) && !activation && !tools_disabled && !delivery
                );
            }
        }
    }
}
