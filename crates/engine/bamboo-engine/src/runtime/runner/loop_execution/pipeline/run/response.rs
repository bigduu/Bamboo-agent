use super::*;

use super::reply::TextReply;
use super::request::Attempt;

impl TurnOutcome {
    pub(super) fn next_round() -> Self {
        Self {
            should_break: false,
            sent_complete: false,
        }
    }
}

impl Pipeline<'_> {
    /// Restore owned arguments and account for the billed stream before any
    /// validation gate can reject, split or retry it.
    pub(super) async fn process_response(
        &mut self,
        round: &mut Round,
        attempt: &Attempt,
        llm_output: RoundLlmExecutionOutput,
    ) -> AttemptResult<Option<TurnOutcome>> {
        let mut stream_output = llm_output.stream_output;
        // Names alone do not establish ownership. A plugin can shadow Read.
        // Resolve complete arguments before admission, approvals and persistence.
        for call in &mut stream_output.tool_calls {
            let name = &call.function.name;
            if self
                .tools
                .exact_tool_owner(name)
                .is_some_and(|owner| owner.local_tool_is_native_builtin(name))
            {
                llm_output
                    .restore
                    .tool_arguments(name, &mut call.function.arguments);
            }
        }
        drop(llm_output.restore);
        // Capture before any field is moved out of `stream_output` below.
        round.had_tool_calls = round_counts_as_progress(
            &stream_output.tool_calls,
            &stream_output.provider_transcript_items,
        );
        // Every successful provider call is billed, including an explicit
        // activation attempt that the fail-closed guard rejects below.
        round
            .activity
            .absorb_attempt(&stream_output, llm_output.attempt_usage);
        // Never dispatch or persist a tool action from a reporting-only review,
        // even if a provider ignores the empty catalog.

        if round.reporting_only() {
            if !stream_output.tool_calls.is_empty() {
                return Err(AgentError::Tool(
                    "Tool calls are disabled during final acceptance reporting".into(),
                )
                .into());
            }
            if let Some(error) = llm_output.terminal_validation_error {
                return Err(error.into());
            }
        }
        let private_draft = if self.delivery.private_reply {
            // Keep the provider's tool calls and native tool transcript.
            // The public reply comes from the admitted Worker report.
            let draft = stream_output.tool_calls.is_empty().then(|| {
                (
                    std::mem::take(&mut stream_output.content),
                    std::mem::take(&mut stream_output.reasoning_content),
                    stream_output.reasoning_signature.take(),
                )
            });
            stream_output.content.clear();
            stream_output.reasoning_content.clear();
            stream_output.reasoning_signature = None;
            stream_output.visible_message = None;
            draft
        } else {
            None
        };

        if self.max_rounds_summary_used {
            return self
                .round_cap_summary(
                    round,
                    stream_output.content,
                    llm_output.terminal_validation_error.is_some(),
                )
                .await
                .map(Some)
                .map_err(AttemptError::Terminal);
        }
        if let Some(split) = self.split_recovery.as_mut() {
            split.prompt_floor = split
                .prompt_floor
                .max(llm_output.attempt_usage.prompt_tokens);
        }
        let validation_error = llm_output.terminal_validation_error.or_else(|| {
            round.output_limit_recovery?;
            let limit = self.recovery_token_limit?;

            let spent = round.spent(self.state);
            (run_tokens_used(&spent) > limit).then(|| {
                AgentError::Budget(
                    "output-limit recovery exceeded its token budget on reported usage".into(),
                )
            })
        });
        if let Some(error) = validation_error {
            return self
                .rejected_response(
                    round,
                    attempt,
                    error,
                    stream_output.visible_message,
                    llm_output.can_resume_truncated_messages,
                    llm_output.attempt_usage.prompt_tokens,
                    llm_output.output_limit_recovery,
                )
                .await
                .map_err(AttemptError::Terminal);
        }
        if let (Some((stage, _)), Some(split)) =
            (round.split_request.as_ref(), self.split_recovery.as_mut())
        {
            let max_tools = usize::from(*stage == SplitStage::Work);
            let invalid_tool = stream_output.tool_calls.len() > max_tools
                || stream_output
                    .tool_calls
                    .iter()
                    .any(|call| execution::output_limit_split::forbidden_tool(&call.function.name))
                || stream_output.provider_transcript_items.iter().any(|item| {
                    item.kind().is_discovery()
                        || (max_tools == 0
                            && matches!(
                                item.kind(),
                                ProviderTranscriptItemKind::AnthropicToolUse
                                    | ProviderTranscriptItemKind::OpenAiFunctionCall
                            ))
                });
            if invalid_tool {
                if let Some(visible) = stream_output.visible_message {
                    let _ = self
                        .event_tx
                        .send(AgentEvent::VisibleMessageDiscard {
                            message_id: visible.message_id,
                        })
                        .await;
                }
                return Err(AgentError::LLMNonRetryable(
                    "output-limit task recovery rejected a tool outside the current step".into(),
                )
                .into());
            }

            if *stage == SplitStage::Plan {
                split.accept_plan(&stream_output.content)?;
                round.record_text_completion(self.session, self.state);
                return Ok(Some(TurnOutcome::next_round()));
            }
            if *stage == SplitStage::Work && stream_output.tool_calls.is_empty() {
                let confirmed_checkpoint = stream_output
                    .content
                    .trim()
                    .strip_prefix("CHECKPOINT:")
                    .is_some_and(|evidence| !evidence.trim().is_empty());
                let reasoning = (!stream_output.reasoning_content.trim().is_empty())
                    .then_some(stream_output.reasoning_content);
                let mut checkpoint = assistant_with_visible_identity(
                    Message::assistant_with_reasoning(stream_output.content, None, reasoning)
                        .with_reasoning_signature(stream_output.reasoning_signature),
                    stream_output.visible_message,
                );
                checkpoint.phase = Some(bamboo_domain::MessagePhase::Commentary);

                commit_assistant_message(
                    self.session,
                    checkpoint,
                    &mut Some(stream_output.provider_transcript_items),
                )?;
                split.finish_step(confirmed_checkpoint);
                round.record_text_completion(self.session, self.state);
                return Ok(Some(TurnOutcome::next_round()));
            }
        }
        if round.correction.is_some() && stream_output.tool_calls.is_empty() {
            if let Some(visible) = stream_output.visible_message {
                let _ = self
                    .event_tx
                    .send(AgentEvent::VisibleMessageDiscard {
                        message_id: visible.message_id,
                    })
                    .await;
            }
            return Err(AgentError::Tool(
                "Supervisor tool discovery correction returned no tool call".into(),
            )
            .into());
        }

        let activation_attempt =
            validate_explicit_activation_first_step(self.session, &stream_output.tool_calls)?;
        // Only a validated, accepted output can authorize its Gold route.
        if let Some(attempt) = llm_output.host_gold_attempt.as_ref() {
            attempt.accept();
        }

        if stream_output.tool_calls.is_empty() {
            let reply = TextReply {
                stream_output,
                private_draft,
                prompt_tokens: llm_output.prompt_tokens,
                completion_tokens: llm_output.completion_tokens,
                output_truncated: llm_output.output_truncated,
            };
            return self
                .text_reply(round, reply, &llm_output.tool_dispatch.catalog)
                .await
                .map(Some);
        }
        if llm_output.tool_dispatch.fallback_discovery
            && (round.correction.is_some()
                || stream_output.tool_calls.iter().any(|call| {
                    call.function.name == bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME
                }))
        {
            return self
                .discovery_reply(round, stream_output, &llm_output.tool_dispatch)
                .await
                .map(Some)
                .map_err(AttemptError::Terminal);
        }
        self.tool_reply(
            round,
            attempt,
            stream_output,
            &llm_output.tool_dispatch,
            llm_output.standalone_supervisor_spawn,
            activation_attempt,
        )
        .await
        .map_err(AttemptError::Terminal)
    }

    async fn round_cap_summary(
        &mut self,
        round: &Round,
        content: String,
        invalid: bool,
    ) -> Result<TurnOutcome, AgentError> {
        // A provider may disregard the empty catalog. Don't persist
        // its tool calls or native items as unpaired transcript actions.
        if !self.delivery.private_reply {
            if self.cancel_token.is_cancelled() {
                return Err(AgentError::Cancelled);
            }
            let content = if invalid || content.trim().is_empty() {
                "The round limit was reached before a complete progress summary was available. \
                         Work completed so far remains available."
                    .into()
            } else {
                content
            };
            let mut message = Message::assistant(content, None);
            // Persist the stop reason on this exact answer. A later
            // run can clear the session-level reason before replay.
            message.metadata = Some(serde_json::json!({"round_limit_summary": true}));
            let answer_id = message.id.clone();
            publish_buffered_message(self.event_tx, &message).await;
            self.session.add_message(message);
            record_root_final_message_candidate(self.session, self.config, &answer_id);
            self.state.final_reply_id = Some(answer_id);
        }

        round.record_text_completion(self.session, self.state);
        Ok(TurnOutcome {
            should_break: true,
            sent_complete: false,
        })
    }

    fn record_interrupted(&self, round: &Round, error: &AgentError) {
        runner::metrics_lifecycle::record_round_completed(
            self.state.metrics_collector.as_ref(),
            &round.id,
            &self.state.session_id,
            self.session.messages.len() as u32,
            MetricsRoundStatus::Error,
            round.activity.token_usage(),
            0,
            0,
            Some(error.to_string()),
        );
    }

    async fn rejected_response(
        &mut self,
        round: &mut Round,
        attempt: &Attempt,
        error: AgentError,
        visible_message: Option<VisibleMessageIdentity>,
        can_resume_truncated_messages: bool,
        prompt_tokens: u64,
        next: Option<OutputLimitRecovery>,
    ) -> Result<Option<TurnOutcome>, AgentError> {
        let reasoning_repeated = matches!(error, AgentError::ReasoningRepetition { .. });
        let response_rejected =
            reasoning_repeated || matches!(error, AgentError::OutputTokenLimit { .. });
        if round.output_limit_recovery.is_some() || response_rejected || round.correction.is_some()
        {
            if let Some(visible) = visible_message {
                let _ = self
                    .event_tx
                    .send(AgentEvent::VisibleMessageDiscard {
                        message_id: visible.message_id,
                    })
                    .await;
            }
        }
        if round.correction.is_some() {
            return Err(error);
        }
        if matches!(round.split_request.as_ref(), Some((SplitStage::Plan, _)))
            && can_resume_truncated_messages
        {
            // The model has already spent its single planning request.
            // Try one bounded action using the existing checkpoint.
            self.split_recovery
                .as_mut()
                .expect("planning belongs to an active split")
                .continue_after_truncated_plan();

            self.record_interrupted(round, &error);
            tracing::info!(
                session_id = %self.state.session_id,
                "Continuing with one action after the recovery plan was interrupted"
            );

            return Ok(Some(TurnOutcome::next_round()));
        }
        if response_rejected && round.split_request.is_none() && round.disconnect.get().is_none() {
            let reasoning_only = reasoning_repeated
                || matches!(
                    error,
                    AgentError::OutputTokenLimit {
                        reasoning_only: true,
                        ..
                    }
                );

            let spent = round.spent(self.state);
            round.previous_prompt_tokens = round.previous_prompt_tokens.max(prompt_tokens);
            let remaining_tokens = self
                .recovery_token_limit
                .map(|limit| limit.saturating_sub(run_tokens_used(&spent)));
            let can_afford = |policy: OutputLimitRecovery, requests: u64| {
                remaining_tokens.is_none_or(|remaining| {
                    policy.output_limit().is_some_and(|output| {
                        round
                            .previous_prompt_tokens
                            .saturating_add(output)
                            .saturating_mul(requests)
                            <= remaining
                    })
                }) && check_run_budget_exceeded(&spent, &self.config.run_budget).is_none()
            };
            let split_candidate = next
                .filter(|candidate| reasoning_repeated || candidate.prefers_task_split())
                .or_else(|| {
                    round
                        .output_limit_recovery
                        .filter(|attempt| reasoning_only && attempt.is_convergence())
                })
                .filter(|candidate| candidate.allows_task_split());

            if let Some(candidate) = split_candidate {
                if can_afford(candidate, 2)
                    && can_extend_ordinary_run(
                        self.session,
                        self.config,
                        &self.state.runtime_state,
                        self.turn_counter,
                        2,
                    )
                {
                    self.split_recovery = Some(SplitRecovery::new(
                        candidate.for_task_split(),
                        round.previous_prompt_tokens,
                    ));

                    self.record_interrupted(round, &error);
                    abort_in_flight_evaluations(
                        self.state,
                        self.event_tx,
                        "output_limit_task_split",
                    )
                    .await;
                    tracing::info!(
                        session_id = %self.state.session_id,
                        "Splitting unfinished work after an interrupted response"
                    );

                    return Ok(Some(TurnOutcome::next_round()));
                }
            }
            if let Some(recovery) = next.filter(|candidate| {
                !reasoning_repeated
                    && (reasoning_only || candidate.is_truncated_client_tool_retry())
                    && attempt.index + usize::from(round.overflow_recovery_attempted)
                        < MAX_LLM_TURN_ATTEMPTS
            }) {
                if can_afford(recovery, 1) {
                    round.output_limit_recovery = Some(recovery);
                    tracing::info!(
                        convergence = recovery.is_convergence(),
                        truncated_client_tool = recovery.is_truncated_client_tool_retry(),
                        "Retrying an output-limited response"
                    );

                    return Ok(None);
                }
            }
            tracing::warn!(
                session_id = %self.state.session_id,
                ?remaining_tokens,
                recovery_available = next.is_some() || split_candidate.is_some(),
                "Recovery could not start under the current request and run limits"
            );
        }

        Err(error)
    }
}
