use super::*;

use super::request::Attempt;
use runner::session_setup::legacy_instruction::ExplicitActivationAttempt;

impl Pipeline<'_> {
    pub(super) async fn discovery_reply(
        &mut self,
        round: &Round,
        stream_output: StreamHandlingOutput,
        dispatch: &RoundToolDispatch,
    ) -> Result<TurnOutcome, AgentError> {
        let mixed_discovery = stream_output.tool_calls.len() > 1;
        let fingerprint = commit_sticky_fallback_discovery_round(
            stream_output,
            self.session,
            self.config,
            &dispatch.catalog,
        )
        .await?;
        if round.correction.is_some()
            && self
                .session
                .messages
                .last()
                .and_then(|result| result.tool_success)
                != Some(true)
        {
            return Err(AgentError::Tool(
                "Supervisor tool discovery did not complete in its correction round".into(),
            ));
        }
        if let Some(DiscoveryCorrection::Unloaded(name)) = &round.correction {
            let current =
                effective_callable_set_for_round(self.session, &dispatch.catalog, dispatch.mode);
            if !current.contains_execution_name(name) {
                return Err(AgentError::Tool(
                    "Supervisor discovery correction did not load the requested tool".into(),
                ));
            }
        }
        if mixed_discovery
            && self.session.supervisor_incarnation_id().is_some()
            && !self.max_rounds_summary_used
            && !self.budget_summary_used
        {
            if self.discovery_correction_used {
                return Err(AgentError::Tool(
                    "Supervisor tool discovery must run by itself; its correction was already used"
                        .into(),
                ));
            }
            self.discovery_correction_used = true;
            self.discovery_correction_pending = Some(DiscoveryCorrection::MixedBatch);
        }
        self.tool_policy_guard
            .begin_repeated_tool_round(self.turn_counter as usize);
        self.tool_policy_guard.observe_repeated_call(
            bamboo_domain::DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
            fingerprint,
        );

        round.record_text_completion(self.session, self.state);
        Ok(TurnOutcome::next_round())
    }

    pub(super) async fn tool_reply(
        &mut self,
        round: &Round,
        attempt: &Attempt,
        stream_output: StreamHandlingOutput,
        dispatch: &RoundToolDispatch,
        standalone_supervisor_spawn: bool,
        activation_attempt: Option<ExplicitActivationAttempt>,
    ) -> Result<Option<TurnOutcome>, AgentError> {
        let frame = runner::round_frame::RoundFrame {
            model_name: &self.state.model_name,
            session_id: &self.state.session_id,
            round_id: &round.id,
            turn: self.turn_counter as usize,
            debug_enabled: self.state.debug_logger.enabled,
            event_tx: self.event_tx,
            metrics_collector: self.state.metrics_collector.as_ref(),
            config: self.config,
            llm: &self.llm,
            tools: &self.tools,
        };

        #[cfg(test)]
        let injected_handler_error = take_test_post_llm_retry_failure(self.session);
        #[cfg(not(test))]
        let injected_handler_error: Option<AgentError> = None;
        let split_tool = round
            .split_request
            .as_ref()
            .and_then(|_| stream_output.tool_calls.first())
            .map(|call| (call.function.name.clone(), call.id.clone()));
        let before_tool = self.session.messages.len();
        let handler_result = match injected_handler_error {
            Some(error) => Err(error),
            None => {
                self.tool_policy_guard
                    .set_supervisor_spawn_route(standalone_supervisor_spawn);
                boxed_for_debug(|| {
                    handle_tool_calls_path(
                        &frame,
                        stream_output,
                        round.activity.token_usage(),
                        self.session,
                        &mut self.state.runtime_state,
                        &mut self.tool_policy_guard,
                        &self.state.auxiliary_models,
                        &self.state.model_name,
                        &mut self.state.task_context,
                        self.cancel_token,
                        round.output_limit_recovery.is_some(),
                        dispatch,
                        (round.output_limit_recovery.is_none() && round.split_request.is_none())
                            .then_some(&mut *self.receipt),
                    )
                })
                .await
            }
        };

        let batch = self.session.messages.get(before_tool..).unwrap_or_default();
        self.delivery.observe_tool_batch(batch);
        // A same-named foreign tool can return arbitrary JSON. Only native
        // shell receipts can drive host guidance or a reporting-only turn.
        self.acceptance
            .observe_tool_batch(if self.config.native_exec_guidance {
                batch
            } else {
                &[]
            });
        match handler_result {
            Ok(ToolTurn {
                outcome,
                observation,
                unloaded,
            }) => {
                self.pending_observation = observation;
                if !outcome.should_break
                    && round.split_request.is_none()
                    && !self.max_rounds_summary_used
                    && !self.budget_summary_used
                {
                    if let Some(name) = unloaded {
                        if round.previous_unloaded.as_ref() == Some(&name) {
                            self.discovery_correction_pending =
                                Some(DiscoveryCorrection::Unloaded(name));
                        } else {
                            self.last_unloaded = Some(name);
                        }
                    }
                }

                if !outcome.should_break {
                    if let Some(activation) = activation_attempt.as_ref() {
                        apply_successful_explicit_activation(self.session, activation)?;
                    }
                    if let (Some(split), Some((name, id))) =
                        (self.split_recovery.as_mut(), split_tool)
                    {
                        let confirmed =
                            self.session
                                .messages
                                .iter()
                                .skip(before_tool)
                                .any(|message| {
                                    execution::output_limit_split::confirms_tool_result(
                                        &name, &id, message,
                                    )
                                });
                        split.finish_step(confirmed);
                    }
                }
                Ok(Some(outcome))
            }
            Err(error) => {
                if round.disconnect.get().is_none()
                    && round.output_limit_recovery.is_none()
                    && should_retry_turn_error(&error)
                    && attempt.index < MAX_LLM_TURN_ATTEMPTS
                {
                    let delay_ms = self.rollback_attempt(attempt, true).await;
                    tracing::warn!(
                        turn_attempt = attempt.index,
                        turn_attempt_limit = attempt.limit,
                        "[{}] Turn {} post-LLM handling failed: {}. Retrying in {}ms",
                        self.state.session_id,
                        self.turn_counter + 1,
                        error,
                        delay_ms
                    );
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;

                    return Ok(None);
                }
                tracing::error!(
                    turn_attempt = attempt.index,
                    turn_attempt_limit = attempt.limit,
                    "[{}] Turn {} post-LLM handling failed terminally: {}",
                    self.state.session_id,
                    self.turn_counter + 1,
                    error,
                );

                Err(error)
            }
        }
    }
}
