use super::*;

use super::request::Attempt;

impl Pipeline<'_> {
    pub(super) async fn wait_for_retry(&self, delay_ms: u64) -> Result<(), AgentError> {
        tokio::select! {
            _ = self.cancel_token.cancelled() => Err(AgentError::Cancelled),
            _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => Ok(()),
        }
    }

    /// Both provider and handler retries roll back the same tentative output.
    /// Their delay cancellation rules remain independent.
    pub(super) async fn rollback_attempt(&mut self, attempt: &Attempt, after_stream: bool) -> u64 {
        if let Some(message_id) =
            runner::round_lifecycle::discard_latest_interrupted_assistant_output(
                self.session,
                attempt.tail.as_deref(),
            )
        {
            if self
                .event_tx
                .send(AgentEvent::VisibleMessageDiscard { message_id })
                .await
                .is_err()
            {
                if after_stream {
                    tracing::warn!(
                        "[{}] event channel closed; visible post-LLM retry rollback was not broadcast",
                        self.state.session_id
                    );
                } else {
                    tracing::warn!(
                        "[{}] event channel closed; visible retry rollback was not broadcast",
                        self.state.session_id
                    );
                }
            }
        }
        LLM_RETRY_BASE_DELAY_MS * (1u64 << (attempt.index - 1))
    }

    /// Some(output) is the already billed recovery response. None requests
    /// another attempt under the current round's unchanged allowance.
    pub(super) async fn recover_request(
        &mut self,
        round: &mut Round,
        attempt: &Attempt,
        tool_schemas: &[ToolSchema],
        error: AgentError,
    ) -> AttemptResult<Option<RoundLlmExecutionOutput>> {
        if let Some(retry) = round.disconnect.get() {
            if attempt.index != 1 {
                return Err(error.into());
            }
            let usage = retry.usage;
            round.activity.absorb_usage(usage);
            let delay = Duration::from_millis(LLM_RETRY_BASE_DELAY_MS);
            let remaining = retry.permit.remaining();
            if remaining <= delay
                || self
                    .config
                    .run_deadline
                    .is_some_and(|d| d.remaining() <= delay + d.delivery_reserve())
            {
                let reason = if remaining <= delay {
                    "connector_deadline"
                } else {
                    "run_deadline"
                };
                tracing::warn!(
                    "headless_stream_disconnect: denied reason={} managed_requests=1 connector_remaining_ms={}",
                    reason, remaining.as_millis(),
                );
                return Err(error.into());
            }
            self.disconnect_retried = true;
            round.previous_prompt_tokens = usage.prompt_tokens;
            tracing::warn!(
                turn = self.turn_counter + 1,
                turn_attempt = attempt.index,
                turn_attempt_limit = attempt.limit,
                retry_delay_ms = LLM_RETRY_BASE_DELAY_MS,
                trigger = if matches!(error, AgentError::StreamTimeout(_)) {
                    "no_semantic_output"
                } else {
                    "private_disconnect"
                },
                "headless_stream_disconnect: retrying interrupted private inference managed_requests=1 connector_remaining_ms={}",
                remaining.as_millis()
            );
            tokio::select! {
                biased;
                _ = self.cancel_token.cancelled() => {
                    return Err(AgentError::Cancelled.into());
                },
                _ = tokio::time::sleep(delay) => {}
            }

            return Ok(None);
        }
        let worker_timeout_usage = runner::round_lifecycle::worker_timeout_usage(
            self.session,
            self.config,
            attempt.tail.as_deref(),
            &error,
        );
        if let Some(usage) = worker_timeout_usage {
            round.activity.absorb_usage(usage);
        }
        let recover_worker_timeout = attempt.index < MAX_LLM_TURN_ATTEMPTS
            && !self.worker_text_timeout_retried
            && worker_timeout_usage.is_some()
            && check_run_budget_exceeded(&round.spent(self.state), &self.config.run_budget)
                .is_none();
        if is_overflow_recoverable(&error) && !round.overflow_recovery_attempted {
            round.overflow_recovery_attempted = true;
            return self
                .retry_overflow(round, attempt, tool_schemas, error)
                .await
                .map(Some)
                .map_err(AttemptError::Terminal);
        }
        if attempt.index < MAX_LLM_TURN_ATTEMPTS
            && (recover_worker_timeout || should_retry_turn_error(&error))
        {
            self.worker_text_timeout_retried |= recover_worker_timeout;

            let delay_ms = self.rollback_attempt(attempt, false).await;
            tracing::warn!(
                turn_attempt = attempt.index,
                turn_attempt_limit = attempt.limit,
                "[{}] Turn {} LLM call failed: {}. Retrying in {}ms",
                self.state.session_id,
                self.turn_counter + 1,
                error,
                delay_ms
            );

            self.wait_for_retry(delay_ms).await?;
            return Ok(None);
        }
        self.reserve_goal_retry(round, attempt, error).await?;
        Ok(None)
    }

    async fn reserve_goal_retry(
        &mut self,
        round: &Round,
        attempt: &Attempt,
        error: AgentError,
    ) -> AttemptResult<()> {
        let mut recovery_budget_state = self.state.runtime_state.clone();
        round.activity.commit_to_runtime(&mut recovery_budget_state);
        let recovery_delay = if attempt.index >= MAX_LLM_TURN_ATTEMPTS
            && self.config.goal_loop_active()
            && self.state.runtime_state.suspension.is_none()
            && self.state.runtime_state.waiting_for_children.is_none()
            && !self.state.runtime_state.has_background_wait()
            && check_run_budget_exceeded(&recovery_budget_state.round, &self.config.run_budget)
                .is_none()
            && self.config.persistence.is_some()
        {
            crate::runtime::goal_recovery::reserve_retry(
                self.session,
                &self
                    .config
                    .gold_config
                    .as_ref()
                    .expect("active goal config")
                    .recovery,
                &error,
                Utc::now().timestamp_millis(),
            )
        } else {
            None
        };
        if let Some(delay_ms) = recovery_delay {
            // Persist billed activity with the retry reservation. The live
            // round accumulator is committed once at the terminal boundary.
            state_bridge::write_runtime_state(self.session, &recovery_budget_state);
            self.config
                .persistence
                .as_ref()
                .expect("checked persistence")
                .checkpoint_runtime_session(self.session)
                .await
                .map_err(|error| {
                    AttemptError::Setup(AgentError::LLM(format!(
                        "Goal recovery checkpoint failed: {error}"
                    )))
                })?;

            self.wait_for_retry(delay_ms).await?;
            return Ok(());
        }
        if matches!(error, AgentError::Cancelled) {
            // The cancellation source (e.g. the child watchdog) owns the reason.
            tracing::info!(
                session_id = %self.state.session_id,
                turn = self.turn_counter + 1,
                "Turn cancelled during LLM call"
            );
        } else {
            tracing::error!(
                turn_attempt = attempt.index,
                turn_attempt_limit = attempt.limit,
                "[{}] Turn {} LLM call failed terminally: {}",
                self.state.session_id,
                self.turn_counter + 1,
                error,
            );
        }

        Err(error.into())
    }

    async fn retry_overflow(
        &mut self,
        round: &Round,
        attempt: &Attempt,
        tool_schemas: &[ToolSchema],
        error: AgentError,
    ) -> Result<RoundLlmExecutionOutput, AgentError> {
        if !self.state.overflow_recovery.can_attempt_recovery() {
            let breaker_error = AgentError::LLMOverflow(format!(
                "overflow recovery circuit breaker opened after {} consecutive recoveries",
                self.state.overflow_recovery.consecutive_recoveries
            ));
            tracing::error!(
                "[{}] Turn {} overflow recovery skipped by circuit breaker: {}",
                self.state.session_id,
                self.turn_counter + 1,
                breaker_error,
            );

            return Err(breaker_error);
        }

        tracing::warn!(
            "[{}] Turn {} detected overflow error (attempt {}/{}): {}. Trying forced overflow recovery.",
            self.state.session_id,
            self.turn_counter + 1,
            attempt.index,
            MAX_LLM_TURN_ATTEMPTS,
            error,
        );
        let recovered = boxed_for_debug(|| {
            runner::round_lifecycle::force_overflow_context_recovery(
                self.session,
                self.config,
                &self.state.model_name,
                &self.state.session_id,
                tool_schemas,
                &self.llm,
                Some(self.event_tx),
            )
        })
        .await?;
        if !recovered {
            tracing::error!(
                "[{}] Turn {} overflow recovery was attempted but no compression was applied.",
                self.state.session_id,
                self.turn_counter + 1,
            );

            return Err(error);
        }
        self.state
            .overflow_recovery
            .record_recovery(self.turn_counter as usize);
        tracing::info!(
            "[{}] Overflow recovery applied: total_recoveries={}, consecutive_recoveries={}, turn={}",
            self.state.session_id,
            self.state.overflow_recovery.total_recoveries,
            self.state.overflow_recovery.consecutive_recoveries,
            self.turn_counter + 1,
        );
        let tool_schemas_after_recovery = resolve_available_tool_schemas_for_session(
            self.config,
            self.tools.as_ref(),
            self.session,
        );
        boxed_for_debug(|| {
            execution::session_model::execute(
                self.session,
                self.state,
                self.config,
                &mut self.llm,
                self.event_tx,
                self.cancel_token,
                &tool_schemas_after_recovery,
                round.observation_progress_hint.as_deref(),
                Some(runner::round_lifecycle::PromptMemoryExposureFrame {
                    round_id: &round.id,
                    provenance: &round.prompt_memory_exposure,
                }),
                (self.pending_observation.is_some()
                    || self.delivery.private_reply
                    || round.acceptance_stage.buffers_reply())
                .then_some(RoundRecoveryPolicy {
                    pending_observation: self.pending_observation,
                    acceptance: round.acceptance_stage,
                    private_delivery_reply: self.delivery.private_reply,
                    ..Default::default()
                }),
                None,
            )
        })
        .await
        .inspect_err(|recovery_error| {
            tracing::error!(
                "[{}] Turn {} overflow recovery retry failed: {}",
                self.state.session_id,
                self.turn_counter + 1,
                recovery_error,
            );
        })
    }
}
