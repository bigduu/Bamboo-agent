use super::*;

pub(super) struct TextReply {
    pub(super) stream_output: StreamHandlingOutput,
    pub(super) private_draft: Option<(String, String, Option<String>)>,
    pub(super) prompt_tokens: u64,
    pub(super) completion_tokens: u64,
    pub(super) output_truncated: bool,
}

impl Pipeline<'_> {
    pub(super) async fn text_reply(
        &mut self,
        round: &Round,
        reply: TextReply,
        catalog: &[ToolSchema],
    ) -> AttemptResult<TurnOutcome> {
        let TextReply {
            mut stream_output,
            private_draft,
            prompt_tokens,
            completion_tokens,
            output_truncated,
        } = reply;
        if runner::round_lifecycle::is_openai_client_tool_search_boundary(
            &stream_output.provider_transcript_items,
        ) {
            let (message, fingerprints) = commit_openai_client_tool_search_round(
                stream_output,
                self.session,
                self.config,
                catalog,
            )
            .await?;
            self.tool_policy_guard
                .begin_repeated_tool_round(self.turn_counter as usize);
            for fingerprint in fingerprints {
                self.tool_policy_guard
                    .observe_repeated_call(OPENAI_CLIENT_SEARCH_TOOL_NAME, fingerprint);
            }
            if self.config.features_final_evidence_check || round.acceptance_stage.buffers_reply() {
                publish_buffered_message(self.event_tx, &message).await;
            }

            round.record_text_completion(self.session, self.state);
            return Ok(TurnOutcome::next_round());
        }
        // Safety net: if the model is about to finish but left background
        // children running without waiting on them, suspend instead of
        // completing so their results are collected.
        let inherited_untagged_wait = self
            .state
            .runtime_state
            .waiting_for_children
            .as_ref()
            .is_some_and(|wait| wait.registered_by_tool_call_id.is_none());
        if let Some(suspend) = boxed_for_debug(|| {
            maybe_suspend_for_orphaned_children(
                self.session,
                self.config,
                &mut self.state.runtime_state,
            )
        })
        .await?
        {
            let supervisor_reasoning_reply =
                self.supervisor_inherited_wait.as_ref().is_some_and(|wait| {
                    self.state.runtime_state.waiting_for_children.as_ref() == Some(wait)
                });
            if (inherited_untagged_wait || supervisor_reasoning_reply)
                && !self.delivery.private_reply
            {
                // This safety-net wait can also survive a real user
                // input. Keep its answer as an intermediate message
                // while the remaining children still prevent Complete.
                // The Supervisor's tagged Planner wait has the same
                // bounded journal need; ordinary tagged/Guardian
                // final-message deferral remains unchanged.
                let reasoning = (!stream_output.reasoning_content.trim().is_empty())
                    .then_some(stream_output.reasoning_content);
                let reasoning_signature = reasoning
                    .as_ref()
                    .and_then(|_| stream_output.reasoning_signature.clone());
                let message = assistant_with_visible_identity(
                    Message::assistant_with_reasoning(stream_output.content, None, reasoning)
                        .with_reasoning_signature(reasoning_signature),
                    stream_output.visible_message,
                );
                let buffered_message = (self.config.features_final_evidence_check
                    || round.acceptance_stage.buffers_reply())
                .then(|| message.clone());
                let mut native_items = Some(stream_output.provider_transcript_items);

                commit_assistant_message(self.session, message, &mut native_items)?;
                if let Some(message) = buffered_message.as_ref() {
                    publish_buffered_message(self.event_tx, message).await;
                }

                round.record_text_completion(self.session, self.state);
            }
            return Ok(suspend);
        }
        // Safety net (issue #84 Phase 2b): if the model is about to finish
        // but left a `run_in_background` Bash shell still running for this
        // session, suspend instead of completing so background output is not
        // silently dropped. Independent of the children gate; runs only when
        // children did not already suspend this pass.
        if crate::runtime::loop_control::suspension::active(self.config)
            && !bamboo_tools::tools::bash_runtime::running_shells_for_session(&self.session.id)
                .is_empty()
        {
            return Err(AgentError::Tool(
                "managed loop cannot establish an asynchronous shell wait".into(),
            )
            .into());
        }
        if let Some(suspend) = maybe_suspend_for_outstanding_bash(
            self.session,
            self.config,
            &mut self.state.runtime_state,
        )
        .await
        {
            return Ok(suspend);
        }
        if self.ordinary_root && !self.delivery.private_reply && self.cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled.into());
        }
        if round.acceptance_stage == AcceptanceStage::Buffer
            && self.acceptance.request(self.session, self.config)
        {
            // Account for the draft, but do not publish, commit, run
            // completion hooks or carry native items into the review.

            round.record_text_completion(self.session, self.state);
            return Ok(TurnOutcome::next_round());
        }
        // Terminal handling for a no-tool-calls round. The Gold
        // goal-continuation gate is evaluated FIRST inside
        // `handle_no_tool_calls`; the adversarial guardian review gate
        // only runs once Gold decides to STOP, so a premature terminal
        // (goal not met) loops on a continuation without spending a
        // guardian review on incomplete work (issue #343).
        if let Some((content, reasoning, signature)) = private_draft {
            stream_output.content = content;
            stream_output.reasoning_content = reasoning;
            stream_output.reasoning_signature = signature;
        }
        let reasoning = (!stream_output.reasoning_content.trim().is_empty())
            .then_some(stream_output.reasoning_content);
        let reasoning_signature = reasoning
            .as_ref()
            .and_then(|_| stream_output.reasoning_signature.clone());
        let eval_model = self
            .state
            .auxiliary_models
            .fast_model_name
            .clone()
            .unwrap_or_else(|| self.state.model_name.clone());
        let gold_provider = select_gold_evaluation_provider(
            self.config,
            &self.llm,
            self.state.auxiliary_models.fast_model_provider.as_ref(),
        );
        let mut assistant = assistant_with_visible_identity(
            Message::assistant_with_reasoning(stream_output.content, None, reasoning)
                .with_reasoning_signature(reasoning_signature),
            stream_output.visible_message,
        );
        // Worker transcripts and private drafts have separate delivery contracts.
        if self.session.kind == bamboo_domain::SessionKind::Root
            && !self.delivery.private_reply
            && output_truncated
        {
            assistant.metadata = Some(serde_json::json!({"output_truncated": true}));
        }
        if round.acceptance_stage.buffers_reply() {
            // Completed review, or the draft itself entered the delivery reserve.
            publish_buffered_message(self.event_tx, &assistant).await;
        }
        match boxed_for_debug(|| {
            handle_no_tool_calls_with_native(
                assistant,
                self.delivery.private_reply,
                prompt_tokens,
                completion_tokens,
                round.activity.token_usage(),
                self.session,
                &mut self.state.runtime_state,
                self.event_tx,
                self.state.metrics_collector.as_ref(),
                &round.id,
                &self.state.session_id,
                self.config,
                &self.state.task_context,
                &eval_model,
                self.turn_counter + 1,
                self.llm.clone(),
                gold_provider,
                stream_output.provider_transcript_items,
                self.state
                    .auxiliary_models
                    .fast_model_provider
                    .clone()
                    .unwrap_or_else(|| self.llm.clone()),
                self.cancel_token,
                (self.ordinary_root
                    && !self.budget_summary_used
                    && !self.delivery.pending()
                    && round.split_request.is_none())
                .then_some(&mut self.mention_continuation_available),
                self.no_tool_call_continuation_streak >= MAX_NO_TOOL_CALL_CONTINUATIONS - 1,
                (self.delivery.pending()
                    || (self.ordinary_root && self.state.task_context.is_some()))
                .then_some(&mut self.state.terminal_usage_after_task),
                &mut self.state.final_reply_id,
            )
        })
        .await
        {
            Ok(outcome) => Ok(outcome),
            Err(error) if error.is_hook_suspended() => {
                // A deliberate suspension is a completed provider round.
                round.record_text_completion(self.session, self.state);
                Err(AttemptError::HookSuspension(error))
            }
            Err(error) => Err(AttemptError::Terminal(error)),
        }
    }
}
