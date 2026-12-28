//! The candidate, including any original image costs, is fixed before
//! starting the timer, invoking observers, or dispatching background work.
use super::*;

impl Pass<'_> {
    async fn candidate(
        &self,
        session: &Session,
        compression_context_blocks: &[ContextBlock],
        projection_context_hashes: Option<&mut ProjectionContextHashes>,
    ) -> Result<Result<CompressionCandidatePlan, CompressionPlanError>, AgentError> {
        let Request {
            config,
            model_name,
            tool_schemas,
            message_summary,
            budget,
            counter,
            ..
        } = self.request;

        let llm = self.llm();
        let additional_fixed_tokens = compression_context_blocks
            .iter()
            .fold(0u32, |total, block| {
                total.saturating_add(counter.count_message(&block.render_runtime_context_message()))
            })
            .saturating_add(
                stream_execution::build_exec_session_continuation_context_block(
                    session,
                    tool_schemas,
                    config,
                )
                .map(|block| counter.count_message(&block.render_runtime_context_message()))
                .unwrap_or(0),
            )
            .max(
                summary_boundary_fixed_tokens(
                    session,
                    config,
                    model_name,
                    tool_schemas,
                    llm,
                    budget,
                    counter,
                    projection_context_hashes,
                )
                .await?,
            );
        let (mut input_costs, stored_originals) =
            summary_provider_input_costs(session, config, llm.as_ref(), model_name, counter).await;
        let build_candidate = if message_summary {
            build_message_summary_candidate_plan_with_input_costs
        } else {
            build_forced_compression_candidate_plan_with_input_costs
        };
        let plan_candidate = |input_costs: &HashMap<&str, u32>| {
            build_candidate(
                session,
                model_name,
                Some(budget),
                config.summary_target_ratio,
                self.trigger_type.clone(),
                additional_fixed_tokens,
                input_costs,
            )
        };
        let mut candidate = plan_candidate(&input_costs);
        let can_refine_originals = !stored_originals.is_empty()
            && matches!(
                candidate,
                Err(CompressionPlanError::ProtectedContentExceedsTarget { .. })
            );
        if let Some(reader) = config
            .attachment_reader
            .as_deref()
            .filter(|_| can_refine_originals)
        {
            // Try without the unknown stored-image costs to find the rows that
            // would survive. The draft is used only to select local reads.
            let mut draft_costs = input_costs.clone();
            for original in &stored_originals {
                let tokens = draft_costs.entry(original.message_id).or_default();
                *tokens = tokens.saturating_sub(ORIGINAL_IMAGE_MAX_PATCHES);
            }
            if let Ok(archived) = plan_candidate(&draft_costs).map(|draft| {
                draft
                    .compressed_message_ids
                    .into_iter()
                    .collect::<HashSet<_>>()
            }) {
                for original in stored_originals {
                    if archived.contains(original.message_id) {
                        continue;
                    }
                    let Ok(Some((bytes, mime))) = reader
                        .read_attachment(original.session_id, original.attachment_id)
                        .await
                    else {
                        continue;
                    };
                    if mime.starts_with("image/") {
                        let prefix_len = bytes
                            .len()
                            .min(MAX_INLINE_IMAGE_HEADER_BASE64_BYTES / 4 * 3);
                        if let Some(patches) = estimate_original_image_patches(&bytes[..prefix_len])
                        {
                            let tokens = input_costs.entry(original.message_id).or_default();
                            *tokens = tokens
                                .saturating_sub(ORIGINAL_IMAGE_MAX_PATCHES)
                                .saturating_add(patches);
                        }
                    }
                }
                candidate = plan_candidate(&input_costs);
            }
        }

        Ok(candidate)
    }

    async fn candidate_failed(&self, session: &Session, reason: CompressionPlanError) -> Outcome {
        let Request {
            config,
            session_id,
            automatic_summary,
            user_command,
            budget,
            round_deadline,
            event_tx,
            phase_label,
            ..
        } = self.request;

        let before = self.before;
        let activity = &self.activity;
        let logical_pass_id = &self.logical_pass_id;
        match reason {
            CompressionPlanError::MessageSummaryPendingToolResults => {
                tracing::debug!(
                    session_id,
                    phase_label,
                    "Message summary deferred until the current tool batch is complete"
                );
                emit_context_compression_status(event_tx, phase_label, "deferred_tool_protocol")
                    .await;
                if user_command {
                    return Err(AgentError::Budget(reason.to_string()));
                }
                return Ok(false);
            }

            CompressionPlanError::ProtectedContentExceedsTarget { .. }
            | CompressionPlanError::MessageSummaryToolProtocol { .. }
                if user_command =>
            {
                Err(AgentError::Budget(reason.to_string()))
            }
            reason => {
                if let CompressionPlanError::ProtectedContentExceedsTarget {
                    projected_tokens,
                    ..
                } = &reason
                {
                    // Planning runs even without a summary route. Preserve the
                    // existing bounded-window refit for ordinary requests that
                    // never had optional summary recovery to decline.
                    if automatic_summary
                        && (session.supervisor_incarnation_id().is_some()
                            || matches!(
                                resolve_summary_model_route(config, self.llm()),
                                Ok(Some(_))
                            ))
                    {
                        round_deadline.protect();
                        if let Some(attempt) = activity.clone().or_else(|| {
                            config
                                .context_compactions
                                .as_ref()
                                .map(|r| r.begin(session))
                        }) {
                            attempt.diagnostic(round_deadline.track(Recovery::new(
                                session,
                                config.context_management.strategy,
                                phase_label,
                                budget,
                                before,
                                Some(*projected_tokens),
                            )));
                            attempt.record_outcome("skipped");
                        }
                    }
                }
                tracing::warn!(
                "[{}] {} context compression pass {} candidate planning failed before summarization: {}",
                session_id,
                phase_label,
                logical_pass_id,
                reason
            );
                let status = format!("failed_candidate_plan:{reason}");
                emit_context_compression_status(event_tx, phase_label, &status).await;
                Ok(false)
            }
        }
    }

    async fn instructions(
        &self,
        session: &mut Session,
        merge: bool,
    ) -> (Option<String>, Option<String>) {
        let Request {
            config,
            session_id,
            phase_label,
            event_tx,
            budget,
            message_summary,
            ..
        } = self.request;

        let active_tokens = self.active_tokens;
        let usage_percent = self.usage_percent;
        let compression_window = budget.compression_window_tokens();
        let range = self.request.range;
        let mut hook_compression_instructions = Vec::new();
        if config
            .hook_runner
            .has_hooks_for(AgentHookPoint::BeforeCompression)
        {
            let trigger = match &self.trigger_type {
                CompressionTriggerType::Manual => "manual",
                CompressionTriggerType::CriticalOverflow => "forced_overflow_recovery",
                CompressionTriggerType::Auto => "threshold",
            };
            let payload = HookPayload::Compression {
                estimated_tokens: active_tokens,
                usage_percent,
                max_context_tokens: compression_window,
                trigger_context_tokens: range.trigger_tokens,
                trigger: trigger.to_string(),
                phase: phase_label.to_string(),
            };
            let mut hook_runtime_state = session
                .agent_runtime_state
                .clone()
                .unwrap_or_else(|| AgentRuntimeState::new(session_id));
            let hook_outcome = config
                .hook_runner
                .run_observer_hooks(
                    AgentHookPoint::BeforeCompression,
                    &payload,
                    session,
                    &mut hook_runtime_state,
                    event_tx,
                )
                .await;
            if !message_summary {
                hook_compression_instructions = hook_outcome.injected_contexts;
            }
            session.agent_runtime_state = Some(hook_runtime_state);
        }

        let existing_summary = session
            .summary_for_prompt()
            .filter(|_| merge)
            .map(|summary| summary.content.clone());
        // Legacy summary honors compact_context instructions. MessageSummary
        // discards tool arguments, including this out-of-band copy of them.
        let compression_instructions = session
            .force_manual_compression
            .as_deref()
            .filter(|_| !message_summary)
            .filter(|v| !v.trim().is_empty())
            .map(String::from)
            .or_else(|| base_compression_instructions(session, config));
        let compression_instructions =
            merge_compression_instructions(compression_instructions, hook_compression_instructions);

        (existing_summary, compression_instructions)
    }

    pub(super) async fn execute(
        &self,
        session: &mut Session,
        output: Output<'_, '_>,
        compression_context_blocks: Vec<ContextBlock>,
    ) -> Outcome {
        let Request {
            config,
            model_name,
            budget,
            event_tx,
            phase_label,
            cancel_token,
            round_deadline,
            message_summary,
            automatic_summary,
            user_command,
            ..
        } = self.request;

        let activity = &self.activity;
        let can_schedule_background = self.background.is_some();
        let before = self.before;
        let logical_pass_id = &self.logical_pass_id;
        let llm = self.llm();
        let mut projection_context_hashes = self
            .projection_route
            .as_ref()
            .filter(|_| automatic_summary && message_summary)
            .map(|_| ProjectionContextHashes::fixed_projection());
        let candidate = match self
            .candidate(
                session,
                &compression_context_blocks,
                projection_context_hashes.as_mut(),
            )
            .await?
        {
            Ok(candidate) => candidate,
            Err(reason) => return self.candidate_failed(session, reason).await,
        };
        let diagnostic = Recovery::new(
            session,
            config.context_management.strategy,
            phase_label,
            budget,
            before,
            Some(candidate.planned_floor()),
        );
        if let Some(attempt) = activity.as_ref().filter(|_| automatic_summary) {
            attempt.arm_deadline(diagnostic.clone());
        }

        let run = Run {
            pass: self,
            timing: logging::SummaryTiming::start(logical_pass_id),
            terminal: None,
        };

        // Small, verified prose can be retained without a model call. An
        // advisory pass still has to wait for the next adoption boundary.
        let exact = if message_summary
            && base_compression_instructions(session, config).is_none()
            && !config
                .hook_runner
                .has_hooks_for(AgentHookPoint::BeforeCompression)
        {
            continuity::exact_prose(session, &candidate, budget)
        } else {
            None
        };
        let assembled = exact.is_some();
        if message_summary
            && (candidate.messages_to_summarize.is_empty()
                || (assembled && !can_schedule_background))
        {
            return run.apply_local(session, output, candidate, exact).await;
        }
        let route = match resolve_summary_model_route(config, llm) {
            Ok(Some(route)) => route,
            Ok(None) => {
                emit_summary_terminal_status(
                    event_tx,
                    phase_label,
                    None,
                    "skipped_no_background_model",
                    automatic_summary || can_schedule_background,
                )
                .await;
                if user_command {
                    return Err(AgentError::Budget(
                        "No task-summary model is available".into(),
                    ));
                }
                return Ok(false);
            }
            Err(error) => {
                emit_summary_terminal_status(
                    event_tx,
                    phase_label,
                    None,
                    &format!("failed_model_resolution:{error}"),
                    automatic_summary || can_schedule_background,
                )
                .await;
                if can_schedule_background {
                    return Ok(false);
                }
                return Err(AgentError::Budget(format!(
                    "Task-summary model resolution failed: {error}"
                )));
            }
        };

        let (existing_summary, compression_instructions) = self
            .instructions(session, candidate.merge_existing_summary)
            .await;
        let pressure = if automatic_summary && config.context_compactions.is_some() {
            summary_recovery::pressure(
                session,
                config,
                model_name,
                &route,
                &compression_instructions,
                diagnostic.clone(),
            )
        } else {
            None
        };
        if let (Some(registry), Some(pressure)) = (&config.context_compactions, &pressure) {
            if let Some(deferred) = registry.deferred(session, pressure) {
                let attempt = activity.clone().unwrap_or_else(|| registry.begin(session));
                attempt.diagnostic(round_deadline.track(deferred));
                attempt.record_outcome("skipped");

                self.request.defer_no_progress();
                return Ok(false);
            }
        }

        if let Some(jobs) = self.background {
            self.publish_pressure(session);
            Box::pin(background_summary::start(
                jobs,
                session,
                config,
                candidate,
                pressure,
                route,
                exact,
                existing_summary,
                compression_instructions,
                logical_pass_id.clone(),
                cancel_token,
                event_tx,
            ))
            .await;
            return Ok(false);
        }

        let generation = Generation {
            candidate,
            route,
            existing_summary,
            compression_instructions,
            compression_context_blocks,
            projection_context_hashes,
            pressure,
            diagnostic,
        };
        run.generate(session, output, generation).await
    }
}
