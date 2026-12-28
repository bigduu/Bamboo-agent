//! Synchronous generation owns the observer-independent deadline, model
//! budget and resumable map work. It never commits partial summaries.
use super::*;

impl Run<'_, '_> {
    fn with_progress(&self, summarizer: LlmSummarizer) -> LlmSummarizer {
        let pass = self.pass;
        let Request {
            event_tx,
            phase_label,
            ..
        } = pass.request;

        let timing = &self.timing;
        let activity = &pass.activity;
        let stage = timing.clone();
        let progress_tx = event_tx.cloned();
        let observed = activity.clone();
        let progress_phase = phase_label.to_string();
        summarizer.with_progress_callback(Arc::new(
            move |progress: &crate::llm_summarizer::SummarizationProgress| {
                stage.stage(&progress.stage);
                if let Some(observed) = &observed {
                    let part = progress.stage_index;
                    let total = progress.stage_count;
                    let phase = if progress.stage.ends_with("reduce") {
                        CompactionPhase::Merging { part, total }
                    } else {
                        CompactionPhase::Summarizing { part, total }
                    };
                    observed.set_phase(phase);
                }
                if let Some(progress_tx) = &progress_tx {
                    let status = format!(
                        "{}:{}/{} input={} output={} safe={} model_limit={}",
                        progress.stage,
                        progress.stage_index,
                        progress.stage_count,
                        progress.estimated_input_tokens,
                        progress.max_output_tokens,
                        progress.safe_request_tokens,
                        progress.model_context_tokens,
                    );
                    let _ = progress_tx.try_send(AgentEvent::ContextCompressionStatus {
                        phase: progress_phase.clone(),
                        status,
                    });
                }
            },
        ))
    }

    async fn generation_failed(&mut self, error: BudgetError) -> Outcome {
        let pass = self.pass;
        let Request {
            automatic_summary,
            phase_label,
            ..
        } = pass.request;

        let logical_pass_id = &pass.logical_pass_id;
        let activity = &pass.activity;
        tracing::warn!(
            logical_pass_id = %logical_pass_id,
            phase = phase_label,
            error = %error,
            "Bounded context compression failed before commit"
        );
        let (status, error) = match error {
            ref reason if summary_reasoning_rejected(reason) => {
                if let Some(activity) = activity {
                    activity.record_outcome("reasoning_unsupported");
                }
                (
                    "failed_summary_reasoning".to_string(),
                    AgentError::ContextSummaryReasoningUnsupported,
                )
            }
            BudgetError::EmptySummaryResponse { .. }
            | BudgetError::IncompleteSummaryResponse { .. } => (
                "failed_empty_summary".to_string(),
                AgentError::EmptyContextSummary,
            ),
            BudgetError::SummaryOutputLimitMissing { model } => (
                "failed_missing_output_limit".to_string(),
                AgentError::ContextSummaryOutputLimitMissing { model },
            ),
            error => {
                let detail = error.to_string();
                let status = format!("failed:{detail}");
                let error = if automatic_summary && phase_label == "pre-turn" {
                    AgentError::ContextSummaryGeneration(detail)
                } else {
                    AgentError::Budget(detail)
                };
                (status, error)
            }
        };

        self.status(&status).await;
        Err(error)
    }

    pub(super) async fn generate(
        mut self,
        session: &mut Session,
        output: Output<'_, '_>,
        generation: Generation,
    ) -> Outcome {
        let pass = self.pass;
        let Request {
            config,
            tool_schemas,
            budget,
            message_summary,
            phase_label,
            round_deadline,
            automatic_summary,
            event_tx,
            cancel_token,
            ..
        } = pass.request;

        let Generation {
            candidate,
            route,
            existing_summary,
            compression_instructions,
            compression_context_blocks,
            projection_context_hashes,
            pressure,
            diagnostic,
        } = generation;
        let logical_pass_id = &pass.logical_pass_id;
        let activity = &pass.activity;
        let automatic_cancel = pass.request.automatic_cancel();
        // BeforeCompression observers retain their own execution and timeout policy.
        let start = Instant::now();
        let deadline = start_round_summary_deadline(automatic_summary, round_deadline);
        let summary_model = route.model.as_str();
        let summary_provider = &route.provider;
        let summary_model_budget = token_budget::resolve_auxiliary_token_budget(
            config,
            summary_model,
            summary_provider.as_ref(),
        );
        let summary_model_budget =
            match await_summary_step(summary_model_budget, automatic_cancel, deadline).await {
                Ok(budget) => budget,

                Err(interruption) => return self.before_start(interruption),
            };
        let summary_request_budget = SummaryRequestBudget::from_token_budget(
            &summary_model_budget,
            config.summary_safe_window_percent,
            candidate.target_summary_tokens,
            candidate.summary_target_ratio,
        );

        let attempt = pass.attempt(
            session,
            &candidate,
            &route,
            &compression_instructions,
            &summary_request_budget,
        );
        if pass.route_changed() {
            self.status(SUMMARY_PRIMARY_ROUTE_CHANGED).await;
            return Ok(false);
        }
        let projection = attempt.as_ref().and_then(|_| {
            summary_projection_attempt(
                projection_context_hashes?,
                session,
                tool_schemas,
                budget,
                config,
                pass.projection_route.as_ref()?,
            )
        });

        let (repeated, resume_maps) = pass.retry(attempt.as_ref(), projection.as_ref());
        if let Some(reason) = repeated {
            return pass.repeated(reason);
        }
        // A bounded pass is a single archive transaction even when it uses several
        // provider requests. Any failed map/reduce stage must surface without
        // substituting a heuristic summary, otherwise the caller could archive a
        // candidate set after only part of the source was successfully processed.
        // The mid-turn caller treats this as best-effort (#238). Pre-turn may
        // continue after a recoverable automatic failure if the whole prompt fits.
        let summarizer = make_context_summarizer(
            Arc::clone(summary_provider),
            summary_model.to_string(),
            existing_summary,
            compression_instructions,
            if message_summary {
                Vec::new()
            } else {
                // Current external memory is counted for normal inference, while
                // copying it into a durable summary would defeat later withdrawal.
                compression_context_blocks
                    .into_iter()
                    .filter(|block| {
                        block.block_type != bamboo_domain::ContextBlockType::ExternalMemory
                    })
                    .collect()
            },
        )
        .with_request_budget(summary_request_budget);
        let mut summarizer =
            summarizer.with_logical_pass_context(logical_pass_id.clone(), phase_label.to_string());
        summarizer.rebuild_part = config.rebuild_summary_part.clone();
        summarizer.segments = crate::llm_summarizer::SegmentHistory::new(
            config.storage.clone(),
            session,
            route.digest,
            message_summary,
            activity.as_ref().map(|a| a.reused_parts.clone()),
        );
        if let Some(registry) = &config.context_compactions {
            summarizer.enable_resume(
                registry.parts.clone(),
                session,
                &candidate.messages_to_summarize,
            );
        }
        let cached_maps = attempt
            .as_ref()
            .map(|_| summarizer.completed_retry_maps())
            .unwrap_or_default();
        if !resume_maps.is_empty() && !summarizer.pin_retry_maps(&resume_maps) {
            // Expired, evicted or no longer bound to this request. Do not pay
            // to regenerate the original maps on a timeout continuation.
            round_deadline.protect_after_timeout();
            return Ok(false);
        }

        let summarizer = self.with_progress(summarizer);
        let start_events = start_summary_events(
            event_tx,
            phase_label,
            cancel_token.is_some() || deadline.is_some(),
        );
        self.terminal = match await_summary_step(start_events, cancel_token, deadline).await {
            Ok(terminal) => terminal,

            Err(interruption) => return self.before_start(interruption),
        };
        pass.publish_pressure(session);
        // A durable event supersedes this provisional outcome. It is only
        // exposed on drop if the base has not changed.
        if let Some(activity) = activity {
            activity.record_outcome("failed");
        }
        let summarize = summarizer.summarize_with_report(&candidate.messages_to_summarize);
        let summary = match await_summary_step(summarize, cancel_token, deadline).await {
            Ok(summary) => summary,
            Err(interruption) => {
                // Preserve the timeout across the tool-to-next-round boundary
                // when the actual summary request remains the same.
                if let Some(attempt) =
                    attempt.filter(|_| matches!(&interruption, SummaryInterruption::Deadline))
                {
                    pass.timeout(attempt, &summarizer, &cached_maps);
                }
                return self.interrupted(interruption);
            }
        };
        let summary_report = match summary {
            Ok(report) => report,
            Err(error) => return self.generation_failed(error).await,
        };
        let generated = Generated {
            candidate,
            summary_report,
            summarizer: &summarizer,
            summary_model,
            attempt,
            projection,
            pressure,
            diagnostic,
            start,
            deadline,
        };
        self.validate(session, output, generated).await
    }
}
