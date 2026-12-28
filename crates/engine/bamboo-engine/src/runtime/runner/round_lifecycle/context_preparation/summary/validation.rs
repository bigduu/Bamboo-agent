//! Both paths project the request a provider will actually receive. Exact
//! prose uses the live provider; generated text must recheck the bound route.
use super::*;

enum Projection<'a> {
    Local,
    Generated(Option<&'a mut ProjectionContextHashes>),
}

impl Pass<'_> {
    fn record_projection(&self, plan: &mut CompressionPlan, projected_tokens: u32) {
        let budget = self.request.budget;
        let compression_window = budget.compression_window_tokens();
        let usage_percent = self.usage_percent;
        let before = self.before;
        plan.active_usage_after_percent =
            bamboo_compression::context_window_usage_percent(projected_tokens, compression_window);
        plan.projection = Some(bamboo_domain::CompressionProjection {
            before: before,
            after: projected_tokens,
        });
        plan.context_pressure_after = budget.context_pressure(projected_tokens);
        plan.active_usage_before_percent = usage_percent;
    }
}

impl Run<'_, '_> {
    async fn project(
        &mut self,
        session: &Session,
        plan: &CompressionPlan,
        source: Projection<'_>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Option<(u32, PreparedContext)>, AgentError> {
        let pass = self.pass;
        let Request {
            config,
            model_name,
            session_id,
            tool_schemas,
            budget,
            counter,
            ..
        } = pass.request;

        let (llm, hashes, check_route) = match source {
            Projection::Local => (pass.request.llm, None, false),
            Projection::Generated(hashes) => (pass.llm(), hashes, true),
        };
        let projected = projected_summary_request_tokens(
            session,
            plan,
            config,
            model_name,
            session_id,
            tool_schemas,
            llm,
            budget,
            counter,
            hashes,
        );
        let result =
            match await_summary_step(projected, pass.request.automatic_cancel(), deadline).await {
                Ok(result) => result,
                Err(interruption) => return self.interrupted(interruption).map(|_| None),
            };
        // Do not surface a projection failure from a route which no longer owns the request.
        if check_route && pass.route_changed() {
            self.status(SUMMARY_PRIMARY_ROUTE_CHANGED).await;
            return Ok(None);
        }
        match result {
            Ok(projected) => Ok(Some(projected)),
            Err(error) => {
                self.status(&format!("failed_postcondition:{error}")).await;
                Err(error)
            }
        }
    }

    pub(super) async fn apply_local(
        mut self,
        session: &mut Session,
        output: Output<'_, '_>,
        candidate: CompressionCandidatePlan,
        exact: Option<String>,
    ) -> Outcome {
        let pass = self.pass;
        let Request {
            phase_label,
            automatic_summary,
            round_deadline,
            event_tx,
            ..
        } = pass.request;

        let assembled = exact.is_some();
        let activity = &pass.activity;
        let timing = &self.timing;
        let before = pass.before;
        let range = pass.request.range;
        let summary = if let Some(content) = exact {
            content
        } else if candidate.merge_existing_summary {
            session
                .summary_for_prompt()
                .map(|summary| summary.content.clone())
                .unwrap_or_default()
        } else {
            String::new()
        };
        let mut plan = finalize_compression_candidate_plan(session, candidate, summary)
            .map_err(|error| AgentError::Budget(error.to_string()))?;
        timing.stage("validating");
        plan.exact_prose = assembled;
        plan.logical_pass_id = Some(pass.logical_pass_id.clone());
        if let Some(activity) = activity {
            activity.set_phase(CompactionPhase::Validating);
        }
        let deadline = start_round_summary_deadline(automatic_summary, round_deadline);

        let Some((projected_tokens, prepared_context)) = self
            .project(session, &plan, Projection::Local, deadline)
            .await?
        else {
            return Ok(false);
        };
        if assembled && (prepared_context.truncation_occurred || projected_tokens >= before) {
            emit_context_compression_status(event_tx, phase_label, "skipped").await;
            return Ok(false);
        }
        if projected_tokens > range.target_tokens {
            return self.exceeded(projected_tokens).await;
        }
        pass.record_projection(&mut plan, projected_tokens);
        self.commit_local(session, output, plan, prepared_context, deadline)
            .await
    }

    pub(super) async fn validate(
        mut self,
        session: &mut Session,
        output: Output<'_, '_>,
        generated: Generated<'_>,
    ) -> Outcome {
        let pass = self.pass;
        let Request {
            config,
            model_name,
            session_id,
            tool_schemas,
            budget,
            counter,
            round_deadline,
            phase_label,
            automatic_summary,
            user_command,
            event_tx,
            ..
        } = pass.request;

        let Generated {
            candidate,
            summary_report,
            summarizer,
            summary_model,
            attempt,
            projection,
            pressure,
            diagnostic,
            start,
            deadline,
        } = generated;
        let timing = &self.timing;
        let activity = &pass.activity;
        let usage_percent = pass.usage_percent;
        let range = pass.request.range;
        let llm = pass.llm();
        let automatic_cancel = pass.request.automatic_cancel();
        if let Some(activity) = activity {
            activity.set_phase(CompactionPhase::Validating);
        }
        timing.stage("validating");
        let (checked, quality) = continuity::review::generated(
            session,
            &candidate,
            budget.compression_window_tokens(),
            summary_report.content,
        );
        // Only the originating, observed turn can wait for a choice. A legacy
        // client, background job, manual command or real overflow never waits.
        let observed = activity.as_deref().filter(|attempt| {
            automatic_summary
                && phase_label == "pre-turn"
                && output.prepared.is_some()
                && !pass.switching_summary
                && !pass.legacy_vision_images
                && config.persistence.is_some()
                && pass.projection_route.is_some()
                && attempt.watched()
                && session.supervisor_incarnation_id().is_some()
        });
        let finalized = if observed.is_some() {
            candidate.preview_above_target(session, checked)
        } else {
            finalize_compression_candidate_plan(session, candidate, checked).map(|plan| (plan, 0))
        };
        let (mut plan, estimated) = match finalized {
            Ok(plan) => plan,
            Err(reason) => {
                if let Some(attempt) = attempt.filter(|_| {
                    matches!(&reason, CompressionPlanError::SummaryExceedsTarget { .. })
                }) {
                    *config.automatic_message_summary_no_progress.lock() =
                        Some(AutomaticMessageSummaryNoProgress::AboveTarget(attempt));
                }
                tracing::warn!(
                "[{}] {} context compression attempted (usage={:.1}%) but plan build failed: {}",
                session_id,
                phase_label,
                usage_percent,
                reason
            );
                if let CompressionPlanError::SummaryExceedsTarget {
                    projected_tokens, ..
                } = &reason
                {
                    summary_recovery::reject(
                        session,
                        config,
                        activity.as_deref(),
                        pressure,
                        round_deadline
                            .track(diagnostic.rejected("finalization", *projected_tokens)),
                    );
                }
                let status = format!("failed_postcondition:{reason}");

                self.status(&status).await;
                if user_command {
                    if let CompressionPlanError::SummaryExceedsTarget {
                        projected_tokens,
                        target_tokens,
                    } = reason
                    {
                        return command_target_outcome(true, projected_tokens, target_tokens);
                    }
                    return Err(AgentError::Budget(reason.to_string()));
                }
                return Ok(false);
            }
        };
        let mut final_context_hashes = projection
            .as_ref()
            .map(|_| ProjectionContextHashes::final_projection());

        let Some((projected_tokens, mut prepared_context)) = self
            .project(
                session,
                &plan,
                Projection::Generated(final_context_hashes.as_mut()),
                deadline,
            )
            .await?
        else {
            return Ok(false);
        };
        let misses_target =
            projected_tokens > range.target_tokens || estimated > range.target_tokens;
        let mut less = false;
        if let Some(attempt) = observed.filter(|_| {
            misses_target
                && !prepared_context.truncation_occurred
                && projected_tokens > range.target_tokens
                && estimated < range.input_limit
        }) {
            // A concurrent append can invalidate even an approved preview.
            // Keep all original evidence through rebase, late refit and dispatch.
            round_deadline.protect();
            self.timing.stage("decision");
            let decision = Box::pin(summary_recovery::choose(
                attempt,
                diagnostic.clone().rejected("projection", projected_tokens),
                session,
                config,
                model_name,
                tool_schemas,
                llm,
                budget,
                counter,
                &plan,
                projected_tokens,
                event_tx,
            ));
            let result = await_summary_step(decision, automatic_cancel, deadline).await;
            attempt.stop_offer();
            match result {
                Ok(Some(rechecked))
                    if pass.route_confirmed()
                        && summary_recovery::model_is_current(session, config) =>
                {
                    // A durable archive supersedes this provisional diagnostic.
                    // A rebase leaves it observable through the intact fit check.
                    attempt.diagnostic(
                        round_deadline
                            .track(diagnostic.clone().rejected("projection", projected_tokens)),
                    );
                    prepared_context = rechecked;
                    less = true;
                }

                Err(interruption) => return self.interrupted(interruption),
                _ => {}
            }
        }
        if misses_target && !less {
            summary_recovery::reject(
                session,
                config,
                activity.as_deref(),
                pressure,
                round_deadline.track(if projected_tokens > range.target_tokens {
                    diagnostic.rejected("projection", projected_tokens)
                } else {
                    diagnostic.rejected("finalization", estimated)
                }),
            );
            let unchanged_projection = projection.zip(final_context_hashes).and_then(
                |((attempt, live_context), final_context)| {
                    // A rejection under changed live inputs says nothing about the
                    // earlier request and must not suppress a future attempt there.
                    (live_context == final_context.finish().1).then_some(attempt)
                },
            );
            if let Some((summary, projection)) = attempt.zip(unchanged_projection) {
                *config.automatic_message_summary_no_progress.lock() = Some(
                    AutomaticMessageSummaryNoProgress::ProviderRequestAboveTarget {
                        summary,
                        projection,
                    },
                );
            }

            return self.exceeded(projected_tokens).await;
        }
        pass.record_projection(&mut plan, projected_tokens);
        plan.summary_budget_clamped |= summary_report.budget_clamped;
        plan.summary_budget_clamp_reason = summary_report
            .budget_clamp_reason
            .or(plan.summary_budget_clamp_reason);
        plan.quality = quality;
        plan.summary_parts = summarizer.take_map_receipts();
        plan.summarization_map_calls = summary_report.map_calls;
        plan.summarization_reduce_calls = summary_report.reduce_calls;
        plan.summarization_fallback_used = summary_report.fallback_used;
        plan.compressed_less = less;
        plan.logical_pass_id = Some(pass.logical_pass_id.clone());

        let elapsed = start.elapsed();
        let latency_ms = elapsed.as_millis() as u64;
        let compression_ratio = if plan.active_usage_after_percent > 0.0 {
            plan.active_usage_before_percent / plan.active_usage_after_percent
        } else {
            0.0
        };
        plan.compression_ratio = compression_ratio;
        plan.model_used = Some(summary_model.to_string());
        plan.latency_ms = latency_ms;

        self.commit_generated(session, output, plan, prepared_context, deadline)
            .await
    }
}
