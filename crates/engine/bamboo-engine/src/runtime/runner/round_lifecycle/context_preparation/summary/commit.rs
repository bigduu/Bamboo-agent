//! The checkpoint is the publication boundary. Keep the local path's
//! blocking status and distinct zero-change behavior separate from generation.
use super::*;

impl Pass<'_> {
    async fn receipt(
        &self,
        session: &Session,
        plan: &CompressionPlan,
        compressed_count: usize,
        tokens_saved: u32,
        trigger_type: &CompressionTriggerType,
        latency_ms: u64,
    ) {
        let Request {
            config,
            session_id,
            event_tx,
            ..
        } = self.request;

        let usage_percent = self.usage_percent;
        if let Some(tx) = event_tx {
            let _ = tx
                .send(summary_receipt(
                    compressed_count,
                    tokens_saved,
                    usage_percent,
                    plan.active_usage_after_percent,
                    trigger_type,
                ))
                .await;
            publish_applied_compaction_usage(session, tx);
        }

        // Emit metrics event for observability.
        if let Some(collector) = config.metrics_collector.as_ref() {
            collector.context_compressed(
                session_id,
                session
                    .agent_runtime_state
                    .as_ref()
                    .and_then(|state| state.round.last_round_id.clone())
                    .unwrap_or_else(|| session_id.to_string()),
                compressed_count as u32,
                tokens_saved,
                usage_percent,
                plan.active_usage_after_percent,
                summary_trigger_label(trigger_type),
                latency_ms,
            );
        }
    }
}

impl Run<'_, '_> {
    pub(super) async fn commit_local(
        mut self,
        session: &mut Session,
        output: Output<'_, '_>,
        plan: CompressionPlan,
        prepared_context: PreparedContext,
        deadline: Option<tokio::time::Instant>,
    ) -> Outcome {
        let pass = self.pass;
        let Request {
            config,
            event_tx,
            phase_label,
            cancel_token,
            user_command,
            ..
        } = pass.request;

        let activity = &pass.activity;
        if let Some(interruption) = summary_interruption(cancel_token, deadline) {
            return self.interrupted(interruption);
        }
        if !user_command {
            if let Some(activity) = activity {
                activity.saving();
            }
        }
        let changed = match commit_message_summary_plan(session, config, &plan).await {
            Ok(changed) => changed,
            Err(error) => {
                if let Some(activity) = activity {
                    activity.record_outcome("failed_checkpoint");
                }
                emit_context_compression_status(event_tx, phase_label, "failed_checkpoint").await;
                return Err(error);
            }
        };
        if changed > 0 {
            output.publish(session, prepared_context);
            emit_context_compression_status(event_tx, phase_label, "completed").await;
            let tokens_saved = archived_message_tokens_saved(session, &plan);

            pass.receipt(session, &plan, changed, tokens_saved, &plan.trigger_type, 0)
                .await;
        }
        Ok(changed > 0)
    }

    pub(super) async fn commit_generated(
        mut self,
        session: &mut Session,
        mut output: Output<'_, '_>,
        plan: CompressionPlan,
        prepared_context: PreparedContext,
        deadline: Option<tokio::time::Instant>,
    ) -> Outcome {
        let pass = self.pass;
        let Request {
            config,
            session_id,
            phase_label,
            cancel_token,
            user_command,
            message_summary,
            ..
        } = pass.request;

        let activity = &pass.activity;
        let usage_percent = pass.usage_percent;
        let auto_threshold = pass.auto_threshold;
        // Once the existing checkpoint starts, let it finish its fenced write.
        if let Some(interruption) = summary_interruption(cancel_token, deadline) {
            return self.interrupted(interruption);
        }
        if !user_command {
            if let Some(activity) = activity {
                activity.saving();
                activity.record_outcome("failed_checkpoint");
            }
        }
        if plan.compressed_less {
            // The live turn can still contain the permission and tool exposure
            // bookkeeping normally checkpointed just before provider dispatch.
            // Synchronize via that same append-safe writer, then *reject* the
            // preview if any provider-relevant state was adopted during the save.
            let before = summary_prepared_provider_state(session)?;
            let mut staged = Box::new(session.clone());
            let persistence = config
                .persistence
                .as_ref()
                .expect("observed recovery requires a writer");
            if let Err(error) = persistence.checkpoint_runtime_session(&mut staged).await {
                self.send("failed_checkpoint");
                return Err(AgentError::Budget(format!(
                    "Could not stabilize the current turn for summary recovery: {error}"
                )));
            }
            *session = *staged;
            if summary_prepared_provider_state(session)? != before
                || !summary_recovery::model_is_current(session, config)
                || !pass.route_confirmed()
            {
                if let Some(attempt) = activity {
                    attempt.record_outcome("skipped");
                }

                self.send("skipped");
                return Ok(false);
            }
            if let Some(interruption) = summary_interruption(cancel_token, deadline) {
                return self.interrupted(interruption);
            }
        }
        let commit = if message_summary {
            commit_message_summary_plan(session, config, &plan).await
        } else {
            commit_full_summary_plan(
                session,
                config,
                &plan,
                output.prepared.is_some(),
                output.destination.take(),
            )
            .await
        };
        let compressed_count = match commit {
            Ok(0) => {
                if let Some(activity) = activity {
                    activity.record_outcome("skipped");
                }

                self.status("skipped").await;
                return Ok(false);
            }
            Ok(count) => count,
            Err(error) => {
                self.status(&format!("failed_postcondition:{error}")).await;
                return Err(error);
            }
        };
        output.publish(session, prepared_context);
        tracing::info!(
        "[{}] {} context compression applied: usage={:.1}%, auto_threshold={:.1}%, critical_threshold={}%, compressed_messages={}, usage_after_context_window={:.1}%",
        session_id,
        phase_label,
        usage_percent,
        auto_threshold,
        FORCE_CONTEXT_COMPRESSION_PERCENT,
        compressed_count,
        plan.active_usage_after_percent
    );

        self.status("completed").await;
        let saved_counter = TiktokenTokenCounter::default();
        let tokens_saved = if message_summary {
            archived_message_tokens_saved(session, &plan)
        } else {
            saved_counter
                .count_messages(&plan.messages_to_summarize)
                .saturating_sub(plan.summary_tokens)
        };

        pass.receipt(
            session,
            &plan,
            compressed_count,
            tokens_saved,
            &pass.trigger_type,
            plan.latency_ms,
        )
        .await;
        // Clear manual compression flag after successful compression.
        session.force_manual_compression = None;
        Ok(true)
    }
}
