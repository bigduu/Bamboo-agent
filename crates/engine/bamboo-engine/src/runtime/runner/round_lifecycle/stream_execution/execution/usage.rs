//! Track one billed call from dispatch until its usage is either final or
//! handed to the paired read observer. Preserve the writer on early returns.
use super::*;

impl<'a> Call<'a> {
    pub(super) fn begin_accounting(
        &self,
        session: &Session,
        prepared_envelope: &PreparedRequestEnvelope,
        tool_schemas: &[ToolSchema],
        planned: &mut LlmRequestPlan,
    ) -> Accounting<'a> {
        let config = self.config;
        let session_id = self.frame.session_id;
        let model = self.frame.model;
        let provider_type = self.frame.provider_type;
        let provider_name = self.frame.provider_name;
        // Start only at the actual dispatch boundary: failed prompt preflight is
        // not an LLM request. The same span remains alive through stream consumption.
        let observation =
            bamboo_infrastructure::telemetry::Observation::llm(provider_type, model, session_id);
        // Capture once after preflight, from the same immutable IR, schemas and
        // policy used for dispatch. The local processor never exports hashes.
        let journal_enabled =
            crate::token_usage_log::COLLECTION_ENABLED && config.persistence.is_some();
        let frame_snapshot = (journal_enabled
            || observation.is_recording()
            || config.frame_manager.project_affinity)
            .then(|| {
                prompt_frame::capture(
                    &prepared_envelope.ir,
                    tool_schemas,
                    &planned.request_options,
                    session.created_at.timestamp_micros(),
                )
            })
            .flatten()
            .map(Arc::new);
        if let (Some(frame), Some(responses)) =
            (&frame_snapshot, planned.request_options.responses.as_mut())
        {
            if let Some(key) = config.frame_manager.project_key(
                session,
                config.app_data_dir.as_deref(),
                (provider_name, provider_type, model),
                frame,
            ) {
                responses.prompt_cache_key = Some(key);
            }
        }
        let model_started = observation.is_recording().then(std::time::Instant::now);
        if model_started.is_some() {
            let cache = bamboo_compression::counter::token_count_cache_stats();
            observation.token_cache_snapshot(cache.hits, cache.misses, cache.entries);
        }
        let call_uuid = uuid::Uuid::new_v4();
        let call_id = call_uuid.to_string();
        observation.model_call_id(&call_id);
        let trace_ids = observation.trace_ids();
        let guard = ModelUsageGuard {
            runner: config.hook_runner.clone(),
            selected_output:
                crate::runtime::execution::visible_messages::SELECTED_MODEL_USAGE_OUTPUT
                    .try_with(Arc::clone)
                    .ok(),
            metrics: config.metrics_collector.as_ref(),
            metrics_session_id: session_id,
            call_id: call_uuid,
            receipt: config
                .persistence
                .as_deref()
                .filter(|persistence| {
                    let managed_child = session.kind == bamboo_domain::SessionKind::Child
                        && (config.ticket_worker_plan.is_some()
                            || session
                                .metadata
                                .contains_key(crate::ticket_runtime::TICKET_DISPATCH_KEY));
                    persistence.records_model_call_usage()
                        && !crate::ticket_runtime::is_managed_work_root(session)
                        && !managed_child
                })
                .map(|persistence| ModelUsageWriter {
                    persistence,
                    provider_id: provider_name.or(provider_type),
                    model_id: model,
                }),
            session_birth: session.created_at,
            root_session_id: bamboo_infrastructure::telemetry::session_reference(
                &session.root_session_id,
            ),
            snapshot: bamboo_infrastructure::telemetry::session_reference(session_id).map(
                |session_id| bamboo_domain::ModelCallUsage {
                    schema_version: 1,
                    event_id: call_id.clone(),
                    call_id: call_id.clone(),
                    run_id: bamboo_infrastructure::telemetry::current_run_id(&session_id),
                    session_id,
                    provider: provider_type
                        .and_then(bamboo_infrastructure::telemetry::safe_provider),
                    model: bamboo_infrastructure::telemetry::safe_identifier(model),
                    status: bamboo_domain::ModelCallStatus::Cancelled,
                    trace_id: trace_ids.as_ref().map(|ids| ids.0.clone()),
                    span_id: trace_ids.map(|ids| ids.1),
                    usage: None,
                },
            ),
        };

        Accounting {
            guard,
            observation,
            journal: Journal {
                frame_snapshot,
                journal_enabled,
            },
            model_started,
        }
    }

    pub(super) fn initial_usage(&self, session: &mut Session, request: &Fitted<'_>) {
        let Fitted {
            budget,
            prepared_context,
            final_usage,
            ..
        } = request;
        let event_tx = self.frame.event_tx;

        // Carry the last completed provider result through prompt preparation. A
        // newly prepared budget is not evidence of a real zero-cache provider
        // response, so consumers must not flash it as Cache 0%.
        let previous_cache_read_input_tokens = session
            .token_usage
            .as_ref()
            .map(|usage| usage.cache_read_input_tokens)
            .unwrap_or(0);
        let previous_provider_prompt_usage = session
            .token_usage
            .as_ref()
            .and_then(|usage| usage.provider_prompt_usage)
            .map(|mut usage| {
                usage.retained_from_previous_call = true;
                usage
            });

        // Send token budget update AFTER LLM call succeeds.
        // This timing gives frontend time to subscribe to /events endpoint.
        let usage = TokenBudgetUsage {
            system_tokens: prepared_context.token_usage.system_tokens,
            summary_tokens: prepared_context.token_usage.summary_tokens,
            window_tokens: prepared_context.token_usage.window_tokens,
            total_tokens: prepared_context.token_usage.total_tokens,
            max_context_tokens: budget.max_context_tokens,
            budget_limit: prepared_context.token_usage.budget_limit,
            truncation_occurred: prepared_context.truncation_occurred,
            segments_removed: prepared_context.segments_removed,
            prompt_cached_tool_outputs: prepared_context.prompt_cached_tool_outputs,
            prompt_cached_tool_tokens_saved: prepared_context.prompt_cached_tool_tokens_saved,
            thinking_tokens: 0,
            cache_read_input_tokens: previous_cache_read_input_tokens,
            provider_prompt_usage: previous_provider_prompt_usage,
            context_pressure: budget.context_pressure(final_usage.input_tokens),
        };

        session.token_usage = Some(usage.clone());

        // The gauge is replaceable. Never hold an accepted provider stream
        // or delay its accounting behind a saturated display queue.
        let _ = event_tx.try_send(AgentEvent::TokenBudgetUpdated { usage });
    }

    pub(super) fn update_usage(
        &self,
        session: &mut Session,
        stream_output: &StreamHandlingOutput,
    ) -> u64 {
        let event_tx = self.frame.event_tx;
        let session_id = self.frame.session_id;
        // Update session token usage with actual output/thinking/cache stats from the LLM response.
        if let Some(ref mut usage) = session.token_usage {
            usage.thinking_tokens = stream_output.thinking_tokens as u32;
            usage.cache_read_input_tokens = stream_output.cache_read_input_tokens as u32;
            let provider_prompt_usage = ProviderPromptUsage {
                input_tokens: stream_output.input_tokens,
                cache_creation_input_tokens: stream_output.cache_creation_input_tokens,
                cache_read_input_tokens: stream_output.cache_read_input_tokens,
                retained_from_previous_call: false,
            };
            // This legacy DTO has no per-field unknown representation. Avoid
            // publishing an exact-looking cache ratio when the authoritative
            // provider snapshot omitted or invalidated its input or cache count.
            let prompt_fields_known = stream_output.provider_usage.is_none_or(|snapshot| {
                snapshot.input_tokens.is_some() && snapshot.cache_read_input_tokens.is_some()
            });
            usage.provider_prompt_usage = (prompt_fields_known
                && provider_prompt_usage.total_input_tokens() > 0)
                .then_some(provider_prompt_usage);
        }

        if let Some(usage) = session.token_usage.clone() {
            let _ = event_tx.try_send(AgentEvent::TokenBudgetUpdated { usage });
        }

        let cache_write_input_tokens = stream_output
            .provider_usage
            .and_then(|usage| usage.cache_write_input_tokens)
            .unwrap_or(0);
        if stream_output.cache_creation_input_tokens > 0
            || stream_output.cache_read_input_tokens > 0
            || cache_write_input_tokens > 0
        {
            tracing::info!(
            "[{}] Provider prompt cache: creation={}, read={}, write={}, output={}, thinking={}",
            session_id,
            stream_output.cache_creation_input_tokens,
            stream_output.cache_read_input_tokens,
            cache_write_input_tokens,
            stream_output.output_tokens,
            stream_output.thinking_tokens,
        );
        }

        cache_write_input_tokens
    }

    pub(super) async fn write_usage(
        &self,
        session: &mut Session,
        stream_output: &StreamHandlingOutput,
        usage_guard: &ModelUsageGuard<'_>,
        journal: Journal,
        model_call: Option<bamboo_domain::ModelCallUsage>,
        pending: Option<(
            &runner::observation::ObservationReceipt,
            ProviderModelCallUsage,
        )>,
    ) -> Result<(), AgentError> {
        let config = self.config;
        let model = self.frame.model;
        let session_id = self.frame.session_id;
        let provider_name = self.frame.provider_name;

        let cache_write_input_tokens = self.update_usage(session, stream_output);
        let Journal {
            journal_enabled,
            frame_snapshot,
        } = journal;
        // The optional analytics log shares the same turn-owned writer.
        if let Some(persistence) = config.persistence.as_ref() {
            // Capture values at completion, serialize only on the log writer. Native
            // observations can now start their receipt and admission before JSON work.
            let record = journal_enabled.then(|| {
                crate::token_usage_log::TokenUsageRecord::new(
                    chrono::Utc::now().to_rfc3339(),
                    session_id,
                    model,
                    provider_name.unwrap_or(""),
                    session.messages.len(),
                    session.token_usage.as_ref(),
                    stream_output.cache_creation_input_tokens,
                    stream_output.cache_read_input_tokens,
                    cache_write_input_tokens,
                    stream_output.input_tokens,
                    stream_output.output_tokens,
                    stream_output.thinking_tokens,
                    context_management_telemetry(session, config),
                )
            });
            if let Some((receipt, call)) = pending {
                let persistence = Arc::clone(persistence);
                let session_id = session_id.to_owned();
                let birth = usage_guard.session_birth;
                let diagnostic = record.map(|record| {
                    let persistence = Arc::clone(&persistence);
                    async move {
                        append_usage_log(persistence.as_ref(), record, model_call, frame_snapshot)
                            .await
                    }
                });
                receipt.start(
                    async move {
                        let id = call.call_id;
                        persistence
                            .publish_observation_usage(&session_id, birth, call)
                            .await
                            .map_err(|error| usage_error(id, error))
                    },
                    diagnostic,
                )?;
            } else if let Some(record) = record {
                append_usage_log(persistence.as_ref(), record, model_call, frame_snapshot).await;
            }
        }

        Ok(())
    }
}
