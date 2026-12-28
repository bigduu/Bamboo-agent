//! Form the final IR once, then drive that exact provider future through
//! connection retries, live bootstrap registration and observation pairing.
use super::*;

impl<'a> Call<'a> {
    fn render(
        &self,
        session: &mut Session,
        request: &mut Fitted<'_>,
    ) -> Result<(LlmRequestPlan, StreamTimeoutContext), AgentError> {
        let config = self.config;
        let continuation_enabled = self.continuation_enabled;
        let session_id = self.frame.session_id;
        let model = self.frame.model;
        let provider_name = self.frame.provider_name;
        let reasoning_effort = self.frame.reasoning_effort;
        let cancel_token = self.frame.cancel_token;

        let RoundRecoveryPolicy {
            task_split,
            standalone_discovery,
            ..
        } = self.policy;
        let responses_policy = &self.responses_policy;
        let prepared_envelope = &mut request.prepared_envelope;
        let previous_response_id = &request.previous_response_id;
        let tool_schemas = request
            .projected_schemas
            .as_deref()
            .unwrap_or(&request.tool_dispatch.catalog);
        // Side-channel diagnostic: record whether the cacheable stable prefix drifted
        // from the previous round (esp. shrinks, which drop cached content). Never
        // affects what is sent below.
        lifecycle::prefix_drift::record_prefix_drift(
            session,
            config.app_data_dir.as_deref(),
            &prepared_envelope.stable_prefix_sections,
        );
        // Set the stateful Responses continuation on the IR (boundary = the last
        // assistant turn in the model transcript) BEFORE planning, so the provider — or
        // the default lowering — derives the delta itself from addressable runs and the
        // plan's wire label reflects it.
        if let Some(response_id) = previous_response_id.as_deref() {
            let last_committed_assistant_id = prepared_envelope
                .ir
                .run(SegmentRole::ModelTranscript)
                .iter()
                .rev()
                .find(|message| matches!(message.role, Role::Assistant))
                .map(|message| message.id.clone());
            prepared_envelope.ir.continuation = Some(Continuation {
                previous_response_id: response_id.to_string(),
                last_committed_assistant_id,
            });
        }

        // Single home for turning the canonical envelope into a concrete provider
        // request (request POLICY + observability). The ledger keeps every previously
        // emitted item byte-stable while appending real turns and context events.
        let mut planned = plan_llm_request(
            prepared_envelope,
            session_id,
            reasoning_effort,
            tool_schemas.len(),
            request.required_tool,
            request.final_usage,
        );
        if task_split.is_some() || standalone_discovery {
            planned.request_options.parallel_tool_calls = Some(false);
        }
        if !continuation_enabled {
            tracing::debug!(
                "[{}] Responses API previous_response_id disabled (store={:?}, provider={})",
                session_id,
                responses_policy.store,
                provider_name.unwrap_or("unknown")
            );
        }
        // Structured, inspectable record of how this request was rendered.
        planned.render.log(session_id);
        persist_request_render_metadata(session, &planned.render);

        let timeout_context = crate::runtime::stream::handler::StreamTimeoutContext::new(
            config.stream_timeout,
            provider_name,
            Some(model),
        )
        .allow_turn_retry_before_semantic_output()
        .begin_request();

        // ONE canonical dispatch: every provider renders the IR. The default lowering
        // (chat / continuation-delta) and the provider overrides (Anthropic block-native
        // system, OpenAI/Copilot Responses view) all derive their wire from this IR.
        // The provider future itself is covered by the same transport-idle policy as
        // the returned stream. This bounds proxies that accept the request but never
        // return response headers, a phase the per-frame watchdog cannot observe.
        if let Some(binding) = bamboo_domain::ChildContextBinding::from_session(session)
            .map_err(|error| AgentError::Budget(error.to_string()))?
        {
            // Check the provider-bound IR after reconciliation/checkpoint/reprepare,
            // rather than treating a retained Session message as proof of delivery.
            binding
                .validate_messages(&session.id, &prepared_envelope.ir.body_chat())
                .map_err(|error| AgentError::Budget(error.to_string()))?;
            if prepared_envelope.ir.continuation.is_some() {
                return Err(AgentError::Budget(
                    bamboo_domain::ChildContextPacketError::Invalid.to_string(),
                ));
            }
        }
        if cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }

        Ok((planned, timeout_context))
    }

    fn observe_stream(
        &self,
        stream: bamboo_llm::LLMStream,
        completion: &CompletionDiagnostics,
        timeout_context: &mut StreamTimeoutContext,
        model_started: Option<std::time::Instant>,
        http_retry_observer: &bamboo_llm::retry::InitialHttpRetryObserver,
    ) -> (bamboo_llm::LLMStream, bool) {
        let config = self.config;
        let resume = self.resume;

        // Use only the map produced by this accepted bootstrap. Filter visible
        // tokens before either realtime delivery or buffered transcript assembly.
        let stream =
            completion.masking_stream(timeout_context.observe_answer_before_masking(stream));
        let stream: bamboo_llm::LLMStream = if let Some(model_started) = model_started {
            let mut started = Some(model_started);
            Box::pin(stream.inspect(move |chunk| {
                if let Some(start) = started {
                    if matches!(chunk, Ok(bamboo_llm::LLMChunk::Token(text)) if !text.is_empty()) {
                        bamboo_infrastructure::telemetry::record_first_model_text(start.elapsed());
                        started = None;
                    }
                }
            }))
        } else {
            stream
        };
        let provider_manages_retry_budget = http_retry_observer.request_budget_managed();
        // Never restart a spent connector policy or a stateful continuation.
        let fresh_permit = http_retry_observer
            .stream_retry_permit()
            .filter(|_| completion.allows_private_stream_retry());
        timeout_context.stage_initial_reasoning = fresh_permit.is_some();
        timeout_context.stream_diagnostics = Some(completion.clone());
        let permit = fresh_permit
            .as_deref()
            .or_else(|| resume.map(|retry| retry.permit.as_ref()));
        if let (Some(permit), Some(run)) = (permit, config.run_deadline) {
            let available = run.remaining().saturating_sub(run.delivery_reserve());
            timeout_context.allocate_private_wait(
                permit.remaining().min(available),
                std::time::Duration::from_millis(lifecycle::LLM_RETRY_BASE_DELAY_MS),
            );
        }
        if provider_manages_retry_budget {
            timeout_context.managed_response_established();
            timeout_context.request_activity =
                Some(http_retry_observer.subscribe_request_activity());
        }

        (stream, provider_manages_retry_budget)
    }

    pub(super) async fn send(
        &self,
        draft: &mut RequestDraft<'_>,
        mut request: Fitted<'a>,
    ) -> Outcome {
        let config = self.config;
        let llm = self.llm;
        let round = self.round;
        let frame = self.frame;
        let resume = self.resume;
        let model = self.frame.model;
        let session_id = self.frame.session_id;
        let cancel_token = self.frame.cancel_token;
        let event_tx = self.frame.event_tx;

        let RoundRecoveryPolicy {
            retry: recovery,
            disconnect,
            task_split,
            standalone_discovery,
            ..
        } = self.policy;
        let resuming = resume.is_some();
        let tools_disabled = self.policy.tools_disabled();
        let session = &mut *draft.session;
        // Freeze the already-reconciled request's Session before the following
        // diagnostic-only mutations. The final IR, schemas and options below are
        // then retained by the very same pinned provider future; no retry may
        // rebuild them from this snapshot.
        let live_bootstrap = match (
            config.live_bootstrap_host.as_ref(),
            config.persistence.as_ref(),
            config.session_inbox.as_ref(),
        ) {
            (Some(host), Some(persistence), Some(inbox)) if recovery.is_none() => persistence
                .root_actor_writer()
                .filter(|owner| {
                    owner.fence.actor_id == session.id
                        && owner.created_at == session.created_at
                        && session.kind == bamboo_domain::SessionKind::Root
                        && session.authority_identity.is_ordinary()
                })
                .and_then(|owner| {
                    live_bootstrap_snapshot(session).map(|snapshot| {
                        (
                            host.clone(),
                            persistence.clone(),
                            inbox.clone(),
                            owner,
                            snapshot,
                        )
                    })
                }),
            _ => None,
        };

        let (mut planned, mut timeout_context) = self.render(session, &mut request)?;
        let Fitted {
            prepared_envelope,
            previous_response_id,
            budget,
            output_plan,
            tool_dispatch,
            ..
        } = &request;
        let required_tool = request.required_tool;
        let final_usage = request.final_usage;
        let observation_checkpoint = request.observation_checkpoint;
        let tool_schemas = request
            .projected_schemas
            .as_deref()
            .unwrap_or(&tool_dispatch.catalog);
        let mut accounting =
            self.begin_accounting(session, prepared_envelope, tool_schemas, &mut planned);
        let observation = &accounting.observation;
        let call_uuid = accounting.guard.call_id;
        let (http_retry_observer, live_offer) = if live_bootstrap.is_some() {
            let (observer, receiver) =
                bamboo_llm::retry::InitialHttpRetryObserver::with_live_bootstrap();
            (observer, Some(receiver))
        } else {
            (
                Arc::new(bamboo_llm::retry::InitialHttpRetryObserver::default()),
                None,
            )
        };
        let retry_log = RequestRetryLog {
            observer: http_retry_observer.clone(),
            call_id: call_uuid,
            accepted: false,
        };
        let connection_rx = track_retries(event_tx, &http_retry_observer);
        let window_limit = output_plan.window_limit;
        let output_limit = output_plan.output_limit();
        let recovery = recovery.map(|retry| match window_limit {
            Some(limit) => retry.tighten_output_limit(limit),
            None => retry,
        });
        tracing::debug!(
            session_id,
            input_tokens = final_usage.input_tokens,
            output_source = ?output_plan.source,
            requested_output_tokens = output_plan.requested,
            output_tokens = window_limit.or(output_limit),
            provider_default_output = output_limit.is_none(),
            safety_margin = budget.safety_margin,
            "Computed output allowance for the projected model request"
        );
        let measurement_scope = bamboo_tools::tools::exec_command::ExecCommandScope::current()
            .filter(|s| s.measures_chat_input(session_id));
        let mut completion = CompletionDiagnostics::for_agent_round(recovery)
            .with_masking_conversation(session)
            .with_chat_input_measurement(measurement_scope.is_some())
            .with_private_stream_retry(
                disconnect.is_some() && !resuming && previous_response_id.is_none(),
            )
            .with_model_window_limit(window_limit)
            .with_provider_default_output(output_limit.is_none())
            .with_tools_disabled(tools_disabled);
        if prepared_envelope.lessons_sha256.is_some() {
            if let Some(lines) = &session.lesson_context {
                completion = completion.with_prompt_lines(LESSON_HEADING, lines);
            }
        }
        let changes = config
            .session_model_router
            .as_ref()
            .and_then(|router| router.sessions.get(session_id))
            .filter(|entry| entry.read().created_at == session.created_at)
            .map(|entry| entry.model_selection_changes());
        // The provider bootstrap includes checkpoint and registration futures.
        // Keep that state off the stack as it crosses both select loops.
        if resuming
            && config
                .run_deadline
                .is_some_and(|d| d.remaining() <= d.delivery_reserve())
        {
            return Err(AgentError::Budget(
                "stream retry would consume the delivery reserve".into(),
            ));
        }
        // Both the private checkpoint window and the accepted stream belong
        // to one request. They share the same admission checks, read slots and
        // pending work. A changed request source discards the whole plan.
        // A single structured explicit workflow has a fail-closed first step: the
        // model must call load_skill before any answer tokens become user-visible.
        // Keep that first stream silent; the pipeline verifies and executes the
        // model-issued call, then later rounds stream normally once activation is
        // mirrored into the runner-owned Session.
        let activation_pending =
            crate::runtime::runner::session_setup::legacy_instruction::explicit_activation_pending(
                session,
            );
        // The opt-in evidence check must publish only the final, checked answer.
        // A cap summary also stays private until its completion is validated.

        let replies = publication::Replies::new(
            self.policy,
            activation_pending,
            config.features_final_evidence_check,
        );
        let visible = replies.visible;
        let desktop = frame
            .output_limit_recovery
            .and_then(|p| p.desktop)
            .filter(|_| {
                visible
                    && !resuming
                    && lifecycle::uses_sticky_fallback(tool_dispatch.mode)
                    && llm.native_transcript_protocol(model).is_none()
                    && required_tool.is_none()
                    && task_split.is_none()
                    && !standalone_discovery
            });
        // At this point the final request and its policy-checked wire catalog
        // are frozen. Only the independently authorized launch can run in parallel.
        let immediate = desktop
            .filter(|_| observation_checkpoint.is_none() && previous_response_id.is_none())
            .and_then(|d| {
                runner::desktop::Launch::immediate(session, tool_schemas).map(|l| (d, l))
            });
        let mut started_launch = None;
        let read_plan = frame
            .output_limit_recovery
            .and_then(|p| p.observation_tools)
            .filter(|_| {
                visible && !resuming && tool_schemas.iter().any(|s| s.function.name == "Read")
            })
            .and_then(|plan| {
                runner::streamed_reads::StreamReads::new(config, session, plan.tools, plan.policy)
            });
        let mut reads = read_plan.map(Box::new);
        let bootstrap = Box::pin(async {
            let bootstrap = observation.scope(bamboo_llm::retry::with_upstream_retry(
            config.upstream_retry,
            crate::runtime::stream::handler::await_stream_bootstrap_observed(
                bamboo_llm::provider::scope_completion_diagnostics(completion.clone(), async {
                    round
                        .deadline
                        .finish(crate::runtime::context_compaction::recovery::Dispatch::Continuing);
                    lifecycle::image_request::chat(&completion);
                    if desktop.is_some() {
                        tracing::debug!(target:"bamboo_engine::runtime::runner::desktop",%session_id,"Nova provider request");
                    }
                    let request = llm.chat_stream_ir(
                        &prepared_envelope.ir,
                        tool_schemas,
                        output_limit,
                        model,
                        Some(&planned.request_options),
                    );
                    match resume {
                        Some(retry) => {
                            let request = retry.permit.scope(request);
                            if let Some(run) = config.run_deadline {
                                let available =
                                    run.remaining().saturating_sub(run.delivery_reserve());
                                tokio::time::timeout(available, request)
                                    .await
                                    .map_err(|_| {
                                        bamboo_llm::LLMError::RequestFailed(
                                            "stream replacement reached the delivery reserve"
                                                .into(),
                                        )
                                    })?
                            } else {
                                request.await
                            }
                        }
                        None => request.await,
                    }
                }),
                cancel_token,
                session_id,
                &timeout_context,
                http_retry_observer.clone(),
            ),
        ));
            tokio::pin!(bootstrap);
            if let Some((executor, launch)) = immediate {
                // A pre-launch snapshot cannot be offered for live replacement
                // after the tool checkpoint. Cancellation still owns both futures.
                drop(live_offer);
                tracing::debug!(target:"bamboo_engine::runtime::runner::desktop",%session_id,"Nova explicit launch");
                let (window, response) = tokio::join!(
                    executor.start(
                        &launch,
                        draft.session,
                        config,
                        llm,
                        event_tx,
                        tool_dispatch,
                        cancel_token
                    ),
                    async {
                        let response = bootstrap.await;
                        tracing::debug!(target:"bamboo_engine::runtime::runner::desktop",%session_id,"Nova provider ready");
                        response
                    }
                );
                started_launch = Some((launch, window));
                return response;
            }
            if let Some(writer) = observation_checkpoint {
                let confirmed = async {
                    let change = draft
                        .checkpoint(writer, CheckpointFit::Reusable)
                        .await
                        .map_err(|error| {
                            AgentError::LLMNonRetryable(format!(
                                "observation checkpoint failed before response: {error}"
                            ))
                        })?;
                    if change != RequestChange::Unchanged {
                        return Err(AgentError::LLMNonRetryable(
                        "observation checkpoint adopted a different request source; response discarded".into()
                    ));
                    }
                    tracing::debug!(target:"bamboo.session_persistence",phase="observation_confirmed",
                    "Paired observation committed before exposing response");
                    Ok(())
                };
                if let Some(response) = runner::observation::receive_while_committing(
                    bootstrap.as_mut(),
                    confirmed,
                    cancel_token,
                    reads.as_deref_mut(),
                )
                .await?
                {
                    return Ok(response);
                }
            }
            let mut live_guard: Option<Box<dyn Send>> = None;
            let result = match (live_bootstrap, live_offer) {
                (Some((host, persistence, inbox, owner, snapshot)), Some(receiver)) => {
                    tokio::select! {
                        biased;
                        _ = cancel_token.cancelled() => Err(AgentError::Cancelled),
                        result = &mut bootstrap => result,
                        received = receiver => {
                            if let Ok(offer) = received {
                                let checkpoint = tokio::select! {
                                    biased;
                                    _ = cancel_token.cancelled() => Err(std::io::Error::other("run cancelled")),
                                    result = persistence.checkpoint_live_bootstrap(&snapshot, inbox.clone(), offer.gate()) => result,
                                };
                                if let Ok(proof) = checkpoint {
                                    if offer.matches_proof(&proof) && !cancel_token.is_cancelled() {
                                        let registered = tokio::select! {
                                            biased;
                                            _ = cancel_token.cancelled() => Err(std::io::Error::other("run cancelled")),
                                            result = host.register(owner, proof, persistence, inbox, offer) => result,
                                        };
                                        if let Ok(guard) = registered {
                                            live_guard = Some(guard);
                                        }
                                    }
                                }
                            }
                            bootstrap.await
                        }
                    }
                }
                _ => bootstrap.await,
            };
            drop(live_guard);
            result
        });
        let bootstrap_result =
            forward_connection_retries(event_tx, cancel_token, connection_rx, async {
                match changes {
                    Some(revisions) => http_retry_observer
                        .at_request_revision(
                            config.session_model_revision.unwrap_or_default(),
                            revisions,
                            bootstrap,
                        )
                        .await
                        .ok_or(AgentError::ModelSelectionChanged),
                    None => Ok(bootstrap.await),
                }
            })
            .await;
        let session = &mut *draft.session;

        let stream = bootstrap_result?.and_then(|result| {
            result.map_err(|error| bootstrap_error(session, &http_retry_observer, error))
        });
        let stream = match stream {
            Ok(stream) => stop_repeated_reasoning(stream, completion.clone()),
            Err(error) => {
                // Bootstrap did not return an accepted stream. Notify the
                // existing dispatch observer without committing a provider receipt.
                let _ = accounting.guard.publish(usage_status(&error), None);
                accounting
                    .observation
                    .finish(crate::runtime::runner::telemetry_error_outcome(&error));
                if started_launch.is_some() && !matches!(error, AgentError::Cancelled) {
                    return Err(AgentError::LLMNonRetryable(format!(
                        "Stream failed after Nova launch: {error}"
                    )));
                }
                return Err(error);
            }
        };
        if desktop.is_some() && started_launch.is_none() {
            tracing::debug!(target:"bamboo_engine::runtime::runner::desktop",%session_id,"Nova provider ready");
        }

        let (stream, provider_manages_retry_budget) = self.observe_stream(
            stream,
            &completion,
            &mut timeout_context,
            accounting.model_started,
            &http_retry_observer,
        );
        // A planning projection or HTTP rejection never counts as an accepted stream.
        if let Some(scope) = measurement_scope {
            if let Some(input) = completion.chat_input() {
                scope.record_chat_input(session_id, input);
            }
        }

        record_previews(session_id, prepared_envelope);
        let accepted = Accepted {
            stream,
            launch: started_launch,
            desktop,
            reads,
            timeout: timeout_context,
            replies,
            completion,
            retry_log,
            accounting,
            provider_manages_retry_budget,
        };
        self.accepted(session, request, accepted).await
    }
}

fn bootstrap_error(
    session: &mut Session,
    http_retry_observer: &bamboo_llm::retry::InitialHttpRetryObserver,
    error: bamboo_llm::LLMError,
) -> AgentError {
    if matches!(error, bamboo_llm::provider::LLMError::RequestFailed(_)) {
        if let Some(diagnostic) = http_retry_observer
            .terminal_diagnostic()
            .filter(|d| d.matches_error_message(&error.to_string()))
        {
            // The existing terminal Session checkpoint carries this
            // safe receipt. No provider error text enters the DTO.
            session.record_llm_request_diagnostic(diagnostic);
        }
    }
    if matches!(
        error,
        bamboo_llm::provider::LLMError::RequestFailed(_) | bamboo_llm::provider::LLMError::Auth(_)
    ) {
        // Authentication types outrank text in an upstream body:
        // even overflow-looking text cannot authorize another call.
        return AgentError::LLMNonRetryable(error.to_string());
    }
    // Request or response body errors can happen after request
    // bytes were sent. Their source text must not trigger model
    // context recovery that replays the request.
    let body_failure = is_http_body_failure(&error);
    let message = format_provider_error(error);
    if body_failure {
        AgentError::LLMNonRetryable(message)
    } else if is_llm_overflow_error(&message) {
        AgentError::LLMOverflow(message)
    } else if http_retry_observer.request_budget_managed() {
        // Terminal auth, request-validation and transport failures
        // must not reset the same provider-owned request budget.
        AgentError::LLMNonRetryable(message)
    } else {
        AgentError::LLM(message)
    }
}

fn record_previews(session_id: &str, prepared_envelope: &PreparedRequestEnvelope) {
    // Authorize receipt reads from this accepted view only, excluding
    // preparation passes and requests which never established a stream.
    if let Some(scope) = bamboo_tools::tools::exec_command::ExecCommandScope::current()
        .filter(|s| s.has_receipt_archive(session_id))
    {
        let arguments = scope.has_argument_archive(session_id);
        for row in prepared_envelope.ir.run(SegmentRole::ModelTranscript) {
            if arguments && row.role == Role::Assistant {
                for call in row.tool_calls.iter().flatten() {
                    if call.function.name == "exec_command" {
                        scope.record_argument_preview(
                            session_id,
                            &call.id,
                            &call.function.arguments,
                        );
                    }
                }
            }
            if row.role == Role::Tool && row.content.contains("\"context_preview\"") {
                if let Ok(receipt) = serde_json::from_str(&row.content) {
                    scope.record_receipt_preview(session_id, &receipt);
                }
            }
        }
    }
}

fn track_retries(
    event_tx: &mpsc::Sender<AgentEvent>,
    http_retry_observer: &bamboo_llm::retry::InitialHttpRetryObserver,
) -> watch::Receiver<ConnectionRetryState> {
    let progress_events = event_tx.clone();
    http_retry_observer.report_progress(move |retry| {
        let _ = progress_events.try_send(AgentEvent::UpstreamRetryScheduled {
            http_status: retry.status,
            retry_delay_ms: retry.delay.as_millis().min(u128::from(u64::MAX)) as u64,
        });
    });
    let (connection_tx, connection_rx) = watch::channel(ConnectionRetryState::default());
    http_retry_observer.report_connection_retry(move |delay| {
        let retry_at = delay
            .and_then(|delay| chrono::Duration::from_std(delay).ok())
            .and_then(|delay| chrono::Utc::now().checked_add_signed(delay));
        connection_tx.send_replace(ConnectionRetryState {
            waiting: delay.is_some(),
            retry_at,
        });
    });
    connection_rx
}
