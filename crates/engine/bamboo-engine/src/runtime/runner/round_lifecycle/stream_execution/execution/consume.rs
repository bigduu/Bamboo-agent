//! Start an observed desktop launch at most once. A committed user update
//! or a launch changes which partial output and retries are still legal.
use super::*;

struct Interrupted<'a> {
    accounting: Accounting<'a>,
    completion: CompletionDiagnostics,
    provider_manages_retry_budget: bool,
    retry_log: RequestRetryLog,
    update: Option<StreamInterruption<'a>>,
    launched: bool,
    replies: Replies,
    input_tokens: u32,
}

impl<'a> Call<'a> {
    pub(super) async fn consume(
        &self,
        session: &mut Session,
        request: &mut Fitted<'_>,
        accepted: Accepted<'a>,
    ) -> Result<Decoded<'a>, AgentError> {
        let config = self.config;
        let frame = self.frame;
        let llm = self.llm;
        let event_tx = self.frame.event_tx;
        let cancel_token = self.frame.cancel_token;
        let session_id = self.frame.session_id;

        let Accepted {
            stream,
            launch: started_launch,
            desktop,
            mut reads,
            timeout: timeout_context,
            completion,
            replies,
            accounting,
            retry_log,
            provider_manages_retry_budget,
        } = accepted;
        let observation = &accounting.observation;
        let visible = replies.visible;
        let tool_dispatch = &mut request.tool_dispatch;
        let tool_schemas = request
            .projected_schemas
            .as_deref()
            .unwrap_or(&tool_dispatch.catalog);
        let update = frame
            .output_limit_recovery
            .and_then(|policy| policy.immediate_update)
            .and_then(|committed| StreamInterruption::for_session(session, config, committed));
        let update_control = update.as_ref().map(|_| StreamUpdateControl::default());
        let stream: bamboo_llm::LLMStream = if desktop.is_some() {
            let id = session.id.clone();
            let mut pending = true;
            Box::pin(stream.inspect(move |chunk| {
            use bamboo_llm::LLMChunk;
            if pending && matches!(chunk, Ok(LLMChunk::ToolCallsIndexed(_) | LLMChunk::ToolCalls(_) | LLMChunk::Token(_))) {
                tracing::debug!(target:"bamboo_engine::runtime::runner::desktop",session_id=%id,"Nova first model delta");
                pending = false;
            }
        }))
        } else {
            stream
        };
        let (stream, mut launch_rx) = if desktop.is_some() && started_launch.is_none() {
            runner::desktop::Launch::observe(session, tool_schemas, stream)
        } else {
            (stream, None)
        };
        let (stream_output_result, launched) = {
            let consume = observation.scope(
                crate::runtime::stream::handler::consume_llm_stream_for_round(
                    stream,
                    visible.then_some(event_tx),
                    cancel_token,
                    session_id,
                    &timeout_context,
                    update_control.as_ref(),
                    reads.as_deref_mut(),
                ),
            );
            tokio::pin!(consume);
            // Pause at the first verified app token. Keep consuming the same provider
            // response concurrently with the ordinary checkpointed tool execution.
            let first = async {
                if let Some(rx) = launch_rx.as_mut() {
                    tokio::select! {
                        biased;
                        result=rx=>if let Ok(launch)=result{return Err(launch)},
                        output=&mut consume=>return Ok(output),
                    }
                }
                Ok((&mut consume).await)
            };
            let first =
                if let Some((update, control)) = update.as_ref().zip(update_control.as_ref()) {
                    update
                        .drive(first, session, config, cancel_token, control)
                        .await?
                } else {
                    first.await
                };
            match first {
                Ok(output) => {
                    if started_launch.is_some() {
                        tracing::info!(target:"bamboo_engine::runtime::runner::desktop",%session_id,"Nova argument stream finished");
                    }
                    (output, started_launch)
                }
                Err(launch) => {
                    if cancel_token.is_cancelled()
                        || update.as_ref().is_some_and(StreamInterruption::committed)
                    {
                        return Err(AgentError::Cancelled);
                    }
                    let d = desktop.expect("launch observer requires a dispatch context");
                    let (window, output) = tokio::join!(
                        d.start(
                            &launch,
                            session,
                            config,
                            llm,
                            event_tx,
                            tool_dispatch,
                            cancel_token
                        ),
                        async {
                            let output = (&mut consume).await;
                            tracing::info!(target:"bamboo_engine::runtime::runner::desktop",%session_id,"Nova argument stream finished");
                            output
                        }
                    );
                    (output, Some((launch, window)))
                }
            }
        };
        if observation.is_recording() {
            if let Some((typed_text, full_json)) = completion.gemini_decode_counts() {
                observation.gemini_decode_counts(typed_text, full_json);
            }
        }
        let mut stream_output = match stream_output_result {
            Ok(output) => output,

            Err(failure) => {
                let interrupted = Interrupted {
                    accounting,
                    completion,
                    retry_log,
                    provider_manages_retry_budget,
                    launched: launched.is_some(),
                    replies,
                    input_tokens: request.final_usage.input_tokens,
                    update,
                };
                return self.interrupted(session, failure, interrupted).await;
            }
        };
        if let Some((launch, window)) = launched {
            // The provider completed even when the launch was cancelled or the
            // final call changed. Settle its receipt and return the original error
            // alongside the attempt usage, before admission of any further input.
            tool_dispatch.desktop_error = window
                .and_then(|window| launch.bind(&mut stream_output.tool_calls, window))
                .err();
        }

        Ok(Decoded {
            output: stream_output,
            reads,
            completion,
            retry_log,
            accounting,
        })
    }

    async fn interrupted(
        &self,
        session: &mut Session,
        mut failure: StreamHandlingFailure,
        interrupted: Interrupted<'a>,
    ) -> Result<Decoded<'a>, AgentError> {
        let event_tx = self.frame.event_tx;
        let cancel_token = self.frame.cancel_token;
        let session_id = self.frame.session_id;

        let Interrupted {
            accounting,
            completion,
            retry_log,
            provider_manages_retry_budget,
            update,
            launched,
            replies,
            input_tokens,
        } = interrupted;
        let Accounting {
            guard: mut usage_guard,
            observation,
            ..
        } = accounting;
        let http_retry_observer = &retry_log.observer;
        let visible = replies.visible;
        let resuming = self.resume.is_some();
        let disconnect = self.policy.disconnect;
        // The gateway can reject an otherwise successful HTTP request
        // in the opening SSE event. Retain the same typed, matched receipt
        // used by the bootstrap path if that shared budget is exhausted.
        if let AgentError::LLM(message) = &failure.error {
            if let Some(diagnostic) = http_retry_observer
                .terminal_diagnostic()
                .filter(|d| d.matches_error_message(message))
            {
                session.record_llm_request_diagnostic(diagnostic);
            }
        }
        // A user can cancel a Messages response after it reports counters but
        // before the stream delivers a terminal usage chunk to the consumer.
        let usage = failure
            .partial_output
            .provider_usage
            .or_else(|| match &failure.error {
                AgentError::Cancelled => completion.pending_messages_usage().map(Into::into),
                _ => None,
            });
        let _ = usage_guard
            .finish(usage_status(&failure.error), usage, &completion)
            .await?;
        if let Some(reported) = reported_token_usage(usage) {
            observation.model_usage(&reported);
        }
        if update.as_ref().is_some_and(StreamInterruption::committed) {
            observation.finish(crate::runtime::runner::telemetry_error_outcome(
                &failure.error,
            ));
            if let Some(identity) = failure.partial_output.visible_message.filter(|_| visible) {
                let _ = event_tx
                    .send(AgentEvent::VisibleMessageDiscard {
                        message_id: identity.message_id,
                    })
                    .await;
            }
            return Err(failure.error);
        }
        if launched {
            return Err(match failure.error {
                AgentError::Cancelled => AgentError::Cancelled,
                _ => AgentError::LLMNonRetryable(
                    "Stream interrupted after launch. Stopped before input.".into(),
                ),
            });
        }
        let interrupted = stream_recovery::InterruptedRequest {
            partial: &failure.partial_output,
            input_tokens,
            completion: &completion,
            observer: http_retry_observer,
        };
        failure.error = interrupted.classify(failure.error, provider_manages_retry_budget);
        observation.finish(crate::runtime::runner::telemetry_error_outcome(
            &failure.error,
        ));
        let retry = interrupted.prepare_retry(disconnect, resuming, cancel_token, usage);
        if let Ok((receipt, next)) = retry {
            // The provider error receipt has already committed. Keep the
            // unissued reasoning out of history and every future request.
            if receipt.set(next).is_ok() {
                return Err(failure.error);
            }
        } else if let Err(reason) = retry {
            if !matches!(
                failure.partial_output.private_stream_retry,
                Err("not_disconnect" | "interrupted")
            ) && (disconnect.is_some()
                || bamboo_tools::tools::exec_command::ExecCommandScope::current()
                    .is_some_and(|scope| scope.owns_live_root(session_id)))
            {
                let (claims, remaining) = http_retry_observer.stream_retry_budget();
                tracing::warn!(
                        "headless_stream_disconnect: denied reason={} managed_requests={} connector_remaining_ms={}",
                        reason,
                        claims,
                        remaining.unwrap_or_default().as_millis(),
                    );
            }
        }

        let appended = replies.preserve_partial
            && append_interrupted_assistant_output(
                session,
                *failure.partial_output,
                &failure.error,
            );
        if appended {
            tracing::warn!(
                "[{}] Preserved interrupted partial assistant output in the live transcript",
                session_id
            );
        }

        Err(failure.error)
    }
}
