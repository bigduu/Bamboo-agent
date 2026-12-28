//! A transport terminal may be accepted only after the corresponding Host
//! checks. A correction starts a new epoch on the same connection.
use super::*;
use bamboo_subagent::proto::ActorEventWatermark;

pub(super) struct Outcome {
    pub(super) status: TerminalStatus,
    pub(super) result: Option<String>,
    pub(super) error: Option<String>,
    pub(super) final_event_watermark: Option<ActorEventWatermark>,
}

pub(super) enum Action {
    Continue,
    Finish(Option<String>),
}

impl ActorDriveContext<'_> {
    fn verified_history(
        &self,
        events: &Events,
        final_event_watermark: Option<ActorEventWatermark>,
    ) -> Result<StrictTerminalHistory, AgentError> {
        let proof = bamboo_storage::v2::HostTerminalCompleteness::from_verified_host(
            self.logical_session,
            self.activation_run_id
                .ok_or_else(local_tool_history_unsupported)?,
            self.execution_epoch,
            events.next_sequence - 1,
        )
        .map_err(|_| local_tool_history_unsupported())?;
        let history = StrictTerminalHistory {
            proof,
            watermark: final_event_watermark.ok_or_else(local_tool_history_unsupported)?,
        };

        Ok(history)
    }

    fn accept_terminal(
        &mut self,
        status: TerminalStatus,
        events: &Events,
    ) -> Result<(), AgentError> {
        self.client.accept_durable_terminal(status);
        if events.observe_usage {
            self.logical_session.metadata.insert(
                bamboo_subagent::proto::WORKFLOW_TERMINAL_OBSERVATION_KEY.into(),
                self.activation_run_id
                    .ok_or_else(plain_actor_unsupported)?
                    .into(),
            );
        }

        Ok(())
    }

    pub(super) async fn terminal(
        &mut self,
        outcome: Outcome,
        events: &mut Events,
        inputs: &mut Inputs,
        requests: &Requests,
        approvals: &Approvals,
        cancelling: bool,
    ) -> Result<Action, AgentError> {
        let Outcome {
            status,
            result,
            error,
            final_event_watermark,
        } = outcome;
        if self.local_history_tools.is_some() {
            // Check before history commit or terminal receipt acceptance.
            // Normal lossy observations do not promise a complete trace.
            validate_strict_history_terminal(
                final_event_watermark.as_ref(),
                self.logical_session,
                self.parent_session_id,
                self.activation_run_id,
                self.execution_epoch,
                self.expected_creation,
                events.next_sequence - 1,
            )?;
        }
        if cancelling && status == TerminalStatus::Cancelled {
            if let Some(tools) = self.local_history_tools {
                // The watermark proves transport completeness, not
                // persistence. Certify only an entirely validated
                // local Read/Glob prefix with no pending handoff.
                if events.handshake.is_awaiting()
                    || !inputs.pending.is_empty()
                    || !inputs.inflight.is_empty()
                    || requests.question.is_some()
                    || requests.registered_wait
                    || self.strict_history_output.is_none()
                {
                    return Err(local_tool_history_unsupported());
                }
                commit_local_tool_history(
                    events
                        .local_history
                        .take()
                        .ok_or_else(local_tool_history_unsupported)?,
                    self.logical_session,
                    self.session_inbox_runtime
                        .ok_or_else(local_tool_history_unsupported)?,
                    self.activation_run_id
                        .ok_or_else(local_tool_history_unsupported)?,
                    (tools, self.local_history_read_only),
                    LocalToolTerminal::Cancelled,
                    self.cancel_token,
                )
                .await?;

                let history = self.verified_history(events, final_event_watermark)?;
                *self
                    .strict_history_output
                    .as_deref_mut()
                    .ok_or_else(local_tool_history_unsupported)? = Some(history);
            }
            // A selected Worker terminal proves that its Run
            // ended even if permission posture or an Inbox
            // correction was still pending. Claims remain
            // unacked for retry; only the placement fence can
            // now be released after SDK saves Cancelled.

            self.accept_terminal(status, events)?;
            return Err(AgentError::Cancelled);
        }
        if requests.question.is_some() && status != TerminalStatus::Suspended {
            return Err(AgentError::LLM(
                "Child question checkpoint must end in a suspended Run".into(),
            ));
        }
        if events.handshake.is_awaiting() {
            if self.remote_environment_lease && status == TerminalStatus::Error {
                if let Some(code) = error.as_deref().and_then(remote_environment_error_code) {
                    // The Worker rejected the EnvironmentLease before it
                    // could confirm its permission posture. This exact
                    // correlated Outcome still proves the Run ended, so
                    // retain its durable receipt and release the slot after
                    // the Host records the failure. Other early terminals
                    // remain unproven and keep their placement fence.

                    self.accept_terminal(status, events)?;
                    return Err(AgentError::LLM(code.to_owned()));
                }
            }
            return Err(AgentError::LLM(
                "actor terminated before permission posture confirmation".to_string(),
            ));
        }
        if !inputs.pending.is_empty() {
            return Err(AgentError::LLM("Actor terminated before confirming its durable correction; Inbox claim is retained".into()));
        }
        if let Some(claim) = inputs.inflight.front() {
            return Err(AgentError::LLM(format!(
        "actor terminated before durably admitting SessionInbox message {}; canonical claim remains recoverable",
        claim.envelope.id
    )));
        }
        if status == TerminalStatus::Completed {
            if let Some(collector) = events.local_history.take() {
                commit_local_tool_history(
                    collector,
                    self.logical_session,
                    self.session_inbox_runtime
                        .ok_or_else(local_tool_history_unsupported)?,
                    self.activation_run_id
                        .ok_or_else(local_tool_history_unsupported)?,
                    (
                        self.local_history_tools
                            .ok_or_else(local_tool_history_unsupported)?,
                        self.local_history_read_only,
                    ),
                    LocalToolTerminal::Completed(result.as_deref()),
                    self.cancel_token,
                )
                .await?;
            }
        }
        if let Some(collector) = events.readonly.take() {
            if status == TerminalStatus::Completed {
                let activation = self.plain_input.ok_or_else(|| plain_actor_unsupported())?;
                let backlog = activation
                    .input_inbox
                    .inspect(&self.logical_session.id)
                    .await
                    .map_err(|_| plain_actor_unsupported())?;
                if backlog.pending != 0 || backlog.claimed != 0 || backlog.activation_pending() {
                    return Err(AgentError::LLM(
                        "Glob Actor continuation is unsupported; pending Inbox input is preserved"
                            .into(),
                    ));
                }
                *self
                    .readonly_output
                    .as_deref_mut()
                    .ok_or_else(|| plain_actor_unsupported())? =
                    collector.finish(result.as_deref())?;
            }
        } else if let Some(activation) = self.plain_input {
            if status == TerminalStatus::Completed {
                let binding = self
                    .session_inbox_runtime
                    .ok_or_else(|| plain_actor_unsupported())?;
                let run_id = self
                    .activation_run_id
                    .ok_or_else(|| plain_actor_unsupported())?;
                if inputs.continuations < inputs.limit {
                    if let Some((claim, epoch)) = activation
                        .continue_input(
                            self.client,
                            binding,
                            self.logical_session,
                            run_id,
                            self.plain_run,
                            &mut self.expected_permission_posture,
                            result
                                .clone()
                                .filter(|text| !text.is_empty())
                                .ok_or_else(|| plain_actor_unsupported())?,
                            self.event_tx,
                        )
                        .await?
                    {
                        inputs.pending = VecDeque::from([claim]);
                        inputs.released.clear();
                        inputs.continuations += 1;
                        self.execution_epoch = epoch;
                        approvals.epoch.store(epoch, Ordering::Release);
                        // These are native coordinates scoped to the newly
                        // correlated epoch. Public Host feed seq is untouched.

                        events.next_epoch(self.expected_permission_posture.as_ref());
                        return Ok(Action::Continue);
                    }
                } else if activation
                    .input_inbox
                    .inspect(&self.logical_session.id)
                    .await
                    .map_err(|_| plain_actor_unsupported())?
                    .activation_pending()
                {
                    if inputs.limit == 1 {
                        return Err(AgentError::LLM("Only one Actor correction continuation is supported; remaining Inbox input is preserved".into()));
                    }
                    // The outer success path appends the last reply. An
                    // explicit cap refusal must preserve it here instead,
                    // without claiming/acking the excess input or saving
                    // through the ordinary writer on this owned Actor.
                    activation
                        .append_reply(
                            self.logical_session,
                            result
                                .clone()
                                .filter(|text| !text.is_empty())
                                .ok_or_else(|| plain_actor_unsupported())?,
                            self.event_tx,
                        )
                        .await?;
                    return Err(AgentError::LLM("Actor correction continuation limit reached; completed reply committed and remaining Inbox input preserved".into()));
                }
            }
        }
        if status == TerminalStatus::Completed {
            // Only an activation with a canonical Child creation
            // identity can invoke the Host SubAgent route. Legacy
            // Echo and other executors may share this runner's
            // installed tool but have no nested wait to fence.
            if let (Some(tool), Some(creation)) = (
                self.canonical_subagent_tool.as_deref(),
                self.expected_creation,
            ) {
                let (Some(store), Some(binding), Some(run_id)) = (
                    self.actor_directory_store,
                    self.session_inbox_runtime,
                    self.activation_run_id,
                ) else {
                    return Err(AgentError::LLM(
                        "nested SubAgent Host authority unavailable at Child terminal".into(),
                    ));
                };
                let must_suspend = ensure_active_nested_wait(
                    tool,
                    store,
                    binding,
                    run_id,
                    self.child_session_id,
                    self.parent_session_id,
                    self.logical_session,
                    creation,
                    self.plain_input,
                )
                .await?;
                if must_suspend || requests.registered_wait {
                    // This is only a current-Run handoff fence.
                    // sdk/spawn re-reads the durable Host wait;
                    // copying a stale wait into this Session
                    // would re-arm it after a fast grandchild
                    // completion, while copying no wait would
                    // erase an active registration on final save.
                    self.logical_session
                        .metadata
                        .insert("runtime.actor_nested_wait_handoff".into(), "true".into());
                }
            }
        }
        let terminal_result = match status {
            TerminalStatus::Completed => Ok(result),
            TerminalStatus::Cancelled => Err(AgentError::Cancelled),
            TerminalStatus::Error => Err(AgentError::LLM(
                error.unwrap_or_else(|| "actor child errored".to_string()),
            )),
            TerminalStatus::Suspended => {
                use bamboo_agent_core::storage::Storage;
                let (Some(request_id), Some(store), Some(binding), Some(run_id), Some(creation)) = (
                    requests.question.as_ref(),
                    self.actor_directory_store,
                    self.session_inbox_runtime,
                    self.activation_run_id,
                    self.expected_creation,
                ) else {
                    return Err(AgentError::LLM(
                        "uncheckpointed Child suspension rejected".into(),
                    ));
                };
                if load_active_subagent_caller(
                    store,
                    binding,
                    run_id,
                    self.child_session_id,
                    self.parent_session_id,
                    self.logical_session,
                    creation,
                    self.plain_input,
                )
                .await
                .is_none()
                {
                    return Err(AgentError::LLM(
                        "stale Child question suspension rejected".into(),
                    ));
                }
                let id = bamboo_domain::SessionMessageId::parse(request_id.clone())
                    .map_err(|_| AgentError::LLM("invalid Child question receipt".into()))?;
                let child = store
                    .load_session(self.child_session_id)
                    .await
                    .map_err(|_| AgentError::LLM("canonical Child question unavailable".into()))?
                    .ok_or_else(|| AgentError::LLM("canonical Child question missing".into()))?;
                let parent = store
                    .load_session(self.parent_session_id)
                    .await
                    .map_err(|_| AgentError::LLM("canonical direct parent unavailable".into()))?
                    .ok_or_else(|| AgentError::LLM("canonical direct parent missing".into()))?;
                let pending = ParentQuestion::for_pending(&parent, &child)
                    .is_some_and(|question| question.id == id);
                let answered =
                    bamboo_domain::ParentQuestionResolution::from_child(&parent, &child, &id)
                        .is_some();
                if !pending && !answered {
                    return Err(AgentError::LLM(
                        "canonical Child question proof changed".into(),
                    ));
                }
                self.logical_session.metadata.insert(
                    "runtime.actor_parent_question_handoff".into(),
                    "true".into(),
                );
                Ok(None)
            }
        };
        if self.local_history_tools.is_some() {
            // Failed strict Runs discard their collected suffix. A
            // consumed watermark cannot certify those unapplied
            // effects; retain every broker frame for recovery.
            if status != TerminalStatus::Completed {
                return terminal_result.map(Action::Finish);
            }

            let history = self.verified_history(events, final_event_watermark)?;
            if let Some(output) = self.strict_history_output.as_deref_mut() {
                *output = Some(history);
            }
        }
        // This marker is set only after every Host terminal
        // validation above succeeded. A surfaced broker Outcome
        // that failed permission, Inbox, or question checks must
        // never receive a durable ACK merely because SDK saved
        // an error status. Genuine Worker Error/Cancelled frames
        // are accepted terminals even though drive returns Err.

        self.accept_terminal(status, events)?;
        if status == TerminalStatus::Completed {
            if let Some(activation) = self.plain_input {
                // Only the final epoch reaches here: continued Runs
                // above reset their router and stay in the pump.
                *activation.completion_router.lock().recover_poison() = events.router.take();
            }
        }

        terminal_result.map(Action::Finish)
    }
}
