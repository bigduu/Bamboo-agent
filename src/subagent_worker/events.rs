//! The forwarder drains ordinary events before the terminal outcome. A
//! direct-parent question belongs to the Host's durable projection.
use super::*;

pub(super) fn permission_posture(session: &Session) -> Option<AgentEvent> {
    let audit = bamboo_domain::PermissionAuditSnapshot::from_metadata(&session.metadata)?;
    Some(AgentEvent::PermissionPostureActivated {
        session_id: session.id.clone(),
        policy_revision: audit.policy_revision,
        requested_mode: audit.resolution.requested.as_str().to_string(),
        effective_mode: audit.resolution.effective.as_str().to_string(),
        executor_mapping: audit.executor_mapping,
    })
}

struct QuestionBridge {
    host: HostBridge,
    agent: Arc<bamboo_engine::Agent>,
    session_id: String,
    prefix: Vec<Message>,
}
impl QuestionBridge {
    async fn checkpoint(&self, ev: &AgentEvent) -> Result<(), String> {
        let durable = self
            .agent
            .storage()
            .load_session(&self.session_id)
            .await
            .map_err(|_| "persisted Child question cannot be loaded".to_string())?
            .ok_or("persisted Child question disappeared".to_string())?;
        let payload = persisted_parent_question_checkpoint(&durable, &self.prefix, ev)?;
        let tool_call_id = payload.tool_call_id.clone();
        let receipt = self
            .host
            .subagent_call(
                serde_json::json!({(PARENT_QUESTION_CHECKPOINT_ACTION): payload}),
                &tool_call_id,
            )
            .await?;
        let request_id = receipt
            .get("request_id")
            .and_then(serde_json::Value::as_str)
            .ok_or("Host question checkpoint omitted its receipt")?;
        bamboo_domain::SessionMessageId::parse(request_id.to_owned())
            .map_err(|_| "Host question checkpoint receipt is invalid".to_string())?;

        Ok(())
    }
}

type Checkpoint = Arc<std::sync::Mutex<Option<Result<(), String>>>>;

// Cloning the whole conversation is necessary only for a Host that can
// actually checkpoint a persisted direct-parent question.
pub(super) fn forward(
    agent: &Arc<bamboo_engine::Agent>,
    session: &Session,
    host: Option<HostBridge>,
    events: EventSink,
    mut event_rx: mpsc::Receiver<AgentEvent>,
    checkpoint: Checkpoint,
) -> tokio_util::task::AbortOnDropHandle<()> {
    let bridge = host.map(|host| QuestionBridge {
        host,
        agent: agent.clone(),
        session_id: session.id.clone(),
        prefix: session.messages.clone(),
    });
    tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        while let Some(ev) = event_rx.recv().await {
            if let (AgentEvent::NeedClarification { .. }, Some(bridge)) = (&ev, &bridge) {
                let result = bridge.checkpoint(&ev).await;
                if let Ok(mut state) = checkpoint.lock() {
                    *state = Some(result);
                }
                // The parent may already have answered before a replayed ACK.
                // Never present a stale UI question after a lost receipt.
                continue;
            }
            if let Ok(value) = serde_json::to_value(&ev) {
                events.emit(value).await;
            }
        }
    }))
}

pub(super) async fn emit_workflow_usage(run: &RunSpec, session: &Session, tail_events: &EventSink) {
    let workflow_usage_requested = run.messages.iter().any(|message| {
        message["role"] == "system"
            && message["metadata"][bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY] == true
    });
    if workflow_usage_requested {
        if let (Some(activation), Some(runtime)) = (
            run.activation_run_id.as_ref(),
            session.agent_runtime_state.as_ref(),
        ) {
            let usage = bamboo_subagent::proto::WorkflowAgentUsage {
                kind: bamboo_subagent::proto::WorkflowAgentUsage::TYPE.into(),
                activation_run_id: activation.clone(),
                child_session_id: session.id.clone(),
                child_created_at: session.created_at,
                prompt_tokens: runtime.round.total_prompt_tokens,
                completion_tokens: runtime.round.total_completion_tokens,
            };
            tail_events
                .emit(serde_json::to_value(usage).expect("non-content Workflow usage"))
                .await;
        }
    }
}

impl BambooRuntimeExecutor {
    pub(super) async fn finish_activation(
        &self,
        session: &Session,
        tail_prefix_len: usize,
        tail_events: &EventSink,
        question_checkpoint: &Checkpoint,
        result: Result<(), AgentError>,
    ) -> ChildOutcome {
        let readonly_tail = self.required_child_context
            && self.read_only_child
            && self
                .native_tool_ceiling
                .as_ref()
                .is_some_and(|ceiling| ceiling.tools == ["Glob"]);
        if let Some(checkpoint) = question_checkpoint
            .lock()
            .ok()
            .and_then(|state| state.clone())
        {
            match checkpoint {
                Ok(_) if result.is_ok() => return ChildOutcome::suspended(Vec::new()),
                Ok(_) => {}
                Err(error) => {
                    return ChildOutcome::error(format!(
                        "direct-parent question checkpoint blocked: {error}"
                    ))
                }
            }
        }

        match result {
            Ok(()) => {
                if self.local_tool_history {
                    let observation = match local_tool_completion(session, tail_prefix_len) {
                        Ok(observation) => observation,
                        Err(error) => return ChildOutcome::error(error),
                    };
                    tail_events
                        .emit(
                            serde_json::to_value(observation)
                                .expect("validated local completion DATA"),
                        )
                        .await;
                }
                if readonly_tail {
                    // The Host alone selects the owned route. An ordinary
                    // strict Glob worker retains its original completion if
                    // this optional cache observation cannot be represented;
                    // an owned Host requires it and fails closed when absent.
                    if let Ok(messages) = actor_execution_messages(
                        session.messages.get(tail_prefix_len..).unwrap_or_default(),
                    )
                    .map(serde_json::to_value)
                    .collect::<Result<Vec<_>, _>>()
                    {
                        let tail =
                            bamboo_subagent::proto::ReadOnlyActorTranscript::Complete { messages };
                        if tail.validate().is_ok() {
                            tail_events
                                .emit(serde_json::to_value(tail).expect("validated typed tail"))
                                .await;
                        }
                    }
                }
                // The result text = the session's final assistant message.
                let text = session
                    .messages
                    .iter()
                    .rev()
                    .find(|m| matches!(m.role, Role::Assistant))
                    .map(|m| m.content.clone())
                    .unwrap_or_default();
                ChildOutcome::completed(text)
            }
            Err(AgentError::Cancelled) => {
                // Execution has stopped. Supply the existing bounded DATA only
                // on a selected strict Read/Glob route; the Host independently
                // validates and checkpoints it before proving this cancellation.
                if self.local_tool_history
                    && self.read_only_child
                    && self.native_tool_ceiling.as_ref().is_some_and(|ceiling| {
                        !ceiling.tools.is_empty()
                            && ceiling
                                .tools
                                .iter()
                                .all(|name| matches!(name.as_str(), "Read" | "Glob"))
                    })
                {
                    if let Ok(observation) = local_tool_completion(session, tail_prefix_len) {
                        tail_events
                            .emit(
                                serde_json::to_value(observation)
                                    .expect("validated local cancellation DATA"),
                            )
                            .await;
                    }
                }
                ChildOutcome::cancelled()
            }
            Err(e) => ChildOutcome::error(e.to_string()),
        }
    }
}
