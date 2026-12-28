//! All request types share the live Child's identity. Tree inspection and
//! action limits belong to the whole drive, including correction epochs.
use super::*;

#[derive(Default)]
pub(super) struct Budget {
    inspections: usize,
    operations: usize,
}

enum Request {
    OwnedTree,
    PeerTargets,
    PeerSend,
    SubAgent,
}

impl Budget {
    // A rejected request still consumes the budget. Both protocols in a pair
    // share a counter, so alternating frame types cannot bypass the limit.
    fn charge(&mut self, request: Request) -> Result<(), AgentError> {
        let (counter, limit, reason) = match request {
            Request::OwnedTree => (
                &mut self.inspections,
                16,
                "owned tree request limit exceeded",
            ),
            Request::PeerTargets => (
                &mut self.inspections,
                16,
                "tree inspection request limit exceeded",
            ),
            Request::PeerSend => (
                &mut self.operations,
                64,
                "canonical Worker request limit exceeded",
            ),
            Request::SubAgent => (
                &mut self.operations,
                64,
                "canonical SubAgent request limit exceeded",
            ),
        };
        *counter += 1;
        if *counter > limit {
            return Err(AgentError::LLM(reason.into()));
        }
        Ok(())
    }
}

impl ActorDriveContext<'_> {
    pub(super) async fn owned_tree(
        &mut self,
        requests: &mut Requests,
        id: String,
        cursor: Option<String>,
    ) -> Result<(), AgentError> {
        requests.budget.charge(Request::OwnedTree)?;
        let page = if id.len() <= 128
            && !self
                .logical_session
                .metadata
                .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            && cursor
                .as_ref()
                .is_none_or(|value| !value.is_empty() && value.len() <= 128)
            && !self.cancel_token.is_cancelled()
        {
            match (
                self.actor_directory_store,
                self.session_inbox_runtime,
                self.activation_run_id,
                self.expected_creation,
            ) {
                (Some(store), Some(binding), Some(run_id), Some(creation)) => tokio::time::timeout(
                    Duration::from_secs(8),
                    inspect_active_owned_tree(
                        store,
                        binding,
                        run_id,
                        self.child_session_id,
                        self.parent_session_id,
                        self.logical_session,
                        creation,
                        self.plain_input,
                        cursor.as_deref(),
                    ),
                )
                .await
                .ok()
                .flatten(),
                _ => {
                    tracing::warn!("owned tree denied: canonical Host scope unavailable");
                    None
                }
            }
        } else {
            tracing::warn!("owned tree denied: request bounds or cancellation");
            None
        };
        if self.cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        self.client
            .send(ParentFrame::OwnedTreeReply { id, page })
            .await
            .map_err(|_| AgentError::LLM("owned tree reply transport closed".into()))?;

        Ok(())
    }
    pub(super) async fn peer_targets(
        &mut self,
        requests: &mut Requests,
        handshake: &PermissionPostureHandshake,
        id: String,
    ) -> Result<(), AgentError> {
        let remote_claim_fence = self.actor_directory_store.zip(self.canonical_activation);
        requests.budget.charge(Request::PeerTargets)?;
        let listing = if self.session_peer_discovery
            && !id.is_empty()
            && id.len() <= 128
            && !self.cancel_token.is_cancelled()
            && !handshake.is_awaiting()
        {
            match (
                remote_claim_fence,
                self.canonical_placement_ref,
                self.session_inbox_runtime,
                self.expected_creation,
            ) {
                (Some((store, fence)), Some(placement), Some(binding), Some(creation)) => {
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        inspect_active_peer_targets(
                            store,
                            binding,
                            fence,
                            placement,
                            self.logical_session,
                            creation,
                        ),
                    )
                    .await
                    .ok()
                    .flatten()
                }
                _ => None,
            }
        } else {
            None
        };
        if !self.cancel_token.is_cancelled() {
            self.client
                .send(ParentFrame::PeerTargetsReply { id, listing })
                .await
                .map_err(|_| AgentError::LLM("peer listing reply transport closed".into()))?;
        }

        Ok(())
    }
    pub(super) async fn peer_message(
        &mut self,
        requests: &mut Requests,
        handshake: &PermissionPostureHandshake,
        id: String,
        request: bamboo_subagent::proto::RemotePeerSendRequest,
    ) -> Result<(), AgentError> {
        let remote_claim_fence = self.actor_directory_store.zip(self.canonical_activation);
        requests.budget.charge(Request::PeerSend)?;
        let receipt = if handshake.posture_was_confirmed()
            && !id.is_empty()
            && id.len() <= 128
            && request.validate().is_ok()
            && !self.cancel_token.is_cancelled()
        {
            match (
                remote_claim_fence,
                self.canonical_placement_ref,
                self.session_inbox_runtime,
                self.expected_creation,
                self.peer_send_permission
                    .zip(self.expected_permission_posture.as_ref()),
            ) {
                (
                    Some((store, fence)),
                    Some(placement),
                    Some(binding),
                    Some(creation),
                    Some((permission, posture)),
                ) => tokio::time::timeout(Duration::from_secs(8), async {
                    let original =
                        bamboo_domain::SessionCallerReference::from(&*self.logical_session);
                    let caller = load_current_remote_peer_caller(
                        store,
                        binding,
                        fence,
                        placement,
                        self.logical_session,
                        creation,
                    )
                    .await?;
                    if self.cancel_token.is_cancelled()
                        || !original.matches_session(&caller)
                        || !remote_peer_send_allowed(permission, posture, &caller, &id, &request)
                    {
                        return None;
                    }
                    let messenger = crate::SessionMessenger::new(
                        binding.storage.clone(),
                        binding.inbox.clone(),
                        binding.router.clone(),
                    );
                    let receipt = messenger
                        .send_remote_peer_to_parent(
                            &original,
                            fence,
                            placement,
                            &request.target_session_id,
                            &request.operation_id,
                            &request.message,
                        )
                        .await
                        .ok()?;
                    Some(bamboo_subagent::proto::RemotePeerSendReceipt {
                        message_id: receipt.delivery.id,
                        inbox_generation: receipt.delivery.generation,
                        active_delivery_notified: receipt.active_delivery_notified,
                    })
                })
                .await
                .ok()
                .flatten(),
                _ => None,
            }
        } else {
            None
        };
        if !self.cancel_token.is_cancelled() {
            self.client
                .send(ParentFrame::PeerMessageReply { id, receipt })
                .await
                .map_err(|_| AgentError::LLM("peer send reply transport closed".into()))?;
        }

        Ok(())
    }
    pub(super) async fn subagent(
        &mut self,
        requests: &mut Requests,
        events: &mut Events,
        id: String,
        tool_call_id: String,
        args: serde_json::Value,
        assistant_message_id: Option<bamboo_domain::SessionMessageId>,
    ) -> Result<(), AgentError> {
        requests.budget.charge(Request::SubAgent)?;
        let valid_shape = !id.is_empty()
            && id.len() <= 128
            && !tool_call_id.is_empty()
            && tool_call_id.len() <= 128
            && args.is_object()
            && serde_json::to_vec(&args).is_ok_and(|bytes| bytes.len() <= 64 * 1024);
        let registers_wait = requests_nested_wait(&args);
        let checkpoint_payload = args.get(PARENT_QUESTION_CHECKPOINT_ACTION).cloned();
        let ticket_bootstrap_pending = valid_shape
            && self
                .logical_session
                .metadata
                .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
            && args
                == serde_json::json!({(crate::ticket_worker_plan::TICKET_PLAN_ACTION): {"read":true}})
            && events.handshake.is_awaiting()
            && !self.cancel_token.is_cancelled();
        let result = if ticket_bootstrap_pending {
            // A read control can overtake the queued posture
            // event on the separate lanes. Keep the handshake
            // fence; the exact bootstrap read may retry briefly.
            serde_json::json!({"error":crate::ticket_worker_plan::remote::TICKET_BOOTSTRAP_POSTURE_PENDING})
        } else if valid_shape
            && (!self
                .logical_session
                .metadata
                .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
                || args
                    .get(crate::ticket_worker_plan::TICKET_PLAN_ACTION)
                    .is_some()
                || args
                    .get(crate::ticket_worker_plan::files::TICKET_FILE_ACTION)
                    .is_some())
            && !self.cancel_token.is_cancelled()
            && !events.handshake.is_awaiting()
        {
            if args
                .get(crate::ticket_worker_plan::TICKET_PLAN_ACTION)
                .is_some()
            {
                match (
                    self.ticket_service.as_deref(),
                    self.actor_directory_store,
                    self.session_inbox_runtime,
                    self.activation_run_id,
                    self.expected_creation,
                ) {
                    (Some(service), Some(store), Some(binding), Some(run_id), Some(creation)) => {
                        if let Some(caller) = load_active_subagent_caller(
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
                        {
                            match crate::ticket_worker_plan::remote::apply_host_plan_request(
                                service,
                                &caller,
                                run_id,
                                &args,
                                &tool_call_id,
                            ) {
                                Ok(projection) => {
                                    self.logical_session.task_list = projection.task_list.clone();
                                    self.logical_session.set_task_list_version_meta(
                                        projection.plan_revision.to_string(),
                                    );
                                    if let Some(question) = &projection.question {
                                        let raw = serde_json::to_string(question)
                                            .map_err(|_| local_tool_history_unsupported())?;
                                        self.logical_session.metadata.insert(
                                            crate::ticket_worker_plan::TICKET_QUESTION_YIELD_KEY
                                                .into(),
                                            raw,
                                        );
                                        if let Some(collector) = events.local_history.as_mut() {
                                            collector.ticket_yield =
                                                Some((tool_call_id.clone(), question.clone()));
                                        }
                                    }
                                    if let Some(task) = args
                                        [crate::ticket_worker_plan::TICKET_PLAN_ACTION]
                                        .get("task")
                                    {
                                        requests
                                            .committed_plan_calls
                                            .insert(tool_call_id.clone(), task.clone());
                                        if let Some(task_list) = projection.task_list.clone() {
                                            let _ = self
                                                .event_tx
                                                .send(AgentEvent::TaskListUpdated {
                                                    task_list,
                                                    version: Some(projection.plan_revision),
                                                })
                                                .await;
                                        }
                                    }
                                    serde_json::json!({"result":projection})
                                }
                                Err(error) => serde_json::json!({"error":error.to_string()}),
                            }
                        } else {
                            serde_json::json!({"error":"LocalPlan Child Run is no longer current"})
                        }
                    }
                    _ => serde_json::json!({"error":"LocalPlan Host authority unavailable"}),
                }
            } else if args
                .get(crate::ticket_worker_plan::files::TICKET_FILE_ACTION)
                .is_some()
            {
                match (
                    self.ticket_service.as_deref(),
                    self.actor_directory_store,
                    self.session_inbox_runtime,
                    self.activation_run_id,
                    self.expected_creation,
                    self.local_history_tools,
                ) {
                    (
                        Some(service),
                        Some(store),
                        Some(binding),
                        Some(run_id),
                        Some(creation),
                        Some(ceiling),
                    ) => {
                        if let Some(caller) = load_active_subagent_caller(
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
                        {
                            match crate::ticket_worker_plan::files::apply_host_file_request(
                                service,
                                &caller,
                                run_id,
                                &args,
                                &tool_call_id,
                                ceiling,
                            ) {
                                Ok(reply) => {
                                    let body =
                                        &args[crate::ticket_worker_plan::files::TICKET_FILE_ACTION];
                                    requests.committed_plan_calls.insert(tool_call_id.clone(),serde_json::json!({"file_tool":body["tool"],"arguments":body["arguments"],"result":serde_json::to_string(&reply).map_err(|_|local_tool_history_unsupported())?}));
                                    serde_json::json!({"result":reply})
                                }
                                Err(error) => serde_json::json!({"error":error.to_string()}),
                            }
                        } else {
                            serde_json::json!({"error":"Ticket file Child Run is no longer current"})
                        }
                    }
                    _ => serde_json::json!({"error":"Ticket file Host authority unavailable"}),
                }
            } else if let Some(payload) = checkpoint_payload {
                let parsed = (args.as_object().is_some_and(|object| object.len() == 1))
                    .then(|| serde_json::from_value::<ParentQuestionCheckpointV1>(payload).ok())
                    .flatten()
                    .filter(|observation| observation.tool_call_id == tool_call_id);
                match (
                    parsed,
                    self.actor_directory_store,
                    self.session_inbox_runtime,
                    self.activation_run_id,
                    self.expected_creation,
                ) {
                    (
                        Some(observation),
                        Some(store),
                        Some(binding),
                        Some(run_id),
                        Some(creation),
                    ) => {
                        let receipt = tokio::time::timeout(
                            Duration::from_secs(25),
                            checkpoint_active_parent_question(
                                store,
                                binding,
                                run_id,
                                self.child_session_id,
                                self.parent_session_id,
                                self.logical_session,
                                creation,
                                self.plain_input,
                                observation,
                            ),
                        )
                        .await
                        .ok()
                        .flatten();
                        if let Some(request_id) = receipt {
                            requests.question = Some(request_id.clone());
                            serde_json::json!({"result":{"request_id":request_id}})
                        } else {
                            serde_json::json!({"error":"canonical Child question checkpoint rejected; persisted worker question is preserved"})
                        }
                    }
                    _ => {
                        serde_json::json!({"error":"canonical Child question checkpoint unavailable"})
                    }
                }
            } else {
                match (
                    self.canonical_subagent_tool.as_deref(),
                    self.actor_directory_store,
                    self.session_inbox_runtime,
                    self.activation_run_id,
                    self.expected_creation,
                ) {
                    (Some(tool), Some(store), Some(binding), Some(run_id), Some(creation)) => {
                        if let Some(caller) = load_active_subagent_caller(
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
                        {
                            let dispatch = tokio::time::timeout(
                                Duration::from_secs(30),
                                invoke_active_subagent(
                                    tool,
                                    &caller,
                                    args,
                                    &tool_call_id,
                                    assistant_message_id.as_ref(),
                                    &mut requests.wait_window,
                                ),
                            );
                            let result = if assistant_message_id.is_some() {
                                // Dropping this invocation cancels its pending
                                // publication gate. A committed draft still owns
                                // its independent disk readback.
                                tokio::select! {
                                    biased;
                                    _ = self.cancel_token.cancelled() => return Ok(()),
                                    result = dispatch => result,
                                }
                            } else {
                                dispatch.await
                            };
                            result.unwrap_or_else(|_| serde_json::json!({
                    "error":"canonical SubAgent operation timed out; inspect logical child state before retrying"
                }))
                        } else {
                            serde_json::json!({"error":"canonical SubAgent caller is no longer active"})
                        }
                    }
                    _ => {
                        serde_json::json!({"error":"canonical SubAgent Host authority unavailable"})
                    }
                }
            }
        } else {
            serde_json::json!({"error":"canonical SubAgent request rejected"})
        };
        requests.registered_wait |= registered_nested_wait(registers_wait, &result);
        if self.cancel_token.is_cancelled() {
            if assistant_message_id.is_some() {
                return Ok(());
            }
            return Err(AgentError::Cancelled);
        }
        self.client
            .send(ParentFrame::SubAgentReply { id, result })
            .await
            .map_err(|_| AgentError::LLM("canonical SubAgent reply transport closed".into()))?;

        Ok(())
    }
    pub(super) async fn approval(
        &mut self,
        approvals: &mut Approvals,
        handshake: &PermissionPostureHandshake,
        id: String,
        body: serde_json::Value,
    ) -> Result<(), AgentError> {
        let child_attempt = self.child_attempt;
        let parent_session_id = self.parent_session_id;
        let child_session_id = self.child_session_id;
        if self
            .logical_session
            .metadata
            .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
        {
            return Err(AgentError::LLM(
                "Ticket Task-only Worker cannot request unrelated action authority".into(),
            ));
        }
        if self.plain_actor {
            return Err(plain_actor_unsupported());
        }
        if handshake.is_awaiting() {
            return Err(AgentError::LLM(
                "actor requested approval before permission posture confirmation".to_string(),
            ));
        }
        // Phase 2: a worker proxied a gated-tool approval back to
        // the host. The WORKER side is live — its executor installs
        // a per-run task-local `ApprovalProxy` (subagent_worker.rs)
        // that calls `host.approval_call`, so this frame arrives
        // when a child hits `ConfirmationRequired`.
        if let Some(reviewer) = self
            .approval_reviewer
            .cloned()
            .or_else(child_approval_reviewer)
        {
            // Phase 6, Part B: a BYPASSED parent worker
            // model-reviews its children's forced-ask (dangerous)
            // actions. The review is an LLM call, so run it OFF
            // the frame pump in a spawned task and deliver the
            // verdict async via the live channel — the pump keeps
            // forwarding events and the agent loop never blocks. A
            // timeout denies a hung review so the child can't hang.
            let child = child_session_id.to_string();
            let parent = parent_session_id.to_string();
            let req_id = id.clone();
            let body = body.clone();
            let registry = self.approval_registry.cloned();
            let Some((binding, run)) = self.session_inbox_runtime.zip(self.activation_run_id)
            else {
                // Legacy/custom reviewers retain their original boolean seam;
                // the canonical server reviewer denies without a live scope.
                tokio::spawn(async move {
                    let approved = tokio::time::timeout(
                        CHILD_APPROVAL_TIMEOUT,
                        reviewer.review(&parent, &child, &body),
                    )
                    .await
                    .unwrap_or(false);
                    crate::external_agents::live::deliver_approval_scoped(
                        registry.as_ref(),
                        &child,
                        child_attempt,
                        &req_id,
                        approved,
                    );
                });
                return Ok(());
            };
            let generation = body
                .pointer("/permission_request/request_generation")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("")
                .to_string();
            let scope = if let Some((original, scope)) = approvals.scopes.get(&generation) {
                if original != &body || scope.stamp()["reply"] != req_id {
                    return Err(AgentError::LLM(
                        "approval generation changed in live scope".into(),
                    ));
                }
                scope.clone()
            } else {
                if approvals.scopes.len() >= 64 {
                    return Err(AgentError::LLM("approval live scope limit exceeded".into()));
                }
                let scope = ChildApprovalScope::new(
                    &parent,
                    &child,
                    (
                        child_attempt,
                        run,
                        self.execution_epoch,
                        &req_id,
                        chrono::Utc::now() + chrono::Duration::seconds(240),
                    ),
                    binding.router.clone(),
                    approvals.cancel.clone(),
                    approvals.epoch.clone(),
                );
                approvals
                    .scopes
                    .insert(generation, (body.clone(), scope.clone()));
                scope
            };
            tokio::spawn(async move {
                let result = tokio::time::timeout(
                    CHILD_APPROVAL_TIMEOUT,
                    reviewer.review_scoped(&parent, &child, &body, &scope),
                )
                .await
                .unwrap_or(ChildApprovalReview::Reply(false));
                if let ChildApprovalReview::Reply(approved) = result {
                    if scope.is_current(&parent, &child).await {
                        crate::external_agents::live::deliver_approval_scoped(
                            registry.as_ref(),
                            &child,
                            child_attempt,
                            &req_id,
                            approved && chrono::Utc::now() < scope.deadline(),
                        );
                    }
                }
            });
        } else if self.approval_decider.is_some() {
            // A decider is wired (policy / auto): decide promptly
            // and reply inline. (Must not block the pump — see the
            // `ChildApprovalDecider` doc.)
            let approved =
                decide_child_approval(self.approval_decider, child_session_id, &body).await;
            if self
                .client
                .send(ParentFrame::ApprovalReply { id, approved })
                .await
                .is_err()
            {
                tracing::warn!("failed to answer approval_request; connection failing");
            }
        } else if let Some(host) = self.escalation_bridge.clone() {
            // Non-bypass WORKER: ESCALATE up our own actor link
            // (re-proxy) so the request chains to our parent — and
            // up every level until a bypass level or the top
            // orchestrator's model reviewer decides. With no such
            // reviewer the top level fails closed. Off-loop so the
            // pump never blocks; relay the reply down to the child.
            let child = child_session_id.to_string();
            let req_id = id.clone();
            let body = body.clone();
            let registry = self.approval_registry.cloned();
            tokio::spawn(async move {
                let approved =
                    match tokio::time::timeout(CHILD_APPROVAL_TIMEOUT, host.approval_call(body))
                        .await
                    {
                        Ok(Ok(reply)) => reply
                            .get("approved")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false),
                        // Transport error or timeout ⇒ fail closed.
                        _ => false,
                    };
                crate::external_agents::live::deliver_approval_scoped(
                    registry.as_ref(),
                    &child,
                    child_attempt,
                    &req_id,
                    approved,
                );
            });
        } else {
            // There is no parent-agent reviewer or upstream actor
            // to own this decision. Never open a manual/UI approval
            // path: forced-ask is parent-reviewed or fail-closed.
            tracing::warn!(
                parent_session_id,
                child_session_id,
                request_id = %id,
                "forced-ask request has no parent-agent reviewer; denying"
            );
            if self
                .client
                .send(ParentFrame::ApprovalReply {
                    id,
                    approved: false,
                })
                .await
                .is_err()
            {
                tracing::warn!("failed to send fail-closed approval reply; connection failing");
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interleaved_calls_share_limits_but_keep_the_callers_error() {
        let mut budget = Budget::default();
        for _ in 0..8 {
            budget.charge(Request::OwnedTree).unwrap();
            budget.charge(Request::PeerTargets).unwrap();
        }
        for _ in 0..32 {
            budget.charge(Request::PeerSend).unwrap();
            budget.charge(Request::SubAgent).unwrap();
        }
        for (kind, message) in [
            (Request::OwnedTree, "owned tree request limit exceeded"),
            (
                Request::PeerTargets,
                "tree inspection request limit exceeded",
            ),
            (
                Request::SubAgent,
                "canonical SubAgent request limit exceeded",
            ),
            (Request::PeerSend, "canonical Worker request limit exceeded"),
        ] {
            assert!(matches!(budget.charge(kind), Err(AgentError::LLM(reason)) if reason==message));
        }
    }
}
