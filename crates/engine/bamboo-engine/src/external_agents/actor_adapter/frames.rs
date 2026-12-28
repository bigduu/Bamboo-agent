//! The pump owns cancellation, deadlines and frame order. A continuation
//! refreshes the event epoch without resetting request limits or the watchdog.
use super::*;

mod events;
mod requests;
mod terminal;

struct Inputs {
    inflight: VecDeque<SessionInboxClaim>,
    pending: VecDeque<SessionInboxOwnedClaim>,
    released: Vec<(
        SessionInboxOwnedClaim,
        bamboo_subagent::proto::InitialInputRelease,
    )>,
    continuations: usize,
    limit: usize,
}

struct Approvals {
    epoch: Arc<AtomicU64>,
    cancel: CancellationToken,
    scopes: HashMap<String, (serde_json::Value, ChildApprovalScope)>,
}

struct Requests {
    budget: requests::Budget,
    committed_plan_calls: HashMap<String, serde_json::Value>,
    wait_window: ForwardedWaitWindow,
    // Once this Run registers a canonical Child wait, a fast completion may
    // clear it before the Worker sends Terminal. Keep the current Run
    // nonterminal so its already admitted outcome belongs to the successor.
    registered_wait: bool,
    question: Option<String>,
}

struct Events {
    strict: bool,
    handshake: PermissionPostureHandshake,
    next_sequence: u64,
    router: Option<ActorEventRouter>,
    observe_usage: bool,
    local_history: Option<LocalToolCollector>,
    readonly: Option<ReadOnlyActorCollector>,
    display: ActorEventDisplay,
}

impl Events {
    fn next_epoch(&mut self, expected: Option<&ExpectedPermissionPosture>) {
        self.next_sequence = 1;
        self.router = None;
        self.handshake = PermissionPostureHandshake::new(expected);
        self.display = ActorEventDisplay::default();
    }
}

/// Pump child frames -> parent events until a terminal frame (or cancellation).
/// On success, yields the actor's final result text (for session write-back).
/// `live_rx` carries in-band frames (steering messages) from the live registry.
///
/// `escalation_bridge` (#68) is the per-run escalation host bridge CAPTURED BY
/// VALUE at spawn time in `execute_external_child` (NOT read live here): when a
/// non-bypass child re-proxies an approval request, this owned bridge routes it
/// UP to the parent run. Owning it for the call's lifetime is what lets a
/// fire-and-forget grandchild that outlives its spawning run still escalate to
/// the correct (then-current) parent bridge rather than a stale/overwritten one.
pub(super) async fn drive(
    mut ctx: ActorDriveContext<'_>,
) -> crate::runtime::runner::Result<Option<String>> {
    // A projection belongs only to this Host-validated Run. A loaded Session
    // or a prior attempt may carry a stale marker; only the canonical wait
    // checks in the terminal branch below may set it again.
    ctx.logical_session
        .metadata
        .remove("runtime.actor_nested_wait_handoff");

    // First-frame watchdog: a live worker emits its first frame (run-started /
    // first token) within seconds; total silence past the deadline means the
    // worker is dead (e.g. a pooled worker that exited right after checkout), so
    // its Run sits queued forever. We trip ONLY before the first frame — once any
    // frame arrives the worker is proven live and a legitimately long run (a slow
    // tool between tokens) never trips it.
    let mut got_first_frame = false;
    let mut first_frame_watch = ctx
        .first_frame_timeout
        .map(|d| Box::pin(tokio::time::sleep(d)));

    let wait_window = ForwardedWaitWindow::begin(ctx.logical_session);
    let owned_inputs = ctx
        .plain_input
        .map(|activation| VecDeque::from(activation.initial_inputs.clone()))
        .unwrap_or_default();
    // A retry/recovery or completed initial batch consumes its cold allowance;
    // only a fresh activation can continue twice. No lease/watchdog restarts.

    let mut inputs = Inputs {
        inflight: std::mem::take(&mut ctx.initial_inflight_claims),
        limit: if owned_inputs.is_empty() { 2 } else { 1 },
        continuations: usize::from(!owned_inputs.is_empty()),
        pending: owned_inputs,
        released: Vec::new(),
    };
    let mut approvals = Approvals {
        epoch: Arc::new(AtomicU64::new(ctx.execution_epoch)),
        cancel: ctx.cancel_token.child_token(),
        scopes: HashMap::new(),
    };
    let _approval_lifetime = approvals.cancel.clone().drop_guard();
    let mut requests = Requests {
        budget: requests::Budget::default(),
        committed_plan_calls: HashMap::new(),
        wait_window,
        registered_wait: false,
        question: None,
    };
    let remote_claim_fence = ctx.actor_directory_store.zip(ctx.canonical_activation);
    let workflow_usage_requested = ctx
        .logical_session
        .metadata
        .get(bamboo_subagent::proto::WORKFLOW_USAGE_REQUESTED_KEY)
        .is_some_and(|v| v == "true");
    if workflow_usage_requested {
        ctx.logical_session
            .metadata
            .remove(bamboo_subagent::proto::WORKFLOW_USAGE_OBSERVATION_KEY);
        ctx.logical_session
            .metadata
            .remove(bamboo_subagent::proto::WORKFLOW_TERMINAL_OBSERVATION_KEY);
    }
    let mut remote_cancel_deadline: Option<tokio::time::Instant> = None;

    let mut events = Events {
        strict: ctx.expected_permission_posture.is_some(),
        handshake: PermissionPostureHandshake::new(ctx.expected_permission_posture.as_ref()),
        next_sequence: 1,
        router: None,
        observe_usage: workflow_usage_requested,
        display: ActorEventDisplay::default(),
        readonly: ctx
            .readonly_output
            .as_ref()
            .map(|_| ReadOnlyActorCollector::default()),
        local_history: ctx
            .local_history_tools
            .map(|_| LocalToolCollector::default()),
    };

    let child_session_id = ctx.child_session_id;
    loop {
        let frame = tokio::select! {
            _ = ctx.cancel_token.cancelled(), if remote_cancel_deadline.is_none() => {
                if remote_claim_fence.is_some() || workflow_usage_requested {
                    // A remote Worker may finish after its subscriber cancels.
                    // Keep the same correlated frame pump alive briefly so an
                    // exact Cancelled Outcome can terminalize the Actor fence.
                    // Without that proof the activation stays live until its
                    // lease expires and a retry must remain blocked.
                    let _ = ctx.client.send(ParentFrame::Cancel).await;
                    remote_cancel_deadline = Some(
                        tokio::time::Instant::now() + Duration::from_secs(10)
                    );
                    continue;
                }
                // Direct/local links retain their existing cancel behavior.
                break;
            }
            _ = async {
                if let Some(deadline) = remote_cancel_deadline {
                    tokio::time::sleep_until(deadline).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                return Err(AgentError::Cancelled);
            }
            _ = async {
                match first_frame_watch.as_mut() {
                    Some(s) => s.as_mut().await,
                    None => std::future::pending::<()>().await,
                }
            }, if !got_first_frame => {
                return Err(AgentError::WorkerUnresponsive(format!(
                    "child {child_session_id} produced no frame within {:?}",
                    ctx.first_frame_timeout.unwrap_or_default()
                )));
            }
            Some(_generation) = ctx.delivery_rx.recv(),
                if ctx.session_inbox_runtime.is_some() && ctx.activation_run_id.is_some() =>
            {
                if ctx.plain_input.is_some() {
                    // Keep the real Inbox pending until this Run's completed
                    // reply can be committed BEFORE its correction User.
                    continue;
                }
                forward_next_canonical_claim(
                    ctx.client,
                    ctx.session_inbox_runtime.expect("guarded"),
                    ctx.logical_session,
                    ctx.activation_run_id.expect("guarded"),
                    &mut inputs.inflight,
                    remote_claim_fence,
                )
                .await?;
                continue;
            }
            Some(frame) = ctx.live_rx.recv() => {
                if ctx.plain_actor { return Err(plain_actor_unsupported()); }
                // Forward in-band steering to the worker over the existing WS.
                if ctx.client.send(frame).await.is_err() {
                    tracing::warn!("live steering frame could not be sent; connection failing");
                }
                continue;
            }
            frame = ctx.client.next_frame() => frame,
        };
        // Any frame (event / approval / terminal / close / error) proves
        // the worker responded — disarm the first-frame watchdog.
        got_first_frame = true;
        first_frame_watch = None;
        let frame = frame
            .map_err(|e| AgentError::LLM(format!("actor transport error: {e}")))?
            .ok_or_else(|| AgentError::LLM("actor child closed before terminal".to_string()))?;
        match frame {
            ChildFrame::Event { event } => ctx.event(&mut events, &mut inputs, event).await?,
            ChildFrame::EventBatch { batch } => {
                ctx.batch(&mut events, &requests.committed_plan_calls, batch)
                    .await?
            }
            ChildFrame::OwnedTreeRequest { id, cursor } => {
                ctx.owned_tree(&mut requests, id, cursor).await?
            }
            ChildFrame::PeerTargetsRequest { id } => {
                ctx.peer_targets(&mut requests, &events.handshake, id)
                    .await?
            }
            ChildFrame::PeerMessageRequest { id, request } => {
                ctx.peer_message(&mut requests, &events.handshake, id, request)
                    .await?
            }
            ChildFrame::SubAgentRequest {
                id,
                tool_call_id,
                args,
                assistant_message_id,
            } => {
                ctx.subagent(
                    &mut requests,
                    &mut events,
                    id,
                    tool_call_id,
                    args,
                    assistant_message_id,
                )
                .await?
            }
            ChildFrame::ApprovalRequest { id, body } => {
                ctx.approval(&mut approvals, &events.handshake, id, body)
                    .await?
            }
            ChildFrame::SessionMessageAdmitted { confirmation } => {
                ctx.admitted(&mut inputs, confirmation).await?
            }
            ChildFrame::Terminal {
                status,
                result,
                error,
                final_event_watermark,
                ..
            } => {
                let terminal = terminal::Outcome {
                    status,
                    result,
                    error,
                    final_event_watermark,
                };
                match ctx
                    .terminal(
                        terminal,
                        &mut events,
                        &mut inputs,
                        &requests,
                        &approvals,
                        remote_cancel_deadline.is_some(),
                    )
                    .await?
                {
                    terminal::Action::Continue => continue,
                    terminal::Action::Finish(result) => return Ok(result),
                }
            }
        }
    }

    // Only reached on cancellation: ask the child to stop (best-effort), then report cancelled.
    let _ = ctx.client.send(ParentFrame::Cancel).await;
    Err(AgentError::Cancelled)
}
