//! The `ChildExecutor` seam: how an actor actually runs a task.
//!
//! This crate never depends on the agent runtime. The worker process implements
//! [`ChildExecutor`] backed by the real `agent.execute()`; the transport layer drives it.
//! [`EchoExecutor`] is a dependency-free stand-in used by the demo worker and tests.

use async_trait::async_trait;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_util::sync::CancellationToken;

use crate::proto::{
    RemotePeerSendReceipt, RemotePeerSendRequest, RunSpec, SessionMessageAdmissionConfirmation,
    SessionMessageDelivery, TerminalStatus,
};

/// Non-AgentEvent signals an executor sends to its transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutorControl {
    SessionMessageAdmitted(SessionMessageAdmissionConfirmation),
    InitialInputReleaseRequest(crate::proto::InitialInputReleaseRequest),
}

/// Which kind of host callback a [`HostRequest`] is — selects the wire frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostRequestKind {
    /// Proxy a gated-tool approval to the host (→ `ChildFrame::ApprovalRequest`).
    Approval,
    /// Read the active logical Child's owned tree from its canonical Host.
    OwnedTree,
    /// Read the active remote Child's same-tree peers from its canonical Host.
    PeerTargets,
    /// Queue bounded peer text to the canonical parent of the active remote Child.
    PeerSend,
    /// Invoke the canonical Host's logical SubAgent tool for this active Run.
    SubAgent,
}

/// A single host-callback request: an executor proxies a gated-tool approval
/// back to the host over the run's WS and awaits the reply.
pub struct HostRequest {
    pub kind: HostRequestKind,
    pub body: serde_json::Value,
    pub reply: oneshot::Sender<serde_json::Value>,
}

/// Only a cursor-based recovery read may carry a large, complete text reply.
/// This selects a transport budget. The Host tool still validates the cursor,
/// child identity and caller's output-token allowance on every read.
#[derive(Default)]
pub struct SubAgentReplyBudget {
    recovery: bool,
}

impl SubAgentReplyBudget {
    const ORDINARY: usize = 16 * 1024;

    pub fn for_request(args: &serde_json::Value) -> Self {
        let recovery = args["intent"] == "inspect"
            && args["target"]
                .as_str()
                .is_some_and(|id| !id.trim().is_empty())
            && args["message"]
                .as_str()
                .map(str::trim)
                .filter(|message| message.len() <= 4096)
                .and_then(|message| serde_json::from_str::<serde_json::Value>(message).ok())
                .is_some_and(|query| {
                    query["view"] == "full_result"
                        && query["message_id"].is_null()
                        && query["cursor"].as_str().is_some_and(|cursor| {
                            cursor.len() == 64
                                && cursor
                                    .bytes()
                                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                        })
                });
        Self { recovery }
    }

    fn is_complete_text(&self, content: &str) -> bool {
        self.recovery
            && serde_json::from_str::<serde_json::Value>(content).is_ok_and(|view| {
                view["view"] == "full_result"
                    && view["available"] == true
                    && view["truncated"] == false
                    && view["text"].as_str().is_some_and(|text| {
                        text.len() <= bamboo_domain::MAX_RECOVERABLE_RESULT_BYTES
                            && view["content_utf8_bytes"] == text.len()
                    })
            })
    }

    pub fn allows_result(&self, result: &bamboo_domain::ToolResult) -> bool {
        result.images.is_empty()
            && serde_json::to_vec(result).is_ok_and(|bytes| {
                bytes.len() <= Self::ORDINARY
                    || (bytes.len() <= bamboo_domain::FULL_RESULT_WIRE_BYTES
                        && result.success
                        && self.is_complete_text(&result.result))
            })
    }

    pub fn allows_reply(&self, reply: &serde_json::Value) -> bool {
        // The recovery allowance includes exactly the {"result":...} wrapper.
        // Errors and other operations keep the original total envelope limit.
        const WRAPPER: usize = r#"{"result":}"#.len();
        serde_json::to_vec(reply).is_ok_and(|bytes| {
            bytes.len() <= Self::ORDINARY
                || (bytes.len() <= bamboo_domain::FULL_RESULT_WIRE_BYTES + WRAPPER
                    && reply.as_object().is_some_and(|fields| fields.len() == 1)
                    && reply["result"]["success"] == true
                    && reply["result"].get("images").is_none()
                    && reply["result"]["result"]
                        .as_str()
                        .is_some_and(|content| self.is_complete_text(content)))
        })
    }
}

/// Host-callback bridge handed to an executor (via [`EventSink`]) so a nested
/// sub-agent can proxy a gated-tool approval to the host — over the same
/// per-child WebSocket, no broker needed. Absent for tests/[`EchoExecutor`].
#[derive(Clone)]
pub struct HostBridge {
    req_tx: mpsc::UnboundedSender<HostRequest>,
    tree_permits: Arc<Semaphore>,
    tree_calls: Arc<AtomicUsize>,
    subagent_permits: Arc<Semaphore>,
    subagent_calls: Arc<AtomicUsize>,
}

impl HostBridge {
    /// Create a bridge + the receiver the transport pumps to the wire.
    pub fn channel() -> (Self, mpsc::UnboundedReceiver<HostRequest>) {
        let (req_tx, req_rx) = mpsc::unbounded_channel();
        (
            HostBridge {
                req_tx,
                tree_permits: Arc::new(Semaphore::new(1)),
                tree_calls: Arc::new(AtomicUsize::new(0)),
                subagent_permits: Arc::new(Semaphore::new(1)),
                subagent_calls: Arc::new(AtomicUsize::new(0)),
            },
            req_rx,
        )
    }

    /// Proxy one gated-tool approval to the host and await the decision JSON
    /// (`{"approved": bool}`). The worker's permission flow blocks on this so the
    /// human decides on the parent (Phase 2).
    pub async fn approval_call(
        &self,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.call(HostRequestKind::Approval, body).await
    }

    /// Request one bounded read from the canonical Host for the active logical
    /// Child. Caller identity is never accepted from the Worker payload.
    pub async fn owned_tree_call(&self, cursor: Option<&str>) -> Result<serde_json::Value, String> {
        const MAX_CURSOR_BYTES: usize = 128;
        const MAX_RESULT_BYTES: usize = 8192;
        const MAX_CALLS_PER_RUN: usize = 16;
        const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
        if cursor.is_some_and(|cursor| cursor.is_empty() || cursor.len() > MAX_CURSOR_BYTES) {
            return Err("invalid owned tree cursor".into());
        }
        let _permit = tokio::time::timeout(TIMEOUT, self.tree_permits.acquire())
            .await
            .map_err(|_| "owned tree request timed out")?
            .map_err(|_| "owned tree inspection unavailable")?;
        if self.tree_calls.fetch_add(1, Ordering::AcqRel) >= MAX_CALLS_PER_RUN {
            return Err("owned tree request limit reached".into());
        }
        let reply = tokio::time::timeout(
            TIMEOUT,
            self.call(
                HostRequestKind::OwnedTree,
                serde_json::json!({"cursor":cursor}),
            ),
        )
        .await
        .map_err(|_| "owned tree request timed out")??;
        let page = reply
            .get("page")
            .filter(|page| !page.is_null())
            .ok_or_else(|| "owned tree inspection rejected".to_string())?;
        if serde_json::to_vec(page).map_or(true, |bytes| bytes.len() > MAX_RESULT_BYTES) {
            return Err("owned tree observation exceeds its limit".into());
        }
        Ok(page.clone())
    }

    /// Request a bounded canonical listing using only the current Run's identity.
    pub async fn list_peer_targets(&self) -> Result<serde_json::Value, String> {
        const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(12);
        let _permit = tokio::time::timeout(TIMEOUT, self.tree_permits.acquire())
            .await
            .map_err(|_| "peer listing timed out")?
            .map_err(|_| "peer listing unavailable")?;
        if self.tree_calls.fetch_add(1, Ordering::AcqRel) >= 16 {
            return Err("tree inspection request limit reached".into());
        }
        let reply = tokio::time::timeout(
            TIMEOUT,
            self.call(HostRequestKind::PeerTargets, serde_json::Value::Null),
        )
        .await
        .map_err(|_| "peer listing timed out")??;
        let listing = reply
            .get("listing")
            .filter(|listing| !listing.is_null())
            .ok_or_else(|| "canonical peer listing unavailable".to_owned())?;
        if serde_json::to_vec(listing).map_or(true, |bytes| {
            bytes.len() > bamboo_domain::MAX_SESSION_PEER_TARGET_RESULT_BYTES
        }) {
            return Err("peer listing exceeds its limit".into());
        }
        Ok(listing.clone())
    }

    pub async fn queue_peer_message(
        &self,
        request: RemotePeerSendRequest,
    ) -> Result<RemotePeerSendReceipt, String> {
        const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
        request.validate()?;
        let _permit = tokio::time::timeout(TIMEOUT, self.subagent_permits.acquire())
            .await
            .map_err(|_| "peer send timed out")?
            .map_err(|_| "peer send unavailable")?;
        if self.subagent_calls.fetch_add(1, Ordering::AcqRel) >= 64 {
            return Err("canonical Worker request limit reached".into());
        }
        let body = serde_json::to_value(request).map_err(|_| "invalid remote peer message")?;
        let reply = tokio::time::timeout(TIMEOUT, self.call(HostRequestKind::PeerSend, body))
            .await
            .map_err(|_| "peer send timed out")??;
        let receipt = reply
            .get("receipt")
            .cloned()
            .ok_or("canonical peer send rejected")?;
        serde_json::from_value(receipt).map_err(|_| "canonical peer send rejected".into())
    }

    /// Route a nested Child's logical operation to its canonical Host. The
    /// Worker sends arguments and a transcript call id, never caller authority.
    pub async fn subagent_call(
        &self,
        args: serde_json::Value,
        tool_call_id: &str,
    ) -> Result<serde_json::Value, String> {
        self.subagent_call_with_assistant(args, tool_call_id, None)
            .await
    }

    pub async fn subagent_call_with_assistant(
        &self,
        args: serde_json::Value,
        tool_call_id: &str,
        assistant_message_id: Option<&bamboo_domain::SessionMessageId>,
    ) -> Result<serde_json::Value, String> {
        const MAX_ARGS_BYTES: usize = 64 * 1024;
        const MAX_CALLS_PER_RUN: usize = 64;
        const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
        if tool_call_id.is_empty()
            || tool_call_id.len() > 128
            || serde_json::to_vec(&args).map_or(true, |bytes| bytes.len() > MAX_ARGS_BYTES)
        {
            return Err("invalid canonical SubAgent request".into());
        }
        let _permit = tokio::time::timeout(TIMEOUT, self.subagent_permits.acquire())
            .await
            .map_err(|_| "canonical SubAgent request timed out")?
            .map_err(|_| "canonical SubAgent unavailable")?;
        if self.subagent_calls.fetch_add(1, Ordering::AcqRel) >= MAX_CALLS_PER_RUN {
            return Err("canonical SubAgent request limit reached".into());
        }
        let budget = SubAgentReplyBudget::for_request(&args);
        let mut body = serde_json::json!({"args":args,"tool_call_id":tool_call_id});
        if let Some(message_id) = assistant_message_id {
            body["assistant_message_id"] = serde_json::json!(message_id);
        }
        let reply = tokio::time::timeout(TIMEOUT, self.call(HostRequestKind::SubAgent, body))
            .await
            .map_err(|_| "canonical SubAgent request timed out")??;
        if !budget.allows_reply(&reply) {
            return Err("canonical SubAgent result exceeds its limit".into());
        }
        if let Some(error) = reply.get("error").and_then(serde_json::Value::as_str) {
            return Err(error.to_owned());
        }
        reply
            .get("result")
            .cloned()
            .ok_or_else(|| "canonical SubAgent operation rejected".into())
    }

    async fn call(
        &self,
        kind: HostRequestKind,
        body: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let (reply, rx) = oneshot::channel();
        self.req_tx
            .send(HostRequest { kind, body, reply })
            .map_err(|_| "host bridge closed".to_string())?;
        rx.await
            .map_err(|_| "host bridge dropped reply".to_string())
    }
}

/// Sink an executor emits events into; the transport forwards each as a `ChildFrame::Event`.
#[derive(Clone)]
pub struct EventSink {
    tx: mpsc::Sender<serde_json::Value>,
    control_tx: Option<mpsc::Sender<ExecutorControl>>,
    host: Option<HostBridge>,
}

impl EventSink {
    pub const EVENT_CAPACITY: usize = 256;
    pub const CONTROL_CAPACITY: usize = 32;

    /// Create a sink + the receiver the transport pumps to the wire.
    pub fn channel() -> (Self, mpsc::Receiver<serde_json::Value>) {
        let (tx, rx) = mpsc::channel(Self::EVENT_CAPACITY);
        (
            EventSink {
                tx,
                control_tx: None,
                host: None,
            },
            rx,
        )
    }
    /// Create a sink with a control channel for protocol-level confirmations.
    pub fn channel_with_control() -> (
        Self,
        mpsc::Receiver<serde_json::Value>,
        mpsc::Receiver<ExecutorControl>,
    ) {
        let (tx, rx) = mpsc::channel(Self::EVENT_CAPACITY);
        let (control_tx, control_rx) = mpsc::channel(Self::CONTROL_CAPACITY);
        (
            EventSink {
                tx,
                control_tx: Some(control_tx),
                host: None,
            },
            rx,
            control_rx,
        )
    }
    /// Attach a host-callback bridge (the transport wires this for real runs).
    pub fn with_host_bridge(mut self, bridge: HostBridge) -> Self {
        self.host = Some(bridge);
        self
    }
    /// The host-callback bridge, if this run was wired with one.
    pub fn host(&self) -> Option<&HostBridge> {
        self.host.as_ref()
    }
    /// Emit one event with bounded producer backpressure. Transport QoS still
    /// decides whether a sequenced live batch can be dropped; durable events
    /// cannot accumulate without bound ahead of that transport or be lost here.
    pub async fn emit(&self, event: serde_json::Value) {
        let _ = self.tx.send(event).await;
    }
    pub async fn request_initial_release(
        &self,
        request: crate::proto::InitialInputReleaseRequest,
    ) -> Result<(), String> {
        self.control_tx
            .as_ref()
            .ok_or("initial release channel missing")?
            .send(ExecutorControl::InitialInputReleaseRequest(request))
            .await
            .map_err(|_| "initial release channel closed".into())
    }
    /// Confirm a forwarded SessionInbox message only after the executor has
    /// observed its durable local admitted receipt.
    pub async fn confirm_session_message(&self, confirmation: SessionMessageAdmissionConfirmation) {
        if let Some(tx) = &self.control_tx {
            let _ = tx
                .send(ExecutorControl::SessionMessageAdmitted(confirmation))
                .await;
        }
    }
}

/// Result of running a task to completion (or suspension).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ChildOutcome {
    pub status: TerminalStatus,
    /// Set by the transport only after successful event drain and final flush.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub final_event_watermark: Option<crate::proto::ActorEventWatermark>,
    pub result: Option<String>,
    pub error: Option<String>,
    /// Rolling-wire compatibility field. The current actor host never consumes
    /// it: canonical session checkpoints are the transcript authority and
    /// suspend/resume dispatch is not implemented. Keep serializing the empty
    /// field until the protocol is versioned; do not build new state transfer on
    /// this payload.
    #[serde(default)]
    pub transcript: Vec<serde_json::Value>,
}

impl ChildOutcome {
    pub fn completed(result: impl Into<String>) -> Self {
        Self {
            status: TerminalStatus::Completed,
            final_event_watermark: None,
            result: Some(result.into()),
            error: None,
            transcript: Vec::new(),
        }
    }
    pub fn error(msg: impl Into<String>) -> Self {
        Self {
            status: TerminalStatus::Error,
            final_event_watermark: None,
            result: None,
            error: Some(msg.into()),
            transcript: Vec::new(),
        }
    }
    pub fn cancelled() -> Self {
        Self {
            status: TerminalStatus::Cancelled,
            final_event_watermark: None,
            result: None,
            error: None,
            transcript: Vec::new(),
        }
    }
    /// Compatibility constructor for the unimplemented suspend wire path.
    /// Current hosts reject `Suspended` and do not persist this transcript.
    pub fn suspended(transcript: Vec<serde_json::Value>) -> Self {
        Self {
            status: TerminalStatus::Suspended,
            final_event_watermark: None,
            result: None,
            error: None,
            transcript,
        }
    }
}

/// Mid-run steering inbox: `ParentFrame::Message` texts arriving while a run is
/// active. Executors that support in-band steering admit them at a safe point
/// (the engine's round boundary); others may simply ignore the inbox.
pub struct SteerInbox {
    rx: mpsc::UnboundedReceiver<SteerMessage>,
    // One physical Run owns this inbox. Retain only replies actually accepted
    // by its initial-input barriers; public input or a new request is no proof.
    accepted_initial_releases: Vec<crate::proto::InitialInputRelease>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SteerMessage {
    /// Direct legacy WS text has no durable ingress identity and remains
    /// explicitly best-effort.
    Text(String),
    /// Broker Maildir ingress retains its durable message id so at-least-once
    /// replay converges on one typed SessionInbox envelope.
    DurableText {
        message_id: String,
        text: String,
    },
    SessionMessage(Box<SessionMessageDelivery>),
    InitialInputRelease(crate::proto::InitialInputRelease),
}

impl From<String> for SteerMessage {
    fn from(value: String) -> Self {
        Self::Text(value)
    }
}

impl From<&str> for SteerMessage {
    fn from(value: &str) -> Self {
        Self::Text(value.to_string())
    }
}

impl SteerInbox {
    /// Create a sender + inbox pair (the transport holds the sender).
    pub fn channel() -> (mpsc::UnboundedSender<SteerMessage>, Self) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            tx,
            SteerInbox {
                rx,
                accepted_initial_releases: Vec::new(),
            },
        )
    }
    /// An already-closed inbox (for tests / executors that don't steer).
    pub fn disconnected() -> Self {
        let (_tx, rx) = mpsc::unbounded_channel();
        SteerInbox {
            rx,
            accepted_initial_releases: Vec::new(),
        }
    }
    /// Next steering message, or `None` once the run's sender is gone.
    pub async fn recv(&mut self) -> Option<String> {
        match self.recv_message().await? {
            SteerMessage::Text(text) => Some(text),
            SteerMessage::DurableText { text, .. } => Some(text),
            SteerMessage::SessionMessage(delivery) => serde_json::to_string(&delivery).ok(),
            SteerMessage::InitialInputRelease(_) => None, // Never flatten authority into text.
        }
    }
    /// Wait before SDK admission. Exact unexpired replies from this inbox's
    /// completed barriers are duplicates; every other mismatched control fails.
    pub async fn wait_initial_release(
        &mut self,
        request: &crate::proto::InitialInputReleaseRequest,
        cancel: &CancellationToken,
        events: &EventSink,
    ) -> Result<chrono::DateTime<chrono::Utc>, String> {
        self.wait_initial_release_bounded(
            request,
            cancel,
            events,
            std::time::Duration::from_secs(60),
        )
        .await
    }
    async fn wait_initial_release_bounded(
        &mut self,
        request: &crate::proto::InitialInputReleaseRequest,
        cancel: &CancellationToken,
        events: &EventSink,
        wait: std::time::Duration,
    ) -> Result<chrono::DateTime<chrono::Utc>, String> {
        let timeout = tokio::time::sleep(wait);
        tokio::pin!(timeout);
        let mut retry = tokio::time::interval(std::time::Duration::from_secs(5));
        retry.tick().await;
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("initial release cancelled".into()),
                _ = &mut timeout => return Err("initial release timed out".into()),
                message = self.recv_message() => return match message {
                    Some(SteerMessage::InitialInputRelease(release)) if release.permits(request, chrono::Utc::now()) => {
                        if self.accepted_initial_releases.iter().any(|accepted| accepted.request == release.request) {
                            return Err("initial release missing, expired or mismatched".into());
                        }
                        if self.accepted_initial_releases.len() >= bamboo_domain::SessionInboxLimits::default().max_claim_batch {
                            return Err("initial release completed batch limit exceeded".into());
                        }
                        let deadline = release.expires_at;
                        self.accepted_initial_releases.push(release);
                        Ok(deadline)
                    },
                    _ => Err("initial release missing, expired or mismatched".into()),
                },
                _ = retry.tick() => events.request_initial_release(request.clone()).await?,
            }
        }
    }
    /// Receive the typed steering value. Runtime-backed workers use this path
    /// so SessionInbox envelopes never collapse into ad-hoc text.
    pub async fn recv_message(&mut self) -> Option<SteerMessage> {
        loop {
            let message = self.rx.recv().await?;
            if let SteerMessage::InitialInputRelease(release) = &message {
                // A retransmission cannot satisfy a later barrier, extend the
                // accepted deadline, become text or terminate live steering.
                if chrono::Utc::now() < release.expires_at
                    && self.accepted_initial_releases.contains(release)
                {
                    continue;
                }
            }
            return Some(message);
        }
    }
}

/// What runs inside an actor. Implemented by the worker with the real runtime.
#[async_trait]
pub trait ChildExecutor: Send + Sync + 'static {
    /// The Host validates this executor's complete event trace before admitting
    /// its history. Transport may coalesce events but must not drop batches.
    /// Ordinary observation-only executors retain their existing lossy lanes.
    fn requires_contiguous_events(&self) -> bool {
        false
    }

    /// Advertise only when `run` validates EnvironmentLease before executing
    /// provider or tools. The broker binds this claim to the authenticated
    /// subscriber connection; an older worker defaults to unsupported.
    fn supports_environment_lease_v1(&self) -> bool {
        false
    }
    /// Maximum number of independent Run/Ask/Task executions this instance may
    /// execute at once. The safe default is one: production executors often
    /// own mutable permission/provider/child-runner state that must not cross
    /// session boundaries. An implementation may opt into more slots only when
    /// all per-run state is isolated.
    fn max_parallel_executions(&self) -> usize {
        1
    }

    async fn run(
        &self,
        spec: RunSpec,
        events: EventSink,
        steer: SteerInbox,
        cancel: CancellationToken,
    ) -> ChildOutcome;
}

/// Dependency-free executor: streams one `token` event per word, then completes with an echo.
/// Used by the demo worker and tests to exercise the full transport without a real LLM.
///
/// Test hook: an assignment starting with `__sleep_ms:<n>` sleeps (cancellably)
/// for `n` milliseconds before echoing the rest — this is what lets cancel /
/// concurrency e2e tests hold a run open deterministically without an LLM.
pub struct EchoExecutor;

/// Assignment prefix recognized by [`EchoExecutor`] for a cancellable delay.
pub const ECHO_SLEEP_PREFIX: &str = "__sleep_ms:";

#[async_trait]
impl ChildExecutor for EchoExecutor {
    fn max_parallel_executions(&self) -> usize {
        // Echo has no mutable execution state; keep the high-concurrency fabric
        // E2E honest without weakening the safe default for real runtimes.
        256
    }

    async fn run(
        &self,
        spec: RunSpec,
        events: EventSink,
        _steer: SteerInbox,
        cancel: CancellationToken,
    ) -> ChildOutcome {
        // Optional cancellable delay: any token `__sleep_ms:<n>` in the
        // assignment (scanned, not just the prefix — child creation may wrap
        // the prompt in a template). The marker token itself is not echoed.
        let mut sleep_ms: Option<u64> = None;
        let mut words: Vec<&str> = Vec::new();
        for word in spec.assignment.split_whitespace() {
            match word
                .strip_prefix(ECHO_SLEEP_PREFIX)
                .and_then(|n| n.parse::<u64>().ok())
            {
                Some(ms) if sleep_ms.is_none() => sleep_ms = Some(ms),
                _ => words.push(word),
            }
        }
        if let Some(ms) = sleep_ms {
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_millis(ms)) => {}
                _ = cancel.cancelled() => return ChildOutcome::cancelled(),
            }
        }

        for word in &words {
            if cancel.is_cancelled() {
                return ChildOutcome::cancelled();
            }
            events
                .emit(serde_json::json!({ "type": "token", "content": format!("{word} ") }))
                .await;
            // tiny yield so cancellation can interleave; not a real delay
            tokio::task::yield_now().await;
        }
        events.emit(serde_json::json!({ "type": "complete" })).await;
        ChildOutcome::completed(format!("echo: {}", words.join(" ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn duplicate_release_request(slot: u64) -> crate::proto::InitialInputReleaseRequest {
        crate::proto::InitialInputReleaseRequest {
            version: 1,
            nonce: uuid::Uuid::new_v4().to_string(),
            child_id: "duplicate-child".into(),
            parent_id: "parent".into(),
            root_id: "parent".into(),
            created_at: chrono::Utc::now(),
            spawn_depth: 1,
            project_id: None,
            envelope_id: format!("input-{slot}"),
            generation: slot + 1,
            activation_run_id: "same-physical-run".into(),
            execution_epoch: 1,
        }
    }

    // Reproduce the actual retry producer with virtual Tokio time, without
    // sleeping five wall-clock seconds or relying on host scheduling delays.
    #[tokio::test(start_paused = true)]
    async fn initial_release_duplicate_retry_between_batch_items_is_harmless() {
        let first = duplicate_release_request(0);
        let second = duplicate_release_request(1);
        let first_release = crate::proto::InitialInputRelease {
            request: first.clone(),
            expires_at: chrono::Utc::now() + chrono::Duration::seconds(30),
        };
        let second_release = crate::proto::InitialInputRelease {
            request: second.clone(),
            expires_at: first_release.expires_at - chrono::Duration::seconds(1),
        };
        let (events, _events, mut controls) = EventSink::channel_with_control();
        let (sender, mut inbox) = SteerInbox::channel();
        let cancel = CancellationToken::new();
        let mut waiting = Box::pin(inbox.wait_initial_release(&first, &cancel, &events));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        assert_eq!(
            controls.try_recv().unwrap(),
            ExecutorControl::InitialInputReleaseRequest(first.clone())
        );
        sender
            .send(SteerMessage::InitialInputRelease(first_release.clone()))
            .unwrap();
        assert_eq!(waiting.await.unwrap(), first_release.expires_at);
        // The Host may answer both the original request and its retry. A
        // preceding reply must not abort or satisfy the next item's barrier.
        sender
            .send(SteerMessage::InitialInputRelease(first_release.clone()))
            .unwrap();
        sender
            .send(SteerMessage::InitialInputRelease(second_release.clone()))
            .unwrap();
        assert_eq!(
            inbox
                .wait_initial_release(&second, &cancel, &events)
                .await
                .unwrap(),
            second_release.expires_at
        );
        // Duplicates after the final barrier also cannot kill the typed steer
        // consumer or flatten a release into user text.
        sender
            .send(SteerMessage::InitialInputRelease(first_release))
            .unwrap();
        sender
            .send(SteerMessage::InitialInputRelease(second_release))
            .unwrap();
        sender
            .send(SteerMessage::Text("next ordinary steer".into()))
            .unwrap();
        assert_eq!(
            inbox.recv_message().await,
            Some(SteerMessage::Text("next ordinary steer".into()))
        );
    }

    #[tokio::test]
    async fn initial_release_changed_prior_reply_cannot_be_filtered_or_release_next_input() {
        for changed in [
            "nonce",
            "epoch",
            "birth",
            "envelope",
            "generation",
            "deadline",
            "expired",
        ] {
            let first = duplicate_release_request(0);
            let second = duplicate_release_request(1);
            let original = crate::proto::InitialInputRelease {
                request: first.clone(),
                expires_at: chrono::Utc::now() + chrono::Duration::seconds(30),
            };
            let (events, _events, _controls) = EventSink::channel_with_control();
            let (sender, mut inbox) = SteerInbox::channel();
            let cancel = CancellationToken::new();
            sender
                .send(SteerMessage::InitialInputRelease(original.clone()))
                .unwrap();
            inbox
                .wait_initial_release(&first, &cancel, &events)
                .await
                .unwrap();
            let mut altered = original;
            match changed {
                "nonce" => altered.request.nonce = uuid::Uuid::new_v4().to_string(),
                "epoch" => altered.request.execution_epoch += 1,
                "birth" => altered.request.created_at += chrono::Duration::seconds(1),
                "envelope" => altered.request.envelope_id = "other-input".into(),
                "generation" => altered.request.generation += 1,
                "deadline" => altered.expires_at += chrono::Duration::seconds(1),
                "expired" => altered.expires_at = chrono::Utc::now() - chrono::Duration::seconds(1),
                _ => unreachable!(),
            }
            sender
                .send(SteerMessage::InitialInputRelease(altered))
                .unwrap();
            let error = inbox
                .wait_initial_release(&second, &cancel, &events)
                .await
                .unwrap_err();
            assert!(error.contains("mismatched"), "{changed}: {error}");
        }
    }

    // Keep the 2ms timer independent of wall-clock descheduling when
    // cancellation or a disconnected inbox is already ready.
    #[tokio::test(start_paused = true)]
    async fn initial_release_wait_observes_timeout_disconnect_and_cancel() {
        let request = crate::proto::InitialInputReleaseRequest {
            version: 1,
            nonce: uuid::Uuid::new_v4().to_string(),
            child_id: "wait-child".into(),
            parent_id: "parent".into(),
            root_id: "parent".into(),
            created_at: chrono::Utc::now(),
            spawn_depth: 1,
            project_id: None,
            envelope_id: "input".into(),
            generation: 1,
            activation_run_id: "run".into(),
            execution_epoch: 1,
        };
        let (events, _rx, _controls) = EventSink::channel_with_control();
        for case in ["timeout", "disconnect", "cancel"] {
            let (sender, mut inbox) = SteerInbox::channel();
            let cancel = CancellationToken::new();
            if case == "disconnect" {
                drop(sender);
            } else if case == "cancel" {
                cancel.cancel();
            }
            let error = inbox
                .wait_initial_release_bounded(
                    &request,
                    &cancel,
                    &events,
                    std::time::Duration::from_millis(2),
                )
                .await
                .unwrap_err();
            assert!(
                error.contains(match case {
                    "timeout" => "timed out",
                    "cancel" => "cancelled",
                    _ => "missing",
                }),
                "initial release case={case}, actual error={error:?}"
            );
        }
    }

    #[tokio::test]
    async fn full_event_queue_backpressures_without_losing_durable_order_or_blocking_control() {
        let (sink, mut events, mut controls) = EventSink::channel_with_control();
        for index in 0..EventSink::EVENT_CAPACITY {
            sink.emit(serde_json::json!({"type":"tool_start","index":index}))
                .await;
        }
        assert_eq!(events.len(), EventSink::EVENT_CAPACITY);
        let terminal = sink.emit(serde_json::json!({"type":"complete"}));
        tokio::pin!(terminal);
        assert!(futures_util::poll!(&mut terminal).is_pending());

        // Admission control has its own bounded lane even while event
        // production is parked at capacity.
        let confirmation = SessionMessageAdmissionConfirmation {
            target_session_id: "bounded-child".into(),
            envelope_id: "message".into(),
            canonical_claim_generation: 1,
            activation_run_id: "activation".into(),
        };
        sink.confirm_session_message(confirmation.clone()).await;
        assert_eq!(
            controls.recv().await.unwrap(),
            ExecutorControl::SessionMessageAdmitted(confirmation)
        );
        assert_eq!(events.recv().await.unwrap()["index"], 0);
        terminal.await;
        for index in 1..EventSink::EVENT_CAPACITY {
            assert_eq!(events.recv().await.unwrap()["index"], index);
        }
        assert_eq!(events.recv().await.unwrap()["type"], "complete");
    }

    #[test]
    fn echo_explicitly_opts_into_high_parallelism() {
        assert!(EchoExecutor.max_parallel_executions() >= 200);
    }

    #[tokio::test]
    async fn echo_streams_then_completes() {
        let (sink, mut rx) = EventSink::channel();
        let outcome = EchoExecutor
            .run(
                RunSpec {
                    assignment: "alpha beta".into(),
                    logical_session: None,
                    project_id: None,
                    reasoning_effort: None,
                    permission_policy: None,
                    messages: Vec::new(),
                    activation_run_id: None,
                    execution_epoch: 0,
                    forwarded_idle_drafts: false,
                    forwarded_parent_work: false,
                    session_peer_discovery: false,
                    session_peer_send: false,
                    initial_session_messages: Vec::new(),
                    secrets: Default::default(),
                },
                sink,
                SteerInbox::disconnected(),
                CancellationToken::new(),
            )
            .await;
        assert_eq!(outcome.status, TerminalStatus::Completed);
        assert_eq!(outcome.result.as_deref(), Some("echo: alpha beta"));

        let mut events = Vec::new();
        while let Ok(e) = rx.try_recv() {
            events.push(e);
        }
        // two tokens + one complete
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["content"], "alpha ");
    }

    #[tokio::test]
    async fn echo_honors_cancel() {
        let (sink, _rx) = EventSink::channel();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let outcome = EchoExecutor
            .run(
                RunSpec {
                    assignment: "a b c".into(),
                    logical_session: None,
                    project_id: None,
                    reasoning_effort: None,
                    permission_policy: None,
                    messages: Vec::new(),
                    activation_run_id: None,
                    execution_epoch: 0,
                    forwarded_idle_drafts: false,
                    forwarded_parent_work: false,
                    session_peer_discovery: false,
                    session_peer_send: false,
                    initial_session_messages: Vec::new(),
                    secrets: Default::default(),
                },
                sink,
                SteerInbox::disconnected(),
                cancel,
            )
            .await;
        assert_eq!(outcome.status, TerminalStatus::Cancelled);
    }

    #[test]
    fn host_subagent_limit_requires_a_successful_cursor_read_without_images() {
        use bamboo_domain::ToolResult;
        use serde_json::json;

        let recovery = SubAgentReplyBudget::for_request(&json!({
            "intent":"inspect", "target":"child",
            "message":json!({"view":"full_result","cursor":"a".repeat(64)}).to_string(),
        }));
        let ordinary = SubAgentReplyBudget::for_request(&json!({"intent":"wait"}));
        let size = 16 * 1024
            - serde_json::to_vec(&ToolResult::text(true, ""))
                .unwrap()
                .len();
        assert!(ordinary.allows_result(&ToolResult::text(true, "x".repeat(size))));
        assert!(!ordinary.allows_result(&ToolResult::text(true, "x".repeat(size + 1))));
        assert!(!recovery.allows_result(&ToolResult::text(true, "x".repeat(size + 1))));

        let text = "🪷".repeat(8192);
        let mut result = ToolResult::text(
            true,
            json!({
                "view":"full_result","available":true,"truncated":false,
                "text":text,"content_utf8_bytes":text.len()
            })
            .to_string(),
        );
        assert!(recovery.allows_result(&result));
        assert!(!ordinary.allows_result(&result));
        result.success = false;
        assert!(!recovery.allows_result(&result));
        result.success = true;
        result.images.push(Default::default());
        assert!(!recovery.allows_result(&result));
    }

    #[tokio::test]
    async fn subagent_reply_budget_counts_the_whole_envelope_and_only_expands_for_recovery() {
        use serde_json::{json, Value};
        async fn read(args: Value, reply: Value) -> Result<Value, String> {
            let (bridge, mut requests) = HostBridge::channel();
            let call = bridge.subagent_call(args, "recover");
            let host = async {
                let req = requests.recv().await.unwrap();
                assert_eq!(req.kind, HostRequestKind::SubAgent);
                req.reply.send(reply).unwrap();
            };
            tokio::join!(call, host).0
        }

        let inspect = |cursor: &str| {
            json!({
                "intent":"inspect", "target":"nested",
                "message":json!({"view":"full_result","cursor":cursor}).to_string(),
            })
        };
        let recovery = inspect(&"a".repeat(64));
        let ordinary = json!({"intent":"inspect","target":"nested","message":"result"});
        let ordinary_reply =
            |text: String| json!({"result":bamboo_domain::ToolResult::text(true, text)});
        let size = 16 * 1024 - ordinary_reply(String::new()).to_string().len();
        assert!(read(ordinary.clone(), ordinary_reply("x".repeat(size)))
            .await
            .is_ok());
        assert!(read(ordinary.clone(), ordinary_reply("x".repeat(size + 1)))
            .await
            .is_err());

        let full = |text: &str| {
            ordinary_reply(
                json!({
                    "view":"full_result", "available":true, "truncated":false,
                    "text":text, "content_utf8_bytes":text.len()
                })
                .to_string(),
            )
        };
        let text = "\u{1}".repeat(32 * 1024);
        let reply = full(&text);
        assert_eq!(
            read(recovery.clone(), reply.clone()).await.unwrap(),
            reply["result"]
        );
        assert!(read(ordinary, reply.clone()).await.is_err());
        assert!(read(inspect("invalid"), reply.clone()).await.is_err());
        assert!(read(recovery.clone(), full(&"x".repeat(32 * 1024 + 1)))
            .await
            .is_err());
        assert!(
            read(recovery.clone(), json!({"error":"x".repeat(16 * 1024)}))
                .await
                .is_err()
        );
        let mut extra = reply;
        extra["unrelated"] = json!(true);
        assert!(read(recovery, extra).await.is_err());
    }

    #[tokio::test]
    async fn approval_call_sends_approval_kind_and_round_trips_reply() {
        let (bridge, mut req_rx) = HostBridge::channel();
        let caller = tokio::spawn(async move {
            bridge
                .approval_call(serde_json::json!({"resource": "/tmp/x"}))
                .await
        });
        let req = req_rx.recv().await.expect("a host request");
        assert_eq!(req.kind, HostRequestKind::Approval);
        assert_eq!(req.body["resource"], "/tmp/x");
        let _ = req.reply.send(serde_json::json!({"approved": true}));
        let reply = caller.await.unwrap().expect("decision");
        assert_eq!(reply["approved"], true);
    }
}
