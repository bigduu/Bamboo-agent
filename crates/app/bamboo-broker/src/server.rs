//! WebSocket server: a thin network shell over [`BrokerCore`].
//!
//! One task per connection: a `Hello` handshake (Bearer token + bind to a
//! session mailbox), then a `select` loop that pumps client frames into the core
//! and forwards the subscription stream back out as `Message` frames. Reachable
//! on any address (`0.0.0.0:PORT`) so workers deployed via subprocess / Docker /
//! SSH can dial home over the network.
//!
//! TLS (`wss://`, #48): [`BrokerServer::with_tls`] wraps every accepted
//! `TcpStream` in a `tokio_rustls::TlsAcceptor` before the WS upgrade, using
//! the SAME cert/key-loading helper `bamboo-subagent`'s own `WsServer::bind_tls`
//! uses (`bamboo_subagent::transport::build_server_config`) — one hardened
//! implementation, two call sites. Plaintext `ws://` (no `with_tls` call)
//! stays the default — zero regression for loopback/trusted-link use.

use std::num::NonZeroU32;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use governor::clock::DefaultClock;
use governor::state::{InMemoryState, NotKeyed};
use governor::{Quota, RateLimiter};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Semaphore};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_async, WebSocketStream};

use crate::core::{BrokerCore, EventPublishOutcome, EventPush, PushItem};
use crate::error::{BrokerError, BrokerResult};
use crate::peer_auth::{CapturedPeer, PeerPolicy};
use crate::proto::{BrokerFrame, ClientFrame};

/// Un-keyed (single-bucket) token-bucket limiter for one connection's
/// `Deliver` rate (#53).
type DeliverLimiter = RateLimiter<NotKeyed, InMemoryState, DefaultClock>;

/// Bounded, configurable limits [`BrokerServer`] enforces against a
/// malicious/misbehaving client (#53 — connection-flood and message-flood DoS
/// defense). Defaults are deliberately generous:
///
/// - The broker is reachable on any address by design — subprocess/Docker/SSH
///   workers dial home over the network — so unlike bamboo-server's HTTP
///   sidecar (loopback-only, see `is_loopback_bind`), there is no "trusted
///   local caller" to exempt here. Loopback and remote connections share the
///   one limit.
/// - Live token batches now use a separate bounded, non-Maildir frame and do
///   not consume this disk-write bucket. The generous Deliver allowance covers
///   durable actor boundaries and ordinary mailbox bursts; exceeding it
///   backpressures rather than drops.
#[derive(Debug, Clone, Copy)]
pub struct BrokerLimits {
    /// Max concurrent accepted WebSocket connections. Beyond this, new
    /// connections are dropped immediately (no WS handshake attempted) until
    /// a slot frees up — bounds the "open thousands of connections" memory
    /// exhaustion vector.
    pub max_connections: usize,
    /// Sustained per-connection `Deliver`-frame rate (frames/sec) — the
    /// specific frame kind that writes into a mailbox and can flood disk (the
    /// concrete vector in #53). Other frame kinds (`Ack`/`Cancel`/
    /// `ListConnected`/`Subscribe`) are not gated by this bucket.
    pub messages_per_second: NonZeroU32,
    /// Burst allowance layered on `messages_per_second` (token-bucket
    /// capacity) — absorbs short bursts (e.g. several event streams
    /// overlapping) without delaying them.
    pub message_burst: NonZeroU32,
}

impl Default for BrokerLimits {
    fn default() -> Self {
        Self {
            // A fully loaded 200-actor fabric can use roughly five sockets per
            // activation (parent link, worker inbound/control/event, optional
            // MCP proxy). Keep meaningful headroom for UI/orchestrator clients
            // while retaining a finite connection-DoS ceiling. This protocol
            // limit does not raise the process RLIMIT_NOFILE; deployments near
            // 200 local actors still need an FD budget check until parent links
            // are multiplexed.
            max_connections: 4096,
            // SAFETY-of-intent: literals are non-zero; `NonZeroU32::new(..).unwrap()`
            // in a const fn context is not stable here, so this is a plain runtime
            // unwrap of a value we control.
            messages_per_second: NonZeroU32::new(500).expect("500 is non-zero"),
            message_burst: NonZeroU32::new(1000).expect("1000 is non-zero"),
        }
    }
}

/// The network front-end. Holds the routing [`BrokerCore`], the expected
/// Bearer token, and the DoS-defense [`BrokerLimits`]; clones cheaply
/// (everything behind `Arc`).
pub struct BrokerServer {
    core: Arc<BrokerCore>,
    token: String,
    peer_policy: Option<PeerPolicy>,
    limits: BrokerLimits,
    /// One permit per currently-accepted connection, capacity ==
    /// `limits.max_connections`. Held for the lifetime of each connection's
    /// task (#53).
    connection_slots: Arc<Semaphore>,
    /// Monotonic, process-local count of connections rejected by the
    /// semaphore limit. It has no labels or peer/session data, so exporting or
    /// polling it cannot create high-cardinality or sensitive telemetry.
    rejected_connections: AtomicU64,
    /// TLS acceptor for terminating `wss://` before the WS upgrade — `None`
    /// (the default) keeps the historical bare-`TcpStream` `ws://` behavior.
    /// Set via [`with_tls`](Self::with_tls). #48.
    tls: Option<TlsAcceptor>,
}

impl BrokerServer {
    /// Serve with [`BrokerLimits::default`].
    pub fn new(core: Arc<BrokerCore>, token: impl Into<String>) -> Self {
        Self::with_limits(core, token, BrokerLimits::default())
    }

    /// Serve with explicit connection/message limits (#53).
    pub fn with_limits(
        core: Arc<BrokerCore>,
        token: impl Into<String>,
        limits: BrokerLimits,
    ) -> Self {
        Self {
            core,
            token: token.into(),
            peer_policy: None,
            connection_slots: Arc::new(Semaphore::new(limits.max_connections)),
            rejected_connections: AtomicU64::new(0),
            limits,
            tls: None,
        }
    }

    /// Opt-in operator policy. The CLI pairs this with the scoped Core root;
    /// legacy constructors never consult this credential table.
    pub fn with_peer_policy(
        core: Arc<BrokerCore>,
        policy: PeerPolicy,
        limits: BrokerLimits,
    ) -> Self {
        let mut server = Self::with_limits(core, "", limits);
        server.peer_policy = Some(policy);
        server
    }

    /// Terminate TLS (`wss://`) on every accepted connection before the WS
    /// upgrade, built from a PEM `cert_file`/`key_file` pair (#48). Reuses
    /// `bamboo_subagent::transport::build_server_config` (rustls + explicit
    /// `ring` provider) — the exact cert/key-loading logic
    /// `bamboo-subagent`'s own `WsServer::bind_tls` uses — so the workspace
    /// resolves a single crypto provider and never hits the rustls 0.23
    /// no-default-provider panic.
    ///
    /// **Fail-fast:** a missing/unreadable/unparseable cert or key returns
    /// `Err` immediately — this never silently falls back to plaintext.
    pub fn with_tls(mut self, cert_file: &Path, key_file: &Path) -> BrokerResult<Self> {
        let server_config = bamboo_subagent::transport::build_server_config(cert_file, key_file)
            .map_err(BrokerError::Tls)?;
        self.tls = Some(TlsAcceptor::from(Arc::new(server_config)));
        Ok(self)
    }

    /// `true` once [`with_tls`](Self::with_tls) has configured a TLS acceptor
    /// — i.e. this server terminates `wss://`, not bare `ws://`.
    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }

    /// Number of connections currently holding a server semaphore permit.
    /// This includes accepted sockets still completing TLS/WS/Hello handshakes
    /// because those sockets consume the same bounded resource.
    pub fn active_connections(&self) -> usize {
        self.limits
            .max_connections
            .saturating_sub(self.connection_slots.available_permits())
    }

    /// Total number of connections rejected because all permits were in use.
    /// Monotonic for this server instance and intentionally unlabelled.
    pub fn rejected_connections(&self) -> u64 {
        self.rejected_connections.load(Ordering::Relaxed)
    }

    /// Accept connections forever, one task each. Returns only on a listener
    /// error (per-connection errors are logged and isolated).
    ///
    /// Enforces `limits.max_connections`: once the pool of connection slots is
    /// exhausted, a newly-accepted TCP stream is dropped immediately — no WS
    /// handshake is attempted for a connection we're refusing, so an
    /// over-the-cap flood costs us only an `accept()` + drop, not a full
    /// handshake dance. #53.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> BrokerResult<()> {
        // Scope connections to this listener. Cancelling a Host-owned broker
        // also closes accepted sockets, including unfinished handshakes.
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let (stream, peer) = listener
                .accept()
                .await
                .map_err(|e| BrokerError::Transport(format!("accept: {e}")))?;
            while connections.try_join_next().is_some() {}
            let server = Arc::clone(&self);
            match Arc::clone(&server.connection_slots).try_acquire_owned() {
                Ok(permit) => {
                    connections.spawn(async move {
                        let _permit = permit; // held for the connection's lifetime
                                              // The TLS handshake (when configured) runs inside this
                                              // spawned task, not on the accept loop, so a slow/hostile
                                              // client can't stall acceptance of other connections —
                                              // mirrors `bamboo_subagent::transport::WsServer::serve`'s
                                              // same tradeoff (#48).
                        let result = match &server.tls {
                            Some(acceptor) => match acceptor.accept(stream).await {
                                Ok(tls_stream) => server.handle_conn(tls_stream).await,
                                Err(e) => Err(BrokerError::Tls(format!(
                                    "tls accept handshake ({peer}): {e}"
                                ))),
                            },
                            None => server.handle_conn(stream).await,
                        };
                        if let Err(e) = result {
                            tracing::debug!("broker connection ended: {e}");
                        }
                    });
                }
                Err(_) => {
                    let rejected_connections =
                        server.rejected_connections.fetch_add(1, Ordering::Relaxed) + 1;
                    tracing::warn!(
                        max_connections = server.limits.max_connections,
                        active_connections = server.active_connections(),
                        rejected_connections,
                        "broker: max_connections reached — rejecting connection"
                    );
                    drop(stream);
                }
            }
        }
    }

    /// Perform the WS upgrade + serve loop over an already-TLS-terminated (or
    /// plaintext) stream. Generic over the stream type so ONE implementation
    /// serves both bare `TcpStream` (`ws://`) and `TlsStream<TcpStream>`
    /// (`wss://`) connections (#48) — mirrors
    /// `bamboo_subagent::transport::handle_conn`'s same genericization.
    pub(crate) async fn handle_conn<S>(&self, stream: S) -> BrokerResult<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let ws = accept_async(stream)
            .await
            .map_err(|e| BrokerError::Transport(format!("ws accept: {e}")))?;
        let (mut sink, mut source) = ws.split();
        // One token bucket per connection for durable `Deliver` frames (#53).
        // Snapshot/ephemeral actor batches use the separate bounded live lane.
        let deliver_limiter: DeliverLimiter = RateLimiter::direct(
            Quota::per_second(self.limits.messages_per_second)
                .allow_burst(self.limits.message_burst),
        );

        // 1. Handshake — the first frame must be a Hello with a valid token.
        let mut captured_peer = None;
        let hello = read_client_frame(&mut source).await.map_err(|error| {
            if self.peer_policy.is_some() {
                scoped_error()
            } else {
                error
            }
        })?;
        let (session_id, role) = match hello {
            Some(ClientFrame::Hello { agent, token }) => {
                if let Some(policy) = &self.peer_policy {
                    match policy.capture(&agent, &token) {
                        Ok(peer) => captured_peer = Some(peer),
                        Err(error) => {
                            let _ = send_scoped(
                                &mut sink,
                                captured_peer.as_ref(),
                                BrokerFrame::Error {
                                    reason: "scoped peer admission denied".into(),
                                    id: None,
                                },
                            )
                            .await;
                            return Err(error);
                        }
                    }
                } else if token != self.token {
                    let _ = send_scoped(
                        &mut sink,
                        captured_peer.as_ref(),
                        BrokerFrame::Error {
                            reason: "invalid token".into(),
                            id: None,
                        },
                    )
                    .await;
                    return Err(BrokerError::Auth("invalid token".into()));
                }
                // Keep the role: it makes this connection discoverable as a live
                // actor of role X via the bus's subscriber table (Phase 3).
                (agent.session_id, agent.role)
            }
            Some(_) => {
                let _ = send_scoped(
                    &mut sink,
                    captured_peer.as_ref(),
                    BrokerFrame::Error {
                        reason: "expected hello".into(),
                        id: None,
                    },
                )
                .await;
                return Err(BrokerError::Protocol("expected hello first".into()));
            }
            None => return Ok(()), // closed before handshake
        };
        let broker_id = self.core.broker_identity().await?;
        send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Welcome).await?;
        send_scoped(
            &mut sink,
            captured_peer.as_ref(),
            BrokerFrame::BrokerIdentity { id: broker_id },
        )
        .await?;

        // 2. Serve: client frames in, subscription stream out.
        let mut control_rx: Option<mpsc::UnboundedReceiver<PushItem>> = None;
        let mut event_rx: Option<mpsc::UnboundedReceiver<EventPush>> = None;
        // Multiple connections may authenticate as the same agent: the
        // long-lived worker subscribes while short-lived per-run connections
        // only deliver. Disconnecting a delivery-only connection must never
        // remove the worker's subscriber entry. #788.
        let mut subscription = None;
        let outcome = loop {
            tokio::select! {
                biased;
                _ = peer_deadline(captured_peer.as_ref()) => break Err(scoped_error()),
                frame = read_scoped_frame(&mut source, captured_peer.as_ref()) => {
                    match frame {
                        Ok(Some(ClientFrame::Deliver { to, message })) => {
                            // Per-connection Deliver throttle (#53): backpressure
                            // (delay) rather than drop/disconnect, so a legitimate
                            // burst (e.g. overlapping event streams) just waits
                            // instead of losing the connection or the message.
                            //
                            // NOTE: this `.await` runs inside the `select!`'s
                            // frame-read arm, so while it's pending the sibling
                            // `pushed = next_pushed(...)` arm is NOT polled — a
                            // connection that is BOTH delivering and subscribed
                            // (the protocol allows one connection to do both)
                            // has its own inbound pushes queue in the unbounded
                            // channel for the throttle's duration. Given the
                            // generous defaults and the "backpressure, don't
                            // punish" intent this is an accepted tradeoff, not a
                            // bug — flagged here so it isn't rediscovered as a
                            // surprise (review finding on #491/#53).
                            if let Some(peer) = captured_peer.as_ref() {
                                if tokio::time::timeout_at(peer.deadline, deliver_limiter.until_ready()).await.is_err()
                                    || peer.live().is_err() {
                                    break Err(scoped_error());
                                }
                            } else {
                                deliver_limiter.until_ready().await;
                            }
                            // Keep the id BEFORE `core.deliver` takes `&message`,
                            // so a rejection (e.g. `MailboxFull`) can be
                            // correlated back to THIS `Deliver` — otherwise the
                            // sender only ever sees a generic receipt timeout,
                            // never the specific reason (review finding #1 on
                            // #491/#53).
                            let msg_id = message.id.clone();
                            let delivery = if self.peer_policy.as_ref().is_some_and(|policy| {
                                policy.denies_unfenced_execution(&to, message.kind)
                            }) {
                                Err(scoped_error())
                            } else {
                                self.core.deliver(&to, &message).await
                            };
                            match delivery {
                                Ok(id) => {
                                    if send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Delivered { id }).await.is_err() {
                                        break Ok(());
                                    }
                                }
                                Err(e) => {
                                    let _ = send_scoped(
                                        &mut sink, captured_peer.as_ref(),
                                        BrokerFrame::Error {
                                            reason: e.to_string(),
                                            id: Some(msg_id),
                                        },
                                    )
                                    .await;
                                }
                            }
                        }
                        Ok(Some(ClientFrame::PublishEventBatch {
                            to,
                            correlation_id,
                            batch,
                        })) => {
                            if self
                                .core
                                .publish_event_batch(&to, &correlation_id, batch)
                                .await
                                == EventPublishOutcome::Rejected
                            {
                                let _ = send_scoped(
                                    &mut sink, captured_peer.as_ref(),
                                    BrokerFrame::Error {
                                        reason: "invalid or durable batch on live event lane".into(),
                                        id: None,
                                    },
                                )
                                .await;
                            }
                        }
                        Ok(Some(subscribe @ (ClientFrame::Subscribe | ClientFrame::SubscribeEnvironmentLeaseV1))) => {
                            let lease_v1 = matches!(subscribe, ClientFrame::SubscribeEnvironmentLeaseV1);
                            let subscribed = if let Some(peer) = captured_peer.as_ref() {
                                if lease_v1 {
                                    self.core.subscribe_scoped_environment_lease_v1(&session_id, role.as_deref(), peer.authenticated_host()).await
                                } else {
                                    self.core.subscribe_scoped_with_lease(&session_id, role.as_deref(), peer.authenticated_host()).await
                                }
                            } else {
                                self.core.subscribe_with_lease(&session_id, role.as_deref()).await
                            };
                            match subscribed {
                                Ok((streams, lease)) => {
                                    control_rx = Some(streams.control);
                                    event_rx = Some(streams.events);
                                    subscription = Some(lease);
                                }
                                Err(e) => {
                                    let _ = send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Error { reason: e.to_string(), id: None }).await;
                                }
                            }
                        },
                        Ok(Some(ClientFrame::Ack { id })) => {
                            let ack = if captured_peer.is_some() {
                                match subscription.as_ref() {
                                    Some(lease) => self.core.ack_current(&session_id, &id, lease).await,
                                    None => Err(scoped_error()),
                                }
                            } else {
                                self.core.ack(&session_id, &id).await
                            };
                            if let Err(e) = ack {
                                let _ = send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Error { reason: e.to_string(), id: None }).await;
                            }
                        }
                        Ok(Some(ClientFrame::AckWithReceipt { id, request_id })) => {
                            let ack = if captured_peer.is_some() {
                                match subscription.as_ref() {
                                    Some(lease) => self.core.ack_current(&session_id, &id, lease).await,
                                    // A Host may repair a checkpointed terminal
                                    // after its old parent link has gone away.
                                    // The captured scoped credential is already
                                    // bound to this exact mailbox, and a
                                    // receipt-only connection must not replace
                                    // its live subscriber just to ACK.
                                    None => self.core.ack(&session_id, &id).await,
                                }
                            } else {
                                self.core.ack(&session_id, &id).await
                            };
                            let frame = match ack {
                                Ok(()) => BrokerFrame::AckResult {
                                    id,
                                    request_id,
                                    accepted: true,
                                    reason: None,
                                },
                                Err(error) => BrokerFrame::AckResult {
                                    id,
                                    request_id,
                                    accepted: false,
                                    reason: Some(error.to_string()),
                                },
                            };
                            if send_scoped(&mut sink, captured_peer.as_ref(), frame).await.is_err() {
                                break Ok(());
                            }
                        }
                        // A second Hello is meaningless mid-session; ignore.
                        Ok(Some(ClientFrame::Hello { .. })) => {}
                        // Out-of-band, fire-and-forget cancel: signal the target's
                        // live subscriber (if any). No Delivered receipt, no mailbox
                        // write — pure control signal. #50.
                        Ok(Some(ClientFrame::Cancel { to, correlation_id })) => {
                            self.core.cancel(&to, &correlation_id).await;
                        }
                        // Presence query: which actors are connected serving `role`.
                        // The subscriber table IS the registry (Phase 3).
                        Ok(Some(ClientFrame::ListConnected { role })) => {
                            let ids = self.core.connected_by_role(&role).await;
                            if send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Connected { ids }).await.is_err() {
                                break Ok(());
                            }
                        }
                        Ok(Some(ClientFrame::ListFencedRunDestinations { role })) => {
                            let Some(peer) = captured_peer.as_ref() else {
                                break Err(scoped_error());
                            };
                            let mut ids = self.core.connected_by_role(&role).await;
                            ids.retain(|id| peer.permits_fenced_run(id));
                            if send_scoped(&mut sink, Some(peer), BrokerFrame::Connected { ids }).await.is_err() {
                                break Ok(());
                            }
                        }
                        Ok(Some(ClientFrame::ObserveHost { request_id, mailbox, role, include_capacity })) => {
                            if captured_peer.is_none() {
                                let _ = send(&mut sink, BrokerFrame::Error {
                                    reason: "scoped peer admission denied".into(),
                                    id: None,
                                }).await;
                                break Err(scoped_error());
                            }
                            let mut observation = self.core.current_host_observation(&mailbox, &role).await;
                            if !include_capacity {
                                if let Some(current) = observation.as_mut() {
                                    current.host_capabilities = None;
                                    current.max_slots = None;
                                }
                            }
                            if send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::HostObservation { request_id, observation }).await.is_err() {
                                break Ok(());
                            }
                        }
                        Ok(None) => break Ok(()),   // client closed
                        Err(e) => {
                            if captured_peer.is_some() {
                                let _ = send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Error { reason: "scoped peer admission denied".into(), id: None }).await;
                            }
                            break Err(e);
                        },
                    }
                }
                pushed = next_pushed(&mut control_rx) => {
                    match pushed {
                        Some(PushItem::Message(m)) => {
                            if send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Message { message: m }).await.is_err() {
                                break Ok(());
                            }
                        }
                        Some(PushItem::Cancel(correlation_id)) => {
                            if send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Cancel { correlation_id }).await.is_err() {
                                break Ok(());
                            }
                        }
                        None => control_rx = None, // subscription channel closed
                    }
                }
                pushed = next_event(&mut event_rx) => {
                    match pushed {
                        Some(EventPush::Durable(message)) => {
                            if send_scoped(&mut sink, captured_peer.as_ref(), BrokerFrame::Message { message }).await.is_err() {
                                break Ok(());
                            }
                        }
                        Some(EventPush::Live {
                            correlation_id,
                            batch,
                            _permit,
                        }) => {
                            if send_scoped(
                                &mut sink, captured_peer.as_ref(),
                                BrokerFrame::EventBatch { correlation_id, batch },
                            )
                            .await
                            .is_err()
                            {
                                break Ok(());
                            }
                        }
                        None => event_rx = None,
                    }
                }
            }
        };

        if let Some(lease) = subscription {
            self.core.unsubscribe_if_owner(&session_id, &lease).await;
        }
        outcome
    }
}

/// Await the next pushed message, or never resolve when not subscribed (so the
/// `select` arm is inert until a `Subscribe` arrives).
async fn next_pushed(rx: &mut Option<mpsc::UnboundedReceiver<PushItem>>) -> Option<PushItem> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

async fn next_event(rx: &mut Option<mpsc::UnboundedReceiver<EventPush>>) -> Option<EventPush> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

/// Read the next client frame, skipping ping/pong/binary. `Ok(None)` on close.
/// Generic over the underlying stream (plain `TcpStream` or
/// `TlsStream<TcpStream>`, #48) so plaintext and TLS connections share one
/// implementation.
async fn read_client_frame<S>(
    source: &mut SplitStream<WebSocketStream<S>>,
) -> BrokerResult<Option<ClientFrame>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        match source.next().await {
            Some(Ok(Message::Text(t))) => {
                return ClientFrame::from_text(&t)
                    .map(Some)
                    .map_err(|e| BrokerError::Protocol(format!("bad client frame: {e}")));
            }
            Some(Ok(Message::Close(_))) | None => return Ok(None),
            Some(Ok(_)) => continue,
            Some(Err(e)) => return Err(BrokerError::Transport(format!("ws: {e}"))),
        }
    }
}

async fn send<S>(
    sink: &mut SplitSink<WebSocketStream<S>, Message>,
    frame: BrokerFrame,
) -> BrokerResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    sink.send(Message::text(frame.to_text()))
        .await
        .map_err(|e| BrokerError::Transport(format!("ws send: {e}")))
}

fn scoped_error() -> BrokerError {
    BrokerError::Auth("scoped peer admission denied".into())
}
async fn peer_deadline(peer: Option<&CapturedPeer>) {
    match peer {
        Some(peer) => tokio::time::sleep_until(peer.deadline).await,
        None => std::future::pending().await,
    }
}
async fn read_scoped_frame<S>(
    source: &mut SplitStream<WebSocketStream<S>>,
    peer: Option<&CapturedPeer>,
) -> BrokerResult<Option<ClientFrame>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let frame =
        read_client_frame(source)
            .await
            .map_err(|e| if peer.is_some() { scoped_error() } else { e })?;
    if let (Some(peer), Some(frame)) = (peer, frame.as_ref()) {
        peer.admit(frame)?;
    }
    Ok(frame)
}
async fn send_scoped<S>(
    sink: &mut SplitSink<WebSocketStream<S>, Message>,
    peer: Option<&CapturedPeer>,
    frame: BrokerFrame,
) -> BrokerResult<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if let Some(peer) = peer {
        peer.live()?;
        tokio::time::timeout_at(peer.deadline, send(sink, frame))
            .await
            .map_err(|_| scoped_error())?
    } else {
        send(sink, frame).await
    }
}
