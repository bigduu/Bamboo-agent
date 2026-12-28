//! v2-P1 unified WebSocket multiplex: `GET /v2/stream`.
//!
//! One WebSocket replaces the two v1 SSE streams (`GET /events/{id}` +
//! `GET /stream`) plus a minimal `stop` control uplink, so a mobile client uses
//! ONE connection instead of two SSE + scattered POSTs. The v1 SSE/REST
//! endpoints remain available.
//!
//! ## Channels (server→client)
//! - `feed` — the account `ChangeEvent` stream (reuses `plan_replay` + journal).
//! - `agent.{session_id}` — a per-session `AgentEvent` stream (reuses the v1
//!   critical-event replay + the v1 `Coalescer` for token batching).
//!
//! ## Control (client→server, P1)
//! - `stop` only — cancels a session (reuses the v1 stop discipline).
//!
//! ## Design
//! Each subscribed channel runs its OWN forwarder task with its OWN broadcast
//! receiver (per-channel lag independence; §10-Q3) AND its OWN bounded outbound
//! `mpsc` queue. The driver holds a `StreamMap<channel, ReceiverStream>` and
//! drains every per-channel queue with a fair (randomized-start) merge, so a burst
//! on one channel can no longer head-of-line another at the socket (RFC §10-Q3 —
//! see `forwarders.rs` for the honest fairness guarantee). A per-channel
//! `JoinHandle` lets `unsubscribe`/teardown abort exactly that forwarder and drop
//! its queue, leaving no orphaned broadcast reader.
//!
//! ## Encoding (v2-P3, #181)
//! The wire encoding is negotiated ONCE at the upgrade from the offered
//! `Sec-WebSocket-Protocol`: `bamboo.v2.msgpack` selects binary MessagePack,
//! anything else (or nothing) stays JSON text (the default — desktop /
//! debuggability). The SAME envelope schema is carried either way; only the
//! serialization + WS frame type (Text vs Binary) differs. See `envelope::Encoding`.
//!
//! ## DEFERRED (later slices; see PR / §5.3)
//! - `execute` / `approve` over control (handler refactors) — clients keep REST.
//!
//! ## Auth (v2-P2, #181 / #189)
//! `/v2/stream` is on the public route whitelist, so the upgrade OPENS without
//! a middleware credential — this is the only way a browser device-token client
//! (which cannot set `Authorization`/`X-Device-Id` headers on a WS upgrade) can
//! present its token, via the `hello` frame. The handler is therefore the
//! AUTHORITATIVE gate:
//!
//! - `pre_authorized` is computed from the SAME allow-decision the middleware
//!   uses for every other route (`request_is_authorized`): a local bypass, a
//!   verified password cookie (cookies ARE sent on the upgrade), or a header
//!   device token. These connections stay frictionless — exactly as before.
//! - While NOT authorized, the ONLY frame that does anything is `hello` carrying
//!   a VALID `device_id` + `token`. A `subscribe`/`unsubscribe`/`stop` received
//!   before authorization is IGNORED — no forwarder, no cancel, no channel data.
//! - A token-less `hello` NEVER authorizes a connection that wasn't already
//!   pre-authorized.
//! - The first successfully authorized `hello` receives one reliable top-level
//!   `{"type":"welcome"}` frame in the negotiated encoding. It is written
//!   directly by the socket owner; later accepted hellos do not duplicate it.
//! - An unauthenticated socket that never sends a valid `hello` within
//!   [`AUTH_DEADLINE`] is CLOSED, so it cannot linger.
//! - The token is NEVER logged.

mod activity;
mod envelope;
mod forwarders;

pub(crate) use self::envelope::{SUBPROTOCOL_JSON, SUBPROTOCOL_MSGPACK};

use std::collections::HashMap;
use std::time::Duration;

use actix_web::{web, HttpRequest, Responder};
use actix_ws::Message;
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamMap;

use bamboo_domain::{ActorSnapshotLimits, ActorSnapshotPort, ActorSnapshotPrincipal};
use serde::Deserialize;

use self::envelope::{
    decode_client_frame, pong_frame, sys_keepalive_envelope, welcome_frame, ActorResumeRequest,
    Channel, ClientFrame, Encoding, OutFrame,
};
use self::forwarders::{
    spawn_actor_forwarder, spawn_actor_tree_forwarder, spawn_agent_forwarder, spawn_feed_forwarder,
    spawn_message_forwarder, OutboundTx,
};
use crate::app_state::AppState;
use crate::handlers::agent::events::MAX_BATCH_MS;
use crate::handlers::agent::stop::cancel_session;

/// Bound on EACH per-channel outbound mpsc (RFC §10-Q3). Caps how far ahead one
/// channel's forwarder may run before the WS writer applies backpressure to that
/// channel ALONE — a slow socket no longer lets a bursting channel starve the
/// queue of another, because each channel owns its own bounded buffer and the
/// driver drains them with a fair merge.
const OUTBOUND_BUFFER: usize = 64;

/// Reserved connection-level queue for heartbeat/control frames. A capacity of
/// one intentionally coalesces probes while the socket writer is busy.
const SYS_CHANNEL: &str = "sys";
const SYS_OUTBOUND_BUFFER: usize = 1;

/// Best-effort enqueue for connection-level control traffic. Heartbeats are
/// probes, so retaining an old one is never worth blocking the socket read loop.
fn try_enqueue_sys(sys_tx: &mpsc::Sender<OutFrame>, frame: Option<OutFrame>) {
    if let Some(frame) = frame {
        let _ = sys_tx.try_send(frame);
    }
}

/// WS ping interval. Each tick sends BOTH the protocol-level ping (server-side
/// write probe) and the app-level `sys` keepalive data frame (client-side
/// liveness signal, #533).
///
/// 2s (15s → 5s in #543, then → 2s): the client watchdog cannot detect a dead
/// socket faster than a few missed keepalives, and a user actively watching a
/// running session should not stare at a dead screen for long — at 2s the
/// watchdog resolves in ~6s. The frames are tiny (a ping + a ~50-byte text
/// frame); the cost is negligible even for remote clients. The lotus watchdog
/// ADAPTS its threshold to the observed cadence (3×, clamped), so old-server ×
/// new-client pairings stay safe in both directions.
const PING_INTERVAL: Duration = Duration::from_secs(2);

/// Env var the live integration test sets to SHORTEN the ping interval so the
/// `sys` keepalive cadence is asserted in milliseconds, not 15s. Read once per
/// connection in [`drive`]. Production NEVER sets it.
const PING_INTERVAL_OVERRIDE_ENV: &str = "BAMBOO_WS_PING_INTERVAL_MS";

/// The effective ping interval: the [`PING_INTERVAL`] default unless
/// [`PING_INTERVAL_OVERRIDE_ENV`] is set to a valid millisecond count (test-only).
fn ping_interval() -> Duration {
    std::env::var(PING_INTERVAL_OVERRIDE_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(PING_INTERVAL)
}

/// How long an UNAUTHORIZED connection may stay open before it must present a
/// valid `hello` device token. A connection that opens the (now public) upgrade
/// without a header/cookie credential and never authenticates is CLOSED when
/// this elapses, so an unauthenticated socket can never linger (#189). Once the
/// connection is authorized this deadline is disarmed.
const AUTH_DEADLINE: Duration = Duration::from_secs(10);

/// Env var the live integration test sets to SHORTEN the auth deadline so the
/// "closed when no hello arrives" path is asserted in milliseconds, not 10s. It
/// is read once per connection in [`drive`]. Production NEVER sets it, so the
/// 10s [`AUTH_DEADLINE`] default is unchanged.
const AUTH_DEADLINE_OVERRIDE_ENV: &str = "BAMBOO_WS_AUTH_DEADLINE_MS";

/// The effective unauthorized deadline: the [`AUTH_DEADLINE`] default unless
/// [`AUTH_DEADLINE_OVERRIDE_ENV`] is set to a valid millisecond count (test-only).
fn auth_deadline() -> Duration {
    std::env::var(AUTH_DEADLINE_OVERRIDE_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(AUTH_DEADLINE)
}

/// The verdict for one client frame while a connection is NOT yet authorized.
///
/// Pure decision over the parsed frame (no `AppState`), so the auth-gating
/// contract is unit-testable without a live WS driver: while unauthorized the
/// ONLY frame that can change anything is a `hello`, and only a `hello` carrying
/// a credential is even a candidate to authorize.
#[derive(Debug, PartialEq, Eq)]
enum UnauthorizedAction {
    /// A `hello` carrying `device_id` + `token` — verify it; valid → authorize,
    /// invalid → close.
    VerifyHello,
    /// A token-less `hello` while unauthorized — a harmless no-op that does NOT
    /// grant access (the deadline still governs).
    TokenlessHelloNoop,
    /// Any other frame (`subscribe`/`unsubscribe`/`stop`/unknown) while
    /// unauthorized — IGNORE it (serve no channel data, cancel nothing).
    Ignore,
}

impl UnauthorizedAction {
    /// Classify a parsed frame for an unauthorized connection.
    fn classify(frame: &ClientFrame) -> Self {
        match frame {
            ClientFrame::Hello {
                device_id: Some(_),
                token: Some(_),
            } => UnauthorizedAction::VerifyHello,
            ClientFrame::Hello { .. } => UnauthorizedAction::TokenlessHelloNoop,
            _ => UnauthorizedAction::Ignore,
        }
    }
}

/// What the driver should do with a frame after the auth gate ran.
#[derive(Debug, PartialEq, Eq)]
enum GateOutcome {
    /// The frame was fully handled while the connection remains unauthorized:
    /// keep the socket open, but do NOT fall through to channel dispatch.
    Handled,
    /// An invalid credential was presented: CLOSE the connection.
    Close,
    /// A `hello` passed the authoritative gate. The driver must acknowledge it
    /// with a direct socket write before processing another client frame.
    AcknowledgeHello,
    /// The connection is authorized and this frame should proceed to the normal
    /// channel dispatch (subscribe/unsubscribe/stop/hello-rebind).
    Dispatch,
}

/// The AppState-aware auth gate, factored out of `handle_client_frame` so it is
/// unit-testable WITHOUT a live WS `Session`. It owns the entire `!authorized`
/// decision plus the credential verification, and flips `authorized` to `true`
/// only on a VERIFIED `hello` device token.
///
/// Invariants (the security review hammers these):
/// - While `!*authorized`, a `subscribe`/`unsubscribe`/`stop` returns
///   [`GateOutcome::Handled`] (ignored — never `Dispatch`), so no channel is
///   served and no session cancelled before authorization.
/// - A token-less `hello` NEVER sets `*authorized` when it was `false`.
/// - A credentialed `hello` with a VALID token sets `*authorized = true`.
/// - A credentialed `hello` with an INVALID token returns [`GateOutcome::Close`].
/// - The token is NEVER logged.
async fn apply_auth_gate(
    state: &web::Data<AppState>,
    frame: &ClientFrame,
    authorized: &mut bool,
) -> GateOutcome {
    if *authorized {
        return GateOutcome::Dispatch;
    }

    match UnauthorizedAction::classify(frame) {
        UnauthorizedAction::VerifyHello => {
            let ClientFrame::Hello {
                device_id: Some(device_id),
                token: Some(token),
            } = frame
            else {
                unreachable!("VerifyHello implies a credentialed Hello");
            };
            let config = state.config.read().await.clone();
            if crate::handlers::settings::verify_device_token(&config, device_id, token) {
                *authorized = true;
                // Neither the credential nor its device identity belongs in logs.
                tracing::debug!("ws_v2: hello credential verified; authorized");
                GateOutcome::AcknowledgeHello
            } else {
                tracing::warn!("ws_v2: hello rejected — invalid device credential; closing");
                GateOutcome::Close
            }
        }
        UnauthorizedAction::TokenlessHelloNoop => {
            // A token-less hello does NOT authorize a non-pre-authorized
            // connection. Keep the socket open; the deadline still governs.
            tracing::debug!("ws_v2: token-less hello while unauthorized — not granting access");
            GateOutcome::Handled
        }
        UnauthorizedAction::Ignore => {
            // subscribe/unsubscribe/stop/unknown before auth: serve nothing,
            // cancel nothing. Tolerate hello-after-subscribe ordering.
            tracing::debug!("ws_v2: ignoring frame on unauthorized connection");
            GateOutcome::Handled
        }
    }
}

/// Query parameters for the `GET /v2/stream` upgrade.
#[derive(Debug, Default, Deserialize)]
pub struct StreamQuery {
    /// Token-coalescing window in milliseconds for `agent.{sid}` channels.
    /// `0` (default) = no coalescing (desktop). Mobile passes e.g. `50`.
    #[serde(default)]
    pub batch_ms: u64,
}

/// Negotiate the wire [`Encoding`] from the upgrade's `Sec-WebSocket-Protocol`
/// header (v2-P3, §5.3 / §7.2). Returns the chosen encoding AND the subprotocol
/// token the server must ECHO on the upgrade response (per RFC 6455 the server
/// echoes the single selected subprotocol).
///
/// - Offers including `bamboo.v2.msgpack` → `(Msgpack, Some("bamboo.v2.msgpack"))`.
/// - Offers including only `bamboo.v2` → `(Json, Some("bamboo.v2"))`.
/// - No (recognized) subprotocol offered → `(Json, None)` — today's behavior is
///   preserved byte-for-byte for clients that offer nothing.
///
/// `bamboo.v2.msgpack` wins if BOTH are offered (the client opted into binary).
fn negotiate_encoding(req: &HttpRequest) -> (Encoding, Option<&'static str>) {
    let offered = req
        .headers()
        .get(actix_web::http::header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    // The header is a comma-separated list of subprotocol tokens.
    let mut has_msgpack = false;
    let mut has_json = false;
    for tok in offered.split(',') {
        match tok.trim() {
            SUBPROTOCOL_MSGPACK => has_msgpack = true,
            SUBPROTOCOL_JSON => has_json = true,
            _ => {}
        }
    }
    if has_msgpack {
        (Encoding::Msgpack, Some(SUBPROTOCOL_MSGPACK))
    } else if has_json {
        (Encoding::Json, Some(SUBPROTOCOL_JSON))
    } else {
        (Encoding::Json, None)
    }
}

/// `GET /v2/stream` — upgrade to the unified WS multiplex.
///
/// The upgrade itself is PUBLIC (whitelisted in `is_public_access_route`), so a
/// browser device-token client can open the socket and authenticate via `hello`
/// (it cannot set headers on a WS upgrade). Auth is enforced in `drive`: a
/// connection that the middleware WOULD have allowed is `pre_authorized` here
/// (local bypass / verified password cookie / header device token), via the same
/// `request_is_authorized` allow-decision the middleware uses; everything else
/// must present a verified `hello` before any channel is served, on a deadline.
///
/// The wire [`Encoding`] is negotiated from `Sec-WebSocket-Protocol` (v2-P3):
/// `bamboo.v2.msgpack` → binary MessagePack; otherwise JSON text (default). The
/// selected subprotocol is ECHOED on the upgrade response per RFC 6455.
pub async fn handler(
    state: web::Data<AppState>,
    query: web::Query<StreamQuery>,
    req: HttpRequest,
    body: web::Payload,
) -> actix_web::Result<impl Responder> {
    // Clamp the untrusted `batch_ms` the same way the v1 SSE handler does.
    let batch_ms = query.batch_ms.min(MAX_BATCH_MS);

    // Negotiate the wire encoding from the offered subprotocols (v2-P3).
    let (encoding, selected_subprotocol) = negotiate_encoding(&req);

    // Pre-authorize exactly the connections the middleware would have allowed on
    // a gated route: local bypass, a verified password cookie (sent on the
    // upgrade), or a header device token. This preserves every existing client
    // with ZERO change; a remote browser device-token client is NOT pre-auth and
    // must send a valid `hello`.
    let pre_authorized = {
        let config = state.config.read().await.clone();
        crate::handlers::settings::request_is_authorized(&req, &config)
    };
    let actor_host_owner =
        crate::handlers::agent::actor_snapshot::host_owner_authorized(&state, &req).await;

    let (mut response, session, msg_stream) = actix_ws::handle(&req, body)?;

    // Echo the selected subprotocol on the upgrade RESPONSE (RFC 6455). A client
    // that offered no recognized subprotocol gets none, keeping the legacy
    // handshake byte-for-byte unchanged.
    if let Some(proto) = selected_subprotocol {
        response.headers_mut().insert(
            actix_web::http::header::SEC_WEBSOCKET_PROTOCOL,
            actix_web::http::header::HeaderValue::from_static(proto),
        );
    }

    actix_web::rt::spawn(drive(
        state,
        session,
        msg_stream,
        batch_ms,
        pre_authorized,
        actor_host_owner,
        encoding,
    ));

    Ok(response)
}

/// The per-connection driver: owns the WS `session` (write) + `msg_stream`
/// (read), the shared outbound mpsc, the per-channel forwarder handles, and the
/// keepalive ping timer.
async fn drive(
    state: web::Data<AppState>,
    mut session: actix_ws::Session,
    mut msg_stream: actix_ws::MessageStream,
    batch_ms: u64,
    pre_authorized: bool,
    initial_actor_host_owner: bool,
    encoding: Encoding,
) {
    // Per-channel outbound (RFC §10-Q3): every subscribed channel owns its OWN
    // bounded queue. `forwarders` keeps the task handle (for unsubscribe/teardown
    // abort) and `queues` keeps the matching receiver in a `StreamMap` the driver
    // drains with a fair (randomized-start) merge, so a burst on one channel cannot
    // head-of-line another at the socket. The two maps are keyed by the SAME
    // channel id and mutated together (see [`subscribe`] / unsubscribe / teardown).
    let mut forwarders: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
    let mut queues: StreamMap<String, ReceiverStream<OutFrame>> = StreamMap::new();
    let (sys_tx, sys_rx) = mpsc::channel::<OutFrame>(SYS_OUTBOUND_BUFFER);
    queues.insert(SYS_CHANNEL.to_string(), ReceiverStream::new(sys_rx));
    let mut ping = tokio::time::interval(ping_interval());
    ping.tick().await; // skip the immediate tick

    // Authorization state (#189). Seeded from the upgrade-time decision so local
    // / cookie / header clients are authorized immediately; everything else must
    // present a valid `hello` before any channel is served.
    let mut authorized = pre_authorized;
    let mut actor_host_owner = initial_actor_host_owner;
    // The protocol acknowledges only the first successfully authorized `hello`
    // on a socket. Later token-less/valid hellos remain harmless and a later
    // credentialed hello is still re-verified, but none duplicates `welcome`.
    let mut welcome_sent = false;
    // The unauthorized-deadline timer. Pinned + biased to fire while `!authorized`
    // and disarmed once the connection authorizes, so an unauthenticated socket
    // is closed but an authorized one runs indefinitely.
    let auth_deadline = tokio::time::sleep(auth_deadline());
    tokio::pin!(auth_deadline);

    loop {
        tokio::select! {
            // While unauthorized, close the socket once the deadline elapses. The
            // `!authorized` guard disarms this arm the moment the connection
            // authorizes (a never-completing branch is simply never selected).
            _ = &mut auth_deadline, if !authorized => {
                tracing::debug!("ws_v2: closing unauthorized connection after auth deadline");
                break;
            }
            // Drain the per-channel queues to the WS with a fair merge. The
            // `StreamMap` randomizes its poll start each call, so no single channel's
            // queue is favored — a bursting channel cannot starve another at the
            // socket. `(channel, frame)` is yielded; only the frame goes on the
            // wire. The frame is ALREADY encoded per the connection's `Encoding`
            // (the forwarder did the encode), so the driver only picks the WS frame
            // type: `session.text` for a JSON `Text`, `session.binary` for a
            // MessagePack `Binary`. If the write fails the peer is gone — break and
            // tear down.
            Some((_ch, frame)) = queues.next() => {
                let write = match frame {
                    OutFrame::Text(s) => session.text(s).await,
                    OutFrame::Binary(b) => session.binary(b).await,
                };
                if write.is_err() {
                    break;
                }
            }
            // Keepalive. Liveness is write-driven (a dead peer surfaces as a
            // failed `ping`/`text` write); we do NOT track Pong arrivals or run a
            // pong timeout — same one-directional keepalive contract as the v1 SSE
            // stream.
            //
            // TWO frames go out per tick (#533):
            // - a protocol-level ping — the server-side write probe (unchanged);
            // - an app-level `{ch:"sys", control:{type:"keepalive"}}` DATA frame —
            //   browsers never expose protocol pings to JS, so without a data
            //   frame a client on a half-open socket (sleep/wake, NAT idle
            //   eviction) has NO observable liveness signal and sits "open"
            //   forever after the server tears down. The sys frame is what the
            //   lotus watchdog keys on to force a reconnect. Old clients ignore
            //   the unknown `sys` channel, so this is backward-compatible.
            _ = ping.tick() => {
                if session.ping(b"").await.is_err() {
                    break;
                }
                // Only an AUTHORIZED connection gets the data frame: an
                // unauthenticated socket is served nothing (same posture as
                // channel data) and is closed by the auth deadline anyway.
                if authorized {
                    if let Some(frame) = sys_keepalive_envelope().encode(encoding) {
                        let write = match frame {
                            OutFrame::Text(s) => session.text(s).await,
                            OutFrame::Binary(b) => session.binary(b).await,
                        };
                        if write.is_err() {
                            break;
                        }
                    }
                }
            }
            // Client frames. In JSON mode the client sends TEXT frames; in msgpack
            // mode it sends BINARY frames. A frame carrying the inbound bytes for the
            // ACTIVE encoding is decoded + dispatched; a frame of the other kind is
            // ignored (a Binary frame in JSON mode, a Text frame in msgpack mode),
            // exactly as a malformed frame is — it never tears down the connection.
            msg = msg_stream.next() => {
                match msg {
                    // The inbound frame type that matches the active encoding.
                    Some(Ok(Message::Text(text))) if encoding == Encoding::Json => {
                        let outcome = handle_client_bytes(ClientDispatchContext {
                            state: &state,
                            forwarders: &mut forwarders,
                            queues: &mut queues,
                            sys_tx: &sys_tx,
                            batch_ms,
                            encoding,
                            authorized: &mut authorized,
                            actor_host_owner: &mut actor_host_owner,
                            welcome_sent,
                        }, text.as_bytes())
                        .await;
                        match outcome {
                            ClientFrameOutcome::Continue => {}
                            ClientFrameOutcome::Close => break,
                            ClientFrameOutcome::WriteWelcome(frame) => {
                                let write = match frame {
                                    OutFrame::Text(s) => session.text(s).await,
                                    OutFrame::Binary(b) => session.binary(b).await,
                                };
                                if write.is_err() {
                                    break;
                                }
                                welcome_sent = true;
                            }
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) if encoding == Encoding::Msgpack => {
                        let outcome = handle_client_bytes(ClientDispatchContext {
                            state: &state,
                            forwarders: &mut forwarders,
                            queues: &mut queues,
                            sys_tx: &sys_tx,
                            batch_ms,
                            encoding,
                            authorized: &mut authorized,
                            actor_host_owner: &mut actor_host_owner,
                            welcome_sent,
                        }, &bytes)
                        .await;
                        match outcome {
                            ClientFrameOutcome::Continue => {}
                            ClientFrameOutcome::Close => break,
                            ClientFrameOutcome::WriteWelcome(frame) => {
                                let write = match frame {
                                    OutFrame::Text(s) => session.text(s).await,
                                    OutFrame::Binary(b) => session.binary(b).await,
                                };
                                if write.is_err() {
                                    break;
                                }
                                welcome_sent = true;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(bytes))) => {
                        if session.pong(&bytes).await.is_err() {
                            break;
                        }
                    }
                    // A frame of the WRONG kind for the active encoding (a Binary
                    // frame in JSON mode / a Text frame in msgpack mode), plus Pong /
                    // Continuation / Nop: ignore, never disconnect.
                    Some(Ok(Message::Text(_)))
                    | Some(Ok(Message::Binary(_)))
                    | Some(Ok(Message::Pong(_)))
                    | Some(Ok(Message::Continuation(_)))
                    | Some(Ok(Message::Nop)) => {}
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(e)) => {
                        tracing::debug!("ws_v2: message stream error: {e}");
                        break;
                    }
                }
            }
            else => break,
        }
    }

    // Clean teardown: abort every forwarder so no orphaned broadcast reader
    // survives the connection, and drop every per-channel queue (clearing the
    // `StreamMap` drops each receiver).
    for (_ch, handle) in forwarders.drain() {
        handle.abort();
    }
    queues.clear();
    let _ = session.close(None).await;
}

/// Mutable connection state shared by the decode and dispatch steps.
struct ClientDispatchContext<'a> {
    state: &'a web::Data<AppState>,
    forwarders: &'a mut HashMap<String, tokio::task::JoinHandle<()>>,
    queues: &'a mut StreamMap<String, ReceiverStream<OutFrame>>,
    sys_tx: &'a mpsc::Sender<OutFrame>,
    batch_ms: u64,
    encoding: Encoding,
    authorized: &'a mut bool,
    actor_host_owner: &'a mut bool,
    /// Whether this socket has already completed its one successful welcome
    /// write. Passed by value so only the sole socket writer marks it after the
    /// direct write succeeds.
    welcome_sent: bool,
}

/// The result of processing one client frame.
///
/// `WriteWelcome` is intentionally distinct from the best-effort `sys` queue:
/// the driver owns the only WebSocket writer and writes this frame immediately,
/// before polling another client frame or any newly-created subscription queue.
#[derive(Debug, PartialEq)]
enum ClientFrameOutcome {
    Continue,
    Close,
    WriteWelcome(OutFrame),
}

fn acknowledge_hello(encoding: Encoding, welcome_sent: bool) -> ClientFrameOutcome {
    if welcome_sent {
        return ClientFrameOutcome::Continue;
    }

    match welcome_frame(encoding) {
        Some(frame) => ClientFrameOutcome::WriteWelcome(frame),
        None => {
            tracing::error!("ws_v2: failed to encode hello acknowledgement; closing");
            ClientFrameOutcome::Close
        }
    }
}

/// Decode one inbound frame's bytes per the connection's [`Encoding`] (serde_json
/// for `Json`, rmp-serde for `Msgpack`) and dispatch the resulting [`ClientFrame`].
/// A malformed body logs and is ignored — it NEVER tears down the connection, in
/// EITHER encoding (the msgpack decode error is treated exactly like a malformed
/// JSON text frame).
///
/// This is the thin decode step in front of [`handle_client_frame`]; the dispatch
/// and auth logic is encoding-agnostic (the SAME `ClientFrame` flows through both
/// paths), so the JSON behavior is byte-for-byte unchanged.
///
/// Returns a direct-write action for the first authorized `hello`, a close
/// action for an invalid credential, or `Continue` for all other frames.
async fn handle_client_bytes(
    context: ClientDispatchContext<'_>,
    bytes: &[u8],
) -> ClientFrameOutcome {
    let frame: ClientFrame = match decode_client_frame(context.encoding, bytes) {
        Ok(f) => f,
        Err(e) => {
            tracing::debug!("ws_v2: ignoring malformed client frame: {e}");
            return ClientFrameOutcome::Continue;
        }
    };
    handle_client_frame(context, frame).await
}

/// Dispatch one decoded client frame. A malformed/unknown frame logs and is
/// ignored — it never tears down the connection.
///
/// `authorized` is the per-connection auth state (#189). While it is `false` the
/// ONLY frame that does anything is a `hello` carrying a VALID device token (it
/// flips `authorized` to `true`); EVERY other frame — including a
/// `subscribe`/`unsubscribe`/`stop` — is IGNORED, so a remote unauthenticated
/// connection gets NO channel data and cancels nothing. The driver's deadline
/// closes a socket that never authorizes.
///
/// The first authorized `hello` returns [`ClientFrameOutcome::WriteWelcome`].
/// The driver performs that write directly and fail-closed; it never traverses
/// the best-effort system queue.
async fn handle_client_frame(
    context: ClientDispatchContext<'_>,
    frame: ClientFrame,
) -> ClientFrameOutcome {
    let ClientDispatchContext {
        state,
        forwarders,
        queues,
        sys_tx,
        batch_ms,
        encoding,
        authorized,
        actor_host_owner,
        welcome_sent,
    } = context;

    // Auth gate (#189). Until the connection is authorized, no frame may serve a
    // channel or cancel a session — the only frame that can change anything is a
    // `hello` that carries a verifiable device credential.
    match apply_auth_gate(state, &frame, authorized).await {
        GateOutcome::Handled => return ClientFrameOutcome::Continue,
        GateOutcome::Close => return ClientFrameOutcome::Close,
        GateOutcome::AcknowledgeHello => {
            *actor_host_owner = true;
            return acknowledge_hello(encoding, welcome_sent);
        }
        GateOutcome::Dispatch => {}
    }

    // Like all server data, heartbeat acknowledgements are emitted only after
    // authorization. They carry no channel envelope but share the connection's
    // reserved sys queue and single socket writer.
    if frame == ClientFrame::Ping {
        // Drop-on-full is deliberate. The next client heartbeat retries, and
        // the read loop must never wait behind a slow socket writer.
        try_enqueue_sys(sys_tx, pong_frame(encoding));
        return ClientFrameOutcome::Continue;
    }

    // Authorized path: full dispatch.
    match frame {
        ClientFrame::Hello { device_id, token } => {
            // Already authorized. A credentialed hello re-verifies as identity
            // binding; an invalid one still closes. A token-less hello on an
            // already-authorized connection is a harmless no-op.
            match (device_id, token) {
                (Some(device_id), Some(token)) => {
                    let config = state.config.read().await.clone();
                    if crate::handlers::settings::verify_device_token(&config, &device_id, &token) {
                        *actor_host_owner = true;
                        // Neither the credential nor its device identity belongs in logs.
                        tracing::debug!("ws_v2: hello credential verified");
                    } else {
                        tracing::warn!(
                            "ws_v2: hello rejected — invalid device credential; closing"
                        );
                        return ClientFrameOutcome::Close;
                    }
                }
                _ => {
                    tracing::debug!("ws_v2: token-less hello on authorized connection (no-op)");
                }
            }
            return acknowledge_hello(encoding, welcome_sent);
        }
        ClientFrame::Subscribe {
            ch,
            since,
            actor_resume,
        } => {
            subscribe_with_actor_resume(
                state,
                forwarders,
                queues,
                batch_ms,
                encoding,
                &ch,
                since,
                actor_resume,
                *actor_host_owner,
            )
            .await;
        }
        ClientFrame::SubscribeTree { ch, cursor } => {
            subscribe_tree(
                state,
                forwarders,
                queues,
                encoding,
                &ch,
                cursor,
                *actor_host_owner,
            )
            .await;
        }
        ClientFrame::Unsubscribe { ch } => {
            if let Some(handle) = forwarders.remove(&ch) {
                handle.abort();
                // Drop this channel's queue too: removing it from the StreamMap
                // drops the receiver so the (now-aborted) forwarder's sender is
                // dead and no stale frame can leak onto the socket.
                queues.remove(&ch);
                tracing::debug!("ws_v2: unsubscribed {ch}");
            }
        }
        ClientFrame::Stop { session_id } => {
            let cancelled = cancel_session(state, &session_id).await;
            tracing::debug!("ws_v2: stop {session_id} -> cancelled={cancelled}");
        }
        ClientFrame::Ping => unreachable!("authorized ping handled above"),
        ClientFrame::Unknown => {
            tracing::debug!("ws_v2: ignoring unknown client frame type");
        }
    }
    ClientFrameOutcome::Continue
}

/// Subscribe to a channel, replacing any existing forwarder for the same `ch`
/// (a re-subscribe with a new cursor aborts the old one first, so there is never
/// a duplicate reader on one channel).
#[cfg(test)]
async fn subscribe(
    state: &web::Data<AppState>,
    forwarders: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    queues: &mut StreamMap<String, ReceiverStream<OutFrame>>,
    batch_ms: u64,
    encoding: Encoding,
    ch: &str,
    since: Option<u64>,
    actor_host_owner: bool,
) {
    subscribe_with_actor_resume(
        state,
        forwarders,
        queues,
        batch_ms,
        encoding,
        ch,
        since,
        None,
        actor_host_owner,
    )
    .await;
}

async fn subscribe_with_actor_resume(
    state: &web::Data<AppState>,
    forwarders: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    queues: &mut StreamMap<String, ReceiverStream<OutFrame>>,
    batch_ms: u64,
    encoding: Encoding,
    ch: &str,
    since: Option<u64>,
    actor_resume: Option<ActorResumeRequest>,
    actor_host_owner: bool,
) {
    let Some(channel) = Channel::parse(ch) else {
        tracing::debug!("ws_v2: ignoring subscribe to unknown channel {ch}");
        return;
    };

    // Reject malformed or out-of-domain observation proof before replacing
    // any existing subscription. This input grants no Actor scope.
    if actor_resume.is_some() && !matches!(&channel, Channel::Actor(_)) {
        return;
    }
    let resume_epoch = match actor_resume.as_ref().and_then(|value| value.epoch.as_ref()) {
        None => None,
        Some(value) if value.len() == 36 => match uuid::Uuid::parse_str(value) {
            Ok(epoch) => Some(epoch),
            Err(_) => return,
        },
        Some(_) => return,
    };

    // Replace any prior forwarder for this exact channel id, dropping its queue
    // (a re-subscribe with a new cursor must not leave the old queue behind).
    if let Some(old) = forwarders.remove(ch) {
        old.abort();
    }
    queues.remove(ch);

    // This channel's OWN bounded outbound queue (RFC §10-Q3). The forwarder owns
    // the sender; the driver drains the receiver via the fair `StreamMap` merge.
    // Carries already-encoded [`OutFrame`]s (Text/Binary per the connection's
    // `Encoding`).
    let activity = matches!(channel, Channel::Activity(_));
    // Activity snapshots supersede each other. Do not queue a history of renders.
    let capacity = if activity { 1 } else { OUTBOUND_BUFFER };
    let (out_tx, out_rx) = mpsc::channel::<OutFrame>(capacity);
    let out_tx: OutboundTx = out_tx;

    let handle = match channel {
        Channel::Feed => {
            // Subscribe FIRST so events written during journal replay are buffered
            // in the ring and delivered in the live phase (no gap) — exactly the
            // v1 SSE handoff discipline.
            let receiver = state.account_sink.subscribe();
            let latest_at_start = state.account_sink.latest_seq();
            let events_dir = state.account_sink.events_dir().to_path_buf();
            let since = since.unwrap_or(0);
            spawn_feed_forwarder(
                out_tx,
                encoding,
                receiver,
                events_dir,
                since,
                latest_at_start,
            )
        }
        Channel::Agent(_) if ch.starts_with(crate::handlers::agent::side_chat::CHANNEL_PREFIX) => {
            let source_id =
                ch[crate::handlers::agent::side_chat::CHANNEL_PREFIX.len()..].to_owned();
            if state
                .session_store
                .get_index_entry(&source_id)
                .await
                .is_none()
            {
                return;
            }
            forwarders::spawn_side_chat_forwarder(state, source_id, out_tx, encoding, ch.to_owned())
        }
        Channel::Agent(sid) if state.local_chats.contains(&sid).await => {
            forwarders::spawn_local_chat_forwarder(
                state.clone(),
                sid,
                out_tx,
                encoding,
                ch.to_owned(),
                actor_host_owner,
            )
        }
        Channel::Agent(sid) => {
            // The session must exist; otherwise ignore (parity with the v1
            // events handler's 404, but here we just skip the subscribe).
            if state.session_store.get_index_entry(&sid).await.is_none() {
                tracing::debug!("ws_v2: ignoring subscribe to unknown session {sid}");
                return;
            }

            let (sender, receiver, runner_snapshot) =
                crate::handlers::agent::events::subscribe_with_runner_snapshot(
                    state.get_ref(),
                    &sid,
                )
                .await;
            // Keep the notification relay running for this session (parity with
            // the v1 events handler).
            state.ensure_notification_relay(&sid, sender.clone());
            let budget_event_to_replay = runner_snapshot
                .as_ref()
                .and_then(|runner| runner.last_budget_event.clone());
            let critical_events_to_replay: Vec<_> = runner_snapshot
                .as_ref()
                .map(|runner| {
                    runner
                        .running_execution_started()
                        .into_iter()
                        .chain(&runner.last_critical_events)
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();

            // The initial snapshot only selects a terminal-replay candidate.
            // The forwarder revalidates canonical Inbox/Main and live ownership
            // under the native Chat persistence guard immediately before enqueue.
            // If admission changed, it keeps this same receiver and tails live.
            let runner_status = runner_snapshot.as_ref().map(|runner| runner.status.clone());
            let replay_terminal = can_attempt_terminal_replay(runner_status.as_ref(), &receiver);

            spawn_agent_forwarder(
                state.clone(),
                sid.clone(),
                out_tx,
                encoding,
                ch.to_string(),
                receiver,
                budget_event_to_replay,
                critical_events_to_replay,
                batch_ms,
                replay_terminal,
            )
        }
        Channel::Actor(actor_id) | Channel::Activity(actor_id) => {
            if !actor_host_owner {
                return;
            }
            // Index metadata only selects a root. The bounded snapshot reader
            // proves the full root/child lineage before this channel is opened.
            let Some(index) = state.session_store.get_index_entry(&actor_id).await else {
                return;
            };
            let root_id = if index.root_session_id.is_empty() {
                actor_id.as_str()
            } else {
                index.root_session_id.as_str()
            };
            let Ok(snapshot) = state
                .session_store
                .actor_subtree_snapshot(
                    ActorSnapshotPrincipal::host_owner(),
                    root_id,
                    &actor_id,
                    ActorSnapshotLimits::host_inspector(),
                )
                .await
            else {
                return;
            };
            if activity {
                let Some(node) = snapshot
                    .nodes
                    .iter()
                    .find(|node| node.actor_id == actor_id && node.root_actor_id == root_id)
                else {
                    return;
                };
                let Some(handle) =
                    activity::spawn(&state.actor_event_hub, node, ch, encoding, out_tx)
                else {
                    return;
                };
                return finish_subscribe(forwarders, queues, ch, out_rx, handle, None);
            }
            let subscription = if actor_resume.is_some() {
                state
                    .actor_event_hub
                    .subscribe_resumable(&actor_id, since, resume_epoch)
            } else {
                state.actor_event_hub.subscribe(&actor_id, since)
            };
            let Some(subscription) = subscription else {
                return;
            };
            spawn_actor_forwarder(out_tx, encoding, ch.to_string(), subscription, since)
        }
        Channel::Tree(_) => return, // opaque cursors use subscribe_tree
        Channel::Message(sid) => {
            if state.session_store.get_index_entry(&sid).await.is_none() {
                tracing::debug!("ws_v2: ignoring message subscribe to unknown session {sid}");
                return;
            }
            // Subscribe to generation signals before the safe replay snapshot is
            // read. Events produced during setup remain buffered, while the
            // message forwarder serializes only the independent safe stream.
            let (sender, generation_receiver, _runner_snapshot) =
                crate::handlers::agent::events::subscribe_with_runner_snapshot(
                    state.get_ref(),
                    &sid,
                )
                .await;
            state.ensure_notification_relay(&sid, sender);
            spawn_message_forwarder(
                state.clone(),
                sid,
                out_tx,
                encoding,
                ch.to_string(),
                generation_receiver,
            )
        }
    };
    finish_subscribe(forwarders, queues, ch, out_rx, handle, since);
}

async fn subscribe_tree(
    state: &web::Data<AppState>,
    forwarders: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    queues: &mut StreamMap<String, ReceiverStream<OutFrame>>,
    encoding: Encoding,
    ch: &str,
    cursor: Option<String>,
    actor_host_owner: bool,
) {
    let Some(Channel::Tree(root_id)) = Channel::parse(ch) else {
        return;
    };
    if !actor_host_owner || cursor.as_ref().is_some_and(|cursor| cursor.len() > 128) {
        return;
    }
    if let Some(old) = forwarders.remove(ch) {
        old.abort();
    }
    queues.remove(ch);
    // The Host diagnostic projection retains independent Main/Root proofs even
    // when runtime observations are explicitly unavailable. This channel only
    // announces an opaque snapshot cursor; it grants no runtime authority.
    if state
        .session_store
        .actor_subtree_snapshot_v2(
            ActorSnapshotPrincipal::host_owner(),
            &root_id,
            &root_id,
            ActorSnapshotLimits::host_inspector(),
        )
        .await
        .is_err()
    {
        return;
    }
    let (out_tx, out_rx) = mpsc::channel::<OutFrame>(OUTBOUND_BUFFER);
    let handle = spawn_actor_tree_forwarder(
        out_tx,
        encoding,
        ch.to_string(),
        state.clone(),
        root_id,
        cursor,
    );
    finish_subscribe(forwarders, queues, ch, out_rx, handle, None);
}

fn can_attempt_terminal_replay(
    runner_status: Option<&crate::app_state::AgentStatus>,
    receiver: &tokio::sync::broadcast::Receiver<bamboo_agent_core::AgentEvent>,
) -> bool {
    matches!(
        runner_status,
        None | Some(crate::app_state::AgentStatus::Completed)
            | Some(crate::app_state::AgentStatus::Cancelled)
            | Some(crate::app_state::AgentStatus::Error(_))
    ) && receiver.is_empty()
}

fn finish_subscribe(
    forwarders: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    queues: &mut StreamMap<String, ReceiverStream<OutFrame>>,
    ch: &str,
    out_rx: mpsc::Receiver<OutFrame>,
    handle: tokio::task::JoinHandle<()>,
    since: Option<u64>,
) {
    forwarders.insert(ch.to_string(), handle);
    // Register this channel's queue receiver into the fair-merge drain. Keyed by
    // the SAME channel id as `forwarders`, so unsubscribe/teardown drops both.
    queues.insert(ch.to_string(), ReceiverStream::new(out_rx));
    tracing::debug!("ws_v2: subscribed {ch} (since={since:?})");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_state::AppState;
    use bamboo_config::{AccessControlConfig, DeviceCredential};
    use tempfile::tempdir;

    fn hello(device_id: Option<&str>, token: Option<&str>) -> ClientFrame {
        ClientFrame::Hello {
            device_id: device_id.map(str::to_string),
            token: token.map(str::to_string),
        }
    }

    #[test]
    fn sys_queue_is_best_effort_and_drops_when_full() {
        let (tx, mut rx) = mpsc::channel(SYS_OUTBOUND_BUFFER);
        let first = OutFrame::Text("first".into());
        try_enqueue_sys(&tx, Some(first.clone()));
        // Must return immediately and leave the already-queued frame intact.
        try_enqueue_sys(&tx, Some(OutFrame::Text("newer".into())));
        assert_eq!(rx.try_recv().unwrap(), first);
        assert!(rx.try_recv().is_err());
    }

    // ── Subprotocol negotiation (v2-P3) ───────────────────────────────────────

    fn negotiate_for(header: Option<&str>) -> (Encoding, Option<&'static str>) {
        let mut req = actix_web::test::TestRequest::default();
        if let Some(h) = header {
            req = req.insert_header((actix_web::http::header::SEC_WEBSOCKET_PROTOCOL, h));
        }
        negotiate_encoding(&req.to_http_request())
    }

    #[test]
    fn negotiate_encoding_branches() {
        // No header / empty → JSON default, NO echo (unchanged for old clients).
        assert_eq!(negotiate_for(None), (Encoding::Json, None));
        assert_eq!(negotiate_for(Some("")), (Encoding::Json, None));
        // Explicit JSON subprotocol → JSON, echo it.
        assert_eq!(
            negotiate_for(Some("bamboo.v2")),
            (Encoding::Json, Some(SUBPROTOCOL_JSON))
        );
        // Msgpack offered → Msgpack, echo it.
        assert_eq!(
            negotiate_for(Some("bamboo.v2.msgpack")),
            (Encoding::Msgpack, Some(SUBPROTOCOL_MSGPACK))
        );
        // Multi-offer: msgpack preferred regardless of order, and whitespace is trimmed.
        assert_eq!(
            negotiate_for(Some("bamboo.v2.msgpack, bamboo.v2")),
            (Encoding::Msgpack, Some(SUBPROTOCOL_MSGPACK))
        );
        assert_eq!(
            negotiate_for(Some("  bamboo.v2 ,  bamboo.v2.msgpack ")),
            (Encoding::Msgpack, Some(SUBPROTOCOL_MSGPACK))
        );
        // Unknown-only offer → JSON, and NO bogus echo (echoing a non-offered
        // subprotocol would violate RFC 6455).
        assert_eq!(
            negotiate_for(Some("some.other.proto")),
            (Encoding::Json, None)
        );
    }

    // ── Pure classification (no AppState) ─────────────────────────────────────

    #[test]
    fn classify_unauthorized_frame_actions() {
        // A credentialed hello is the only authorize candidate.
        assert_eq!(
            UnauthorizedAction::classify(&hello(Some("d"), Some("t"))),
            UnauthorizedAction::VerifyHello
        );
        // A token-less hello (any missing field) is a no-op, never an authorizer.
        assert_eq!(
            UnauthorizedAction::classify(&hello(None, None)),
            UnauthorizedAction::TokenlessHelloNoop
        );
        assert_eq!(
            UnauthorizedAction::classify(&hello(Some("d"), None)),
            UnauthorizedAction::TokenlessHelloNoop
        );
        assert_eq!(
            UnauthorizedAction::classify(&hello(None, Some("t"))),
            UnauthorizedAction::TokenlessHelloNoop
        );
        // Every channel-touching / control frame is IGNORED while unauthorized.
        assert_eq!(
            UnauthorizedAction::classify(&ClientFrame::Subscribe {
                ch: "feed".into(),
                since: None,
                actor_resume: None,
            }),
            UnauthorizedAction::Ignore
        );
        assert_eq!(
            UnauthorizedAction::classify(&ClientFrame::Unsubscribe { ch: "feed".into() }),
            UnauthorizedAction::Ignore
        );
        assert_eq!(
            UnauthorizedAction::classify(&ClientFrame::Stop {
                session_id: "s".into()
            }),
            UnauthorizedAction::Ignore
        );
        assert_eq!(
            UnauthorizedAction::classify(&ClientFrame::Ping),
            UnauthorizedAction::Ignore
        );
        assert_eq!(
            UnauthorizedAction::classify(&ClientFrame::Unknown),
            UnauthorizedAction::Ignore
        );
    }

    // ── AppState-aware gate (no live Session) ─────────────────────────────────

    async fn app_state_with_device() -> (web::Data<AppState>, DeviceCredential, String) {
        let dir = tempdir().unwrap();
        let state = web::Data::new(AppState::new(dir.path().to_path_buf()).await.unwrap());
        let (cred, token) = crate::handlers::settings::issue_device_token("test-device");
        {
            let mut config = state.config.write().await;
            config.access_control = Some(AccessControlConfig {
                password_enabled: false,
                repair_required: false,
                password_hash: None,
                password_salt: None,
                password_credential_ref: None,
                password_configured: false,
                updated_at: None,
                devices: vec![cred.clone()],
            });
        }
        (state, cred, token)
    }

    #[actix_web::test]
    async fn subscribe_while_unauthorized_is_ignored_and_stays_unauthorized() {
        let (state, _cred, _token) = app_state_with_device().await;
        let mut authorized = false;
        let frame = ClientFrame::Subscribe {
            ch: "feed".into(),
            since: None,
            actor_resume: None,
        };
        let outcome = apply_auth_gate(&state, &frame, &mut authorized).await;
        // The driver keeps the socket open but does NOT dispatch (no forwarder).
        assert_eq!(outcome, GateOutcome::Handled);
        assert!(!authorized, "a subscribe must never authorize a connection");
    }

    #[actix_web::test]
    async fn stop_while_unauthorized_is_ignored() {
        let (state, _cred, _token) = app_state_with_device().await;
        let mut authorized = false;
        let frame = ClientFrame::Stop {
            session_id: "sess".into(),
        };
        let outcome = apply_auth_gate(&state, &frame, &mut authorized).await;
        assert_eq!(outcome, GateOutcome::Handled);
        assert!(!authorized);
    }

    #[actix_web::test]
    async fn valid_hello_authorizes_and_requests_acknowledgement() {
        let (state, cred, token) = app_state_with_device().await;
        let mut authorized = false;
        let frame = hello(Some(&cred.device_id), Some(&token));
        let outcome = apply_auth_gate(&state, &frame, &mut authorized).await;
        assert_eq!(outcome, GateOutcome::AcknowledgeHello);
        assert!(authorized, "a valid hello must authorize the connection");
    }

    #[actix_web::test]
    async fn invalid_hello_closes_and_does_not_authorize() {
        let (state, cred, _token) = app_state_with_device().await;
        let mut authorized = false;
        let frame = hello(Some(&cred.device_id), Some("bd1_wrongwrongwrong"));
        let outcome = apply_auth_gate(&state, &frame, &mut authorized).await;
        assert_eq!(outcome, GateOutcome::Close);
        assert!(!authorized, "an invalid hello must never authorize");
    }

    #[actix_web::test]
    async fn tokenless_hello_does_not_authorize_unauthorized_connection() {
        let (state, _cred, _token) = app_state_with_device().await;
        let mut authorized = false;
        let frame = hello(None, None);
        let outcome = apply_auth_gate(&state, &frame, &mut authorized).await;
        assert_eq!(outcome, GateOutcome::Handled);
        assert!(
            !authorized,
            "a token-less hello must NEVER authorize a non-pre-authorized connection"
        );
    }

    #[actix_web::test]
    async fn pre_authorized_connection_dispatches_subscribe() {
        let (state, _cred, _token) = app_state_with_device().await;
        // Pre-authorized (local / cookie / header equivalent): the gate passes
        // every frame straight through to channel dispatch.
        let mut authorized = true;
        let frame = ClientFrame::Subscribe {
            ch: "feed".into(),
            since: None,
            actor_resume: None,
        };
        let outcome = apply_auth_gate(&state, &frame, &mut authorized).await;
        assert_eq!(outcome, GateOutcome::Dispatch);
        assert!(authorized);
    }

    #[actix_web::test]
    async fn ping_is_ignored_before_auth_and_enqueued_after_auth() {
        let (state, _cred, _token) = app_state_with_device().await;
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        let (sys_tx, mut sys_rx) = mpsc::channel(SYS_OUTBOUND_BUFFER);

        let mut authorized = false;
        let mut actor_host_owner = false;
        assert_eq!(
            handle_client_frame(
                ClientDispatchContext {
                    state: &state,
                    forwarders: &mut forwarders,
                    queues: &mut queues,
                    sys_tx: &sys_tx,
                    batch_ms: 0,
                    encoding: Encoding::Json,
                    authorized: &mut authorized,
                    actor_host_owner: &mut actor_host_owner,
                    welcome_sent: false,
                },
                ClientFrame::Ping,
            )
            .await,
            ClientFrameOutcome::Continue
        );
        assert!(
            sys_rx.try_recv().is_err(),
            "unauthorized ping must be silent"
        );

        authorized = true;
        assert_eq!(
            handle_client_frame(
                ClientDispatchContext {
                    state: &state,
                    forwarders: &mut forwarders,
                    queues: &mut queues,
                    sys_tx: &sys_tx,
                    batch_ms: 0,
                    encoding: Encoding::Json,
                    authorized: &mut authorized,
                    actor_host_owner: &mut actor_host_owner,
                    welcome_sent: false,
                },
                ClientFrame::Ping,
            )
            .await,
            ClientFrameOutcome::Continue
        );
        assert_eq!(
            sys_rx.try_recv().unwrap(),
            OutFrame::Text(r#"{"type":"pong"}"#.into())
        );
    }

    #[actix_web::test]
    async fn pre_authorized_hello_requests_one_direct_welcome_only() {
        let (state, cred, token) = app_state_with_device().await;
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        let (sys_tx, mut sys_rx) = mpsc::channel(SYS_OUTBOUND_BUFFER);
        let mut authorized = true;
        let mut actor_host_owner = false;

        let first = handle_client_frame(
            ClientDispatchContext {
                state: &state,
                forwarders: &mut forwarders,
                queues: &mut queues,
                sys_tx: &sys_tx,
                batch_ms: 0,
                encoding: Encoding::Json,
                authorized: &mut authorized,
                actor_host_owner: &mut actor_host_owner,
                welcome_sent: false,
            },
            hello(None, None),
        )
        .await;
        assert_eq!(
            first,
            ClientFrameOutcome::WriteWelcome(OutFrame::Text(r#"{"type":"welcome"}"#.to_string())),
            "the first accepted hello must bypass the best-effort sys queue"
        );
        assert!(
            sys_rx.try_recv().is_err(),
            "welcome must never enter the best-effort sys queue"
        );

        let duplicate = handle_client_frame(
            ClientDispatchContext {
                state: &state,
                forwarders: &mut forwarders,
                queues: &mut queues,
                sys_tx: &sys_tx,
                batch_ms: 0,
                encoding: Encoding::Json,
                authorized: &mut authorized,
                actor_host_owner: &mut actor_host_owner,
                welcome_sent: true,
            },
            hello(None, None),
        )
        .await;
        assert_eq!(
            duplicate,
            ClientFrameOutcome::Continue,
            "later accepted hellos must not duplicate welcome on one socket"
        );

        let valid_rebind = handle_client_frame(
            ClientDispatchContext {
                state: &state,
                forwarders: &mut forwarders,
                queues: &mut queues,
                sys_tx: &sys_tx,
                batch_ms: 0,
                encoding: Encoding::Json,
                authorized: &mut authorized,
                actor_host_owner: &mut actor_host_owner,
                welcome_sent: true,
            },
            hello(Some(&cred.device_id), Some(&token)),
        )
        .await;
        assert_eq!(
            valid_rebind,
            ClientFrameOutcome::Continue,
            "a later valid credential must be reverified without duplicating welcome"
        );

        let invalid_rebind = handle_client_frame(
            ClientDispatchContext {
                state: &state,
                forwarders: &mut forwarders,
                queues: &mut queues,
                sys_tx: &sys_tx,
                batch_ms: 0,
                encoding: Encoding::Json,
                authorized: &mut authorized,
                actor_host_owner: &mut actor_host_owner,
                welcome_sent: true,
            },
            hello(Some(&cred.device_id), Some("bd1_wrongwrongwrong")),
        )
        .await;
        assert_eq!(
            invalid_rebind,
            ClientFrameOutcome::Close,
            "deduplication must not bypass later credential verification"
        );
    }

    #[actix_web::test]
    async fn client_cannot_subscribe_or_unsubscribe_reserved_sys_queue() {
        let (state, _cred, _token) = app_state_with_device().await;
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        let (sys_tx, sys_rx) = mpsc::channel(SYS_OUTBOUND_BUFFER);
        queues.insert(SYS_CHANNEL.to_string(), ReceiverStream::new(sys_rx));
        let mut authorized = true;
        let mut actor_host_owner = false;

        for frame in [
            ClientFrame::Subscribe {
                ch: SYS_CHANNEL.into(),
                since: None,
                actor_resume: None,
            },
            ClientFrame::Unsubscribe {
                ch: SYS_CHANNEL.into(),
            },
        ] {
            assert_eq!(
                handle_client_frame(
                    ClientDispatchContext {
                        state: &state,
                        forwarders: &mut forwarders,
                        queues: &mut queues,
                        sys_tx: &sys_tx,
                        batch_ms: 0,
                        encoding: Encoding::Json,
                        authorized: &mut authorized,
                        actor_host_owner: &mut actor_host_owner,
                        welcome_sent: false,
                    },
                    frame,
                )
                .await,
                ClientFrameOutcome::Continue
            );
            assert!(
                queues.contains_key(SYS_CHANNEL),
                "client channel operations must not remove reserved sys queue"
            );
        }

        try_enqueue_sys(&sys_tx, pong_frame(Encoding::Json));
        let (channel, frame) = queues.next().await.expect("sys queue remains drainable");
        assert_eq!(channel, SYS_CHANNEL);
        assert_eq!(frame, OutFrame::Text(r#"{"type":"pong"}"#.into()));
    }

    #[test]
    fn queued_agent_event_blocks_synthetic_terminal_replay() {
        let (tx, rx) = tokio::sync::broadcast::channel(4);
        assert!(can_attempt_terminal_replay(None, &rx));
        tx.send(bamboo_agent_core::AgentEvent::Token {
            content: "first-live-token".into(),
        })
        .expect("receiver is subscribed");
        assert!(
            !can_attempt_terminal_replay(None, &rx),
            "a queued live frame must win the race with synthetic terminal replay"
        );
    }

    #[test]
    fn pending_or_running_runner_blocks_synthetic_terminal_replay() {
        let (_tx, rx) = tokio::sync::broadcast::channel(4);
        assert!(!can_attempt_terminal_replay(
            Some(&crate::app_state::AgentStatus::Pending),
            &rx,
        ));
        assert!(!can_attempt_terminal_replay(
            Some(&crate::app_state::AgentStatus::Running),
            &rx,
        ));
    }

    #[actix_web::test]
    async fn agent_subscription_replays_the_published_start_before_live_output() {
        use crate::handlers::agent::execute::runtime::spawn_event_forwarder_with_root_actor;
        use bamboo_agent_core::{AgentEvent, Message, Session};
        use bamboo_engine::execution::reserve_runner_core;

        let dir = tempdir().unwrap();
        let state = web::Data::new(
            AppState::new(dir.path().canonicalize().unwrap())
                .await
                .unwrap(),
        );
        let mut session = Session::new("late-agent-subscriber", "test-model");
        session.add_message(Message::user("Run identity fixture"));
        state.storage.save_session(&session).await.unwrap();
        let sid = &session.id;
        let sender = state.get_session_event_sender(sid).await;
        let mut existing = sender.subscribe();
        reserve_runner_core(
            &state.agent_runners,
            &state.session_event_senders,
            sid,
            &sender,
        )
        .await;
        let run_id = state.agent_runners.read().await[sid].run_id.clone();
        let binding = state
            .agent
            .persistence()
            .bind_root_actor_execution(&session, &run_id)
            .await
            .unwrap()
            .expect("Root has its repository-issued execution owner");
        let (input, events) = mpsc::channel(4);
        spawn_event_forwarder_with_root_actor(
            state.clone(),
            sid.clone(),
            run_id.clone(),
            events,
            sender,
            None,
            Some(binding.owner.clone()),
        );
        let wait = std::time::Duration::from_secs(5);
        let started = tokio::time::timeout(wait, existing.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(&started, AgentEvent::ExecutionStarted { run_id: id, .. } if id == &run_id)
        );
        drop(existing);

        let ch = format!("agent.{sid}");
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        subscribe_with_actor_resume(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &ch,
            None,
            None,
            false,
        )
        .await;
        let token = AgentEvent::Token {
            content: "live".into(),
        };
        input.send(token.clone()).await.unwrap();
        for (seq, event) in [(1, started), (2, token)] {
            let (channel, OutFrame::Text(frame)) = tokio::time::timeout(wait, queues.next())
                .await
                .unwrap()
                .unwrap()
            else {
                panic!("expected an agent JSON frame");
            };
            let envelope: serde_json::Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(channel, ch);
            assert_eq!(envelope["seq"], seq);
            assert_eq!(envelope["event"], serde_json::to_value(event).unwrap());
        }
        forwarders.remove(&ch).unwrap().abort();
    }

    #[actix_web::test]
    async fn actor_resume_requires_existing_host_scope_and_does_not_start_a_runner() {
        use bamboo_agent_core::Storage;
        let dir = tempdir().unwrap();
        let state = web::Data::new(
            AppState::new(dir.path().canonicalize().unwrap())
                .await
                .unwrap(),
        );
        let session = bamboo_agent_core::Session::new("resume-root", "test-model");
        state.session_store.save_session(&session).await.unwrap();
        let ch = format!("actor.{}", session.id);
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        let opt_in = Some(ActorResumeRequest { epoch: None });
        subscribe_with_actor_resume(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &ch,
            None,
            opt_in.clone(),
            false,
        )
        .await;
        assert!(!queues.contains_key(&ch));
        subscribe_with_actor_resume(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            "actor.unknown",
            None,
            opt_in.clone(),
            true,
        )
        .await;
        assert!(queues.is_empty());
        subscribe_with_actor_resume(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &ch,
            None,
            opt_in,
            true,
        )
        .await;
        let mut observed = Vec::new();
        for _ in 0..2 {
            let (_, OutFrame::Text(raw)) =
                tokio::time::timeout(Duration::from_secs(5), queues.next())
                    .await
                    .unwrap()
                    .unwrap()
            else {
                panic!("JSON Actor frame");
            };
            observed.push(serde_json::from_str::<serde_json::Value>(&raw).unwrap());
        }
        assert_eq!(observed[0]["control"]["reason"], "initial");
        assert_eq!(observed[1]["control"]["type"], "actor_replay_complete");
        assert!(observed[1]["control"]["resumed_from"].is_null());
        let cursor = observed[1]["seq"].as_u64().unwrap();
        let epoch = observed[1]["control"]["epoch"].as_str().unwrap().to_owned();
        let prior = forwarders[&ch].id();
        subscribe_with_actor_resume(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &ch,
            Some(cursor),
            Some(ActorResumeRequest {
                epoch: Some("malformed".into()),
            }),
            true,
        )
        .await;
        assert_eq!(
            forwarders[&ch].id(),
            prior,
            "malformed proof must not replace a valid observer"
        );
        subscribe_with_actor_resume(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            "feed",
            None,
            Some(ActorResumeRequest {
                epoch: Some(epoch.clone()),
            }),
            true,
        )
        .await;
        assert_eq!(
            forwarders.len(),
            1,
            "Actor proof grants no cross-channel authority"
        );
        subscribe_with_actor_resume(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &ch,
            Some(cursor),
            Some(ActorResumeRequest { epoch: Some(epoch) }),
            true,
        )
        .await;
        let (_, OutFrame::Text(raw)) = tokio::time::timeout(Duration::from_secs(5), queues.next())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("JSON replay proof");
        };
        let resumed: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(resumed["control"]["type"], "actor_replay_complete");
        assert_eq!(resumed["control"]["resumed_from"], cursor);
        assert!(state.agent_runners.read().await.is_empty());
        for (_, handle) in forwarders {
            handle.abort();
            let _ = handle.await;
        }
    }

    #[actix_web::test]
    async fn tree_channel_uses_durable_root_cursor_and_host_authority() {
        check_tree_channel_host_authority(false).await;
    }

    #[actix_web::test]
    async fn tree_channel_keeps_host_authority_when_root_runtime_is_unavailable() {
        check_tree_channel_host_authority(true).await;
    }

    #[actix_web::test]
    async fn tree_channel_notifies_private_only_runtime_availability_crossings() {
        use bamboo_agent_core::Storage;
        let dir = tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let state = web::Data::new(AppState::new(home.clone()).await.unwrap());
        let mut root = bamboo_agent_core::Session::new("sidecar-boundary-root", "model");
        let cap = ActorSnapshotLimits::default().file_bytes;
        root.metadata
            .insert("test-private-context".into(), "x".repeat(cap + 64 * 1024));
        state.session_store.save_session(&root).await.unwrap();
        let mut before = state
            .session_store
            .actor_tree_cursor(&root.id)
            .await
            .unwrap()
            .unwrap();
        let ch = format!("tree.{}", root.id);
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        subscribe_tree(
            &state,
            &mut forwarders,
            &mut queues,
            Encoding::Json,
            &ch,
            None,
            true,
        )
        .await;
        // Read the initial control as the deterministic barrier: the forwarder
        // has observed the original cursor before the private-only write.
        let (_, OutFrame::Text(initial)) =
            tokio::time::timeout(Duration::from_secs(5), queues.next())
                .await
                .unwrap()
                .unwrap()
        else {
            panic!("expected initial JSON control")
        };
        let initial: serde_json::Value = serde_json::from_str(&initial).unwrap();
        assert_eq!(initial["control"]["reason"], "initial");
        assert_eq!(initial["control"]["cursor"], before.0);
        let other = bamboo_storage::SessionStoreV2::new(home.clone())
            .await
            .unwrap();
        for (bytes, runtime_only) in [
            (cap - 64 * 1024, false),
            (cap + 64 * 1024, true),
            (cap - 64 * 1024, true),
        ] {
            root.metadata
                .insert("test-private-context".into(), "x".repeat(bytes));
            assert_eq!(root.metadata_version, 0);
            assert_eq!(root.title, "New Session");
            if runtime_only {
                other.save_runtime_state(&root).await.unwrap();
            } else {
                other.save_session(&root).await.unwrap();
            }
            let after = state
                .session_store
                .actor_tree_cursor(&root.id)
                .await
                .unwrap()
                .unwrap();
            let (_, OutFrame::Text(control)) =
                tokio::time::timeout(Duration::from_secs(5), queues.next())
                    .await
                    .expect("private availability crossing must wake the existing subscriber")
                    .unwrap()
            else {
                panic!("expected crossing JSON control")
            };
            let control: serde_json::Value = serde_json::from_str(&control).unwrap();
            let actual =
                std::fs::metadata(home.join("sessions").join(&root.id).join("runtime.json"))
                    .unwrap()
                    .len();
            eprintln!("4495 live private-only runtime_only={runtime_only} bytes={actual} before={} after={} emitted_control={control}", before.0, after.0);
            assert_ne!(before, after);
            assert!(after.1 > before.1);
            assert_eq!(control["control"]["type"], "actor_snapshot_required");
            assert_eq!(control["control"]["reason"], "changed");
            assert_eq!(control["control"]["cursor"], after.0);
            assert_eq!(control["seq"], after.1);
            before = after;
        }
        root.metadata
            .insert("test-private-context".into(), "x".repeat(cap - 32 * 1024));
        other.save_runtime_state(&root).await.unwrap();
        assert_eq!(
            state
                .session_store
                .actor_tree_cursor(&root.id)
                .await
                .unwrap()
                .unwrap(),
            before
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(2500), queues.next())
                .await
                .is_err(),
            "same-class private changes must not become tree events"
        );
        for (_, handle) in forwarders {
            handle.abort();
            let _ = handle.await;
        }
        state.shutdown().await;
    }

    async fn check_tree_channel_host_authority(oversized: bool) {
        use bamboo_agent_core::Storage;

        let dir = tempdir().expect("temporary app data");
        let home = dir.path().canonicalize().unwrap();
        let state = web::Data::new(AppState::new(home).await.unwrap());
        let mut root = bamboo_agent_core::Session::new("ws-tree-root", "test-model");
        if oversized {
            root.metadata
                .insert("test-private-context".into(), "x".repeat(2 * 1024 * 1024));
        }
        state.session_store.save_session(&root).await.unwrap();
        let initial = state
            .session_store
            .actor_subtree_snapshot_v2(
                ActorSnapshotPrincipal::host_owner(),
                &root.id,
                &root.id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap();
        let cursor = initial.stream_cursor.clone().expect("durable cursor");
        assert_eq!(initial.nodes[0].runtime_unavailable.is_some(), oversized);
        let ch = format!("tree.{}", root.id);
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        subscribe_tree(
            &state,
            &mut forwarders,
            &mut queues,
            Encoding::Json,
            &ch,
            Some(cursor.clone()),
            false,
        )
        .await;
        assert!(!queues.contains_key(&ch));
        subscribe_tree(
            &state,
            &mut forwarders,
            &mut queues,
            Encoding::Json,
            &ch,
            Some(cursor),
            true,
        )
        .await;
        assert!(queues.contains_key(&ch));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), queues.next())
                .await
                .is_err()
        );

        // A second Store stands in for a different process sharing the same
        // durable Bamboo home. The WS process has no local Hub notification.
        let other = bamboo_storage::SessionStoreV2::new(
            state.session_store.bamboo_home_dir().to_path_buf(),
        )
        .await
        .unwrap();
        let mut changed = root.clone();
        changed.title = "remote writer".into();
        changed.metadata_version += 1;
        other.save_session(&changed).await.unwrap();
        let (received_ch, frame) = tokio::time::timeout(Duration::from_secs(5), queues.next())
            .await
            .expect("cross-process poll")
            .expect("tree channel");
        assert_eq!(received_ch, ch);
        let OutFrame::Text(raw) = frame else {
            panic!("expected JSON frame");
        };
        let body: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(body["control"]["type"], "actor_snapshot_required");
        assert_eq!(body["control"]["reason"], "changed");
        let latest = state
            .session_store
            .actor_subtree_snapshot_v2(
                ActorSnapshotPrincipal::host_owner(),
                &root.id,
                &root.id,
                ActorSnapshotLimits::default(),
            )
            .await
            .unwrap();
        assert_eq!(body["control"]["cursor"], latest.stream_cursor.unwrap());
        assert_eq!(body["seq"], 2);
        for (_, handle) in forwarders {
            handle.abort();
        }
    }

    #[actix_web::test]
    async fn expired_startup_subscribe_waits_for_locked_live_reconcile() {
        async fn next_frame(
            queues: &mut StreamMap<String, ReceiverStream<OutFrame>>,
        ) -> serde_json::Value {
            let (_, frame) = tokio::time::timeout(Duration::from_secs(2), queues.next())
                .await
                .expect("startup frame arrives")
                .expect("agent queue remains installed");
            let OutFrame::Text(frame) = frame else {
                panic!("JSON subscription must emit text frames");
            };
            serde_json::from_str(&frame).expect("startup frame JSON")
        }

        let dir = tempdir().expect("temporary app data");
        let state = web::Data::new(AppState::new(dir.path().to_path_buf()).await.unwrap());
        {
            let mut config = state.config.write().await;
            config.notifications.desktop.enabled = Some(false);
            assert!(
                crate::notify_sinks::attempted_channels(&config, false, "run_failed").is_empty()
            );
        }
        let session_id = "ws-admission-startup-race";
        let channel = format!("agent.{session_id}");
        let mut session = bamboo_agent_core::Session::new(session_id, "test-model");
        session.add_message(bamboo_agent_core::Message::user("slow startup"));
        crate::handlers::agent::events::mark_pending_turn(&mut session);
        session.metadata.insert(
            "execute.startup_handoff_at".to_string(),
            (chrono::Utc::now() - chrono::Duration::seconds(120)).to_rfc3339(),
        );
        state.save_session(&mut session).await;

        // Exercise the real WS admission function, not just the forwarder. An
        // execute owner appearing around the async terminal checks must force a
        // live subscription until the locked exact-work CAS can run.
        let startup_guard =
            crate::handlers::agent::events::begin_execute_startup(state.get_ref(), session_id);
        let mut forwarders = HashMap::new();
        let mut queues = StreamMap::new();
        subscribe(
            &state,
            &mut forwarders,
            &mut queues,
            0,
            Encoding::Json,
            &channel,
            None,
            false,
        )
        .await;

        assert!(
            tokio::time::timeout(Duration::from_millis(350), queues.next())
                .await
                .is_err(),
            "an in-flight execute owner must prevent a one-shot terminal"
        );
        drop(startup_guard);

        let terminal_event = next_frame(&mut queues).await;
        assert_eq!(terminal_event["event"]["type"], "error");
        assert!(terminal_event["event"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("was not started")));

        // This subscriber witnessed a new failure on the live broadcast.
        let notice = next_frame(&mut queues).await;
        assert_eq!(notice["event"]["type"], "notification");
        assert_eq!(notice["event"]["category"], "run_failed");
        assert_eq!(notice["event"]["session_id"], session_id);
        assert_eq!(next_frame(&mut queues).await["control"]["type"], "terminal");

        let stored = state
            .storage
            .load_session(session_id)
            .await
            .expect("load session")
            .expect("stored session");
        assert_eq!(stored.last_run_status().as_deref(), Some("error"));
        assert!(crate::handlers::agent::events::startup_work_id(&stored).is_none());

        // Reconnecting to the stored failure must not replay the notification.
        let mut replay = StreamMap::new();
        let mut reconnected = HashMap::new();
        subscribe(
            &state,
            &mut reconnected,
            &mut replay,
            0,
            Encoding::Json,
            &channel,
            None,
            false,
        )
        .await;
        assert_eq!(next_frame(&mut replay).await["event"]["type"], "error");
        assert_eq!(next_frame(&mut replay).await["control"]["type"], "terminal");
    }
}
