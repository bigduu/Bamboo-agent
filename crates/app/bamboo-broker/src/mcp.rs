//! MCP-over-broker proxy (P2): a remote/deployed worker invokes host-bound MCP
//! servers (e.g. nova — needs the screen/local creds) that physically run on the
//! orchestrator, by forwarding the tool calls over the broker.
//!
//! - Worker side: [`McpProxyExecutor`] advertises the orchestrator's proxiable
//!   MCP tools (fetched as a manifest) and forwards each call. It uses its own
//!   broker sub-connection (`<worker>#mcp`) so proxy replies don't collide with
//!   the worker's main ask mailbox.
//! - Orchestrator side: [`serve_mcp_proxy`] answers `McpRequest`s from a backend
//!   [`ToolExecutor`] (the real `McpServerManager`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use bamboo_agent_core::tools::{
    FunctionCall, ToolCall, ToolError, ToolExecutionContext, ToolExecutor, ToolResult, ToolSchema,
};
use bamboo_subagent::{AgentRef, InboxKind, InboxMessage, MsgId};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::error::{BrokerError, BrokerResult};
use crate::mux::MultiplexedClient;
use crate::BrokerTarget;

// --- supervised-reconnect tuning (issue #47) ----------------------------------

/// Initial backoff for the orchestrator-side MCP proxy supervisor. The proxy
/// connection is long-lived, so this only gates *restarts* after a drop.
const PROXY_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(500);
/// Cap for the orchestrator proxy reconnect backoff.
const PROXY_RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(30);
/// A serve run that lasts at least this long counts as "healthy": the next
/// restart resets the backoff to the floor instead of continuing to grow it,
/// so a single blip doesn't leave a large lingering backoff.
const PROXY_BACKOFF_RESET_AFTER: Duration = Duration::from_secs(10);

/// Initial backoff for the worker-side lazy reconnect.
const WORKER_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(200);
/// Cap for the worker-side lazy reconnect backoff.
const WORKER_RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(2);
/// Maximum reconnect attempts per call before surfacing a transient error. A
/// later call can try again; the executor is never permanently disabled.
const WORKER_RECONNECT_MAX_ATTEMPTS: u32 = 5;

/// Body of an `McpRequest` (worker → orchestrator).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum McpRequest {
    /// Ask which (host-bound) MCP tools the orchestrator can proxy.
    Manifest,
    /// Invoke a proxiable tool with the LLM-provided JSON arguments string.
    Call { tool: String, arguments: String },
}

/// Body of an `McpReply` (orchestrator → worker).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct McpReply {
    /// Manifest response: the proxiable tool schemas.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<Vec<ToolSchema>>,
    /// Call response: the tool result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<ProxiedResult>,
    /// Set when the request could not be served.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A proxied tool result (the wire-safe subset of `ToolResult`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxiedResult {
    pub success: bool,
    pub result: String,
}

// ---- role allowlist (issue #54) ----------------------------------------------

/// Per-role allowlist that scopes which host-bound MCP tools a worker may see
/// and call through the proxy (principle of least privilege).
///
/// The orchestrator's MCP host exposes powerful, host-bound tools (screen
/// capture, local credentials, …). Without scoping, *every* worker — regardless
/// of role — gets the orchestrator's entire MCP tool set in both its advertised
/// manifest and as a callable surface, so a hallucinating worker could invoke a
/// tool its role has no business touching. This policy lets the deployer restrict
/// each role to an explicit set of tools.
///
/// Resolution for a requesting worker's role (`AgentRef.role`):
/// - **Role with an explicit allowlist** → only the intersection of that
///   allowlist with the backend's tools is exposed; a `Call` for a tool not on
///   the allowlist is rejected (defense in depth — the manifest already hides it,
///   but a worker could still try to call it directly).
/// - **Role with no entry, or a request with no role** → all tools are exposed
///   (backward compatible). An empty/default allowlist therefore restricts
///   nothing, preserving the behavior of existing unrestricted workers.
///
/// The default is **allow-all for unlisted roles** (not deny-by-default) so that
/// dropping this feature in does not silently strip tools from already-deployed
/// workers; the issue (#54) asks for restricted roles to be filtered while
/// default/unrestricted roles keep all tools. Restrictions are therefore opt-in
/// and explicit per role.
///
/// # Trust boundary: the role is SELF-ASSERTED, not authenticated
///
/// `serve_mcp_proxy` resolves the requesting role from `msg.from.role` — the
/// `AgentRef` the connecting worker chose to Hello/subscribe with — not from any
/// identity independently verified against the broker's auth (a shared bearer
/// token authenticates the *connection*, not a claimed *role* on it). A worker
/// that connects with a bearer token valid for the broker can claim ANY role
/// string in its `AgentRef`, including one with a wider (or no) allowlist entry,
/// and the proxy has no way to tell it apart from a legitimately-deployed worker
/// of that role.
///
/// Concretely, this allowlist is:
/// - **Adequate** against a confused/hallucinating worker running its assigned
///   role honestly (the common case this issue targets — least-privilege
///   scoping so an LLM's tool-call mistake can't reach `nova_screenshot` from a
///   `researcher` role).
/// - **Not** a security boundary against a worker that is compromised or
///   deliberately malicious — such a worker can simply assert a role that is
///   unrestricted (or has a wider allowlist) and bypass this policy entirely.
///
/// Closing that gap needs authenticating the role itself (e.g. per-role broker
/// credentials, or signing the `AgentRef` at provisioning time) — out of scope
/// for this issue; deployers who need that guarantee should not rely on this
/// allowlist as their only control on a genuinely untrusted worker.
#[derive(Debug, Clone, Default)]
pub struct RoleToolAllowlist {
    /// role → set of tool names that role is allowed to proxy. A role absent from
    /// this map is unrestricted (sees/can call all backend tools).
    by_role: HashMap<String, HashSet<String>>,
}

impl RoleToolAllowlist {
    /// An empty allowlist: every role is unrestricted (back-compat default).
    pub fn unrestricted() -> Self {
        Self::default()
    }

    /// Build from `(role, allowed_tool_names)` entries. A role mapped to an empty
    /// set is still "restricted" — it gets *no* tools (an explicit lockout),
    /// distinct from a role that is simply absent (unrestricted).
    pub fn from_entries<R, T, I>(entries: I) -> Self
    where
        R: Into<String>,
        T: Into<String>,
        I: IntoIterator<Item = (R, Vec<T>)>,
    {
        let by_role = entries
            .into_iter()
            .map(|(role, tools)| (role.into(), tools.into_iter().map(Into::into).collect()))
            .collect();
        Self { by_role }
    }

    /// Add/replace one role's allowlist (builder-style).
    pub fn with_role(
        mut self,
        role: impl Into<String>,
        tools: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.by_role
            .insert(role.into(), tools.into_iter().map(Into::into).collect());
        self
    }

    /// Build from config-sourced `(role, tools)` entries (issue #54), logging
    /// load-time warnings for likely misconfiguration instead of silently
    /// failing open. Exact-string matching means a typo'd role or tool name
    /// has NO other signal: a misspelled role just never matches (looks
    /// unrestricted to the operator, since the intended role falls through to
    /// "no entry"), and a misspelled tool name silently grants nothing for the
    /// tool the deployer actually meant to allow. This is the one point where
    /// that can be caught.
    ///
    /// There is no fixed registry of valid ROLE names in this codebase (roles
    /// are free-form profile ids assigned at deploy/spawn time), so role
    /// validation here is structural only:
    /// - A blank/whitespace-only role is dropped (warned) — it can never match
    ///   a real `AgentRef.role`.
    /// - A duplicate role entry: the later one wins (warned) — config authors
    ///   should not rely on ordering.
    ///
    /// TOOL names, by contrast, CAN be checked against a real source of truth:
    /// pass the backend's currently-registered tool names as `known_tools`
    /// (empty ⇒ skip this check, e.g. when the backend's tool set is not yet
    /// known at config-load time). A tool name not in `known_tools` is still
    /// kept (still enforced — the backend can register tools after this
    /// policy is built, so absence isn't proof of a typo) but is warned as a
    /// likely typo.
    pub fn from_config<R, T, I>(entries: I, known_tools: &HashSet<String>) -> Self
    where
        R: Into<String>,
        T: Into<String>,
        I: IntoIterator<Item = (R, Vec<T>)>,
    {
        let mut by_role: HashMap<String, HashSet<String>> = HashMap::new();
        for (role, tools) in entries {
            let role: String = role.into().trim().to_string();
            if role.is_empty() {
                tracing::warn!(
                    "mcp role allowlist config: skipping an entry with a blank role name \
                     (it could never match a real worker's role)"
                );
                continue;
            }
            if by_role.contains_key(&role) {
                tracing::warn!(
                    role = %role,
                    "mcp role allowlist config: duplicate entry for this role; \
                     the later entry replaces the earlier one"
                );
            }
            let tool_set: HashSet<String> = tools
                .into_iter()
                .map(Into::into)
                .filter_map(|t| {
                    let t = t.trim().to_string();
                    if t.is_empty() {
                        tracing::warn!(
                            role = %role,
                            "mcp role allowlist config: skipping a blank tool name"
                        );
                        None
                    } else {
                        Some(t)
                    }
                })
                .collect();
            if !known_tools.is_empty() {
                for tool in &tool_set {
                    if !known_tools.contains(tool) {
                        tracing::warn!(
                            role = %role,
                            tool = %tool,
                            "mcp role allowlist config: tool name is not in the orchestrator's \
                             current MCP tool set (check for a typo) — the entry is still \
                             enforced, so a mistyped name silently grants nothing for it"
                        );
                    }
                }
            }
            by_role.insert(role, tool_set);
        }
        Self { by_role }
    }

    /// Whether `role` is restricted (has an explicit allowlist entry). A `None`
    /// role, or a role with no entry, is unrestricted.
    fn is_restricted(&self, role: Option<&str>) -> bool {
        role.is_some_and(|r| self.by_role.contains_key(r))
    }

    /// Whether `role` is allowed to use `tool`. Unrestricted roles allow any tool;
    /// a restricted role allows only the tools on its set.
    fn allows(&self, role: Option<&str>, tool: &str) -> bool {
        match role.and_then(|r| self.by_role.get(r)) {
            Some(allowed) => allowed.contains(tool),
            None => true, // unrestricted (no entry / no role)
        }
    }

    /// Filter a full tool manifest down to what `role` may see. Unrestricted
    /// roles get the manifest unchanged; restricted roles get the intersection.
    fn filter_manifest(&self, role: Option<&str>, mut tools: Vec<ToolSchema>) -> Vec<ToolSchema> {
        if let Some(allowed) = role.and_then(|r| self.by_role.get(r)) {
            tools.retain(|t| allowed.contains(&t.function.name));
        }
        tools
    }
}

// ---- orchestrator side --------------------------------------------------------

/// Run the orchestrator-side MCP proxy: connect as `me`, subscribe, and answer
/// each `McpRequest` from `backend` (the real MCP `ToolExecutor`). Serves until
/// the connection drops.
pub async fn serve_mcp_proxy(
    endpoint: &str,
    me: AgentRef,
    token: &str,
    backend: Arc<dyn ToolExecutor>,
    allowlist: Arc<RoleToolAllowlist>,
) -> BrokerResult<()> {
    serve_mcp_proxy_on(
        BrokerTarget::new(endpoint, None),
        me,
        token,
        backend,
        allowlist,
    )
    .await
}

/// Like [serve_mcp_proxy], using the configured broker trust on every connection.
pub async fn serve_mcp_proxy_on(
    broker: BrokerTarget<'_>,
    me: AgentRef,
    token: &str,
    backend: Arc<dyn ToolExecutor>,
    allowlist: Arc<RoleToolAllowlist>,
) -> BrokerResult<()> {
    let mut client = broker.connect(me.clone(), token).await?;
    client.subscribe().await?;

    // Run each request's (potentially slow) backend call CONCURRENTLY in a spawned
    // task, and route the finished reply back to this loop — the single client
    // owner — which delivers + acks it. So N parallel McpRequests overlap their
    // backend work instead of the old serial `handle(msg).await` per message. The
    // worker side multiplexes replies by correlation_id, so out-of-order completion
    // is fine. (Spawns are unbounded but bounded in practice by the LLM's parallel
    // tool-call batch; a Semaphore cap is a future option if a backend needs one.)
    // #144.
    //
    // KEEP-ALIVE: this original `reply_tx` is intentionally retained in scope for
    // the whole loop (each spawn clones it). It guarantees `reply_rx.recv()` never
    // returns `None` while looping, which is what lets the reply arm's
    // `Some(..) = reply_rx.recv()` always eventually match — do NOT drop it (e.g.
    // by only cloning into the spawn) or the reply arm goes permanently dead.
    let (reply_tx, mut reply_rx) =
        tokio::sync::mpsc::unbounded_channel::<(MsgId, String, McpReply)>();
    loop {
        tokio::select! {
            // Deliver a completed reply + ack its request (cheap; serialized
            // through the owner, never blocks a backend call).
            Some((corr, reply_to, reply_body)) = reply_rx.recv() => {
                let reply = InboxMessage {
                    id: MsgId::new(),
                    from: me.clone(),
                    kind: InboxKind::McpReply,
                    body: serde_json::to_value(reply_body).unwrap_or_default(),
                    created_at: Utc::now(),
                    correlation_id: Some(corr.clone()),
                };
                client.deliver(&reply_to, reply).await?;
                client.ack(corr).await?;
            }
            msg = client.next_message() => {
                let Some(msg) = msg else { break }; // connection closed
                if msg.kind != InboxKind::McpRequest {
                    let _ = client.ack(msg.id).await;
                    continue;
                }
                let backend = Arc::clone(&backend);
                let allowlist = Arc::clone(&allowlist);
                let reply_tx = reply_tx.clone();
                let corr = msg.id.clone();
                let reply_to = msg.from.session_id.clone();
                tokio::spawn(async move {
                    let reply_body = handle_mcp_request(backend.as_ref(), &allowlist, msg).await;
                    // Receiver gone == loop exited (connection dropped) -> drop.
                    let _ = reply_tx.send((corr, reply_to, reply_body));
                });
            }
        }
    }
    Ok(())
}

/// Supervised orchestrator-side MCP proxy (issue #47): run [`serve_mcp_proxy`]
/// in a loop, restarting it with bounded exponential backoff whenever the broker
/// connection drops, and stop cleanly when `shutdown` is cancelled.
///
/// A healthy, long-lived connection behaves identically to the bare
/// [`serve_mcp_proxy`] — this only adds resilience to transient WebSocket drops.
///
/// - **Backoff**: starts at [`PROXY_RECONNECT_INITIAL_BACKOFF`], doubles on each
///   quick restart, and is capped at [`PROXY_RECONNECT_MAX_BACKOFF`]. Reset to
///   the floor after a run that lasted ≥ [`PROXY_BACKOFF_RESET_AFTER`] (a healthy
///   connection), so a brief blip doesn't leave a large backoff lingering.
/// - **Shutdown**: the in-flight serve is raced against `shutdown.cancelled()` so
///   an intended stop interrupts it promptly; the backoff sleep between restarts
///   is also raced against shutdown. The loop never restarts once shutdown is
///   requested, so there is no leaked task / infinite restart after a stop.
pub async fn serve_mcp_proxy_supervised(
    endpoint: &str,
    me: AgentRef,
    token: &str,
    backend: Arc<dyn ToolExecutor>,
    allowlist: Arc<RoleToolAllowlist>,
    shutdown: CancellationToken,
) {
    serve_mcp_proxy_supervised_on(
        BrokerTarget::new(endpoint, None),
        me,
        token,
        backend,
        allowlist,
        shutdown,
    )
    .await
}

/// Like [serve_mcp_proxy_supervised], using the configured broker trust on every connection.
pub async fn serve_mcp_proxy_supervised_on(
    broker: BrokerTarget<'_>,
    me: AgentRef,
    token: &str,
    backend: Arc<dyn ToolExecutor>,
    allowlist: Arc<RoleToolAllowlist>,
    shutdown: CancellationToken,
) {
    supervise_reconnect(
        || {
            serve_mcp_proxy_on(
                broker,
                me.clone(),
                token,
                backend.clone(),
                allowlist.clone(),
            )
        },
        shutdown,
        PROXY_RECONNECT_INITIAL_BACKOFF,
        PROXY_RECONNECT_MAX_BACKOFF,
        PROXY_BACKOFF_RESET_AFTER,
    )
    .await
}

/// Generic reconnect supervisor: call `serve_once` repeatedly, restarting on
/// return/error with bounded exponential backoff, until `shutdown` cancels.
/// Factored out so the backoff/restart/shutdown behavior is unit-testable with a
/// stub `serve_once` and tiny backoff constants (no real broker needed).
async fn supervise_reconnect<F, Fut>(
    mut serve_once: F,
    shutdown: CancellationToken,
    initial_backoff: Duration,
    max_backoff: Duration,
    reset_after: Duration,
) where
    F: FnMut() -> Fut + Send,
    Fut: Future<Output = BrokerResult<()>> + Send,
{
    let mut backoff = initial_backoff;
    loop {
        // Race the in-flight serve against an intended shutdown so an otherwise
        // indefinitely-blocked healthy connection still stops promptly.
        let started = std::time::Instant::now();
        let outcome = tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                tracing::info!("MCP proxy supervisor: shutdown requested, stopping");
                return;
            }
            r = serve_once() => r,
        };

        // A run that outlasted `reset_after` was healthy → reset backoff.
        if started.elapsed() >= reset_after {
            backoff = initial_backoff;
        }

        match outcome {
            Ok(()) => tracing::warn!(
                "MCP proxy connection ended; restarting (backoff {:?})",
                backoff
            ),
            Err(e) => tracing::warn!(
                "MCP proxy service errored: {e}; restarting (backoff {:?})",
                backoff
            ),
        }

        // Backoff sleep, abortable by shutdown so we don't linger after a stop.
        let slept = tokio::select! {
            biased;
            _ = shutdown.cancelled() => false,
            _ = tokio::time::sleep(backoff) => true,
        };
        if !slept {
            tracing::info!("MCP proxy supervisor: shutdown during backoff, stopping");
            return;
        }
        backoff = std::cmp::min(backoff * 2, max_backoff);
    }
}

async fn handle_mcp_request(
    backend: &dyn ToolExecutor,
    allowlist: &RoleToolAllowlist,
    msg: InboxMessage,
) -> McpReply {
    // The requesting worker's role scopes which host-bound tools it may proxy
    // (issue #54). `None`/unlisted roles are unrestricted (back-compat).
    let role = msg.from.role.as_deref();
    match serde_json::from_value::<McpRequest>(msg.body) {
        Ok(McpRequest::Manifest) => {
            let tools = allowlist.filter_manifest(role, backend.list_tools());
            if allowlist.is_restricted(role) {
                tracing::debug!(
                    role = role.unwrap_or("<none>"),
                    tools = tools.len(),
                    "mcp proxy: serving role-scoped manifest"
                );
            }
            McpReply {
                manifest: Some(tools),
                ..Default::default()
            }
        }
        Ok(McpRequest::Call { tool, arguments }) => {
            // Defense in depth: the manifest already hides disallowed tools, but a
            // worker could still try to call one directly — reject it here too.
            if !allowlist.allows(role, &tool) {
                tracing::warn!(
                    role = role.unwrap_or("<none>"),
                    tool = %tool,
                    "mcp proxy: rejecting tool call not on role allowlist"
                );
                return McpReply {
                    error: Some(format!(
                        "tool '{tool}' is not allowed for role '{}'",
                        role.unwrap_or("<none>")
                    )),
                    ..Default::default()
                };
            }
            let call = ToolCall {
                id: format!("mcp-{}", MsgId::new().as_str()),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: tool,
                    arguments,
                },
            };
            match backend.execute(&call).await {
                Ok(r) => McpReply {
                    result: Some(ProxiedResult {
                        success: r.success,
                        result: r.result,
                    }),
                    ..Default::default()
                },
                Err(e) => McpReply {
                    error: Some(e.to_string()),
                    ..Default::default()
                },
            }
        }
        Err(e) => McpReply {
            error: Some(format!("bad mcp request: {e}")),
            ..Default::default()
        },
    }
}

// ---- worker side --------------------------------------------------------------

/// Worker-side proxy `ToolExecutor`: advertises the orchestrator's proxiable MCP
/// tools and forwards calls to them over the broker.
pub struct McpProxyExecutor {
    me: AgentRef,
    endpoint: String,
    tls_ca_cert: Option<String>,
    token: String,
    orchestrator: String,
    timeout: Duration,
    // Publish the tools and their connection together. None means discovery
    // failed or hasn't run yet. A successful empty list is a real observation.
    snapshot: RwLock<Option<ProxySnapshot>>,
    refreshed: Mutex<Option<std::time::Instant>>,
}

struct ProxySnapshot {
    client: Arc<MultiplexedClient>,
    tools: Vec<ToolSchema>,
}

impl McpProxyExecutor {
    /// Connect (as `proxy_id` — keep it distinct from the worker's main mailbox,
    /// e.g. `<worker-id>#mcp`), fetch the proxiable-tool manifest from
    /// `orchestrator`, and build. Returns a proxy advertising those tools.
    ///
    /// `role` is this worker's own role (e.g. `spec.identity.role`), advertised
    /// on the `AgentRef` this connection Hello/subscribes with so the
    /// orchestrator's [`RoleToolAllowlist`] (if configured) can scope the
    /// manifest/calls to it — `None`/empty leaves the worker unrestricted
    /// (matches pre-#54 behavior and any orchestrator with no allowlist
    /// configured). Note this is SELF-ASSERTED by the worker, not
    /// authenticated — see the trust-boundary section on
    /// [`RoleToolAllowlist`]'s doc comment; do not treat it as a security
    /// boundary against a malicious worker.
    pub async fn connect(
        endpoint: &str,
        proxy_id: impl Into<String>,
        role: Option<String>,
        token: &str,
        orchestrator: impl Into<String>,
        timeout: Duration,
    ) -> BrokerResult<Self> {
        let proxy = Self::deferred(endpoint, proxy_id, role, token, orchestrator, timeout);
        proxy.refresh_manifest().await?;
        Ok(proxy)
    }

    /// Construct a long-lived worker proxy before the host is ready.
    /// Call `refresh_manifest` before assembling each turn's tools.
    pub fn deferred(
        endpoint: &str,
        proxy_id: impl Into<String>,
        role: Option<String>,
        token: &str,
        orchestrator: impl Into<String>,
        timeout: Duration,
    ) -> Self {
        Self::deferred_on(
            BrokerTarget::new(endpoint, None),
            proxy_id,
            role,
            token,
            orchestrator,
            timeout,
        )
    }

    /// Like [Self::deferred], using the configured broker trust on every connection.
    pub fn deferred_on(
        broker: BrokerTarget<'_>,
        proxy_id: impl Into<String>,
        role: Option<String>,
        token: &str,
        orchestrator: impl Into<String>,
        timeout: Duration,
    ) -> Self {
        Self {
            me: AgentRef {
                session_id: proxy_id.into(),
                role,
            },
            endpoint: broker.endpoint.to_owned(),
            tls_ca_cert: broker.ca_cert.map(str::to_owned),
            token: token.to_string(),
            orchestrator: orchestrator.into(),
            timeout,
            snapshot: RwLock::new(None),
            refreshed: Mutex::new(None),
        }
    }

    /// Currently advertised tools. Use the refresh result to distinguish
    /// an empty list from unavailable discovery.
    pub fn tool_count(&self) -> usize {
        self.snapshot
            .read()
            .ok()
            .and_then(|s| s.as_ref().map(|s| s.tools.len()))
            .unwrap_or(0)
    }

    /// Only discovery is repeatable. Overlapping turns share a single
    /// bounded exchange, including when the host fails to answer.
    pub async fn refresh_manifest(&self) -> BrokerResult<usize> {
        let start = std::time::Instant::now();
        let mut completed = self.refreshed.lock().await;
        if completed.is_some_and(|when| when > start) {
            return self
                .snapshot
                .read()
                .ok()
                .and_then(|s| s.as_ref().map(|s| s.tools.len()))
                .ok_or_else(|| BrokerError::Transport("MCP discovery unavailable".into()));
        }
        let budget = self.timeout.min(Duration::from_secs(5));
        let result = tokio::time::timeout(budget, self.fetch_manifest())
            .await
            .unwrap_or_else(|_| Err(BrokerError::Transport("MCP discovery timed out".into())));
        let mut snapshot = self
            .snapshot
            .write()
            .map_err(|_| BrokerError::Transport("MCP discovery state unavailable".into()))?;
        *completed = Some(std::time::Instant::now());
        match result {
            Ok(next) => {
                let count = next.tools.len();
                *snapshot = Some(next);
                Ok(count)
            }
            Err(error) => {
                *snapshot = None;
                Err(error)
            }
        }
    }

    async fn fetch_manifest(&self) -> BrokerResult<ProxySnapshot> {
        let current = self
            .snapshot
            .read()
            .ok()
            .and_then(|s| s.as_ref().map(|s| s.client.clone()));
        let client = if let Some(client) = current.filter(|client| client.reader_alive()) {
            client
        } else {
            let mut client = BrokerTarget::new(&self.endpoint, self.tls_ca_cert.as_deref())
                .connect(self.me.clone(), &self.token)
                .await?;
            client.subscribe().await?;
            let mux = client.into_multiplexed(self.me.clone());
            Arc::new(mux)
        };
        let reply = client
            .request(
                &self.orchestrator,
                InboxKind::McpRequest,
                serde_json::to_value(McpRequest::Manifest).expect("McpRequest serializes"),
                self.timeout,
            )
            .await?;
        let reply: McpReply = serde_json::from_value(reply)
            .map_err(|e| BrokerError::Protocol(format!("bad manifest reply: {e}")))?;
        if let Some(error) = reply.error {
            return Err(BrokerError::Protocol(error));
        }
        let tools = reply
            .manifest
            .ok_or_else(|| BrokerError::Protocol("MCP reply missing manifest".into()))?;
        Ok(ProxySnapshot { client, tools })
    }

    fn client_for(&self, name: &str) -> Result<Arc<MultiplexedClient>, ToolError> {
        let current = self
            .snapshot
            .read()
            .map_err(|_| ToolError::Execution("MCP discovery state unavailable".into()))?;
        let snapshot = current.as_ref().ok_or_else(|| {
            ToolError::Execution("MCP discovery unavailable before dispatch".into())
        })?;
        if !snapshot.tools.iter().any(|s| s.function.name == name) {
            return Err(ToolError::NotFound(name.to_owned()));
        }
        Ok(snapshot.client.clone())
    }

    // Reconnect only before dispatch. A lost reply cannot prove that the
    // host never ran a tool, so a Call must never be retried here.
    async fn ready_client(&self, name: &str) -> Result<Arc<MultiplexedClient>, ToolError> {
        let client = self.client_for(name)?;
        if client.reader_alive() {
            return Ok(client);
        }
        let mut backoff = WORKER_RECONNECT_INITIAL_BACKOFF;
        for attempt in 0..WORKER_RECONNECT_MAX_ATTEMPTS {
            if self.refresh_manifest().await.is_ok() {
                return self.client_for(name);
            }
            if attempt + 1 < WORKER_RECONNECT_MAX_ATTEMPTS {
                tokio::time::sleep(backoff).await;
                backoff = std::cmp::min(backoff * 2, WORKER_RECONNECT_MAX_BACKOFF);
            }
        }
        Err(ToolError::Execution(
            "MCP discovery unavailable before dispatch".into(),
        ))
    }
}

#[async_trait]
impl ToolExecutor for McpProxyExecutor {
    async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
        let client = self.ready_client(&call.function.name).await?;
        let body = serde_json::to_value(McpRequest::Call {
            tool: call.function.name.clone(),
            arguments: call.function.arguments.clone(),
        })
        .expect("McpRequest serializes");

        let reply = client
            .request(
                &self.orchestrator,
                InboxKind::McpRequest,
                body,
                self.timeout,
            )
            .await
            .map_err(|error| ToolError::Execution(format!("mcp proxy: {error}")))?;
        let reply: McpReply = serde_json::from_value(reply)
            .map_err(|e| ToolError::Execution(format!("bad mcp reply: {e}")))?;
        if let Some(err) = reply.error {
            return Err(ToolError::Execution(err));
        }
        let r = reply
            .result
            .ok_or_else(|| ToolError::Execution("mcp reply missing result".to_string()))?;
        Ok(ToolResult {
            success: r.success,
            result: r.result,
            display_preference: None,
            images: Vec::new(),
        })
    }

    async fn execute_with_context(
        &self,
        call: &ToolCall,
        _ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolResult, ToolError> {
        self.execute(call).await
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        self.snapshot
            .read()
            .ok()
            .and_then(|s| s.as_ref().map(|s| s.tools.clone()))
            .unwrap_or_default()
    }

    fn owns_exact_tool(&self, tool_name: &str) -> bool {
        self.client_for(tool_name).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::BrokerCore;
    use crate::server::BrokerServer;
    use bamboo_agent_core::tools::FunctionSchema;
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use tokio::net::TcpListener;

    const TOKEN: &str = "t";

    /// A stand-in for a host-bound MCP server: one tool that echoes its args.
    struct StubMcp;

    #[async_trait]
    impl ToolExecutor for StubMcp {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            Ok(ToolResult {
                success: true,
                result: format!(
                    "ran {} args={}",
                    call.function.name, call.function.arguments
                ),
                display_preference: None,
                images: Vec::new(),
            })
        }
        async fn execute_with_context(
            &self,
            call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            self.execute(call).await
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            vec![ToolSchema {
                schema_type: "function".into(),
                function: FunctionSchema {
                    name: "nova_click".into(),
                    description: "click a mark".into(),
                    parameters: json!({ "type": "object" }),
                },
            }]
        }
    }

    /// A multi-tool host-bound MCP stub: a privileged screen tool + a benign one.
    struct MultiToolMcp;

    #[async_trait]
    impl ToolExecutor for MultiToolMcp {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            Ok(ToolResult {
                success: true,
                result: format!("ran {}", call.function.name),
                display_preference: None,
                images: Vec::new(),
            })
        }
        async fn execute_with_context(
            &self,
            call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            self.execute(call).await
        }
        fn list_tools(&self) -> Vec<ToolSchema> {
            ["nova_screenshot", "nova_click", "fetch_url"]
                .into_iter()
                .map(|name| ToolSchema {
                    schema_type: "function".into(),
                    function: FunctionSchema {
                        name: name.into(),
                        description: "t".into(),
                        parameters: json!({ "type": "object" }),
                    },
                })
                .collect()
        }
    }

    /// Build a worker `McpRequest` inbox message with a given role, as the broker
    /// would deliver it to the orchestrator's `handle_mcp_request`.
    fn worker_request(role: Option<&str>, req: McpRequest) -> InboxMessage {
        InboxMessage {
            id: MsgId::new(),
            from: AgentRef {
                session_id: "worker#mcp".into(),
                role: role.map(Into::into),
            },
            kind: InboxKind::McpRequest,
            body: serde_json::to_value(req).unwrap(),
            created_at: Utc::now(),
            correlation_id: None,
        }
    }

    fn manifest_names(reply: &McpReply) -> Vec<String> {
        reply
            .manifest
            .as_ref()
            .expect("manifest reply")
            .iter()
            .map(|t| t.function.name.clone())
            .collect()
    }

    /// Issue #54: a role WITH an allowlist sees only its allowed tools in the
    /// manifest; an unrestricted role (no entry / no role) sees ALL tools.
    #[tokio::test]
    async fn manifest_is_filtered_by_role_allowlist() {
        let backend = MultiToolMcp;
        // "researcher" may only proxy the benign fetch tool — not the screen tools.
        let allowlist = RoleToolAllowlist::unrestricted().with_role("researcher", ["fetch_url"]);

        // Restricted role → intersection only.
        let reply = handle_mcp_request(
            &backend,
            &allowlist,
            worker_request(Some("researcher"), McpRequest::Manifest),
        )
        .await;
        assert_eq!(manifest_names(&reply), vec!["fetch_url".to_string()]);

        // A role with no allowlist entry is unrestricted → all tools.
        let reply = handle_mcp_request(
            &backend,
            &allowlist,
            worker_request(Some("operator"), McpRequest::Manifest),
        )
        .await;
        assert_eq!(manifest_names(&reply).len(), 3);

        // No role at all is unrestricted too (back-compat) → all tools.
        let reply = handle_mcp_request(
            &backend,
            &allowlist,
            worker_request(None, McpRequest::Manifest),
        )
        .await;
        assert_eq!(manifest_names(&reply).len(), 3);
    }

    /// Issue #54: defense in depth — a restricted role's `Call` for a tool not on
    /// its allowlist is REJECTED (the manifest hides it, but a worker could still
    /// try to call it directly). An allowed tool still executes.
    #[tokio::test]
    async fn call_is_rejected_when_tool_not_on_role_allowlist() {
        let backend = MultiToolMcp;
        let allowlist = RoleToolAllowlist::unrestricted().with_role("researcher", ["fetch_url"]);

        // Disallowed tool → error, backend NOT invoked.
        let reply = handle_mcp_request(
            &backend,
            &allowlist,
            worker_request(
                Some("researcher"),
                McpRequest::Call {
                    tool: "nova_screenshot".into(),
                    arguments: "{}".into(),
                },
            ),
        )
        .await;
        assert!(reply.result.is_none());
        let err = reply.error.expect("a rejection error");
        assert!(
            err.contains("nova_screenshot") && err.contains("not allowed"),
            "{err}"
        );

        // Allowed tool → executes normally.
        let reply = handle_mcp_request(
            &backend,
            &allowlist,
            worker_request(
                Some("researcher"),
                McpRequest::Call {
                    tool: "fetch_url".into(),
                    arguments: "{}".into(),
                },
            ),
        )
        .await;
        assert!(reply.error.is_none());
        assert_eq!(reply.result.expect("result").result, "ran fetch_url");

        // Unrestricted role may call any tool.
        let reply = handle_mcp_request(
            &backend,
            &allowlist,
            worker_request(
                None,
                McpRequest::Call {
                    tool: "nova_screenshot".into(),
                    arguments: "{}".into(),
                },
            ),
        )
        .await;
        assert!(reply.error.is_none());
        assert_eq!(reply.result.expect("result").result, "ran nova_screenshot");
    }

    /// Issue #54 item 3: `from_config` validates at load time — a blank role
    /// name is dropped, a duplicate role keeps the LATER entry, a blank tool
    /// name is dropped, and an unknown tool name (vs. `known_tools`, standing
    /// in for the backend's real tool set) is still KEPT/enforced (it may just
    /// not be registered yet) rather than silently dropped. None of this
    /// panics or errors — misconfiguration only warns (fails open per the
    /// existing unrestricted-by-default posture), which this test asserts by
    /// checking the resulting allowlist's effective behavior.
    #[test]
    fn from_config_validates_and_normalizes_entries() {
        let known_tools: HashSet<String> = ["fetch_url", "nova_click"]
            .into_iter()
            .map(String::from)
            .collect();
        let allowlist = RoleToolAllowlist::from_config(
            vec![
                // Blank role: dropped entirely (can never match a real AgentRef.role).
                ("   ".to_string(), vec!["fetch_url".to_string()]),
                // Duplicate role "researcher": the second entry wins.
                ("researcher".to_string(), vec!["nova_click".to_string()]),
                (
                    "researcher".to_string(),
                    vec!["fetch_url".to_string(), "  ".to_string()],
                ),
                // Unknown tool name (typo) vs `known_tools`: still enforced.
                ("typo-role".to_string(), vec!["fetch_urll".to_string()]),
            ],
            &known_tools,
        );

        // Blank role never matches anything, so it is unrestricted (absent),
        // not restricted-to-nothing.
        assert!(!allowlist.is_restricted(Some("   ")));

        // The LATER "researcher" entry (fetch_url, blank dropped) won, not the
        // earlier one (nova_click) — and the blank tool name was dropped.
        assert!(allowlist.allows(Some("researcher"), "fetch_url"));
        assert!(!allowlist.allows(Some("researcher"), "nova_click"));

        // A tool name absent from `known_tools` (a likely typo) is still
        // enforced — presence in `known_tools` is a validation SIGNAL
        // (warned), not a hard filter.
        assert!(allowlist.allows(Some("typo-role"), "fetch_urll"));
        assert!(!allowlist.allows(Some("typo-role"), "fetch_url"));
    }

    /// `from_config` with an EMPTY `known_tools` set (e.g. the backend's tool
    /// list is not available yet at config-load time) skips tool-name
    /// validation entirely rather than flagging every configured tool as
    /// unknown — the allowlist itself is unaffected either way.
    #[test]
    fn from_config_skips_tool_validation_when_known_tools_is_empty() {
        let allowlist = RoleToolAllowlist::from_config(
            vec![("researcher", vec!["anything_at_all"])],
            &HashSet::new(),
        );
        assert!(allowlist.allows(Some("researcher"), "anything_at_all"));
        assert!(!allowlist.allows(Some("researcher"), "other_tool"));
    }

    /// A role mapped to an EMPTY allowlist is an explicit lockout (no tools),
    /// distinct from an absent role (unrestricted).
    #[tokio::test]
    async fn empty_allowlist_entry_is_explicit_lockout() {
        let backend = MultiToolMcp;
        let allowlist = RoleToolAllowlist::from_entries(vec![("sandbox", Vec::<String>::new())]);
        let reply = handle_mcp_request(
            &backend,
            &allowlist,
            worker_request(Some("sandbox"), McpRequest::Manifest),
        )
        .await;
        assert!(manifest_names(&reply).is_empty());
    }

    #[derive(Default)]
    struct ChangingMcp {
        available: AtomicBool,
        lists: AtomicU32,
        calls: AtomicU32,
    }

    #[async_trait]
    impl ToolExecutor for ChangingMcp {
        async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            StubMcp.execute(call).await
        }

        async fn execute_with_context(
            &self,
            call: &ToolCall,
            _ctx: ToolExecutionContext<'_>,
        ) -> Result<ToolResult, ToolError> {
            self.execute(call).await
        }

        fn list_tools(&self) -> Vec<ToolSchema> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            if self.available.load(Ordering::SeqCst) {
                StubMcp.list_tools()
            } else {
                Vec::new()
            }
        }
    }

    #[tokio::test]
    async fn worker_discovers_late_tools_and_forgets_removed_tools() {
        let dir = tempfile::tempdir().unwrap();
        let core = Arc::new(BrokerCore::new(dir.path()));
        let server = Arc::new(BrokerServer::new(core, TOKEN));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("ws://{addr}");
        let proxy = McpProxyExecutor::deferred(
            &endpoint,
            "worker#mcp",
            None,
            TOKEN,
            "orchestrator",
            Duration::from_secs(2),
        );
        // No server is accepting yet. Recovery must not require a new worker.
        let unavailable = tokio::time::timeout(Duration::from_secs(4), proxy.refresh_manifest())
            .await
            .expect("discovery has a deadline");
        assert!(unavailable.is_err());
        assert!(matches!(
            proxy.client_for("nova_click"),
            Err(ToolError::Execution(_))
        ));
        tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });

        // Orchestrator runs the proxy service backed by the stub host-bound MCP.
        let tools = Arc::new(ChangingMcp::default());
        let host = tools.clone();
        let ep = endpoint.clone();
        tokio::spawn(async move {
            let _ = serve_mcp_proxy(
                &ep,
                AgentRef {
                    session_id: "orchestrator".into(),
                    role: None,
                },
                TOKEN,
                host,
                Arc::new(RoleToolAllowlist::unrestricted()),
            )
            .await;
        });

        assert_eq!(proxy.refresh_manifest().await.unwrap(), 0);
        assert!(matches!(
            proxy.client_for("nova_click"),
            Err(ToolError::NotFound(_))
        ));
        assert!(proxy.list_tools().is_empty());
        let call = ToolCall {
            id: "once".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "nova_click".into(),
                arguments: "{}".into(),
            },
        };
        tools.available.store(true, Ordering::SeqCst);
        let (first, second) = tokio::join!(proxy.refresh_manifest(), proxy.refresh_manifest());
        assert_eq!((first.unwrap(), second.unwrap()), (1, 1));
        assert_eq!(tools.lists.load(Ordering::SeqCst), 2);
        assert_eq!(proxy.tool_count(), 1);
        assert!(proxy.execute(&call).await.unwrap().success);
        tools.available.store(false, Ordering::SeqCst);
        assert_eq!(proxy.refresh_manifest().await.unwrap(), 0);
        assert!(!proxy.owns_exact_tool("nova_click"));
        assert!(matches!(
            proxy.execute(&call).await,
            Err(ToolError::NotFound(_))
        ));
        assert_eq!(tools.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn proxy_lists_and_forwards_calls_over_the_broker() {
        let dir = tempfile::tempdir().unwrap();
        let core = Arc::new(BrokerCore::new(dir.path()));
        let server = Arc::new(BrokerServer::new(core, TOKEN));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let endpoint = format!("ws://{addr}");

        // Orchestrator runs the proxy service backed by the stub host-bound MCP.
        let ep = endpoint.clone();
        tokio::spawn(async move {
            let _ = serve_mcp_proxy(
                &ep,
                AgentRef {
                    session_id: "orchestrator".into(),
                    role: None,
                },
                TOKEN,
                Arc::new(StubMcp),
                Arc::new(RoleToolAllowlist::unrestricted()),
            )
            .await;
        });

        // Worker builds a proxy: it fetches the manifest and advertises the tool.
        let proxy = McpProxyExecutor::connect(
            &endpoint,
            "worker#mcp",
            None,
            TOKEN,
            "orchestrator",
            Duration::from_secs(5),
        )
        .await
        .expect("proxy connects + fetches manifest");
        let tools = proxy.list_tools();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].function.name, "nova_click");
        assert!(proxy.owns_exact_tool("nova_click"));
        assert!(!proxy.owns_exact_tool("NOVA_CLICK"));
        assert!(!proxy.owns_exact_tool("default::nova_click"));

        // A call is forwarded to the orchestrator and the result comes back.
        let call = ToolCall {
            id: "c1".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "nova_click".into(),
                arguments: "{\"mark\":7}".into(),
            },
        };
        let result = proxy.execute(&call).await.expect("proxied call returns");
        assert!(result.success);
        assert_eq!(result.result, "ran nova_click args={\"mark\":7}");

        // Unknown tools are not handled by the proxy.
        let miss = ToolCall {
            id: "c2".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "not_proxied".into(),
                arguments: "{}".into(),
            },
        };
        assert!(matches!(
            proxy.execute(&miss).await,
            Err(ToolError::NotFound(_))
        ));
    }

    /// Issue #54, REAL path: drives `RoleToolAllowlist` filtering through the
    /// ACTUAL production wiring — a real broker, `serve_mcp_proxy` reading the
    /// role off the connecting worker's `AgentRef` (not `handle_mcp_request`
    /// called directly with an explicit allowlist), and `McpProxyExecutor::
    /// connect` advertising the worker's real role. Exercising only
    /// `handle_mcp_request` (as the other unit tests in this module do) would
    /// mask the exact bug #54 was reopened for: the role never reaching the
    /// orchestrator-side filter in production because nothing threaded it
    /// through the real connect/serve path.
    #[tokio::test]
    async fn proxy_executor_role_is_filtered_end_to_end_over_the_real_broker() {
        let dir = tempfile::tempdir().unwrap();
        let core = Arc::new(BrokerCore::new(dir.path()));
        let server = Arc::new(BrokerServer::new(core, TOKEN));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let endpoint = format!("ws://{addr}");

        // Orchestrator: "researcher" may only proxy the benign fetch tool.
        let ep = endpoint.clone();
        tokio::spawn(async move {
            let _ = serve_mcp_proxy(
                &ep,
                AgentRef {
                    session_id: "orchestrator".into(),
                    role: None,
                },
                TOKEN,
                Arc::new(MultiToolMcp),
                Arc::new(RoleToolAllowlist::unrestricted().with_role("researcher", ["fetch_url"])),
            )
            .await;
        });

        // A worker connecting AS "researcher" — over the real broker, with its
        // role threaded through `McpProxyExecutor::connect` exactly as
        // `subagent_worker.rs` does in production — must see only its role's
        // allowed tool in the manifest it fetches on connect.
        let restricted = McpProxyExecutor::connect(
            &endpoint,
            "worker-researcher#mcp",
            Some("researcher".to_string()),
            TOKEN,
            "orchestrator",
            Duration::from_secs(5),
        )
        .await
        .expect("restricted proxy connects + fetches its role-scoped manifest");
        let tools = restricted.list_tools();
        assert_eq!(
            tools
                .iter()
                .map(|t| t.function.name.clone())
                .collect::<Vec<_>>(),
            vec!["fetch_url".to_string()],
            "a role WITH an allowlist entry must see only its allowed tools over the real path"
        );

        // The allowed tool executes normally...
        let ok_call = ToolCall {
            id: "c1".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "fetch_url".into(),
                arguments: "{}".into(),
            },
        };
        let result = restricted
            .execute(&ok_call)
            .await
            .expect("allowed tool call succeeds");
        assert!(result.success);

        // ...but a disallowed tool is invisible in the manifest, so the LOCAL
        // "not in my manifest" check rejects it before it is even sent —
        // proving the manifest filtering (not just the orchestrator's
        // defense-in-depth Call check) actually took effect end-to-end.
        let denied_call = ToolCall {
            id: "c2".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "nova_screenshot".into(),
                arguments: "{}".into(),
            },
        };
        assert!(matches!(
            restricted.execute(&denied_call).await,
            Err(ToolError::NotFound(_))
        ));

        // A worker connecting with NO role (unrestricted, back-compat) still
        // sees the full tool set over the same real orchestrator/allowlist.
        let unrestricted = McpProxyExecutor::connect(
            &endpoint,
            "worker-unrestricted#mcp",
            None,
            TOKEN,
            "orchestrator",
            Duration::from_secs(5),
        )
        .await
        .expect("unrestricted proxy connects");
        assert_eq!(unrestricted.list_tools().len(), 3);
    }

    #[tokio::test]
    async fn proxy_handles_concurrent_calls_correctly() {
        let dir = tempfile::tempdir().unwrap();
        let core = Arc::new(BrokerCore::new(dir.path()));
        let server = Arc::new(BrokerServer::new(core, TOKEN));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let endpoint = format!("ws://{addr}");

        let ep = endpoint.clone();
        tokio::spawn(async move {
            let _ = serve_mcp_proxy(
                &ep,
                AgentRef {
                    session_id: "orchestrator".into(),
                    role: None,
                },
                TOKEN,
                Arc::new(StubMcp),
                Arc::new(RoleToolAllowlist::unrestricted()),
            )
            .await;
        });

        let proxy = Arc::new(
            McpProxyExecutor::connect(
                &endpoint,
                "worker#mcp",
                None,
                TOKEN,
                "orchestrator",
                Duration::from_secs(5),
            )
            .await
            .expect("proxy connects"),
        );

        // Fire N concurrent proxied calls with DISTINCT args over the multiplexed
        // connection (no per-call exclusive lock). Each must get its OWN result —
        // proving concurrent execute() doesn't serialize-deadlock or mis-route
        // replies. (End-to-end latency is still capped by the serial orchestrator
        // serve_mcp_proxy — that's the complementary half, tracked separately.) #56.
        let mut handles = Vec::new();
        for i in 0..8u32 {
            let p = proxy.clone();
            handles.push(tokio::spawn(async move {
                let call = ToolCall {
                    id: format!("c{i}"),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "nova_click".into(),
                        arguments: format!("{{\"mark\":{i}}}"),
                    },
                };
                let r = p.execute(&call).await.expect("proxied call returns");
                (i, r.result)
            }));
        }
        for h in handles {
            let (i, result) = h.await.unwrap();
            assert_eq!(result, format!("ran nova_click args={{\"mark\":{i}}}"));
        }
    }

    #[tokio::test]
    async fn concurrent_proxy_calls_overlap_at_the_orchestrator() {
        // Prove overlap DIRECTLY (issue #486) instead of inferring it from
        // wall-clock duration: this originally asserted `elapsed < N ms`
        // against a `sleep(200ms)` backend, which raced CI load. Then #502
        // switched to a high-water-mark (`fetch_max` of instantaneous
        // `in_flight`), which is deterministic in the "genuinely serial"
        // direction but still racy in the "CPU-starved" direction: under
        // extreme scheduler pressure the 4 spawned calls might never all
        // actually be polled at once, so the observed high-water mark can
        // top out below 4 even though the orchestrator itself doesn't
        // serialize anything — a false failure with no code regression.
        //
        // Fix: force the rendezvous instead of hoping for it. `SlowMcp`
        // bumps `in_flight`/`max_in_flight` and then blocks each call on a
        // `Barrier` sized for all 4 concurrent calls — nobody proceeds until
        // all 4 have arrived. That makes `max_in_flight == 4` deterministic
        // regardless of how loaded the host is. If the orchestrator ever
        // regresses to serializing these calls, only 1 of the 4 barrier
        // parties will ever arrive and the wait deadlocks — bounded by the
        // outer `tokio::time::timeout` below, which turns that regression
        // into a clear, fast test failure instead of a hang.
        struct SlowMcp {
            in_flight: AtomicU32,
            max_in_flight: AtomicU32,
            rendezvous: tokio::sync::Barrier,
        }
        #[async_trait]
        impl ToolExecutor for SlowMcp {
            async fn execute(&self, call: &ToolCall) -> Result<ToolResult, ToolError> {
                let now_in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_in_flight
                    .fetch_max(now_in_flight, Ordering::SeqCst);
                // Forced rendezvous: block until all 4 concurrent calls have
                // arrived here. This is what makes the overlap deterministic
                // rather than probabilistic.
                self.rendezvous.wait().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(ToolResult {
                    success: true,
                    result: format!("done {}", call.function.arguments),
                    display_preference: None,
                    images: Vec::new(),
                })
            }
            async fn execute_with_context(
                &self,
                call: &ToolCall,
                _ctx: ToolExecutionContext<'_>,
            ) -> Result<ToolResult, ToolError> {
                self.execute(call).await
            }
            fn list_tools(&self) -> Vec<ToolSchema> {
                vec![ToolSchema {
                    schema_type: "function".into(),
                    function: FunctionSchema {
                        name: "nova_click".into(),
                        description: "click a mark".into(),
                        parameters: json!({ "type": "object" }),
                    },
                }]
            }
        }
        const N: u32 = 4;
        let slow_mcp = Arc::new(SlowMcp {
            in_flight: AtomicU32::new(0),
            max_in_flight: AtomicU32::new(0),
            rendezvous: tokio::sync::Barrier::new(N as usize),
        });

        let dir = tempfile::tempdir().unwrap();
        let core = Arc::new(BrokerCore::new(dir.path()));
        let server = Arc::new(BrokerServer::new(core, TOKEN));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = server.serve(listener).await;
        });
        let endpoint = format!("ws://{addr}");

        let ep = endpoint.clone();
        let mcp_for_server = slow_mcp.clone();
        tokio::spawn(async move {
            let _ = serve_mcp_proxy(
                &ep,
                AgentRef {
                    session_id: "orchestrator".into(),
                    role: None,
                },
                TOKEN,
                mcp_for_server,
                Arc::new(RoleToolAllowlist::unrestricted()),
            )
            .await;
        });

        let proxy = Arc::new(
            McpProxyExecutor::connect(
                &endpoint,
                "worker#mcp",
                None,
                TOKEN,
                "orchestrator",
                Duration::from_secs(5),
            )
            .await
            .expect("proxy connects"),
        );

        // N concurrent 50ms calls, forced to rendezvous inside `SlowMcp`;
        // `max_in_flight` records the high-water mark of calls it observed
        // simultaneously in progress.
        let mut handles = Vec::new();
        for i in 0..N {
            let p = proxy.clone();
            handles.push(tokio::spawn(async move {
                let call = ToolCall {
                    id: format!("c{i}"),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "nova_click".into(),
                        arguments: format!("{{\"i\":{i}}}"),
                    },
                };
                p.execute(&call).await.expect("returns")
            }));
        }
        tokio::time::timeout(Duration::from_secs(20), async {
            for h in handles {
                h.await.unwrap();
            }
        })
        .await
        .expect(
            "timed out waiting for the 4 concurrent proxy calls to complete — this means \
             the orchestrator is serializing them (only some of the 4 ever reached the \
             rendezvous barrier), which is the regression this test guards against",
        );
        let max_in_flight = slow_mcp.max_in_flight.load(Ordering::SeqCst);
        assert_eq!(
            max_in_flight, N,
            "{N} concurrent proxy calls must OVERLAP at the orchestrator (serial handling \
             could never observe more than 1 in flight at once); observed max_in_flight = \
             {max_in_flight}"
        );
    }

    // --- issue #47: supervised reconnect on both sides ------------------------

    /// Orchestrator supervisor: it restarts `serve_once` after each return with
    /// bounded backoff, and stops cleanly on shutdown. Driven with a stub
    /// `serve_once` (no real broker) and tiny backoff constants so it is fast
    /// and deterministic.
    #[tokio::test]
    async fn supervisor_restarts_on_drop_and_stops_on_shutdown() {
        let shutdown = CancellationToken::new();
        let calls = Arc::new(AtomicU32::new(0));
        let calls_for_serve = calls.clone();
        // serve_once: succeed quickly 3 times (quick restarts), then block
        // forever — a "healthy", long-lived connection that only ends on cancel.
        let serve = move || {
            let c = calls_for_serve.clone();
            async move {
                let n = c.fetch_add(1, Ordering::SeqCst);
                if n < 3 {
                    Ok(())
                } else {
                    std::future::pending::<BrokerResult<()>>().await
                }
            }
        };

        let started = std::time::Instant::now();
        let task = tokio::spawn(supervise_reconnect(
            serve,
            shutdown.clone(),
            Duration::from_millis(2),
            Duration::from_millis(8),
            Duration::from_secs(60), // runs are instant → never "healthy", backoff grows
        ));

        // 4 serve calls = 3 quick restarts + 1 blocking run, all within the
        // bounded backoff window (not e.g. 30s — proves the backoff is bounded).
        tokio::time::timeout(Duration::from_secs(3), async {
            while calls.load(Ordering::SeqCst) < 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("supervisor restarted within bounded backoff");
        assert!(calls.load(Ordering::SeqCst) >= 4);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "restarts were bounded-fast, took {:?}",
            started.elapsed()
        );

        // Shutdown interrupts the blocking serve (+ any backoff) and ends the loop.
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("supervisor stops promptly on shutdown")
            .expect("supervisor task did not panic");
    }

    /// Build the correlated `McpReply` for one worker `McpRequest` (used by the
    /// stand-in broker below).
    fn answer_mcp_request(req_msg: InboxMessage, orch: &AgentRef) -> InboxMessage {
        let reply_body = match serde_json::from_value::<McpRequest>(req_msg.body) {
            Ok(McpRequest::Manifest) => McpReply {
                manifest: Some(vec![ToolSchema {
                    schema_type: "function".into(),
                    function: FunctionSchema {
                        name: "nova_click".into(),
                        description: "click a mark".into(),
                        parameters: json!({ "type": "object" }),
                    },
                }]),
                ..Default::default()
            },
            Ok(McpRequest::Call { tool, arguments }) => McpReply {
                result: Some(ProxiedResult {
                    success: true,
                    result: format!("ran {tool} args={arguments}"),
                }),
                ..Default::default()
            },
            Err(_) => McpReply {
                error: Some("bad mcp request".into()),
                ..Default::default()
            },
        };
        InboxMessage {
            id: MsgId::new(),
            from: orch.clone(),
            kind: InboxKind::McpReply,
            body: serde_json::to_value(reply_body).unwrap_or_default(),
            created_at: Utc::now(),
            correlation_id: Some(req_msg.id),
        }
    }

    /// A stand-in broker that ALSO answers `McpRequest`s as the orchestrator
    /// would (the worker can't tell the difference — it just needs correlated
    /// replies). The FIRST accepted connection serves the connect `Manifest` +
    /// one `Call`, then closes the socket — simulating a transient WebSocket
    /// drop. Subsequent connections (reconnects) stay open and keep answering.
    /// Returns (endpoint, connections-accepted-counter).
    async fn flaky_mcp_broker(lose_call_reply: bool) -> (String, Arc<AtomicU32>) {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::accept_async;
        use tokio_tungstenite::tungstenite::Message;

        use crate::proto::{BrokerFrame, ClientFrame};

        let orch = AgentRef {
            session_id: "orchestrator".into(),
            role: None,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let first_taken = Arc::new(AtomicBool::new(false));
        let conns = Arc::new(AtomicU32::new(0));
        let conns_for_loop = conns.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = match listener.accept().await {
                    Ok(s) => s,
                    Err(_) => break,
                };
                let is_first = !first_taken.swap(true, Ordering::SeqCst);
                conns_for_loop.fetch_add(1, Ordering::SeqCst);
                let orch = orch.clone();
                tokio::spawn(async move {
                    let ws = match accept_async(stream).await {
                        Ok(ws) => ws,
                        Err(_) => return,
                    };
                    let (mut sink, mut source) = ws.split();

                    // 1. Hello → Welcome.
                    while let Some(Ok(msg)) = source.next().await {
                        if let Message::Text(t) = msg {
                            if ClientFrame::from_text(&t).is_ok() {
                                let _ = sink
                                    .send(Message::text(BrokerFrame::Welcome.to_text()))
                                    .await;
                                break;
                            }
                        }
                    }

                    // 2. Serve Deliver and durable ACK frames. The first
                    //    connection closes after the connect Manifest + one
                    //    Call have both been answered and ACKed. Reconnects
                    //    stay open.
                    let mut delivered = 0u32;
                    let mut unacked_replies = HashSet::new();
                    let mut close_after_ack = None;
                    while let Some(Ok(msg)) = source.next().await {
                        let frame = match msg {
                            Message::Text(t) => match ClientFrame::from_text(&t) {
                                Ok(frame) => frame,
                                _ => continue,
                            },
                            _ => continue,
                        };
                        match frame {
                            ClientFrame::Deliver { message, .. } => {
                                let _ = sink
                                    .send(Message::text(
                                        BrokerFrame::Delivered {
                                            id: message.id.clone(),
                                        }
                                        .to_text(),
                                    ))
                                    .await;
                                let reply = answer_mcp_request(message, &orch);
                                unacked_replies.insert(reply.id.clone());
                                if is_first {
                                    delivered += 1;
                                    if delivered == 2 {
                                        if lose_call_reply {
                                            // The call was delivered and handled, but the
                                            // result never reached the caller.
                                            let _ = sink.send(Message::Close(None)).await;
                                            break;
                                        }
                                        close_after_ack = Some(reply.id.clone());
                                    }
                                }
                                let _ = sink
                                    .send(Message::text(
                                        BrokerFrame::Message { message: reply }.to_text(),
                                    ))
                                    .await;
                            }
                            ClientFrame::AckWithReceipt { id, request_id } => {
                                let accepted = unacked_replies.remove(&id);
                                let _ = sink
                                    .send(Message::text(
                                        BrokerFrame::AckResult {
                                            id: id.clone(),
                                            request_id,
                                            accepted,
                                            reason: (!accepted).then(|| "unknown reply".into()),
                                        }
                                        .to_text(),
                                    ))
                                    .await;
                                if accepted && close_after_ack.as_ref() == Some(&id) {
                                    let _ = sink.send(Message::Close(None)).await;
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        (format!("ws://{addr}"), conns)
    }

    #[tokio::test]
    async fn lost_tool_reply_does_not_trigger_a_second_dispatch() {
        let (endpoint, conns) = flaky_mcp_broker(true).await;
        let proxy = McpProxyExecutor::connect(
            &endpoint,
            "worker#mcp",
            None,
            TOKEN,
            "orchestrator",
            Duration::from_secs(3),
        )
        .await
        .unwrap();
        let call = ToolCall {
            id: "one".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "nova_click".into(),
                arguments: "{}".into(),
            },
        };
        assert!(matches!(
            proxy.execute(&call).await,
            Err(ToolError::Execution(_))
        ));
        assert_eq!(conns.load(Ordering::SeqCst), 1);
        assert_eq!(proxy.refresh_manifest().await.unwrap(), 1);
        assert_eq!(conns.load(Ordering::SeqCst), 2);
    }

    /// Worker reconnect (issue #47): after the broker connection drops mid-run,
    /// a later call transparently reconnects and succeeds instead of surfacing a
    /// permanent transport error.
    #[tokio::test]
    async fn proxy_executor_reconnects_after_transient_drop() {
        let (endpoint, conns) = flaky_mcp_broker(false).await;

        let proxy = McpProxyExecutor::connect(
            &endpoint,
            "worker#mcp",
            None,
            TOKEN,
            "orchestrator",
            Duration::from_secs(5),
        )
        .await
        .expect("proxy connects + fetches manifest");
        assert_eq!(proxy.list_tools().len(), 1);

        let call = |n: usize| ToolCall {
            id: format!("c{n}"),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "nova_click".into(),
                arguments: "{}".into(),
            },
        };

        // conn1: the first call succeeds before the (simulated) drop.
        let r1 = proxy.execute(&call(1)).await.expect("call1 on conn1");
        assert!(r1.success);

        // The second call reconnects before dispatch on the new connection.
        let r2 = tokio::time::timeout(Duration::from_secs(15), proxy.execute(&call(2)))
            .await
            .expect("call2 did not hang")
            .expect("call2 succeeds after reconnect (not a permanent error)");
        assert!(r2.success);
        assert_eq!(r2.result, "ran nova_click args={}");

        // The reconnect opened a second broker connection.
        assert!(
            conns.load(Ordering::SeqCst) >= 2,
            "worker reconnected (>=2 connections accepted), got {}",
            conns.load(Ordering::SeqCst)
        );

        // A third call on the (now healthy) reconnected connection succeeds too,
        // proving the executor is not permanently disabled by the drop.
        let r3 = proxy.execute(&call(3)).await.expect("call3 on conn2");
        assert!(r3.success);
    }
}
