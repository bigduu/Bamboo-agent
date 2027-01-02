use super::fingerprint::{effective_server_config, proxy_fingerprint, startup_fingerprint};
use super::generation::StartupFailure;
use super::lifecycle::RetiredRuntimeCleanup;
use super::*;
use std::collections::HashSet;

/// A staging failure never enters the caller's durable commit. A rejected
/// commit leaves the previous runtime generation authoritative.
#[derive(Debug, thiserror::Error)]
pub enum ReconcileError<E> {
    #[error("MCP runtime staging failed")]
    Stage(#[from] McpError),
    #[error("MCP commit failed")]
    Commit(E),
}

impl ReconcileError<McpError> {
    fn into_mcp(self) -> McpError {
        match self {
            Self::Stage(error) | Self::Commit(error) => error,
        }
    }
}

enum ReconcileMode<'a> {
    Startup,
    Transaction { force: &'a HashSet<String> },
}

// Only isolate failures local to one endpoint. Structural errors (including
// catalog conflicts and exhausted identities) must still abort publication.
fn startup_message(error: &McpError) -> Option<String> {
    Some(match error {
        McpError::HttpStatus { status, .. } | McpError::HttpProtocol { status, .. } => {
            format!("HTTP {status}")
        }
        McpError::Timeout(_) => "Timeout error: MCP startup".into(),
        McpError::InvalidConfig(_) => "Invalid configuration: MCP startup".into(),
        McpError::Transport(_) | McpError::Connection(_) | McpError::Disconnected => {
            "Connection error: MCP startup".into()
        }
        McpError::Protocol(_) | McpError::RemoteProtocol { .. } | McpError::Serialization(_) => {
            "Protocol error: MCP startup".into()
        }
        _ => return None,
    })
}

impl McpServerManager {
    /// Reconcile running MCP servers with the desired configuration.
    ///
    /// New and changed runtimes are fully staged before one immutable
    /// generation replaces the complete live catalog/runtime view.
    pub async fn reconcile_from_config(&self, config: &McpConfig) {
        if let Err(error) = self.reconcile_from_config_transactional(config).await {
            error!(
                phase = "config_reconcile",
                error_kind = error_kind(&error),
                error_text_len = error_text_len(&error),
                "Failed to reconcile MCP configuration transactionally"
            );
        }
    }

    /// Reconcile without evicting any working publication until every new or
    /// changed server has connected, initialized, and published its tool schema.
    pub async fn reconcile_from_config_transactional(&self, config: &McpConfig) -> Result<()> {
        self.reconcile_from_config_transactional_after(config, || async { Ok(()) })
            .await
    }

    /// Stage the next generation, run `before_publish` as the durable boundary,
    /// then complete the already-prevalidated publication in the same poll.
    pub async fn reconcile_from_config_transactional_after<F, Fut>(
        &self,
        config: &McpConfig,
        before_publish: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.reconcile_from_config_transactional_after_forcing(
            config,
            &HashSet::new(),
            before_publish,
        )
        .await
    }

    /// Transactional reconcile with explicit replacements even when effective
    /// runtime configuration is unchanged.
    pub async fn reconcile_from_config_transactional_after_forcing<F, Fut>(
        &self,
        config: &McpConfig,
        force_replacements: &HashSet<String>,
        before_publish: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.reconcile_and_commit(config, None, force_replacements, before_publish)
            .await
            .map_err(ReconcileError::into_mcp)
    }

    /// Stage a complete generation, then run the caller's commit exactly once
    /// before the swap. The receipt becomes available only after publication.
    /// On either failure path, staged transports are discarded.
    pub async fn reconcile_and_commit<T, E, Fut>(
        &self,
        config: &McpConfig,
        runtime_config: Option<&Config>,
        force_replacements: &HashSet<String>,
        before_publish: impl FnOnce() -> Fut,
    ) -> std::result::Result<T, ReconcileError<E>>
    where
        Fut: std::future::Future<Output = std::result::Result<T, E>>,
    {
        self.reconcile_generation(
            config,
            runtime_config,
            ReconcileMode::Transaction {
                force: force_replacements,
            },
            before_publish,
        )
        .await
    }

    /// Stage transports against one candidate network snapshot without changing
    /// the live global configuration before the durable publication callback.
    pub async fn reconcile_with_runtime_config_after<F, Fut>(
        &self,
        config: &McpConfig,
        runtime_config: &Config,
        before_publish: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.reconcile_and_commit(
            config,
            Some(runtime_config),
            &HashSet::new(),
            before_publish,
        )
        .await
        .map_err(ReconcileError::into_mcp)
    }

    /// Restore an already persisted configuration. Publish healthy runtimes
    /// and per-server startup errors together, never a server-by-server prefix.
    /// New writes and replacements must use the strict transactional methods.
    pub async fn initialize_from_config_after<F, Fut>(
        &self,
        config: &McpConfig,
        before_publish: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.reconcile_generation(config, None, ReconcileMode::Startup, before_publish)
            .await
            .map_err(ReconcileError::into_mcp)
    }

    async fn reconcile_generation<T, E, Fut>(
        &self,
        config: &McpConfig,
        runtime_config: Option<&Config>,
        mode: ReconcileMode<'_>,
        before_publish: impl FnOnce() -> Fut,
    ) -> std::result::Result<T, ReconcileError<E>>
    where
        Fut: std::future::Future<Output = std::result::Result<T, E>>,
    {
        let (sequence, reconcile) = self.publication_locks().await;
        let live_snapshot = if runtime_config.is_none() {
            match self.config.as_ref() {
                Some(config) => Some(config.read().await.clone()),
                None => None,
            }
        } else {
            None
        };
        let runtime_config = runtime_config.or(live_snapshot.as_ref());
        let mut seen = HashSet::new();
        for server in &config.servers {
            if server.id.trim().is_empty() {
                return Err(
                    McpError::InvalidConfig("MCP server id cannot be empty".to_string()).into(),
                );
            }
            if !seen.insert(server.id.clone()) {
                return Err(McpError::InvalidConfig(format!(
                    "duplicate MCP server id '{}'",
                    server.id
                ))
                .into());
            }
        }

        let base = self.authority.generation();
        let desired_proxy_fingerprint = runtime_config.and_then(proxy_fingerprint);
        let startup = matches!(mode, ReconcileMode::Startup)
            && base.servers.is_empty()
            && base.startup_failures.is_empty();
        let mut failures = Vec::new();
        let mut prepared = Vec::new();
        for desired in config.servers.iter().filter(|server| server.enabled) {
            let forced =
                matches!(mode, ReconcileMode::Transaction { force } if force.contains(&desired.id));
            // A failed peer must not veto an unrelated edit. Changed settings,
            // HTTP proxy changes and explicit retries still stage strictly.
            if !forced {
                if let Some(previous) = base.startup_failures.get(&desired.id) {
                    if previous.fingerprint
                        == startup_fingerprint(desired, desired_proxy_fingerprint.as_deref())?
                    {
                        continue;
                    }
                }
            }
            let needs_replacement = forced
                || base.servers.get(&desired.id).is_none_or(|publication| {
                    let runtime = &publication.runtime.runtime;
                    effective_server_config(&runtime.config) != effective_server_config(desired)
                        || matches!(runtime.config.transport, TransportConfig::StreamableHttp(_))
                            && runtime.proxy_fingerprint != desired_proxy_fingerprint
                });
            if needs_replacement {
                match self
                    .prepare_server_runtime_with_snapshot(
                        desired.clone(),
                        if startup { "startup" } else { "config reload" },
                        0,
                        runtime_config,
                    )
                    .await
                {
                    Ok(runtime) => prepared.push(runtime),
                    Err(error) if startup => {
                        let Some(message) = startup_message(&error) else {
                            return Err(error.into());
                        };
                        failures.push((
                            desired.id.clone(),
                            StartupFailure {
                                fingerprint: startup_fingerprint(
                                    desired,
                                    desired_proxy_fingerprint.as_deref(),
                                )?,
                                message,
                            },
                        ));
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }

        let desired_enabled: HashSet<&str> = config
            .servers
            .iter()
            .filter(|server| server.enabled)
            .map(|server| server.id.as_str())
            .collect();
        let removals = base
            .servers
            .keys()
            .chain(base.startup_failures.keys())
            .filter(|server_id| !desired_enabled.contains(server_id.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        let replacements = prepared
            .iter()
            .map(|prepared| prepared.publication.clone())
            .collect::<Vec<_>>();

        // Collision/history/capacity/schema/revision validation and full next
        // generation allocation all precede the durable callback.
        let mut next = self.plan_generation(&base, &replacements, &removals)?;
        let retirements = base
            .servers
            .values()
            .filter(|publication| {
                removals.contains(&publication.server_id)
                    || replacements
                        .iter()
                        .any(|replacement| replacement.server_id == publication.server_id)
            })
            .collect::<Vec<_>>();
        if !self.authority.is_current(&base) {
            return Err(
                McpError::Connection("stale MCP reconcile base generation".to_string()).into(),
            );
        }

        let mut events = Vec::new();
        for publication in &replacements {
            events.extend(self.runtime_ready_events(publication));
        }
        for (server_id, failure) in failures {
            events.push(McpEvent::ServerStatusChanged {
                server_id: server_id.clone(),
                status: ServerStatus::Error,
                error: Some(failure.message.clone()),
            });
            Arc::make_mut(&mut next)
                .startup_failures
                .insert(server_id, failure);
        }
        for server_id in removals {
            events.push(McpEvent::ServerStatusChanged {
                server_id,
                status: ServerStatus::Stopped,
                error: None,
            });
        }
        let retired = retirements
            .iter()
            .map(|publication| RetiredRuntimeCleanup {
                runtime: publication.runtime.clone(),
            })
            .collect();
        let event_batch = self.prepare_event_batch(sequence, events, retired);
        let mut candidates = prepared;
        let receipt = before_publish().await.map_err(ReconcileError::Commit)?;

        // No await or fallible operation is permitted after the durable
        // boundary. The reconcile lock proves the prevalidated base is current.
        self.publish_generation(&base, next, &mut candidates, || {
            for publication in &retirements {
                publication.retire_with_runtime();
            }
        });
        drop(reconcile);
        event_batch.activate();
        Ok(receipt)
    }

    /// Initialize the enabled configuration as one generation instead of
    /// exposing a partial server-by-server prefix.
    pub async fn initialize_from_config(&self, config: &McpConfig) {
        if let Err(error) = self
            .initialize_from_config_after(config, || async { Ok(()) })
            .await
        {
            error!(
                phase = "config_initialize",
                error_kind = error_kind(&error),
                error_text_len = error_text_len(&error),
                "Failed to initialize MCP configuration"
            );
        }
    }
}
