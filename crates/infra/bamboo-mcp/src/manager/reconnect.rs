use tokio::time::Duration;

use crate::protocol::models::JsonRpcNotification;
use crate::protocol::{InitializationFailure, InitializationResult};

use super::*;

impl McpServerManager {
    /// Health and QoS share this runtime-local singleflight. Every attempt is
    /// affine to the exact expected publication/runtime and can never reconnect
    /// a successor selected only by server id.
    pub(super) async fn attempt_reconnection(&self, expected: ExpectedPublication) -> Result<()> {
        let runtime = expected.runtime().clone();
        if runtime
            .runtime
            .reconnecting
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Ok(());
        }

        let reconnect = runtime.runtime.config.reconnect.clone();
        let mut backoff = reconnect.initial_backoff_ms;
        let mut attempt = 0u32;
        loop {
            if !self.is_current_publication(&expected) {
                runtime.runtime.reconnecting.store(false, Ordering::SeqCst);
                return Ok(());
            }
            if reconnect.max_attempts > 0 && attempt >= reconnect.max_attempts {
                let sequence = self.event_sequence_lock.clone().lock_owned().await;
                let reconcile = self.reconcile_lock.lock().await;
                if !self.is_current_publication(&expected) {
                    runtime.runtime.reconnecting.store(false, Ordering::SeqCst);
                    return Ok(());
                }
                {
                    let mut info = runtime.runtime.info.write().await;
                    info.status = ServerStatus::Error;
                    info.last_error = Some("Max reconnection attempts reached".to_string());
                    info.disconnected_at = Some(Utc::now());
                }
                let events = self.prepare_event_batch(
                    sequence,
                    vec![McpEvent::ServerStatusChanged {
                        server_id: expected.server_id().to_string(),
                        status: ServerStatus::Error,
                        error: Some("Max reconnection attempts reached".to_string()),
                    }],
                    Vec::new(),
                );
                runtime.runtime.reconnecting.store(false, Ordering::SeqCst);
                drop(reconcile);
                events.activate();
                return Err(McpError::Connection(
                    "maximum MCP reconnection attempts reached".to_string(),
                ));
            }

            attempt = attempt.saturating_add(1);
            tokio::time::sleep(Duration::from_millis(backoff)).await;
            if !self.is_current_publication(&expected) {
                runtime.runtime.reconnecting.store(false, Ordering::SeqCst);
                return Ok(());
            }

            match self.reconnect_server(expected.clone()).await {
                Ok(false) => {
                    runtime.runtime.reconnecting.store(false, Ordering::SeqCst);
                    return Ok(());
                }
                Ok(true) => {
                    runtime.runtime.reconnecting.store(false, Ordering::SeqCst);
                    return Ok(());
                }
                Err(error) => {
                    let _sequence = self.event_sequence_lock.lock().await;
                    let _reconcile = self.reconcile_lock.lock().await;
                    if !self.is_current_publication(&expected) {
                        runtime.runtime.reconnecting.store(false, Ordering::SeqCst);
                        return Ok(());
                    }
                    runtime.runtime.info.write().await.last_error = Some(error.to_string());
                    if reconnect.max_backoff_ms > backoff {
                        backoff = backoff.saturating_mul(2).min(reconnect.max_backoff_ms);
                    }
                }
            }
        }
    }

    pub(super) async fn reconnect_server(&self, expected: ExpectedPublication) -> Result<bool> {
        let restart_count = expected
            .runtime()
            .runtime
            .info
            .read()
            .await
            .restart_count
            .saturating_add(1);
        let prepared = self
            .prepare_server_runtime_with_restart(
                expected.runtime().runtime.config.clone(),
                "reconnect",
                restart_count,
            )
            .await?;
        self.publish_reconnected_runtime_if_current(expected, prepared)
            .await
    }

    pub(super) async fn publish_reconnected_runtime_if_current(
        &self,
        expected: ExpectedPublication,
        prepared: PreparedServerRuntime,
    ) -> Result<bool> {
        let sequence = self.event_sequence_lock.clone().lock_owned().await;
        let reconcile = self.reconcile_lock.lock().await;
        if !self.is_current_publication(&expected) {
            return Ok(false);
        }
        let replacement = prepared.publication().clone();
        let base = self.authority.generation();
        if !Arc::ptr_eq(
            base.servers
                .get(expected.server_id())
                .expect("validated current server"),
            &expected.publication,
        ) {
            return Ok(false);
        }
        let next = McpRuntimeGeneration::plan(
            &base,
            std::slice::from_ref(&replacement),
            &[],
            self.authority.ledger_relationship_limit,
            true,
        )?;

        let events = self.prepare_event_batch(
            sequence,
            self.runtime_ready_events(&replacement),
            Vec::new(),
        );
        let mut commit = prepared.into_commit();

        #[cfg(test)]
        self.observe_publish(PublishProbePhase::BeforeFenceAndSwap);
        self.authority.replace_prevalidated_with(&base, next, || {
            expected.publication.retire_with_runtime();
            #[cfg(test)]
            self.observe_publish(PublishProbePhase::AfterFencesBeforeSwap);
        });
        commit.mark_published();
        commit.activate();
        #[cfg(test)]
        self.observe_publish(PublishProbePhase::AfterTransferAndSwapBeforeUnlock);
        drop(reconcile);
        events.activate();
        Ok(true)
    }

    pub(super) async fn bootstrap_server_client(
        &self,
        server_id: &str,
        config: &McpServerConfig,
        phase: &'static str,
        runtime_config: Option<&Config>,
    ) -> Result<(
        McpProtocolClient,
        crate::protocol::client::Discovery,
        Option<String>,
        Option<tokio::sync::mpsc::Receiver<JsonRpcNotification>>,
    )> {
        let mut startup_stage = "transport_setup";
        let setup = async {
            let client = self.build_client(&config.transport, runtime_config)?;
            startup_stage = "initialize";
            let init_result = client
                .initialize_with_diagnostics(config.request_timeout_ms)
                .await?;
            let instructions = init_result
                .instructions
                .map(|instructions| instructions.trim().to_string())
                .filter(|instructions| !instructions.is_empty());
            startup_stage = "tools_list";
            let tools = client
                .discover_tools(config.request_timeout_ms)
                .await
                .map_err(InitializationFailure::tool_discovery)?;
            Ok::<_, InitializationFailure>((client, tools, instructions))
        }
        .await;
        let (client, tools, instructions) = setup
            .inspect_err(|failure| {
                let transport = match &config.transport {
                    TransportConfig::Stdio(_) => "stdio",
                    TransportConfig::StreamableHttp(_) => "streamable_http",
                };
                error!(
                    server_id = %diagnostic_id("server", &[server_id]), phase,
                    transport,
                    startup_stage,
                    error_kind = error_kind(&failure.error),
                    error_text_len = error_text_len(&failure.error),
                    error_reason = failure.diagnostic.reason,
                    error_summary = failure.diagnostic.summary,
                    http_status = failure.diagnostic.http_status,
                    rpc_code = failure.diagnostic.rpc_code,
                    legacy_fallback = failure.diagnostic.legacy_fallback,
                    "Failed to initialize MCP server"
                );
            })
            .map_err(|failure| failure.error)?;
        let notification_rx = client.take_notification_receiver().await;
        Ok((client, tools, instructions, notification_rx))
    }

    fn build_client(
        &self,
        transport: &TransportConfig,
        runtime_config: Option<&Config>,
    ) -> InitializationResult<McpProtocolClient> {
        let http_client = if matches!(transport, TransportConfig::StreamableHttp(_)) {
            match runtime_config {
                Some(config) => Some(bamboo_llm::http_client::build_http_client(config).map_err(
                    |_| McpError::InvalidConfig("Failed to build MCP HTTP client".to_string()),
                )?),
                None => None,
            }
        } else {
            None
        };
        crate::transports::build_client(transport, http_client)
    }
}
