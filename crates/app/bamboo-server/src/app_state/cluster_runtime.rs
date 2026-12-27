//! Host-owned broker services shared by startup and live cluster adoption.
//! The configuration transaction serializes first-node activation with deploy,
//! and the Host mutex also excludes shutdown. Native Child routing is independent.

use super::{builder::maybe_embed_broker, Config, McpServerManager};
use bamboo_server_tools::FabricDeployer;
use std::{path::Path, sync::Arc};
use tokio::task::JoinHandle;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};

type Task = AbortOnDropHandle<()>;

pub(super) struct EmbeddedBroker {
    listener: Task,
    gc: Task,
}

impl EmbeddedBroker {
    pub(super) fn new(listener: JoinHandle<()>, gc: JoinHandle<()>) -> Self {
        Self {
            listener: Task::new(listener),
            gc: Task::new(gc),
        }
    }
}

pub(super) struct ClusterRuntime {
    embedded: Option<EmbeddedBroker>,
    proxy: Option<Task>,
    monitor: Option<Task>,
    manager: Arc<McpServerManager>,
    deployer: Arc<FabricDeployer>,
    shutdown: CancellationToken,
}

impl ClusterRuntime {
    pub(super) fn new(
        embedded: Option<EmbeddedBroker>,
        manager: Arc<McpServerManager>,
        deployer: Arc<FabricDeployer>,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            embedded,
            proxy: None,
            monitor: None,
            manager,
            deployer,
            shutdown,
        }
    }

    /// Prepare only the adopted candidate. A rejected mutation must never open
    /// a listener. An explicit broker.json keeps the same precedence as at boot.
    pub(super) async fn prepare_nodes(&mut self, candidate: &mut Config, dir: &Path) {
        if !self.shutdown.is_cancelled()
            && !candidate.cluster_fabric.nodes.is_empty()
            && candidate.subagents().broker.is_none()
            && self.embedded.is_none()
        {
            self.embedded = maybe_embed_broker(candidate, dir).await;
        }
    }

    /// Start the proxy once per broker, including legacy routes without nodes.
    /// The monitor reads its cadence from the published cluster configuration.
    pub(super) async fn start_services(&mut self, config: &Config) {
        let Some(broker) = config
            .subagents()
            .broker
            .as_ref()
            .filter(|broker| !broker.endpoint.trim().is_empty())
        else {
            return;
        };
        if self.shutdown.is_cancelled() {
            return;
        }
        self.proxy.get_or_insert_with(|| {
            start_proxy(config, broker.clone(), &self.manager, self.shutdown.clone())
        });
        if self.monitor.is_none() && !config.cluster_fabric.nodes.is_empty() {
            self.monitor = self
                .deployer
                .clone()
                .spawn_health_monitor()
                .await
                .map(Task::new);
        }
    }

    /// Abort and join before returning, even when an embedder retains AppState.
    pub(super) async fn stop(&mut self) {
        let (listener, gc) = match self.embedded.take() {
            Some(bus) => (Some(bus.listener), Some(bus.gc)),
            None => (None, None),
        };
        for task in [self.monitor.take(), self.proxy.take(), listener, gc]
            .into_iter()
            .flatten()
        {
            task.abort();
            let _ = task.await;
        }
    }

    #[cfg(test)]
    pub(super) fn is_idle(&self) -> bool {
        self.embedded.is_none() && self.proxy.is_none() && self.monitor.is_none()
    }
}

fn start_proxy(
    config_snapshot: &Config,
    broker: bamboo_config::BrokerClientConfig,
    mcp_manager: &Arc<McpServerManager>,
    shutdown: CancellationToken,
) -> Task {
    let backend: std::sync::Arc<dyn bamboo_agent_core::tools::ToolExecutor> = std::sync::Arc::new(
        bamboo_mcp::executor::McpToolExecutor::new(mcp_manager.clone(), mcp_manager.tool_index()),
    );

    // Build the orchestrator-side per-role MCP tool allowlist from
    // config (issue #54). Enforcement lives HERE — never in the
    // worker-facing `McpProxyConfig` a deployed worker receives —
    // because a worker self-declaring its own allowlist would be
    // insecure (it could simply claim to be unrestricted). Validate
    // configured tool names against THIS backend's real, live tool
    // set so a typo in `config.json` is surfaced at boot instead of
    // silently granting nothing for the intended tool.
    let role_entries: Vec<(String, Vec<String>)> = config_snapshot
        .subagents()
        .mcp_role_allowlist
        .iter()
        .map(|e| (e.role.clone(), e.tools.clone()))
        .collect();
    if role_entries.is_empty() {
        // Default behavior unchanged (issue #54 item 5): no policy
        // configured -> every role sees/can call every proxied
        // tool. Logged once here at boot (not per-request) so an
        // operator can tell the restriction is opt-in rather than
        // silently absent.
        tracing::info!(
            "mcp proxy: no subagents.mcp_role_allowlist configured — every worker \
                         role sees/can call the full host-bound MCP tool set (opt in a role \
                         policy in config.json to scope tools per role; see issue #54)"
        );
    }
    // NOTE: `init_mcp_manager` connects MCP servers in a background
    // task so the HTTP API stays responsive at boot — this backend's
    // `list_tools()` can legitimately be empty here if that task
    // hasn't finished yet. `from_config` treats an empty set as "skip
    // tool-name validation" rather than flagging every configured
    // tool as an unknown typo, so warn separately here when that
    // race means validation was effectively skipped.
    let known_tools: std::collections::HashSet<String> = backend
        .list_tools()
        .into_iter()
        .map(|t| t.function.name)
        .collect();
    if !role_entries.is_empty() && known_tools.is_empty() {
        tracing::warn!(
            "mcp role allowlist: the orchestrator's MCP tool set was empty at \
                         policy-load time (servers may still be connecting in the background) — \
                         skipped tool-name typo validation for subagents.mcp_role_allowlist"
        );
    }
    let allowlist = std::sync::Arc::new(bamboo_broker::RoleToolAllowlist::from_config(
        role_entries,
        &known_tools,
    ));
    AbortOnDropHandle::new(tokio::spawn(async move {
        let me = bamboo_broker::AgentRef {
            session_id: bamboo_broker::ORCHESTRATOR_ID.to_string(),
            role: Some("orchestrator".into()),
        };
        bamboo_broker::serve_mcp_proxy_supervised_on(
            bamboo_broker::BrokerTarget::new(&broker.endpoint, broker.tls_ca_cert.as_deref()),
            me,
            &broker.token,
            backend,
            allowlist,
            shutdown,
        )
        .await;
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_state::AppState;
    use bamboo_config::{
        ClusterNodeCredentialIntents, DeployProfile, Node, NodePlacement, TrustLevel,
    };
    use std::collections::BTreeMap;

    async fn add_node(
        state: &AppState,
        revision: u64,
        id: &'static str,
    ) -> Result<(), crate::error::AppError> {
        state
            .update_cluster_fabric_credentials(
                revision,
                BTreeMap::from([(id.into(), ClusterNodeCredentialIntents::clear_all())]),
                move |cfg| {
                    cfg.cluster_fabric.nodes.push(Node {
                        id: id.into(),
                        label: id.into(),
                        placement: NodePlacement::Local,
                        trust_level: TrustLevel::Trusted,
                        deploy: DeployProfile::default(),
                        state: None,
                        enabled: true,
                    });
                    Ok(())
                },
            )
            .await
            .map(|_| ())
    }

    fn owned_tasks(runtime: &ClusterRuntime) -> [tokio::task::AbortHandle; 4] {
        let bus = runtime.embedded.as_ref().unwrap();
        [
            bus.listener.abort_handle(),
            bus.gc.abort_handle(),
            runtime.proxy.as_ref().unwrap().abort_handle(),
            runtime.monitor.as_ref().unwrap().abort_handle(),
        ]
    }

    #[tokio::test]
    async fn concurrent_node_commits_share_services_until_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path().into()).await.unwrap();
        assert!(add_node(&state, 42, "stale").await.is_err());
        assert!(state.cluster_runtime.lock().await.is_idle());

        let (a, b) = tokio::join!(add_node(&state, 0, "a"), add_node(&state, 0, "b"));
        assert_ne!(a.is_ok(), b.is_ok());
        let handles = owned_tasks(&*state.cluster_runtime.lock().await);
        let broker = state
            .config
            .read()
            .await
            .subagents()
            .broker
            .clone()
            .unwrap();
        add_node(&state, 1, "c").await.unwrap();
        let live = state.config.read().await;
        assert_eq!(
            live.subagents().broker.as_ref().unwrap().endpoint,
            broker.endpoint
        );
        assert!(!bamboo_engine::external_agents::runtime::uses_legacy_default_child_runtime(&live));
        assert!(live.subagents().schedulable_placements.is_empty());
        assert!(live
            .cluster_fabric
            .nodes
            .iter()
            .all(|node| node.state.is_none()));
        drop(live);
        for (original, current) in handles
            .iter()
            .zip(owned_tasks(&*state.cluster_runtime.lock().await))
        {
            assert_eq!(original.id(), current.id());
            assert!(!original.is_finished());
        }
        let address = broker.endpoint.strip_prefix("ws://").unwrap();
        assert!(tokio::net::TcpStream::connect(address).await.is_ok());
        state.shutdown().await;
        assert!(handles.iter().all(|handle| handle.is_finished()));
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
        assert!(state.cluster_runtime.lock().await.is_idle());
    }

    #[tokio::test]
    async fn first_node_honors_external_broker_even_when_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("broker.json");
        std::fs::write(&path, "invalid").unwrap();
        let state = AppState::new(dir.path().into()).await.unwrap();
        add_node(&state, 0, "a").await.unwrap();
        assert!(state.cluster_runtime.lock().await.is_idle());
        assert!(state.config.read().await.subagents().broker.is_none());
        std::fs::write(
            &path,
            r#"{"endpoint":"ws://127.0.0.1:1","token":"fixture"}"#,
        )
        .unwrap();
        add_node(&state, 1, "b").await.unwrap();
        let broker = state
            .config
            .read()
            .await
            .subagents()
            .broker
            .clone()
            .unwrap();
        assert_eq!(broker.endpoint, "ws://127.0.0.1:1");
        let services = state.cluster_runtime.lock().await;
        assert!(services.embedded.is_none());
        assert!(services.proxy.is_some());
        assert!(services.monitor.is_some());
        drop(services);
        assert!(!dir.path().join("broker").exists());
        state.shutdown().await;
        assert!(state.cluster_runtime.lock().await.is_idle());
    }
}
