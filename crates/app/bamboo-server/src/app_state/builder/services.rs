//! Order-sensitive startup work is called explicitly by assemble_host.
//! Providers stay live after startup, while the broker route is a boot snapshot.
use super::*;

// The resolver also runs in synchronous code. A configuration write must
// leave its last successful read (including an unset default) visible (#38).
fn default_workspace(config: Arc<RwLock<Config>>) -> impl Fn() -> Option<PathBuf> + Clone {
    let last_known = Arc::new(std::sync::Mutex::new(None));
    move || match config.try_read() {
        Ok(cfg) => {
            let path = cfg.get_default_work_area_path();
            if let Ok(mut cache) = last_known.lock() {
                *cache = path.clone();
            }
            path
        }
        Err(_) => last_known.lock().ok().and_then(|cache| cache.clone()),
    }
}

pub(super) fn install_workspaces(
    config: &Arc<RwLock<Config>>,
    data_dir: &std::path::Path,
) -> bamboo_agent_core::workspace_state::WorkspaceResolver {
    use bamboo_agent_core::workspace_state::{
        set_default_workspace_provider, set_workspace_root_provider, WorkspaceResolver,
        WorkspaceRootConfig,
    };

    let default = default_workspace(config.clone());
    // Recheck environment policy on each call. Fall back to this instance's
    // directory even if another host registered first (#217).
    let app_data_dir = data_dir.to_path_buf();
    let root = move || WorkspaceRootConfig {
        root: bamboo_config::paths::resolve_workspace_root_in(&app_data_dir),
        confine: bamboo_config::paths::workspace_confinement_enforced(),
    };

    // The globals remain first-registration-wins. Project preview and
    // publication retain the same coherent provider pair per host (#717).
    let resolver = WorkspaceResolver::new(default.clone(), root.clone());
    set_default_workspace_provider(Box::new(default));
    set_workspace_root_provider(Box::new(root));
    resolver
}

pub(super) async fn registry(
    config_snapshot: &Config,
    boot_provider_registry: Option<Arc<bamboo_llm::ProviderRegistry>>,
    bamboo_home_dir: &std::path::Path,
) -> Arc<bamboo_llm::ProviderRegistry> {
    if let Some(registry) = boot_provider_registry {
        // Ordinary boot selected its provider from this exact registry.
        registry
    } else {
        // Injection constructors keep their independent provider/registry.
        match bamboo_llm::ProviderRegistry::from_config(
            config_snapshot,
            bamboo_home_dir.to_path_buf(),
        )
        .await
        {
            Ok(registry) => Arc::new(registry),
            Err(e) => {
                tracing::error!("Failed to create provider registry: {}", e);
                Arc::new(
                    bamboo_llm::ProviderRegistry::from_config(
                        &Config::default(),
                        bamboo_home_dir.to_path_buf(),
                    )
                    .await
                    .expect("Cannot create even an empty provider registry"),
                )
            }
        }
    }
}

pub(super) fn model_resolver(
    config_for_resolver: Arc<RwLock<Config>>,
    registry: Arc<bamboo_llm::ProviderRegistry>,
) -> OptionalSubagentModelResolver {
    Some(
        Arc::new(
            move |subagent_type: String| -> futures::future::BoxFuture<
                'static,
                Option<bamboo_domain::ProviderModelRef>,
            > {
                let config_for_resolver = config_for_resolver.clone();
                let registry = registry.clone();
                Box::pin(async move {
                    let config_snap = config_for_resolver.read().await.clone();
                    bamboo_engine::model_config_helper::resolve_subagent_model_ref(
                        &config_snap,
                        config_snap.effective_default_provider(),
                        &registry,
                        &subagent_type,
                    )
                })
            },
        ),
    )
}

fn catalog_event(event: bamboo_skills::WorkflowCatalogEvent) -> AgentEvent {
    use bamboo_skills::WorkflowCatalogEventKind::*;
    let bamboo_skills::WorkflowCatalogEvent {
        kind,
        workflow_id,
        revision,
        scope,
        ..
    } = event;
    match kind {
        Changed => AgentEvent::WorkflowChanged {
            workflow_id,
            revision,
            scope,
        },
        Invalid => AgentEvent::WorkflowInvalid {
            workflow_id,
            revision,
            scope,
        },
        Recovered => AgentEvent::WorkflowRecovered {
            workflow_id,
            revision,
            scope,
        },
    }
}

// Bridge both instruction and orchestration catalog transitions onto
// the same durable account feed used by SSE and v2 WebSocket clients.
// The public Workflow Library unifies both kinds, so either namespace
// must invalidate clients. Catalog events are account-scoped (no
// session id).
pub(super) fn bridge_catalog(
    skill_manager: &bamboo_skills::SkillManager,
    account_sink: &Arc<bamboo_engine::events::AccountEventSink>,
) {
    let mut workflow_events = skill_manager.store().subscribe_workflow_catalog();
    let account_sink = account_sink.clone();
    tokio::spawn(async move {
        loop {
            let event = match workflow_events.recv().await {
                Ok(event) => event,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    tracing::warn!("Workflow catalog event bridge lagged by {skipped}");
                    continue;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            };

            let event = catalog_event(event);
            account_sink.record(None, &event);
        }
    });
}

pub(super) async fn reconcile_broker(
    config_snapshot: &Config,
    session_store: &Arc<SessionStoreV2>,
    tickets: &Arc<ticket_application::TicketApplication>,
    mcp_proxy_shutdown: &tokio_util::sync::CancellationToken,
) {
    // Broker receipts belong only to explicitly configured legacy routes.
    // The default local runtime must not scan/reconnect old broker receipts.
    use bamboo_engine::external_agents::actor_adapter::BrokerTerminalReceiptReconciler;
    if config_snapshot
        .subagents()
        .broker
        .as_ref()
        .is_none_or(|broker| broker.endpoint.trim().is_empty())
    {
        return;
    }

    // Recover Host-checkpointed broker terminal receipts before launching
    // pending children. The scan uses the physical canonical Child tree;
    // each ACK is bound to the saved broker identity and parent mailbox.
    // A bounded startup pass keeps an unavailable remote broker from
    // delaying the HTTP server indefinitely. The periodic pass retries
    // receipts left after that bound or a transient broker failure.
    // Route configuration stays frozen at boot. Resolve only the
    // current in-process Work service at each existing repair pass.
    let build_reconciler = {
        let store = session_store.clone();
        let boot_config = config_snapshot.clone();
        let app = tickets.clone();
        move || {
            BrokerTerminalReceiptReconciler::new(store.clone(), &boot_config)
                .with_ticket_service(app.service().ok())
        }
    };
    let broker_receipt_reconciler = build_reconciler();
    match tokio::time::timeout(
        std::time::Duration::from_secs(15),
        broker_receipt_reconciler.reconcile_once(),
    )
    .await
    {
        Ok(report) if report.candidates > 0 || report.blocked > 0 => {
            tracing::info!(
                candidates = report.candidates,
                repaired = report.repaired,
                blocked = report.blocked,
                "startup broker terminal receipt repair completed"
            );
        }
        Err(_) => tracing::warn!(
            "startup broker terminal receipt repair exceeded 15 seconds; pending receipts retained for periodic retry"
        ),
        _ => {}
    }

    let shutdown = mcp_proxy_shutdown.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(std::time::Duration::from_secs(60)) => {}
            }
            let report = build_reconciler().reconcile_once().await;
            if report.candidates > 0 || report.blocked > 0 {
                tracing::info!(
                    candidates = report.candidates,
                    repaired = report.repaired,
                    blocked = report.blocked,
                    "periodic broker terminal receipt repair completed"
                );
            }
        }
    });
}

pub(super) async fn deployer(
    config: &Arc<RwLock<Config>>,
    config_io_lock: &Arc<tokio::sync::Mutex<()>>,
    bamboo_home_dir: &std::path::Path,
    config_facade: Option<Arc<bamboo_config::ConfigFacade>>,
    account_sink: &Arc<bamboo_engine::events::AccountEventSink>,
    config_snapshot: &Config,
) -> (
    Arc<bamboo_config::CredentialStore>,
    Arc<bamboo_server_tools::FabricDeployer>,
) {
    let fabric_registry: crate::tools::DeployedRegistry =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let fabric_bamboo_bin =
        std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("bamboo"));
    let credential_store = Arc::new(bamboo_config::CredentialStore::open(bamboo_home_dir));
    let mut fabric_deployer = bamboo_server_tools::FabricDeployer::new(
        config.clone(),
        config_io_lock.clone(),
        bamboo_home_dir.to_path_buf(),
        fabric_registry,
        fabric_bamboo_bin,
    );
    if let Some(facade) = config_facade {
        let event_sink = account_sink.clone();
        fabric_deployer = fabric_deployer.with_modular_persistence(
            facade,
            credential_store.clone(),
            Arc::new(move |event| {
                let event_sink = event_sink.clone();
                let event = event.clone();
                Box::pin(async move {
                    crate::app_state::config_runtime::publish_registry_event(&event_sink, &event)
                        .await;
                })
            }),
        );
    }
    if !config_snapshot.cluster_fabric.nodes.is_empty() {
        if let Err(error) = fabric_deployer.reconcile_stale_nodes_on_boot().await {
            tracing::warn!(
                error = %error,
                "cluster-fabric boot reconcile failed; retaining the last adopted state"
            );
        }
    }
    (credential_store, Arc::new(fabric_deployer))
}

pub(super) async fn prune_session_receipts(
    session_create_operations:&crate::app_state::session_create_operations::SessionCreateOperationStore,
) {
    match session_create_operations.prune_expired().await {
        Ok(0) => {}
        Ok(deleted) => tracing::info!(
            target: "bamboo.session_create",
            phase = "retention_cleanup",
            outcome = "expired_pruned",
            deleted,
            "pruned expired session-create operation receipts"
        ),
        Err(error) => tracing::warn!(
            target: "bamboo.session_create",
            phase = "retention_cleanup",
            outcome = "cleanup_failed",
            error = %error,
            "failed to prune expired session-create operation receipts"
        ),
    }
}

pub(super) fn restore_child_approvals(
    data_dir: &std::path::Path,
    account_sink: &bamboo_engine::events::AccountEventSink,
) -> Result<bamboo_engine::external_agents::approval_registry::SharedApprovalRegistry, AppError> {
    let (approval_registry, restart_approval_events) =
        bamboo_engine::external_agents::live::initialize_durable_approvals(
            data_dir.join("approvals/child-approvals-v1.json"),
        )
        .map_err(|error| {
            AppError::InternalError(anyhow::anyhow!(
                "failed to initialize durable child approvals: {error}"
            ))
        })?;
    for event in restart_approval_events {
        account_sink.record(event.session_id(), &event);
    }

    Ok(approval_registry)
}

pub(super) fn spawn_maintenance(
    dream: bamboo_engine::auto_dream::AutoDreamContext,
    project_context_resolver: Arc<bamboo_engine::project_context::ProjectContextResolver>,
    memory_maintenance_admission: bamboo_engine::auto_dream::MemoryMaintenanceAdmission,
    ledger_store: bamboo_memory::ledger_store::LedgerStore,
    ledger_schedule_bridge: Arc<crate::schedule_app::LateBoundLedgerBridge>,
    notification_relay_deps: &crate::app_state::session_events::NotificationRelayDeps,
) {
    // The three workers share admission, storage and the provider registry.
    bamboo_engine::auto_dream::spawn_auto_dream_task_with_notices(
        dream.clone(),
        Some(project_context_resolver.as_ref().clone()),
        memory_maintenance_admission.clone(),
        ledger_store.clone(),
        notification_relay_deps.dream_notifier(),
    );
    bamboo_engine::gardener::spawn_guarded_gardener_task(
        dream.clone(),
        project_context_resolver,
        memory_maintenance_admission.clone(),
    );
    bamboo_engine::ledger_gardener::spawn_guarded_ledger_gardener_task_with_ledger(
        bamboo_engine::ledger_gardener::LedgerGardenerContext {
            dream,
            schedule_bridge: Some(ledger_schedule_bridge),
        },
        memory_maintenance_admission,
        ledger_store,
    );
}

pub(super) async fn reconcile_permissions(
    session_store: &Arc<SessionStoreV2>,
    session_repo: &bamboo_engine::SessionRepository,
    mcp_proxy_shutdown: &tokio_util::sync::CancellationToken,
) {
    let parent_permission_report =
        crate::app_state::parent_permission_reconcile::reconcile_startup(
            session_store,
            session_repo,
            mcp_proxy_shutdown,
        )
        .await;
    if parent_permission_report.denied > 0 || parent_permission_report.errors > 0 {
        tracing::info!(
            denied = parent_permission_report.denied,
            errors = parent_permission_report.errors,
            "reconciled direct-parent forced permission deadlines at startup"
        );
    }
}

pub(super) fn log_wake_recovery(wake_report: &crate::app_state::wake_reconciler::WakeReport) {
    if wake_report.attempted > 0
        || wake_report.retrying > 0
        || wake_report.blocked > 0
        || wake_report.index_remaining > 0
        || wake_report.wake_queue_depth > 0
        || wake_report.terminal_blocks > 0
    {
        tracing::info!(
            checked = wake_report.checked,
            index_remaining = wake_report.index_remaining,
            wake_queue_depth = wake_report.wake_queue_depth,
            terminal_blocks = wake_report.terminal_blocks,
            attempted = wake_report.attempted,
            retrying = wake_report.retrying,
            blocked = wake_report.blocked,
            "started durable SessionInbox wake reconciliation"
        );
    }
}

pub(super) fn reconcile_services(
    app_data_dir: PathBuf,
    service_manager: Arc<crate::service_manager::ServiceManager>,
    tool_event_router: Arc<crate::tool_event_router::ToolEventRouter>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        crate::plugin_installer::boot_reconcile_services(
            &app_data_dir,
            &service_manager,
            &tool_event_router,
        )
        .await;
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn workspace_providers_share_the_last_read_while_config_is_locked() {
        let dir = tempfile::tempdir().unwrap();
        let config = Arc::new(RwLock::new(Config::default()));
        let local = default_workspace(config.clone());
        let global = local.clone();
        let mut settings = config.write().await;
        settings.default_work_area = Some(bamboo_config::DefaultWorkAreaConfig {
            path: Some(dir.path().to_string_lossy().into_owned()),
        });
        assert_eq!(local(), None);
        drop(settings);
        assert_eq!(global().as_deref(), Some(dir.path()));

        let mut settings = config.write().await;
        settings.default_work_area = None;
        assert_eq!(local().as_deref(), Some(dir.path()));
        drop(settings);
        assert_eq!(local(), None);
        let _writing = config.write().await;
        assert_eq!(global(), None);
    }

    #[test]
    fn both_workflow_kinds_keep_catalog_transitions_and_scope() {
        use bamboo_skills::WorkflowCatalogEventKind::*;
        for public_workflow in [false, true] {
            for kind in [Changed, Invalid, Recovered] {
                let event = catalog_event(bamboo_skills::WorkflowCatalogEvent {
                    kind: kind.clone(),
                    workflow_id: "review".into(),
                    revision: 79,
                    scope: "project:demo".into(),
                    public_workflow,
                });
                let (seen, id, rev, scope) = match event {
                    AgentEvent::WorkflowChanged {
                        workflow_id,
                        revision,
                        scope,
                    } => (Changed, workflow_id, revision, scope),
                    AgentEvent::WorkflowInvalid {
                        workflow_id,
                        revision,
                        scope,
                    } => (Invalid, workflow_id, revision, scope),
                    AgentEvent::WorkflowRecovered {
                        workflow_id,
                        revision,
                        scope,
                    } => (Recovered, workflow_id, revision, scope),
                    _ => panic!("unexpected account event"),
                };
                assert_eq!(seen, kind);
                assert_eq!(
                    (id.as_str(), rev, scope.as_str()),
                    ("review", 79, "project:demo")
                );
            }
        }
    }
}
