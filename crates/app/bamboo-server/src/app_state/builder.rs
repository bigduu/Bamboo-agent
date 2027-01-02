use super::cluster_runtime::EmbeddedBroker;
use super::init::{
    build_connect_manager, build_provider_handles_with_injected, build_spawn_scheduler,
    init_mcp_manager, init_metrics_service, init_schedule_store, init_skill_manager,
    init_storage_with_root_child_budget, load_permission_checker, spawn_session_map_cleanup_task,
};
use super::tools::{build_base_tools, build_root_tools};
use super::*;
use crate::handlers::agent::plugin::HeadlessDiscovery;
use crate::tool_event_router::{CombinedToolEventPublisher, ToolEventRouter};
use crate::tools::OptionalSubagentModelResolver;
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::workspace_state;
use bamboo_domain::poison::recover_silently;
use bamboo_llm::ProviderRegistry;
#[cfg(not(test))]
use bamboo_memory::memory_store::{resolve_jiandu_data_root, BAMBOO_JIANDU_DATA_DIR_ENV};
use bamboo_plugin_protocol::{NoopToolEventPublisher, ToolEventPublisher};

async fn init_account_event_sink(
    events_dir: PathBuf,
) -> std::io::Result<Arc<bamboo_engine::events::AccountEventSink>> {
    // Recovery takes the same blocking file lock as journal publishers. Keep
    // their runtime available while the complete constructor waits on it.
    tokio::task::spawn_blocking(move || bamboo_engine::events::AccountEventSink::new(events_dir))
        .await
        .map_err(std::io::Error::other)?
}

#[cfg(test)]
#[path = "account_journal_tests.rs"]
mod account_journal_tests;

#[derive(Clone, Copy)]
enum HostStartup {
    Normal,
    IsolatedAcp,
    PersistentAcp,
    ManagedUpdate,
    #[cfg(test)]
    LegacyIngress,
    #[cfg(test)]
    BrowserPages,
}

impl HostStartup {
    fn start_inbox_reconciler(self) -> bool {
        match self {
            Self::Normal | Self::ManagedUpdate | Self::IsolatedAcp | Self::PersistentAcp => true,
            #[cfg(test)]
            Self::LegacyIngress => false,
            #[cfg(test)]
            Self::BrowserPages => true,
        }
    }

    fn browser_manager(self, root: PathBuf) -> crate::browser::BrowserManager {
        #[cfg(test)]
        if matches!(self, Self::BrowserPages) {
            return crate::browser::BrowserManager::with_fixture_profile_root(root);
        }
        crate::browser::BrowserManager::with_profile_root(root)
    }

    fn manages_updates(self) -> bool {
        matches!(self, Self::ManagedUpdate)
    }
}

fn default_app_state_memory_store(
    bamboo_home_dir: &std::path::Path,
) -> Result<bamboo_memory::memory_store::MemoryStore, AppError> {
    #[cfg(test)]
    {
        let root = bamboo_home_dir.join("jiandu");
        tracing::info!(
            target: "bamboo.memory",
            mode = "test-isolated",
            root = %root.display(),
            "selected Jiandu data root"
        );
        Ok(bamboo_memory::memory_store::MemoryStore::new(root))
    }
    #[cfg(not(test))]
    {
        let _ = bamboo_home_dir;
        let selection = resolve_jiandu_data_root(std::env::var_os(BAMBOO_JIANDU_DATA_DIR_ENV))
            .map_err(|message| anyhow::anyhow!(message))?;
        let mode = selection.mode();
        let root = selection.into_path();
        tracing::info!(
            target: "bamboo.memory",
            mode,
            root = %root.display(),
            "selected Jiandu data root"
        );
        Ok(bamboo_memory::memory_store::MemoryStore::new(root))
    }
}

async fn load_provider_registry(
    config: &Config,
    data_dir: &std::path::Path,
) -> Arc<ProviderRegistry> {
    let registry = match ProviderRegistry::from_config(config, data_dir.to_owned()).await {
        Ok(registry) => registry,
        Err(e) => {
            tracing::error!("Failed to create provider registry: {}", e);
            ProviderRegistry::from_config(&Config::default(), data_dir.to_owned())
                .await
                .expect("Cannot create even an empty provider registry")
        }
    };
    Arc::new(registry)
}

async fn reconcile_startup_metrics(
    store: &SessionStoreV2,
    metrics: &MetricsService,
) -> Result<(), AppError> {
    let mut startup = bamboo_metrics::metrics_service::StartupSessions::default();
    for entry in store.list_index_entries().await {
        if let Some(session) = store
            .load_session(&entry.id)
            .await
            .map_err(AppError::StorageError)?
        {
            startup.observe(session);
        }
    }
    startup.reconcile(metrics, &[]).await.map_err(|error| {
        AppError::InternalError(anyhow::anyhow!(
            "Failed to reconcile stale metrics state on startup: {error}"
        ))
    })
}

async fn resume_children(child_adapter: &crate::tools::ChildSessionAdapter) {
    if let Err(error) = child_adapter.reconcile_child_steering().await {
        tracing::warn!(%error, "failed to reconcile Child steering on startup");
    }

    // Recover an accepted auto-run after a crash between its durable save,
    // queue admission, and worker reservation. Draft children have no
    // launch intent, and the scheduler fences any stale generation again.
    if let Err(error) = child_adapter.reconcile_pending_child_launches().await {
        tracing::warn!(%error, "failed to reconcile pending child launches on startup");
    }
}

struct HostInputs {
    acp_project: Option<bamboo_domain::ProjectId>,
    bamboo_home_dir: PathBuf,
    // Normal hosts colocate configuration and durable state. An isolated ACP
    // connection supplies a separate root before any session store is opened.
    data_dir: PathBuf,
    config: Config,
    provider: Arc<dyn LLMProvider>,
    boot_provider_handle_available: bool,
    boot_provider_registry: Option<Arc<ProviderRegistry>>,
    config_facade: Option<Arc<bamboo_config::ConfigFacade>>,
    tool_event_publisher: Arc<dyn ToolEventPublisher>,
    memory_store: bamboo_memory::memory_store::MemoryStore,
    startup: HostStartup,
}

impl HostInputs {
    fn injected(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
        memory_store: bamboo_memory::memory_store::MemoryStore,
    ) -> Self {
        Self {
            acp_project: None,
            data_dir: bamboo_home_dir.clone(),
            bamboo_home_dir,
            config,
            provider,
            boot_provider_handle_available: false,
            boot_provider_registry: None,
            config_facade: None,
            tool_event_publisher: Arc::new(NoopToolEventPublisher),
            memory_store,
            startup: HostStartup::Normal,
        }
    }

    fn start(self) -> impl std::future::Future<Output = Result<AppState, AppError>> {
        // Only the current phase is polled. Dropping the caller still cancels startup.
        Box::pin(AppState::build_host(Box::new(self)))
    }
}

/// Only successful storage initialization permits service assembly.
struct StorageReady {
    inputs: Box<HostInputs>,
    session_store: Arc<SessionStoreV2>,
    storage: Arc<dyn Storage>,
    boot_application_inputs: super::config_application::ApplicationInputs,
    config_application: Arc<std::sync::RwLock<super::config_application::ConfigApplicationState>>,
}

#[cfg(test)]
impl AppState {
    pub(crate) async fn for_test(home: impl Into<PathBuf>) -> Self {
        Self::new(home.into())
            .await
            .expect("initialize test app state")
    }

    pub(crate) async fn test_data(home: impl Into<PathBuf>) -> actix_web::web::Data<Self> {
        actix_web::web::Data::new(Self::for_test(home).await)
    }
}

impl AppState {
    /// Create unified app state with direct provider access
    ///
    /// This eliminates the proxy pattern where we created an AgentAppState
    /// that called back to web_service via HTTP. Now we have direct provider access.
    ///
    /// # Arguments
    ///
    /// * `bamboo_home_dir` - Bamboo home directory containing all application data.
    ///   This is the root directory (e.g., `${HOME}/.bamboo`) that contains:
    ///   - config.json: Configuration file
    ///   - sessions/: Conversation history
    ///   - skills/: Skill definitions
    ///   - workflows/: Workflow definitions
    ///   - cache/: Cached data
    ///   - runtime/: Runtime files
    ///   - workspaces/: Default per-session workspace dirs (issue #217) — a
    ///     session with no configured/explicit workspace gets
    ///     `workspaces/{session_id}` here instead of the server process's
    ///     cwd. Overridable via `BAMBOO_WORKSPACE_ROOT`.
    ///   - subagents/: Local actor sub-agent fabric discovery + isolated
    ///     per-child storage (issue #217) — replaces the old
    ///     `env::temp_dir()/bamboo-subagents` default.
    ///
    /// # Returns
    ///
    /// A fully initialized AppState with all components ready for use.
    /// # Example
    ///
    /// ```rust,no_run
    /// use bamboo_server::app_state::AppState;
    /// use std::path::PathBuf;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let state = AppState::new(PathBuf::from("/path/to/bamboo-data-dir"))
    ///         .await
    ///         .expect("failed to initialize app state");
    ///     let provider = state.get_provider().await;
    ///     let _models = provider.list_models().await.ok();
    /// }
    /// ```
    pub async fn new(bamboo_home_dir: PathBuf) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        Self::new_with_memory_store(bamboo_home_dir, memory_store).await
    }

    /// Load provider, permissions and settings from the selected home while
    /// keeping sessions, their indexes, recovery and memory connection-local.
    /// The ACP owner must retain the temporary directory through shutdown.
    pub async fn new_for_isolated_acp(
        bamboo_home_dir: PathBuf,
        runtime: &tempfile::TempDir,
    ) -> Result<Self, AppError> {
        Self::isolated_acp(
            bamboo_home_dir,
            runtime.path(),
            HostStartup::IsolatedAcp,
            None,
        )
        .await
    }

    /// Use a dedicated scheduler-owned runtime across ACP processes. The
    /// caller checks its location and holds its exclusive lock through shutdown.
    pub async fn new_for_persistent_acp(
        bamboo_home_dir: PathBuf,
        runtime: &std::path::Path,
    ) -> Result<Self, AppError> {
        Self::isolated_acp(bamboo_home_dir, runtime, HostStartup::PersistentAcp, None).await
    }

    /// The launcher selects the Project. ACP protocol messages can never
    /// select another Project or open the personal session store.
    pub async fn new_for_project_acp(
        bamboo_home_dir: PathBuf,
        runtime: &std::path::Path,
        persistent: bool,
        project: bamboo_domain::ProjectId,
    ) -> Result<Self, AppError> {
        let startup = if persistent {
            HostStartup::PersistentAcp
        } else {
            HostStartup::IsolatedAcp
        };
        Self::isolated_acp(bamboo_home_dir, runtime, startup, Some(project)).await
    }

    async fn isolated_acp(
        bamboo_home_dir: PathBuf,
        runtime: &std::path::Path,
        startup: HostStartup,
        project: Option<bamboo_domain::ProjectId>,
    ) -> Result<Self, AppError> {
        let bamboo_home_dir = std::path::absolute(bamboo_home_dir)
            .map_err(|error| AppError::InternalError(error.into()))?;
        let root = runtime
            .canonicalize()
            .map_err(|error| AppError::InternalError(error.into()))?;
        bamboo_config::paths::init_isolated_dirs(root.clone(), bamboo_home_dir.clone())
            .map_err(|error| AppError::InternalError(error.into()))?;
        let memory = bamboo_memory::memory_store::MemoryStore::new(root.join("jiandu"));
        Self::new_with_runtime_root(
            bamboo_home_dir,
            Some((root, project)),
            memory,
            startup,
            None,
        )
        .await
    }

    /// Only the owner of a one-shot CLI may overlap read-only npm discovery
    /// with local startup. Dropping the returned work cancels pending lookups.
    pub async fn new_for_headless(
        bamboo_home_dir: PathBuf,
    ) -> Result<(Self, HeadlessDiscovery), AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        let mut discovery = HeadlessDiscovery::default();
        let state = Self::new_with_memory_store_and_startup(
            bamboo_home_dir,
            memory_store,
            HostStartup::Normal,
            Some(&mut discovery),
        )
        .await?;
        Ok((state, discovery))
    }

    pub(crate) async fn new_for_managed_update(bamboo_home_dir: PathBuf) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        Self::new_with_memory_store_and_startup(
            bamboo_home_dir,
            memory_store,
            HostStartup::ManagedUpdate,
            None,
        )
        .await
    }

    /// Create a server state with one explicit Jiandu store shared by the tool,
    /// prompt, Dream, gardener, metrics, and maintenance paths.
    pub async fn new_with_memory_store(
        bamboo_home_dir: PathBuf,
        memory_store: bamboo_memory::memory_store::MemoryStore,
    ) -> Result<Self, AppError> {
        Self::new_with_memory_store_and_startup(
            bamboo_home_dir,
            memory_store,
            HostStartup::Normal,
            None,
        )
        .await
    }

    /// Exercise real Chromium across HTTP and Root tools using disposable
    /// profiles. The unit-test process cannot create native storage images.
    #[cfg(test)]
    pub(crate) async fn new_for_browser_pages(bamboo_home_dir: PathBuf) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        Self::new_with_memory_store_and_startup(
            bamboo_home_dir,
            memory_store,
            HostStartup::BrowserPages,
            None,
        )
        .await
    }

    /// Isolate the synchronous legacy Inbox consumer from background recovery.
    /// Normal constructors and owned-Root/recovery fixtures keep recovery enabled.
    #[cfg(test)]
    pub(crate) async fn new_for_legacy_queued_ingress_test(
        bamboo_home_dir: PathBuf,
    ) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        Self::new_with_memory_store_and_startup(
            bamboo_home_dir,
            memory_store,
            HostStartup::LegacyIngress,
            None,
        )
        .await
    }

    fn new_with_memory_store_and_startup(
        bamboo_home_dir: PathBuf,
        memory_store: bamboo_memory::memory_store::MemoryStore,
        startup: HostStartup,
        discovery: Option<&mut HeadlessDiscovery>,
    ) -> impl std::future::Future<Output = Result<Self, AppError>> + '_ {
        Self::new_with_runtime_root(bamboo_home_dir, None, memory_store, startup, discovery)
    }

    async fn new_with_runtime_root(
        bamboo_home_dir: PathBuf,
        runtime_dir: Option<(PathBuf, Option<bamboo_domain::ProjectId>)>,
        memory_store: bamboo_memory::memory_store::MemoryStore,
        startup: HostStartup,
        discovery: Option<&mut HeadlessDiscovery>,
    ) -> Result<Self, AppError> {
        // Plugin receipts and managed commands must have stable absolute paths
        // even when --data-dir is relative to the launch directory.
        let bamboo_home_dir = std::path::absolute(bamboo_home_dir)
            .map_err(|error| AppError::InternalError(error.into()))?;
        // Ensure all helpers that rely on `core::paths::bamboo_dir()` see the same
        // directory as the server runtime.
        let (data_dir, acp_project) =
            runtime_dir.unwrap_or_else(|| (bamboo_home_dir.clone(), None));
        bamboo_config::paths::init_bamboo_dir(data_dir.clone());

        // Complete the recoverable legacy split before any runtime component
        // reads configuration, then keep this facade as the process authority.
        // A malformed legacy document or an unrecoverable pending legacy
        // transaction must not make the server exit: retain the compatibility
        // loader's recovered/LKG view for this process so the recovery API can
        // still repair or confirm it. Healthy layouts never take that fallback.
        let config_started = std::time::Instant::now();
        let (config, config_facade) = match bamboo_config::ConfigFacade::open_or_migrate(
            &bamboo_home_dir,
        ) {
            Ok(facade) => {
                let facade = Arc::new(facade);
                let config =
                    super::config_runtime::load_facade_effective_config(&facade, &bamboo_home_dir);
                (config, Some(facade))
            }
            Err(error) => {
                if bamboo_config::modular_authority_boundary_present(&bamboo_home_dir)
                    .unwrap_or(true)
                {
                    return Err(AppError::InternalError(anyhow::anyhow!(
                        "modular configuration authority is unavailable: {error}"
                    )));
                }
                tracing::warn!(
                    error = %error,
                    "modular configuration facade is unavailable; retaining recovered legacy authority"
                );
                (
                    Config::from_data_dir_without_publish(Some(bamboo_home_dir.clone())),
                    None,
                )
            }
        };
        config.publish_env_vars();
        tracing::debug!(target: "bamboo.team_timing", phase = "host_config",
            elapsed_us = config_started.elapsed().as_micros() as u64, "Host configuration loaded");
        if let (Some(discovery), Some(facade)) = (discovery, &config_facade) {
            *discovery = HeadlessDiscovery::begin(&bamboo_home_dir, &config.plugin_trust, facade);
        }

        // Loud, unmissable startup signal: `plugin_trust.enforcement: off`
        // silently affects EVERY future `bamboo plugin install`/`update`
        // (URL sources skip the host allowlist, signature, and checksum
        // layers with no per-install flag needed — see
        // `bamboo_server::plugin_source`'s module docs), not just one
        // command invocation, so it gets its own warning here at boot in
        // addition to the per-install warning `fetch_manifest_bundle` logs
        // for each individual insecure install. The live config-apply paths
        // (`update_config`/`replace_config`) emit the SAME warning on a flip
        // to `Off`, so no trigger — boot, `bamboo config set`, or an HTTP
        // config PATCH — can relax it silently.
        if config.plugin_trust.enforcement_is_off() {
            super::config_runtime::warn_plugin_trust_enforcement_off();
        }

        let provider_registry = load_provider_registry(&config, &bamboo_home_dir).await;

        let default_provider = provider_registry.get_default();
        let boot_provider_handle_available = default_provider.is_some();
        let provider = default_provider.unwrap_or_else(|| {
            let default_provider_name = provider_registry.default_provider_name();
            let message = if config.has_provider_instances() {
                format!(
                    "Default provider instance '{}' is not available or failed to initialize",
                    default_provider_name
                )
            } else {
                format!(
                    "Provider '{}' is not available or failed to initialize",
                    config.provider
                )
            };
            Arc::new(UnconfiguredProvider { message }) as Arc<dyn LLMProvider>
        });

        HostInputs {
            acp_project,
            bamboo_home_dir,
            data_dir,
            config,
            provider,
            boot_provider_handle_available,
            boot_provider_registry: Some(provider_registry),
            config_facade,
            tool_event_publisher: Arc::new(NoopToolEventPublisher),
            memory_store,
            startup,
        }
        .start()
        .await
    }

    /// Create unified app state with a specific provider
    ///
    /// Allows injecting a custom LLM provider instead of creating
    /// one from configuration. Useful for testing and custom deployments.
    ///
    /// # Arguments
    ///
    /// * `bamboo_home_dir` - Bamboo home directory containing all application data
    /// * `config` - Application configuration
    /// * `provider` - Pre-configured LLM provider implementation
    ///
    /// # Returns
    ///
    /// A fully initialized AppState with the provided provider.
    pub async fn new_with_provider(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
    ) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        Self::new_with_provider_and_memory_store(bamboo_home_dir, config, provider, memory_store)
            .await
    }

    #[cfg(test)]
    pub(super) async fn new_with_test_provider_at_startup(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
    ) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        Self::new_with_single_provider_and_memory_store(
            bamboo_home_dir,
            config,
            provider,
            memory_store,
        )
        .await
    }

    /// Start a Host with the supplied provider as the sole initial registry
    /// entry. Recovery may start a model turn before the constructor returns.
    /// Use this when that turn must use the same provider as interactive runs.
    /// An explicit later configuration reload can replace the registry.
    pub async fn new_with_single_provider_and_memory_store(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
        memory_store: bamboo_memory::memory_store::MemoryStore,
    ) -> Result<Self, AppError> {
        let provider_name = config.provider.clone();
        let registry = Arc::new(ProviderRegistry::new(
            std::collections::HashMap::from([(provider_name.clone(), provider.clone())]),
            provider_name,
        ));
        let inputs = HostInputs {
            boot_provider_registry: Some(registry),
            ..HostInputs::injected(bamboo_home_dir, config, provider, memory_store)
        };
        inputs.start().await
    }

    /// Preserve the genuine legacy Inbox consumer while injecting a local
    /// provider. Only the existing recovery switch differs from normal setup.
    #[cfg(test)]
    pub(crate) async fn new_with_provider_for_legacy_ingress_test(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
    ) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        let inputs = HostInputs {
            startup: HostStartup::LegacyIngress,
            ..HostInputs::injected(bamboo_home_dir, config, provider, memory_store)
        };
        inputs.start().await
    }

    #[cfg(test)]
    pub(crate) async fn new_with_provider_for_managed_update_test(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
    ) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        let inputs = HostInputs {
            startup: HostStartup::ManagedUpdate,
            ..HostInputs::injected(bamboo_home_dir, config, provider, memory_store)
        };
        inputs.start().await
    }

    /// Inject both provider and memory explicitly for isolated Host embeddings.
    pub async fn new_with_provider_and_memory_store(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
        memory_store: bamboo_memory::memory_store::MemoryStore,
    ) -> Result<Self, AppError> {
        HostInputs::injected(bamboo_home_dir, config, provider, memory_store)
            .start()
            .await
    }

    /// Create a server state with an instance-local tool-event publisher.
    /// Existing constructors retain the no-op publisher and unchanged behavior.
    pub async fn new_with_provider_and_tool_event_publisher(
        bamboo_home_dir: PathBuf,
        config: Config,
        provider: Arc<dyn LLMProvider>,
        tool_event_publisher: Arc<dyn ToolEventPublisher>,
    ) -> Result<Self, AppError> {
        let memory_store = default_app_state_memory_store(&bamboo_home_dir)?;
        let inputs = HostInputs {
            tool_event_publisher,
            ..HostInputs::injected(bamboo_home_dir, config, provider, memory_store)
        };
        inputs.start().await
    }

    async fn build_host(inputs: Box<HostInputs>) -> Result<Self, AppError> {
        let boot_application_inputs = super::config_application::ApplicationInputs::boot(
            &inputs.config,
            inputs.config_facade.as_deref(),
        );
        let config_application = Arc::new(std::sync::RwLock::new(
            super::config_application::ConfigApplicationState::new(&boot_application_inputs),
        ));
        let root_child_budget = bamboo_storage::RootChildBudget {
            max_descendants: inputs.config.subagents().max_descendants_per_root,
            max_active: inputs.config.subagents().max_admitted_per_root,
            max_births: inputs.config.subagents().max_child_births_per_root,
            max_activations: inputs.config.subagents().max_child_activations_per_root,
        };
        let storage_started = std::time::Instant::now();
        let (session_store, storage) =
            init_storage_with_root_child_budget(&inputs.data_dir, root_child_budget).await?;
        tracing::debug!(target: "bamboo.team_timing", phase = "host_storage",
            elapsed_us = storage_started.elapsed().as_micros() as u64, "Session storage ready");
        Self::start_assembly(StorageReady {
            inputs,
            session_store,
            storage,
            boot_application_inputs,
            config_application,
        })
        .await
    }

    // Construct this future outside the storage phase's poll frame, in all profiles.
    fn start_assembly(
        ready: StorageReady,
    ) -> impl std::future::Future<Output = Result<Self, AppError>> {
        Box::pin(Self::assemble_host(ready))
    }

    async fn assemble_host(ready: StorageReady) -> Result<Self, AppError> {
        let StorageReady {
            inputs,
            session_store,
            storage,
            boot_application_inputs,
            config_application,
        } = ready;
        let HostInputs {
            acp_project,
            bamboo_home_dir,
            data_dir,
            config,
            provider,
            boot_provider_handle_available,
            boot_provider_registry,
            config_facade,
            tool_event_publisher,
            memory_store,
            startup,
        } = *inputs;
        let session_create_operations =
            Arc::new(super::session_create_operations::SessionCreateOperationStore::new(&data_dir));
        let mutation_idempotency =
            Arc::new(super::mutation_idempotency::MutationIdempotencyStore::default());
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
        let project_store = Arc::new(
            bamboo_projects::ProjectStore::open(&data_dir)
                .and_then(|store| match acp_project {
                    Some(id) => store.with_isolated_project(&bamboo_home_dir, id),
                    None => Ok(store),
                })
                .map_err(|error| {
                    anyhow::anyhow!("failed to initialize Project registry: {error}")
                })?,
        );
        let persistence = Arc::new(LockedSessionStore::new(storage.clone()));
        let file_session_inbox = Arc::new(bamboo_storage::FileSessionInbox::new(
            session_store.clone(),
            bamboo_domain::SessionInboxLimits::default(),
        ));
        let session_inbox: Arc<dyn bamboo_domain::SessionInboxPort> = file_session_inbox.clone();
        let session_activation_router = if startup.manages_updates() {
            bamboo_engine::SessionActivationRouter::new_for_managed_update()
        } else {
            bamboo_engine::SessionActivationRouter::new()
        };
        let mcp_proxy_shutdown = tokio_util::sync::CancellationToken::new();
        let shutdown_on_drop = mcp_proxy_shutdown.clone().drop_guard();
        let session_messenger = Arc::new(
            bamboo_engine::SessionMessenger::new(
                storage.clone(),
                session_inbox.clone(),
                session_activation_router.clone(),
            )
            .with_mcp_task_host_shutdown(mcp_proxy_shutdown.clone()),
        );

        // In-memory session cache (shared across handlers and background jobs).
        let sessions: bamboo_engine::SessionCache = Arc::default();

        // Native Children use the same-process Tokio runtime and need no broker.
        // Only existing explicit process/remote configuration enables the legacy
        // mailbox bus; a stale broker.json or fabric directory does not opt in.
        let mut config = config;
        // An isolated connection must never take over another Host's
        // receivers or reconcile its live deployment records on startup.
        let isolated = matches!(
            startup,
            HostStartup::IsolatedAcp | HostStartup::PersistentAcp
        );
        // Reopening a scheduler-owned store must not launch a prior turn or
        // child before the client explicitly resumes and submits new input.
        // Retain the live adapters for work created during this connection.
        let recover_work = !matches!(startup, HostStartup::PersistentAcp);
        let embedded_broker = if isolated {
            config.subagents_mut().broker = None;
            config.connect.platforms.clear();
            None
        } else {
            maybe_embed_broker(&mut config, &data_dir).await
        };

        let config = Arc::new(RwLock::new(config));
        let memory_store = memory_store
            .with_plugin_home(data_dir.clone(), config.clone())
            .with_plugin_authority(config_facade.clone());
        // Build one coherent configured-default/root provider pair. The process
        // globals below intentionally remain first-registration-wins, while
        // this AppState retains the same pair for instance-scoped Project
        // preview and post-persistence publication (#717).
        //
        // The default closure reads the LIVE in-memory config, not a fresh
        // disk-reading Config::new() (#38). `try_read` never blocks (the
        // resolver is called from sync code); on write-lock contention it
        // returns the last successful value rather than transiently falling
        // back to another source.
        let live_default_workspace = {
            let config_for_workspace = config.clone();
            let last_known = Arc::new(std::sync::Mutex::new(None));
            move || match config_for_workspace.try_read() {
                Ok(cfg) => {
                    let path = cfg.get_default_work_area_path();
                    if let Ok(mut cache) = last_known.lock() {
                        *cache = path.clone();
                    }
                    path
                }
                Err(_) => last_known.lock().ok().and_then(|cache| cache.clone()),
            }
        };

        // Issue #217: the root provider re-reads operator env policy on every
        // call. Its no-override fallback is this AppState's own data directory,
        // not the unrelated process-global bamboo_dir that another test state
        // may have registered first.
        let live_workspace_root = {
            let app_data_dir = data_dir.clone();
            move || workspace_state::WorkspaceRootConfig {
                root: bamboo_config::paths::resolve_workspace_root_in(&app_data_dir),
                confine: bamboo_config::paths::workspace_confinement_enforced(),
            }
        };

        let workspace_resolver = workspace_state::WorkspaceResolver::new(
            live_default_workspace.clone(),
            live_workspace_root.clone(),
        );

        workspace_state::set_default_workspace_provider(Box::new(live_default_workspace));
        workspace_state::set_workspace_root_provider(Box::new(live_workspace_root));

        let (permission_checker, permission_section) =
            load_permission_checker(&bamboo_home_dir).await?;
        let permission_io_lock = Arc::new(tokio::sync::Mutex::new(()));
        let notification_service = Arc::new(bamboo_notification::NotificationService::new(
            bamboo_home_dir.join("notification_preferences.json"),
        ));
        let managed_lifecycle_hooks = startup
            .manages_updates()
            .then(super::update_admission::UntrackedUpdateAdmission::default);
        let session_watchers = super::watchers::SessionWatchers::with_lifecycle_hook_admission(
            managed_lifecycle_hooks.clone(),
        );
        let (mcp_manager, _legacy_mcp_bootstrap) =
            init_mcp_manager(config.clone(), &bamboo_home_dir);
        // Both consumers need the configured paths and neither depends on
        // the other's store. Join them before starting metrics recovery.
        let (skill_manager, metrics_service) = tokio::join!(
            init_skill_manager(&bamboo_home_dir),
            init_metrics_service(&data_dir),
        );
        let metrics_service = metrics_service?;

        // Service input and ToolEvent routing share one AppState-owned
        // lifecycle. The router is built before the tool surfaces so every
        // executor receives the production publisher from its first call;
        // it remains inert until install/boot reconciliation declares sinks.
        let service_manager = Arc::new(crate::service_manager::ServiceManager::new());
        let tool_event_router = ToolEventRouter::new(service_manager.clone());
        let tool_event_publisher: Arc<dyn ToolEventPublisher> = Arc::new(
            CombinedToolEventPublisher::new(tool_event_router.clone(), tool_event_publisher),
        );

        bamboo_domain::future::boxed_for_debug(|| {
            reconcile_startup_metrics(&session_store, &metrics_service)
        })
        .await?;

        let agent_runners: Arc<RwLock<HashMap<String, AgentRunner>>> =
            Arc::new(RwLock::new(HashMap::new()));
        let live_retry = Arc::new(super::live_retry::LiveRetryBridge::default());
        // NOTE: the idle-eviction sweep for `agent_runners` is spawned below,
        // once `session_event_senders` also exists, so it can drop both maps'
        // entries for a completed session together (issue #346).

        let process_registry = Arc::new(ProcessRegistry::new());
        // Only the explicit injection constructors have no boot registry.
        // Keep the exact supplied Arc as a Host-side source tag; a neighboring
        // managed registry must not turn this injected provider into a Host route.
        let initial_injected_provider = boot_provider_registry.is_none().then(|| provider.clone());
        let (provider_lock, provider_handle) =
            build_provider_handles_with_injected(provider, initial_injected_provider.clone());

        // Initialize multi-provider registry (for features.provider_model_ref).
        let config_snapshot = config.read().await;
        let provider_registry = if let Some(registry) = boot_provider_registry {
            // Ordinary boot selected its provider from this exact registry.
            registry
        } else {
            // Injection constructors keep their independent provider/registry.
            load_provider_registry(&config_snapshot, &bamboo_home_dir).await
        };
        if boot_provider_handle_available
            && super::config_application::boot_provider_is_complete(
                &config_snapshot,
                &provider_registry,
            )
        {
            recover_silently(config_application.write()).record_applied(
                super::config_application::ConfigConsumer::ProviderRuntime,
                &boot_application_inputs,
            );
        }
        drop(config_snapshot);

        let provider_router = Arc::new(bamboo_llm::ProviderModelRouter::new(
            provider_registry.clone(),
        ));
        let model_catalog = Arc::new(bamboo_llm::ModelCatalogService::new(
            provider_registry.clone(),
        ));

        // Long-lived session event senders map (UI subscriptions + background tasks).
        // Declared before `build_base_tools` (moved up from its original spot below)
        // because the `notify` tool overlaid there needs it to broadcast onto a
        // session's live channel — see `app_state::tools::build_base_tools`.
        let session_event_senders: Arc<RwLock<HashMap<String, broadcast::Sender<AgentEvent>>>> =
            Arc::new(RwLock::new(HashMap::new()));
        let actor_event_hub = Arc::new(super::actor_events::ActorEventHub::default());

        // Shared bundle of always-on notification relay deps (see
        // `session_events::NotificationRelayDeps`). Built once and cloned into
        // every entry point that starts a relay directly at execution time —
        // the schedule manager, the root child-session adapter, and the
        // guardian child-session adapter below — so they can never drift.
        let notification_relay_deps = crate::app_state::session_events::NotificationRelayDeps {
            notification_service: notification_service.clone(),
            session_event_senders: session_event_senders.clone(),
            session_watchers: session_watchers.clone(),
            config: config.clone(),
        };

        // The `ledger` tool needs the schedule store (built further down) to
        // sync reminders; hand it a late-bound bridge now and bind it below.
        let ledger_schedule_bridge =
            Arc::new(crate::schedule_app::LateBoundLedgerBridge::default());

        // The runtime and skill tools must share one cache-aware coordinator.
        // Session setup publishes this run's resolved skill allowlist through it
        // before the model can call load_skill.
        let session_repo = bamboo_engine::SessionRepository::new(
            sessions.clone(),
            storage.clone(),
            persistence.clone(),
        )
        .with_root_actor_directory(session_store.clone());

        // Account-scoped durable change feed. It is initialized before the
        // Project tool surface so non-HTTP Project mutations publish the same
        // replayable events as the REST API.
        let account_sink = init_account_event_sink(data_dir.join("events"))
            .await
            .map_err(|e| {
                anyhow::anyhow!("failed to initialize account change-feed journal: {e}")
            })?;
        let project_resource_watcher = super::project_watcher::ProjectResourceWatcher::start(
            project_store.clone(),
            account_sink.clone(),
            std::time::Duration::from_millis(120),
        )
        .map_err(|error| anyhow::anyhow!("failed to start Project resource watcher: {error}"))?;

        // Build one creation service before shared tools. Both the generic
        // caller port and Supervisor controls retain this same durable writer.
        let project_context_source = Arc::new(
            crate::project_context::ProjectStoreContextSource::new(project_store.clone())
                .with_session_storage(storage.clone()),
        );
        let project_context_resolver = Arc::new(
            bamboo_engine::project_context::ProjectContextResolver::new_with_workspace_resolver(
                project_context_source.clone(),
                workspace_resolver.clone(),
            ),
        );
        let root_creator = Arc::new(super::supervised_root_create::SupervisedRootCreator {
            store: session_store.clone(),
            operations: session_create_operations.clone(),
            projects: project_store.clone(),
            workspace: workspace_resolver.clone(),
            project_context: project_context_resolver.clone(),
            config: config.clone(),
            repo: session_repo.clone(),
            messenger: session_messenger.clone(),
            account: account_sink.clone(),
        });
        let diagnostics = Arc::new(crate::tools::diagnostics::DiagnosticsSource::default());
        let workflow_workspace_scope_guard =
            Arc::new(crate::workflow::WorkflowWorkspaceScopeGuard::default());
        let workspace_handoffs = Arc::new(
            crate::skill_runtime::WorkspaceHandoffs::new(storage.clone(), agent_runners.clone())
                .with_actor_directory(session_store.clone()),
        );
        let discussions = crate::discussions::Discussions::new(
            &data_dir,
            storage.clone(),
            session_inbox.clone(),
            session_activation_router.clone(),
        );
        let official_plugins = Arc::new(crate::handlers::agent::plugin::OfficialPlugins::default());
        let directory = Arc::new(
            super::running_session_directory::ProjectRunningSessionDirectory {
                storage: storage.clone(),
                messenger: session_messenger.clone(),
                router: session_activation_router.clone(),
                runners: agent_runners.clone(),
                scheduler: Default::default(),
            },
        );
        let (base_tools, native_tool_ceiling) = build_base_tools(
            config.clone(),
            permission_checker.clone(),
            mcp_manager.clone(),
            skill_manager.clone(),
            session_repo.clone(),
            session_store.clone(),
            storage.clone(),
            data_dir.clone(),
            notification_service.clone(),
            session_event_senders.clone(),
            session_watchers.clone(),
            ledger_schedule_bridge.clone(),
            project_store.clone(),
            account_sink.clone(),
            workspace_resolver.clone(),
            tool_event_publisher.clone(),
            memory_store
                .clone()
                .with_interactive_activation(official_plugins.clone()),
            session_messenger.clone(),
            directory.clone(),
            Some(root_creator.caller_port()),
            diagnostics.clone(),
            workflow_workspace_scope_guard.clone(),
            workspace_handoffs.clone(),
            discussions.clone(),
        );

        // The workflow engine executes against the base tool surface. The
        // caller-facing workflow_run tool is overlaid onto the root surface
        // later, preventing a workflow from recursively dispatching itself.
        let workflow_runs = crate::workflow::WorkflowRunAccess::new_with_permission_config(
            &data_dir,
            base_tools.clone(),
            skill_manager.clone(),
            session_repo.clone(),
            permission_checker.permission_config(),
        )
        .await
        .map_err(|error| anyhow::anyhow!(error))?
        .with_project_scope(project_store.clone(), workspace_resolver.clone());
        workflow_workspace_scope_guard
            .bind(&workflow_runs)
            .map_err(|error| anyhow::anyhow!(error))?;

        // Idle-evict completed runners together with their paired session event
        // senders (issue #346). Spawned here (not next to `agent_runners`) so it
        // owns handles to both maps.
        spawn_session_map_cleanup_task(
            agent_runners.clone(),
            session_event_senders.clone(),
            session_watchers.clone(),
            sessions.clone(),
            None,
        );

        // Bridge both instruction and orchestration catalog transitions onto
        // the same durable account feed used by SSE and v2 WebSocket clients.
        // The public Workflow Library unifies both kinds, so either namespace
        // must invalidate clients. Catalog events are account-scoped (no
        // session id).
        {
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
                    let event = match event.kind {
                        bamboo_skills::WorkflowCatalogEventKind::Changed => {
                            AgentEvent::WorkflowChanged {
                                workflow_id: event.workflow_id,
                                revision: event.revision,
                                scope: event.scope,
                            }
                        }
                        bamboo_skills::WorkflowCatalogEventKind::Invalid => {
                            AgentEvent::WorkflowInvalid {
                                workflow_id: event.workflow_id,
                                revision: event.revision,
                                scope: event.scope,
                            }
                        }
                        bamboo_skills::WorkflowCatalogEventKind::Recovered => {
                            AgentEvent::WorkflowRecovered {
                                workflow_id: event.workflow_id,
                                revision: event.revision,
                                scope: event.scope,
                            }
                        }
                    };
                    account_sink.record(None, &event);
                }
            });
        }
        let (approval_registry, restart_approval_events) =
            bamboo_engine::external_agents::live::initialize_durable_approvals(
                data_dir.join("approvals/child-approvals-v1.json"),
            )
            .map_err(|error| {
                anyhow::anyhow!("failed to initialize durable child approvals: {error}")
            })?;
        for event in restart_approval_events {
            account_sink.record(event.session_id(), &event);
        }

        // Sub-agents are full agents with the full toolset (no per-role tool
        // trimming): the child tool surface is the plain base tools.
        let child_tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = base_tools.clone();

        // Unified agent runtime (shared resources for all execution paths).
        // default_tools = base_tools (builtin + MCP + memory + skills) as a safe fallback.
        // Interactive execution paths pass an explicit tool surface override:
        // root sessions use ToolSurface::Root; child sessions use ToolSurface::Child.
        let mut agent_builder = bamboo_engine::Agent::builder()
            .storage(storage.clone())
            .persistence(Arc::new(session_repo.clone()))
            .session_inbox(session_inbox.clone())
            .activation_router(session_activation_router.clone())
            .session_messenger(session_messenger.clone())
            .attachment_reader(session_store.clone())
            .skill_manager(skill_manager.clone())
            .metrics_collector(metrics_service.collector())
            .config(config.clone())
            .provider(provider_handle.clone())
            .memory_store(memory_store.clone())
            .default_tools(base_tools.clone())
            .project_context_resolver(project_context_resolver.clone());
        if let Some(facade) = &config_facade {
            agent_builder =
                agent_builder.model_limits_section(facade.registry().model_limits.clone());
        }
        if let Some(permission_config) = permission_checker.permission_config() {
            agent_builder = agent_builder.permission_config(permission_config);
        }
        let agent = Arc::new(
            agent_builder
                .build()
                .expect("agent runtime should be fully configured")
                .with_session_model_selection(provider_registry.clone(), sessions.clone()),
        );

        // Only Host-owned Connect and Schedule use the mutable default
        // provider for a dedicated Gold run. Their cloned Agent tracks each
        // actual main dispatch; HTTP and direct SDK contracts stay separate.
        let host_gold_origin = super::host_gold_origin::origin_resolver(
            provider_registry.clone(),
            initial_injected_provider.clone(),
        );
        let non_http_agent = Arc::new(agent.with_host_gold_origin_resolver(host_gold_origin));

        let child_completion_coordinator = Arc::new(
            bamboo_engine::ChildCompletionCoordinator::new(
                storage.clone(),
                persistence.clone(),
                sessions.clone(),
                agent_runners.clone(),
                session_event_senders.clone(),
                agent.clone(),
                config.clone(),
                provider_registry.clone(),
                provider_router.clone(),
                data_dir.clone(),
                Some(account_sink.inbox()),
            )
            .with_root_account_sink(account_sink.clone())
            .with_conditions(Arc::new(
                crate::handlers::agent::worktrees::delivery::ForgeConditions,
            )),
        );
        let host_spawner = Arc::downgrade(&child_completion_coordinator);
        session_activation_router
            .set_host_spawner(host_spawner)
            .await;

        // Initialize sub-session spawn scheduler (async background jobs).
        let config_snapshot = config.read().await.clone();
        let memory_maintenance_admission =
            bamboo_engine::auto_dream::MemoryMaintenanceAdmission::for_host(&mcp_proxy_shutdown);
        let managed_update_runtime = managed_lifecycle_hooks.map(|lifecycle_hooks| {
            super::planned_update::ManagedUpdateRuntime {
                routes: super::planned_update::HostRoutes::capture(&config_snapshot),
                memory: memory_maintenance_admission.clone(),
                lifecycle_hooks,
            }
        });

        let parent_question_coordinator = Arc::new(
            super::parent_question_reconcile::ParentQuestionCoordinator::new(
                session_store.clone(),
                session_repo.clone(),
                session_messenger.clone(),
                project_store.clone(),
                mcp_proxy_shutdown.clone(),
            ),
        );
        let parent_approval_reviewer = Arc::new(
            crate::app_state::parent_approval_reviewer::ParentAgentApprovalReviewer::new(
                session_repo.clone(),
                provider_router.clone(),
                session_messenger.clone(),
                project_store.clone(),
            )
            .with_canonical_store(
                session_store.clone(),
                permission_checker.permission_config(),
            )
            .with_shutdown_token(mcp_proxy_shutdown.clone())
            .with_question_coordinator(parent_question_coordinator.clone()),
        );
        let codex_run_tokens = Arc::new(crate::codex_run_tokens::CodexRunTokenRegistry::default());
        let external_runner =
            bamboo_engine::external_agents::runtime::build_external_child_runner_with_native_tool_ceiling(
                &config_snapshot,
                config.clone(),
                Some(approval_registry.clone()),
                Some(parent_approval_reviewer.clone()),
                permission_checker.permission_config(),
                Some(codex_run_tokens.clone()),
                native_tool_ceiling,
            );
        external_runner.set_session_inbox_runtime(Some(
            bamboo_engine::execution::spawn::SessionInboxRuntimeBinding {
                router: session_activation_router.clone(),
                inbox: session_inbox.clone(),
                storage: storage.clone(),
                persistence: persistence.clone(),
                parent_question_lock: Some(persistence.clone()),
            },
        ));
        external_runner.set_local_task_runtime(Some(
            bamboo_engine::external_agents::local_task::LocalTaskRuntime {
                agent: agent.clone(),
                tools: child_tools.clone(),
                provider_router: Some(provider_router.clone()),
                app_data_dir: Some(data_dir.clone()),
                sessions_cache: sessions.clone(),
            },
        ));
        external_runner.set_actor_directory_store(Some(session_store.clone()));
        external_runner.set_actor_event_observer(Some(actor_event_hub.clone()));
        // Broker receipts belong only to explicitly configured legacy routes.
        // The default local runtime must not scan/reconnect old broker receipts.
        if config_snapshot
            .subagents()
            .broker
            .as_ref()
            .is_some_and(|broker| !broker.endpoint.trim().is_empty())
        {
            // Recover Host-checkpointed broker terminal receipts before launching
            // pending children. The scan uses the physical canonical Child tree;
            // each ACK is bound to the saved broker identity and parent mailbox.
            // A bounded startup pass keeps an unavailable remote broker from
            // delaying the HTTP server indefinitely. The periodic pass retries
            // receipts left after that bound or a transient broker failure.
            let build_broker_receipt_reconciler = {
                let store = session_store.clone();
                let boot_config = config_snapshot.clone();
                move || {
                    bamboo_engine::external_agents::actor_adapter::BrokerTerminalReceiptReconciler::new(
                        store.clone(),
                        &boot_config,
                    )
                }
            };
            let broker_receipt_reconciler = build_broker_receipt_reconciler();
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
            {
                let build_reconciler = build_broker_receipt_reconciler;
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
        }
        let spawn_scheduler = build_spawn_scheduler(
            agent.clone(),
            child_tools,
            sessions.clone(),
            agent_runners.clone(),
            session_event_senders.clone(),
            external_runner.clone(),
            Some(provider_router.clone()),
            Some(child_completion_coordinator.clone()),
            Some(data_dir.clone()),
            Some(account_sink.inbox()),
            Some(Arc::new(
                crate::app_state::session_events::NotificationRelayLaunchHook::new(
                    notification_relay_deps.clone(),
                ),
            )),
        );
        directory
            .scheduler
            .set(Arc::downgrade(&spawn_scheduler))
            .expect("running directory is assembled once");
        child_completion_coordinator
            .set_spawn_scheduler(&spawn_scheduler)
            .await;

        let tools_with_task = base_tools.clone();

        let schedule_store = init_schedule_store(&data_dir).await?;

        // Bind the ledger's reminder bridge now that the schedule store exists.
        ledger_schedule_bridge
            .bind(Arc::new(crate::schedule_app::ScheduleLedgerBridge::new(
                schedule_store.clone(),
            )))
            .await;

        let schedule_runtime = crate::schedule_app::manager::ScheduleRuntime::new(
            non_http_agent.clone(),
            config.clone(),
            provider_registry.clone(),
        );
        // A scheduler owns dispatch for the private store. Stop the internal
        // ticker before its initial due-work scan without shutting down MCP.
        let schedule_shutdown = if recover_work {
            mcp_proxy_shutdown.clone()
        } else {
            let disabled = tokio_util::sync::CancellationToken::new();
            disabled.cancel();
            disabled
        };
        let schedule_manager = Arc::new(super::ScheduleManager::new_with_shutdown(
            crate::schedule_app::ScheduleContext {
                schedule_store: schedule_store.clone(),
                workflow_runs: Some(workflow_runs.clone()),
                agent: schedule_runtime.agent,
                tools: tools_with_task.clone(),
                permission_config: permission_checker.permission_config(),
                sessions_cache: sessions.clone(),
                agent_runners: agent_runners.clone(),
                session_event_senders: session_event_senders.clone(),
                account_feed_inbox: Some(account_sink.inbox()),
                root_account_sink: Some(account_sink.clone()),
                persistence: persistence.clone(),
                app_data_dir: Some(data_dir.clone()),
                trigger_engine: crate::schedule_app::default_trigger_engine(),
                project_store: project_store.clone(),
                workspace_resolver: workspace_resolver.clone(),
                notification_relay: notification_relay_deps.clone(),
                resolve_run_config: schedule_runtime.resolve_run_config,
            },
            schedule_shutdown,
            Some((
                child_completion_coordinator.clone(),
                config.clone(),
                provider_registry.clone(),
            )),
        ));

        if recover_work {
            let ledger_store = account_sink.ledger_store(data_dir.clone());
            let dream = bamboo_engine::auto_dream::AutoDreamContext {
                session_store: session_store.clone(),
                storage: storage.clone(),
                memory: memory_store.clone(),
                provider: provider_handle.clone(),
                config: config.clone(),
                provider_registry: provider_registry.clone(),
            };
            bamboo_engine::auto_dream::spawn_auto_dream_task_with_notices(
                dream.clone(),
                Some(project_context_resolver.as_ref().clone()),
                memory_maintenance_admission.clone(),
                ledger_store.clone(),
                notification_relay_deps.dream_notifier(),
            );

            // Background memory "gardener": opt-in blob remediation + near-duplicate
            // consolidation. No-op cost unless `memory.gardener_enabled` /
            // `memory.dedup_gardener_enabled` is set; an empty prefilter makes zero LLM calls.
            bamboo_engine::gardener::spawn_guarded_gardener_task(
                dream.clone(),
                project_context_resolver.clone(),
                memory_maintenance_admission.clone(),
            );

            // Background ledger gardener: expiry + record↔schedule reconciliation
            // are deterministic and free; distillation uses the background model
            // and no-ops without one. The bridge handle is already bound above.
            bamboo_engine::ledger_gardener::spawn_guarded_ledger_gardener_task_with_ledger(
                bamboo_engine::ledger_gardener::LedgerGardenerContext {
                    dream,
                    schedule_bridge: Some(ledger_schedule_bridge.clone()),
                },
                memory_maintenance_admission,
                ledger_store,
            );
        }

        let config_for_resolver = config.clone();
        let subagent_model_resolver: OptionalSubagentModelResolver = {
            let registry = provider_registry.clone();
            Some(Arc::new(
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
            ))
        };

        // Config-write io-lock + the shared Remote Cluster Fabric deploy engine.
        // The engine is built once and shared by the HTTP handlers (via AppState)
        // and the `cluster` agent tool, so both use ONE worker registry.
        let config_io_lock = Arc::new(tokio::sync::Mutex::new(()));
        let fabric_registry: crate::tools::DeployedRegistry =
            Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let fabric_bamboo_bin =
            std::env::current_exe().unwrap_or_else(|_| std::path::PathBuf::from("bamboo"));
        let credential_store = Arc::new(bamboo_config::CredentialStore::open(&bamboo_home_dir));
        let mut fabric_deployer = bamboo_server_tools::FabricDeployer::new(
            config.clone(),
            config_io_lock.clone(),
            bamboo_home_dir.clone(),
            fabric_registry,
            fabric_bamboo_bin,
        );
        if let Some(facade) = config_facade.clone() {
            let event_sink = account_sink.clone();
            fabric_deployer = fabric_deployer.with_modular_persistence(
                facade,
                credential_store.clone(),
                Arc::new(move |event| {
                    let event_sink = event_sink.clone();
                    let event = event.clone();
                    Box::pin(async move {
                        super::config_runtime::publish_registry_event(&event_sink, &event).await;
                    })
                }),
            );
        }
        if !isolated && !config_snapshot.cluster_fabric.nodes.is_empty() {
            if let Err(error) = fabric_deployer.reconcile_stale_nodes_on_boot().await {
                tracing::warn!(
                    error = %error,
                    "cluster-fabric boot reconcile failed; retaining the last adopted state"
                );
            }
        }
        let fabric_deployer = Arc::new(fabric_deployer);
        let mut cluster_runtime = cluster_runtime::ClusterRuntime::new(
            embedded_broker,
            mcp_manager.clone(),
            fabric_deployer.clone(),
            mcp_proxy_shutdown.clone(),
        );
        if !isolated {
            cluster_runtime.start_services(&config_snapshot).await;
        }
        let cluster_runtime = Arc::new(tokio::sync::Mutex::new(cluster_runtime));

        let browser = Arc::new(startup.browser_manager(data_dir.join("browser-profiles")));
        let fresh_sync = Arc::new(super::fresh_sync::FreshSyncRegistry::default());
        let approval_runtime = super::approval_handoff::ApprovalRuntime::default();
        let root_run = Arc::new(super::supervised_root_run::SupervisedRootRunController {
            approval_runtime: approval_runtime.clone(),
            store: session_store.clone(),
            inbox: file_session_inbox.clone(),
            router: session_activation_router.clone(),
            runners: agent_runners.clone(),
            live_retry: live_retry.clone(),
            fresh_sync: fresh_sync.clone(),
        });

        // Root tools and host services share dependencies, but each needs
        // its own parent wait slots and recovered launch tracking.
        let new_child_adapter = || {
            Arc::new(crate::tools::ChildSessionAdapter {
                browser: Some(browser.clone()),
                session_store: session_store.clone(),
                storage: storage.clone(),
                persistence: persistence.clone(),
                session_messenger: Some(session_messenger.clone()),
                scheduler: crate::tools::child_session_adapter::SchedulerBinding::Host(
                    Arc::downgrade(&spawn_scheduler),
                ),
                sessions_cache: sessions.clone(),
                agent_runners: agent_runners.clone(),
                session_event_senders: session_event_senders.clone(),
                subagent_model_resolver: subagent_model_resolver.clone(),
                config: config.clone(),
                project_store: Some(project_store.clone()),
                workspace_resolver: workspace_resolver.clone(),
                parent_wait_slots: Arc::new(dashmap::DashMap::new()),
                recovered_launches: Arc::new(dashmap::DashMap::new()),
            })
        };
        let (tools, canonical_subagent_tool) = build_root_tools(
            tools_with_task.clone(),
            schedule_store.clone(),
            schedule_manager.clone(),
            session_store.clone(),
            storage.clone(),
            new_child_adapter(),
            session_messenger.clone(),
            root_creator,
            root_run,
            config.clone(),
            provider_registry.clone(),
            config_snapshot.subagents().broker.clone(),
            fabric_deployer.clone(),
            project_store.clone(),
            workspace_resolver.clone(),
            parent_approval_reviewer,
        );
        external_runner.set_canonical_subagent_tool(Some(canonical_subagent_tool));
        let editor = Arc::new(std::sync::OnceLock::new());
        let tools = crate::tools::extensions::overlay(tools, editor.clone(), skill_manager.clone());
        let workflow_run_tool =
            Arc::new(crate::workflow::WorkflowRunTool::new(workflow_runs.clone()));
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> = Arc::new(
            crate::tools::OverlayToolExecutor::new(tools, workflow_run_tool),
        );
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> =
            Arc::new(crate::tools::OverlayToolExecutor::new(
                tools,
                Arc::new(crate::tools::BrowserTool::new(browser.clone())),
            ));
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> =
            Arc::new(crate::tools::OverlayToolExecutor::new(
                tools,
                Arc::new(crate::tools::BrowserEvalTool::new(browser.clone())),
            ));
        let proactive_shutdown = mcp_proxy_shutdown.child_token();
        let personal_followups = super::personal_followups::PersonalFollowups::new(
            &data_dir,
            storage.clone(),
            config.clone(),
            provider_registry.clone(),
            session_activation_router.clone(),
            &account_sink,
            proactive_shutdown.clone(),
        );
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> =
            Arc::new(crate::tools::OverlayToolExecutor::new(
                tools,
                Arc::new(super::personal_followups::PersonalFollowupTool(
                    Arc::downgrade(&personal_followups),
                )),
            ));
        use super::dubhive_tickets::{Operation, TicketTool, TicketTurns};
        let ticket_turns = Arc::new(TicketTurns::default());
        let dubhive = Arc::new(crate::handlers::agent::projects::dubhive::Hub::new(
            &data_dir,
        ));
        // Resume paired devices without waiting for a browser. An ACP child
        // must never open a second copy of the Host's dispatch journals.
        if !isolated && dubhive.has_devices() {
            let hub = dubhive.clone();
            tokio::spawn(async move {
                if hub.call(serde_json::json!({"op":"resume"})).await.is_err() {
                    tracing::warn!("Dubhive device startup failed. Retry from Lotus.");
                }
            });
        }
        let operations: &[Operation] = if isolated {
            &[Operation::Followup]
        } else {
            &[Operation::List, Operation::Get, Operation::Create]
        };
        let mut tools = tools;
        for &op in operations {
            tools = Arc::new(crate::tools::OverlayToolExecutor::new(
                tools,
                Arc::new(TicketTool {
                    storage: storage.clone(),
                    op,
                    turns: ticket_turns.clone(),
                    hub: dubhive.clone(),
                    access: config.clone(),
                }),
            ));
        }
        let paced_loops = Arc::new(super::paced_loop::PacedLoops::new(
            session_store.clone(),
            persistence.clone(),
            sessions.clone(),
            session_inbox.clone(),
            child_completion_coordinator.clone(),
        ));
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> =
            Arc::new(crate::tools::OverlayToolExecutor::new(
                tools,
                Arc::new(super::paced_loop::SessionLoopTool::new(Arc::downgrade(
                    &paced_loops,
                ))),
            ));
        let tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor> =
            Arc::new(crate::tools::OverlayToolExecutor::new(
                tools,
                Arc::new(super::paced_loop::ScheduleLoopWakeupTool::new(
                    Arc::downgrade(&paced_loops),
                )),
            ));

        child_completion_coordinator
            .set_root_tools(tools.clone())
            .await;

        let tool_factory =
            crate::tools::ToolSurfaceFactory::new(base_tools, tools_with_task, tools);

        let session_repo = bamboo_engine::SessionRepository::new(
            sessions.clone(),
            storage.clone(),
            persistence.clone(),
        )
        .with_root_actor_directory(session_store.clone());

        external_runner.set_local_child_skill_factory(Some(Arc::new(
            crate::local_child_skills::ServerChildSkillFactory::new(
                skill_manager.clone(),
                config.clone(),
                session_repo.clone(),
                project_store.clone(),
                permission_checker.clone(),
                tool_factory.clone(),
            ),
        )));

        let skill_producer = crate::skill_runtime::ServerMainSkillProducer::new(
            skill_manager.clone(),
            config.clone(),
            session_repo.clone(),
            project_store.clone(),
            storage.clone(),
            permission_checker.clone(),
            tool_factory.clone(),
        )
        .with_runners(agent_runners.clone())
        .with_workspace_handoffs(workspace_handoffs.clone())
        .with_root_observer(child_completion_coordinator.root_tool_surface_observer());
        child_completion_coordinator.set_reserved_root_execution_adapter(Arc::new(
            move |agent, session, reservation, tools| {
                if !crate::skill_runtime::registered_main(session) {
                    return Ok((agent, tools));
                }
                skill_producer
                    .bind(agent, session, reservation, tools)
                    .map_err(|error| bamboo_agent_core::AgentError::Tool(error.to_string()))
            },
        ));

        // Resolve expired, canonical direct-parent forced asks before any
        // SessionInbox reactivation can admit an old parent request. A restart
        // cannot restore the previous process's live approval scope, so this
        // pass only records Deny terminals; it never sends a child grant.
        let parent_permission_report = super::parent_permission_reconcile::reconcile_startup(
            &session_store,
            &session_repo,
            &mcp_proxy_shutdown,
        )
        .await;
        if parent_permission_report.denied > 0 || parent_permission_report.errors > 0 {
            tracing::info!(
                denied = parent_permission_report.denied,
                errors = parent_permission_report.errors,
                "reconciled direct-parent forced permission deadlines at startup"
            );
        }

        // A Child checkpoint is the durable outbox. The first paced pass
        // begins immediately and retries stable parent Inbox delivery and
        // terminal fanout after process restart.
        if recover_work {
            parent_question_coordinator.spawn();
        }

        let observer_subscriptions = Arc::new(
            super::observer_subscriptions::ObserverSubscriptionCoordinator::new(
                session_store.clone(),
                file_session_inbox,
                session_activation_router.clone(),
                storage.clone(),
                spawn_scheduler.supports_native_task_execution(),
            ),
        );
        if recover_work && startup.start_inbox_reconciler() {
            discussions.start_polling(mcp_proxy_shutdown.clone());
            personal_followups.listen(&account_sink);
            observer_subscriptions.spawn_material_notifications(mcp_proxy_shutdown.clone());
            bamboo_domain::future::boxed_for_debug(|| {
                observer_subscriptions.tick(chrono::Utc::now())
            })
            .await;
            // Reconcile exact Inbox wake readiness before serving, then pace
            // runtime recovery for due leases and missed activation handoffs.
            let wake_report = super::wake_reconciler::reconcile_startup_with_observers(
                session_store.clone(),
                session_activation_router.clone(),
                mcp_proxy_shutdown.clone(),
                observer_subscriptions.clone(),
                paced_loops.clone(),
                sessions.clone(),
                child_completion_coordinator.clone(),
                notification_relay_deps,
            )
            .await;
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

        // bamboo-connect (#452 / epic #447): drives bamboo sessions from IM
        // platforms (Telegram first). Fully inert when `config.connect.platforms`
        // is empty — mirrors the schedule manager / notification relay's
        // always-constructed-but-only-active-if-configured lifecycle.
        let connect_manager = Arc::new(
            build_connect_manager(
                non_http_agent.clone(),
                tool_factory.get(crate::tools::ToolSurface::Root),
                session_repo.clone(),
                agent_runners.clone(),
                session_event_senders.clone(),
                Some(account_sink.inbox()),
                Some(account_sink.clone()),
                Some(data_dir.clone()),
                config.clone(),
                provider_registry.clone(),
                permission_checker.clone(),
                project_store.clone(),
                workspace_resolver.clone(),
            )
            .await
            .map_err(|error| anyhow::anyhow!(error))?,
        );
        // Connect starts from the boot platform snapshot before config watching begins.
        recover_silently(config_application.write()).record_applied(
            super::config_application::ConfigConsumer::ConnectManager,
            &boot_application_inputs,
        );
        // Dedicated adapter shared by Guardian, Workflow and native Work.
        // Guardian passes an explicit model and registers its own terminal wait;
        // native Work uses the same saved role resolver as the Root tools.
        // `Arc<ChildSessionAdapter>` also implements `GuardianSpawner`.
        let child_adapter = new_child_adapter();
        workflow_runs
            .bind_child_adapter(child_adapter.clone())
            .map_err(|error| anyhow::anyhow!(error))?;
        agent
            .bind_team_observer(child_adapter.clone())
            .map_err(|error| anyhow::anyhow!(error))?;
        let guardian_spawner: Arc<dyn bamboo_engine::GuardianSpawner> = child_adapter.clone();
        // Wire the spawner into the completion coordinator too, so a resumed run
        // can re-spawn a guardian to re-review a fix after a reject verdict.
        child_completion_coordinator
            .set_guardian_spawner(guardian_spawner.clone())
            .await;

        if recover_work {
            bamboo_domain::future::boxed_for_debug(|| resume_children(&child_adapter)).await;
        }

        // The completion coordinator doubles as the bash self-resume hook
        // (issue #84 Phase 2b): it polls the live shell registry and resumes a
        // session once all its background bash shells finish.
        let bash_resume_hook: Arc<dyn bamboo_engine::BashResumeHook> =
            child_completion_coordinator.clone();

        // Child-wait watchdog (issue #546): boot-time reconciliation of
        // children orphaned by a restart, then a periodic heartbeat sweep that
        // backstops every lost child→parent wake (panicked child task, dead
        // spawn scheduler, clobbered resume, expired wait lease, ...). Spawned
        // AFTER `set_root_tools` above so a boot-time parent resume can spawn.
        if recover_work {
            child_completion_coordinator
                .spawn_child_wait_watchdog_until(mcp_proxy_shutdown.clone());
        }

        // `ServiceManager` (issue #479 / epic #477 prereq): supervises
        // long-running "service" plugins. Always constructed — fully inert
        // until a plugin install or the boot-time reconcile below starts
        // something — mirrors `mcp_manager`/`connect_manager`'s
        // always-alive lifecycle.
        // Backgrounded (mirrors `init_mcp_manager`'s background MCP
        // bootstrap): a service that `installed.json` says should be
        // running but isn't (the previous `bamboo serve` process, if
        // any, died with everything it supervised) is started fresh.
        //
        // The `JoinHandle` is kept (not discarded) purely so tests can
        // deterministically wait it out via
        // `AppState::wait_for_boot_reconcile_services`. The pass shares the
        // plugin operation lock with install/update/uninstall, so its
        // manifest/provenance generation cannot race a newer mutation; see
        // that method's doc comment and issue #486. Production code never
        // awaits it; server startup is never blocked on plugin service spawns.
        let boot_reconcile_services_handle = {
            let service_manager = service_manager.clone();
            let tool_event_router = tool_event_router.clone();
            let app_data_dir = data_dir.clone();
            tokio::spawn(async move {
                if !recover_work {
                    return;
                }
                crate::plugin_installer::boot_reconcile_services(
                    &app_data_dir,
                    &service_manager,
                    &tool_event_router,
                )
                .await;
            })
        };

        let local_chats = crate::handlers::agent::local_chat::LocalChats::new(&data_dir).await;

        // Publish the persisted retry policy before the watcher starts, so the
        // first request already uses the operator's values rather than the
        // provider's built-in defaults.
        super::config_runtime::apply_llm_retry_policy(&config.read().await.clone());

        let (config_watcher, config_live_health, mcp_config_live_health) =
            super::config_runtime::ConfigWatcherRuntime::start(
                bamboo_home_dir.clone(),
                config.clone(),
                config_facade.clone(),
                config_io_lock.clone(),
                provider_registry.clone(),
                provider_lock.clone(),
                mcp_manager.clone(),
                account_sink.clone(),
                config_application.clone(),
            );
        diagnostics.bind(crate::tools::diagnostics::ReadSources {
            providers: config_live_health.clone(),
            mcp: mcp_config_live_health.clone(),
            application: config_application.clone(),
            sessions: sessions.clone(),
            config_io_lock: config_io_lock.clone(),
        });
        super::init::start_session_list_refresh(&session_store, mcp_proxy_shutdown.clone());
        let state = Self {
            magpie_host_incarnation: uuid::Uuid::new_v4(),
            browser,
            local_chats,
            child_adapter,
            app_data_dir: data_dir,
            discussions,
            official_plugins,
            memory_store,
            tool_event_publisher,
            tool_event_router,
            config,
            config_facade,
            config_io_lock,
            config_application,
            config_live_health,
            mcp_config_live_health,
            config_watcher,
            project_resource_watcher,
            credential_store,
            fabric_deployer,
            cluster_runtime,
            pairing: Default::default(),
            provider: provider_lock,
            provider_handle,
            initial_injected_provider,
            sessions,
            storage,
            session_store,
            supervisor_project_scope_owner_authorizer: None,
            session_create_operations,
            mutation_idempotency,
            project_store,
            project_context_resolver,
            workspace_resolver,
            workspace_handoffs,
            session_repo,
            persistence,
            session_inbox,
            observer_subscriptions,
            approval_runtime,
            session_activation_router,
            session_messenger,
            spawn_scheduler,
            external_child_runner: external_runner,
            managed_update_runtime,
            child_completion_coordinator,
            paced_loops,
            ticket_turns,
            dubhive,
            personal_followups,
            proactive_shutdown,
            guardian_spawner,
            bash_resume_hook,
            schedule_store,
            schedule_manager,
            connect_manager,
            tool_factory,
            permission_checker,
            permission_section,
            permission_io_lock,
            approval_registry,
            notification_service,
            session_watchers,
            cancel_tokens: Arc::new(RwLock::new(HashMap::new())),
            mcp_proxy_shutdown,
            _shutdown_on_drop: shutdown_on_drop,
            skill_manager,
            workflow_runs,
            mcp_manager,
            service_manager,
            boot_reconcile_services_handle: tokio::sync::Mutex::new(Some(
                boot_reconcile_services_handle,
            )),
            metrics_service,
            task_approvals: Default::default(),
            summary_reviews: Default::default(),
            compression_sweep_cache: Default::default(),
            agent_runners,
            live_retry,
            fresh_sync,
            execute_startups: Arc::new(std::sync::Mutex::new(HashMap::new())),
            session_event_senders,
            actor_event_hub,
            account_sink,
            side_chats: Default::default(),
            process_registry,
            metrics_bus: None, // Will be set by server if needed
            agent,
            provider_registry,
            provider_router,
            model_catalog,
            title_gen_in_flight: Default::default(),
            pairing_codes: Arc::new(dashmap::DashMap::new()),
            pairing_code_guard: Arc::new(crate::handlers::settings::PairingCodeGuard::default()),
            root_password_guard: Arc::new(crate::handlers::settings::RootPasswordGuard::default()),
            codex_run_tokens,
            // remote-actor P2a (#181): empty in-memory agent registry.
        };
        assert!(editor.set(super::McpEditor::from(&state)).is_ok());
        Ok(state)
    }
}

/// Enable the mailbox bus only for existing explicit process/remote routes.
/// Native Children return without opening a socket or reading legacy broker
/// credentials. An explicit external broker is honored without a reachability
/// fallback: an unavailable or invalid endpoint never starts another broker.
pub(super) async fn maybe_embed_broker(
    config: &mut bamboo_llm::Config,
    data_dir: &std::path::Path,
) -> Option<EmbeddedBroker> {
    if !bamboo_engine::external_agents::runtime::requires_legacy_child_runtime(config) {
        config.subagents_mut().broker = None;
        return None;
    }

    if config.subagents().broker.is_some() {
        return None;
    }
    if data_dir.join("broker.json").try_exists().unwrap_or(true) {
        config.subagents_mut().broker = load_external_broker(data_dir);
        if config.subagents().broker.is_none() {
            tracing::warn!(
                "explicit broker.json is unavailable; legacy broker dispatch remains disabled"
            );
        }
        return None;
    }

    let listener = match tokio::net::TcpListener::bind("127.0.0.1:0").await {
        Ok(l) => l,
        Err(e) => {
            tracing::warn!("embedded broker: bind failed, sub-agent dispatch disabled: {e}");
            return None;
        }
    };
    let port = match listener.local_addr() {
        Ok(a) => a.port(),
        Err(e) => {
            tracing::warn!("embedded broker: local_addr failed: {e}");
            return None;
        }
    };
    let token = uuid::Uuid::new_v4().simple().to_string();
    let root = data_dir.join("broker");
    let core = Arc::new(bamboo_broker::BrokerCore::new(root));
    // Reclaim orphan mailbox dirs (one-shot parent links, killed pool workers)
    // every 5 min so `<data>/broker/mailboxes/` doesn't grow unbounded.
    let gc_task = core
        .clone()
        .spawn_mailbox_gc(std::time::Duration::from_secs(300));
    let server = Arc::new(bamboo_broker::BrokerServer::new(core, token.clone()));

    let task = tokio::spawn(async move {
        if let Err(e) = server.serve(listener).await {
            tracing::error!("embedded broker serve loop ended: {e}");
        }
    });

    // Set the endpoint IN MEMORY ONLY — `subagents.broker` is `#[serde(skip)]`, so
    // this ephemeral loopback port is regenerated every boot and never touches disk.
    config.subagents_mut().broker = Some(bamboo_config::BrokerClientConfig {
        endpoint: format!("ws://127.0.0.1:{port}"),
        token,
        configured: false,
        ..Default::default()
    });
    tracing::info!(port, "embedded mailbox bus (broker) started in-process");
    Some(EmbeddedBroker::new(task, gc_task))
}

/// Load a user-managed EXTERNAL broker from `<data_dir>/broker.json`, if present.
/// This file is the SEPARATE, persisted home for a standalone/remote broker —
/// deliberately NOT `config.json`, so the embedded broker's ephemeral runtime
/// port can never leak into the user's config (the stale-dead-port bug). An
/// absent file or a parse error yields `None`; it never selects another broker.
///
/// Durable format carries only endpoint plus credential metadata. Legacy
/// plaintext/ciphertext tokens are migrated before this reader proceeds.
fn load_external_broker(data_dir: &std::path::Path) -> Option<bamboo_config::BrokerClientConfig> {
    let path = data_dir.join("broker.json");
    if let Err(error) = bamboo_config::migrate_external_broker_credentials(data_dir)
        .and_then(|_| bamboo_config::ensure_provider_mcp_migration_ready(data_dir))
    {
        tracing::warn!(error = %error, "external broker credential migration unavailable");
        return None;
    }
    let bytes = std::fs::read(&path).ok()?;
    match parse_external_broker_snapshot(&bytes, data_dir) {
        Ok(cfg) => Some(cfg),
        Err(error) => {
            tracing::warn!(?path, %error, "broker.json is unavailable");
            None
        }
    }
}

fn parse_external_broker_snapshot(
    bytes: &[u8],
    data_dir: &std::path::Path,
) -> bamboo_config::ConfigStoreResult<bamboo_config::BrokerClientConfig> {
    let mut cfg: bamboo_config::BrokerClientConfig = serde_json::from_slice(bytes)?;
    if !cfg.token.trim().is_empty()
        || cfg
            .token_encrypted
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
    {
        return Err(bamboo_config::ConfigStoreError::Validation(
            "legacy broker credential appeared after migration".to_string(),
        ));
    }
    if cfg.endpoint.trim().is_empty() {
        return Err(bamboo_config::ConfigStoreError::Validation(
            "broker endpoint is empty".to_string(),
        ));
    }
    cfg.hydrate_credential_from_store(data_dir)?;
    Ok(cfg)
}

#[cfg(test)]
#[tokio::test]
async fn host_keeps_forge_conditions_for_ordinary_session_waits() {
    use bamboo_engine::BashResumeHook;

    let home = tempfile::tempdir().unwrap();
    let state = AppState::for_test(home.path()).await;
    let coordinator = &state.child_completion_coordinator;
    assert!(coordinator.supports_conditions());
    assert!(coordinator.condition_host().is_some());
}

#[cfg(test)]
mod boot_model_limits_tests {
    use super::AppState;

    #[tokio::test]
    async fn host_boot_applies_raw_model_limits_after_a_fresh_layout_split() {
        let home = tempfile::tempdir().unwrap();
        drop(bamboo_config::ConfigFacade::open_or_migrate(home.path()).unwrap());
        let limits = serde_json::json!([{
            "model_pattern": "fresh-profile-model",
            "max_context_tokens": 48_000,
            "max_output_tokens": 4_000
        }]);
        let path = home.path().join("model_limits.json");
        std::fs::write(&path, serde_json::to_vec(&limits).unwrap()).unwrap();

        let state = AppState::for_test(home.path()).await;
        let section = &state
            .config_facade
            .as_ref()
            .unwrap()
            .registry()
            .model_limits;
        let snapshot = section.snapshot();
        assert_eq!(snapshot.status, bamboo_config::SectionStatus::Healthy);
        assert_eq!(
            serde_json::to_value(snapshot.data.as_ref()).unwrap(),
            limits
        );
        let durable: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(durable, limits);
        assert_eq!(
            std::fs::read(home.path().join("model_limits.json")).unwrap(),
            serde_json::to_vec(&limits).unwrap()
        );
        state.shutdown().await;
    }
}

#[cfg(test)]
mod fabric_boot_reconcile_tests {
    use super::*;
    use bamboo_config::cluster_fabric::{
        DeployProfile, Node, NodePlacement, NodeState, NodeStatus, TrustLevel,
    };
    use bamboo_config::{ClusterNodeCredentialIntents, ConfigFacade};
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn restart_reconcile_keeps_runtime_process_facade_and_disk_on_one_revision() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x7b; 32]);
        let dir = tempfile::tempdir().unwrap();
        let first = AppState::for_test(dir.path()).await;
        first
            .update_cluster_fabric_credentials(
                0,
                BTreeMap::from([(
                    "boot-node".to_string(),
                    ClusterNodeCredentialIntents::clear_all(),
                )]),
                |config| {
                    config.cluster_fabric.nodes.push(Node {
                        id: "boot-node".to_string(),
                        label: "boot-node".to_string(),
                        placement: NodePlacement::Local,
                        trust_level: TrustLevel::Trusted,
                        deploy: DeployProfile::default(),
                        state: Some(NodeState {
                            status: NodeStatus::Running,
                            worker_id: Some("stale-worker".to_string()),
                            ..Default::default()
                        }),
                        enabled: true,
                    });
                    Ok(())
                },
            )
            .await
            .unwrap();
        assert_eq!(
            first
                .config_facade
                .as_ref()
                .unwrap()
                .registry()
                .cluster_fabric
                .snapshot()
                .revision,
            1
        );
        drop(first);

        let restarted = AppState::for_test(dir.path()).await;
        let process_snapshot = restarted
            .config_facade
            .as_ref()
            .unwrap()
            .registry()
            .cluster_fabric
            .snapshot();
        assert_eq!(process_snapshot.revision, 2);
        assert_eq!(
            process_snapshot
                .data
                .0
                .node("boot-node")
                .unwrap()
                .state
                .as_ref()
                .unwrap()
                .status,
            NodeStatus::Unreachable
        );
        assert_eq!(
            restarted
                .config
                .read()
                .await
                .cluster_fabric
                .node("boot-node")
                .unwrap()
                .state
                .as_ref()
                .unwrap()
                .status,
            NodeStatus::Unreachable
        );
        let reopened = ConfigFacade::open(dir.path()).unwrap();
        assert_eq!(reopened.registry().cluster_fabric.snapshot().revision, 2);
        assert_eq!(
            reopened
                .effective_config()
                .cluster_fabric
                .node("boot-node")
                .unwrap()
                .state
                .as_ref()
                .unwrap()
                .status,
            NodeStatus::Unreachable
        );
    }
}

#[cfg(test)]
mod broker_embed_tests {
    use super::{load_external_broker, maybe_embed_broker, parse_external_broker_snapshot};
    use bamboo_engine::external_agents::runtime::{
        requires_legacy_child_runtime, uses_legacy_default_child_runtime,
    };
    use bamboo_llm::Config;

    #[test]
    fn load_external_broker_reads_broker_json_not_config() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x57; 32]);
        let dir = tempfile::tempdir().unwrap();
        // An absent file does not select a broker.
        assert!(load_external_broker(dir.path()).is_none());

        // A well-formed broker.json ⇒ parsed external broker.
        std::fs::write(
            dir.path().join("broker.json"),
            r#"{ "endpoint": "wss://broker.example:9600", "token": "t", "tls_ca_cert": "/host/root.pem" }"#,
        )
        .unwrap();
        let got = load_external_broker(dir.path()).expect("parsed");
        assert_eq!(got.endpoint, "wss://broker.example:9600");
        assert_eq!(got.tls_ca_cert.as_deref(), Some("/host/root.pem"));
        assert_eq!(got.token, "t");
        assert_eq!(
            got.credential_ref.as_ref().unwrap().as_str(),
            "broker.external.bearer_token"
        );
        assert!(got.configured);
        let durable = std::fs::read_to_string(dir.path().join("broker.json")).unwrap();
        assert!(!durable.contains("\"token\""));
        assert!(!durable.contains("token_encrypted"));
        assert!(!durable.contains("\"t\""));

        // Empty endpoint ⇒ ignored (treated as absent).
        std::fs::write(dir.path().join("broker.json"), r#"{ "endpoint": "  " }"#).unwrap();
        assert!(load_external_broker(dir.path()).is_none());

        // Garbage ⇒ ignored, never panics.
        std::fs::write(dir.path().join("broker.json"), "not json").unwrap();
        assert!(load_external_broker(dir.path()).is_none());
    }

    #[test]
    fn external_broker_reference_fails_closed_and_tracks_generic_cas_updates() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x58; 32]);
        let dir = tempfile::tempdir().unwrap();
        let reference =
            bamboo_config::credential_ref("broker", "external", "bearer_token").unwrap();
        std::fs::write(
            dir.path().join("broker.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "endpoint": "wss://broker.example:9600",
                "credential_ref": reference,
                "configured": true,
            }))
            .unwrap(),
        )
        .unwrap();

        assert!(load_external_broker(dir.path()).is_none());
        std::fs::write(
            dir.path().join("broker.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "endpoint": "wss://broker.example:9600",
                "credential_ref": reference,
                "configured": false,
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(load_external_broker(dir.path()).is_none());
        let store = bamboo_config::CredentialStore::open(dir.path());
        store
            .replace(
                reference.clone(),
                "replacement-token",
                bamboo_config::CredentialSource::User,
                0,
            )
            .unwrap();
        let hydrated = load_external_broker(dir.path()).unwrap();
        assert_eq!(hydrated.token, "replacement-token");
        store.clear(&reference, 1).unwrap();
        assert!(load_external_broker(dir.path()).is_none());
    }

    #[test]
    fn broker_snapshot_with_late_legacy_secret_fails_closed() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x59; 32]);
        let dir = tempfile::tempdir().unwrap();
        let error = parse_external_broker_snapshot(
            br#"{
                "endpoint": "wss://broker.example:9600",
                "token": "late-legacy-token"
            }"#,
            dir.path(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("appeared after migration"));
    }

    #[test]
    fn only_explicit_process_configuration_changes_the_default_child_route() {
        let mut config = Config::default();
        assert!(!uses_legacy_default_child_runtime(&config));
        assert!(!requires_legacy_child_runtime(&config));

        let subagents = config.subagents_mut();
        subagents.executor = Some("bamboo_runtime".into());
        subagents.fabric_dir = Some("left-over-worker-discovery".into());
        subagents.max_concurrent = Some(3);
        subagents.max_spawn_depth = Some(2);
        assert!(!requires_legacy_child_runtime(&config));

        config.subagents_mut().worker_bin = Some("custom-worker".into());
        assert!(uses_legacy_default_child_runtime(&config));
        assert!(requires_legacy_child_runtime(&config));
        config.subagents_mut().worker_bin = None;
        config.subagents_mut().worker_args = Some(Vec::new());
        assert!(uses_legacy_default_child_runtime(&config));
        config.subagents_mut().worker_args = None;
        for executor in ["echo", "claude_code", "codex", "invalid-explicit-executor"] {
            config.subagents_mut().executor = Some(executor.into());
            assert!(uses_legacy_default_child_runtime(&config), "{executor}");
        }
    }

    #[test]
    fn explicit_remote_roles_and_profiles_do_not_replace_the_native_default() {
        let mut config = Config::default();
        config
            .subagents_mut()
            .remote_placements
            .push(bamboo_config::RemoteActorPlacement {
                role: "remote-review".into(),
                endpoint: "wss://broker.example:9600".into(),
                ..Default::default()
            });
        assert!(requires_legacy_child_runtime(&config));
        assert!(!uses_legacy_default_child_runtime(&config));
        config.subagents_mut().remote_placements.clear();
        config
            .subagents_mut()
            .schedulable_placements
            .push(bamboo_config::SchedulablePlacement {
                role: "pool-review".into(),
                pool: "reviewers".into(),
                ..Default::default()
            });
        assert!(requires_legacy_child_runtime(&config));
        assert!(!uses_legacy_default_child_runtime(&config));
        config.subagents_mut().schedulable_placements.clear();
        config.extra.insert(
            "externalAgents".into(),
            serde_json::json!({
                "custom": {
                    "agent_id": "custom",
                    "protocol": "actor",
                    "permission_profile": "default",
                    "worker_bin": "custom-worker"
                }
            }),
        );
        assert!(requires_legacy_child_runtime(&config));
        assert!(!uses_legacy_default_child_runtime(&config));
        config.extra.get_mut("externalAgents").unwrap()["custom"]["protocol"] =
            serde_json::json!("a2a_jsonrpc");
        assert!(!requires_legacy_child_runtime(&config));
    }

    #[tokio::test]
    async fn native_defaults_ignore_stale_broker_configuration_without_side_effects() {
        let dir = tempfile::tempdir().unwrap();
        let broker_path = dir.path().join("broker.json");
        let stale = "not valid json; must not be read or migrated by native defaults";
        std::fs::write(&broker_path, stale).unwrap();
        let mut config = Config::default();
        config.subagents_mut().fabric_dir = Some("stale-discovery".into());
        config.subagents_mut().broker = Some(bamboo_config::BrokerClientConfig {
            endpoint: "ws://127.0.0.1:1".into(),
            token: "stale-runtime-token".into(),
            configured: false,
            ..Default::default()
        });
        assert!(maybe_embed_broker(&mut config, dir.path()).await.is_none());
        assert!(config.subagents().broker.is_none());
        assert!(!dir.path().join("broker").exists());
        assert_eq!(std::fs::read_to_string(&broker_path).unwrap(), stale);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[tokio::test]
    async fn unavailable_explicit_broker_never_falls_back_to_an_embedded_bus() {
        let _key = bamboo_config::encryption::set_test_encryption_key([0x5a; 32]);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("broker.json"),
            r#"{ "endpoint": "ws://127.0.0.1:1", "token": "test-token" }"#,
        )
        .unwrap();
        let mut config = Config::default();
        config.subagents_mut().executor = Some("echo".into());
        assert!(maybe_embed_broker(&mut config, dir.path()).await.is_none());
        assert_eq!(
            config.subagents().broker.as_ref().unwrap().endpoint,
            "ws://127.0.0.1:1"
        );
        assert!(!dir.path().join("broker").exists());

        config.subagents_mut().broker = None;
        std::fs::write(dir.path().join("broker.json"), "invalid").unwrap();
        assert!(maybe_embed_broker(&mut config, dir.path()).await.is_none());
        assert!(config.subagents().broker.is_none());
        assert!(!dir.path().join("broker").exists());
    }

    #[tokio::test]
    async fn default_app_state_has_no_broker_or_cluster_background_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let state = super::AppState::new_with_provider(
            dir.path().to_path_buf(),
            Config::default(),
            std::sync::Arc::new(super::UnconfiguredProvider {
                message: "assembly test must not call a model".into(),
            }),
        )
        .await
        .unwrap();
        assert!(state.cluster_runtime.lock().await.is_idle());
        assert!(state.config.read().await.subagents().broker.is_none());
        assert!(!dir.path().join("broker").exists());
        let child_tools = state.tools_for(crate::tools::ToolSurface::Child);
        for name in [
            "Read",
            "Write",
            "Edit",
            "exec_command",
            "write_stdin",
            "Task",
        ] {
            assert!(
                child_tools.owns_exact_tool(name),
                "missing native tool {name}"
            );
        }
        for name in [
            "ask_agent",
            "deploy_agent",
            "cluster",
            "Bash",
            "bash",
            "BashInput",
            "BashOutput",
            "KillShell",
        ] {
            assert!(!state
                .tools_for(crate::tools::ToolSurface::Root)
                .owns_exact_tool(name));
        }
        state.shutdown().await;
    }
}

#[cfg(test)]
mod boot_gold_identity_tests {
    use super::*;
    use std::sync::Arc;

    fn managed_config() -> Config {
        let mut config = Config::default();
        config.provider = "account-a".into();
        config.default_provider_instance = Some("account-a".into());
        config.provider_instances.insert(
            "account-a".into(),
            serde_json::from_value(serde_json::json!({
                "provider_type":"openai", "enabled":true,
                "api_key":"synthetic-only", "base_url":"http://127.0.0.1:9",
                "model":"main-a", "runtime_models":["main-a", "gold"]
            }))
            .unwrap(),
        );
        let memory = config.memory_mut().get_or_insert_with(Default::default);
        memory.auto_dream_enabled = false;
        memory.gardener_enabled = false;
        memory.dedup_gardener_enabled = false;
        memory.ledger_gardener_enabled = false;
        memory.ledger_distillation_enabled = false;
        memory.granularity_freshness_gardener_enabled = false;
        config
    }

    #[tokio::test]
    async fn cold_builder_keeps_original_managed_registry_allocation() {
        let dir = tempfile::tempdir().unwrap();
        let config = managed_config();
        let registry = Arc::new(
            bamboo_llm::ProviderRegistry::from_config(&config, dir.path().into())
                .await
                .unwrap(),
        );
        let selected = registry.get_default().unwrap();
        let inputs = HostInputs {
            boot_provider_handle_available: true,
            boot_provider_registry: Some(registry.clone()),
            startup: HostStartup::LegacyIngress,
            ..HostInputs::injected(
                dir.path().into(),
                config,
                selected.clone(),
                bamboo_memory::memory_store::MemoryStore::new(dir.path().join("jiandu")),
            )
        };
        let state = inputs.start().await.unwrap();
        assert!(Arc::ptr_eq(&state.provider_registry, &registry));
        assert!(Arc::ptr_eq(&*state.provider.read().await, &selected));
        assert!(state.initial_injected_provider.is_none());
        state.shutdown().await;
    }

    #[tokio::test]
    async fn injection_tag_remains_exact_across_provider_reload() {
        let dir = tempfile::tempdir().unwrap();
        let injected: Arc<dyn LLMProvider> = Arc::new(UnconfiguredProvider {
            message: "injected fixture".into(),
        });
        let state =
            AppState::new_with_provider(dir.path().into(), managed_config(), injected.clone())
                .await
                .unwrap();
        let tag = state.initial_injected_provider.as_ref().unwrap();
        assert!(Arc::ptr_eq(tag, &injected));
        assert!(Arc::ptr_eq(&*state.provider.read().await, tag));
        let managed = state.provider_registry.get("account-a").unwrap();
        assert!(!Arc::ptr_eq(tag, &managed));
        *state.provider.write().await = managed.clone();
        assert!(!Arc::ptr_eq(&*state.provider.read().await, tag));
        assert!(Arc::ptr_eq(tag, &injected));
        state.shutdown().await;
    }
}
