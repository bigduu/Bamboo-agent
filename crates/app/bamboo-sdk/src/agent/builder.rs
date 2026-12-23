//! Ergonomic [`AgentBuilder`] for the root SDK facade.
//!
//! This wraps [`bamboo_engine::AgentBuilder`] with a concise, one-liner facade:
//! the caller supplies their own instruction (a system-prompt fragment) plus a
//! model and optional tool policy, and the engine dynamically assembles the
//! complete system prompt (tool guides, runtime context, …) around it at run
//! time.
//!
//! ```rust,no_run
//! # use std::path::PathBuf;
//! # use bamboo_sdk::Agent;
//! # async fn example(data_dir: PathBuf) -> Result<(), bamboo_sdk::agent::SdkError> {
//! let agent = Agent::builder()
//!     .model("claude-sonnet-4-6")
//!     .instruction("You help users research topics thoroughly.")
//!     .with_defaults_for_data_dir(data_dir).await?
//!     .build()?;
//! # let _ = agent;
//! # Ok(())
//! # }
//! ```
//!
//! `.with_defaults_for_data_dir` assembles the eight runtime dependencies from
//! the **infrastructure / engine / tools** crates only — `bamboo-server` is
//! never pulled into the builder path (reverse-dep risk register §6).

use std::sync::Arc;

use std::path::PathBuf;
use tokio::sync::RwLock;

use bamboo_agent_core::tools::{Tool, ToolExecutor};
use bamboo_domain::{SessionInboxLimits, SessionInboxPort};
use bamboo_engine::{AgentBuilder as EngineAgentBuilder, HookRunner};
use bamboo_llm::{create_provider_with_dir, Config, LLMProvider};
use bamboo_mcp::executor::{CompositeToolExecutor, McpToolExecutor};
use bamboo_mcp::manager::McpServerManager;
use bamboo_mcp::McpServerConfig;
use bamboo_memory::memory_store::{
    resolve_jiandu_data_root, MemoryStore, BAMBOO_JIANDU_DATA_DIR_ENV,
};
use bamboo_metrics::{MetricsCollector, SqliteMetricsStorage};
use bamboo_plugin_protocol::{NoopToolEventPublisher, ToolEventPublisher};
use bamboo_skills::{SkillManager, SkillStoreConfig};
use bamboo_storage::{LockedSessionStore, SessionStoreV2};
use bamboo_tools::permission::{
    ConfigPermissionChecker, ModeAwarePermissionChecker, PermissionChecker, PermissionConfig,
    PermissionMode,
};
use bamboo_tools::ToolRegistry;

use super::error::SdkError;
use super::Agent;

/// Default metrics retention window (days), mirroring `MetricsService::new`.
const DEFAULT_METRICS_RETENTION_DAYS: u32 = 90;

struct SdkProjectContextSource {
    store: Arc<bamboo_projects::ProjectStore>,
}

#[async_trait::async_trait]
impl bamboo_engine::project_context::ProjectContextSource for SdkProjectContextSource {
    async fn find_project(
        &self,
        project_id: &bamboo_domain::ProjectId,
    ) -> Result<
        Option<bamboo_engine::project_context::ProjectDescriptor>,
        bamboo_engine::project_context::ProjectContextError,
    > {
        let manifest = match self.store.get(project_id) {
            Ok(project) => project,
            Err(bamboo_projects::ProjectStoreError::NotFound(_)) => return Ok(None),
            Err(error) => {
                return Err(bamboo_engine::project_context::ProjectContextError::Source(
                    error.to_string(),
                ));
            }
        };
        let resources = self.store.resource_summary(project_id).map_err(|error| {
            bamboo_engine::project_context::ProjectContextError::Source(error.to_string())
        })?;
        Ok(Some(bamboo_engine::project_context::ProjectDescriptor {
            id: manifest.id.clone(),
            name: manifest.name,
            project_path: manifest.project_path.map(std::path::PathBuf::from),
            home: self.store.paths().project_home(project_id),
            workspace_bindings: manifest.workspace_bindings,
            resources,
        }))
    }

    async fn list_projects(
        &self,
    ) -> Result<
        Vec<bamboo_engine::project_context::ProjectDescriptor>,
        bamboo_engine::project_context::ProjectContextError,
    > {
        let ids = self
            .store
            .list()
            .map_err(|error| {
                bamboo_engine::project_context::ProjectContextError::Source(error.to_string())
            })?
            .into_iter()
            .map(|project| project.id)
            .collect::<Vec<_>>();
        let mut projects = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(project) = self.find_project(&id).await? {
                projects.push(project);
            }
        }
        Ok(projects)
    }

    async fn find_workspace_owner(
        &self,
        workspace: &std::path::Path,
    ) -> Result<Option<bamboo_domain::ProjectId>, bamboo_engine::project_context::ProjectContextError>
    {
        self.scoped_workspace_owner(workspace, None).await
    }

    async fn scoped_workspace_owner(
        &self,
        workspace: &std::path::Path,
        project_id: Option<&bamboo_domain::ProjectId>,
    ) -> Result<Option<bamboo_domain::ProjectId>, bamboo_engine::project_context::ProjectContextError>
    {
        use bamboo_engine::project_context::ProjectContextError;
        let display = bamboo_config::paths::path_to_display_string(workspace);
        self.store
            .workspace_owner_for_project(&display, project_id)
            .map(|owner| owner.map(|project| project.id))
            .map_err(|error| match error {
                bamboo_projects::ProjectStoreError::AmbiguousWorkspace(ambiguity) => {
                    ambiguity.into()
                }
                other => ProjectContextError::Source(other.to_string()),
            })
    }
}

/// Ergonomic builder for [`Agent`].
///
/// Holds the configured instruction (system-prompt fragment), tool set, model,
/// and api key alongside the wrapped engine builder. Call
/// [`with_defaults_for_data_dir`](Self::with_defaults_for_data_dir) to assemble
/// the runtime dependencies, then [`build`](Self::build).
pub struct AgentBuilder {
    inner: EngineAgentBuilder,

    /// Caller-supplied instruction (system-prompt fragment), injected into the
    /// session at `run` time; the engine assembles the full prompt around it.
    system_prompt: Option<String>,
    /// Explicit tool policy. `None` means the caller did not select tools and
    /// the assembled default surface is used; `Some([])` intentionally means
    /// zero tools.
    tools: Option<Vec<Arc<dyn Tool>>>,
    /// Primary model override applied to the session at `run` time.
    model: Option<String>,
    /// Effective configured model captured solely for `Agent::new_session`.
    /// Kept separate from `model` so adding session ergonomics does not start
    /// overwriting caller-supplied session models during execution.
    session_model: Option<String>,
    /// Stable Project membership applied to newly-created or still-unassigned
    /// sessions. Existing membership is never overwritten by execution.
    project_id: Option<String>,
    /// Provider to select (e.g. `anthropic`, `openai`, `gemini`,
    /// `bodhi`) in `with_defaults_for_data_dir`, overriding `config.json`'s
    /// `provider`. `None` keeps the configured default.
    provider_name: Option<String>,
    assembled_provider_scope: Option<String>,
    // Remember which source produced the native client, even if later config
    // introduces or removes an explicit instance with the same identifier.
    assembled_provider_is_instance: Option<bool>,
    assembled_native_bindings: Vec<Arc<bamboo_llm::provider_registry::SdkProviderBinding>>,
    /// API key applied to the active provider's config before provider creation.
    api_key: Option<String>,
    /// MCP servers to connect and merge into the tool surface in
    /// `with_defaults_for_data_dir`. See [`mcp_server`](Self::mcp_server).
    mcp_servers: Vec<McpServerConfig>,
    /// Permission checker applied to the built-in tool executor assembled by
    /// `with_defaults_for_data_dir`. `None` (the default) means no permission
    /// gating at all — every tool call runs unprompted. See
    /// [`permission_checker`](Self::permission_checker).
    permission_checker: Option<Arc<dyn PermissionChecker>>,
    /// Typed configured posture retained even when no checker is installed.
    /// This distinguishes explicit legacy Bypass from the historical ungated
    /// default at approval replay boundaries.
    permission_mode: PermissionMode,
    /// Explicit dependency overrides are retained outside the wrapped engine
    /// builder so defaults can never overwrite them based on call order.
    provider_override: Option<Arc<dyn LLMProvider>>,
    default_tools_override: Option<Arc<dyn ToolExecutor>>,
    config_override: Option<Arc<RwLock<Config>>>,
    /// Instance-local observation seam. Defaults to a no-op and is applied only
    /// to built-in executors assembled by this builder.
    tool_event_publisher: Arc<dyn ToolEventPublisher>,
    /// Defaults assembly records the config and already-connected MCP executor
    /// here; the final built-in executor is created in `build()` from the final
    /// permission policy, so policy setters are order-independent.
    assembled_config: Option<Arc<RwLock<Config>>>,
    memory_store: Option<MemoryStore>,
    assembled_mcp_tools: Option<Arc<dyn ToolExecutor>>,
    assembled_skill_manager: Option<Arc<SkillManager>>,
    /// Concrete session-index handle assembled by `with_defaults_for_data_dir`
    /// (internal — not settable directly). Carried onto [`Agent`] to back the
    /// session-listing ergonomics ([`Agent::list_sessions`](super::Agent::list_sessions)),
    /// which need the concrete `SessionStoreV2` rather than the type-erased
    /// `Arc<dyn Storage>` the engine builder takes.
    session_store: Option<Arc<SessionStoreV2>>,
    project_store: Option<Arc<bamboo_projects::ProjectStore>>,
    project_sessions: Option<bamboo_engine::SessionRepository>,
    /// Optional coherent logical-session delivery plane. The messenger is
    /// assembled at build time from the exact defaults-backed session store,
    /// so callers cannot accidentally inject three mutually inconsistent
    /// handles.
    session_delivery: Option<(
        SessionInboxLimits,
        Arc<bamboo_engine::SessionActivationRouter>,
    )>,
    /// Trusted Host port, applied only to the SDK defaults tool assembly.
    /// Presence installs no Project, workspace, target or creation grant.
    session_root_creator:
        Option<Arc<dyn bamboo_server_tools::session_control::root_creation::SessionRootCreatePort>>,
}

impl AgentBuilder {
    /// Create an empty ergonomic builder.
    pub fn new() -> Self {
        Self {
            inner: EngineAgentBuilder::new(),
            system_prompt: None,
            tools: None,
            model: None,
            session_model: None,
            project_id: None,
            provider_name: None,
            assembled_provider_scope: None,
            assembled_provider_is_instance: None,
            assembled_native_bindings: Vec::new(),
            api_key: None,
            mcp_servers: Vec::new(),
            permission_checker: None,
            permission_mode: PermissionMode::Default,
            provider_override: None,
            default_tools_override: None,
            config_override: None,
            tool_event_publisher: Arc::new(NoopToolEventPublisher),
            assembled_config: None,
            memory_store: None,
            assembled_mcp_tools: None,
            assembled_skill_manager: None,
            session_store: None,
            project_store: None,
            project_sessions: None,
            session_delivery: None,
            session_root_creator: None,
        }
    }

    // -- Configuration ------------------------------------------------------

    /// Set the primary model.
    pub fn model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    /// Bind sessions created by this SDK facade to a first-class Project.
    /// The opaque id is preserved as supplied; execution only fills missing
    /// membership and never silently reassigns an existing session.
    pub fn project_id(mut self, project_id: impl Into<String>) -> Self {
        self.project_id = Some(project_id.into());
        self
    }

    /// Select the provider by instance id or built-in type (`anthropic`,
    /// `openai`, `gemini`, or an existing `bodhi` gateway) for
    /// [`with_defaults_for_data_dir`](Self::with_defaults_for_data_dir). An exact
    /// instance id wins; a type deterministically selects the first enabled
    /// instance of that type, falling back to the legacy slot only when none
    /// exists. A following [`api_key`](Self::api_key) applies to this effective
    /// target. Instance ids are matched exactly; built-in type names are
    /// normalized to lowercase.
    ///
    /// Note: this drives provider creation inside `with_defaults_for_data_dir`
    /// and can fail there (e.g. missing key). A [`provider`](Self::provider)
    /// injected before defaults skips that creation entirely; one injected
    /// afterwards replaces the already-created provider at build time.
    pub fn provider_name(mut self, provider: impl Into<String>) -> Self {
        self.provider_name = Some(provider.into().trim().to_string());
        self
    }

    /// Set the instruction — the caller's authoritative portion of the system
    /// prompt. At run time it replaces a session's existing leading `System`
    /// message (or is inserted at the front when none exists); leaving it unset
    /// preserves the session's leading `System` message. The engine assembles
    /// the complete prompt (tool guides, runtime context, …) around it.
    pub fn instruction(mut self, instruction: impl Into<String>) -> Self {
        self.system_prompt = Some(instruction.into());
        self
    }

    /// Set the agent's tool set — the actual tools it may use, as
    /// `Arc<dyn Tool>`. Built-ins come from the
    /// [`BuiltinTool`](super::BuiltinTool) catalog via
    /// [`BuiltinTool::tool`](super::BuiltinTool::tool); custom tools are any
    /// `impl Tool` wrapped in an `Arc`. Replaces any previous selection.
    ///
    /// ```rust,no_run
    /// # use bamboo_sdk::{Agent, BuiltinTool};
    /// let builder = Agent::builder()
    ///     .tools([BuiltinTool::WebFetch.tool(), BuiltinTool::Read.tool()]);
    /// # let _ = builder;
    /// ```
    ///
    /// Leaving this unset uses the full default built-in tool surface.
    pub fn tools<I>(mut self, tools: I) -> Self
    where
        I: IntoIterator<Item = Arc<dyn Tool>>,
    {
        self.tools = Some(tools.into_iter().collect());
        self
    }

    /// Explicitly build an agent with no tools.
    ///
    /// This is equivalent to [`tools`](Self::tools) with an empty iterator and
    /// is distinct from leaving tools unset, which keeps the full assembled
    /// built-in (+ MCP, if configured) surface.
    pub fn no_tools(mut self) -> Self {
        self.tools = Some(Vec::new());
        self
    }

    /// Add a single custom tool (anything implementing
    /// [`Tool`](bamboo_agent_core::tools::Tool)) to the tool set.
    pub fn tool<T: Tool + 'static>(mut self, tool: T) -> Self {
        self.tools.get_or_insert_with(Vec::new).push(Arc::new(tool));
        self
    }

    /// Add a single pre-built shared tool — e.g. `BuiltinTool::Read.tool()` or a
    /// shared custom tool — to the tool set.
    pub fn tool_shared(mut self, tool: Arc<dyn Tool>) -> Self {
        self.tools.get_or_insert_with(Vec::new).push(tool);
        self
    }

    /// Set the API key applied to the active provider's config in
    /// [`with_defaults_for_data_dir`](Self::with_defaults_for_data_dir).
    pub fn api_key(mut self, api_key: impl Into<String>) -> Self {
        self.api_key = Some(api_key.into());
        self
    }

    /// Connect an MCP server and merge its tools into the agent's tool surface.
    ///
    /// Only takes effect via
    /// [`with_defaults_for_data_dir`](Self::with_defaults_for_data_dir), which
    /// starts every configured server (in call order) and composes their tools
    /// with the built-in surface via
    /// [`CompositeToolExecutor`](bamboo_mcp::executor::CompositeToolExecutor) —
    /// built-ins are tried first, falling back to MCP on `NotFound`. Each
    /// server's `initialize` `instructions` (if any) are folded into the tool
    /// guidance the engine injects into the system prompt automatically (no
    /// extra wiring needed).
    ///
    /// A later [`tools`](Self::tools)/[`tool`](Self::tool) selection REPLACES
    /// the whole assembled executor at [`build`](Self::build) time (existing
    /// behavior, unchanged by this method) — so an explicit tool selection
    /// currently excludes MCP tools. Select tools via `allowed_tools` on the
    /// server config instead if you need to restrict without losing MCP.
    ///
    /// ```rust,no_run
    /// # use std::path::PathBuf;
    /// use bamboo_sdk::Agent;
    /// use bamboo_sdk::agent::{McpServerConfig, StdioConfig, TransportConfig};
    /// # async fn example(data_dir: PathBuf) -> Result<(), bamboo_sdk::agent::SdkError> {
    ///
    /// let agent = Agent::builder()
    ///     .model("claude-sonnet-4-6")
    ///     .mcp_server(McpServerConfig {
    ///         id: "fs".into(),
    ///         name: Some("filesystem".into()),
    ///         enabled: true,
    ///         transport: TransportConfig::Stdio(StdioConfig {
    ///             command: "npx".into(),
    ///             args: vec!["-y".into(), "@modelcontextprotocol/server-filesystem".into()],
    ///             cwd: None,
    ///             env: Default::default(),
    ///             env_encrypted: Default::default(),
    ///             env_credential_refs: Default::default(),
    ///             startup_timeout_ms: 20_000,
    ///         }),
    ///         request_timeout_ms: 60_000,
    ///         healthcheck_interval_ms: 30_000,
    ///         reconnect: Default::default(),
    ///         allowed_tools: Vec::new(),
    ///         denied_tools: Vec::new(),
    ///         task_tools: Vec::new(),
    ///     })
    ///     .with_defaults_for_data_dir(data_dir).await?
    ///     .build()?;
    /// # let _ = agent;
    /// # Ok(())
    /// # }
    /// ```
    pub fn mcp_server(mut self, config: McpServerConfig) -> Self {
        self.mcp_servers.push(config);
        self
    }

    /// Connect multiple MCP servers. See [`mcp_server`](Self::mcp_server).
    pub fn mcp_servers<I>(mut self, configs: I) -> Self
    where
        I: IntoIterator<Item = McpServerConfig>,
    {
        self.mcp_servers.extend(configs);
        self
    }

    /// Gate the built-in tool executor behind a permission checker (e.g.
    /// `bamboo_tools::permission::ConfigPermissionChecker`).
    ///
    /// Applied when [`build`](Self::build) constructs either the defaults-backed
    /// built-in executor or an explicit [`tools`](Self::tools) registry. The
    /// SDK's historical default (no checker configured) is **bypass
    /// everything** — no tool call is ever gated — so this is purely opt-in;
    /// see [`bypass_permissions`](Self::bypass_permissions) to make that intent
    /// explicit at the call site. A fully injected
    /// [`default_tools`](Self::default_tools) executor owns its own permission
    /// behavior and is not wrapped by this setter.
    /// The installed scoped Session sender requires a typed config even for an
    /// unprompted posture: configure [`permission_mode`](Self::permission_mode)
    /// to retain its legacy followup restrictions. A configless sender reports
    /// unsupported instead of falling back to an ungated delivery path.
    ///
    /// Once gated, a tool call that needs approval suspends the run (a
    /// `NeedClarification`/`ToolApprovalRequested` event, session
    /// `pending_question` set) exactly like a custom `NeedsHuman`
    /// clarification — resolve it with [`Agent::answer`](super::Agent::answer).
    pub fn permission_checker(mut self, checker: Arc<dyn PermissionChecker>) -> Self {
        self.permission_checker = Some(checker);
        self.permission_mode = PermissionMode::Default;
        self.inner = self.inner.permission_mode(PermissionMode::Default);
        self
    }

    /// Configure the standard Bamboo permission policy for the default
    /// built-in tool executor.
    ///
    /// Every typed mode, including legacy
    /// [`PermissionMode::BypassPermissions`] and zero-prompt
    /// [`PermissionMode::Auto`], installs Bamboo's canonical `PermissionConfig` +
    /// `ConfigPermissionChecker` + `ModeAwarePermissionChecker` stack. Calls to
    /// this method, [`permission_checker`](Self::permission_checker), and
    /// [`bypass_permissions`](Self::bypass_permissions) are last-call-wins,
    /// including when called after
    /// [`with_defaults_for_data_dir`](Self::with_defaults_for_data_dir).
    pub fn permission_mode(mut self, mode: PermissionMode) -> Self {
        self.permission_checker = permission_checker_for_mode(mode);
        self.permission_mode = mode;
        self.inner = self.inner.permission_mode(mode);
        self
    }

    /// Explicitly request the SDK's default: no permission checker, so every
    /// tool call runs unprompted. A no-op relative to never calling
    /// [`permission_checker`](Self::permission_checker) — provided so callers
    /// can say what they mean instead of relying on silent default behavior.
    pub fn bypass_permissions(mut self) -> Self {
        self.permission_checker = None;
        self.permission_mode = PermissionMode::BypassPermissions;
        self.inner = self
            .inner
            .permission_mode(PermissionMode::BypassPermissions);
        self
    }

    /// Install the immutable lifecycle-hook registry used by every run of this
    /// agent. The registry is snapshotted into the sealed loop configuration at
    /// run start, so one execution cannot observe mid-run registration changes.
    pub fn hook_runner(mut self, runner: Arc<HookRunner>) -> Self {
        self.inner = self.inner.hook_runner(runner);
        self
    }

    /// Inject the SDK's coherent internal logical-session delivery plane.
    ///
    /// The limits and activation router are retained until [`build`](Self::build),
    /// where the [`bamboo_storage::FileSessionInbox`] and one
    /// [`bamboo_engine::SessionMessenger`] are constructed from the exact
    /// session store assembled by
    /// [`with_defaults_for_data_dir`](Self::with_defaults_for_data_dir). The
    /// same inbox, router, and messenger are then installed on every execution
    /// created by this agent. Call order relative to defaults assembly does not
    /// matter. The default tool surface also gains `session_message`; explicit
    /// `tools`, `no_tools`, and `default_tools` selections retain their exact
    /// surface and are never expanded by this delivery configuration.
    ///
    /// The caller must bind a real
    /// [`bamboo_engine::SessionActivationSpawner`] to `activation_router`
    /// before accepting messages; otherwise admission remains durable and
    /// activation fails closed.
    pub fn session_delivery(
        self,
        activation_router: Arc<bamboo_engine::SessionActivationRouter>,
    ) -> Self {
        self.session_delivery_with_limits(activation_router, SessionInboxLimits::default())
    }

    /// Configure logical-session delivery with explicit durable inbox bounds.
    pub fn session_delivery_with_limits(
        mut self,
        activation_router: Arc<bamboo_engine::SessionActivationRouter>,
        limits: SessionInboxLimits,
    ) -> Self {
        self.session_delivery = Some((limits, activation_router));
        self
    }

    /// Install the Host's caller-scoped independent Root creation port for
    /// defaults assembled by [`with_defaults_for_data_dir`](Self::with_defaults_for_data_dir).
    /// The Host must preserve final caller/Project/workspace/Inbox/idempotency
    /// authority. A missing port reports an explicit blocker; it never spawns a
    /// Child. Explicit tools/no-tools/default-executor selections still win.
    pub fn session_root_creator(
        mut self,
        creator: Arc<
            dyn bamboo_server_tools::session_control::root_creation::SessionRootCreatePort,
        >,
    ) -> Self {
        self.session_root_creator = Some(creator);
        self
    }

    // -- Explicit dependency injection (passthrough) ------------------------

    /// Inject a pre-built LLM provider, bypassing config-driven creation.
    pub fn provider(mut self, provider: Arc<dyn LLMProvider>) -> Self {
        self.provider_override = Some(provider);
        self
    }

    #[cfg(test)]
    pub(super) fn test_memory_store(
        mut self,
        store: bamboo_memory::memory_store::MemoryStore,
    ) -> Self {
        self.memory_store = Some(store);
        self
    }

    #[cfg(test)]
    pub(super) fn test_wrap_storage(
        mut self,
        wrap: impl FnOnce(Arc<SessionStoreV2>) -> Arc<dyn bamboo_domain::Storage>,
    ) -> Self {
        let store = self
            .session_store
            .clone()
            .expect("assemble SDK defaults first");
        self.inner = self.inner.storage(wrap(store));
        self
    }

    /// Inject a pre-built default tool executor.
    pub fn default_tools(mut self, tools: Arc<dyn bamboo_agent_core::tools::ToolExecutor>) -> Self {
        self.default_tools_override = Some(tools);
        self
    }

    /// Inject a shared config handle.
    pub fn config(mut self, config: Arc<RwLock<Config>>) -> Self {
        if self.model.is_none() {
            // A config injected after defaults is authoritative too. If it is
            // currently write-locked, fail closed for `new_session` (model=None)
            // rather than retaining a stale model from the displaced config.
            self.session_model = config.try_read().ok().and_then(|config| config.get_model());
        }
        self.config_override = Some(config);
        self
    }

    /// Inject an instance-local, non-blocking publisher for successful
    /// framework-owned default built-in tool events. The default is a no-op.
    /// Name-only tools in an explicit/custom registry do not acquire built-in
    /// provenance, and an injected `default_tools` executor remains authoritative.
    pub fn tool_event_publisher(mut self, publisher: Arc<dyn ToolEventPublisher>) -> Self {
        self.tool_event_publisher = publisher;
        self
    }

    // -- Default dependency assembly ---------------------------------------

    /// Assemble the eight runtime dependencies rooted at `data_dir`, using only
    /// the infrastructure / engine / tools layers (never `bamboo-server`):
    ///
    /// 1. `Config::from_data_dir(data_dir)` (with `api_key` applied if set)
    /// 2. `SessionStoreV2` → `storage` + `attachment_reader`
    /// 3. `LockedSessionStore` → `persistence`
    /// 4. `SkillManager` (+ `initialize`)
    /// 5. `MetricsCollector::spawn(SqliteMetricsStorage)`
    /// 6. provider via `create_provider_with_dir`
    /// 7. `BuiltinToolExecutor::new_with_config` → `default_tools`
    ///
    /// Explicit [`provider`](Self::provider), [`default_tools`](Self::default_tools),
    /// and [`config`](Self::config) injections always override the assembled
    /// defaults regardless of whether they are called before or after this
    /// method. An explicit [`tools`](Self::tools)/[`no_tools`](Self::no_tools)
    /// policy has final precedence over both assembled and injected executors.
    /// Replacing config after creating a native client cannot change that
    /// client's account. Supply a matching client or assemble defaults again;
    /// otherwise `build` rejects an incompatible or invalid Chat selection.
    ///
    /// # Precondition
    ///
    /// `<data_dir>/config.json` must define the active provider with a non-empty
    /// `api_key` (the same config `bamboo serve` reads). A fresh data dir with no
    /// `config.json` defaults to the `anthropic` provider with no key, so step 6
    /// (`create_provider_with_dir`) returns [`SdkError::ProviderInit`].
    /// Set the key in the config file or pass it to
    /// [`api_key`](Self::api_key) before calling this method.
    ///
    /// If [`mcp_server`](Self::mcp_server)/[`mcp_servers`](Self::mcp_servers) were
    /// configured, each server is connected here (in call order) and its tools
    /// merged into the built-in tool surface; a connection failure fails the
    /// whole call with [`SdkError::McpServerStart`]. The final
    /// [`permission_checker`](Self::permission_checker) /
    /// [`permission_mode`](Self::permission_mode) /
    /// [`bypass_permissions`](Self::bypass_permissions) choice is applied when
    /// [`build`](Self::build) constructs the built-in executor.
    pub async fn with_defaults_for_data_dir(mut self, data_dir: PathBuf) -> Result<Self, SdkError> {
        // 1. Config.
        let mut config = Config::from_data_dir(Some(data_dir.clone()));
        // Use the same effective config for model selection and client creation.
        // A caller-owned live handle is never mutated by SDK assembly.
        let mut provider_config = match self.config_override.as_ref() {
            Some(shared) => shared.read().await.clone(),
            None => config.clone(),
        };
        if let Some(provider) = self.provider_name.clone() {
            provider_config.clear_retired_provider_env_override();
            select_provider_override(&mut provider_config, &provider)?;
        }
        let chat_target = if self.provider_override.is_none()
            && self.provider_name.is_none()
            && self.model.is_none()
            && provider_config.features.provider_model_ref
        {
            provider_config
                .defaults
                .as_ref()
                .map(|defaults| defaults.chat.clone())
        } else {
            None
        };
        if let Some(target) = chat_target.as_ref() {
            provider_config.clear_retired_provider_env_override();
            select_configured_chat_target(&mut provider_config, target)?;
        }
        let provider_scope = provider_config.effective_default_provider().to_string();
        // Keep opaque witnesses for both the original Config and the
        // effective Config after an API-key overlay. A later `.config(...)`
        // may choose either already-authorized input without retaining keys.
        self.assembled_native_bindings.clear();
        if self.provider_override.is_none() {
            self.assembled_native_bindings.push(Arc::new(
                bamboo_llm::provider_registry::SdkProviderBinding::capture(
                    &provider_config,
                    &provider_scope,
                    self.api_key.is_some(),
                )
                .map_err(|error| SdkError::Config(error.to_string()))?,
            ));
        }
        if let Some(api_key) = self.api_key.clone() {
            apply_api_key(&mut provider_config, &api_key)?;
            if self.provider_override.is_none() {
                self.assembled_native_bindings.push(Arc::new(
                    bamboo_llm::provider_registry::SdkProviderBinding::capture(
                        &provider_config,
                        &provider_scope,
                        self.api_key.is_some(),
                    )
                    .map_err(|error| SdkError::Config(error.to_string()))?,
                ));
            }
        }
        self.assembled_provider_scope = Some(provider_scope.clone());
        self.assembled_provider_is_instance = Some(
            provider_config
                .provider_instances
                .contains_key(&provider_scope),
        );

        // Capture the effective configured model for `Agent::new_session` when
        // the caller did not provide a stronger `.model(...)` override.
        if self.model.is_none() {
            self.session_model = if self.provider_name.is_some() {
                bamboo_engine::model_config_helper::get_default_model_for_provider(
                    &provider_config,
                    &provider_scope,
                )
                .ok()
            } else {
                provider_config.get_model()
            };
        }

        // 6. Provider (created before config is moved into the shared lock).
        // An already-injected provider is authoritative, so do not perform a
        // redundant config-driven creation that could fail despite the caller
        // having supplied a usable provider.
        let provider = if self.provider_override.is_none() {
            Some(
                create_provider_with_dir(&provider_config, data_dir.clone())
                    .await
                    .map_err(|e| SdkError::ProviderInit(e.to_string()))?,
            )
        } else {
            None
        };
        if self.config_override.is_none() {
            config = provider_config;
        }

        // 7. Connect MCP now (the fallible/async part), but defer construction
        // of the built-in/default executor until `build()`. That lets a later
        // permission_mode/checker/bypass call be authoritative without
        // reconnecting MCP or losing its tools/guidance.
        let loaded_config = Arc::new(RwLock::new(config));
        let assembled_config = self
            .config_override
            .clone()
            .unwrap_or_else(|| loaded_config.clone());
        let mcp_tools: Option<Arc<dyn ToolExecutor>> = if self.mcp_servers.is_empty() {
            None
        } else {
            let mcp_manager = Arc::new(McpServerManager::new_with_config(assembled_config.clone()));
            for server_config in &self.mcp_servers {
                let server_id = server_config.id.clone();
                mcp_manager
                    .start_server(server_config.clone())
                    .await
                    .map_err(|source| SdkError::McpServerStart {
                        server_id: server_id.into_boxed_str(),
                        source,
                    })?;
            }
            Some(Arc::new(McpToolExecutor::new(
                mcp_manager.clone(),
                mcp_manager.tool_index(),
            )))
        };

        // 2/3. Storage + persistence + attachment reader.
        let root_child_budget = {
            let config = assembled_config.read().await;
            bamboo_storage::RootChildBudget {
                max_descendants: config.subagents().max_descendants_per_root,
                max_active: config.subagents().max_admitted_per_root,
                max_births: config.subagents().max_child_births_per_root,
                max_activations: config.subagents().max_child_activations_per_root,
            }
        };
        let store = Arc::new(
            SessionStoreV2::new_with_root_child_budget(data_dir.clone(), root_child_budget)
                .await
                .map_err(|e| SdkError::StoreInit(e.to_string()))?,
        );
        let persistence = Arc::new(LockedSessionStore::new(store.clone()));
        let project_store = Arc::new(
            bamboo_projects::ProjectStore::open(&data_dir)
                .map_err(|error| SdkError::ProjectStoreInit(error.to_string()))?,
        );
        let project_context_resolver =
            Arc::new(bamboo_engine::project_context::ProjectContextResolver::new(
                Arc::new(SdkProjectContextSource {
                    store: project_store.clone(),
                }),
            ));
        let project_sessions = bamboo_engine::SessionRepository::new(
            Default::default(),
            store.clone(),
            persistence.clone(),
        );

        // 4. Skill manager.
        let skill_manager = Arc::new(SkillManager::with_config(SkillStoreConfig {
            skills_dir: data_dir.join("skills"),
            // Session Project/workspace sources are selected from their actual
            // canonical scope; ambient process cwd cannot stand in for it.
            project_dir: None,
            active_mode: None,
        }));
        skill_manager
            .initialize()
            .await
            .map_err(|e| SdkError::SkillInit(e.to_string()))?;

        // 5. Metrics collector.
        let metrics_storage: Arc<dyn bamboo_metrics::storage::MetricsStorage> =
            Arc::new(SqliteMetricsStorage::new(data_dir.join("metrics.db")));
        let metrics_collector =
            MetricsCollector::spawn(metrics_storage, DEFAULT_METRICS_RETENTION_DAYS);

        self.session_store = Some(store.clone());
        self.project_store = Some(project_store);
        self.project_sessions = Some(project_sessions.clone());
        self.assembled_skill_manager = Some(skill_manager.clone());
        self.assembled_config = Some(assembled_config.clone());
        self.assembled_mcp_tools = mcp_tools;
        self.inner = self
            .inner
            .storage(store.clone())
            .persistence(Arc::new(project_sessions))
            .attachment_reader(store)
            .skill_manager(skill_manager)
            .metrics_collector(metrics_collector)
            .project_context_resolver(project_context_resolver)
            .config(assembled_config);
        if let Some(provider) = provider {
            self.inner = self.inner.provider(provider);
        }

        Ok(self)
    }

    /// Finalize into an [`Agent`].
    ///
    /// If a tool set was configured via [`tools`](Self::tools) / [`tool`](Self::tool),
    /// the agent's default tool executor is built from exactly those tools, so
    /// the advertised tool surface is precisely the caller's selection (this
    /// REPLACES any MCP composition from
    /// [`mcp_server`](Self::mcp_server)/[`mcp_servers`](Self::mcp_servers) —
    /// existing behavior, unchanged). With no selection, the full default
    /// built-in (+ MCP, if configured) surface is used. The configured
    /// `instruction` and `model` are carried onto the `Agent` for
    /// [`Agent::run`](super::Agent::run).
    pub fn build(mut self) -> Result<Agent, SdkError> {
        let effective_config = self
            .config_override
            .clone()
            .or_else(|| self.assembled_config.clone());
        // Use one coherent snapshot. A locked replacement must not silently
        // bypass the client/account and Chat admission checks.
        let config_snapshot = effective_config
            .as_ref()
            .map(|shared| {
                shared.try_read().map(|config| config.clone()).map_err(|_| {
                    SdkError::Config(
                        "SDK provider configuration is busy; retry after the update".into(),
                    )
                })
            })
            .transpose()?;
        let routing_config = effective_config.clone();
        let declared_scope = config_snapshot
            .as_ref()
            .map(|config| config.effective_default_provider().to_string());
        let provider_scope = if self.provider_override.is_some() && self.provider_name.is_none() {
            declared_scope
        } else {
            self.assembled_provider_scope.clone().or(declared_scope)
        };
        // A caller-injected client owns the provider pairing declared by its
        // final config. Native clients retain their original assembly source.
        let provider_scope_is_instance = if self.provider_override.is_some() {
            provider_scope
                .as_deref()
                .zip(config_snapshot.as_ref())
                .map(|(scope, config)| config.provider_instances.contains_key(scope))
        } else {
            self.assembled_provider_is_instance
        };
        let native_binding = if self.provider_override.is_none()
            && !self.assembled_native_bindings.is_empty()
        {
            let config = config_snapshot.as_ref().ok_or_else(|| {
                SdkError::Config("SDK native provider configuration is unavailable".into())
            })?;
            Some(self.assembled_native_bindings.iter()
                .find(|binding| binding.validate(config).is_ok())
                .cloned().ok_or_else(|| SdkError::Config(
                    "SDK native provider configuration changed; rebuild defaults or supply a matching client".into(),
                ))?)
        } else {
            None
        };
        let caller_binding = if self.provider_override.is_some() {
            config_snapshot
                .as_ref()
                .zip(provider_scope.as_deref())
                .map(|(config, scope)| {
                    super::sdk_provider_guard::caller_binding(config, scope, Some(scope))
                })
        } else {
            None
        };
        if self.model.is_none()
            && (self.provider_override.is_some() || self.provider_name.is_some())
        {
            // An injected or explicitly named client is authoritative for
            // its declared account, regardless of config/defaults call order.
            if let (Some(scope), Some(config)) = (provider_scope.as_ref(), config_snapshot.as_ref())
            {
                self.session_model =
                    bamboo_engine::model_config_helper::get_default_model_for_provider(
                        config, scope,
                    )
                    .ok();
            }
        }
        if self.provider_override.is_none() && self.model.is_none() && self.provider_name.is_none()
        {
            if let (Some(scope), Some(config)) = (
                provider_scope.as_ref(),
                config_snapshot
                    .as_ref()
                    .filter(|_| self.config_override.is_some()),
            ) {
                if let Some(target) =
                    bamboo_engine::resolved_defaults::default_chat_model_ref(config)
                {
                    if &target.provider != scope {
                        return Err(SdkError::Config(format!(
                            "SDK client is bound to provider '{scope}', but replacement Chat configuration targets '{}'; rebuild defaults or supply a matching client", target.provider
                        )));
                    }
                    if config.features.provider_model_ref && config.defaults.is_some() {
                        // The native client was created earlier. Replacing
                        // its metadata must still pass exact admission.
                        select_configured_chat_target(&mut config.clone(), &target)?;
                    }
                }
            }
        }
        if self.session_root_creator.is_some()
            && self.session_store.is_none()
            && self.tools.is_none()
            && self.default_tools_override.is_none()
        {
            return Err(SdkError::Unsupported(
                "session_root_creator requires with_defaults_for_data_dir for the canonical caller store"
                    .into(),
            ));
        }
        let mut session_messenger = None;
        if let Some((limits, activation_router)) = self.session_delivery.take() {
            let session_store = self
                .session_store
                .clone()
                .ok_or_else(|| {
                    SdkError::Unsupported(
                        "session_delivery requires with_defaults_for_data_dir so the runtime and messenger share one session store"
                        .to_string(),
                    )
                })?;
            let inbox: Arc<dyn SessionInboxPort> = Arc::new(bamboo_storage::FileSessionInbox::new(
                session_store.clone(),
                limits,
            ));
            let sessions: Arc<dyn bamboo_agent_core::storage::Storage> = session_store;
            let activation: Arc<dyn bamboo_domain::SessionActivationPort> =
                activation_router.clone();
            let messenger = Arc::new(bamboo_engine::SessionMessenger::new(
                sessions.clone(),
                inbox.clone(),
                activation,
            ));
            session_messenger = Some((sessions, messenger.clone()));
            self.inner = self
                .inner
                .session_inbox(inbox)
                .activation_router(activation_router)
                .session_messenger(messenger);
        }
        let effective_config = self.assembled_config.as_ref().map(|assembled| {
            self.config_override
                .clone()
                .unwrap_or_else(|| assembled.clone())
        });
        if let Some(config) = self.config_override.take() {
            self.inner = self.inner.config(config);
        }
        if let Some(provider) = self.provider_override.take() {
            self.inner = self.inner.provider(provider);
        }

        // The SDK consumes the installation managed by its own Host. Bind the
        // runtime and the built-in tool to the same registry and final trust
        // policy, including a config override applied after defaults assembly.
        let memory_store = match (&self.session_store, &effective_config) {
            (Some(store), Some(config)) => {
                let memory = match self.memory_store.take() {
                    Some(memory) => memory,
                    None => MemoryStore::new(
                        resolve_jiandu_data_root(std::env::var_os(BAMBOO_JIANDU_DATA_DIR_ENV))
                            .map_err(SdkError::Config)?
                            .into_path(),
                    ),
                };
                Some(memory.with_plugin_home(store.bamboo_home_dir().to_owned(), config.clone()))
            }
            _ => self.memory_store.take(),
        };
        if let Some(memory) = &memory_store {
            self.inner = self.inner.memory_store(memory.clone());
        }

        let mut sdk_skills = None;
        // An explicit `tools` policy (including the empty policy) always has
        // final precedence. Otherwise preserve an explicitly injected default
        // executor across defaults assembly.
        if let Some(tools) = self.tools.take() {
            let registry = ToolRegistry::new();
            for tool in tools {
                // Only rebind the SDK catalog instance. A caller's tool may
                // deliberately expose the same name with a different store.
                let tool: Arc<dyn Tool> = match &memory_store {
                    Some(memory)
                        if tool.name() == super::BuiltinTool::Memory.name()
                            && Arc::ptr_eq(&tool, &super::BuiltinTool::Memory.tool()) =>
                    {
                        Arc::new(bamboo_tools::tools::SessionMemoryTool::with_memory_store(
                            memory.clone(),
                        ))
                    }
                    _ => tool,
                };
                let _ = registry.register_shared(tool);
            }
            let builtin = match self.permission_checker.clone() {
                Some(checker) => bamboo_tools::BuiltinToolExecutor::with_registry_and_permissions(
                    registry, checker,
                ),
                None => bamboo_tools::BuiltinToolExecutor::with_registry(registry),
            };
            let executor: Arc<dyn ToolExecutor> =
                Arc::new(builtin.with_tool_event_publisher(self.tool_event_publisher.clone()));
            self.inner = self.inner.default_tools(executor);
        } else if let Some(executor) = self.default_tools_override.take() {
            self.inner = self.inner.default_tools(executor);
        } else if let Some(config) = effective_config {
            let builtin_tools = match self.permission_checker.clone() {
                Some(checker) => {
                    bamboo_tools::BuiltinToolExecutor::new_with_config_and_permissions(
                        config.clone(),
                        checker,
                    )
                }
                None => bamboo_tools::BuiltinToolExecutor::new_with_config(config.clone()),
            }
            .with_tool_event_publisher(self.tool_event_publisher.clone());
            if let Some(memory) = memory_store {
                if !builtin_tools.registry().unregister("memory") {
                    return Err(SdkError::Build("default memory tool unavailable".into()));
                }
                builtin_tools
                    .register_tool(bamboo_tools::tools::SessionMemoryTool::with_memory_store(
                        memory,
                    ))
                    .map_err(|error| SdkError::Build(error.to_string()))?;
            }
            if let (Some(sessions), Some(projects)) =
                (self.project_sessions.clone(), self.project_store.clone())
            {
                if !builtin_tools.registry().unregister("Workspace") {
                    return Err(SdkError::Build(
                        "default Workspace tool was unavailable for Project-aware replacement"
                            .to_string(),
                    ));
                }
                builtin_tools
                    .register_tool(bamboo_server_tools::ProjectWorkspaceTool::new(
                        sessions.clone(),
                        projects.clone(),
                    ))
                    .map_err(|error| SdkError::Build(error.to_string()))?;
                builtin_tools
                    .register_tool(bamboo_server_tools::ProjectTool::new(sessions, projects))
                    .map_err(|error| SdkError::Build(error.to_string()))?;
            }
            let mut session_message_tool = None;
            if let Some((sessions, messenger)) = session_messenger {
                let tool = Arc::new(
                        bamboo_server_tools::SessionMessageTool::new(messenger.clone())
                            .with_scoped_sender(Arc::new(
                                bamboo_server_tools::scoped_session_messaging::CanonicalSessionSendAdapter::new(
                                    sessions,
                                    messenger,
                                ),
                            )),
                    );
                builtin_tools
                    .registry()
                    .register_shared(tool.clone())
                    .map_err(|error| SdkError::Build(error.to_string()))?;
                session_message_tool = Some(tool);
            }
            if let (Some(manager), Some(sessions), Some(projects)) = (
                self.assembled_skill_manager.clone(),
                self.project_sessions.clone(),
                self.project_store.clone(),
            ) {
                sdk_skills = Some(Arc::new(super::skill_runtime::DefaultSdkSkills::new(
                    manager,
                    config.clone(),
                    sessions,
                    projects,
                )));
            }
            let builtin_tools = Arc::new(builtin_tools);
            let builtin_base: Arc<dyn ToolExecutor> = builtin_tools.clone();
            let executor: Arc<dyn ToolExecutor> = match self.assembled_mcp_tools.take() {
                Some(mcp_tools) => Arc::new(CompositeToolExecutor::new(builtin_base, mcp_tools)),
                None => builtin_base,
            };
            let executor = match self.session_store.clone() {
                Some(store) => {
                    let storage: Arc<dyn bamboo_agent_core::storage::Storage> = store.clone();
                    bamboo_server_tools::framework_session_tools::assemble_framework_session_tools_with_message(
                        executor,
                        builtin_tools,
                        store,
                        storage,
                        config,
                        self.session_root_creator.take(),
                        session_message_tool,
                    )
                }
                None => executor,
            };
            self.inner = self.inner.default_tools(executor);
        }

        let project_id = self
            .project_id
            .map(|value| {
                let normalized = value.trim().to_string();
                normalized
                    .parse::<bamboo_domain::ProjectId>()
                    .map_err(|_| SdkError::InvalidProjectId(value))
            })
            .transpose()?;
        if project_id.is_some() && self.project_store.is_none() {
            return Err(SdkError::Unsupported(
                "Project identity requires with_defaults_for_data_dir so the Project store, resolver, and Project-aware tools share one authority"
                    .to_string(),
            ));
        }
        if let (Some(store), Some(project_id)) = (self.project_store.as_ref(), project_id.as_ref())
        {
            let project = store
                .get(project_id)
                .map_err(|error| SdkError::ProjectUnavailable(error.to_string()))?;
            if project.status != bamboo_domain::ProjectStatus::Active {
                return Err(SdkError::ProjectUnavailable(format!(
                    "Project {project_id} is archived"
                )));
            }
        }
        let runtime = self
            .inner
            .build()
            .map_err(|e| SdkError::Build(e.to_string()))?;
        let mut agent = Agent::from_runtime_with_config(
            runtime,
            self.system_prompt,
            self.model,
            self.session_model,
            project_id,
            self.session_store,
            self.permission_checker,
            self.permission_mode,
        );
        agent.sdk_skills = sdk_skills;
        agent.provider_scope = provider_scope;
        agent.provider_scope_is_instance = provider_scope_is_instance;
        agent.native_provider_binding = native_binding;
        agent.caller_provider_binding = caller_binding;
        agent.routing_config = routing_config;
        Ok(agent)
    }
}

impl Default for AgentBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Apply `api_key` to the effective provider's in-memory config slot.
///
/// If the provider stanza already exists, its key is overwritten. If it is
/// absent (the common default-config / no-`config.json` case), a minimal stanza
/// is **fabricated** from `{"api_key": …}` — every other field is serde-default
/// (all `Option`/`Vec`/`flatten`), so `.api_key("sk-…")` alone is enough to make
/// a fresh data dir usable. Only the keyed providers (`openai` / `anthropic` /
/// `gemini`) accept an API key supplied through this SDK method.
fn apply_api_key(config: &mut Config, api_key: &str) -> Result<(), SdkError> {
    if config.has_retired_provider_default() {
        return Err(SdkError::UnsupportedApiKeyProvider {
            provider: "copilot".into(),
        });
    }
    let provider_key = config.effective_default_provider().to_string();
    if let Some(instance) = config.provider_instances.get_mut(&provider_key) {
        let provider = instance.provider_type.clone();
        if !matches!(provider.as_str(), "openai" | "anthropic" | "gemini") {
            return Err(SdkError::UnsupportedApiKeyProvider { provider });
        }
        instance.api_key = api_key.to_string();
        instance.api_key_encrypted = None;
        instance
            .extra
            .remove(bamboo_config::PROVIDER_INSTANCE_API_KEY_FROM_ENV_CONFIG_KEY);
        return Ok(());
    }

    // A minimal `{"api_key": …}` stanza; every other provider-config field
    // deserializes to its serde default, so the target type is inferred from
    // the assignment below (no `serde` trait import needed).
    let stanza = || serde_json::json!({ "api_key": api_key });

    let provider = provider_key;
    let providers = config.providers_mut();
    match provider.as_str() {
        "openai" => match providers.openai.as_mut() {
            Some(c) => {
                c.api_key = api_key.to_string();
                Ok(())
            }
            None => {
                providers.openai = Some(serde_json::from_value(stanza()).map_err(|error| {
                    SdkError::Config(format!(
                        "could not construct openai API-key config: {error}"
                    ))
                })?);
                Ok(())
            }
        },
        "anthropic" => match providers.anthropic.as_mut() {
            Some(c) => {
                c.api_key = api_key.to_string();
                Ok(())
            }
            None => {
                providers.anthropic = Some(serde_json::from_value(stanza()).map_err(|error| {
                    SdkError::Config(format!(
                        "could not construct anthropic API-key config: {error}"
                    ))
                })?);
                Ok(())
            }
        },
        "gemini" => match providers.gemini.as_mut() {
            Some(c) => {
                c.api_key = api_key.to_string();
                Ok(())
            }
            None => {
                providers.gemini = Some(serde_json::from_value(stanza()).map_err(|error| {
                    SdkError::Config(format!(
                        "could not construct gemini API-key config: {error}"
                    ))
                })?);
                Ok(())
            }
        },
        _ => Err(SdkError::UnsupportedApiKeyProvider { provider }),
    }
}

/// Apply an SDK provider override without bypassing provider-instance
/// authority. Exact ids win (including disabled ids, which the factory then
/// rejects); a built-in type selects the lexicographically first enabled
/// instance of that type. Only when no instance matches do we deliberately
/// fall back to the legacy single-provider slot.
fn select_provider_override(config: &mut Config, requested: &str) -> Result<(), SdkError> {
    if config.provider_instances.contains_key(requested) {
        config.default_provider_instance = Some(requested.to_string());
        return Ok(());
    }

    let requested_type = requested.to_ascii_lowercase();
    if config.is_retired_provider_alias(&requested_type) {
        return Err(SdkError::Config(format!(
            "Provider instance '{requested_type}' was retired"
        )));
    }
    let mut matching = config
        .provider_instances
        .iter()
        .filter(|(_, instance)| instance.enabled && instance.provider_type == requested_type)
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    matching.sort();
    if let Some(instance_id) = matching.into_iter().next() {
        config.default_provider_instance = Some(instance_id);
        return Ok(());
    }

    config.default_provider_instance = None;
    config.provider = requested_type;
    Ok(())
}

/// A configured Chat reference names an exact account, not a provider-type
/// alias that may silently choose a different enabled instance.
fn select_configured_chat_target(
    config: &mut Config,
    target: &bamboo_domain::ProviderModelRef,
) -> Result<(), SdkError> {
    if target.provider.trim().is_empty()
        || target.model.trim().is_empty()
        || target.provider.trim() != target.provider
        || target.model.trim() != target.model
    {
        return Err(SdkError::Config(
            "Configured Chat provider/model reference is invalid".into(),
        ));
    }
    if let Some(instance) = config.provider_instances.get(&target.provider) {
        if !instance.enabled {
            return Err(SdkError::Config(format!(
                "Configured Chat provider '{}' is disabled",
                target.provider
            )));
        }
        if bamboo_config::explicit_runtime_models(instance)
            .map_err(SdkError::Config)?
            .is_some_and(|models| !models.contains(&target.model))
        {
            return Err(SdkError::Config(format!(
                "Configured Chat model '{}' is not admitted for '{}'",
                target.model, target.provider
            )));
        }
        config.default_provider_instance = Some(target.provider.clone());
        return Ok(());
    }
    let exact_legacy = bamboo_config::synthesize_legacy_instances(config)
        .into_iter()
        .any(|(id, _)| id == target.provider);
    let active_legacy = config.provider_instances.is_empty()
        && config.effective_default_provider() == target.provider
        && bamboo_llm::is_configured_provider_type(target.provider.as_str());
    if !exact_legacy && !active_legacy {
        return Err(SdkError::Config(format!(
            "Configured Chat provider '{}' is unavailable",
            target.provider
        )));
    }
    config.default_provider_instance = None;
    config.provider = target.provider.clone();
    Ok(())
}

fn permission_checker_for_mode(mode: PermissionMode) -> Option<Arc<dyn PermissionChecker>> {
    let config = Arc::new(PermissionConfig::new());
    config.set_mode(mode);
    let base: Arc<dyn PermissionChecker> = Arc::new(ConfigPermissionChecker::new(config.clone()));
    Some(Arc::new(ModeAwarePermissionChecker::new(base, config)))
}

#[cfg(test)]
mod tests {
    use super::{
        apply_api_key, permission_checker_for_mode, select_provider_override, AgentBuilder,
    };
    use async_trait::async_trait;
    use bamboo_agent_core::tools::{
        FunctionCall, Tool, ToolCall, ToolCtx, ToolError, ToolExecutionContext, ToolExecutor,
        ToolOutcome, ToolResult,
    };
    use bamboo_agent_core::{Message, ToolSchema};
    use bamboo_llm::{Config, LLMProvider, LLMStream};
    use bamboo_plugin_protocol::InMemoryToolEventRecorder;
    use bamboo_tools::permission::PermissionMode;
    use bamboo_tools::ToolRegistry;
    use futures::stream;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::sync::{Notify, RwLock};

    fn execution_context<'a>(
        session_id: &'a str,
        tool_call_id: &'a str,
    ) -> ToolExecutionContext<'a> {
        ToolExecutionContext {
            executing_supervisor: None,
            session_id: Some(session_id),
            root_session_id: None,
            tool_call_id,
            event_tx: None,
            available_tool_schemas: None,
            bypass_permissions: false,
            auto_approve_permissions: false,
            plan_read_only: false,
            can_async_resume: false,
            bash_completion_sink: None,
            pre_parsed_args: None,
        }
    }

    /// `.api_key()` must FABRICATE a usable stanza for each keyed provider when
    /// the config has none — i.e. a key-only JSON deserializes into the provider
    /// config. If a provider struct ever gains a required, non-`#[serde(default)]`
    /// field, `serde_json::from_value` fails and this test catches it (instead of
    /// the feature silently degrading to a confusing runtime warning).
    #[test]
    fn api_key_fabricates_stanza_for_keyed_providers() {
        for provider in ["openai", "anthropic", "gemini"] {
            let mut config = Config::default();
            config.provider = provider.to_string();
            // Force the absent-stanza (fabricate) path.
            config.providers_mut().openai = None;
            config.providers_mut().anthropic = None;
            config.providers_mut().gemini = None;

            apply_api_key(&mut config, "sk-test-123").expect("keyed provider accepts api_key");

            let key = match provider {
                "openai" => config
                    .providers()
                    .openai
                    .as_ref()
                    .map(|c| c.api_key.as_str()),
                "anthropic" => config
                    .providers()
                    .anthropic
                    .as_ref()
                    .map(|c| c.api_key.as_str()),
                "gemini" => config
                    .providers()
                    .gemini
                    .as_ref()
                    .map(|c| c.api_key.as_str()),
                _ => unreachable!(),
            };
            assert_eq!(
                key,
                Some("sk-test-123"),
                "expected a fabricated {provider} stanza carrying the api_key"
            );
        }
    }

    /// The contract `.provider_name()` relies on: selecting the provider (setting
    /// `config.provider`) BEFORE `apply_api_key` routes the key onto the chosen
    /// provider, not config.json's default. Regression guard for the ordering in
    /// `with_defaults_for_data_dir`.
    #[test]
    fn provider_selection_before_api_key_routes_key_to_chosen_provider() {
        let mut config = Config::default();
        config.provider = "anthropic".to_string(); // config.json default
        config.providers_mut().openai = None;
        config.providers_mut().anthropic = None;

        // Simulate `.provider_name("openai")` (set first), then `.api_key(...)`.
        config.provider = "openai".to_string();
        apply_api_key(&mut config, "sk-openai-xyz").expect("openai accepts api_key");

        assert_eq!(
            config
                .providers()
                .openai
                .as_ref()
                .map(|c| c.api_key.as_str()),
            Some("sk-openai-xyz"),
            "api_key must land on the selected provider (openai), not the default"
        );
        assert!(
            config.providers().anthropic.is_none(),
            "the default provider must not receive the key"
        );
    }

    #[test]
    fn provider_override_prefers_exact_instance_then_deterministic_type_match() {
        let mut config = Config::default();
        for (id, provider_type, enabled) in [
            ("Work-Exact", "openai", false),
            ("z-enabled", "openai", true),
            ("a-enabled", "openai", true),
            ("anthropic-work", "anthropic", true),
        ] {
            config.provider_instances.insert(
                id.to_string(),
                serde_json::from_value(serde_json::json!({
                    "provider_type": provider_type,
                    "enabled": enabled
                }))
                .unwrap(),
            );
        }

        select_provider_override(&mut config, "Work-Exact").unwrap();
        assert_eq!(
            config.default_provider_instance.as_deref(),
            Some("Work-Exact"),
            "exact id wins even when disabled so factory validation stays fail-closed"
        );

        select_provider_override(&mut config, "OPENAI").unwrap();
        assert_eq!(
            config.default_provider_instance.as_deref(),
            Some("a-enabled")
        );
    }

    #[test]
    fn api_key_updates_effective_instance_and_clears_environment_marker() {
        let mut config = Config::default();
        config.provider_instances.insert(
            "work".to_string(),
            serde_json::from_value(serde_json::json!({
                "provider_type": "openai",
                "enabled": true,
                "api_key_from_env": true
            }))
            .unwrap(),
        );
        config.default_provider_instance = Some("work".to_string());

        apply_api_key(&mut config, "sk-sdk-override").unwrap();
        let instance = &config.provider_instances["work"];
        assert_eq!(instance.api_key, "sk-sdk-override");
        assert!(instance.api_key_encrypted.is_none());
        assert!(!bamboo_config::provider_instance_api_key_from_env(instance));
        assert!(
            config.providers().openai.is_none(),
            "instance override must not fabricate a legacy slot"
        );
    }

    #[test]
    fn provider_override_falls_back_to_legacy_slot_only_without_matching_instance() {
        let mut config = Config::default();
        config.provider_instances.insert(
            "anthropic-work".to_string(),
            serde_json::from_value(serde_json::json!({
                "provider_type": "anthropic",
                "enabled": true
            }))
            .unwrap(),
        );
        config.default_provider_instance = Some("anthropic-work".to_string());
        config.providers_mut().gemini = None;

        select_provider_override(&mut config, "GEMINI").unwrap();
        assert!(config.default_provider_instance.is_none());
        assert_eq!(config.provider, "gemini");
        apply_api_key(&mut config, "gemini-sdk-key").unwrap();
        assert_eq!(
            config
                .providers()
                .gemini
                .as_ref()
                .map(|provider| provider.api_key.as_str()),
            Some("gemini-sdk-key")
        );
    }

    #[test]
    fn unsupported_api_key_provider_is_typed() {
        for provider in ["copilot", "unknown-provider"] {
            let mut config = Config::default();
            config.provider = provider.to_string();
            let error = apply_api_key(&mut config, "not-applicable").unwrap_err();
            assert!(matches!(
                error,
                super::SdkError::UnsupportedApiKeyProvider { provider: actual }
                    if actual == provider
            ));
        }
    }

    #[tokio::test]
    async fn sdk_memory_tool_uses_the_runtime_store_for_this_host() {
        let home = tempfile::tempdir().unwrap();
        let memory = super::MemoryStore::new(home.path().join("shared-memory"));
        memory
            .write_session_topic("sdk-binding", "state", "from this host")
            .await
            .unwrap();
        let custom = super::MemoryStore::new(home.path().join("custom-memory"));
        custom
            .write_session_topic("sdk-binding", "state", "caller store")
            .await
            .unwrap();
        let call = ToolCall {
            id: "sdk-memory".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "memory".into(),
                arguments: serde_json::json!({"action":"session_read", "topic":"state"})
                    .to_string(),
            },
        };
        for selection in ["default", "explicit", "custom", "empty"] {
            let builder = AgentBuilder::new()
                .provider(Arc::new(NeverCalledProvider))
                .test_memory_store(memory.clone())
                .with_defaults_for_data_dir(home.path().join(selection))
                .await
                .unwrap();
            let agent = match selection {
                "explicit" => builder.tools([super::super::BuiltinTool::Memory.tool()]),
                "custom" => builder.tool(
                    bamboo_tools::tools::SessionMemoryTool::with_memory_store(custom.clone()),
                ),
                "empty" => builder.no_tools(),
                _ => builder,
            }
            .build()
            .unwrap();
            let tools = agent.inner.default_tools();
            if selection == "empty" {
                assert!(tools.list_tools().is_empty());
                continue;
            }
            let result = tools
                .execute_with_context(&call, execution_context("sdk-binding", &call.id))
                .await
                .unwrap();
            assert!(result.success);
            let body: serde_json::Value = serde_json::from_str(&result.result).unwrap();
            let expected = if selection == "custom" {
                "caller store"
            } else {
                "from this host"
            };
            assert_eq!(body["content"], expected, "{selection}");
        }
    }

    #[tokio::test]
    async fn defaults_surface_typed_api_key_error_for_unsupported_provider() {
        for provider in ["copilot", "unknown-provider"] {
            let tmp = tempfile::tempdir().unwrap();
            std::fs::write(
                tmp.path().join("config.json"),
                serde_json::json!({ "provider": provider }).to_string(),
            )
            .unwrap();
            let error = AgentBuilder::new()
                .api_key("not-applicable")
                .with_defaults_for_data_dir(tmp.path().to_path_buf())
                .await
                .err()
                .expect("unsupported provider must fail before creation");
            assert!(matches!(
                error,
                super::SdkError::UnsupportedApiKeyProvider { provider: actual }
                    if actual == provider
            ));
        }
    }

    struct BlockingDoneProvider {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        calls: AtomicUsize,
    }

    struct PanickingProvider {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl LLMProvider for PanickingProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, bamboo_llm::LLMError> {
            self.entered.notify_one();
            self.release.notified().await;
            panic!("injected direct SDK provider panic");
        }
    }

    #[async_trait]
    impl LLMProvider for BlockingDoneProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, bamboo_llm::LLMError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
            Ok(Box::pin(stream::iter([
                Ok(bamboo_llm::LLMChunk::Token("done".to_string())),
                Ok(bamboo_llm::LLMChunk::Done),
            ])))
        }
    }

    struct RecordingActivationSpawner {
        reservations: AtomicUsize,
        launches: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl bamboo_engine::SessionActivationSpawner for RecordingActivationSpawner {
        async fn reserve_activation(
            &self,
            _target_session_id: &str,
            _inbox_generation: u64,
        ) -> Result<
            bamboo_engine::SessionActivationReserveOutcome,
            bamboo_domain::SessionActivationError,
        > {
            let ordinal = self.reservations.fetch_add(1, Ordering::SeqCst) + 1;
            let launches = self.launches.clone();
            Ok(bamboo_engine::SessionActivationReserveOutcome::Reserved(
                bamboo_engine::SessionActivationLaunch::new(
                    format!("sdk-successor-{ordinal}"),
                    move || {
                        launches.fetch_add(1, Ordering::SeqCst);
                    },
                ),
            ))
        }
    }

    #[tokio::test]
    async fn session_delivery_injects_one_coherent_plane_for_every_run() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let router = bamboo_engine::SessionActivationRouter::new();

        let agent = AgentBuilder::new()
            .session_delivery(router.clone())
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();

        let runtime_inbox = agent
            .session_inbox()
            .expect("SDK must inject the inbox into every execution");
        assert!(Arc::ptr_eq(
            agent
                .activation_router()
                .expect("SDK must inject the activation router"),
            &router
        ));
        let messenger = agent
            .session_messenger()
            .expect("SDK must assemble one messenger from the same handles");
        assert!(Arc::ptr_eq(messenger.inbox(), runtime_inbox));
        let activation: Arc<dyn bamboo_domain::SessionActivationPort> = router;
        assert!(Arc::ptr_eq(messenger.activation(), &activation));

        let tools = agent.inner.default_tools();
        assert!(tools.owns_exact_tool("session_message"));
        assert_eq!(
            tools
                .list_tools()
                .iter()
                .filter(|schema| schema.function.name == "session_message")
                .count(),
            1
        );
        let mut session = agent.new_session("sdk-peer-tools").unwrap();
        session.add_message(Message::user("tool discovery"));
        agent.storage().save_session(&session).await.unwrap();
        for action in ["list_targets", "send", "reply"] {
            let call = ToolCall {
                id: format!("sdk-peer-{action}"),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "session_message".into(),
                    arguments: match action {
                        "send" => serde_json::json!({"action": action, "target_session_id": "unknown", "operation_id": "blocked-send", "message": "blocked"}),
                        "reply" => serde_json::json!({"action": action, "reply_to": "unknown", "operation_id": "blocked-reply", "message": "blocked"}),
                        _ => serde_json::json!({"action": action}),
                    }.to_string(),
                },
            };
            let mut ctx = execution_context(&session.id, &call.id);
            ctx.plan_read_only = true;
            ctx.bypass_permissions = true;
            ctx.auto_approve_permissions = true;
            let result = tools.execute_with_context(&call, ctx).await;
            if action == "list_targets" {
                let result = result.unwrap();
                assert!(result.success);
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&result.result).unwrap(),
                    serde_json::json!({"targets": [], "truncated": false})
                );
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[tokio::test]
    async fn session_delivery_preserves_explicit_tool_policy_and_missing_delivery_is_unavailable() {
        let defaults = build_with_tool_policy(|builder| builder).await;
        assert!(!defaults
            .inner
            .default_tools()
            .owns_exact_tool("session_message"));
        let call = ToolCall {
            id: "sdk-missing-peer-plane".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "session_message".into(),
                arguments: serde_json::json!({"action": "list_targets"}).to_string(),
            },
        };
        assert!(defaults.inner.default_tools().execute(&call).await.is_err());

        for policy in ["no_tools", "empty_tools", "selected", "executor"] {
            let tmp = tempfile::tempdir().unwrap();
            write_test_config(tmp.path());
            let builder = AgentBuilder::new()
                .session_delivery(bamboo_engine::SessionActivationRouter::new())
                .with_defaults_for_data_dir(tmp.path().to_path_buf())
                .await
                .unwrap();
            let builder = match policy {
                "no_tools" => builder.no_tools(),
                "empty_tools" => builder.tools(std::iter::empty::<Arc<dyn Tool>>()),
                "selected" => builder.tools([super::super::BuiltinTool::Read.tool()]),
                _ => builder.default_tools(Arc::new(
                    bamboo_tools::BuiltinToolExecutor::with_registry(ToolRegistry::new()),
                )),
            };
            let agent = builder.build().unwrap();
            assert!(agent.session_messenger().is_some());
            let tools = agent.inner.default_tools();
            assert!(!tools.owns_exact_tool("session_message"), "{policy}");
            let names: Vec<_> = tools
                .list_tools()
                .into_iter()
                .map(|schema| schema.function.name)
                .collect();
            assert_eq!(
                names,
                if policy == "selected" {
                    vec!["Read"]
                } else {
                    vec![]
                },
                "{policy}"
            );
        }
    }

    #[tokio::test]
    async fn direct_sdk_run_owns_delivery_and_terminal_race_launches_once() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let router = bamboo_engine::SessionActivationRouter::new();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = Arc::new(BlockingDoneProvider {
            entered: entered.clone(),
            release: release.clone(),
            calls: AtomicUsize::new(0),
        });
        let launches = Arc::new(AtomicUsize::new(0));
        let spawner = Arc::new(RecordingActivationSpawner {
            reservations: AtomicUsize::new(0),
            launches: launches.clone(),
        });
        router.set_spawner(spawner.clone()).await;

        let agent = AgentBuilder::new()
            .model("test-model")
            .provider(provider.clone())
            .no_tools()
            .session_delivery(router.clone())
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let mut session = agent.new_session("sdk-direct-delivery").unwrap();
        session.add_message(Message::user("first"));
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed SDK session");

        let mut events = agent.run_stream_session(session);
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .expect("direct SDK provider must be active");
        let messenger = agent.session_messenger().expect("configured SDK messenger");
        let envelope = bamboo_domain::SessionMessageEnvelope::user_input(
            "sdk-direct-delivery",
            "terminal window",
        );
        let receipt = messenger.send(envelope.clone()).await.unwrap();
        assert_eq!(
            receipt.activation,
            bamboo_domain::SessionActivationDisposition::ActiveNotified
        );
        assert_eq!(
            spawner.reservations.load(Ordering::SeqCst),
            0,
            "an active direct SDK execution owns the logical session"
        );

        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while events.recv().await.is_some() {}
        })
        .await
        .expect("direct SDK run must finalize");
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 1);
        assert_eq!(launches.load(Ordering::SeqCst), 1);

        // The launched successor deliberately leaves the poison claim pending.
        // Replaying the same durable generation is bounded and cannot launch a
        // recursive provider loop.
        router
            .begin_finalization("sdk-direct-delivery", "sdk-successor-1")
            .await;
        assert_eq!(
            router
                .finish_finalization("sdk-direct-delivery", "sdk-successor-1", 0,)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            bamboo_domain::SessionActivationPort::request_activation(
                router.as_ref(),
                "sdk-direct-delivery",
                receipt.delivery.generation,
            )
            .await
            .unwrap(),
            bamboo_domain::SessionActivationDisposition::ActivationCoalesced
        );
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn aborted_direct_sdk_run_releases_owner_and_launches_pending_successor() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let router = bamboo_engine::SessionActivationRouter::new();
        let entered = Arc::new(Notify::new());
        let provider = Arc::new(BlockingDoneProvider {
            entered: entered.clone(),
            release: Arc::new(Notify::new()),
            calls: AtomicUsize::new(0),
        });
        let launches = Arc::new(AtomicUsize::new(0));
        let spawner = Arc::new(RecordingActivationSpawner {
            reservations: AtomicUsize::new(0),
            launches: launches.clone(),
        });
        router.set_spawner(spawner.clone()).await;

        let agent = AgentBuilder::new()
            .model("test-model")
            .provider(provider)
            .no_tools()
            .session_delivery(router.clone())
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let mut session = agent.new_session("sdk-direct-abort").unwrap();
        session.add_message(Message::user("block"));
        agent.storage().save_session(&session).await.unwrap();

        let running_agent = agent.clone();
        let task = tokio::spawn(async move { running_agent.run_session(&mut session).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .expect("direct SDK provider must be active before abort");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());

        let receipt = agent
            .session_messenger()
            .unwrap()
            .send(bamboo_domain::SessionMessageEnvelope::user_input(
                "sdk-direct-abort",
                "after abort",
            ))
            .await
            .unwrap();
        assert!(matches!(
            receipt.activation,
            bamboo_domain::SessionActivationDisposition::ActiveNotified
                | bamboo_domain::SessionActivationDisposition::ActivationReserved
                | bamboo_domain::SessionActivationDisposition::ActivationCoalesced
        ));

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while launches.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("abandoned owner must hand durable work to one successor");
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 1);
        assert_eq!(launches.load(Ordering::SeqCst), 1);
        assert!(router.owns_run("sdk-direct-abort", "sdk-successor-1").await);
    }

    #[tokio::test]
    async fn panicking_direct_sdk_run_releases_owner_and_launches_pending_successor_once() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let router = bamboo_engine::SessionActivationRouter::new();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let launches = Arc::new(AtomicUsize::new(0));
        let spawner = Arc::new(RecordingActivationSpawner {
            reservations: AtomicUsize::new(0),
            launches: launches.clone(),
        });
        router.set_spawner(spawner.clone()).await;

        let agent = AgentBuilder::new()
            .model("test-model")
            .provider(Arc::new(PanickingProvider {
                entered: entered.clone(),
                release: release.clone(),
            }))
            .no_tools()
            .session_delivery(router.clone())
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let mut session = agent.new_session("sdk-direct-panic").unwrap();
        session.add_message(Message::user("panic after durable delivery"));
        agent.storage().save_session(&session).await.unwrap();

        let running_agent = agent.clone();
        let task = tokio::spawn(async move { running_agent.run_session(&mut session).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .expect("direct SDK provider must be active before panic");
        let receipt = agent
            .session_messenger()
            .unwrap()
            .send(bamboo_domain::SessionMessageEnvelope::user_input(
                "sdk-direct-panic",
                "survive provider panic",
            ))
            .await
            .unwrap();
        assert_eq!(
            receipt.activation,
            bamboo_domain::SessionActivationDisposition::ActiveNotified
        );

        release.notify_one();
        assert!(task.await.unwrap_err().is_panic());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while launches.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("panicking owner must hand durable work to one successor");
        assert_eq!(spawner.reservations.load(Ordering::SeqCst), 1);
        assert_eq!(launches.load(Ordering::SeqCst), 1);
        assert!(router.owns_run("sdk-direct-panic", "sdk-successor-1").await);
    }

    #[tokio::test]
    async fn cloned_sdk_agents_cannot_run_one_logical_session_concurrently() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let router = bamboo_engine::SessionActivationRouter::new();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let provider = Arc::new(BlockingDoneProvider {
            entered: entered.clone(),
            release: release.clone(),
            calls: AtomicUsize::new(0),
        });
        let agent = AgentBuilder::new()
            .model("test-model")
            .provider(provider.clone())
            .no_tools()
            .session_delivery(router)
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let mut first_session = agent.new_session("sdk-direct-collision").unwrap();
        first_session.add_message(Message::user("first"));
        agent.storage().save_session(&first_session).await.unwrap();
        let mut second_session = first_session.clone();

        let first_agent = agent.clone();
        let first = tokio::spawn(async move { first_agent.run_session(&mut first_session).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .expect("first provider execution must start");

        let second_error = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            agent.run_session(&mut second_session),
        )
        .await
        .expect("colliding SDK execution must fail promptly")
        .unwrap_err();
        assert!(
            second_error
                .to_string()
                .contains("session activation owner collision"),
            "unexpected collision error: {second_error}"
        );
        assert_eq!(
            provider.calls.load(Ordering::SeqCst),
            1,
            "the rejected clone must never enter provider I/O"
        );

        release.notify_one();
        first.await.unwrap().unwrap();
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn session_delivery_fails_closed_without_defaults_store() {
        let error = AgentBuilder::new()
            .session_delivery(bamboo_engine::SessionActivationRouter::new())
            .build()
            .err()
            .expect("session delivery without an authoritative SDK store must fail");
        assert!(
            matches!(error, super::SdkError::Unsupported(message) if message.contains("with_defaults_for_data_dir"))
        );
    }

    #[tokio::test]
    async fn defaults_scoped_sender_retains_legacy_deny_and_original_caller_at_canonical_inbox() {
        use bamboo_agent_core::tools::with_executing_session_caller;
        use bamboo_agent_core::Session;
        use bamboo_domain::{SessionCallerReference, SessionInboxPort};
        use bamboo_tools::permission::{
            ConfigPermissionChecker, PermissionConfig, PermissionRule, PermissionType,
        };

        let home = tempfile::tempdir().unwrap();
        let config = Arc::new(PermissionConfig::new());
        config.set_enabled(false);
        let agent = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .permission_checker(Arc::new(ConfigPermissionChecker::new(config.clone())))
            .session_delivery(bamboo_engine::SessionActivationRouter::new())
            .with_defaults_for_data_dir(home.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let tools = agent.inner.default_tools();
        assert_eq!(
            tools.execution_contract_for_exact("session_message"),
            Some(bamboo_server_tools::session_message::SCOPED_SESSION_SEND_EXECUTION_CONTRACT)
        );
        assert!(tools
            .execution_contract_for_exact("default::session_message")
            .is_none());
        let root = Session::new("sdk-scoped-root", "model");
        let source = Session::new_child_of("sdk-scoped-source", &root, "model", "source");
        let target = Session::new_child_of("sdk-scoped-target", &root, "model", "target");
        for session in [&root, &source, &target] {
            agent.storage().save_session(session).await.unwrap();
        }
        let inbox = bamboo_storage::FileSessionInbox::new(
            agent.session_store.as_ref().unwrap().clone(),
            bamboo_domain::SessionInboxLimits::default(),
        );
        let legacy_resource = format!("session_control followup {}", target.id);
        config.add_rule(PermissionRule::new(
            PermissionType::ExecuteCommand,
            &legacy_resource,
            false,
        ));
        let call = ToolCall { id:"sdk-scoped-send".into(), tool_type:"function".into(), function:FunctionCall {
            name:"session_message".into(), arguments:serde_json::json!({
                "action":"send", "target_session_id":target.id, "operation_id":"sdk-scoped-operation",
                "message":"bounded SDK input", "delivery_intent":"queue_only",
            }).to_string(),
        }};
        let error = with_executing_session_caller(
            Some(Arc::new(SessionCallerReference::from(&source))),
            tools.execute_with_context(&call, execution_context(&source.id, &call.id)),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("legacy followup policy"));
        assert_eq!(inbox.inspect(&target.id).await.unwrap().generation, 0);
        assert!(config.remove_rule(PermissionType::ExecuteCommand, &legacy_resource));
        let error = tools
            .execute_with_context(&call, execution_context(&source.id, &call.id))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("authority_unavailable"));
        let receipt = with_executing_session_caller(
            Some(Arc::new(SessionCallerReference::from(&source))),
            tools.execute_with_context(&call, execution_context(&source.id, &call.id)),
        )
        .await
        .unwrap();
        let receipt: serde_json::Value = serde_json::from_str(&receipt.result).unwrap();
        assert_eq!(receipt["admitted"], true);
        assert_eq!(receipt["terminal"], "not_observed");
        assert_eq!(inbox.inspect(&target.id).await.unwrap().generation, 1);
        assert!(agent
            .storage()
            .load_session(&target.id)
            .await
            .unwrap()
            .unwrap()
            .messages
            .is_empty());
    }

    #[tokio::test]
    async fn defaults_host_discovery_uses_read_scope_with_configless_sdk_without_granting_raw_history(
    ) {
        use bamboo_agent_core::tools::with_executing_session_caller;
        use bamboo_agent_core::Session;
        use bamboo_domain::{
            HostScopeSessionObservation, HostSessionRight, HostSessionScopeBinding,
            HostSessionTargetScope, SessionCallerReference, HOST_SESSION_SCOPE_VERSION,
        };

        let home = tempfile::tempdir().unwrap();
        let agent = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .with_defaults_for_data_dir(home.path().into())
            .await
            .unwrap()
            .build()
            .unwrap();
        assert!(agent.permission_checker.is_none());
        let tools = agent.inner.default_tools();
        assert!(tools.owns_exact_tool("session_history_current"));
        let caller = Session::new("sdk-host-reader", "model");
        let mut target = Session::new("sdk-host-target", "model");
        target.set_project_id_meta("explicit-target-project");
        for session in [&caller, &target] {
            agent.storage().save_session(session).await.unwrap();
        }
        agent
            .session_store
            .as_ref()
            .unwrap()
            .install_host_session_scope(
                0,
                HostSessionScopeBinding {
                    schema_version: HOST_SESSION_SCOPE_VERSION,
                    grant_id: uuid::Uuid::new_v4(),
                    revision: 1,
                    caller: HostScopeSessionObservation::capture(&caller, vec![]).unwrap(),
                    targets: [(
                        target.id.clone(),
                        HostSessionTargetScope {
                            observation: HostScopeSessionObservation::capture(&target, vec![])
                                .unwrap(),
                            rights: [HostSessionRight::ListMetadata].into(),
                        },
                    )]
                    .into(),
                    creates: Default::default(),
                },
            )
            .await
            .unwrap();
        for (action, allowed) in [("list", true), ("read_messages", false)] {
            let args = if action == "list" {
                serde_json::json!({"action":"list"})
            } else {
                serde_json::json!({"action":action,"session_id":target.id})
            };
            let call = ToolCall {
                id: format!("sdk-host-{action}"),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "session_history".into(),
                    arguments: args.to_string(),
                },
            };
            let observed = with_executing_session_caller(
                Some(Arc::new(SessionCallerReference::from(&caller))),
                tools.execute_with_context(&call, execution_context(&caller.id, &call.id)),
            )
            .await;
            if allowed {
                let page: serde_json::Value =
                    serde_json::from_str(&observed.unwrap().result).unwrap();
                assert_eq!(page["sessions"][0]["session_id"], target.id);
            } else {
                assert!(observed.is_err());
            }
        }
    }

    struct BlockedSdkRootPort(AtomicUsize);
    #[async_trait]
    impl bamboo_server_tools::session_control::root_creation::SessionRootCreatePort
        for BlockedSdkRootPort
    {
        async fn scope(
            &self,
            _: &bamboo_domain::SessionCallerReference,
        ) -> Result<ToolResult, ToolError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult::text(false, serde_json::json!({
                "code":"host_root_first_input_unavailable", "message":"synthetic unconfigured first-input port"
            }).to_string()))
        }
        async fn create(
            &self,
            _: &bamboo_domain::SessionCallerReference,
            _: bamboo_server_tools::session_control::root_creation::SupervisedRootCreateRequest,
        ) -> Result<ToolResult, ToolError> {
            panic!("blocked scope must not start a Root writer")
        }
    }

    #[tokio::test]
    async fn defaults_install_fresh_root_tool_and_preserve_the_specific_host_port_blocker() {
        use bamboo_agent_core::tools::{
            with_executing_session_caller, FRAMEWORK_ROOT_SPAWN_CONTRACT_V1,
        };
        use bamboo_domain::{Session, SessionCallerReference};
        for configured in [false, true] {
            let home = tempfile::tempdir().unwrap();
            let port = Arc::new(BlockedSdkRootPort(AtomicUsize::new(0)));
            let mut builder = AgentBuilder::new().provider(Arc::new(NeverCalledProvider));
            if configured {
                builder = builder.session_root_creator(port.clone());
            }
            let agent = builder
                .with_defaults_for_data_dir(home.path().into())
                .await
                .unwrap()
                .build()
                .unwrap();
            let tools = agent.inner.default_tools();
            assert_eq!(
                tools.execution_contract_for_exact("spawn_session"),
                Some(FRAMEWORK_ROOT_SPAWN_CONTRACT_V1)
            );
            assert!(
                tools.owns_exact_tool("session_history")
                    && tools.owns_exact_tool("session_history_current")
            );
            for kind in [
                bamboo_agent_core::tools::FrameworkSessionToolKind::History,
                bamboo_agent_core::tools::FrameworkSessionToolKind::CurrentHistory,
                bamboo_agent_core::tools::FrameworkSessionToolKind::SpawnRoot,
            ] {
                let proof = tools
                    .framework_session_tool_for_exact(kind.execution_name())
                    .unwrap();
                assert_eq!(proof.kind(), kind);
                assert!(Arc::ptr_eq(
                    &proof.instance(),
                    &tools
                        .tool_instance_for_exact(kind.execution_name())
                        .unwrap()
                ));
            }
            // No configured coherent delivery port means no synthetic send.
            assert!(tools
                .framework_session_tool_for_exact("session_message")
                .is_none());
            let mut caller = Session::new("sdk-default-root-caller", "model");
            caller.session_version = None;
            agent.storage().save_session(&caller).await.unwrap();
            let call = ToolCall { id:"sdk-default-fresh-root".into(), tool_type:"function".into(), function:FunctionCall {
                name:"spawnSession".into(), arguments:serde_json::json!({
                    "operation_id":uuid::Uuid::new_v4(), "expected_state_revision":1,
                    "project_id":"explicit-project", "workspace_path":"/explicit/host-bound", "message":"bounded instruction"
                }).to_string(),
            }};
            let error = with_executing_session_caller(
                Some(Arc::new(SessionCallerReference::from(&caller))),
                tools.execute_with_context(&call, execution_context(&caller.id, &call.id)),
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains(if configured {
                "host_root_first_input_unavailable"
            } else {
                "session_root_creator_unconfigured"
            }));
            assert_eq!(port.0.load(Ordering::SeqCst), usize::from(configured));
        }
    }

    #[tokio::test]
    async fn optional_root_port_never_expands_explicit_sdk_tool_policy() {
        for policy in 0..3 {
            let home = tempfile::tempdir().unwrap();
            let port = Arc::new(BlockedSdkRootPort(AtomicUsize::new(0)));
            let builder = AgentBuilder::new()
                .provider(Arc::new(NeverCalledProvider))
                .session_root_creator(port.clone())
                .with_defaults_for_data_dir(home.path().into())
                .await
                .unwrap();
            let builder = match policy {
                0 => builder.no_tools(),
                1 => builder.tools(vec![]),
                _ => builder.default_tools(Arc::new(
                    bamboo_tools::BuiltinToolExecutor::with_registry(ToolRegistry::new()),
                )),
            };
            let agent = builder.build().unwrap();
            assert!(agent.inner.default_tools().list_tools().is_empty());
            assert!(!agent.inner.default_tools().owns_exact_tool("spawn_session"));
            assert!(bamboo_agent_core::tools::FrameworkSessionToolKind::ALL
                .into_iter()
                .all(|kind| agent
                    .inner
                    .default_tools()
                    .framework_session_tool_for_exact(kind.execution_name())
                    .is_none()));
            assert_eq!(port.0.load(Ordering::SeqCst), 0);
        }
    }

    #[test]
    fn permission_configuration_is_last_call_wins() {
        let bypass = AgentBuilder::new()
            .permission_mode(PermissionMode::Default)
            .bypass_permissions();
        assert!(bypass.permission_checker.is_none());
        assert_eq!(bypass.permission_mode, PermissionMode::BypassPermissions);

        let plan = AgentBuilder::new()
            .bypass_permissions()
            .permission_mode(PermissionMode::Plan);
        assert!(plan.permission_checker.is_some());
        assert_eq!(plan.permission_mode, PermissionMode::Plan);

        let custom = permission_checker_for_mode(PermissionMode::Default).unwrap();
        let custom = AgentBuilder::new()
            .permission_mode(PermissionMode::Plan)
            .permission_checker(custom);
        assert!(custom.permission_checker.is_some());
        assert_eq!(custom.permission_mode, PermissionMode::Default);
        assert!(permission_checker_for_mode(PermissionMode::BypassPermissions).is_some());
    }

    #[tokio::test]
    async fn permission_mode_gates_the_actual_builtin_executor() {
        let tmp = tempfile::tempdir().unwrap();
        let blocked_path = tmp.path().join("plan-blocked.txt");
        let allowed_path = tmp.path().join("accept-edits.txt");
        let bypass_path = tmp.path().join("bypass-forced.txt");
        let auto_path = tmp.path().join("auto-forced.txt");
        let config = Arc::new(RwLock::new(Config::default()));

        let plan = bamboo_tools::BuiltinToolExecutor::new_with_config_and_permissions(
            config.clone(),
            permission_checker_for_mode(PermissionMode::Plan).unwrap(),
        );
        let blocked = ToolCall {
            id: "plan-write".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": blocked_path,
                    "content": "must not be written"
                })
                .to_string(),
            },
        };
        assert!(plan.execute(&blocked).await.is_err());
        assert!(!blocked_path.exists());

        let accept_edits = bamboo_tools::BuiltinToolExecutor::new_with_config_and_permissions(
            config.clone(),
            permission_checker_for_mode(PermissionMode::AcceptEdits).unwrap(),
        );
        let allowed = ToolCall {
            id: "accept-write".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": allowed_path,
                    "content": "written"
                })
                .to_string(),
            },
        };
        accept_edits
            .execute(&allowed)
            .await
            .expect("AcceptEdits should allow Write through the executor");
        assert_eq!(std::fs::read_to_string(allowed_path).unwrap(), "written");

        let bypass = bamboo_tools::BuiltinToolExecutor::new_with_config_and_permissions(
            config.clone(),
            permission_checker_for_mode(PermissionMode::BypassPermissions).unwrap(),
        );
        let bypass_forced = ToolCall {
            id: "bypass-forced".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "exec_command".to_string(),
                arguments: serde_json::json!({
                    "cmd": format!("eval 'printf bypass > {}'", bypass_path.display())
                })
                .to_string(),
            },
        };
        bypass
            .execute_with_context(
                &bypass_forced,
                bamboo_agent_core::ToolExecutionContext {
                    session_id: Some("sdk-test-bypass"),
                    ..bamboo_agent_core::ToolExecutionContext::none(&bypass_forced.id)
                },
            )
            .await
            .expect_err("Bypass must retain forced confirmations");
        assert!(!bypass_path.exists());

        let auto = bamboo_tools::BuiltinToolExecutor::new_with_config_and_permissions(
            config,
            permission_checker_for_mode(PermissionMode::Auto).unwrap(),
        );
        let forced = ToolCall {
            id: "auto-forced".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "exec_command".to_string(),
                arguments: serde_json::json!({
                    "cmd": format!("eval 'printf auto > {}'", auto_path.display())
                })
                .to_string(),
            },
        };
        auto.execute_with_context(
            &forced,
            bamboo_agent_core::ToolExecutionContext {
                session_id: Some("sdk-test-auto"),
                ..bamboo_agent_core::ToolExecutionContext::none(&forced.id)
            },
        )
        .await
        .expect("Auto should suppress forced confirmation");
        assert_eq!(std::fs::read_to_string(auto_path).unwrap(), "auto");

        let assembled_dir = tempfile::tempdir().unwrap();
        write_test_config(assembled_dir.path());
        let assembled = AgentBuilder::new()
            .permission_mode(PermissionMode::Plan)
            .with_defaults_for_data_dir(assembled_dir.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let assembled_path = assembled_dir.path().join("assembled-plan-blocked.txt");
        let call = ToolCall {
            id: "assembled-plan-write".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": assembled_path,
                    "content": "must not be written"
                })
                .to_string(),
            },
        };
        assert!(assembled
            .inner
            .default_tools()
            .execute(&call)
            .await
            .is_err());
        assert!(!assembled_path.exists());
    }

    fn write_call(id: &str, path: &std::path::Path, content: &str) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": path,
                    "content": content
                })
                .to_string(),
            },
        }
    }

    #[tokio::test]
    async fn permission_mode_after_defaults_blocks_actual_write() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let agent = AgentBuilder::new()
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .permission_mode(PermissionMode::Plan)
            .build()
            .unwrap();

        let path = tmp.path().join("post-defaults-plan-blocked.txt");
        assert!(agent
            .inner
            .default_tools()
            .execute(&write_call("post-defaults-plan", &path, "blocked"))
            .await
            .is_err());
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn bypass_after_defaults_wins_over_earlier_plan_mode() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let agent = AgentBuilder::new()
            .permission_mode(PermissionMode::Plan)
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .bypass_permissions()
            .build()
            .unwrap();

        let path = tmp.path().join("post-defaults-bypass-allowed.txt");
        agent
            .inner
            .default_tools()
            .execute(&write_call("post-defaults-bypass", &path, "allowed"))
            .await
            .expect("final bypass policy must allow Write");
        assert_eq!(std::fs::read_to_string(path).unwrap(), "allowed");
    }

    struct McpMarkerTool;

    #[async_trait]
    impl Tool for McpMarkerTool {
        fn name(&self) -> &str {
            "mcp_marker"
        }

        fn description(&self) -> &str {
            "test-only marker for an already-connected MCP executor"
        }

        fn parameters_schema(&self) -> serde_json::Value {
            serde_json::json!({ "type": "object", "properties": {} })
        }

        async fn invoke(
            &self,
            _args: serde_json::Value,
            _ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            Ok(ToolOutcome::Completed(ToolResult::text(true, "mcp")))
        }
    }

    #[tokio::test]
    async fn post_defaults_permission_change_preserves_connected_mcp_composition() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let mut builder = AgentBuilder::new()
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap();

        // Model the executor produced by the async MCP connection phase without
        // launching a process in this unit test. `build` must compose this saved
        // executor with the rebuilt, final-policy built-in executor.
        let registry = ToolRegistry::new();
        registry.register(McpMarkerTool).unwrap();
        builder.assembled_mcp_tools = Some(Arc::new(
            bamboo_tools::BuiltinToolExecutor::with_registry(registry),
        ));

        let agent = builder
            .permission_mode(PermissionMode::Plan)
            .build()
            .unwrap();
        let names: Vec<String> = agent
            .inner
            .default_tools()
            .list_tools()
            .into_iter()
            .map(|schema| schema.function.name)
            .collect();
        assert!(names.iter().any(|name| name == "mcp_marker"));
        assert!(names.iter().any(|name| name == "Write"));

        let path = tmp.path().join("mcp-composed-plan-blocked.txt");
        assert!(agent
            .inner
            .default_tools()
            .execute(&write_call("mcp-composed-plan", &path, "blocked"))
            .await
            .is_err());
        assert!(!path.exists());
    }

    fn write_test_config(data_dir: &std::path::Path) {
        std::fs::write(
            data_dir.join("config.json"),
            r#"{
                "provider": "anthropic",
                "providers": {
                    "anthropic": { "api_key": "test-key", "model": "claude-test" }
                }
            }"#,
        )
        .unwrap();
    }

    async fn build_with_tool_policy(
        configure: impl FnOnce(AgentBuilder) -> AgentBuilder,
    ) -> super::Agent {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        configure(AgentBuilder::new())
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn unset_tools_keeps_defaults_but_explicit_empty_means_zero_tools() {
        let defaults = build_with_tool_policy(|builder| builder).await;
        assert!(!defaults.inner.default_tools().list_tools().is_empty());

        let no_tools = build_with_tool_policy(AgentBuilder::no_tools).await;
        assert!(no_tools.inner.default_tools().list_tools().is_empty());

        let empty_tools =
            build_with_tool_policy(|builder| builder.tools(std::iter::empty::<Arc<dyn Tool>>()))
                .await;
        assert!(empty_tools.inner.default_tools().list_tools().is_empty());

        let selected = build_with_tool_policy(|builder| {
            builder.tools([super::super::BuiltinTool::Write.tool()])
        })
        .await;
        let schemas = selected.inner.default_tools().list_tools();
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].function.name, "Write");
    }

    #[tokio::test]
    async fn explicit_tools_preserve_configured_permission_mode() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let agent = AgentBuilder::new()
            .permission_mode(PermissionMode::Plan)
            .tools([super::super::BuiltinTool::Write.tool()])
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let path = tmp.path().join("selected-plan-blocked.txt");
        let call = ToolCall {
            id: "selected-plan-write".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": path,
                    "content": "must not be written"
                })
                .to_string(),
            },
        };
        assert!(agent.inner.default_tools().execute(&call).await.is_err());
        assert!(!path.exists());
    }

    struct NeverCalledProvider;

    #[async_trait]
    impl LLMProvider for NeverCalledProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<LLMStream, bamboo_llm::LLMError> {
            Err(bamboo_llm::LLMError::Api(
                "test provider must not be called".to_string(),
            ))
        }
    }

    #[tokio::test]
    async fn sdk_builders_keep_injected_tool_event_publishers_instance_local() {
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let recorder_a = Arc::new(InMemoryToolEventRecorder::new(4).unwrap());
        let recorder_b = Arc::new(InMemoryToolEventRecorder::new(4).unwrap());
        let agent_a = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .tool_event_publisher(recorder_a.clone())
            .with_defaults_for_data_dir(dir_a.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        let agent_b = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .tool_event_publisher(recorder_b.clone())
            .with_defaults_for_data_dir(dir_b.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();

        let path_a = dir_a.path().join("sdk-a.txt");
        let call_a = ToolCall {
            id: "sdk-a-call".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": path_a,
                    "content": "sdk-a"
                })
                .to_string(),
            },
        };
        let result_a = agent_a
            .inner
            .default_tools()
            .execute_with_context(
                &call_a,
                ToolExecutionContext {
                    executing_supervisor: None,
                    session_id: Some("sdk-a-session"),
                    root_session_id: Some("sdk-a-root-session"),
                    tool_call_id: &call_a.id,
                    event_tx: None,
                    available_tool_schemas: None,
                    bypass_permissions: false,
                    auto_approve_permissions: false,
                    plan_read_only: false,
                    can_async_resume: false,
                    bash_completion_sink: None,
                    pre_parsed_args: None,
                },
            )
            .await
            .unwrap();
        assert!(result_a.success);
        assert_eq!(tokio::fs::read_to_string(path_a).await.unwrap(), "sdk-a");
        assert_eq!(recorder_a.try_snapshot().unwrap().len(), 1);
        assert!(recorder_b.try_snapshot().unwrap().is_empty());

        let path_b = dir_b.path().join("sdk-b.txt");
        let call_b = ToolCall {
            id: "sdk-b-call".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Write".to_string(),
                arguments: serde_json::json!({
                    "file_path": path_b,
                    "content": "sdk-b"
                })
                .to_string(),
            },
        };
        let result_b = agent_b
            .inner
            .default_tools()
            .execute_with_context(
                &call_b,
                ToolExecutionContext {
                    executing_supervisor: None,
                    session_id: Some("sdk-b-session"),
                    root_session_id: Some("sdk-b-root-session"),
                    tool_call_id: &call_b.id,
                    event_tx: None,
                    available_tool_schemas: None,
                    bypass_permissions: false,
                    auto_approve_permissions: false,
                    plan_read_only: false,
                    can_async_resume: false,
                    bash_completion_sink: None,
                    pre_parsed_args: None,
                },
            )
            .await
            .unwrap();
        assert!(result_b.success);
        assert_eq!(tokio::fs::read_to_string(path_b).await.unwrap(), "sdk-b");

        let events_a = recorder_a.try_snapshot().unwrap();
        let events_b = recorder_b.try_snapshot().unwrap();
        assert_eq!(events_a.len(), 1, "SDK B must not publish into SDK A");
        assert_eq!(
            events_b.len(),
            1,
            "SDK B must publish into its own recorder"
        );
        assert_eq!(events_a[0].context.tool_call_id, "sdk-a-call");
        assert_eq!(events_a[0].context.root_session_id, "sdk-a-root-session");
        assert_eq!(events_b[0].context.tool_call_id, "sdk-b-call");
        assert_eq!(events_b[0].context.root_session_id, "sdk-b-root-session");
    }

    #[tokio::test]
    async fn defaults_backed_sdk_validates_and_propagates_project_identity() {
        let dir = tempfile::tempdir().unwrap();
        let project_path = tempfile::tempdir().unwrap();
        let store = bamboo_projects::ProjectStore::open(dir.path()).unwrap();
        let project = store
            .create_with_project_path(
                "SDK Project",
                None,
                project_path.path().to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        let empty_executor: Arc<dyn ToolExecutor> = Arc::new(
            bamboo_tools::BuiltinToolExecutor::with_registry(ToolRegistry::new()),
        );
        let agent = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .default_tools(empty_executor)
            .model("test-model")
            .project_id(project.id.to_string())
            .with_defaults_for_data_dir(dir.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();

        let mut session = agent.new_session("sdk-project-session").unwrap();
        assert_eq!(session.project_id_meta(), Some(project.id.to_string()));
        let error = agent
            .run(&mut session, "verify SDK Project fallback")
            .await
            .expect_err("test provider terminates after runtime setup");
        assert!(error
            .to_string()
            .contains("test provider must not be called"));
        let canonical_display = bamboo_config::paths::path_to_display_string(
            &project_path.path().canonicalize().unwrap(),
        );
        assert_eq!(
            session.workspace_path_meta().as_deref(),
            Some(canonical_display.as_str())
        );
        assert_eq!(
            session
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str),
            Some("project_default")
        );
        assert!(session
            .messages
            .iter()
            .filter(|message| matches!(message.role, bamboo_agent_core::Role::System))
            .all(|message| {
                !message.content.contains(&canonical_display)
                    && !message.content.contains("BAMBOO_PROJECT_CONTEXT_START")
                    && !message.content.contains("BAMBOO_WORKSPACE_CONTEXT_START")
            }));
        let snapshot = session.prompt_snapshot.as_ref().expect("prompt snapshot");
        let project_context = snapshot
            .project_context
            .as_deref()
            .expect("typed Project context");
        assert!(project_context.contains(project.id.as_str()));
        assert!(!project_context.contains(&canonical_display));
        assert!(!project_context.contains("Project home (Bamboo data):"));
        let workspace_context = snapshot
            .workspace_context
            .as_deref()
            .expect("typed Workspace context");
        assert!(workspace_context.contains(&canonical_display));
        assert!(workspace_context.contains("Workspace source: project_default"));
        assert!(workspace_context.contains("Binding status: registered"));
        assert!(!snapshot
            .effective_system_prompt
            .contains(&canonical_display));
    }

    #[test]
    fn project_identity_without_defaults_backing_fails_closed() {
        let result = AgentBuilder::new().project_id("project-sdk").build();
        assert!(matches!(
            result,
            Err(super::SdkError::Unsupported(message))
                if message.contains("with_defaults_for_data_dir")
        ));
    }

    #[tokio::test]
    async fn defaults_backed_sdk_workspace_tool_enforces_project_ownership_before_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let workspace_a = dir.path().join("workspace-a");
        let workspace_b = dir.path().join("workspace-b");
        let ephemeral = dir.path().join("ephemeral");
        std::fs::create_dir_all(&workspace_a).unwrap();
        std::fs::create_dir_all(&workspace_b).unwrap();
        std::fs::create_dir_all(&ephemeral).unwrap();
        let store = bamboo_projects::ProjectStore::open(dir.path()).unwrap();
        let project_a = store
            .create_with_bindings(
                "Project A",
                None,
                vec![bamboo_domain::WorkspaceBinding {
                    path: workspace_a.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let project_b = store
            .create_with_bindings(
                "Project B",
                None,
                vec![bamboo_domain::WorkspaceBinding {
                    path: workspace_b.to_string_lossy().into_owned(),
                    label: None,
                    git_common_dir: None,
                }],
            )
            .unwrap();
        let agent = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .model("test-model")
            .project_id(project_a.id.to_string())
            .with_defaults_for_data_dir(dir.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        assert!(
            agent
                .inner
                .default_tools()
                .list_tools()
                .iter()
                .any(|schema| schema.function.name == "Project"),
            "SDK defaults must expose the same Project contract as the server"
        );

        let mut session = agent.new_session("sdk-project-workspace").unwrap();
        session.set_workspace_path_meta(workspace_a.to_string_lossy().into_owned());
        agent.inner.storage().save_session(&session).await.unwrap();
        bamboo_agent_core::workspace_state::set_workspace(
            &session.id,
            workspace_a.canonicalize().unwrap(),
        );
        let call = |id: &str, path: &std::path::Path| ToolCall {
            id: id.to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "Workspace".to_string(),
                arguments: serde_json::json!({"path": path}).to_string(),
            },
        };
        let conflict = agent
            .inner
            .default_tools()
            .execute_with_context(
                &call("workspace-conflict", &workspace_b),
                execution_context(&session.id, "workspace-conflict"),
            )
            .await
            .expect("structured conflict result");
        assert!(!conflict.success);
        let conflict_value: serde_json::Value =
            serde_json::from_str(&conflict.result).expect("conflict JSON");
        assert_eq!(conflict_value["code"], "project_workspace_conflict");
        assert_eq!(conflict_value["owner_project_id"], project_b.id.to_string());
        assert_eq!(
            bamboo_agent_core::workspace_state::get_workspace(&session.id),
            Some(workspace_a.canonicalize().unwrap()),
            "rejected SDK call must not mutate runtime workspace"
        );
        let persisted = agent
            .inner
            .storage()
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            persisted.workspace_path_meta(),
            session.workspace_path_meta()
        );

        for (id, path, expected_binding) in [
            (
                "workspace-same-project",
                workspace_a.as_path(),
                "registered",
            ),
            ("workspace-ephemeral", ephemeral.as_path(), "unregistered"),
        ] {
            let success = agent
                .inner
                .default_tools()
                .execute_with_context(&call(id, path), execution_context(&session.id, id))
                .await
                .expect("allowed workspace result");
            assert!(success.success, "{id}: {}", success.result);
            let value: serde_json::Value =
                serde_json::from_str(&success.result).expect("workspace JSON");
            assert_eq!(value["binding_status"], expected_binding);
        }
        let persisted = agent
            .inner
            .storage()
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        let ephemeral_display =
            bamboo_config::paths::path_to_display_string(&ephemeral.canonicalize().unwrap());
        assert_eq!(
            persisted.workspace_path_meta().as_deref(),
            Some(ephemeral_display.as_str())
        );
        assert_eq!(
            bamboo_agent_core::workspace_state::get_workspace(&session.id),
            Some(ephemeral.canonicalize().unwrap())
        );
    }

    #[tokio::test]
    async fn explicit_dependencies_survive_defaults_regardless_of_call_order() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(
            tmp.path().join("config.json"),
            r#"{"provider":"unknown-provider"}"#,
        )
        .unwrap();

        let explicit_config = Arc::new(RwLock::new(Config::default()));
        let empty_executor: Arc<dyn ToolExecutor> = Arc::new(
            bamboo_tools::BuiltinToolExecutor::with_registry(bamboo_tools::ToolRegistry::new()),
        );
        let builder = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .default_tools(empty_executor)
            .config(explicit_config)
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .expect("an injected provider must skip invalid config-driven creation");

        assert!(builder.provider_override.is_some());
        assert!(builder.default_tools_override.is_some());
        assert!(builder.config_override.is_some());
        let agent = builder.build().expect("explicit dependencies should build");
        assert!(agent.inner.default_tools().list_tools().is_empty());

        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let later_executor: Arc<dyn ToolExecutor> = Arc::new(
            bamboo_tools::BuiltinToolExecutor::with_registry(bamboo_tools::ToolRegistry::new()),
        );
        let later = AgentBuilder::new()
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .default_tools(later_executor)
            .build()
            .unwrap();
        assert!(later.inner.default_tools().list_tools().is_empty());
    }

    #[tokio::test]
    async fn explicit_config_model_is_captured_before_or_after_defaults_with_matching_client() {
        let openai_config = || {
            let mut config = Config::default();
            config.provider = "openai".to_string();
            config.providers_mut().openai = Some(bamboo_config::OpenAIConfig {
                model: Some("gpt-4o".into()),
                ..Default::default()
            });
            Arc::new(RwLock::new(config))
        };

        let before_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            before_dir.path().join("config.json"),
            r#"{"provider":"unknown-provider"}"#,
        )
        .unwrap();
        let before = AgentBuilder::new()
            .provider(Arc::new(NeverCalledProvider))
            .config(openai_config())
            .with_defaults_for_data_dir(before_dir.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(before.new_session("before").unwrap().model, "gpt-4o");

        let after_dir = tempfile::tempdir().unwrap();
        write_test_config(after_dir.path());
        let after = AgentBuilder::new()
            .with_defaults_for_data_dir(after_dir.path().to_path_buf())
            .await
            .unwrap()
            .provider(Arc::new(NeverCalledProvider))
            .config(openai_config())
            .build()
            .unwrap();
        assert_eq!(after.new_session("after").unwrap().model, "gpt-4o");

        let mismatch_dir = tempfile::tempdir().unwrap();
        write_test_config(mismatch_dir.path());
        let mismatch = AgentBuilder::new()
            .model("explicit-model")
            .with_defaults_for_data_dir(mismatch_dir.path().to_path_buf())
            .await
            .unwrap()
            .config(openai_config())
            .build();
        assert!(
            matches!(mismatch, Err(super::SdkError::Config(message))
            if message.contains("SDK native provider configuration changed")),
            "a native Anthropic client must not be retained for OpenAI configuration"
        );

        let explicit_dir = tempfile::tempdir().unwrap();
        write_test_config(explicit_dir.path());
        let explicit = AgentBuilder::new()
            .model("explicit-model")
            .with_defaults_for_data_dir(explicit_dir.path().to_path_buf())
            .await
            .unwrap()
            .provider(Arc::new(NeverCalledProvider))
            .config(openai_config())
            .build()
            .unwrap();
        assert_eq!(
            explicit.new_session("explicit").unwrap().model,
            "explicit-model"
        );
    }

    #[tokio::test]
    async fn explicit_tool_policy_has_final_precedence_over_injected_executor() {
        let tmp = tempfile::tempdir().unwrap();
        write_test_config(tmp.path());
        let full_executor: Arc<dyn ToolExecutor> =
            Arc::new(bamboo_tools::BuiltinToolExecutor::new());
        let agent = AgentBuilder::new()
            .no_tools()
            .default_tools(full_executor)
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        assert!(agent.inner.default_tools().list_tools().is_empty());
    }
}
