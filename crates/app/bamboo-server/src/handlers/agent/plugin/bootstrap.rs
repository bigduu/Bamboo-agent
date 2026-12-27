//! Reconcile the two official connectors once per Host. A passive
//! AppState (including migration, inspection and SDK use) never installs them.

use std::{path::Path, time::Duration};

use actix_web::web;
use bamboo_config::{
    official_plugin_publishers, publisher_key_id, PluginTrustConfig, PluginTrustEnforcement,
    PublisherMode, SectionStatus,
};
use bamboo_domain::mcp_config::McpServerConfig;
use bamboo_plugin::{
    InstallDisposition, InstalledPlugins, PluginError, PluginInstallStatus, PluginResult,
};
use tokio_util::task::{task_tracker::TaskTrackerToken, AbortOnDropHandle, TaskTracker};

use super::{official_jiandu, official_nova};
#[cfg(test)]
use crate::plugin_source::prepare_plugin_source;
use crate::{
    app_state::AppState,
    plugin_installer::{PluginOperationGuard, ServerPluginInstaller},
    plugin_source::{official_npm, prepare_resolved, PluginSourceInput},
};

mod demand;
pub(crate) use demand::OfficialPlugins;

#[derive(Clone)]
pub(crate) struct Release {
    pub distribution: Option<(bamboo_plugin::release::SignedRelease, String)>,
    pub version: String,
    pub manifest_sha256: String,
    pub executable_sha256: String,
    pub id: &'static str,
    pub sha256: String,
}

struct InstallPlan {
    disposition: InstallDisposition,
    trust: PluginTrustConfig,
    nova_registration: Option<official_nova::LegacyRegistration>,
}

impl Release {
    pub(crate) fn input(&self) -> PluginSourceInput {
        PluginSourceInput::Npm {
            package: bamboo_config::plugin_trust::official_package(self.id, &self.version),
            version: self.version.clone(),
        }
    }

    // Narrow existing authority to exactly one publisher. Even a manual
    // insecure-install preference cannot relax the automatic path.
    pub(crate) fn strict_policy(&self, policy: &PluginTrustConfig) -> Option<PluginTrustConfig> {
        Self::publisher_policy(self.id, &self.version, policy)
    }

    pub(crate) fn publisher_policy(
        plugin: &str,
        version: &str,
        policy: &PluginTrustConfig,
    ) -> Option<PluginTrustConfig> {
        let (_, key) = official_plugin_publishers()
            .into_iter()
            .find(|(id, _)| *id == plugin)?;
        if !policy.trusts_official_npm(plugin, version)
            || !policy
                .effective_trusted_keys()
                .iter()
                .any(|trusted| publisher_key_id(trusted) == publisher_key_id(&key))
        {
            return None;
        }
        // Keep the canonical package identity for receipt checks. Scope
        // transport grants to this version, even when staging narrows again.
        let routes = policy.npm_routes(plugin, version);
        if routes.is_empty() {
            return None;
        }
        let mut trusted_hosts = vec![];
        for raw in std::iter::once(PluginTrustConfig::official_npm_url(plugin, version))
            .chain(routes.into_iter().map(|(_, url)| url))
        {
            let entry = PluginTrustConfig::npm_host_entry(&raw)?;
            if !trusted_hosts.contains(&entry) {
                trusted_hosts.push(entry);
            }
        }
        Some(PluginTrustConfig {
            trusted_hosts,
            enforcement: PluginTrustEnforcement::Strict,
            publisher_mode: PublisherMode::Explicit,
            trusted_keys: vec![key],
            ..policy.clone()
        })
    }

    // Compare all fields (including credentials omitted by serialization)
    // both before staging and under the final configuration write lock.
    pub(crate) fn nova_servers_match(
        live: &[McpServerConfig],
        expected: &[McpServerConfig],
    ) -> bool {
        // Only IDs owned by the verified manifest belong to this plugin.
        // A separate connector can reuse the retired ID after migration.
        expected.iter().any(|server| server.id == "nova")
            && expected.iter().all(|server| {
                let mut matches = live.iter().filter(|current| current.id == server.id);
                matches.next() == Some(server) && matches.next().is_none()
            })
    }

    async fn plan(
        &self,
        state: &AppState,
        installer: &ServerPluginInstaller,
        _guard: &PluginOperationGuard,
    ) -> PluginResult<Option<InstallPlan>> {
        let plugins = state.app_data_dir.join("plugins");
        let registry = InstalledPlugins::load(&plugins.join("installed.json")).await?;
        let mut nova_registration = None;
        let disposition = match registry.get_unique(self.id)? {
            None if registry.removed_official.contains_key(self.id) => return Ok(None),
            None => {
                // An untracked bundle (including a broken symlink) needs manual recovery.
                match tokio::fs::symlink_metadata(plugins.join(self.id)).await {
                    Ok(_) => return Ok(None),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                    Err(e) => return Err(e.into()),
                }
                InstallDisposition::FailIfInstalled
            }
            Some(entry)
                if bamboo_plugin::release::stable(&entry.version)
                    >= bamboo_plugin::release::stable(&self.version) =>
            {
                return Ok(None)
            }
            Some(entry)
                if self.id == "jiandu" && official_jiandu::verified_legacy(state, entry).await =>
            {
                InstallDisposition::Upgrade
            }
            Some(entry) if self.id == "nova" => {
                let Some(registration) =
                    official_nova::legacy_registration(state, entry, &self.version).await
                else {
                    return Ok(None);
                };
                if !installer.nova_defaults_match(&registration.prompts).await? {
                    return Ok(None);
                }
                nova_registration = Some(registration);
                InstallDisposition::Upgrade
            }
            Some(_) => return Ok(None),
        };
        if self.id == "jiandu" {
            if let Some(reason) = installer
                .jiandu_memory_path_reason(&plugins.join(self.id))
                .await
            {
                return Err(PluginError::Registration(reason.into()));
            }
        }
        let _io = state.config_io_lock.lock().await;
        let config = state.config.read().await;
        let Some(facade) = &state.config_facade else {
            return Ok(None);
        };
        let snapshot = facade.registry().tools_skills.snapshot();
        let mcp = facade.registry().mcp.snapshot();
        // A missing Nova.app can prevent a runtime connection even when
        // the committed MCP document is good. In this case require both
        // the primary and the live registration to agree with the snapshot.
        let usable_mcp = match mcp.status {
            SectionStatus::Healthy => true,
            SectionStatus::Degraded => facade.registry().mcp.matches_primary(&mcp).unwrap_or(false),
            SectionStatus::Invalid | SectionStatus::Missing => false,
        };
        let compatible = |servers: &[McpServerConfig]| match &nova_registration {
            Some(expected) => Self::nova_servers_match(servers, &expected.servers),
            None => !servers.iter().any(|server| server.id == self.id),
        };
        if snapshot.status != SectionStatus::Healthy
            || snapshot.data.plugin_trust != config.plugin_trust
            || !usable_mcp
            || !compatible(&config.mcp.servers)
            || !compatible(&mcp.data.0.servers)
        {
            return Ok(None);
        }
        Ok(self
            .strict_policy(&config.plugin_trust)
            .map(|trust| InstallPlan {
                disposition,
                trust,
                nova_registration,
            }))
    }

    async fn ensure(
        &self,
        state: &web::Data<AppState>,
        input: PluginSourceInput,
    ) -> PluginResult<()> {
        self.apply(state, input, InstallMode::Reconcile)
            .await
            .map(|_| ())
    }

    async fn apply(
        &self,
        state: &web::Data<AppState>,
        input: PluginSourceInput,
        mode: InstallMode,
    ) -> PluginResult<bool> {
        let mut installer = ServerPluginInstaller::for_official(state.clone(), self);
        let Some(InstallPlan {
            disposition, trust, ..
        }) = ({
            let guard = tokio::select! {
                _ = state.mcp_proxy_shutdown.cancelled() => return Ok(false),
                guard = installer.begin_operation() => guard,
            };
            self.plan(state, &installer, &guard).await?
        })
        else {
            return Ok(false);
        };
        if mode == InstallMode::MissingOnly && disposition != InstallDisposition::FailIfInstalled {
            return Ok(false);
        }
        // Never hold the process-wide operation lock over network I/O. Only
        // isolated staging is cancellable. A swap must commit or roll back.
        let plugins = state.app_data_dir.join("plugins");
        let prepared = tokio::select! {
            biased;
            _ = state.mcp_proxy_shutdown.cancelled() => return Ok(false),
            result = tokio::time::timeout(
                Duration::from_secs(180),
                prepare_resolved(input, &plugins, &trust,self.clone()),
            ) => result.map_err(|_| PluginError::Registration("official plugin download timed out".into()))??,
        };
        let guard = match tokio::select! {
            _ = state.mcp_proxy_shutdown.cancelled() => {
                prepared.discard().await;
                return Ok(false);
            }
            guard = installer.begin_mutation() => guard,
        } {
            Ok(guard) => guard,
            Err(error) => {
                prepared.discard().await;
                return Err(error);
            }
        };
        let live = self.plan(state, &installer, &guard).await;
        if state.mcp_proxy_shutdown.is_cancelled()
            || !matches!(&live, Ok(Some(plan)) if plan.disposition == disposition && plan.trust == trust)
        {
            prepared.discard().await;
            return live.map(|_| false);
        }
        // Only the second, locked verification of the installed signed
        // manifest can authorize replacing its defaults after the bundle swap.
        if let Some(plan) = live? {
            installer.nova_registration = plan.nova_registration;
        }
        let entry = prepared
            .install_official(&installer, disposition, self.id, guard)
            .await?;
        tracing::info!(
            plugin = self.id,
            version = entry.version,
            "Installed official plugin"
        );
        Ok(true)
    }
}

#[derive(PartialEq)]
enum InstallMode {
    Reconcile,
    MissingOnly,
}

async fn reconcile(
    state: &web::Data<AppState>,
    release: Option<official_npm::Discovery>,
    mut readiness: Option<TaskTrackerToken>,
    lookup: impl AsyncFnOnce(official_npm::Discovery, &PluginTrustConfig) -> PluginResult<Release>,
) {
    if let Some(release) = release {
        let policy = state.config.read().await.plugin_trust.clone();
        let Ok(registry) =
            InstalledPlugins::load(&state.app_data_dir.join("plugins/installed.json")).await
        else {
            return;
        };
        if registry.removed_official.contains_key(release.id()) {
            return;
        }
        let id = release.id();
        // Only a completed registration can release the first-turn wait
        // before npm discovery. This is a scheduling hint, never authority
        // to run or replace a bundle. Missing installs hold it through commit.
        if matches!(registry.get_unique(id), Ok(Some(entry)) if entry.status == PluginInstallStatus::Installed)
        {
            drop(readiness.take());
        }
        let release = tokio::select! {
            _ = state.mcp_proxy_shutdown.cancelled() => return,
            result = lookup(release, &policy) => match result {
                Ok(target) => target,
                Err(error) => {
                    tracing::warn!(plugin = id, %error, "Plugin discovery unavailable");
                    return;
                }
            }
        };
        if let Err(error) = Box::pin(release.ensure(state, release.input())).await {
            tracing::warn!(plugin = release.id, %error, "Official plugin unavailable; retrying on next startup");
        }
    }
}

/// Read-only work owned by the CLI until it admits a session. No staging,
/// service registration or installation happens in these tasks.
#[derive(Default)]
pub struct HeadlessDiscovery {
    jiandu: Option<EarlyLookup>,
    nova: Option<EarlyLookup>,
}

struct EarlyLookup {
    policy: PluginTrustConfig,
    task: AbortOnDropHandle<Option<PluginResult<Release>>>,
}

impl EarlyLookup {
    fn spawn<F>(
        home: &Path,
        policy: &PluginTrustConfig,
        release: official_npm::Discovery,
        lookup: impl FnOnce(official_npm::Discovery, PluginTrustConfig) -> F + Send + 'static,
    ) -> Self
    where
        F: std::future::Future<Output = PluginResult<Release>> + Send + 'static,
    {
        let registry = home.join("plugins/installed.json");
        let trust = policy.clone();
        let task = tokio::spawn(async move {
            let registry = InstalledPlugins::load(&registry).await.ok()?;
            if registry.removed_official.contains_key(release.id())
                || registry.get(release.id()).is_some()
            {
                return None;
            }
            tracing::debug!(plugin = release.id(), "Starting early CLI plugin discovery");
            Some(lookup(release, trust).await)
        });
        Self {
            policy: policy.clone(),
            task: AbortOnDropHandle::new(task),
        }
    }
}

// Reconcile still checks the live registry after the local boot pass. The
// early result is useful only under exactly the same transport and trust policy.
async fn discover(
    pending: Option<EarlyLookup>,
    release: official_npm::Discovery,
    policy: &PluginTrustConfig,
) -> PluginResult<Release> {
    if let Some(early) = pending.filter(|work| work.policy == *policy) {
        if let Ok(Some(result)) = early.task.await {
            tracing::debug!(plugin = release.id(), "Consumed early CLI plugin discovery");
            return result;
        }
    }
    official_npm::latest(release, policy).await
}

impl HeadlessDiscovery {
    pub(crate) fn begin(
        home: &Path,
        policy: &PluginTrustConfig,
        facade: &bamboo_config::ConfigFacade,
    ) -> Self {
        let tools = facade.registry().tools_skills.snapshot();
        if Startup::current() != Startup::Eager
            || tools.status != SectionStatus::Healthy
            || tools.data.plugin_trust != *policy
        {
            return Self::default();
        }
        let start = |id| {
            let release = official_npm::Discovery::for_id(id)?;
            Some(EarlyLookup::spawn(
                home,
                policy,
                release,
                |release, trust| async move { official_npm::latest(release, &trust).await },
            ))
        };
        Self {
            jiandu: start("jiandu"),
            nova: start("nova"),
        }
    }

    /// Start the active Host after session admission. Only eager mode shares
    /// the local service deadline with first installations.
    pub async fn start_plugins(self, state: &web::Data<AppState>, budget: Duration) {
        let deadline = tokio::time::Instant::now() + budget;
        let _ = tokio::time::timeout_at(deadline, state.wait_for_boot_reconcile_services()).await;
        let mode = Startup::current();
        let ready = (mode == Startup::Eager).then(TaskTracker::new);
        schedule_official_plugins(state, mode, ready.as_ref(), self).await;
        if let Some(ready) = ready {
            ready.close();
            let _ = tokio::time::timeout_at(deadline, ready.wait()).await;
        }
    }
}

/// Start the selected policy after the Host is ready. Serving never waits
/// for a remote version check or a download.
pub async fn start_official_plugins(state: &web::Data<AppState>) {
    schedule_official_plugins(
        state,
        Startup::current(),
        None,
        HeadlessDiscovery::default(),
    )
    .await;
}

/// Start without early discovery when the caller already has a host.
pub async fn start_headless_plugins(state: &web::Data<AppState>, budget: Duration) {
    HeadlessDiscovery::default()
        .start_plugins(state, budget)
        .await;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Startup {
    OnDemand,
    Eager,
    Background,
    Offline,
}

impl Startup {
    fn current() -> Self {
        Self::parse(
            std::env::var("BAMBOO_PLUGIN_STARTUP").ok().as_deref(),
            std::env::var("BAMBOO_PLUGIN_OFFLINE").ok().as_deref(),
        )
    }

    fn parse(mode: Option<&str>, offline: Option<&str>) -> Self {
        if offline
            .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        {
            return Self::Offline;
        }
        match mode.unwrap_or_default().to_ascii_lowercase().as_str() {
            "eager" => Self::Eager,
            "background" => Self::Background,
            "offline" => Self::Offline,
            _ => Self::OnDemand,
        }
    }
}

async fn schedule_official_plugins(
    state: &web::Data<AppState>,
    mode: Startup,
    ready: Option<&TaskTracker>,
    discovery: HeadlessDiscovery,
) {
    match mode {
        Startup::Offline => return,
        Startup::OnDemand => return state.official_plugins.activate(state),
        Startup::Background | Startup::Eager => {}
    }
    let mut slot = state.boot_reconcile_services_handle.lock().await;
    let services = slot.take();
    let jiandu = ready.map(TaskTracker::token);
    let nova = ready.map(TaskTracker::token);
    let state = state.clone();
    *slot = Some(tokio::spawn(async move {
        if let Some(services) = services {
            let _ = services.await;
        }
        tokio::join!(
            reconcile(
                &state,
                official_npm::Discovery::for_id("jiandu"),
                jiandu,
                async move |release, policy| discover(discovery.jiandu, release, policy).await
            ),
            reconcile(
                &state,
                official_npm::Discovery::for_id("nova"),
                nova,
                async move |release, policy| discover(discovery.nova, release, policy).await
            ),
        );
    }));
}

/// Explicit update check. Passive setup reads and offline runtime never call npm.
pub async fn official_release(
    state: web::Data<AppState>,
    id: web::Path<String>,
) -> actix_web::HttpResponse {
    use actix_web::HttpResponse;
    let base = official_npm::Discovery::for_id(&id);
    let Some(base) = base else {
        return HttpResponse::NotFound().finish();
    };
    let trust = state.config.read().await.plugin_trust.clone();
    match official_npm::latest(base, &trust).await {
        Ok(target) => HttpResponse::Ok()
            .insert_header(("Cache-Control", "no-store"))
            .json(serde_json::json!({"id":target.id,"version":target.version})),
        Err(error) => super::errors::plugin_error_response(&error),
    }
}

#[cfg(test)]
mod tests;
