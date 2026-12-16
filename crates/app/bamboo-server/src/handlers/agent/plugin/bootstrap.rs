//! Reconcile the two official connectors once per Host. A passive
//! AppState (including migration, inspection and SDK use) never installs them.

use std::time::Duration;

use actix_web::web;
use bamboo_config::{
    official_plugin_publishers, publisher_key_id, PluginTrustConfig, PluginTrustEnforcement,
    PublisherMode, SectionStatus,
};
use bamboo_domain::mcp_config::McpServerConfig;
use bamboo_plugin::{InstallDisposition, InstalledPlugins, PluginError, PluginResult};

use super::{official_jiandu, official_nova};
use crate::{
    app_state::AppState,
    plugin_installer::{PluginOperationGuard, ServerPluginInstaller},
    plugin_source::{prepare_plugin_source, PluginSourceInput},
};

#[derive(Clone)]
pub(crate) struct Release {
    pub version: String,
    pub manifest_sha256: String,
    pub executable_sha256: String,
    pub id: &'static str,
    pub url: String,
    pub sha256: String,
}

impl Release {
    pub(super) fn input(&self) -> PluginSourceInput {
        PluginSourceInput::Npm {
            package: format!("@bigduu/{}-plugin", self.id),
            version: self.version.clone(),
        }
    }

    pub(crate) fn url_input(&self) -> PluginSourceInput {
        PluginSourceInput::Url {
            url: self.url.clone(),
            sha256: Some(self.sha256.clone()),
            allow_unverified: false,
            allow_untrusted_host: false,
            allow_unsigned: false,
            insecure: false,
        }
    }

    // Narrow existing authority to exactly one publisher. Even a manual
    // insecure-install preference cannot relax the automatic path.
    pub(crate) fn strict_policy(&self, policy: &PluginTrustConfig) -> Option<PluginTrustConfig> {
        let (_, key) = official_plugin_publishers()
            .into_iter()
            .find(|(id, _)| *id == self.id)?;
        if !policy.is_host_trusted(&self.url)
            || !policy
                .effective_trusted_keys()
                .iter()
                .any(|trusted| publisher_key_id(trusted) == publisher_key_id(&key))
        {
            return None;
        }
        // Desktop 2026.12.15 persisted its entire default policy, including
        // the pre-mirror host list. Allow only this connector's pinned mirror
        // in a temporary strict policy. Never rewrite the saved URL policy.
        let legacy_default = PluginTrustConfig {
            trusted_hosts: vec!["github.com/bigduu/".into()],
            ..Default::default()
        };
        let mut trusted_hosts = policy.trusted_hosts.clone();
        if *policy == legacy_default {
            trusted_hosts.push(format!("registry.npmjs.org/@bigduu/{}-plugin/-/", self.id));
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
        let reserved = |server: &&McpServerConfig| {
            matches!(server.id.as_str(), "nova" | "nova-chrome-devtools")
        };
        expected.iter().any(|server| server.id == "nova")
            && live.iter().filter(reserved).count() == expected.len()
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
    ) -> PluginResult<Option<(InstallDisposition, PluginTrustConfig)>> {
        let plugins = state.app_data_dir.join("plugins");
        let registry = InstalledPlugins::load(&plugins.join("installed.json")).await?;
        let mut nova_servers = None;
        let disposition = match registry.get_unique(self.id)? {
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
                if self.id == "jiandu" && official_jiandu::verified_legacy(state, entry).await =>
            {
                InstallDisposition::Upgrade
            }
            Some(entry) if self.id == "nova" => {
                let Some(servers) = official_nova::legacy_servers(state, entry).await else {
                    return Ok(None);
                };
                nova_servers = Some(servers);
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
        let compatible = |servers: &[McpServerConfig]| match &nova_servers {
            Some(expected) => Self::nova_servers_match(servers, expected),
            None => !servers.iter().any(|server| {
                server.id == self.id || (self.id == "nova" && server.id == "nova-chrome-devtools")
            }),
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
            .map(|trust| (disposition, trust)))
    }

    async fn ensure(
        &self,
        state: &web::Data<AppState>,
        input: PluginSourceInput,
    ) -> PluginResult<()> {
        let installer = ServerPluginInstaller::for_official(state.clone(), self);
        let Some((disposition, trust)) = ({
            let guard = installer.begin_operation().await;
            self.plan(state, &installer, &guard).await?
        }) else {
            return Ok(());
        };
        // Never hold the process-wide operation lock over network I/O. Only
        // isolated staging is cancellable. A swap must commit or roll back.
        let plugins = state.app_data_dir.join("plugins");
        let prepared = tokio::select! {
            biased;
            _ = state.mcp_proxy_shutdown.cancelled() => return Ok(()),
            result = tokio::time::timeout(
                Duration::from_secs(180),
                prepare_plugin_source(input, &plugins, &trust),
            ) => result.map_err(|_| PluginError::Registration("official plugin download timed out".into()))??,
        };
        let guard = match installer.begin_mutation().await {
            Ok(guard) => guard,
            Err(error) => {
                prepared.discard().await;
                return Err(error);
            }
        };
        let live = self.plan(state, &installer, &guard).await;
        if state.mcp_proxy_shutdown.is_cancelled()
            || !matches!(&live, Ok(Some((action, policy))) if *action == disposition && policy == &trust)
        {
            prepared.discard().await;
            return live.map(|_| ());
        }
        let entry = prepared
            .install_official(&installer, disposition, self.id, guard)
            .await?;
        tracing::info!(
            plugin = self.id,
            version = entry.version,
            "Installed official plugin"
        );
        Ok(())
    }
}

async fn reconcile(state: &web::Data<AppState>, release: Option<Release>) {
    if let Some(release) = release {
        if let Err(error) = Box::pin(release.ensure(state, release.input())).await {
            tracing::warn!(plugin = release.id, %error, "Official plugin unavailable; retrying on next startup");
        }
    }
}

/// Extend the existing boot task so managed updates and graceful shutdown
/// observe the same boundary. Nothing waits on downloads to start serving.
pub async fn start_official_plugins(state: &web::Data<AppState>) {
    if std::env::var("BAMBOO_PLUGIN_OFFLINE")
        .is_ok_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
    {
        return;
    }
    let mut slot = state.boot_reconcile_services_handle.lock().await;
    let services = slot.take();
    let state = state.clone();
    *slot = Some(tokio::spawn(async move {
        if let Some(services) = services {
            let _ = services.await;
        }
        tokio::join!(
            reconcile(&state, official_jiandu::bootstrap_release()),
            reconcile(&state, official_nova::bootstrap_release()),
        );
    }));
}

#[cfg(test)]
mod tests;
