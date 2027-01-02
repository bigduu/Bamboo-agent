//! Migrate the signed two-server registration to a desktop-only connector.
//! Never infer ownership or permission to remove an entry from its ID alone.
use super::{
    AppError, ConfigUpdateEffects, InstalledPlugin, McpServerConfig, NovaRegistration,
    OfficialRelease, PluginError, PluginManifest, PluginResult, RegisteredCapabilities,
    ServerPluginInstaller,
};
use bamboo_plugin::error::NovaMigrationBlock;

const LEGACY_SERVER: &str = "nova-chrome-devtools";

pub(super) fn retires_sidecar(old: &InstalledPlugin, incoming: &PluginManifest) -> bool {
    incoming.id == "nova"
        && NovaRegistration::has_sidecar(old)
        && !incoming
            .provides
            .mcp_servers
            .iter()
            .any(|s| s.id == LEGACY_SERVER)
}

impl ServerPluginInstaller {
    /// Explicit official upgrades must bind the old signed defaults before
    /// activation too. Automatic upgrades already did this under the same lock.
    pub(crate) async fn explicit_nova_migration(
        &self,
        previous: Option<&InstalledPlugin>,
        incoming: &PluginManifest,
    ) -> PluginResult<Option<Self>> {
        let Some(old) = previous else { return Ok(None) };
        if self.automatic || !retires_sidecar(old, incoming) {
            return Ok(None);
        }
        let release = self
            .official
            .as_ref()
            .ok_or(NovaMigrationBlock::OfficialSourceRequired)?;
        let registration =
            crate::handlers::agent::plugin::nova_registration(&self.state, old, &incoming.version)
                .await
                .ok_or(NovaMigrationBlock::UnverifiedRegistration)?;
        self.check_nova_defaults(&registration).await?;
        let mut installer = self.bind_official(release);
        installer.nova_registration = Some(registration);
        Ok(Some(installer))
    }

    pub(crate) async fn check_nova_defaults(
        &self,
        registration: &NovaRegistration,
    ) -> PluginResult<()> {
        if !OfficialRelease::nova_servers_match(
            &self.state.config.read().await.mcp.servers,
            &registration.servers,
        ) {
            return Err(NovaMigrationBlock::ModifiedServers.into());
        }
        if !self.nova_defaults_match(&registration.prompts).await? {
            return Err(NovaMigrationBlock::ModifiedPreset.into());
        }
        Ok(())
    }

    /// The only admissible change in ownership is dropping the old sidecar.
    pub(super) fn validate_nova_upgrade(
        &self,
        old: &RegisteredCapabilities,
        new: &RegisteredCapabilities,
    ) -> PluginResult<bool> {
        if self.nova_registration.is_none() {
            return Err(unverified());
        }
        if old == new {
            return Ok(false);
        }
        if old.mcp_server_ids == ["nova", LEGACY_SERVER] && new.mcp_server_ids == ["nova"] {
            let mut desktop = old.clone();
            desktop.mcp_server_ids.pop();
            if desktop == *new {
                return Ok(true);
            }
        }
        Err(unverified())
    }

    pub(super) async fn restore_nova_server(&self, index: usize, old: &McpServerConfig) {
        let result = self
            .state
            .update_config(
                |config| {
                    let servers = &mut config.mcp.servers;
                    if servers.iter().any(|s| s.id == old.id) {
                        return Err(AppError::BadRequest(changed().into()));
                    }
                    servers.insert(index.min(servers.len()), old.clone());
                    Ok(())
                },
                ConfigUpdateEffects::TRY_MCP,
            )
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "could not restore the previous disabled Nova connector");
        }
    }
}

impl NovaRegistration {
    pub(crate) fn has_sidecar(entry: &InstalledPlugin) -> bool {
        entry
            .registered
            .mcp_server_ids
            .iter()
            .any(|id| id == LEGACY_SERVER)
    }

    pub(super) fn reconcile_servers(
        &self,
        live: &mut Vec<McpServerConfig>,
        incoming: &[McpServerConfig],
        retire: bool,
    ) -> Result<Option<(usize, McpServerConfig)>, AppError> {
        let reject = || AppError::BadRequest(changed().into());
        if !OfficialRelease::nova_servers_match(live, &self.servers)
            || !OfficialRelease::nova_servers_match(live, incoming)
        {
            return Err(reject());
        }
        if !retire {
            return Ok(None);
        }
        let [desktop, legacy] = self.servers.as_slice() else {
            return Err(reject());
        };
        if desktop.id != "nova" || legacy.id != LEGACY_SERVER || legacy.enabled {
            return Err(reject());
        }
        let index = live.iter().position(|s| s == legacy).ok_or_else(reject)?;
        Ok(Some((index, live.remove(index))))
    }
}

fn changed() -> &'static str {
    "Nova MCP settings were changed. Preserve custom settings and move any enabled DevTools server to a separate installation before upgrading Nova."
}

fn unverified() -> PluginError {
    PluginError::Registration("Nova registration differs from the reviewed defaults".into())
}
