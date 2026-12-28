//! Serialize one filesystem notification batch under the same lock as API
//! writes. Reconcile the compatibility root, apply ordinary sections, then
//! stage the provider and MCP runtimes before publishing their events.
use super::*;
use bamboo_config::{ConfigFacade, LegacyRootReconciliationOutcome};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
mod legacy;
mod runtime;

pub(super) struct ApplyWorker {
    pub(super) config: Arc<RwLock<Config>>,
    pub(super) effects: ConfigRuntimeEffectContext,
    pub(super) provider_store: AtomicJsonStore<ProviderConfigs>,
    pub(super) mcp_store: AtomicJsonStore<McpConfig>,
    pub(super) self_write_marker: bamboo_config::config_store::ConfigSelfWriteMarker,
    pub(super) changes: UnboundedSender<ConfigPathChanges>,
}

#[derive(Default)]
struct Batch {
    sections: BTreeSet<SectionId>,
    legacy_root: bool,
    synthetic: BTreeMap<SectionId, ConfigSectionEvent>,
    pending: BTreeMap<SectionId, ConfigSectionEvent>,
    requeue_root: bool,
    retry: bool,
}

impl ConfigPathChanges {
    pub(super) fn from_paths(paths: Vec<PathBuf>) -> Self {
        Self {
            paths,
            ..Self::default()
        }
    }
    fn classify(&self, modular: bool) -> Option<Batch> {
        let mut batch = Batch::default();
        for name in self
            .paths
            .iter()
            .filter_map(|path| path.file_name()?.to_str())
        {
            if modular
                && matches!(
                    name,
                    "config.json" | "config.json.bak" | "config.json.bak.1" | "config.json.bak.2"
                )
            {
                batch.legacy_root = true;
            }
            if let Some(id) = SectionId::from_file_name(name) {
                if modular || matches!(id, SectionId::Providers | SectionId::Mcp) {
                    batch.sections.insert(id);
                }
            }
        }
        (batch.legacy_root || !batch.sections.is_empty()).then_some(batch)
    }
}

impl ApplyWorker {
    pub(super) fn queue_initial_changes(
        &self,
        startup_legacy_root: Option<LegacyRootReconciliationOutcome>,
    ) {
        let data_dir = &self.effects.app_data_dir;
        let config_facade = &self.effects.config_facade;
        let mcp_health = &self.effects.mcp_config_live_health;
        // A sidecar may already exist before the server starts. Queue it through
        // the exact same candidate/runtime transaction as later filesystem
        // events; parse-only initial health must never be mistaken for a
        // published runtime snapshot.
        let initial_mcp_path = data_dir.join("mcp.json");
        let mut initial_paths = Vec::new();
        let initial_mcp_revision = if initial_mcp_path.exists() {
            initial_paths.push(initial_mcp_path);
            Some(
                config_facade
                    .as_ref()
                    .map(|facade| facade.registry().mcp.snapshot().revision)
                    .unwrap_or_else(|| {
                        mcp_health
                            .read()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .revision
                    }),
            )
        } else {
            None
        };
        let rejected = bamboo_config::legacy_root_rejected_sections(data_dir);

        let mut startup_recoveries = BTreeMap::new();
        if let (Some(facade), Ok(rejected)) = (config_facade.as_ref(), rejected.as_ref()) {
            startup_recoveries =
                durable_invalid_recoveries(&self.effects.account_sink, facade, rejected);
            if let Ok(health) = facade.registry().health() {
                initial_paths.extend(
                    health
                        .into_iter()
                        .filter(|health| {
                            health.status != SectionStatus::Healthy
                                && !rejected.contains(&health.section)
                        })
                        .map(|health| data_dir.join(health.section.descriptor().file_name)),
                );
            }
        }
        initial_paths.extend(
            startup_recoveries
                .keys()
                .map(|id| data_dir.join(id.descriptor().file_name)),
        );
        // Every modular watcher start performs one catch-up pass. This is the
        // recovery seam for crashes after a canonical outbox/rejection update
        // but before its runtime or account-feed publication. The pass is
        // content-deduped and does not make config.json authoritative again.

        if config_facade.is_some() {
            initial_paths.push(data_dir.join("config.json"));
        }
        if !initial_paths.is_empty() {
            let _ = self.changes.send(ConfigPathChanges {
                paths: initial_paths,
                initial_mcp_revision,
                startup_legacy_root,
                startup_recoveries,
                ..Default::default()
            });
        }
    }

    pub(super) async fn run(
        self,
        config_io_lock: Arc<tokio::sync::Mutex<()>>,
        mut changes_rx: UnboundedReceiver<ConfigPathChanges>,
    ) {
        let mut reported = BTreeSet::new();
        while let Some(changes) = changes_rx.recv().await {
            let Some(batch) = changes.classify(self.effects.config_facade.is_some()) else {
                continue;
            };
            #[cfg(test)]
            let _completion = changes
                .initial_mcp_revision
                .map(|_| begin_initial_mcp_apply_test_hook(&self.effects.app_data_dir));
            // Guard the whole read/stage/publish cycle. A slow provider build
            // must not clobber an API update that arrived while it was running.
            let _io = config_io_lock.lock().await;
            self.apply(changes, batch, &mut reported).await;
        }
    }

    async fn apply(
        &self,
        mut changes: ConfigPathChanges,
        mut batch: Batch,
        reported: &mut BTreeSet<(SectionId, u64)>,
    ) {
        let effects = &self.effects;
        let mut catchup = Vec::new();
        if let Some(facade) = &effects.config_facade {
            catchup = batch.reconcile(effects, facade, &mut changes).await;
            let ordinary = batch
                .sections
                .iter()
                .copied()
                .filter(|id| !matches!(id, SectionId::Providers | SectionId::Mcp));
            batch.retry |= reload_and_apply_ordinary_sections(
                &effects.app_data_dir,
                &self.config,
                facade,
                &effects.account_sink,
                ordinary,
                OrdinarySectionReloadState {
                    synthetic_events: &mut batch.synthetic,
                    pending_root_publications: &mut batch.pending,
                    reported_root_runtime_failures: reported,
                },
                effects,
            )
            .await;
        }
        for target in [runtime::Target::Provider, runtime::Target::Mcp] {
            if batch.sections.contains(&target.id()) {
                self.apply_runtime(target, changes.initial_mcp_revision, &mut batch)
                    .await;
            }
        }
        if !catchup.is_empty() {
            let _ = self.changes.send(ConfigPathChanges::from_paths(catchup));
        }
        if batch.requeue_root && batch.pending.is_empty() {
            let _ = self.changes.send(ConfigPathChanges::from_paths(vec![effects
                .app_data_dir
                .join("config.json")]));
        }
        if batch.retry {
            let changes_tx = self.changes.clone();
            let path = effects.app_data_dir.join("config.json");
            let attempt = changes.legacy_root_retry_attempt.saturating_add(1);
            let delay = Duration::from_millis(50_u64 << attempt.min(5));
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = changes_tx.send(ConfigPathChanges {
                    legacy_root_retry_attempt: attempt,
                    ..ConfigPathChanges::from_paths(vec![path])
                });
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn modular_roots_and_standalone_runtime_files_keep_distinct_watch_sets() {
        for entry in bamboo_config::SECTION_DESCRIPTORS {
            let changes = ConfigPathChanges::from_paths(vec![PathBuf::from(entry.file_name); 2]);
            assert_eq!(
                changes.classify(true).unwrap().sections,
                BTreeSet::from([entry.id])
            );
            assert_eq!(
                changes.classify(false).is_some(),
                matches!(entry.id, SectionId::Providers | SectionId::Mcp)
            );
        }
        for name in [
            "config.json",
            "config.json.bak",
            "config.json.bak.1",
            "config.json.bak.2",
        ] {
            let changes = ConfigPathChanges::from_paths(vec![PathBuf::from(name)]);
            assert!(changes.classify(true).unwrap().legacy_root);
            assert!(changes.classify(false).is_none());
        }
        let stale =
            ConfigPathChanges::from_paths(vec!["config.json.bak.3".into(), "mcp.json.tmp".into()]);
        assert!(stale.classify(true).is_none());
    }
}
