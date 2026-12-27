//! Post-start metadata checks and explicit first use share one lane per
//! connector. Only the latter may stage a missing bundle. The Host owns
//! transactions so dropping a tool future cannot strand a half-applied swap.

use std::{
    io,
    sync::{Arc, Weak},
    time::Instant,
};

use super::*;
use crate::app_state::update_admission::TrackedUpdateAdmission;

struct Host {
    state: Weak<AppState>,
    runtime: tokio::runtime::Handle,
}

#[derive(Default)]
pub(crate) struct OfficialPlugins {
    // A tool belongs to the host it calls back into. Keep that edge weak,
    // and serialize task admission with shutdown, never with network I/O.
    host: parking_lot::Mutex<Option<Host>>,
    pub(crate) update_admission: TrackedUpdateAdmission,
    tasks: TaskTracker,
    jiandu: Connector,
    nova: Connector,
}

#[derive(Default)]
struct Connector {
    hint: tokio::sync::Mutex<Option<Hint>>,
    failures: std::sync::atomic::AtomicUsize,
}

struct Hint {
    checked: Instant,
    policy: PluginTrustConfig,
    release: Release,
}

#[derive(Clone, Copy, PartialEq)]
enum Intent {
    Check,
    Use,
}

impl OfficialPlugins {
    pub(super) fn activate(&self, state: &web::Data<AppState>) {
        let mut host = self.host.lock();
        if self.tasks.is_closed() || host.is_some() {
            return;
        }
        *host = Some(Host {
            state: Arc::downgrade(&state.clone().into_inner()),
            runtime: tokio::runtime::Handle::current(),
        });
        let state = state.clone();
        self.tasks.spawn(async move {
            state.wait_for_boot_reconcile_services().await;
            let check = |id| {
                let state = &state;
                async move {
                    if let Err(error) = Self::run(state, id, Intent::Check).await {
                        tracing::debug!(plugin = id, %error, "Official plugin check unavailable");
                    }
                }
            };
            tokio::join!(check("jiandu"), check("nova"));
        });
    }

    pub(crate) async fn shutdown(&self) {
        {
            let mut host = self.host.lock();
            self.tasks.close();
            *host = None;
        }
        self.tasks.wait().await;
    }

    pub(crate) async fn ensure_nova(&self) -> io::Result<bool> {
        self.ensure("nova").await
    }

    async fn ensure(&self, id: &'static str) -> io::Result<bool> {
        let task = {
            let host = self.host.lock();
            let Some(host) = host.as_ref() else {
                // Passive host, offline, or already covered by eager reconcile.
                return Ok(false);
            };
            let Some(state) = host.state.upgrade().map(web::Data::from) else {
                return Ok(false);
            };
            let admission = self.update_admission.enter()?;
            // An HTTP worker can stop before the Host drains its tasks.
            self.tasks.spawn_on(
                async move {
                    let _admission = admission;
                    state.wait_for_boot_reconcile_services().await;
                    Self::run(&state, id, Intent::Use).await
                },
                &host.runtime,
            )
        };
        task.await.map_err(io::Error::other)?.map_err(|error| {
            tracing::warn!(plugin = id, %error, "Official plugin activation failed");
            io::Error::other(format!("Cannot install {id}. Check Settings → Plugins."))
        })
    }

    async fn run(
        state: &web::Data<AppState>,
        id: &'static str,
        intent: Intent,
    ) -> PluginResult<bool> {
        let Some(base) = official_npm::Discovery::for_id(id) else {
            return Ok(false);
        };
        Self::resolve(state, base, intent, async |base, policy| {
            official_npm::latest(base, policy).await
        })
        .await
    }

    async fn resolve(
        state: &web::Data<AppState>,
        base: official_npm::Discovery,
        intent: Intent,
        lookup: impl AsyncFnOnce(official_npm::Discovery, &PluginTrustConfig) -> PluginResult<Release>,
    ) -> PluginResult<bool> {
        let id = base.id();
        let plugins = &state.official_plugins;
        let connector = match id {
            "jiandu" => &plugins.jiandu,
            "nova" => &plugins.nova,
            _ => return Ok(false),
        };
        // Requests queued behind a failed installation share that failure.
        // A later request can retry immediately. A failed background check
        // never counts as a failed attempt to install.
        use std::sync::atomic::Ordering::Relaxed;
        let failures = connector.failures.load(Relaxed);
        let mut hint = connector.hint.lock().await;
        if intent == Intent::Use && failures != connector.failures.load(Relaxed) {
            return Err(PluginError::Registration(format!(
                "Concurrent {id} installation failed"
            )));
        }
        let result = Self::resolve_locked(state, base, intent, lookup, &mut hint).await;
        if intent == Intent::Use && result.is_err() {
            connector.failures.fetch_add(1, Relaxed);
        }
        result
    }

    async fn resolve_locked(
        state: &web::Data<AppState>,
        base: official_npm::Discovery,
        intent: Intent,
        lookup: impl AsyncFnOnce(official_npm::Discovery, &PluginTrustConfig) -> PluginResult<Release>,
        hint: &mut Option<Hint>,
    ) -> PluginResult<bool> {
        let id = base.id();
        if state.mcp_proxy_shutdown.is_cancelled() {
            return Ok(false);
        }
        let registry =
            InstalledPlugins::load(&state.app_data_dir.join("plugins/installed.json")).await?;
        if registry.removed_official.contains_key(id) {
            return Ok(false);
        }
        let entry = registry.get_unique(id)?;
        let installed = entry.is_some_and(|e| e.status == PluginInstallStatus::Installed);
        if intent == Intent::Use && entry.is_some() {
            // A concurrent first use may already have completed. Never repair
            // an interrupted journal or upgrade an existing registration here.
            return Ok(installed);
        }
        let Some(facade) = &state.config_facade else {
            return Ok(false);
        };
        let policy = state.config.read().await.plugin_trust.clone();
        let snapshot = facade.registry().tools_skills.snapshot();
        if snapshot.status != SectionStatus::Healthy || snapshot.data.plugin_trust != policy {
            return Ok(false);
        }
        let release = match hint
            .take()
            .filter(|h| h.policy == policy && h.checked.elapsed() < Duration::from_secs(300))
        {
            Some(h) => h.release,
            None => tokio::select! {
                _ = state.mcp_proxy_shutdown.cancelled() => return Ok(false),
                result = lookup(base, &policy) => result?,
            },
        };
        if intent == Intent::Check {
            tracing::info!(plugin = id, installed, version = %release.version, "Checked official plugin availability");
            if entry.is_none() {
                *hint = Some(Hint {
                    checked: Instant::now(),
                    policy,
                    release,
                });
            }
            return Ok(false);
        }
        // A hint has no authority. Revalidate policy, tombstones, existing
        // bundles and custom MCP registrations before staging and at commit.
        Box::pin(release.apply(state, release.input(), InstallMode::MissingOnly)).await
    }
}

#[async_trait::async_trait]
impl bamboo_memory::memory_store::InteractiveActivation for OfficialPlugins {
    async fn ensure_jiandu(&self) -> io::Result<()> {
        self.ensure("jiandu").await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handlers::agent::plugin::bootstrap::tests::{isolated_state, release};

    fn base(id: &'static str) -> official_npm::Discovery {
        release(id).into()
    }

    #[actix_web::test]
    async fn checks_only_cache_metadata_and_demand_rechecks_disk_before_download() {
        let dir = tempfile::tempdir().unwrap();
        let state = isolated_state(dir.path()).await;
        let plugins = state.app_data_dir.join("plugins");
        for id in ["jiandu", "nova"] {
            assert!(!OfficialPlugins::resolve(
                &state,
                base(id),
                Intent::Check,
                async |base, _| Ok(release(base.id()))
            )
            .await
            .unwrap());
            assert!(!plugins.join("installed.json").exists());
            assert!(!plugins.join(id).exists());

            // An untracked bundle appeared during discovery. First use must
            // consume the hint, but decline even staging the official archive.
            tokio::fs::create_dir_all(plugins.join(id)).await.unwrap();
            assert!(
                !OfficialPlugins::resolve(&state, base(id), Intent::Use, async |_, _| panic!(
                    "unnecessary second lookup"
                ))
                .await
                .unwrap()
            );
            assert!(!plugins.join("installed.json").exists());
        }
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn concurrent_first_uses_share_a_failure_but_later_use_can_retry() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let dir = tempfile::tempdir().unwrap();
        let state = isolated_state(dir.path()).await;
        let attempts = AtomicUsize::new(0);
        let request = || {
            OfficialPlugins::resolve(&state, base("jiandu"), Intent::Use, async |_, _| {
                attempts.fetch_add(1, Relaxed);
                tokio::task::yield_now().await;
                Err(PluginError::Npm("unavailable".into()))
            })
        };
        let (a, b, c, d) = tokio::join!(request(), request(), request(), request());
        assert!([a, b, c, d].iter().all(Result::is_err));
        assert_eq!(attempts.load(Relaxed), 1);
        assert!(request().await.is_err());
        assert_eq!(attempts.load(Relaxed), 2);
        state.shutdown().await;
    }

    #[actix_web::test]
    async fn passive_offline_removed_and_closed_hosts_do_not_activate() {
        let dir = tempfile::tempdir().unwrap();
        let state = isolated_state(dir.path()).await;
        let plugins = &state.official_plugins;
        assert!(!plugins.ensure_nova().await.unwrap());
        schedule_official_plugins(&state, Startup::Offline, None, HeadlessDiscovery::default())
            .await;
        assert!(plugins.host.lock().is_none());
        let registry = state.app_data_dir.join("plugins/installed.json");
        tokio::fs::create_dir_all(registry.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(
            &registry,
            br#"{"plugins":[],"removed_official":{"nova":"1.0.0","jiandu":"1.0.0"}}"#,
        )
        .await
        .unwrap();
        for intent in [Intent::Check, Intent::Use] {
            assert!(
                !OfficialPlugins::resolve(&state, base("nova"), intent, async |_, _| panic!(
                    "removed plugin contacted npm"
                ))
                .await
                .unwrap()
            );
        }
        schedule_official_plugins(
            &state,
            Startup::OnDemand,
            None,
            HeadlessDiscovery::default(),
        )
        .await;
        assert!(plugins.host.lock().is_some());
        assert!(!plugins.ensure_nova().await.unwrap());
        state.shutdown().await;
        assert!(plugins.tasks.is_empty());
        plugins.activate(&state);
        assert!(plugins.host.lock().is_none());
    }
}
