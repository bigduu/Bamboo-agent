use bamboo_domain::io_error;
use bamboo_domain::io_error::would_block;
use std::io;
use std::sync::Arc;

use bamboo_engine::auto_dream::{MemoryMaintenanceAdmission, MemoryMaintenanceUpdateHold};
use bamboo_engine::execution::ExternalChildRunner;
use bamboo_engine::external_agents::local_task::NativeChildUpdateHold;
use bamboo_engine::session_activation::{
    OrdinaryRootUpdateResources, ParkedUpdateRoot, SessionUpdateAdmission,
};
use tokio::sync::{MutexGuard, OwnedMutexGuard};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::ticket_application::TicketUpdatePreparation;
use super::update_admission::{DispatchHold, TrackedUpdateHold, UntrackedUpdateAdmission};
use super::AppState;
use crate::browser::{BrowserManager, BrowserUpdateHold};
use crate::workflow::WorkflowUpdateHold;

pub(super) struct ManagedUpdateRuntime {
    pub(super) routes: HostRoutes,
    pub(super) memory: MemoryMaintenanceAdmission,
    pub(super) lifecycle_hooks: UntrackedUpdateAdmission,
}

pub(crate) enum HostUpdateReadiness {
    Busy {
        pending_sessions: Vec<String>,
        message: String,
    },
    Ready,
}

struct ReadyHosts {
    root: OrdinaryRootUpdateResources,
    child: NativeChildUpdateHold,
    browser: BrowserUpdateHold,
    memory: MemoryMaintenanceUpdateHold,
    lifecycle_hooks: DispatchHold,
    ticket: TicketUpdatePreparation,
    _plugin: MutexGuard<'static, ()>,
    _config: OwnedMutexGuard<()>,
}

enum HostUpdatePhase {
    Preparing(Option<ReadyHosts>),
    Committing {
        finish: JoinHandle<io::Result<()>>,
        _ticket: TicketUpdatePreparation,
        _plugin: MutexGuard<'static, ()>,
        _config: OwnedMutexGuard<()>,
    },
    Finished {
        result: Result<(), String>,
        _ticket: TicketUpdatePreparation,
        _plugin: MutexGuard<'static, ()>,
        _config: OwnedMutexGuard<()>,
    },
}

pub(crate) struct HostUpdatePreparation {
    immediate: bool,
    proactive_shutdown: CancellationToken,
    child: Arc<dyn ExternalChildRunner>,
    browser: Arc<BrowserManager>,
    memory: MemoryMaintenanceAdmission,
    config: Arc<tokio::sync::RwLock<bamboo_config::Config>>,
    config_io: Arc<tokio::sync::Mutex<()>>,
    lifecycle_hooks: UntrackedUpdateAdmission,
    services: Arc<crate::service_manager::ServiceManager>,
    mcp: Arc<bamboo_mcp::manager::McpServerManager>,
    tickets: Arc<super::ticket_application::TicketApplication>,
    fabric: bamboo_server_tools::DeployedRegistry,
    phase: HostUpdatePhase,
    plugin_activation: TrackedUpdateHold,
    side_chat: TrackedUpdateHold,
    workflow: WorkflowUpdateHold,
    // Abort reopens Workflow access before a waiting Schedule can dispatch.
    schedule: Option<DispatchHold>,
    // Release every reversible physical hold before waking parked sessions.
    admission: SessionUpdateAdmission,
}

impl AppState {
    pub(crate) fn managed_lifecycle_hook_admission(&self) -> Option<&UntrackedUpdateAdmission> {
        self.managed_update_runtime
            .as_ref()
            .map(|runtime| &runtime.lifecycle_hooks)
    }

    pub(crate) fn supports_managed_planned_update(&self) -> bool {
        self.managed_update_runtime.is_some()
    }

    #[cfg(test)]
    pub(crate) async fn begin_planned_update(&self) -> io::Result<HostUpdatePreparation> {
        self.begin_update(false).await
    }

    pub(crate) async fn begin_update(&self, immediate: bool) -> io::Result<HostUpdatePreparation> {
        let runtime = self
            .managed_update_runtime
            .as_ref()
            .ok_or_else(|| unsupported("This Host was not started for managed updates"))?;
        runtime.routes.check(immediate)?;
        if immediate {
            HostRoutes::capture(&*self.config.read().await).check(immediate)?;
        }
        let boot_reconcile = self.boot_reconcile_services_handle.lock().await;
        if boot_reconcile
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
        {
            return Err(busy("Waiting for plugin service startup reconciliation"));
        }
        drop(boot_reconcile);
        let router = &self.session_activation_router;
        let admission = if immediate {
            router.hold_admissions_for_immediate_update().await
        } else {
            router.hold_admissions_for_update().await
        }
        .ok_or_else(|| busy("Another planned update owns session admission"))?;
        // An admitted Schedule may still own Workflow startup or its status
        // watcher. Keep the existing Schedule hold before pausing Workflows.
        let schedule = self.schedule_manager.try_hold_for_planned_update()?;
        // First use may be staging outside PLUGIN_OPERATION_LOCK. A committed
        // handoff holds that lock through HTTP drain, so pause before waiting.
        let plugin_activation = self
            .official_plugins
            .update_admission
            .pause_for_update()
            .ok_or_else(|| busy("Plugin activation is already paused for a planned update"))?;
        let side_chat = self
            .side_chats
            .update_admission
            .pause_for_update()
            .ok_or_else(|| busy("Side Chat admission is already held for a planned update"))?;
        let workflow = self
            .workflow_runs
            .pause_for_update()
            .ok_or_else(|| busy("Workflow admission is already held for a planned update"))?;
        Ok(HostUpdatePreparation {
            immediate,
            proactive_shutdown: self.proactive_shutdown.clone(),
            admission,
            child: self.external_child_runner.clone(),
            browser: self.browser.clone(),
            memory: runtime.memory.clone(),
            config: self.config.clone(),
            config_io: self.config_io_lock.clone(),
            lifecycle_hooks: runtime.lifecycle_hooks.clone(),
            services: self.service_manager.clone(),
            mcp: self.mcp_manager.clone(),
            tickets: self.tickets.clone(),
            fabric: self.fabric_deployer.registry(),
            phase: HostUpdatePhase::Preparing(None),
            plugin_activation,
            side_chat,
            workflow,
            schedule: Some(schedule),
        })
    }
}

impl HostUpdatePreparation {
    pub(crate) async fn observe(&mut self) -> io::Result<HostUpdateReadiness> {
        let HostUpdatePhase::Preparing(ready) = &self.phase else {
            return Err(io::Error::other(
                "Planned update intent has already committed",
            ));
        };
        if ready.is_some() {
            return Ok(HostUpdateReadiness::Ready);
        }

        let owners = match self.try_hold_owners().await {
            Ok(owners) => owners,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Ok(HostUpdateReadiness::Busy {
                    pending_sessions: self.admission.outstanding_sessions().await,
                    message: error.to_string(),
                });
            }
            Err(error) => return Err(error),
        };
        self.phase = HostUpdatePhase::Preparing(Some(owners));
        Ok(HostUpdateReadiness::Ready)
    }

    async fn try_hold_owners(&self) -> io::Result<ReadyHosts> {
        // Install/reconcile already takes plugin before configuration. Retain
        // both through ordinary HTTP drain, including old requests in flight.
        let plugin = bamboo_plugin::registry::PLUGIN_OPERATION_LOCK
            .try_lock()
            .map_err(|_| busy("Waiting for an active plugin operation"))?;
        let config = self
            .config_io
            .clone()
            .try_lock_owned()
            .map_err(|_| busy("Waiting for a configuration operation"))?;
        HostRoutes::capture(&*self.config.read().await).check(self.immediate)?;
        self.require_supported_host_owners().await?;

        if !self.workflow.is_idle() {
            return Err(busy(
                "Waiting for active Workflows and their journal work to finish",
            ));
        }
        if !self.plugin_activation.is_idle() {
            return Err(busy("Waiting for official plugin activation to finish"));
        }
        if !self.side_chat.is_idle() {
            return Err(busy("Waiting for active Side Chats to finish"));
        }
        let lifecycle_hooks = self.lifecycle_hooks.try_hold(
            "Waiting for lifecycle hook admission",
            "This Host has dispatched a lifecycle hook without an update checkpoint",
        )?;
        let ticket = self.tickets.try_hold_for_planned_update()?;
        let memory = self
            .memory
            .try_hold_for_update()?
            .ok_or_else(|| busy("Waiting for memory maintenance"))?;
        let browser = self
            .browser
            .try_hold_for_planned_update()?
            .ok_or_else(|| busy("Waiting for owned browser activity to finish"))?;
        let child = self
            .child
            .try_hold_native_children_for_update()?
            .ok_or_else(|| busy("Waiting for native Child executions to finish"))?;
        let root = self
            .admission
            .try_hold_ordinary_root_resources()
            .await?
            .ok_or_else(|| busy("Waiting for sessions to reach an update checkpoint"))?;
        Ok(ReadyHosts {
            root,
            child,
            browser,
            memory,
            lifecycle_hooks,
            ticket,
            _plugin: plugin,
            _config: config,
        })
    }

    async fn require_supported_host_owners(&self) -> io::Result<()> {
        if !self.fabric.lock().await.is_empty() {
            return Err(unsupported(
                "Active cluster workers prevent a planned update",
            ));
        }
        // A connected MCP server is not an ongoing Root call. Immediate updates
        // still require durable Root checkpoints and shut down MCP at Host exit.
        if (!self.immediate && !self.mcp.list_servers().is_empty())
            || !self.services.list_status().await.is_empty()
        {
            return Err(unsupported(
                "Active MCP or plugin services prevent a planned update",
            ));
        }
        Ok(())
    }

    pub(crate) async fn commit(
        &mut self,
        publish: impl FnOnce(&[ParkedUpdateRoot]) -> io::Result<()> + Send,
    ) -> io::Result<()> {
        let HostUpdatePhase::Preparing(ready) = &mut self.phase else {
            return Err(io::Error::other(
                "Planned update intent has already committed",
            ));
        };
        let proof = ready
            .as_ref()
            .ok_or_else(|| busy("Planned update preparation is incomplete"))?;
        let committed = self
            .admission
            .commit_parked_roots_with_resources(&proof.root, publish)
            .await;
        let ready = ready.take().expect("observed ready Host owners");
        committed?;
        // The durable handoff is irreversible. Stop inference even if the
        // desktop never polls again while owned executions are draining.
        self.proactive_shutdown.cancel();
        let ReadyHosts {
            root,
            child,
            browser,
            memory,
            lifecycle_hooks,
            mut ticket,
            _plugin,
            _config,
        } = ready;
        browser.commit();
        memory.close();
        self.schedule
            .take()
            .expect("managed update owns Schedule admission")
            .close();
        self.workflow.close();
        self.plugin_activation.close();
        self.side_chat.close();
        lifecycle_hooks.close();
        ticket.commit();
        let external_child = self.child.clone();
        let finish = tokio::spawn(async move {
            root.finish_committed().await?;
            // The logical admission stays closed. Release the preparation
            // permits so the same Child owner can enter its terminal drain.
            drop(child);
            external_child.shutdown().await.map_err(io::Error::other)
        });
        self.phase = HostUpdatePhase::Committing {
            finish,
            _ticket: ticket,
            _plugin,
            _config,
        };
        Ok(())
    }

    pub(crate) async fn observe_committed(&mut self) -> io::Result<HostUpdateReadiness> {
        let phase = &mut self.phase;
        match phase {
            HostUpdatePhase::Committing { finish, .. } if !finish.is_finished() => {
                return Ok(HostUpdateReadiness::Busy {
                    pending_sessions: self.admission.outstanding_sessions().await,
                    message: "Waiting for the old Host to finish owned executions".into(),
                });
            }
            HostUpdatePhase::Committing { finish, .. } => {
                let result = finish
                    .await
                    .map_err(io::Error::other)
                    .and_then(|result| result)
                    .map_err(|error| error.to_string());
                let HostUpdatePhase::Committing {
                    _ticket,
                    _plugin,
                    _config,
                    ..
                } = std::mem::replace(phase, HostUpdatePhase::Preparing(None))
                else {
                    unreachable!("only the owning protocol can change update phase");
                };
                *phase = HostUpdatePhase::Finished {
                    result,
                    _ticket,
                    _plugin,
                    _config,
                };
            }
            HostUpdatePhase::Preparing(_) => {
                return Err(io::Error::other("Planned update intent is not committed"));
            }
            HostUpdatePhase::Finished { .. } => {}
        }
        let HostUpdatePhase::Finished { result, .. } = phase else {
            unreachable!("committed progress was observed above");
        };
        result
            .as_ref()
            .map(|_| HostUpdateReadiness::Ready)
            .map_err(|error| io::Error::other(error.clone()))
    }
}

// Capture the same routing facts for the boot snapshot and live rechecks.
pub(super) struct HostRoutes {
    remote_child: bool,
    workers: bool,
    lifecycle_hooks: bool,
}

impl HostRoutes {
    pub(super) fn capture(config: &bamboo_config::Config) -> Self {
        Self {
            remote_child: bamboo_engine::external_agents::runtime::requires_legacy_child_runtime(
                config,
            ) || config
                .subagents()
                .broker
                .as_ref()
                .is_some_and(|broker| !broker.endpoint.trim().is_empty())
                || config.extra.get("externalAgents").is_some_and(|value| {
                    value
                        .as_object()
                        .is_none_or(|profiles| !profiles.is_empty())
                }),
            workers: !config.connect.platforms.is_empty() || !config.mcp.servers.is_empty(),
            lifecycle_hooks: config.lifecycle_hooks.enabled,
        }
    }

    fn check(&self, immediate: bool) -> io::Result<()> {
        if self.remote_child {
            return Err(unsupported(
                "Remote or legacy Child execution prevents a planned update",
            ));
        }
        if !immediate && self.workers {
            return Err(unsupported(
                "Configured Connect or MCP workers prevent a planned update",
            ));
        }
        if self.lifecycle_hooks {
            return Err(unsupported(
                "Configured lifecycle hooks prevent a planned update",
            ));
        }
        Ok(())
    }
}

fn busy(message: &str) -> io::Error {
    would_block(message)
}

fn unsupported(message: &str) -> io::Error {
    io_error::unsupported(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn start_managed_host(profile: &tempfile::TempDir) -> AppState {
        let state = AppState::new_for_managed_update(profile.path().to_owned())
            .await
            .unwrap();
        state.wait_for_boot_reconcile_services().await;
        assert!(state.supports_managed_planned_update());
        let config = state.config.read().await;
        assert!(config.features.ticket_mutation && config.features.ticket_dispatch);
        drop(config);
        state
    }

    async fn wait_until_ready(preparation: &mut HostUpdatePreparation, committed: bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let readiness = if committed {
                    preparation.observe_committed().await
                } else {
                    preparation.observe().await
                };
                if matches!(readiness.unwrap(), HostUpdateReadiness::Ready) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("quiet native desktop reaches update readiness");
    }

    #[tokio::test]
    async fn managed_update_host_holds_actual_native_owner_and_reopens_on_abort() {
        let profile = tempfile::tempdir().unwrap();
        let state = start_managed_host(&profile).await;
        let mut session = bamboo_domain::Session::new("update-test-no-hooks", "model");
        let prompt = crate::lifecycle_hooks::apply_user_prompt_submit_hooks(
            &Default::default(),
            Some(profile.path().to_owned()),
            &mut session,
            "a plain prompt",
            state.managed_lifecycle_hook_admission(),
        )
        .await
        .unwrap();
        assert_eq!(prompt, "a plain prompt");
        let mut preparation = state.begin_planned_update().await.unwrap();
        wait_until_ready(&mut preparation, false).await;

        assert!(state
            .external_child_runner
            .try_hold_native_children_for_update()
            .unwrap()
            .is_none());
        assert!(matches!(
            state.begin_planned_update().await,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock
        ));
        drop(preparation);

        assert!(!state.proactive_shutdown.is_cancelled());
        assert!(state
            .external_child_runner
            .try_hold_native_children_for_update()
            .unwrap()
            .is_some());
        let mut preparation = state.begin_planned_update().await.unwrap();
        wait_until_ready(&mut preparation, false).await;
        preparation
            .commit(|roots| {
                assert!(roots.is_empty());
                Ok(())
            })
            .await
            .unwrap();
        assert!(state.proactive_shutdown.is_cancelled());
        wait_until_ready(&mut preparation, true).await;
        drop(preparation);
        assert!(state.begin_planned_update().await.is_err());
        assert!(state.official_plugins.update_admission.enter().is_err());
        assert!(state.side_chats.update_admission.enter().is_err());
        assert!(state
            .managed_lifecycle_hook_admission()
            .unwrap()
            .record_dispatch()
            .await
            .is_err());
        state.shutdown().await;
    }

    #[tokio::test]
    async fn failed_handoff_keeps_proactive_checks_available_after_abort() {
        let profile = tempfile::tempdir().unwrap();
        let state = start_managed_host(&profile).await;
        let mut preparation = state.begin_update(true).await.unwrap();
        wait_until_ready(&mut preparation, false).await;
        assert!(!state.proactive_shutdown.is_cancelled());
        let error = preparation
            .commit(|_| Err(io::Error::other("handoff write failed")))
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "handoff write failed");
        drop(preparation);
        assert!(!state.proactive_shutdown.is_cancelled());
        state.shutdown().await;
    }

    #[tokio::test]
    async fn update_waits_for_plugin_staging_and_reopens_on_abort() {
        let profile = tempfile::tempdir().unwrap();
        let state = start_managed_host(&profile).await;
        let gate = &state.official_plugins.update_admission;
        let active = gate.enter().unwrap();
        let mut preparation = state.begin_planned_update().await.unwrap();
        assert!(gate.enter().is_err());
        assert!(matches!(
            preparation.observe().await.unwrap(),
            HostUpdateReadiness::Busy { .. }
        ));
        drop(active);
        drop(preparation);
        assert!(gate.enter().is_ok());
        state.shutdown().await;
    }

    #[tokio::test]
    async fn managed_update_waits_for_owned_side_chat_and_reopens_admission_on_abort() {
        let profile = tempfile::tempdir().unwrap();
        let state = start_managed_host(&profile).await;
        let active = state.side_chats.update_admission.enter().unwrap();
        let mut preparation = state.begin_planned_update().await.unwrap();
        bamboo_infrastructure::test_support::within_secs(10, async {
            loop {
                match preparation.observe().await.unwrap() {
                    HostUpdateReadiness::Busy { message, .. } if message.contains("Side Chat") => {
                        break
                    }
                    HostUpdateReadiness::Busy { .. } => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    HostUpdateReadiness::Ready => panic!("the Side Chat still owns work"),
                }
            }
        })
        .await;
        assert!(state.side_chats.update_admission.enter().is_err());
        drop(preparation);
        assert!(state
            .external_child_runner
            .try_hold_native_children_for_update()
            .unwrap()
            .is_some());
        assert!(state.side_chats.update_admission.enter().is_ok());
        drop(active);
        state.shutdown().await;
    }
}
