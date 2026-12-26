//! A model-only Chromium process. It shares the chat deletion fence with
//! the workbench, never a runtime, page route, profile or launch permit.

use super::*;
use tokio::sync::OwnedMutexGuard;

pub(super) type Slot = Arc<AsyncMutex<Option<Instance>>>;
type Guard = OwnedMutexGuard<Option<Instance>>;

/// A single slot bounds the number of active processes and storage roots.
/// The slot remains occupied during cancellation and physical retirement.
pub(super) struct Instance {
    chat: Arc<str>,
    manager: Arc<shared::SharedManager>,
    root: profile::IsolatedRoot,
    lease: Arc<profile::ChatLease>,
    last_used: Instant,
    closing: bool,
}

pub(crate) struct ToolTarget<'a> {
    browser: &'a BrowserManager,
    chat: &'a str,
    isolated: Option<Guard>,
}

impl ToolTarget<'_> {
    pub(crate) async fn command(&self, action: &str, args: Value) -> Result<Value, BrowserError> {
        match &self.isolated {
            Some(slot) => {
                let instance = slot.as_ref().ok_or(BrowserError::NotOpen)?;
                instance
                    .manager
                    .command(self.chat, action, args, BROWSER_COMMAND_DEADLINE)
                    .await
            }
            None => self.browser.command(self.chat, action, args).await,
        }
    }
}

// Match Playwright's Linux registry lookup without exposing the original
// XDG directories as writable profile or scratch locations.
#[cfg(any(target_os = "linux", test))]
pub(super) fn linux_playwright_cache(
    xdg: Option<PathBuf>,
    home: Option<PathBuf>,
) -> Option<PathBuf> {
    xdg.filter(|dir| !dir.as_os_str().is_empty())
        .or_else(|| home.map(|dir| dir.join(".cache")))
        .map(|dir| dir.join("ms-playwright"))
}

fn capacity() -> BrowserError {
    BrowserError::Unavailable(
        "isolated browser busy; close the active isolated instance or retry after idle retirement"
            .into(),
    )
}

async fn stop(mut slot: Guard) -> Result<(), BrowserError> {
    let Some(instance) = slot.as_mut() else {
        return Ok(());
    };
    instance.closing = true;
    instance.manager.close(&instance.chat).await?;
    *slot = None;
    Ok(())
}

impl BrowserManager {
    async fn isolated_slot(&self, chat: &str, create: bool) -> Result<Guard, BrowserError> {
        let epoch = self.open_epoch();
        let _opens = self.lifecycle.opens.read().await;
        self.lifecycle.ensure_writer_admission()?;
        if self.lifecycle.stopping.load(Ordering::Acquire) || epoch != self.open_epoch() {
            return Err(BrowserError::NotOpen);
        }
        let gate = self.session_gate(chat);
        let _held = gate.try_lock().map_err(|_| capacity())?;
        if self.retired.lock().unwrap().contains(chat) {
            return Err(BrowserError::NotOpen);
        }
        let mut slot = self
            .lifecycle
            .isolated
            .clone()
            .try_lock_owned()
            .map_err(|_| capacity())?;
        if let Some(instance) = slot.as_mut() {
            if instance.chat.as_ref() != chat || instance.closing {
                return Err(capacity());
            }
            instance.last_used = Instant::now();
        } else {
            if !create {
                return Err(BrowserError::NotOpen);
            }
            let root = self.profile_root.as_deref().ok_or_else(|| {
                BrowserError::Unavailable("isolated browser requires a managed account".into())
            })?;
            let lease = self.shared.lease(root, chat)?;
            let root = profile::isolated_root(root).map_err(|error| match error {
                BrowserError::Busy => capacity(),
                error => error,
            })?;
            let chat = Arc::<str>::from(chat);
            *self.lifecycle.isolated_owner.lock().unwrap() = Some(Arc::downgrade(&chat));
            *slot = Some(Instance {
                chat,
                manager: Arc::default(),
                root,
                lease,
                last_used: Instant::now(),
                closing: false,
            });
            self.start_idle_cleanup();
        }
        Ok(slot)
    }

    pub(crate) async fn tool_target<'a>(
        &'a self,
        chat: &'a str,
        isolated: bool,
        mode: Option<BrowserProfileMode>,
    ) -> Result<(ToolTarget<'a>, Value), BrowserError> {
        if !isolated {
            let state = self.open_with_mode(chat, mode).await?;
            return Ok((
                ToolTarget {
                    browser: self,
                    chat,
                    isolated: None,
                },
                state,
            ));
        }
        let slot = self.isolated_slot(chat, true).await?;
        let instance = slot.as_ref().ok_or(BrowserError::NotOpen)?;
        let state = instance
            .manager
            .open_scope(
                &instance.root.profiles,
                &self.lifecycle,
                chat,
                Some(BrowserProfileMode::Clean),
                Some(instance.lease.clone()),
            )
            .await;
        let state = match state {
            Ok(value) => value,
            Err(error) => {
                let _ = stop(slot).await;
                return Err(error);
            }
        };
        Ok((
            ToolTarget {
                browser: self,
                chat,
                isolated: Some(slot),
            },
            state,
        ))
    }

    pub(crate) async fn close_isolated(&self, chat: &str, epoch: u64) -> Result<(), BrowserError> {
        let slot = self.isolated_slot(chat, false).await?;
        let instance = slot.as_ref().ok_or(BrowserError::NotOpen)?;
        let state = instance
            .manager
            .command(chat, "state", json!({}), BROWSER_COMMAND_DEADLINE)
            .await?;
        if state["page_epoch"].as_u64() != Some(epoch) {
            return Err(BrowserError::StaleEpoch);
        }
        // Keep physical close owned if the tool caller is cancelled.
        tokio::spawn(stop(slot))
            .await
            .map_err(|_| BrowserError::Unavailable("isolated browser close interrupted".into()))?
    }

    pub(super) async fn stop_isolated(&self, chat: Option<&str>) -> Result<(), BrowserError> {
        if let Some(id) = chat {
            // The retiring caller holds this chat's gate, so its slot cannot
            // appear after this check. Reset and shutdown always drain.
            let owner = self
                .lifecycle
                .isolated_owner
                .lock()
                .unwrap()
                .as_ref()
                .and_then(Weak::upgrade);
            if owner.as_deref() != Some(id) {
                return Ok(());
            }
        }
        let slot = self.lifecycle.isolated.clone().lock_owned().await;
        if slot
            .as_ref()
            .is_some_and(|instance| chat.is_none_or(|id| id == instance.chat.as_ref()))
        {
            stop(slot).await?;
        }
        Ok(())
    }

    pub(super) async fn sweep_isolated(&self, ttl: Duration) -> usize {
        let Ok(slot) = self.lifecycle.isolated.clone().try_lock_owned() else {
            return 0;
        };
        if slot
            .as_ref()
            .is_some_and(|instance| instance.closing || instance.last_used.elapsed() >= ttl)
        {
            if let Err(error) = stop(slot).await {
                tracing::warn!(%error, "isolated browser idle retirement unconfirmed");
            }
            return 1;
        }
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_browser_lookup_preserves_the_original_xdg_cache() {
        let home = PathBuf::from("/home/test");
        let xdg = PathBuf::from("/custom/cache");
        for original in [Some(home.clone()), None] {
            assert_eq!(
                linux_playwright_cache(Some(xdg.clone()), original),
                Some(xdg.join("ms-playwright"))
            );
        }
        for original in [None, Some(PathBuf::new())] {
            assert_eq!(
                linux_playwright_cache(original, Some(home.clone())),
                Some(home.join(".cache/ms-playwright"))
            );
        }
        assert_eq!(linux_playwright_cache(None, None), None);
    }

    #[cfg(unix)]
    #[tokio::test]
    #[ignore = "requires the Playwright Chromium runtime"]
    async fn isolated_tabs_never_target_the_chat_workbench() {
        use crate::tools::BrowserTool;
        use bamboo_agent_core::tools::{Tool, ToolCtx, ToolOutcome};
        let home = tempfile::tempdir().unwrap();
        let browser = Arc::new(BrowserManager::with_fixture_profile_root(
            home.path().join("browser-profiles"),
        ));
        let tool = BrowserTool::new(browser.clone());
        let mut ctx = ToolCtx::none("browser-isolation");
        let chat = "current-chat";
        ctx.session_id = Some(Arc::from(chat));
        let opened = browser.open(chat).await.unwrap();
        let original = browser
            .command(
                chat,
                "tab_create",
                json!({"expected_epoch":opened["page_epoch"]}),
            )
            .await
            .unwrap();
        let result = tool
            .invoke(json!({"instance":"isolated","action":"tabs"}), ctx)
            .await;
        let after = browser.state(chat).await;
        let workbench = browser.shared.test_core().await.unwrap().process_group;
        let separate = {
            let guard = browser.lifecycle.isolated.lock().await;
            match guard.as_ref() {
                Some(instance) => instance
                    .manager
                    .test_core()
                    .await
                    .and_then(|core| core.process_group),
                None => None,
            }
        };
        browser.shutdown().await;
        let ToolOutcome::Completed(tabs) = result.unwrap() else {
            panic!("tabs must complete")
        };
        let tabs: Value = serde_json::from_str(&tabs.result).unwrap();
        assert!(workbench.is_some() && separate.is_some());
        assert_ne!(workbench, separate);
        assert_eq!(tabs["instance"], "isolated");
        assert!(original["active_tab_id"].is_string());
        assert_ne!(tabs["active_tab_id"], original["active_tab_id"]);
        assert_eq!(tabs["tabs"], json!([]));
        assert_ne!(tabs["page_epoch"], original["page_epoch"]);
        assert_eq!(after.unwrap()["page_epoch"], original["page_epoch"]);
    }

    #[tokio::test]
    async fn one_slot_obeys_idle_reset_shutdown_and_chat_retirement() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("profiles");
        let browser = BrowserManager::with_profile_root(root.clone());
        let lease = browser.isolated_slot("one", true).await.unwrap();
        assert!(browser.isolated_slot("two", true).await.is_err());
        assert!(browser.isolated_slot("one", true).await.is_err());
        assert!(browser.try_hold_for_planned_update().unwrap().is_none());
        assert!(profile::begin_reset(&root).is_err());
        assert!(profile::acquire_chat(&root, "one").is_err());
        assert!(profile::isolated_root(&root).is_err());
        assert_eq!(browser.sweep_isolated(Duration::ZERO).await, 0);
        tokio::time::timeout(
            Duration::from_secs(3),
            browser.retire_deleted_session("two"),
        )
        .await
        .expect("unrelated deletion must not wait for the occupied slot")
        .unwrap();
        drop(lease);
        assert!(browser.isolated_slot("other", true).await.is_err());
        assert!(browser.isolated_slot("one", false).await.is_ok());
        assert_eq!(browser.sweep_idle(Duration::ZERO).await, 1);
        assert!(profile::acquire_chat(&root, "one").is_ok());
        let retained = browser.isolated_slot("one", true).await.unwrap();
        let mut retirement = Box::pin(browser.retire("one"));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut retirement)
                .await
                .is_err()
        );
        drop(retained);
        retirement.await.unwrap();
        assert!(matches!(
            browser.isolated_slot("one", true).await,
            Err(BrowserError::NotOpen)
        ));
        drop(browser.isolated_slot("three", true).await.unwrap());
        let reset = browser.reset_profiles().await.unwrap();
        reset.purge_profiles().await.unwrap();
        drop(reset);
        assert!(browser.isolated_slot("three", true).await.is_err());
        drop(browser.isolated_slot("four", true).await.unwrap());
        browser.shutdown().await;
        assert!(browser.isolated_slot("four", true).await.is_err());
        assert!(profile::acquire_chat(&root, "four").is_ok());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn isolated_root_rejects_a_symlink_before_launch() {
        let home = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(other.path(), home.path().join("browser-isolated-v1")).unwrap();
        let browser = BrowserManager::with_profile_root(home.path().join("browser-profiles"));
        assert!(browser.isolated_slot("chat", true).await.is_err());
        assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 0);
        assert!(browser.lifecycle.owners.lock().unwrap().is_empty());
    }
}
