//! Per-directory, single-use hooks for deterministic races in config tests.
use super::{Path, PathBuf, SectionId};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex, MutexGuard};

type Callback = Box<dyn FnOnce() + Send>;
type Adoption = Box<dyn FnOnce(&Path) + Send>;

pub(super) struct Hooks<K = PathBuf, V = Callback>(LazyLock<Mutex<HashMap<K, V>>>);

impl<K, V> Hooks<K, V> {
    const fn new() -> Self {
        Self(LazyLock::new(|| Mutex::new(HashMap::new())))
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<K, V>> {
        self.0.lock().unwrap_or_else(|err| err.into_inner())
    }
}

// Always release the guard before invoking a hook. It may block on another writer.
impl Hooks {
    pub(super) fn set(&self, dir: &Path, hook: impl FnOnce() + Send + 'static) {
        self.lock().insert(dir.to_owned(), Box::new(hook));
    }

    pub(super) fn run(&self, dir: &Path) {
        let hook = self.lock().remove(dir);
        if let Some(hook) = hook {
            hook();
        }
    }
}

pub(super) static BEFORE_EVENT: Hooks = Hooks::new();
pub(super) static BEFORE_PROVIDER_PUBLISH: Hooks = Hooks::new();
pub(super) static RESET_AFTER_DELETE: Hooks = Hooks::new();

static CREDENTIAL: Hooks<(PathBuf, SectionId)> = Hooks::new();
static INITIAL_MCP: Hooks<PathBuf, (Callback, Callback)> = Hooks::new();
static CLUSTER: Hooks<PathBuf, (u64, Adoption)> = Hooks::new();

pub(super) fn set_credential_after_commit_before_live_test_hook(
    dir: &Path,
    section: SectionId,
    hook: impl FnOnce() + Send + 'static,
) {
    CREDENTIAL
        .lock()
        .insert((dir.to_owned(), section), Box::new(hook));
}

pub(super) fn run_credential_after_commit_before_live_test_hook(dir: &Path, section: SectionId) {
    let hook = CREDENTIAL.lock().remove(&(dir.to_owned(), section));
    if let Some(hook) = hook {
        hook();
    }
}

pub(super) fn set_initial_mcp_apply_test_hook(
    dir: &Path,
    before: impl FnOnce() + Send + 'static,
    after: impl FnOnce() + Send + 'static,
) {
    INITIAL_MCP
        .lock()
        .insert(dir.to_owned(), (Box::new(before), Box::new(after)));
}

pub(super) struct InitialMcpApplyTestCompletion(Option<Callback>);

impl Drop for InitialMcpApplyTestCompletion {
    fn drop(&mut self) {
        if let Some(after) = self.0.take() {
            after();
        }
    }
}

pub(super) fn begin_initial_mcp_apply_test_hook(dir: &Path) -> InitialMcpApplyTestCompletion {
    let hooks = INITIAL_MCP.lock().remove(dir);
    InitialMcpApplyTestCompletion(hooks.map(|(before, after)| {
        before();
        after
    }))
}

pub(super) fn set_cluster_after_commit_before_adoption_test_hook(
    dir: &Path,
    expected_revision: u64,
    hook: impl FnOnce(&Path) + Send + 'static,
) {
    CLUSTER
        .lock()
        .insert(dir.to_owned(), (expected_revision, Box::new(hook)));
}

pub(super) fn run_cluster_after_commit_before_adoption_test_hook(dir: &Path, revision: u64) {
    let hook = {
        let mut hooks = CLUSTER.lock();
        if !matches!(hooks.get(dir), Some((expected, _)) if *expected == revision) {
            return;
        }
        hooks.remove(dir)
    };
    if let Some((_, hook)) = hook {
        hook(dir);
    }
}
