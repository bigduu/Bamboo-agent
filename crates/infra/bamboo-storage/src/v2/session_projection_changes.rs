//! The catalog generation tracks membership. Ordinary saves in other stores
//! invalidate just their own cached rows through filesystem notifications.
use std::sync::{Mutex, OnceLock, Weak};

use notify::{RecommendedWatcher, RecursiveMode, Watcher};

use super::*;

#[derive(Debug, Default)]
pub(super) struct ChangedProjections {
    pub paths: HashSet<PathBuf>,
    pub rescan: bool,
}

type Pending = Mutex<ChangedProjections>;
type Subscriptions = Mutex<HashMap<PathBuf, Vec<Weak<Pending>>>>;

struct DirectoryWatcher {
    watcher: RecommendedWatcher,
    subscriptions: Arc<Subscriptions>,
}

// One native watcher per process. On Linux each inotify instance has a cost
// even when its directory is empty, and Hosts can open many disposable stores.
static DIRECTORY_WATCHER: OnceLock<Mutex<Option<DirectoryWatcher>>> = OnceLock::new();

impl DirectoryWatcher {
    fn new() -> notify::Result<Self> {
        let subscriptions = Arc::new(Subscriptions::default());
        let callbacks = subscriptions.clone();
        let watcher = notify::recommended_watcher(move |event| Self::observe(&callbacks, event))?;
        Ok(Self {
            watcher,
            subscriptions,
        })
    }

    fn observe(subscriptions: &Subscriptions, event: notify::Result<notify::Event>) {
        let by_directory = subscriptions
            .lock()
            .expect("Session projection subscriptions");
        let rescan = match &event {
            Ok(event) => event.need_rescan(),
            Err(error) => {
                tracing::warn!(%error, "Session projection watcher lost an event");
                true
            }
        };
        if rescan {
            for pending in by_directory.values().flatten().filter_map(Weak::upgrade) {
                pending.lock().expect("Session projection changes").rescan = true;
            }
        }
        if let Ok(event) = event {
            if event.kind.is_access() {
                return;
            }
            for path in event.paths {
                if !matches!(
                    path.file_name().and_then(|name| name.to_str()),
                    Some(
                        "session.json"
                            | RUNTIME_SIDECAR_FILE
                            | session_metadata::FILE_NAME
                            | session_metadata::NOTIFICATION_HINT_FILE
                    )
                ) {
                    continue;
                }
                for directory in path.ancestors().skip(1) {
                    let Some(pending) = by_directory.get(directory) else {
                        continue;
                    };
                    let relative = path
                        .strip_prefix(directory)
                        .expect("directory is an ancestor");
                    for pending in pending.iter().filter_map(Weak::upgrade) {
                        pending
                            .lock()
                            .expect("Session projection changes")
                            .paths
                            .insert(relative.to_owned());
                    }
                }
            }
        }
    }

    fn subscribe(&mut self, directory: &Path, pending: &Arc<Pending>) -> notify::Result<()> {
        let first = {
            let mut subscriptions = self
                .subscriptions
                .lock()
                .expect("Session projection subscriptions");
            let listeners = subscriptions.entry(directory.to_owned()).or_default();
            listeners.push(Arc::downgrade(pending));
            listeners.len() == 1
        };
        // Native watch/unwatch can wait for the same thread that delivers
        // callbacks. Do not hold the subscription lock while calling either.
        if first {
            if let Err(error) = self.watcher.watch(directory, RecursiveMode::Recursive) {
                self.subscriptions
                    .lock()
                    .expect("Session projection subscriptions")
                    .remove(directory);
                return Err(error);
            }
        }
        Ok(())
    }

    fn unsubscribe(&mut self, directory: &Path, pending: &Arc<Pending>) {
        let last = {
            let mut subscriptions = self
                .subscriptions
                .lock()
                .expect("Session projection subscriptions");
            let Some(listeners) = subscriptions.get_mut(directory) else {
                return;
            };
            listeners.retain(|listener| listener.as_ptr() != Arc::as_ptr(pending));
            if listeners.is_empty() {
                subscriptions.remove(directory);
                true
            } else {
                false
            }
        };
        if last {
            if let Err(error) = self.watcher.unwatch(directory) {
                tracing::debug!(%error, "could not remove Session projection watch");
            }
        }
    }
}

#[derive(Debug)]
pub(super) struct ProjectionChanges {
    pending: Arc<Pending>,
    directory: Option<PathBuf>,
}

impl ProjectionChanges {
    pub fn new(directory: &Path) -> Self {
        let pending = Arc::new(Pending::default());
        let directory = directory
            .canonicalize()
            .map_err(notify::Error::io)
            .and_then(|directory| {
                let mut shared = DIRECTORY_WATCHER
                    .get_or_init(|| Mutex::new(None))
                    .lock()
                    .expect("Session projection watcher");
                if shared.is_none() {
                    *shared = Some(DirectoryWatcher::new()?);
                }
                shared
                    .as_mut()
                    .expect("watcher initialized")
                    .subscribe(&directory, &pending)?;
                Ok(directory)
            })
            .inspect_err(|error| tracing::warn!(%error, "could not watch Session projection files"))
            .ok();
        Self { pending, directory }
    }

    pub fn take(&self) -> ChangedProjections {
        std::mem::take(&mut *self.pending.lock().expect("Session projection changes"))
    }
}

impl Drop for ProjectionChanges {
    fn drop(&mut self) {
        if let Some(directory) = &self.directory {
            DIRECTORY_WATCHER
                .get()
                .expect("subscribed watcher")
                .lock()
                .expect("Session projection watcher")
                .as_mut()
                .expect("subscribed watcher")
                .unsubscribe(directory, &self.pending);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_stores_share_a_directory_registration_until_the_last_drop() {
        let temp = tempfile::tempdir().unwrap();
        let first = ProjectionChanges::new(temp.path());
        let peer = ProjectionChanges::new(temp.path());
        let directory = first.directory.clone().expect("watch registered");
        let subscriber_count = || {
            DIRECTORY_WATCHER
                .get()
                .unwrap()
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .subscriptions
                .lock()
                .unwrap()
                .get(&directory)
                .map_or(0, Vec::len)
        };
        assert_eq!(subscriber_count(), 2);
        drop(first);
        assert_eq!(subscriber_count(), 1);
        drop(peer);
        assert_eq!(subscriber_count(), 0);
    }
}
