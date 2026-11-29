//! The catalog generation tracks membership. Ordinary saves in other stores
//! invalidate just their own cached rows through filesystem notifications.
use std::sync::Mutex;

use notify::{RecommendedWatcher, RecursiveMode, Watcher};

use super::*;

#[derive(Debug, Default)]
pub(super) struct ChangedProjections {
    pub paths: HashSet<PathBuf>,
    pub rescan: bool,
}

#[derive(Debug)]
pub(super) struct ProjectionChanges {
    pending: Arc<Mutex<ChangedProjections>>,
    _watcher: Option<RecommendedWatcher>,
}

impl ProjectionChanges {
    pub fn new(directory: &Path) -> Self {
        let pending = Arc::new(Mutex::new(ChangedProjections::default()));
        let watcher = directory
            .canonicalize()
            .map_err(notify::Error::io)
            .and_then(|directory| {
                let changes = Arc::clone(&pending);
                let watched = directory.clone();
                let mut watcher =
                    notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                        let mut changes = changes.lock().expect("Session projection changes");
                        match event {
                            Ok(event) => {
                                changes.rescan |= event.need_rescan();
                                if event.kind.is_access() {
                                    return;
                                }
                                changes
                                    .paths
                                    .extend(event.paths.into_iter().filter_map(|path| {
                                        let relative = path.strip_prefix(&watched).ok()?;
                                        matches!(
                                            relative.file_name()?.to_str()?,
                                            "session.json"
                                                | RUNTIME_SIDECAR_FILE
                                                | session_metadata::FILE_NAME
                                                | session_metadata::NOTIFICATION_HINT_FILE
                                        )
                                        .then(|| relative.to_owned())
                                    }));
                            }
                            Err(error) => {
                                tracing::warn!(%error, "Session projection watcher lost an event");
                                changes.rescan = true;
                            }
                        }
                    })?;
                watcher.watch(&directory, RecursiveMode::Recursive)?;
                Ok(watcher)
            })
            .inspect_err(|error| tracing::warn!(%error, "could not watch Session projection files"))
            .ok();
        Self {
            pending,
            _watcher: watcher,
        }
    }

    pub fn take(&self) -> ChangedProjections {
        std::mem::take(&mut *self.pending.lock().expect("Session projection changes"))
    }
}
